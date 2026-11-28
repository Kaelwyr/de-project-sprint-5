from datetime import datetime
import json
from logging import Logger
from dds.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting
from lib import PgConnect
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from typing import List

class OrderObj(BaseModel):
    id: int
    update_ts: datetime
    object_id: str
    object_value: str


class OrdersStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        
    def list_orders(self, threshold_ts: datetime, threshold_id: int, limit: int) -> List[OrderObj]:
        with self._conn.cursor(row_factory=class_row(OrderObj)) as cur:
            cur.execute(
                """
                    SELECT id, update_ts, object_id, object_value
                    FROM stg.ordersystem_orders
                    WHERE (update_ts, id) > (%(threshold_ts)s, %(threshold_id)s)
                        AND object_value::json ->> 'final_status' IN ('CLOSED', 'CANCELLED')
                    ORDER BY id ASC
                    LIMIT %(limit)s;
                """, {
                    "threshold_ts": threshold_ts,
                    "threshold_id": threshold_id,
                    "limit": limit,
                },
            )
            return cur.fetchall()

       
class OrdersDestRepository:
    
    def insert_orders(self, conn: Connection, orders: List[OrderObj], log: Logger) -> None:
        if not orders:
            return

        rows = []
        for stg in orders:
            doc = (
                json.loads(stg.object_value)
                if isinstance(stg.object_value, str)
                else stg.object_value
            )
            rows.append({
                "order_key":      doc.get("_id"),
                "order_status":   doc.get("final_status"),
                "order_date":     doc.get("date"),
                "restaurant_src": (doc.get("restaurant") or {}).get("id"),
                "user_src":       (doc.get("user") or {}).get("id"),
            })

        if not rows:
            return

        with conn.cursor() as cur:
            cur.execute(
                "SELECT restaurant_id, id FROM dds.dm_restaurants "
                "WHERE restaurant_id = ANY(%(ids)s)",
                {"ids": [r["restaurant_src"] for r in rows]},
            )
            restaurants = dict(cur.fetchall())

            cur.execute(
                "SELECT user_id, id FROM dds.dm_users WHERE user_id = ANY(%(ids)s)",
                {"ids": [r["user_src"] for r in rows]},
            )
            users = dict(cur.fetchall())

            cur.execute(
                "SELECT ts, id FROM dds.dm_timestamps WHERE ts = ANY(%(ts)s)",
                {"ts": [datetime.fromisoformat(r["order_date"]) for r in rows]},
            )
            timestamps = dict(cur.fetchall())

            insert_rows = []
            for r in rows:
                order_ts = (datetime.fromisoformat(r["order_date"])if r["order_date"] else None)
                restaurant_id = (restaurants.get(r["restaurant_src"])if r["restaurant_src"] else None)
                user_id = (users.get(r["user_src"])if r["user_src"] else None)
                timestamp_id = timestamps.get(order_ts) if order_ts else None

                if None in (restaurant_id, user_id, timestamp_id):
                    log.error(
                        "skip order %s: restaurant=%s user=%s ts=%s "
                        "(dim-запись отсутствует в dm_restaurants/dm_users/dm_timestamps)",
                        r["order_key"], restaurant_id, user_id, timestamp_id,
                    )
                    continue

                insert_rows.append({
                    "order_key":     r["order_key"],
                    "order_status":  r["order_status"],
                    "restaurant_id": restaurant_id,
                    "timestamp_id":  timestamp_id,
                    "user_id":       user_id,
                })

            if not insert_rows:
                return

            cur.execute(
                """
                    INSERT INTO dds.dm_orders
                        (order_key, order_status, restaurant_id, timestamp_id, user_id)
                    SELECT u.*
                    FROM unnest(
                        %(order_keys)s::varchar[],
                        %(order_statuses)s::varchar[],
                        %(restaurant_ids)s::int[],
                        %(timestamp_ids)s::int[],
                        %(user_ids)s::int[]
                    ) AS u(order_key, order_status, restaurant_id, timestamp_id, user_id)
                    ON CONFLICT (restaurant_id, order_key) DO UPDATE
                    SET
                        order_status  = EXCLUDED.order_status,
                        restaurant_id = EXCLUDED.restaurant_id,
                        timestamp_id  = EXCLUDED.timestamp_id,
                        user_id       = EXCLUDED.user_id;
                """,
                {
                    "order_keys":     [r["order_key"]     for r in insert_rows],
                    "order_statuses": [r["order_status"]  for r in insert_rows],
                    "restaurant_ids": [r["restaurant_id"] for r in insert_rows],
                    "timestamp_ids":  [r["timestamp_id"]  for r in insert_rows],
                    "user_ids":       [r["user_id"]       for r in insert_rows],
                },
            )


class OrdersLoader:
    WF_KEY = "orders_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    LAST_LOADED_TS_KEY = "last_loaded_update_ts"
    
    BATCH_LIMIT = 50

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = OrdersDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_orders(self) -> None:
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True
            stg = OrdersStgRepository(stg_conn)

            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={
                        self.LAST_LOADED_TS_KEY: datetime(2022, 1, 1).isoformat(),
                        self.LAST_LOADED_ID_KEY: -1,
                    },
                )

            last_ts = datetime.fromisoformat(
                wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY]
            )
            last_id = int(wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY])
            self.log.info("starting from update_ts=%s, id=%s", last_ts, last_id)

            while True:
                load_queue = stg.list_orders(last_ts, last_id, self.BATCH_LIMIT)
                self.log.info("Found %d orders to load.", len(load_queue))
                if not load_queue:
                    self.log.info("Quitting.")
                    break

                self.dds.insert_orders(dest_conn, load_queue, self.log)

                last = load_queue[-1]
                last_ts = last.update_ts
                last_id = last.id

                wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = last_ts.isoformat()
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_id
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit()

            self.log.info("Load finished on update_ts=%s, id=%s", last_ts, last_id)