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
    object_id: str
    object_value: str


class OrdersStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        
    def list_orders(self, orders_threshold: int, limit: int) -> List[OrderObj]:
        with self._conn.cursor(row_factory=class_row(OrderObj)) as cur:
            cur.execute(
                """
                    SELECT id, object_id, object_value
                    FROM stg.ordersystem_orders
                    WHERE id > %(threshold)s
                        AND object_value::json ->> 'final_status' IN ('CLOSED', 'CANCELLED')
                    ORDER BY id ASC
                    LIMIT %(limit)s;
                """, {
                    "threshold": orders_threshold,
                    "limit": limit
                }
            )
            return cur.fetchall()


       
class OrdersDestRepository:
    
    def insert_orders(self, conn: Connection, orders: List[OrderObj]) -> None:
        if not orders:
            return

        rows = []
        for stg in orders:
            doc = (
                json.loads(stg.object_value)
                if isinstance(stg.object_value, str)
                else stg.object_value
            )
            order_key    = doc.get("_id")
            order_status = doc.get("final_status")
            order_date     = doc.get("date")
            restaurant_src = (doc.get("restaurant") or {}).get("id")
            user_src       = (doc.get("user") or {}).get("id")

            rows.append({
                "order_key": order_key,
                "order_status": order_status,
                "restaurant_src": restaurant_src,
                "user_src": user_src,
                "order_date": order_date,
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

            # 3. Фильтрация тех, у кого всё резолвится
            insert_rows = []
            for r in rows:
                restaurant_id = restaurants.get(r["restaurant_src"])
                user_id       = users.get(r["user_src"])
                timestamp_id  = timestamps.get(datetime.fromisoformat(r["order_date"]))
                if None in (restaurant_id, user_id, timestamp_id):
                    continue
                insert_rows.append((
                    r["order_key"], r["order_status"],
                    restaurant_id, timestamp_id, user_id,
                ))

            if not insert_rows:
                return

            # Один INSERT со всеми строками через unnest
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
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM dds.dm_orders d
                        WHERE d.order_key = u.order_key
                    );
                """,
                {
                    "order_keys":     [r[0] for r in insert_rows],
                    "order_statuses": [r[1] for r in insert_rows],
                    "restaurant_ids": [r[2] for r in insert_rows],
                    "timestamp_ids":  [r[3] for r in insert_rows],
                    "user_ids":       [r[4] for r in insert_rows],
                },
            )


class OrdersLoader:
    WF_KEY = "orders_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    BATCH_LIMIT = 20

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = OrdersDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_orders(self):
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True # STG читаем в autocommit: каждый SELECT - своя короткая транзакция
            stg = OrdersStgRepository(stg_conn)
            
            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={self.LAST_LOADED_ID_KEY: -1},
                )

            last_loaded = int(wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY])
            
            while True:
                load_queue = stg.list_orders(last_loaded, self.BATCH_LIMIT)
                self.log.info(f"Found {len(load_queue)} orders to load.")
                if not load_queue:
                    self.log.info("Quitting.")
                    break
            
                self.dds.insert_orders(dest_conn, load_queue)

                last_loaded = max(t.id for t in load_queue)
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit() # фиксируем батч для консистентности: вставки + сдвиг прогресса

            self.log.info(f"Load finished on {last_loaded}")