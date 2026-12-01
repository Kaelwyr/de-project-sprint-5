from datetime import datetime
import json
from logging import Logger
from typing import List

from lib import PgConnect, EtlSettingsRepository, EtlSetting
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from decimal import Decimal


class DeliveryObj(BaseModel):
    id: int
    object_id: str
    object_value: str
    restaurant_id: str
    update_ts: datetime


class DeliveriesStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def list_deliveries(
        self, threshold_ts: datetime, threshold_id: int, limit: int
    ) -> List[DeliveryObj]:
        with self._conn.cursor(row_factory=class_row(DeliveryObj)) as cur:
            cur.execute(
                """
                    SELECT id, object_id, object_value, restaurant_id, update_ts
                    FROM stg.deliveriessystem_deliveries
                    WHERE (update_ts, id) > (%(threshold_ts)s, %(threshold_id)s)
                    ORDER BY update_ts ASC, id ASC
                    LIMIT %(limit)s;
                """,
                {
                    "threshold_ts": threshold_ts,
                    "threshold_id": threshold_id,
                    "limit": limit,
                },
            )
            return cur.fetchall()


class DeliveriesDestRepository:

    def insert_deliveries(
        self, conn: Connection, deliveries: List[DeliveryObj], log: Logger
    ) -> None:
        if not deliveries:
            return

        rows = []
        for stg in deliveries:
            doc = (
                json.loads(stg.object_value)
                if isinstance(stg.object_value, str)
                else stg.object_value
            )
            rows.append({
                "delivery_id":   doc.get("delivery_id"),     # бизнес-ключ доставки
                "order_key":     doc.get("order_id"),        # бизнес-ключ заказа
                "restaurant_key": stg.restaurant_id,         # бизнес-ключ ресторана
                "courier_id":    doc.get("courier_id"),      # бизнес-ключ курьера
                "address":       doc.get("address"),
                "order_ts":      doc.get("order_ts"),
                "delivery_ts":   doc.get("delivery_ts"),
                "rate":    Decimal(str(doc["rate"])) if doc.get("rate") is not None else None,
                "tip_sum": Decimal(str(doc.get("tip_sum") or 0)),
            })

        if not rows:
            return

        with conn.cursor() as cur:
            # 1. Справочник курьеров
            cur.execute(
                "SELECT courier_id, id FROM dds.dm_couriers "
                "WHERE courier_id = ANY(%(ids)s)",
                {"ids": [r["courier_id"] for r in rows if r["courier_id"] is not None]},
            )
            couriers = dict(cur.fetchall())

            # 2. Заказы: пара (order_key, restaurant_key) → (order_id, restaurant_id)
            #    оба int (суррогатные). Матчим строго по паре, чтобы не поймать чужой order_id, если один order_key встречается у разных ресторанов.
            cur.execute(
                """
                    WITH pairs AS (
                        SELECT u.order_key, u.restaurant_key
                        FROM unnest(
                            %(order_keys)s::varchar[],
                            %(restaurant_keys)s::varchar[]
                        ) AS u(order_key, restaurant_key)
                    )
                    SELECT
                        o.order_key,
                        r.restaurant_id  AS restaurant_key,
                        o.id             AS order_id,
                        o.restaurant_id  AS restaurant_id
                    FROM dds.dm_orders o
                    JOIN dds.dm_restaurants r ON r.id = o.restaurant_id
                    JOIN pairs p ON p.order_key = o.order_key AND p.restaurant_key = r.restaurant_id
                """,
                {
                    "order_keys":      [r["order_key"]      for r in rows],
                    "restaurant_keys": [r["restaurant_key"] for r in rows],
                },
            )
            orders = {(row[0], row[1]): (row[2], row[3]) for row in cur.fetchall()}

            # 3. Timestamps: и order_ts, и delivery_ts из одного dm_timestamps
            ts_set = set()
            for r in rows:
                if r["order_ts"]:
                    ts_set.add(datetime.fromisoformat(r["order_ts"]))
                if r["delivery_ts"]:
                    ts_set.add(datetime.fromisoformat(r["delivery_ts"]))
            cur.execute(
                "SELECT ts, id FROM dds.dm_timestamps WHERE ts = ANY(%(ts)s)",
                {"ts": list(ts_set)},
            )
            timestamps = dict(cur.fetchall())

            # 4. Сборка строк с резолвом FK
            insert_rows = []
            for r in rows:
                order_ts = (
                    datetime.fromisoformat(r["order_ts"]) if r["order_ts"] else None
                )
                delivery_ts = (
                    datetime.fromisoformat(r["delivery_ts"]) if r["delivery_ts"] else None
                )
                order_ts_id    = timestamps.get(order_ts)    if order_ts    else None
                delivery_ts_id = timestamps.get(delivery_ts) if delivery_ts else None
                courier_id     = couriers.get(r["courier_id"]) if r["courier_id"] else None

                # restaurant_id и order_id — суррогатные (int)
                order = orders.get((r["order_key"], r["restaurant_key"]))
                order_id, restaurant_id = order if order else (None, None)

                if None in (order_id, restaurant_id, courier_id,
                            order_ts_id, delivery_ts_id):
                    log.error(
                        "skip delivery %s: order_key=%s restaurant_key=%s courier_key=%s "
                        "order_ts_id=%s delivery_ts_id=%s",
                        r["delivery_id"], r["order_key"], r["restaurant_key"],
                        r["courier_id"], order_ts_id, delivery_ts_id,
                    )
                    continue

                insert_rows.append({
                    "delivery_id":    r["delivery_id"],
                    "order_ts_id":    order_ts_id,      # FK → dm_timestamps (дата заказа)
                    "delivery_ts_id": delivery_ts_id,   # FK → dm_timestamps (дата доставки)
                    "order_id":       order_id,         # FK → dm_orders.id
                    "restaurant_id":  restaurant_id,    # FK → dm_restaurants.id
                    "courier_id":     courier_id,       # FK → dm_couriers.id
                    "address":        r["address"],
                    "rate":           r["rate"],        # NULL допустим
                    "tip_sum":        r["tip_sum"],     # нормализован к 0
                })

            if not insert_rows:
                return

            cur.execute(
                """
                    INSERT INTO dds.fct_deliveries
                        (delivery_id, order_ts_id, delivery_ts_id,
                        order_id, restaurant_id, courier_id,
                        address, rate, tip_sum)
                    SELECT u.*
                    FROM unnest(
                        %(delivery_ids)s::varchar[],
                        %(order_ts_ids)s::int[],
                        %(delivery_ts_ids)s::int[],
                        %(order_ids)s::int[],
                        %(restaurant_ids)s::int[],
                        %(courier_ids)s::int[],
                        %(addresses)s::text[],
                        %(rates)s::numeric(3,2)[],
                        %(tip_sums)s::numeric(14,2)[]
                    ) AS u(delivery_id, order_ts_id, delivery_ts_id,
                        order_id, restaurant_id, courier_id,
                        address, rate, tip_sum)
                    ON CONFLICT (delivery_id) DO UPDATE
                    SET
                        order_ts_id    = EXCLUDED.order_ts_id,
                        delivery_ts_id = EXCLUDED.delivery_ts_id,
                        order_id       = EXCLUDED.order_id,
                        restaurant_id  = EXCLUDED.restaurant_id,
                        courier_id     = EXCLUDED.courier_id,
                        address        = EXCLUDED.address,
                        rate           = EXCLUDED.rate,
                        tip_sum        = EXCLUDED.tip_sum;
                """,
                {
                    "delivery_ids":    [r["delivery_id"]    for r in insert_rows],
                    "order_ts_ids":    [r["order_ts_id"]    for r in insert_rows],
                    "delivery_ts_ids": [r["delivery_ts_id"] for r in insert_rows],
                    "order_ids":       [r["order_id"]       for r in insert_rows],
                    "restaurant_ids":  [r["restaurant_id"]  for r in insert_rows],
                    "courier_ids":     [r["courier_id"]     for r in insert_rows],
                    "addresses":       [r["address"]        for r in insert_rows],
                    "rates":           [r["rate"]           for r in insert_rows],
                    "tip_sums":        [r["tip_sum"]        for r in insert_rows],
                },
            )


class DeliveriesLoader:
    WF_KEY = "deliveries_stg_to_dds_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_update_ts"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    BATCH_LIMIT = 100
    SCHEMA = 'dds'

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = DeliveriesDestRepository()
        self.settings_repository = EtlSettingsRepository()
        self.log = log

    def load_deliveries(self) -> None:
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True
            stg = DeliveriesStgRepository(stg_conn)

            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY, self.SCHEMA)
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
            self.log.info(f"starting from update_ts={last_ts}, id={last_id}")

            while True:
                load_queue = stg.list_deliveries(last_ts, last_id, self.BATCH_LIMIT)
                self.log.info(f"Found {len(load_queue)} deliveries to load.")
                if not load_queue:
                    self.log.info("Quitting.")
                    break

                self.dds.insert_deliveries(dest_conn, load_queue, self.log)

                last = load_queue[-1]
                last_ts, last_id = last.update_ts, last.id

                wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = last_ts.isoformat()
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_id
                self.settings_repository.save_setting(
                    dest_conn, wf_setting.workflow_key,json2str(wf_setting.workflow_settings), self.SCHEMA
                )
                dest_conn.commit()

            self.log.info(f"Load finished on update_ts={last_ts}, id={last_id}")