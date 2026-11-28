import json
from logging import Logger
from datetime import datetime, date, time

from dds.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting
from lib import PgConnect
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from typing import List, Any


class OrderTimestampObj(BaseModel):
    id: int
    update_ts: datetime
    ts: datetime
    
class DeliveryTimestampsObj(BaseModel):
    """Оба timestamp'а из одной доставки: дата заказа и дата доставки."""
    id: int
    update_ts: datetime
    order_ts: datetime
    delivery_ts: datetime



class TimestampsStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def list_order_timestamps(self, threshold_ts: datetime, threshold_id: int, limit: int) -> List[OrderTimestampObj]:
        with self._conn.cursor(row_factory=class_row(OrderTimestampObj)) as cur:
            cur.execute(
                """
                    SELECT
                        o.id,
                        o.update_ts,
                        s_close.close_dttm AS ts
                    FROM stg.ordersystem_orders AS o
                    CROSS JOIN LATERAL (
                        SELECT (s ->> 'dttm')::timestamp AS close_dttm
                        FROM jsonb_array_elements(o.object_value::jsonb -> 'statuses') AS s
                        WHERE s ->> 'status' IN ('CLOSED','CANCELLED')
                        LIMIT 1
                    ) AS s_close
                    WHERE (o.update_ts, o.id) > (%(threshold_ts)s, %(threshold_id)s)
                      AND o.object_value::jsonb ->> 'final_status' IN ('CLOSED', 'CANCELLED')
                    ORDER BY o.update_ts ASC, o.id ASC
                    LIMIT %(limit)s;
                """,
                {
                    "threshold_ts": threshold_ts,
                    "threshold_id": threshold_id,
                    "limit": limit,
                },
            )
            return cur.fetchall()
        
    def list_delivery_timestamps(self, threshold_ts: datetime, threshold_id: int, limit: int) -> List[DeliveryTimestampsObj]:
        """
        Возвращает оба timestamp'а доставки:
        - order_ts    — момент оформления заказа (нужен для отчёта по дате заказа);
        - delivery_ts — момент доставки.

        Оба значения затем вставляются в dds.dm_timestamps (NOT EXISTS дедуплицирует совпадения с уже загруженными из ordersystem_orders).
        """
        with self._conn.cursor(row_factory=class_row(DeliveryTimestampsObj)) as cur:
            cur.execute(
                """
                    SELECT
                        d.id,
                        d.update_ts,
                        (d.object_value::jsonb ->> 'order_ts')::timestamp    AS order_ts,
                        (d.object_value::jsonb ->> 'delivery_ts')::timestamp AS delivery_ts
                    FROM stg.deliveriessystem_deliveries AS d
                    WHERE (d.update_ts, d.id) > (%(threshold_ts)s, %(threshold_id)s)
                      AND (d.object_value::jsonb ->> 'order_ts') IS NOT NULL
                      AND (d.object_value::jsonb ->> 'delivery_ts') IS NOT NULL
                    ORDER BY d.update_ts ASC, d.id ASC
                    LIMIT %(limit)s;
                """,
                {
                    "threshold_ts": threshold_ts,
                    "threshold_id": threshold_id,
                    "limit": limit,
                },
            )
            return cur.fetchall()


class TimestampsDestRepository:
    def insert_timestamps(self, conn: Connection, ts: datetime) -> None:
        """
        Вставляет timestamp в dds.dm_timestamps, если его там ещё нет.
        """
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_timestamps (ts, "year", "month", "day", "date", "time")
                    SELECT
                        %(ts)s,
                        EXTRACT(YEAR  FROM %(ts)s)::int,
                        EXTRACT(MONTH FROM %(ts)s)::int,
                        EXTRACT(DAY   FROM %(ts)s)::int,
                        %(ts)s::date,
                        %(ts)s::time
                    WHERE NOT EXISTS (
                        SELECT 1 FROM dds.dm_timestamps WHERE ts = %(ts)s
                    );
                """, {"ts": ts},
            )


class TimestampsLoader:
    ORDER_WF_KEY = "timestamps_orders_stg_to_dds_workflow"
    ORDER_LAST_LOADED_TS_KEY = "last_loaded_update_ts"
    ORDER_LAST_LOADED_ID_KEY = "last_loaded_id"
    
    DELIVERY_WF_KEY = "timestamps_deliveries_stg_to_dds_workflow"
    DELIVERY_LAST_LOADED_TS_KEY = "last_loaded_update_ts"
    DELIVERY_LAST_LOADED_ID_KEY = "last_loaded_id"
    
    BATCH_LIMIT_ORDERS = 100
    BATCH_LIMIT_DELIVERIES = 100

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = TimestampsDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_timestamps(self):
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True
            stg = TimestampsStgRepository(stg_conn)
            self._load_order_timestamps(stg, dest_conn)
            self._load_delivery_timestamps(stg, dest_conn)
    
    
    def _load_order_timestamps(self, stg, dest_conn) -> None:
        wf_setting = self.settings_repository.get_setting(dest_conn, self.ORDER_WF_KEY)
        if not wf_setting:
            wf_setting = EtlSetting(
                id=0,
                workflow_key=self.ORDER_WF_KEY,
                workflow_settings={
                    self.ORDER_LAST_LOADED_TS_KEY: datetime(2022, 1, 1).isoformat(),
                    self.ORDER_LAST_LOADED_ID_KEY: -1,
                },
            )

        last_ts = datetime.fromisoformat(
            wf_setting.workflow_settings[self.ORDER_LAST_LOADED_TS_KEY]
        )
        last_id = int(wf_setting.workflow_settings[self.ORDER_LAST_LOADED_ID_KEY])
        self.log.info(f"[orders] starting from update_ts={last_ts}, id={last_id}")

        while True:
            load_queue = stg.list_order_timestamps(
                last_ts, last_id, self.BATCH_LIMIT_ORDERS
            )
            self.log.info(f"[orders] Found {len(load_queue)} timestamps to load.")
            if not load_queue:
                self.log.info("[orders] Quitting.")
                break

            for row in load_queue:
                self.dds.insert_timestamps(dest_conn, row.ts)

            last = load_queue[-1]
            last_ts = last.update_ts
            last_id = last.id

            wf_setting.workflow_settings[self.ORDER_LAST_LOADED_TS_KEY] = last_ts.isoformat()
            wf_setting.workflow_settings[self.ORDER_LAST_LOADED_ID_KEY] = last_id
            self.settings_repository.save_setting(
                dest_conn,
                wf_setting.workflow_key,
                json2str(wf_setting.workflow_settings),
            )
            dest_conn.commit()

        self.log.info(f"[orders] Load finished on update_ts={last_ts}, id={last_id}")
    
    
    def _load_delivery_timestamps(self, stg, dest_conn) -> None:
        wf_setting = self.settings_repository.get_setting(dest_conn, self.DELIVERY_WF_KEY)
        if not wf_setting:
            wf_setting = EtlSetting(
                id=0,
                workflow_key=self.DELIVERY_WF_KEY,
                workflow_settings={
                    self.DELIVERY_LAST_LOADED_TS_KEY: datetime(2022, 1, 1).isoformat(),
                    self.DELIVERY_LAST_LOADED_ID_KEY: -1,
                },
            )

        last_ts = datetime.fromisoformat(
            wf_setting.workflow_settings[self.DELIVERY_LAST_LOADED_TS_KEY]
        )
        last_id = int(wf_setting.workflow_settings[self.DELIVERY_LAST_LOADED_ID_KEY])
        self.log.info(f"[deliveries] starting from update_ts={last_ts}, id={last_id}")

        while True:
            load_queue = stg.list_delivery_timestamps(
                last_ts, last_id, self.BATCH_LIMIT_DELIVERIES
            )
            self.log.info(f"[deliveries] Found {len(load_queue)} deliveries (2 ts each).")
            if not load_queue:
                self.log.info("[deliveries] Quitting.")
                break

            for row in load_queue:
                self.dds.insert_timestamps(dest_conn, row.order_ts)
                self.dds.insert_timestamps(dest_conn, row.delivery_ts)

            last = load_queue[-1]
            last_ts, last_id = last.update_ts, last.id

            wf_setting.workflow_settings[self.DELIVERY_LAST_LOADED_TS_KEY] = last_ts.isoformat()
            wf_setting.workflow_settings[self.DELIVERY_LAST_LOADED_ID_KEY] = last_id
            self.settings_repository.save_setting(
                dest_conn, wf_setting.workflow_key, json2str(wf_setting.workflow_settings),
            )
            dest_conn.commit()

        self.log.info(f"[deliveries] Load finished on update_ts={last_ts}, id={last_id}")