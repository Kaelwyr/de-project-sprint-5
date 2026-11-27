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


class TimestampObj(BaseModel):
    id: int
    ts: datetime
    year: int
    month: int
    day: int
    date: date
    time: time


class TimestampsStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def list_timestamps(self, timestamps_threshold: id, limit: int) -> List[TimestampObj]:
        with self._conn.cursor(row_factory=class_row(TimestampObj)) as cur:
            print("THRESHOLD:", timestamps_threshold,  type(timestamps_threshold), repr(timestamps_threshold))
            cur.execute(
                """
                    SELECT
                        o.id,                        
                        s_close.close_dttm                       AS ts,
                        EXTRACT(YEAR  FROM s_close.close_dttm)::int AS year,
                        EXTRACT(MONTH FROM s_close.close_dttm)::int AS month,
                        EXTRACT(DAY   FROM s_close.close_dttm)::int AS day,
                        s_close.close_dttm::date                 AS date,
                        s_close.close_dttm::time                 AS time
                    FROM stg.ordersystem_orders AS o
                    CROSS JOIN LATERAL (
                        SELECT (s ->> 'dttm')::timestamp AS close_dttm
                        FROM jsonb_array_elements(o.object_value::jsonb -> 'statuses') AS s
                        WHERE s ->> 'status' IN ('CLOSED','CANCELLED')
                        LIMIT 1
                    ) AS s_close
                    WHERE o.id > %(threshold)s
                        AND o.object_value::jsonb ->> 'final_status' IN ('CLOSED', 'CANCELLED')
                    ORDER BY o.id ASC
                    LIMIT %(limit)s;
                """,
                {"threshold": timestamps_threshold, "limit": limit},
            )
            return cur.fetchall()


class TimestampsDestRepository:
    def insert_timestamps(self, conn: Connection, val: TimestampObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_timestamps (ts, "year", "month", "day", "time", "date")
                    SELECT %(ts)s, %(year)s, %(month)s, %(day)s, %(time)s, %(date)s
                    WHERE NOT EXISTS (
                        SELECT 1 FROM dds.dm_timestamps WHERE ts = %(ts)s
                    );
                """,
                {
                    "ts": val.ts,
                    "year": val.year,
                    "month": val.month,
                    "day": val.day,
                    "time": val.time,
                    "date": val.date,
                },
            )


class TimestampsLoader:
    WF_KEY = "timestamps_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    BATCH_LIMIT = 20

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = TimestampsDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_timestamps(self):
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True # STG читаем в autocommit: каждый SELECT - своя короткая транзакция
            stg = TimestampsStgRepository(stg_conn)
            
            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={self.LAST_LOADED_ID_KEY: -1},
                )

            last_loaded = int(wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY])
            
            while True:
                load_queue = stg.list_timestamps(last_loaded, self.BATCH_LIMIT)
                self.log.info(f"Found {len(load_queue)} timestamps to load.")
                if not load_queue:
                    self.log.info("Quitting.")
                    break
            
                for timestamp in load_queue:
                    self.dds.insert_timestamps(dest_conn, timestamp)

                last_loaded = max(t.id for t in load_queue)
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit() # фиксируем батч для консистентности: вставки + сдвиг прогресса

            self.log.info(f"Load finished on {last_loaded}")