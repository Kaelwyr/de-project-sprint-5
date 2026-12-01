import logging
from datetime import date
from typing import  Optional, Tuple

from psycopg import Connection

from lib import EtlSettingsRepository, EtlSetting, PgConnect, read_sql_query
from lib.dict_util import json2str


ReportKey = Tuple[str, date]


class SettlementReportDestRepository:

    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def get_batch_max_order_id(
        self, last_loaded_id: int, limit: int
    ) -> Optional[int]:
        """Максимальный dm_orders.id в текущем батче (id > last_loaded LIMIT)."""
        with self._conn.cursor() as cur:
            cur.execute(
                """
                    SELECT max(id)
                    FROM (
                        SELECT id FROM dds.dm_orders
                        WHERE id > %(last_loaded)s
                        ORDER BY id
                        LIMIT %(limit)s
                    ) x
                """,
                {"last_loaded": last_loaded_id, "limit": limit},
            )
            row = cur.fetchone()
            return row[0] if row else None

    def upsert_affected_reports(
        self, last_loaded_id: int, batch_max_id: int, parent_path: str
    ) -> int:
        with self._conn.cursor() as cur:
            sql_path = f"{parent_path}/sql/settlement_report_upsert.sql"
            sql = read_sql_query(sql_path)
            params = {"last_loaded": last_loaded_id, "batch_max": batch_max_id}
            cur.execute(sql, params)
            return cur.rowcount


class SettlementReportLoader:
    WF_KEY = "settlement_report_cdm_workflow"
    LAST_LOADED_ORDER_ID_KEY = "last_loaded_order_id"
    BATCH_LIMIT = 500
    SCHEMA = 'cdm'

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: logging.Logger, parent_path: str) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.settings_repository = EtlSettingsRepository()
        self.log = log
        self.parent_path = parent_path

    def load_settlement_report(self) -> None:
        with self.pg_dest.connection() as dest_conn:
            repo = SettlementReportDestRepository(dest_conn)

            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY, self.SCHEMA)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={},
                )

            last_loaded = int(
                wf_setting.workflow_settings.get(self.LAST_LOADED_ORDER_ID_KEY, -1)
            )

            while True:
                batch_max = repo.get_batch_max_order_id(last_loaded, self.BATCH_LIMIT)
                if batch_max is None:
                    self.log.info(f"No more orders after id={last_loaded}. Quitting.")
                    break

                affected = repo.upsert_affected_reports(last_loaded, batch_max, self.parent_path)
                self.log.info(
                    f"Batch ({last_loaded}, {batch_max}]: "
                    f"{affected} report rows upserted."
                )

                last_loaded = batch_max
                wf_setting.workflow_settings[self.LAST_LOADED_ORDER_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn, wf_setting.workflow_key, json2str(wf_setting.workflow_settings), self.SCHEMA
                )
                dest_conn.commit()

            self.log.info(f"Settlement report load finished on order_id={last_loaded}")