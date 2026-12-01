import logging
from typing import Optional, Tuple

from psycopg import Connection

from lib import EtlSettingsRepository, EtlSetting, PgConnect, read_sql_query
from lib.dict_util import json2str


class CourierLedgerDestRepository:

    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def get_batch_max_delivery_id(
        self, last_loaded_id: int, limit: int
    ) -> Optional[int]:
        """Максимальный fct_deliveries.id в текущем батче (id > last_loaded LIMIT)."""
        with self._conn.cursor() as cur:
            cur.execute(
                """
                    SELECT max(id)
                    FROM (
                        SELECT id FROM dds.fct_deliveries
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
    ) -> Tuple[int, int]:
        """
        Пересчитывает витрину для всех пар (courier_id, year, month), затронутых
        батчем fct_deliveries в (last_loaded_id, batch_max_id].

        Сначала считает всё в TEMP TABLE, потом:
        - INSERT только для новых (courier, year, month) — sequence id тратится
          только на реально новые строки (без «скачков» при upsert);
        - UPDATE для существующих — sequence не тратится.

        Возвращает (inserted, updated).
        """
        with self._conn.cursor() as cur:
            # 1. Расчёт в TEMP TABLE
            sql_path = f"{parent_path}/sql/courier_ledger_create_temp_tbl.sql"
            query = read_sql_query(sql_path)
            params = {"last_loaded": last_loaded_id, "batch_max": batch_max_id}
            cur.execute(query, params)
            
            # 2. INSERT только новых
            sql_path = f"{parent_path}/sql/courier_ledger_insert.sql"
            query = read_sql_query(sql_path)
            cur.execute(query)
            inserted = cur.rowcount
            
            # UPDATE существующих 
            sql_path = f"{parent_path}/sql/courier_ledger_update.sql"
            query = read_sql_query(sql_path)
            cur.execute(query)
            updated = cur.rowcount

            return inserted, updated


class CourierLedgerLoader:
    WF_KEY = "courier_ledger_cdm_workflow"
    LAST_LOADED_DELIVERY_ID_KEY = "last_loaded_delivery_id"
    BATCH_LIMIT = 500
    SCHEMA = 'cdm'

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: logging.Logger, parent_path: str) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.settings_repository = EtlSettingsRepository()
        self.log = log
        self.parent_path = parent_path


    def load_courier_ledger(self) -> None:
        with self.pg_dest.connection() as dest_conn:
            repo = CourierLedgerDestRepository(dest_conn)

            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY, self.SCHEMA)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={},
                )

            last_loaded = int(
                wf_setting.workflow_settings.get(self.LAST_LOADED_DELIVERY_ID_KEY, -1)
            )

            while True:
                batch_max = repo.get_batch_max_delivery_id(last_loaded, self.BATCH_LIMIT)
                if batch_max is None:
                    self.log.info(f"No more deliveries after id={last_loaded}. Quitting.")
                    break

                inserted, updated = repo.upsert_affected_reports(last_loaded, batch_max, self.parent_path)
                self.log.info(
                    f"Batch ({last_loaded}, {batch_max}]: inserted={inserted}, updated={updated}."
                )

                last_loaded = batch_max
                wf_setting.workflow_settings[self.LAST_LOADED_DELIVERY_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn, wf_setting.workflow_key, json2str(wf_setting.workflow_settings), self.SCHEMA
                )
                dest_conn.commit()

            self.log.info(f"Courier ledger load finished on delivery_id={last_loaded}")
