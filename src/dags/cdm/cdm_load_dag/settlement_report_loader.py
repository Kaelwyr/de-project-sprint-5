import logging
from datetime import date
from typing import List, Optional, Tuple

from psycopg import Connection

from lib import EtlSettingsRepository, EtlSetting, PgConnect, read_sql_query
from lib.dict_util import json2str


ReportKey = Tuple[str, date]


class SettlementReportDestRepository:

    def __init__(self, conn: Connection, log: logging.Logger) -> None:
        self._conn = conn
        self._log = log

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

    def _get_order_ids_in_range(
        self, last_loaded_id: int, batch_max_id: int
    ) -> List[int]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                    SELECT id FROM dds.dm_orders
                    WHERE id > %(last_loaded)s AND id <= %(batch_max)s
                    ORDER BY id
                """,
                {"last_loaded": last_loaded_id, "batch_max": batch_max_id},
            )
            return [row[0] for row in cur.fetchall()]

    def upsert_affected_reports(
        self, last_loaded_id: int, batch_max_id: int, parent_path: str
    ) -> Tuple[int, int]:
        """Upsert отчётов по заказам из диапазона (last_loaded_id, batch_max_id].

        Сначала — пакетный upsert. Если падает (например, check-constraint
        на конкретной строке), откатывается к savepoint'у и повторяет
        upsert по одному заказу в отдельном SAVEPOINT, пропуская «плохие»
        заказы и логируя их.

        Returns:
            (upserted_rows, skipped_orders)
        """
        sql_path = f"{parent_path}/sql/settlement_report_upsert.sql"
        sql = read_sql_query(sql_path)

        # 1. Пытаемся выполнить весь батч за один раз — быстро.
        params = {"last_loaded": last_loaded_id, "batch_max": batch_max_id}
        with self._conn.cursor() as cur:
            cur.execute("SAVEPOINT batch_sp")
            try:
                cur.execute(sql, params)
                affected = max(cur.rowcount, 0)
                cur.execute("RELEASE SAVEPOINT batch_sp")
                return affected, 0
            except Exception as batch_exc:
                cur.execute("ROLLBACK TO SAVEPOINT batch_sp")
                cur.execute("RELEASE SAVEPOINT batch_sp")
                self._log.warning(
                    f"Batch ({last_loaded_id}, {batch_max_id}] failed: "
                    f"{batch_exc}. Falling back to per-order upsert."
                )

        # 2. Fallback: по одному заказу, каждый — в собственном SAVEPOINT.
        #    Это позволяет «плохим» заказам откатиться, не убивая соседей.
        order_ids = self._get_order_ids_in_range(last_loaded_id, batch_max_id)
        upserted = 0
        skipped = 0

        for order_id in order_ids:
            with self._conn.cursor() as cur:
                cur.execute("SAVEPOINT order_sp")
                try:
                    cur.execute(
                        sql,
                        {"last_loaded": order_id - 1, "batch_max": order_id},
                    )
                    upserted += max(cur.rowcount, 0)
                    cur.execute("RELEASE SAVEPOINT order_sp")
                except Exception as order_exc:
                    cur.execute("ROLLBACK TO SAVEPOINT order_sp")
                    cur.execute("RELEASE SAVEPOINT order_sp")
                    skipped += 1
                    self._log.error(
                        f"Skipping order_id={order_id} due to error: {order_exc}"
                    )

        return upserted, skipped


class SettlementReportLoader:
    WF_KEY = "settlement_report_cdm_workflow"
    LAST_LOADED_ORDER_ID_KEY = "last_loaded_order_id"
    BATCH_LIMIT = 500
    SCHEMA = 'cdm'

    def __init__(
        self,
        pg_stg: PgConnect,
        pg_dest: PgConnect,
        log: logging.Logger,
        parent_path: str,
    ) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.settings_repository = EtlSettingsRepository()
        self.log = log
        self.parent_path = parent_path

    def load_settlement_report(self) -> None:
        with self.pg_dest.connection() as dest_conn:
            repo = SettlementReportDestRepository(dest_conn, self.log)

            wf_setting = self.settings_repository.get_setting(
                dest_conn, self.WF_KEY, self.SCHEMA
            )
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={},
                )

            last_loaded = int(
                wf_setting.workflow_settings.get(self.LAST_LOADED_ORDER_ID_KEY, -1)
            )

            total_upserted = 0
            total_skipped = 0

            while True:
                batch_max = repo.get_batch_max_order_id(last_loaded, self.BATCH_LIMIT)
                if batch_max is None:
                    self.log.info(f"No more orders after id={last_loaded}. Quitting.")
                    break

                affected, skipped = repo.upsert_affected_reports(
                    last_loaded, batch_max, self.parent_path
                )
                total_upserted += affected
                total_skipped += skipped
                self.log.info(
                    f"Batch ({last_loaded}, {batch_max}]: "
                    f"{affected} report rows upserted, "
                    f"{skipped} order(s) skipped."
                )

                # Двигаем watermark даже если были ошибки —
                # иначе «плохой» заказ заблокирует прогресс.
                last_loaded = batch_max
                wf_setting.workflow_settings[
                    self.LAST_LOADED_ORDER_ID_KEY
                ] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                    self.SCHEMA,
                )
                dest_conn.commit()

            self.log.info(
                f"Settlement report load finished on order_id={last_loaded}. "
                f"Total upserted: {total_upserted}, skipped orders: {total_skipped}."
            )