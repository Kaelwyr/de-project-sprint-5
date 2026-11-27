import logging
from datetime import date
from typing import List, Optional, Tuple

from psycopg import Connection

from cdm.cdm_settings_repository import CdmEtlSettingsRepository, EtlSetting
from lib import PgConnect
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
        self, last_loaded_id: int, batch_max_id: int
    ) -> int:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                    WITH affected AS (
                        SELECT DISTINCT
                            r.restaurant_id,
                            t.ts::date AS settlement_date
                        FROM dds.dm_orders o
                        JOIN dds.dm_timestamps t ON t.id = o.timestamp_id
                        JOIN dds.dm_restaurants r
                          ON r.restaurant_id = (
                              SELECT restaurant_id
                              FROM dds.dm_restaurants
                              WHERE id = o.restaurant_id
                          )
                         AND r.active_to = '2099-12-31'::timestamp
                        WHERE o.id  > %(last_loaded)s
                          AND o.id <= %(batch_max)s
                          AND o.order_status = 'CLOSED'
                    )
                    INSERT INTO cdm.dm_settlement_report
                        (restaurant_id, restaurant_name, settlement_date,
                         orders_count, orders_total_sum,
                         orders_bonus_payment_sum, orders_bonus_granted_sum,
                         order_processing_fee, restaurant_reward_sum)
                    SELECT
                        r.restaurant_id,
                        r.restaurant_name,
                        t.ts::date                                                       AS settlement_date,
                        count(DISTINCT o.id)::int                                        AS orders_count,
                        coalesce(sum(f.total_sum),     0)::numeric(14, 2)                AS orders_total_sum,
                        coalesce(sum(f.bonus_payment), 0)::numeric(14, 2)                AS orders_bonus_payment_sum,
                        coalesce(sum(f.bonus_grant),   0)::numeric(14, 2)                AS orders_bonus_granted_sum,
                        (coalesce(sum(f.total_sum), 0) * 0.25)::numeric(14, 2)           AS order_processing_fee,
                        (coalesce(sum(f.total_sum), 0)
                            - coalesce(sum(f.bonus_payment), 0)
                            - coalesce(sum(f.total_sum), 0) * 0.25
                        )::numeric(14, 2)                                                AS restaurant_reward_sum
                    FROM dds.fct_product_sales AS f
                    JOIN dds.dm_orders      AS o ON o.id = f.order_id
                    JOIN dds.dm_timestamps  AS t ON t.id = o.timestamp_id
                    JOIN dds.dm_restaurants AS r
                      ON r.restaurant_id = (
                          SELECT restaurant_id
                          FROM dds.dm_restaurants
                          WHERE id = o.restaurant_id
                      )
                     AND r.active_to = '2099-12-31'::timestamp
                    JOIN affected a
                      ON a.restaurant_id   = r.restaurant_id
                     AND a.settlement_date = t.ts::date
                    WHERE o.order_status = 'CLOSED'
                    GROUP BY
                        r.restaurant_id,
                        r.restaurant_name,
                        t.ts::date
                    ON CONFLICT (restaurant_id, settlement_date) DO UPDATE
                    SET
                        restaurant_name          = EXCLUDED.restaurant_name,
                        orders_count             = EXCLUDED.orders_count,
                        orders_total_sum         = EXCLUDED.orders_total_sum,
                        orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
                        orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
                        order_processing_fee     = EXCLUDED.order_processing_fee,
                        restaurant_reward_sum    = EXCLUDED.restaurant_reward_sum;
                """,
                {"last_loaded": last_loaded_id, "batch_max": batch_max_id},
            )
            return cur.rowcount


class SettlementReportLoader:
    WF_KEY = "settlement_report_cdm_workflow"
    LAST_LOADED_ORDER_ID_KEY = "last_loaded_order_id"
    BATCH_LIMIT = 500

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: logging.Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.settings_repository = CdmEtlSettingsRepository()
        self.log = log

    def load_settlement_report(self) -> None:
        with self.pg_dest.connection() as dest_conn:
            repo = SettlementReportDestRepository(dest_conn)

            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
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

                affected = repo.upsert_affected_reports(last_loaded, batch_max)
                self.log.info(
                    f"Batch ({last_loaded}, {batch_max}]: "
                    f"{affected} report rows upserted."
                )

                last_loaded = batch_max
                wf_setting.workflow_settings[self.LAST_LOADED_ORDER_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit()

            self.log.info(f"Settlement report load finished on order_id={last_loaded}")