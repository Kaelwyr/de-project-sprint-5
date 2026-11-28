import logging
from typing import Optional, Tuple

from psycopg import Connection

from cdm.cdm_settings_repository import CdmEtlSettingsRepository, EtlSetting
from lib import PgConnect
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
        self, last_loaded_id: int, batch_max_id: int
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
            cur.execute(
                """
                    CREATE TEMP TABLE _ledger_calc ON COMMIT DROP AS
                    WITH affected AS (
                        SELECT DISTINCT
                            f.courier_id,
                            t."year"  AS settlement_year,
                            t."month" AS settlement_month
                        FROM dds.fct_deliveries f
                        JOIN dds.dm_timestamps t ON t.id = f.order_ts_id
                        WHERE f.id >  %(last_loaded)s
                          AND f.id <= %(batch_max)s
                    ),
                    -- Все доставки, попадающие в затронутые (courier, year, month).
                    -- Нужны ВСЕ доставки месяца, а не только из батча — иначе
                    -- суммы за месяц будут неполными.
                    monthly_deliveries AS (
                        SELECT
                            f.courier_id,
                            t."year"  AS settlement_year,
                            t."month" AS settlement_month,
                            f.order_id,
                            f.rate,
                            f.tip_sum
                        FROM dds.fct_deliveries f
                        JOIN dds.dm_timestamps t ON t.id = f.order_ts_id
                        JOIN affected a
                          ON a.courier_id       = f.courier_id
                         AND a.settlement_year  = t."year"
                         AND a.settlement_month = t."month"
                    ),
                    -- Стоимость заказа — SUM по fct_product_sales, но уже
                    -- для ВСЕХ заказов, попавших в monthly_deliveries.
                    order_totals AS (
                        SELECT
                            ps.order_id,
                            coalesce(sum(ps.total_sum), 0)::numeric(14,2) AS order_total_sum
                        FROM dds.fct_product_sales ps
                        WHERE ps.order_id IN (SELECT order_id FROM monthly_deliveries)
                        GROUP BY ps.order_id
                    ),
                    monthly_deliveries_with_totals AS (
                        SELECT
                            md.courier_id,
                            md.settlement_year,
                            md.settlement_month,
                            md.rate,
                            md.tip_sum,
                            coalesce(ot.order_total_sum, 0) AS order_total_sum
                        FROM monthly_deliveries md
                        LEFT JOIN order_totals ot ON ot.order_id = md.order_id
                    ),
                    agg AS (
                        SELECT
                            courier_id,
                            settlement_year,
                            settlement_month,
                            count(*)::int                                            AS orders_count,
                            coalesce(sum(order_total_sum), 0)::numeric(14,2)         AS orders_total_sum,
                            avg(rate) FILTER (WHERE rate IS NOT NULL)::numeric(3,2)  AS rate_avg,
                            coalesce(sum(tip_sum), 0)::numeric(14,2)                 AS courier_tips_sum
                        FROM monthly_deliveries_with_totals
                        GROUP BY courier_id, settlement_year, settlement_month
                        HAVING count(rate) > 0
                    ),
                    per_order_payout AS (
                        SELECT
                            m.courier_id,
                            m.settlement_year,
                            m.settlement_month,
                            CASE
                                WHEN a.rate_avg < 4.0 THEN GREATEST(m.order_total_sum * 0.05, 100)
                                WHEN a.rate_avg < 4.5 THEN GREATEST(m.order_total_sum * 0.07, 200)
                                WHEN a.rate_avg < 4.9 THEN GREATEST(m.order_total_sum * 0.08, 500)
                                ELSE                       GREATEST(m.order_total_sum * 0.10, 700)
                            END::numeric(14,2) AS courier_order_payout
                        FROM monthly_deliveries_with_totals m
                        JOIN agg a
                          ON a.courier_id       = m.courier_id
                         AND a.settlement_year  = m.settlement_year
                         AND a.settlement_month = m.settlement_month
                    ),
                    payout_agg AS (
                        SELECT
                            courier_id,
                            settlement_year,
                            settlement_month,
                            sum(courier_order_payout)::numeric(14,2) AS courier_order_sum
                        FROM per_order_payout
                        GROUP BY courier_id, settlement_year, settlement_month
                    )
                    SELECT
                        c.courier_id,
                        c.courier_name,
                        a.settlement_year,
                        a.settlement_month,
                        a.orders_count,
                        a.orders_total_sum,
                        a.rate_avg,
                        (a.orders_total_sum * 0.25)::numeric(14,2)                        AS order_processing_fee,
                        p.courier_order_sum,
                        a.courier_tips_sum,
                        (p.courier_order_sum + a.courier_tips_sum * 0.95)::numeric(14,2)  AS courier_reward_sum
                    FROM agg a
                    JOIN payout_agg       p ON p.courier_id       = a.courier_id
                                           AND p.settlement_year  = a.settlement_year
                                           AND p.settlement_month = a.settlement_month
                    JOIN dds.dm_couriers  c ON c.id = a.courier_id;
                """,
                {"last_loaded": last_loaded_id, "batch_max": batch_max_id},
            )

            # 2. INSERT только новых
            cur.execute(
                """
                    INSERT INTO cdm.dm_courier_ledger
                        (courier_id, courier_name,
                         settlement_year, settlement_month,
                         orders_count, orders_total_sum, rate_avg,
                         order_processing_fee,
                         courier_order_sum, courier_tips_sum, courier_reward_sum)
                    SELECT
                        lc.courier_id, lc.courier_name,
                        lc.settlement_year, lc.settlement_month,
                        lc.orders_count, lc.orders_total_sum, lc.rate_avg,
                        lc.order_processing_fee,
                        lc.courier_order_sum, lc.courier_tips_sum, lc.courier_reward_sum
                    FROM _ledger_calc lc
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM cdm.dm_courier_ledger l
                        WHERE l.courier_id       = lc.courier_id
                          AND l.settlement_year  = lc.settlement_year
                          AND l.settlement_month = lc.settlement_month
                    );
                """
            )
            inserted = cur.rowcount

            # UPDATE существующих 
            cur.execute(
                """
                    UPDATE cdm.dm_courier_ledger l
                    SET
                        courier_name         = lc.courier_name,
                        orders_count         = lc.orders_count,
                        orders_total_sum     = lc.orders_total_sum,
                        rate_avg             = lc.rate_avg,
                        order_processing_fee = lc.order_processing_fee,
                        courier_order_sum    = lc.courier_order_sum,
                        courier_tips_sum     = lc.courier_tips_sum,
                        courier_reward_sum   = lc.courier_reward_sum
                    FROM _ledger_calc lc
                    WHERE l.courier_id       = lc.courier_id
                      AND l.settlement_year  = lc.settlement_year
                      AND l.settlement_month = lc.settlement_month;
                """
            )
            updated = cur.rowcount

            return inserted, updated


class CourierLedgerLoader:
    WF_KEY = "courier_ledger_cdm_workflow"
    LAST_LOADED_DELIVERY_ID_KEY = "last_loaded_delivery_id"
    BATCH_LIMIT = 500

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: logging.Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.settings_repository = CdmEtlSettingsRepository()
        self.log = log

    def load_courier_ledger(self) -> None:
        with self.pg_dest.connection() as dest_conn:
            repo = CourierLedgerDestRepository(dest_conn)

            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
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

                inserted, updated = repo.upsert_affected_reports(last_loaded, batch_max)
                self.log.info(
                    "Batch (%s, %s]: inserted=%d, updated=%d.",
                    last_loaded, batch_max, inserted, updated,
                )

                last_loaded = batch_max
                wf_setting.workflow_settings[self.LAST_LOADED_DELIVERY_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit()

            self.log.info(f"Courier ledger load finished on delivery_id={last_loaded}")