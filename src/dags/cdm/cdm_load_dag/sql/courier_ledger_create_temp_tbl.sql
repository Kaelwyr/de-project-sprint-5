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