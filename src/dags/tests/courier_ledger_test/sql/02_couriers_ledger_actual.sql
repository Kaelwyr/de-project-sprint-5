CREATE TEMP TABLE _ledger_calc ON COMMIT DROP AS
WITH affected AS (
    SELECT DISTINCT
        f.courier_id,
        t."year"  AS settlement_year,
        t."month" AS settlement_month
    FROM public_test.fct_deliveries f
    JOIN public_test.dm_timestamps t ON t.id = f.order_ts_id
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
    FROM public_test.fct_deliveries f
    JOIN public_test.dm_timestamps t ON t.id = f.order_ts_id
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
    FROM public_test.fct_product_sales ps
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
),
per_order_payout AS (
    SELECT
        m.courier_id,
        m.settlement_year,
        m.settlement_month,
    CASE
        WHEN a.rate_avg IS NULL THEN NULL
        WHEN a.rate_avg < 4.0 THEN GREATEST(m.order_total_sum * 0.05, 100)
        WHEN a.rate_avg < 4.5 THEN GREATEST(m.order_total_sum * 0.07, 150)
        WHEN a.rate_avg < 4.9 THEN GREATEST(m.order_total_sum * 0.08, 175)
        ELSE                       GREATEST(m.order_total_sum * 0.10, 200)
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
        coalesce(sum(courier_order_payout), 0)::numeric(14,2) AS courier_order_sum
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
    (a.orders_total_sum * 0.25)::numeric(14,2) AS order_processing_fee,
    p.courier_order_sum,
    a.courier_tips_sum,
    (p.courier_order_sum + a.courier_tips_sum * 0.95)::numeric(14,2) AS courier_reward_sum
FROM agg a
JOIN payout_agg       p ON p.courier_id       = a.courier_id
                        AND p.settlement_year  = a.settlement_year
                        AND p.settlement_month = a.settlement_month
JOIN public_test.dm_couriers  c ON c.id = a.courier_id;

-- insert
INSERT INTO public_test.dm_courier_ledger_actual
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
    FROM public_test.dm_courier_ledger_actual l
    WHERE l.courier_id       = lc.courier_id
        AND l.settlement_year  = lc.settlement_year
        AND l.settlement_month = lc.settlement_month
);

-- update
UPDATE public_test.dm_courier_ledger_actual l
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