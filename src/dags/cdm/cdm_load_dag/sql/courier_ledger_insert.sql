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