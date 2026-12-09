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