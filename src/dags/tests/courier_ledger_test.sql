-- Тестовые данные должны находится в источнике
INSERT INTO public_test.testing_result (test_date_time, test_name, test_result)
SELECT
    now() AT TIME ZONE 'UTC' AS test_date_time,
    'courier_ledger_test'    AS test_name,
    NOT EXISTS (
        SELECT 1
        FROM public_test.dm_courier_ledger_actual a
        FULL OUTER JOIN public_test.dm_courier_ledger_expected e
            ON  a.courier_id       = e.courier_id
            AND a.settlement_year  = e.settlement_year
            AND a.settlement_month = e.settlement_month
        WHERE
            a.courier_id IS NULL
            OR e.courier_id IS NULL
            OR a.courier_name         IS DISTINCT FROM e.courier_name
            OR a.orders_count         IS DISTINCT FROM e.orders_count
            OR a.orders_total_sum     IS DISTINCT FROM e.orders_total_sum
            OR a.rate_avg             IS DISTINCT FROM e.rate_avg
            OR a.order_processing_fee IS DISTINCT FROM e.order_processing_fee
            OR a.courier_order_sum    IS DISTINCT FROM e.courier_order_sum
            OR a.courier_tips_sum     IS DISTINCT FROM e.courier_tips_sum
            OR a.courier_reward_sum   IS DISTINCT FROM e.courier_reward_sum
    ) AS test_result;

-- Вывод результата теста
SELECT * FROM test_result WHERE test_name = 'courier_ledger_test' 
ORDER BY test_date_time DESC 
LIMIT 1;