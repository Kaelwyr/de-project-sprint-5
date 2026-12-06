-- ---------- Сравнение + запись в testing_result ----------
INSERT INTO public_test.testing_result (test_date_time, test_name, test_result)
SELECT
    now() AT TIME ZONE 'UTC',
    'courier_ledger_test',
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
    );

-- ---------- Результат и diff ----------
SELECT * FROM public_test.testing_result
WHERE test_name = 'courier_ledger_test'
ORDER BY id DESC
LIMIT 1;

-- Diff: пусто → actual == expected
SELECT
    COALESCE(a.courier_id, e.courier_id) AS courier_id,
    COALESCE(a.settlement_year,  e.settlement_year)  AS yr,
    COALESCE(a.settlement_month, e.settlement_month) AS mn,
    a.orders_count AS a_cnt, e.orders_count AS e_cnt,
    a.orders_total_sum AS a_sum, e.orders_total_sum AS e_sum,
    a.rate_avg AS a_rate, e.rate_avg AS e_rate,
    a.courier_order_sum AS a_ord, e.courier_order_sum AS e_ord,
    a.courier_reward_sum AS a_rw, e.courier_reward_sum AS e_rw
FROM public_test.dm_courier_ledger_actual a
FULL OUTER JOIN public_test.dm_courier_ledger_expected e
    ON  a.courier_id       = e.courier_id
    AND a.settlement_year  = e.settlement_year
    AND a.settlement_month = e.settlement_month
WHERE
    a.courier_id IS NULL OR e.courier_id IS NULL
    OR a.courier_name         IS DISTINCT FROM e.courier_name
    OR a.orders_count         IS DISTINCT FROM e.orders_count
    OR a.orders_total_sum     IS DISTINCT FROM e.orders_total_sum
    OR a.rate_avg             IS DISTINCT FROM e.rate_avg
    OR a.order_processing_fee IS DISTINCT FROM e.order_processing_fee
    OR a.courier_order_sum    IS DISTINCT FROM e.courier_order_sum
    OR a.courier_tips_sum     IS DISTINCT FROM e.courier_tips_sum
    OR a.courier_reward_sum   IS DISTINCT FROM e.courier_reward_sum
ORDER BY 1, 2, 3;

-- очищаем таблицы с тестовыми данными
drop table if exists public_test.dm_restaurants CASCADE;
drop table if exists public_test.dm_users CASCADE;
drop table if exists public_test.dm_products CASCADE;
drop table if exists public_test.dm_timestamps CASCADE;
drop table if exists public_test.dm_orders CASCADE;
drop table if exists public_test.fct_product_sales CASCADE;
drop table if exists public_test.dm_couriers CASCADE;
drop table if exists public_test.fct_deliveries CASCADE;