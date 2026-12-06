-- ============================================================
-- Тестовые данные для витрины cdm.dm_courier_ledger.
-- Запускать ПЕРЕД триггером CDM-DAG.
-- Покрытие: 8 кейсов, 4 минимума ТЗ (100/150/175/200),
-- границы 4.5 / 4.9, overnight order, NULL-rates.
-- ============================================================


-- ---------- 1. Couriers (8 кейсов) ----------
INSERT INTO public_test.dm_couriers (courier_id, courier_name) VALUES
    ('test_courier_mixed_rates',      'Mixed Rates'),
    ('test_courier_top_rate',         'Top Rate'),
    ('test_courier_min_payout',       'Min Payout'),
    ('test_courier_boundary_4_5',     'Boundary 4 5'),
    ('test_courier_boundary_4_9',     'Boundary 4 9'),
    ('test_courier_overnight_order',  'Overnight Order'),
    ('test_courier_mixed_null_rates', 'Mixed Null Rates'),
    ('test_courier_all_null_rates',   'All Null Rates');

-- ---------- 2. User ----------
INSERT INTO public_test.dm_users (user_id, user_name, user_login)
VALUES ('test_user_01', 'Test User', 'test_user');

-- ---------- 3. Restaurant (id без default → MAX+1) ----------
INSERT INTO public_test.dm_restaurants
    (id, restaurant_id, restaurant_name, active_from, active_to)
VALUES (
    (SELECT COALESCE(MAX(id), 0) + 1 FROM public_test.dm_restaurants),
    'test_restaurant_01', 'Test Restaurant',
    '2022-01-01 00:00:00', '2099-12-31'
);

-- ---------- 4. Products ----------
INSERT INTO public_test.dm_products
    (product_id, product_name, product_price, active_from, active_to, restaurant_id)
SELECT 'test_product_01', 'Product 1', 100.00, '2022-01-01', '2099-12-31', r.id
FROM public_test.dm_restaurants r WHERE r.restaurant_id = 'test_restaurant_01';

INSERT INTO public_test.dm_products
    (product_id, product_name, product_price, active_from, active_to, restaurant_id)
SELECT 'test_product_02', 'Product 2', 200.00, '2022-01-01', '2099-12-31', r.id
FROM public_test.dm_restaurants r WHERE r.restaurant_id = 'test_restaurant_01';

-- ---------- 5. Timestamps ----------
INSERT INTO public_test.dm_timestamps (ts, "year", "month", "day", "date", "time")
SELECT ts, EXTRACT(YEAR FROM ts)::int, EXTRACT(MONTH FROM ts)::int,
       EXTRACT(DAY FROM ts)::int, ts::date, ts::time
FROM (VALUES
    ('2022-01-05 10:00:00'::timestamp),('2022-01-10 11:00:00'),('2022-01-15 12:00:00'),
    ('2022-02-03 10:00:00'),('2022-02-14 10:00:00'),
    ('2022-03-01 10:00:00'),('2022-03-20 10:00:00'),
    ('2022-04-10 10:00:00'),('2022-04-15 10:00:00'),
    ('2022-05-31 23:50:00'),('2022-06-01 00:20:00'),
    ('2022-06-10 10:00:00'),('2022-06-15 11:00:00'),('2022-06-20 12:00:00'),
    ('2022-07-10 10:00:00'),('2022-07-15 10:00:00')
) v(ts)
WHERE NOT EXISTS (SELECT 1 FROM public_test.dm_timestamps t2 WHERE t2.ts = v.ts);

-- ---------- 6. Orders (все CLOSED) ----------
INSERT INTO public_test.dm_orders (order_key, order_status, timestamp_id, user_id, restaurant_id)
SELECT
    v.order_key, 'CLOSED', t.id, u.id, r.id
FROM (VALUES
    ('test_order_mixed_rates_1','2022-01-05 10:00:00'::timestamp),
    ('test_order_mixed_rates_2','2022-01-10 11:00:00'),
    ('test_order_mixed_rates_3','2022-01-15 12:00:00'),
    ('test_order_top_rate_1',   '2022-02-03 10:00:00'),
    ('test_order_top_rate_2',   '2022-02-14 10:00:00'),
    ('test_order_min_payout_1', '2022-03-01 10:00:00'),
    ('test_order_min_payout_2', '2022-03-20 10:00:00'),
    ('test_order_boundary_4_5', '2022-04-10 10:00:00'),
    ('test_order_boundary_4_9', '2022-04-15 10:00:00'),
    ('test_order_overnight',    '2022-05-31 23:50:00'),
    ('test_order_mixed_null_1', '2022-06-10 10:00:00'),
    ('test_order_mixed_null_2', '2022-06-15 11:00:00'),
    ('test_order_mixed_null_3', '2022-06-20 12:00:00'),
    ('test_order_all_null_1',   '2022-07-10 10:00:00'),
    ('test_order_all_null_2',   '2022-07-15 10:00:00')
) v(order_key, ts)
JOIN public_test.dm_timestamps t ON t.ts = v.ts
CROSS JOIN public_test.dm_users u
CROSS JOIN public_test.dm_restaurants r
WHERE u.user_id = 'test_user_01' AND r.restaurant_id = 'test_restaurant_01';

-- ---------- 7. Deliveries ----------
-- order_ts_id = delivery_ts_id для всех, КРОМЕ overnight_order
-- (там заказ 31.05, доставка 01.06 — проверяем, что берётся order_ts)
INSERT INTO public_test.fct_deliveries
    (delivery_id, order_ts_id, delivery_ts_id, order_id,
     restaurant_id, courier_id, address, rate, tip_sum)
SELECT
    v.delivery_id, t_order.id, t_delivery.id, o.id, r.id, c.id,
    'addr', v.rate, v.tip
FROM (VALUES
    ('test_deliv_mixed_1', 'test_courier_mixed_rates',
     'test_order_mixed_rates_1','2022-01-05 10:00:00'::timestamp,'2022-01-05 10:00:00'::timestamp, 3.00, 100.00),
    ('test_deliv_mixed_2', 'test_courier_mixed_rates',
     'test_order_mixed_rates_2','2022-01-10 11:00:00','2022-01-10 11:00:00', 4.00, 200.00),
    ('test_deliv_mixed_3', 'test_courier_mixed_rates',
     'test_order_mixed_rates_3','2022-01-15 12:00:00','2022-01-15 12:00:00', 5.00, 300.00),
    ('test_deliv_top_1', 'test_courier_top_rate',
     'test_order_top_rate_1','2022-02-03 10:00:00','2022-02-03 10:00:00', 5.00, 500.00),
    ('test_deliv_top_2', 'test_courier_top_rate',
     'test_order_top_rate_2','2022-02-14 10:00:00','2022-02-14 10:00:00', 5.00, 700.00),
    ('test_deliv_min_1', 'test_courier_min_payout',
     'test_order_min_payout_1','2022-03-01 10:00:00','2022-03-01 10:00:00', 2.00, 0.00),
    ('test_deliv_min_2', 'test_courier_min_payout',
     'test_order_min_payout_2','2022-03-20 10:00:00','2022-03-20 10:00:00', 3.00, 50.00),
    ('test_deliv_b45', 'test_courier_boundary_4_5',
     'test_order_boundary_4_5','2022-04-10 10:00:00','2022-04-10 10:00:00', 4.50, 200.00),
    ('test_deliv_b49', 'test_courier_boundary_4_9',
     'test_order_boundary_4_9','2022-04-15 10:00:00','2022-04-15 10:00:00', 4.90, 100.00),
    -- overnight: заказ 31.05, доставка 01.06 → должен попасть в МАЙ
    ('test_deliv_overnight', 'test_courier_overnight_order',
     'test_order_overnight','2022-05-31 23:50:00','2022-06-01 00:20:00', 4.70, 100.00),
    ('test_deliv_mn_1', 'test_courier_mixed_null_rates',
     'test_order_mixed_null_1','2022-06-10 10:00:00','2022-06-10 10:00:00', 3.00, 100.00),
    ('test_deliv_mn_2', 'test_courier_mixed_null_rates',
     'test_order_mixed_null_2','2022-06-15 11:00:00','2022-06-15 11:00:00', 5.00, 200.00),
    ('test_deliv_mn_3', 'test_courier_mixed_null_rates',
     'test_order_mixed_null_3','2022-06-20 12:00:00','2022-06-20 12:00:00', NULL, 300.00),
    ('test_deliv_an_1', 'test_courier_all_null_rates',
     'test_order_all_null_1','2022-07-10 10:00:00','2022-07-10 10:00:00', NULL, 0.00),
    ('test_deliv_an_2', 'test_courier_all_null_rates',
     'test_order_all_null_2','2022-07-15 10:00:00','2022-07-15 10:00:00', NULL, 0.00)
) v(delivery_id, courier_key, order_key, order_ts, delivery_ts, rate, tip)
JOIN public_test.dm_timestamps t_order    ON t_order.ts    = v.order_ts
JOIN public_test.dm_timestamps t_delivery ON t_delivery.ts = v.delivery_ts
JOIN public_test.dm_orders     o ON o.order_key = v.order_key
JOIN public_test.dm_couriers   c ON c.courier_id = v.courier_key
CROSS JOIN public_test.dm_restaurants r
WHERE r.restaurant_id = 'test_restaurant_01';

-- ---------- 8. Product sales ----------
-- Сумма total_sum по order_id = orders_total_sum в витрине.
-- top_rate_2 разбит на 2 строки — проверяем SUM().
INSERT INTO public_test.fct_product_sales
    (product_id, order_id, "count", price, total_sum)
SELECT p.id, o.id, v.cnt, v.price, v.total
FROM (VALUES
    ('test_product_01','test_order_mixed_rates_1',1,1000.00,1000.00),
    ('test_product_01','test_order_mixed_rates_2',1,2000.00,2000.00),
    ('test_product_01','test_order_mixed_rates_3',1,3000.00,3000.00),
    ('test_product_01','test_order_top_rate_1',   1,5000.00,5000.00),
    ('test_product_01','test_order_top_rate_2',   1,3000.00,3000.00),
    ('test_product_02','test_order_top_rate_2',   1,4000.00,4000.00),
    ('test_product_01','test_order_min_payout_1', 1, 200.00, 200.00),
    ('test_product_01','test_order_min_payout_2', 1, 300.00, 300.00),
    ('test_product_01','test_order_boundary_4_5', 1,4000.00,4000.00),
    ('test_product_01','test_order_boundary_4_9', 1,1500.00,1500.00),
    ('test_product_01','test_order_overnight',    1,1000.00,1000.00),
    ('test_product_01','test_order_mixed_null_1', 1,1000.00,1000.00),
    ('test_product_01','test_order_mixed_null_2', 1,2000.00,2000.00),
    ('test_product_01','test_order_mixed_null_3', 1,3000.00,3000.00),
    ('test_product_01','test_order_all_null_1',   1, 100.00, 100.00),
    ('test_product_01','test_order_all_null_2',   1, 200.00, 200.00)
) v(product_key, order_key, cnt, price, total)
JOIN public_test.dm_products p ON p.product_id = v.product_key
JOIN public_test.dm_orders   o ON o.order_key  = v.order_key;

-- ---------- Итог ----------
SELECT 'seed done' AS status,
       (SELECT count(*) FROM public_test.fct_deliveries WHERE delivery_id LIKE 'test_deliv_%') AS deliveries,
       (SELECT count(*) FROM public_test.dm_couriers    WHERE courier_id  LIKE 'test_%')       AS couriers;

-- ---------- 2. expected ----------
INSERT INTO public_test.dm_courier_ledger_expected
    (courier_id, courier_name, settlement_year, settlement_month,
     orders_count, orders_total_sum, rate_avg,
     order_processing_fee, courier_order_sum,
     courier_tips_sum, courier_reward_sum)
VALUES
-- mixed_rates: r=4.00 → 7%, min 150. 70→150, 140→150, 210→210 = 510
('test_courier_mixed_rates',      'Mixed Rates',      2022, 1, 3,  6000.00, 4.00, 1500.00,  510.00,  600.00, 1080.00),
-- top_rate: r=5.00 → 10%, min 200. 500+700 = 1200
('test_courier_top_rate',         'Top Rate',         2022, 2, 2, 12000.00, 5.00, 3000.00, 1200.00, 1200.00, 2340.00),
-- min_payout: r=2.50 → 5%, min 100. 10→100, 15→100 = 200
('test_courier_min_payout',       'Min Payout',       2022, 3, 2,   500.00, 2.50,  125.00,  200.00,   50.00,  247.50),
-- boundary_4_5: r=4.50 → 8%, min 175. 320 → 320
('test_courier_boundary_4_5',     'Boundary 4 5',     2022, 4, 1,  4000.00, 4.50, 1000.00,  320.00,  200.00,  510.00),
-- boundary_4_9: r=4.90 → 10%, min 200. 150→200
('test_courier_boundary_4_9',     'Boundary 4 9',     2022, 4, 1,  1500.00, 4.90,  375.00,  200.00,  100.00,  295.00),
-- overnight: r=4.70 → 8%, min 175. 80→175, месяц = МАЙ (order_ts)
('test_courier_overnight_order',  'Overnight Order',  2022, 5, 1,  1000.00, 4.70,  250.00,  175.00,  100.00,  270.00),
-- mixed_null_rates: r=4.00 (NULL исключён), 7%, min 150. 510
('test_courier_mixed_null_rates', 'Mixed Null Rates', 2022, 6, 3,  6000.00, 4.00, 1500.00,  510.00,  600.00, 1080.00),
-- all_null_rates: rate_avg / order_sum / reward = NULL (не рассчитываем)
('test_courier_all_null_rates', 'All Null Rates', 2022, 7, 2, 300.00, NULL, 75.00, 0.00, 0.00, 0.00);