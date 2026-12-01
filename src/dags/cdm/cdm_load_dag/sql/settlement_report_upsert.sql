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