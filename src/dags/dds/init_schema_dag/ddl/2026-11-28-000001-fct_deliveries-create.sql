CREATE TABLE IF NOT EXISTS dds.fct_deliveries(
	id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	delivery_id varchar NOT NULL UNIQUE,
	delivery_ts_id int NOT NULL,
	order_id int NOT NULL,
	order_ts_id int NOT NULL,
	restaurant_id int NOT NULL,
	courier_id int NOT NULL,
	address text NOT NULL,
	rate numeric(3,2),
	tip_sum numeric(14,2) DEFAULT 0 NOT NULL,
	
	CONSTRAINT fct_deliveries_order_ts_id_fkey FOREIGN KEY (order_ts_id)    REFERENCES dds.dm_timestamps(id),
    CONSTRAINT fct_deliveries_delivery_ts_id_fkey FOREIGN KEY (delivery_ts_id) REFERENCES dds.dm_timestamps(id),
	CONSTRAINT dm_deliveries_order_id_fkey FOREIGN KEY (order_id) REFERENCES dds.dm_orders(id),
	CONSTRAINT dm_deliveries_restaurant_id_fkey FOREIGN KEY (restaurant_id) REFERENCES dds.dm_restaurants(id),
	CONSTRAINT dm_deliveries_courier_id_fkey FOREIGN KEY (courier_id) REFERENCES dds.dm_couriers(id)
);

-- Индексы под запросы витрины cdm.dm_courier_ledger:
-- 1. JOIN fct_deliveries → dm_timestamps по order_ts_id + фильтрация/группировка
--    по courier_id. Покрывает: JOIN monthly_deliveries, agg, per_order_payout.
CREATE INDEX IF NOT EXISTS fct_deliveries_courier_order_ts_idx
    ON dds.fct_deliveries (courier_id, order_ts_id);

-- 2. JOIN fct_deliveries → fct_product_sales по order_id (для order_totals).
CREATE INDEX IF NOT EXISTS fct_deliveries_order_idx
    ON dds.fct_deliveries (order_id);