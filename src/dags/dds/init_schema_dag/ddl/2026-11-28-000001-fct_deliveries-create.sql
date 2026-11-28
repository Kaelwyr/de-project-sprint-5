CREATE TABLE IF NOT EXISTS dds.fct_deliveries(
	id int PRIMARY KEY,
	delivery_id varchar NOT NULL UNIQUE,
	order_id int NOT NULL,
	order_ts int NOT NULL,
	courier_id int NOT NULL,
	address text NOT NULL,
	delivery_ts timestamp NOT NULL,
	rate numeric(3,2) NOT NULL,
	tip_sum numeric(14,2) NOT NULL,
	
	CONSTRAINT dm_deliveries_order_id_fkey FOREIGN KEY (order_id) REFERENCES dds.dm_orders(id),
	CONSTRAINT dm_deliveries_order_ts_fkey FOREIGN KEY (order_ts) REFERENCES dds.dm_timestamps(id),
	CONSTRAINT dm_deliveries_courier_id_fkey FOREIGN KEY (courier_id) REFERENCES dds.dm_couriers(id)
);