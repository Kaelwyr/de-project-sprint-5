CREATE TABLE IF NOT EXISTS cdm.dm_courier_ledger (
	id int4 GENERATED ALWAYS AS IDENTITY NOT NULL,
	courier_id varchar NOT NULL,
	courier_name varchar NOT NULL,
	settlement_year smallint NOT NULL,
	settlement_month smallint NOT NULL,
	orders_count int DEFAULT 0 NOT NULL,
	orders_total_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	rate_avg  numeric(3,2) DEFAULT 0 NOT NULL,
	order_processing_fee numeric(14,2) GENERATED ALWAYS AS (orders_total_sum * 0.25) STORED,
	courier_order_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_tips_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_reward_sum numeric(14,2) GENERATED ALWAYS AS (courier_order_sum + courier_tips_sum * 0.95) STORED,
	
	CONSTRAINT dm_courier_ledger_pkey PRIMARY KEY (id),
	CONSTRAINT dm_courier_ledger_uq UNIQUE (courier_id, settlement_year, settlement_month),
    
	CONSTRAINT dm_courier_ledger_year_check CHECK (settlement_year BETWEEN 2022 AND 2500),
	CONSTRAINT dm_courier_ledger_month_check CHECK (settlement_month BETWEEN 1 AND 12),
	CONSTRAINT dm_courier_ledger_count_check CHECK (orders_count >= 0),
	CONSTRAINT dm_courier_ledger_orders_total_sum_check CHECK (orders_total_sum >= 0),
	CONSTRAINT dm_courier_ledger_rate_avg_check CHECK (rate_avg >= 0 AND rate_avg <= 5),
	CONSTRAINT dm_courier_ledger_courier_order_sum_check CHECK (courier_order_sum >= 0),
	CONSTRAINT dm_courier_ledger_courier_tips_sum_check CHECK (courier_tips_sum >= 0)
);