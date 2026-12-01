-- ========== PUBLIC_TEST ==========
CREATE SCHEMA IF NOT EXISTS public_test;

CREATE TABLE IF NOT EXISTS public_test.testing_result (
    id bigserial PRIMARY KEY,
    test_date_time timestamp NOT NULL,
    test_name varchar NOT NULL,
    test_result boolean NOT NULL
);

CREATE TABLE IF NOT EXISTS public_test.srv_wf_settings_backup (
    schema_name       varchar NOT NULL,
    workflow_key      varchar NOT NULL,
    workflow_settings jsonb   NOT NULL,
    backup_ts         timestamp NOT NULL DEFAULT now(),
    PRIMARY KEY (schema_name, workflow_key)
);

-- ======= dm_settlement_report ==========

CREATE TABLE IF NOT EXISTS  public_test.dm_settlement_report_actual (
	id int4 GENERATED ALWAYS AS IDENTITY NOT NULL,
	restaurant_id int4 NOT NULL,
	restaurant_name varchar NOT NULL,
	settlement_year int2 NOT NULL,
	settlement_month int2 NOT NULL,
	orders_count int4 NOT NULL,
	orders_total_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	orders_bonus_payment_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	orders_bonus_granted_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	order_processing_fee numeric(14, 2) DEFAULT 0 NOT NULL,
	restaurant_reward_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	CONSTRAINT dm_settlement_report_order_processing_fee_check CHECK ((order_processing_fee >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_orders_bonus_granted_sum_check CHECK ((orders_bonus_granted_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_orders_bonus_payment_sum_check CHECK ((orders_bonus_payment_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_orders_count_check CHECK ((orders_count >= 0)),
	CONSTRAINT dm_settlement_report_orders_total_sum_check CHECK ((orders_total_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_pkey_actual PRIMARY KEY (id),
	CONSTRAINT dm_settlement_report_restaurant_id_settlement_year_settleme_ac UNIQUE (restaurant_id, settlement_year, settlement_month),
	CONSTRAINT dm_settlement_report_restaurant_reward_sum_check CHECK ((restaurant_reward_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_settlement_month_check CHECK (((settlement_month >= 1) AND (settlement_month <= 12))),
	CONSTRAINT dm_settlement_report_settlement_year_check CHECK (((settlement_year >= 2022) AND (settlement_year < 2500)))
);
CREATE TABLE IF NOT EXISTS public_test.dm_settlement_report_expected (
	id int4 GENERATED ALWAYS AS IDENTITY NOT NULL,
	restaurant_id int4 NOT NULL,
	restaurant_name varchar NOT NULL,
	settlement_year int2 NOT NULL,
	settlement_month int2 NOT NULL,
	orders_count int4 NOT NULL,
	orders_total_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	orders_bonus_payment_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	orders_bonus_granted_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	order_processing_fee numeric(14, 2) DEFAULT 0 NOT NULL,
	restaurant_reward_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	CONSTRAINT dm_settlement_report_order_processing_fee_check CHECK ((order_processing_fee >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_orders_bonus_granted_sum_check CHECK ((orders_bonus_granted_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_orders_bonus_payment_sum_check CHECK ((orders_bonus_payment_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_orders_count_check CHECK ((orders_count >= 0)),
	CONSTRAINT dm_settlement_report_orders_total_sum_check CHECK ((orders_total_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_pkey_expected PRIMARY KEY (id),
	CONSTRAINT dm_settlement_report_restaurant_id_settlement_year_settleme_ex UNIQUE (restaurant_id, settlement_year, settlement_month),
	CONSTRAINT dm_settlement_report_restaurant_reward_sum_check CHECK ((restaurant_reward_sum >= (0)::numeric)),
	CONSTRAINT dm_settlement_report_settlement_month_check CHECK (((settlement_month >= 1) AND (settlement_month <= 12))),
	CONSTRAINT dm_settlement_report_settlement_year_check CHECK (((settlement_year >= 2022) AND (settlement_year < 2500)))
);

-- ======= dm_courier_ledger ==========

CREATE TABLE IF NOT EXISTS public_test.dm_courier_ledger_actual (
	id int4 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	courier_id varchar NOT NULL,
	courier_name varchar NOT NULL,
	settlement_year smallint NOT NULL,
	settlement_month smallint NOT NULL,
	orders_count int DEFAULT 0 NOT NULL,
	orders_total_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	rate_avg  numeric(3,2) NOT NULL,
	order_processing_fee numeric(14,2) DEFAULT 0 NOT NULL,
	courier_order_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_tips_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_reward_sum numeric(14,2) DEFAULT 0 NOT NULL,
	
	CONSTRAINT test_dm_courier_ledger_actual_uq UNIQUE (courier_id, settlement_year, settlement_month),
    
	CONSTRAINT dm_courier_ledger_year_check CHECK (settlement_year BETWEEN 2022 AND 2500),
	CONSTRAINT dm_courier_ledger_month_check CHECK (settlement_month BETWEEN 1 AND 12),
	CONSTRAINT dm_courier_ledger_count_check CHECK (orders_count >= 0),
	CONSTRAINT dm_courier_ledger_orders_total_sum_check CHECK (orders_total_sum >= 0),
	CONSTRAINT dm_courier_ledger_rate_avg_check CHECK (rate_avg >= 0 AND rate_avg <= 5),
	CONSTRAINT dm_courier_ledger_courier_order_sum_check CHECK (courier_order_sum >= 0),
	CONSTRAINT dm_courier_ledger_courier_tips_sum_check CHECK (courier_tips_sum >= 0)
);
CREATE TABLE IF NOT EXISTS public_test.dm_courier_ledger_expected (
	id int4 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	courier_id varchar NOT NULL,
	courier_name varchar NOT NULL,
	settlement_year smallint NOT NULL,
	settlement_month smallint NOT NULL,
	orders_count int DEFAULT 0 NOT NULL,
	orders_total_sum numeric(14, 2) DEFAULT 0 NOT NULL,
	rate_avg  numeric(3,2) NOT NULL,
	order_processing_fee numeric(14,2) DEFAULT 0 NOT NULL,
	courier_order_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_tips_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_reward_sum numeric(14,2) DEFAULT 0 NOT NULL,
	
	CONSTRAINT test_dm_courier_ledger_expected_uq UNIQUE (courier_id, settlement_year, settlement_month),
    
	CONSTRAINT dm_courier_ledger_year_check CHECK (settlement_year BETWEEN 2022 AND 2500),
	CONSTRAINT dm_courier_ledger_month_check CHECK (settlement_month BETWEEN 1 AND 12),
	CONSTRAINT dm_courier_ledger_count_check CHECK (orders_count >= 0),
	CONSTRAINT dm_courier_ledger_orders_total_sum_check CHECK (orders_total_sum >= 0),
	CONSTRAINT dm_courier_ledger_rate_avg_check CHECK (rate_avg >= 0 AND rate_avg <= 5),
	CONSTRAINT dm_courier_ledger_courier_order_sum_check CHECK (courier_order_sum >= 0),
	CONSTRAINT dm_courier_ledger_courier_tips_sum_check CHECK (courier_tips_sum >= 0)
);
