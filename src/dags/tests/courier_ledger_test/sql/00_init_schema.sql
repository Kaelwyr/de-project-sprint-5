-- ========== PUBLIC_TEST ==========
CREATE SCHEMA IF NOT EXISTS public_test;

CREATE TABLE IF NOT EXISTS public_test.testing_result (
    id bigserial PRIMARY KEY,
    test_date_time timestamp NOT NULL,
    test_name varchar NOT NULL,
    test_result boolean NOT NULL
);

drop table if exists public_test.dm_restaurants CASCADE;
create table if not exists public_test.dm_restaurants (
	id int primary key 
	, restaurant_id varchar not null
	, restaurant_name varchar not null
	, active_from timestamp not null
	, active_to timestamp not null
);

drop table if exists public_test.dm_users CASCADE;
CREATE TABLE if not exists public_test.dm_users (
    id         int         NOT NULL PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    user_id    varchar     NOT NULL,
    user_name  varchar     NOT NULL,
    user_login varchar     NOT NULL,
    CONSTRAINT dm_users_user_id_unique UNIQUE (user_id)
);


drop table if exists public_test.dm_products CASCADE;
create table if not exists public_test.dm_products(
	id int GENERATED ALWAYS AS IDENTITY primary key
	, restaurant_id int not null
	, product_id varchar not null
	, product_name varchar not null
	, product_price numeric(14,2) default 0 not null 
		constraint dm_products_price_check check (product_price >= 0)
	, active_from timestamp not null
	, active_to timestamp not null
);

drop table if exists public_test.dm_timestamps CASCADE;
create table if not exists public_test.dm_timestamps(
	id int GENERATED ALWAYS AS IDENTITY  primary key
	, ts timestamp not null 
	, "year" int not null
		constraint dm_timestamps_year_check check (year >= 2022 and year < 2500)
	, "month" int not null
		constraint dm_timestamps_month_check check (month >= 1 and month <= 12)
	, "day" int not null
		constraint dm_timestamps_day_check check (day >= 1 and day <= 31)
	, "time" time not null 
	, "date" date  not null
);

drop table if exists public_test.dm_orders CASCADE;
create table if not exists public_test.dm_orders (
	id int GENERATED ALWAYS AS IDENTITY primary key 
	, order_key varchar not null 
	, order_status varchar not null 
	, timestamp_id int not null
	, user_id int not null
	, restaurant_id int not null
);

drop table if exists public_test.fct_product_sales CASCADE;
CREATE TABLE IF NOT EXISTS public_test.fct_product_sales (
    id              int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id      int NOT NULL ,
    order_id        int NOT NULL,
    "count"         int DEFAULT 0 NOT NULL
        CONSTRAINT test_fct_product_sales_count_check          CHECK ("count" >= 0),

    price           numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT test_fct_product_sales_price_check          CHECK (price >= 0),

    total_sum       numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT test_fct_product_sales_total_sum_check      CHECK (total_sum >= 0),

    bonus_payment   numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT test_fct_product_sales_bonus_payment_check  CHECK (bonus_payment >= 0),

    bonus_grant     numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT test_fct_product_sales_bonus_grant_check    CHECK (bonus_grant >= 0),

    CONSTRAINT test_fct_product_sales_product_order_uniq UNIQUE (order_id, product_id)
);

drop table if exists public_test.dm_couriers CASCADE;
CREATE TABLE IF NOT EXISTS public_test.dm_couriers(
	id int PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
	courier_id varchar NOT NULL UNIQUE,
	courier_name text NOT NULL
);

drop table if exists public_test.fct_deliveries CASCADE;
CREATE TABLE IF NOT EXISTS public_test.fct_deliveries(
	id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	delivery_id varchar NOT NULL UNIQUE,
	delivery_ts_id int NOT NULL,
	order_id int NOT NULL,
	order_ts_id int NOT NULL,
	restaurant_id int NOT NULL,
	courier_id int NOT NULL,
	address text NOT NULL,
	rate numeric(3,2),
	tip_sum numeric(14,2) DEFAULT 0 NOT NULL
);


DROP TABLE IF EXISTS public_test.dm_courier_ledger_expected CASCADE;
CREATE TABLE public_test.dm_courier_ledger_expected (
    id int4 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    courier_id varchar NOT NULL,
    courier_name varchar NOT NULL,
    settlement_year smallint NOT NULL,
    settlement_month smallint NOT NULL,
    orders_count int NOT NULL,
    orders_total_sum numeric(14,2) NOT NULL,
    rate_avg numeric(3,2),
    order_processing_fee numeric(14,2) NOT NULL,
    courier_order_sum numeric(14,2),
    courier_tips_sum numeric(14,2) NOT NULL,
    courier_reward_sum numeric(14,2)
);

DROP TABLE IF EXISTS public_test.dm_courier_ledger_actual CASCADE;
CREATE TABLE public_test.dm_courier_ledger_actual (
    id int4 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    courier_id varchar NOT NULL,
    courier_name varchar NOT NULL,
    settlement_year smallint NOT NULL,
    settlement_month smallint NOT NULL,
    orders_count int NOT NULL,
    orders_total_sum numeric(14,2) NOT NULL,
    rate_avg numeric(3,2),
    order_processing_fee numeric(14,2) NOT NULL,
    courier_order_sum numeric(14,2),
    courier_tips_sum numeric(14,2) NOT NULL,
    courier_reward_sum numeric(14,2)
);