CREATE TABLE IF NOT EXISTS dds.fct_product_sales (
    id              int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    product_id      int NOT NULL 
        CONSTRAINT fct_product_sales_product_id_fk REFERENCES dds.dm_products (id),

    order_id        int NOT NULL
        CONSTRAINT fct_product_sales_order_id_fk REFERENCES dds.dm_orders (id),

    "count"         int DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_count_check          CHECK ("count" >= 0),

    price           numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_price_check          CHECK (price >= 0),

    total_sum       numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_total_sum_check      CHECK (total_sum >= 0),

    bonus_payment   numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_bonus_payment_check  CHECK (bonus_payment >= 0),

    bonus_grant     numeric(14, 2) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_bonus_grant_check    CHECK (bonus_grant >= 0),

    CONSTRAINT fct_product_sales_product_order_uniq UNIQUE (order_id, product_id)
);