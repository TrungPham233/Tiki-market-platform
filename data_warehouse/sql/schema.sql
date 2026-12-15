-- ====================================================================
-- PostgreSQL DDL for the serving Data Warehouse (Star Schema)
--
-- Applied by data_warehouse/load_gold_to_postgres.py on every load. The loader
-- drops these tables, runs this file and reloads them from the Gold serving
-- export, all inside one transaction. The column lists must match the Parquet
-- files in data/lakehouse/serving/ (see docs/data_model.md).
-- ====================================================================

CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Dimensions -----------------------------------------------------------
CREATE TABLE dwh.dim_brand (
    brand_id TEXT PRIMARY KEY,
    brand_name TEXT
);

CREATE TABLE dwh.dim_seller (
    seller_id TEXT PRIMARY KEY,
    seller_name TEXT,
    is_official_seller BOOLEAN
);

CREATE TABLE dwh.dim_subcategory (
    subcategory_id TEXT PRIMARY KEY,
    subcategory_name TEXT
);

CREATE TABLE dwh.dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE NOT NULL,
    day_of_week INT,
    day_name TEXT,
    month INT,
    month_name TEXT,
    quarter INT,
    year INT,
    is_weekend BOOLEAN
);

-- SCD Type 2, one row per product version (product_id repeats across versions)
CREATE TABLE dwh.dim_product (
    product_sk TEXT PRIMARY KEY,
    product_id BIGINT NOT NULL,
    version INT NOT NULL,
    name TEXT,
    original_price NUMERIC(18, 2),
    brand_id TEXT,
    seller_id TEXT,
    subcategory_id TEXT,
    origin TEXT,
    warranty_type TEXT,
    power_wattage TEXT,
    capacity TEXT,
    row_hash TEXT,
    valid_from TIMESTAMP WITH TIME ZONE NOT NULL,
    valid_to TIMESTAMP WITH TIME ZONE NOT NULL,
    is_current BOOLEAN NOT NULL,
    UNIQUE (product_id, version)
);

-- Facts ----------------------------------------------------------------
-- Grain: one row per product per crawl day
CREATE TABLE dwh.fact_product_snapshot (
    snapshot_id TEXT PRIMARY KEY,
    date_key INT NOT NULL REFERENCES dwh.dim_date(date_key),
    product_sk TEXT REFERENCES dwh.dim_product(product_sk),
    product_id BIGINT NOT NULL,
    brand_id TEXT REFERENCES dwh.dim_brand(brand_id),
    seller_id TEXT REFERENCES dwh.dim_seller(seller_id),
    subcategory_id TEXT REFERENCES dwh.dim_subcategory(subcategory_id),
    price NUMERIC(18, 2),
    original_price NUMERIC(18, 2),
    discount_rate_calc NUMERIC(6, 2),
    quantity_sold BIGINT,
    rating_average NUMERIC(4, 2),
    review_count BIGINT,
    price_segment TEXT,
    is_discount_discrepancy BOOLEAN,
    UNIQUE (product_id, date_key)
);

-- Grain: one row per review
CREATE TABLE dwh.fact_reviews (
    review_id BIGINT PRIMARY KEY,
    product_sk TEXT REFERENCES dwh.dim_product(product_sk),
    product_id BIGINT NOT NULL,
    date_key INT REFERENCES dwh.dim_date(date_key),
    customer_hash TEXT,
    rating INT CHECK (rating BETWEEN 1 AND 5),
    sentiment_label TEXT,
    is_after_sales_complaint BOOLEAN,
    is_defect_complaint BOOLEAN,
    thank_count BIGINT,
    tokenized_text TEXT
);

-- Streaming alerts -----------------------------------------------------
CREATE TABLE dwh.alerts (
    alert_id TEXT PRIMARY KEY,
    event_id TEXT,
    alert_type TEXT,
    product_id BIGINT,
    product_name TEXT,
    brand_name TEXT,
    seller_name TEXT,
    old_price NUMERIC(18, 2),
    new_price NUMERIC(18, 2),
    price_drop_pct NUMERIC(8, 2),
    savings_amount NUMERIC(18, 2),
    event_ts TIMESTAMP WITH TIME ZONE,
    triggered_at TIMESTAMP WITH TIME ZONE,
    latency_sec NUMERIC(14, 3),
    stream_batch_id BIGINT
);

-- Indexes --------------------------------------------------------------
CREATE INDEX idx_fact_prod_date ON dwh.fact_product_snapshot(date_key);
CREATE INDEX idx_fact_prod_product ON dwh.fact_product_snapshot(product_id);
CREATE INDEX idx_fact_prod_brand ON dwh.fact_product_snapshot(brand_id);
CREATE INDEX idx_fact_prod_seller ON dwh.fact_product_snapshot(seller_id);
CREATE INDEX idx_fact_rev_prod ON dwh.fact_reviews(product_sk);
CREATE INDEX idx_fact_rev_sentiment ON dwh.fact_reviews(sentiment_label);
