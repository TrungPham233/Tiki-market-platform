# 📊 Data Model & Schema Specification

> Reflects the code as of 2026-12-15 (`spark/jobs/*.py`). When a job changes a table,
> update this file in the same change. History of changes: [journal.md](journal.md).

## 1. Dimensional Model (Star Schema) - Gold Layer

```mermaid
erDiagram
    dim_product ||--o{ fact_product_snapshot : "product_sk"
    dim_brand ||--o{ fact_product_snapshot : "brand_id"
    dim_seller ||--o{ fact_product_snapshot : "seller_id"
    dim_subcategory ||--o{ fact_product_snapshot : "subcategory_id"
    dim_date ||--o{ fact_product_snapshot : "date_key"

    dim_product ||--o{ fact_reviews : "product_sk"
    dim_date ||--o{ fact_reviews : "date_key"

    dim_product {
        string product_sk PK "product_id + _v + version"
        bigint product_id "natural key, repeats across versions"
        int version
        string name "SCD2-tracked"
        double original_price "SCD2-tracked (list price)"
        string brand_id "SCD2-tracked"
        string seller_id "SCD2-tracked"
        string subcategory_id "SCD2-tracked"
        string origin
        string warranty_type
        string power_wattage
        string capacity
        string row_hash "SHA-256 of the SCD2-tracked attributes"
        timestamp valid_from
        timestamp valid_to "2099-12-31 23:59:59 for the current version"
        boolean is_current
    }

    dim_brand {
        string brand_id PK
        string brand_name
    }

    dim_seller {
        string seller_id PK
        string seller_name
        boolean is_official_seller
    }

    dim_subcategory {
        string subcategory_id PK
        string subcategory_name
    }

    dim_date {
        int date_key PK "yyyyMMdd, oldest review year to end of next year"
        date full_date
        int day_of_week
        string day_name
        int month
        string month_name
        int quarter
        int year
        boolean is_weekend
    }

    fact_product_snapshot {
        string snapshot_id PK "product_id + _ + date_key"
        int date_key FK "partition column"
        string product_sk FK "version valid at snapshot time"
        bigint product_id
        string brand_id FK
        string seller_id FK
        string subcategory_id FK
        double price "selling price on that day"
        double original_price
        double discount_rate_calc "percent, recomputed"
        bigint quantity_sold "all-time, as shown by Tiki"
        double rating_average
        bigint review_count
        string price_segment
        boolean is_discount_discrepancy
    }

    fact_reviews {
        bigint review_id PK
        string product_sk FK "version valid when the review was written"
        bigint product_id
        int date_key FK "review creation date"
        string customer_hash "SHA-256, first 16 hex chars"
        int rating
        string sentiment_label "positive / neutral / negative"
        boolean is_after_sales_complaint
        boolean is_defect_complaint
        bigint thank_count
        string tokenized_text "underthesea"
    }
```

Grain and load pattern:

| Table | Grain | Load |
|:---|:---|:---|
| `dim_product` | one row per product version | SCD Type 2 MERGE (expire + insert in one commit) |
| `dim_brand`, `dim_seller`, `dim_subcategory` | one row per natural key | Type 1 MERGE upsert |
| `dim_date` | one row per calendar day | full overwrite |
| `fact_product_snapshot` | product x crawl day | MERGE on `(product_id, date_key)` |
| `fact_reviews` | one row per review | MERGE on `review_id` |
| `price_alerts` | one row per alert | stream `foreachBatch` MERGE on `alert_id` |
| `agg_*` | see below | full overwrite each run |

### Streaming table: `gold/price_alerts`

Also holds `event_source`: `snapshot_diff` for real price changes (difference between two crawl days) and
`simulated` for load-test events. Only `snapshot_diff` rows are exported to the serving layer, the DWH table
`alerts` and the dashboard.

`alert_id` (hash of `event_id`), `event_id`, `alert_type` (`FLASH_SALE_DETECTED` / `STEEP_PRICE_DROP` / `SELLER_CHANGE`: the drop comes from another seller taking over the page),
`product_id`, `product_name`, `brand_name`, `seller_name`, `old_price`, `new_price`, `price_drop_pct`,
`savings_amount`, `event_ts`, `triggered_at`, `latency_sec`, `stream_batch_id`.

### Aggregates (built from the latest snapshot per product)

| Table | Columns |
|:---|:---|
| `agg_brand_market_share` | `brand_name`, `sku_count`, `total_quantity_sold`, `total_estimated_revenue`, `avg_rating`, `revenue_share_pct`, `volume_share_pct`, `revenue_rank` |
| `agg_discount_saturation` | `discount_bracket`, `sku_count`, `avg_quantity_sold`, `median_quantity_sold`, `avg_rating`, `rated_sku_count` |
| `agg_quality_risk_watchlist` | `product_id`, `name`, `brand_name`, `price`, `rating_average`, `review_count` |
| `agg_assortment_gaps` | `subcategory_id`, `price_segment`, `sku_count` (zero-filled) |
| `agg_voc_complaint_causes` | `complaint_category`, `complaint_count`, `negative_reviews`, `percentage_of_negative` |

---

## 2. Medallion Layer Schema Progression

### 🥉 Bronze Layer (`bronze/products`, `bronze/reviews`)
- Format: Delta Lake, partitioned by `ingest_date`.
- Source: one JSONL file per crawl day (`data/raw/products/products_YYYYMMDD.jsonl`,
  `data/raw/reviews/reviews_YYYYMMDD.jsonl`), read directly by `spark/jobs/ingest_to_bronze.py`
  (not from Kafka). Files written before the daily layout (`products_raw.jsonl`,
  `reviews_raw.jsonl`) count as the oldest day.
- Each run loads the files Bronze has not seen (by `_source_file`) plus the newest file again.
- Columns: `raw_json` (unmodified payload), `_record_hash` (SHA-256 of the payload),
  `_ingested_at`, `_batch_id`, `_source_file`, `ingest_date`.
- Load: insert-only MERGE on `_record_hash`, so re-ingesting a file adds nothing.

### 🥈 Silver Layer (`silver/products`, `silver/reviews`)
- Format: Delta Lake, one row per `product_id` / `review_id` (latest crawl wins).
- Products: the parsed payload fields plus `discount_rate_calc`, `is_price_anomaly`,
  `is_rating_invalid`, `is_discount_discrepancy`, `price_segment`, `_batch_id`, `_silver_processed_at`.
  - `crawl_date`: the crawl day in Vietnam time, written by the crawler; for older records it
    falls back to the UTC date of `crawled_at`. `fact_product_snapshot.date_key` comes from it.
  - `discount_rate_calc = (original_price - price) / original_price * 100`, floored at 0.
  - Brand names normalized through an alias map; missing brand becomes `Unknown`.
- Reviews: parsed fields (HTML stripped) plus `full_text`, `sentiment_label`,
  `is_after_sales_complaint`, `is_defect_complaint`, `tokenized_text`, `_silver_processed_at`.
  - Customer identifiers are already hashed by the crawler (`customer_hash`).
- Silver keeps only the latest state per key; history lives in Bronze and in the Gold facts.
  Consequence: the pipeline must run once per crawl day. If two crawl days are ingested in a
  single run, only the newer day gets a row in `fact_product_snapshot`.

### 🥇 Gold Layer
- Storage: Delta Lake, exported as Parquet to `data/lakehouse/serving/`, then loaded into
  PostgreSQL schema `dwh` (or SQLite tables prefixed `dwh_`).

---

## 3. Rules shared by every consumer

Fixed in [roadmap.md](roadmap.md) phase 2; the same rules are implemented in the Spark aggregates,
the SQL views and the Power BI measures, and each has a test.

- **"Current" numbers use the latest crawl day only** (`date_key = MAX(date_key)` of
  `fact_product_snapshot`). Summing the fact over several days would count every product once per day.
  In SQL this is `analytics.vw_latest_snapshot`; every other snapshot view reads from it.
- **Average rating ignores products without reviews** (`review_count = 0`), whose rating is 0.
- **Discount brackets** are half-open: `0–10`, `10–20`, `20–30`, `30–50` (`>= 30 and < 50`), `> 50`.
- **Facts join `dim_product` on `product_sk`** (`<product_id>_v<version>`). `product_id` is not unique
  in `dim_product` once a product has two SCD2 versions.
- **`dim_date`** runs from 1 January of the oldest review's year to 31 December of next year
  (currently 2015-01-01 to 2027-12-31), so every review date has a row.

### DWH (PostgreSQL / SQLite)

- `data_warehouse/sql/schema.sql` defines the 8 tables with primary keys, 7 foreign keys and
  `UNIQUE (product_id, version)` / `UNIQUE (product_id, date_key)`. The loader applies it on PostgreSQL.
- `data_warehouse/sql/views.sql` is one file for both engines (`{dwh}` / `{analytics}` placeholders become
  `dwh.` / `analytics.` on PostgreSQL and `dwh_` / `analytics_` on SQLite). Views: `vw_latest_snapshot`,
  `vw_market_overview`, `vw_brand_market_share`, `vw_discount_saturation`, `vw_quality_risk_watchlist`,
  `vw_assortment_matrix`, `vw_voice_of_customer`, `vw_live_price_alerts`, `vw_price_changes`
  (skips crawl days on which the product has no seller; `seller_changed` = 1 when the two prices belong to different sellers).
- The load is a full rebuild in one transaction (drop views, recreate tables, load, recreate views),
  so it can be repeated and a failed load leaves the previous state in place.

### Dashboard files (Excel / CSV)

- The Power BI model types `brand_id`, `seller_id` and `subcategory_id` as whole numbers, while the
  lakehouse keeps them as text with `unknown` for a product without a seller or
  subcategory. `dashboard/export_dashboard_data.py` therefore writes these keys as integers and maps
  every missing or non-numeric key to the unknown member `-1` (named "Unknown" in the dimensions).
  Without this, Power BI reads the text key as blank and refuses to refresh the dimension.

### Verified in Power BI Desktop (2026-12-15)

Checked by querying the model engine of Power BI Desktop 2.160 after a full refresh from the Excel file:
all 10 relationships are ready, no measure has an error, and the measures return the same numbers as the
SQL views (82,455,188,154 VND, 203,250 units, average rating 4.49, 2,172 SKUs for 2026-12-15).
The seven pages were reviewed visually on 2026-12-26; see `docs/journal.md` for the defects found and fixed.
