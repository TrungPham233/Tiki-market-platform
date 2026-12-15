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
        int date_key PK "yyyyMMdd, 2025-01-01 to 2027-12-31"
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

`alert_id` (hash of `event_id`), `event_id`, `alert_type` (`FLASH_SALE_DETECTED` / `STEEP_PRICE_DROP`),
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
- Source: JSONL files in `data/raw/` read directly by `spark/jobs/ingest_to_bronze.py` (not from Kafka).
- Columns: `raw_json` (unmodified payload), `_record_hash` (SHA-256 of the payload),
  `_ingested_at`, `_batch_id`, `_source_file`, `ingest_date`.
- Load: insert-only MERGE on `_record_hash`, so re-ingesting a file adds nothing.

### 🥈 Silver Layer (`silver/products`, `silver/reviews`)
- Format: Delta Lake, one row per `product_id` / `review_id` (latest crawl wins).
- Products: the parsed payload fields plus `discount_rate_calc`, `is_price_anomaly`,
  `is_rating_invalid`, `is_discount_discrepancy`, `price_segment`, `_batch_id`, `_silver_processed_at`.
  - `discount_rate_calc = (original_price - price) / original_price * 100`, floored at 0.
  - Brand names normalized through an alias map; missing brand becomes `Unknown`.
- Reviews: parsed fields (HTML stripped) plus `full_text`, `sentiment_label`,
  `is_after_sales_complaint`, `is_defect_complaint`, `tokenized_text`, `_silver_processed_at`.
  - Customer identifiers are already hashed by the crawler (`customer_hash`).
- Silver keeps only the latest state per key; history lives in Bronze and in the Gold facts.

### 🥇 Gold Layer
- Storage: Delta Lake, exported as Parquet to `data/lakehouse/serving/`, then loaded into
  PostgreSQL schema `dwh` (or SQLite tables prefixed `dwh_`).

---

## 3. Known gaps between the model and its consumers

Tracked in [roadmap.md](roadmap.md), phase 2:

- `data_warehouse/sql/schema.sql` is not applied by the loader and lacks `version`, `row_hash`
  (`dim_product`) and `event_id`, `event_ts`, `latency_sec`, `stream_batch_id` (`alerts`).
- The Power BI model joins facts to `dim_product` on `product_id`, which stops being unique
  once a product has more than one SCD2 version.
- PostgreSQL views do not filter to the latest snapshot day.
