# 🛒 Tiki Market & Price Monitoring Platform

> End-to-end data engineering project on real Tiki.vn data: a recursive crawler, a **PySpark + Delta Lake** Medallion lakehouse with a data-quality circuit breaker and an **SCD Type 2** dimension, a **Spark Structured Streaming** price-alert job, a PostgreSQL/SQLite serving layer and a Power BI report.

[![CI Pipeline](https://github.com/TrungPham233/tiki-market-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/TrungPham233/tiki-market-platform/actions)
[![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB.svg?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C.svg?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD8.svg)](https://delta.io/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20.svg?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8-017CEE.svg?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Power BI](https://img.shields.io/badge/Power%20BI-PBIP-F2C811.svg?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)

---

## 📏 Latest run (measured, not estimated)

| Metric | Value | Where it comes from |
|:---|---:|:---|
| Crawl days | **10** (2026-11-16 to 2026-12-26, 7 of them unattended in Airflow) | `data/raw/products/`, `data/raw/crawl_summaries/` |
| Products tracked (Kitchen appliances, category 1882) | **2,321** (2,000 on day 1) | latest crawl: 2,405 requests, 0 failed, 0 refused, 20 min |
| Daily price snapshots | **22,471** rows; 2,000 products have all ten days | `fact_product_snapshot` |
| Selling price changes | **759** on 404 products (386 down, 373 up; 50 with a change of seller) | `analytics.vw_price_changes` |
| SCD2 versions | **2,823** rows, **408** products with more than one version | `dim_product` (list price, name, seller or subcategory changed) |
| Reviews | **9,614** | after day 1 only products whose review count grew are fetched again |
| Data quality gate | **12 / 12 passed** | `data/lakehouse/silver_quality_report.json` |
| Full pipeline runtime (local, `local[*]`) | **153 s** (measured 2026-12-15, two crawl days) | `data/lakehouse/pipeline_run_summary.json` |
| Re-run on unchanged data | **0** new Bronze rows, **0** SCD2 changes | MERGE-based, idempotent (measured on day 1; covered by tests) |
| Real price-change events | **739** events → **31** alerts (26 price cuts, 5 changes of seller; products with a seller on both days) | `data_collection/detect_price_changes.py` → Kafka → stream, in the Airflow runs |
| Price-alert stream latency, Kafka source (event → alert written) | **p50 6.1 s / p95 19.9 s** (73/73 alerts, simulated load) | `python -m spark.streaming.measure_latency --source kafka` (2 s micro-batches; file source measured earlier: p50 2.3 s / p95 8.8 s) |
| DWH load into PostgreSQL 15 (Docker) | **8 tables, 7 foreign keys, 9 views**; two consecutive loads, no error | `python -m data_warehouse.load_gold_to_postgres` (full rebuild in one transaction) |
| Scheduled run in Airflow (Docker, custom image) | crawl DAG → ETL DAG → DWH load: **12 / 12 tasks**, ETL **9 min 9 s** | Airflow 2.8 LocalExecutor; run of 2026-12-26, see `docs/journal.md` |
| Automated tests | **76 passed** | `pytest tests/` (unit + PySpark/Delta integration) |

---

## 🏛️ Architecture

```
 Tiki public APIs (listings / product / reviews)
        │  recursive price-bisection crawler (data_collection/)
        ▼
 data/raw/<dataset>/*_YYYYMMDD.jsonl ► BRONZE  (Delta, partitioned by ingest_date)
 (one set of files per crawl day)
                                     raw_json + _record_hash + audit columns
                                     insert-only MERGE on _record_hash  → idempotent
                                        │  explicit schemas, native Spark SQL transforms
                                        ▼
                                   SILVER  (Delta)
                                     products: brand normalization, discount recompute,
                                               anomaly flags, latest crawl per product (MERGE)
                                     reviews : HTML cleanup, sentiment, complaint tags,
                                               Vietnamese tokenization (underthesea)
                                        │
                                        ▼
                             ┌── DATA QUALITY GATE (12 checks) ──┐  fail → DataQualityError,
                             └───────────────┬───────────────────┘  Gold is not touched
                                             ▼
                                   GOLD  (Delta, Kimball star schema)
                                     dim_product  : SCD Type 2 via one atomic MERGE
                                     dim_brand / dim_seller / dim_subcategory / dim_date
                                     fact_product_snapshot : product x day (daily price history)
                                     fact_reviews : point-in-time join to dim_product versions
                                     agg_* : business aggregates (BQ1–BQ6)
                                             │
 price events ─► Kafka topic / file dir ─► Spark Structured Streaming ─► gold/price_alerts
 (real: diff of two crawl days)             foreachBatch MERGE + checkpoint, latency_sec per alert
                                             │
                                             ▼
                                   SERVING  (Parquet export) ─► PostgreSQL / SQLite DWH ─► Power BI (PBIP)
```

Orchestration: Airflow in Docker (`run.bat airflow`). `dags/dag_daily_market_crawl.py` runs every day at 09:00 Vietnam time and then starts `dags/dag_medallion_etl.py`, which ends with the DWH load and the dashboard source refresh; a failed task is logged and, if configured, sent to Telegram. `spark/run_medallion_pipeline.py` runs the same Spark steps by hand in one local SparkSession.

---

## 💡 Engineering highlights

1. **Recursive price-bisection crawler** – Tiki's listing API stops paginating at ~2,000 items per query. The crawler counts items per price range and splits the range in half until each range is under the limit, so a whole category can be collected (`crawl_product_ids.py`).
2. **Daily snapshots** – each crawl day writes its own files and fetches every tracked product again (listing of the day + products active on the previous day), so `fact_product_snapshot` gains one row per product per day. A run interrupted mid-day resumes from that day's file. The crawler identifies itself as a script and stops after repeated HTTP 403 instead of writing a partial day.
3. **Idempotent loads everywhere** – Bronze uses an insert-only MERGE on a SHA-256 of the raw payload; Silver upserts only when a newer crawl arrives; facts MERGE on their grain; the stream sink MERGEs on `alert_id`. Re-running any task does not duplicate data.
4. **SCD Type 2 with Delta MERGE** (`silver_to_gold_dimensions.py`) – a hash of the tracked attributes (name, list price, brand, seller, subcategory) is compared with the current row; changed products get their current version expired and a new version inserted in the same MERGE ("staged updates" pattern). Selling price, which changes daily, is kept in `fact_product_snapshot` instead of exploding the dimension.
5. **Point-in-time joins** – facts link to the `dim_product` version that was valid at snapshot / review time.
6. **Data quality circuit breaker** – 12 checks (not-empty, not-null, unique keys, value ranges, anomaly rate) on the Silver Delta tables; any critical failure raises and stops the DAG before Gold.
7. **Structured Streaming with measured latency** – Kafka or file source, `foreachBatch` MERGE into Delta with a checkpoint (restart-safe), and every alert stores `latency_sec`.
8. **No Python UDFs** – all transforms are native Spark SQL expressions; only underthesea tokenization runs on the driver over distinct review texts.

---

## 📊 Findings from the latest crawl (2026-12-26)

Numbers below use the **latest crawl day only** (the same rule in Spark, the DWH views and the Power BI measures, so crawl days are never added together). They describe **2,321 products (almost all priced below 1.5M VND, see limitations) in one Tiki category**; "revenue" is `price × quantity_sold` (all-time units, as displayed by Tiki), so treat it as indicative. Details: [docs/insights_and_recommendations.md](docs/insights_and_recommendations.md).

| Question | Result (latest crawl) | Read it as |
|:---|:---|:---|
| **BQ2 Brand concentration** | Top 5 brands = **80.7%** of estimated revenue across **295** brands (Lock&Lock 35.3%, Toshiba 16.4%, Sunhouse 12.8%, Philips 12.0%, VinBuy 4.2%) | A few brands dominate. The rise from 71.1% on 2026-12-15 comes from products that entered the crawl list: on the same products it is 73.9% → 74.3% |
| **1P vs 3P** | **Tiki Trading** = **80.1%** of estimated revenue (203 sellers in total) | First-party selling dominates (69% on the constant set of products) |
| **BQ1 Discount vs sales** | Median units sold: **1** at 0–10% discount (1,793 SKUs) vs **14** at 30–50% (328 SKUs). Average rating does not drop with deeper discounts (4.45 → 4.65) | Products on a 30–50% discount are the better sellers (correlation, not causation); above 50% only 26 SKUs are left, too few to judge |
| **BQ3 Quality watchlist** | **84** SKUs with ≥ 5 reviews and rating < 4.5 | Candidates for a vendor quality check |
| **BQ4 Assortment gaps** | **69 of 177** subcategory × price-segment cells have no product (three segments below 1.5M VND; the 1.5M–3M segment holds 5 SKUs because of the crawl cap and is left out) | Where the category has no offer at a price point |
| **BQ6 Negative reviews** | Of **776** 1–2★ reviews, keyword rules tag **10.4%** as after-sales (returns/refunds/CS) and **13.8%** as product defects | Most negative reviews match neither keyword list, so the rules need a better classifier before drawing conclusions |
| **Prices, 2026-12-15 to 2026-12-26** | Price index **100.6** on 1,913 products with the same seller on all nine crawl days: 89 dearer, 34 cheaper, 1,790 unchanged | Prices were almost flat; changes come in batches by brand |

---

## ⚡ Quick start

```bash
pip install -r requirements.txt          # needs Java 17 for PySpark
run.bat crawl 2000                       # today's snapshot: products + new reviews (omit 2000 for the whole category)
run.bat medallion                        # Bronze → Silver → Quality Gate → Gold → Stream → Serving
run.bat dwh                              # load serving layer into PostgreSQL (SQLite fallback)
run.bat dashboard                        # refresh Power BI sources

# or let Airflow do all of the above every day (needs Docker Desktop running)
run.bat airflow                          # PostgreSQL + Airflow, UI at http://localhost:8085 (admin / admin)
run.bat test                             # unit + Spark/Delta integration tests
python -m spark.streaming.measure_latency   # reproduce the streaming latency benchmark
```

Streaming from Kafka instead of files:

```bash
docker compose up -d kafka
python -m data_collection.detect_price_changes --publish-kafka          # real changes between the two latest crawl days
python -m kafka_pipeline.producers.price_event_producer --count 200 --rate 5   # or simulated load
python -m spark.streaming.price_alert_stream --source kafka --trigger continuous --interval 2
```

---

## 🧪 Tests

`tests/test_spark_delta.py` runs the real PySpark/Delta code on a local SparkSession:

| Test | What it proves |
|:---|:---|
| `test_bronze_ingestion_is_idempotent` | ingesting the same file twice adds 0 rows |
| `test_bronze_loads_new_daily_files_and_rereads_the_newest` | only new daily files are read; a day's file that grew is picked up |
| `test_second_crawl_day_adds_snapshot_and_scd2_version` | a second crawl day adds a second `date_key` per product; a list-price change creates version 2 |
| `test_silver_products_keeps_latest_and_normalizes` | newest crawl wins, brand aliases, discount recompute, anomaly flag; Spark rule = Python reference |
| `test_scd2_creates_new_version_only_on_change` | changed list price → v1 expired, v2 current, `valid_to(v1) = valid_from(v2)`; re-run is a no-op |
| `test_structured_streaming_price_alerts` | correct alerts from a file stream; restart from checkpoint reprocesses nothing |
| `test_quality_gate_reads_delta_and_blocks_bad_data` | duplicate keys in Silver Delta stop the pipeline |

The other test files cover crawler parsing, price-change detection (same event IDs on every run, only products seen on both days), the Kafka price-event schema and the broker-required switch, quality checks, the orchestration (task lists point at real modules, docker-compose mounts what they need, failure notification with and without Telegram), the DWH loader and views (on two-day data: KPIs use the latest crawl day only, a second load does not fail) and the Power BI project files (facts join `dim_product` on `product_sk`). CI (GitHub Actions) runs everything with Java 17 + Python 3.11.

---

## ⚠️ Known limitations

- **Sample, not the full category:** every crawl used a 2,000-product cap (`run.bat crawl 2000`). Tiki reports at most 2,000 items per query, so the bisection split the category into price intervals, and these are crawled from low to high price; on 2026-12-15 the cap was reached at 1.3M VND. The findings therefore describe the lower-priced part of the category, and shares move when a best-seller enters the list. Remove the cap to collect everything.
- Runs Spark in `local[*]` mode on one machine; the docker-compose Spark cluster is not used by the jobs yet.
- Price-change events are real but coarse: they are the difference between two crawl days, so the stream learns about a change at the next crawl, not when Tiki changes the price, and a flash sale cannot be told apart from an ordinary cut (`is_flash_sale` is always false). `latency_sec` measures detection → alert written. The simulator is still used for the latency benchmark; its alerts stay out of the serving layer.
- The Kafka-source latency was measured once, on a laptop that was also building a Docker image at the time.
- Ten crawl days so far (2026-11-16, 2026-12-15 to 2026-12-19, 2026-12-21, 2026-12-23, 2026-12-24, 2026-12-26). From 2026-12-17 to 2026-12-26 Airflow did 7 runs without manual help and all succeeded at the first attempt (16,674 requests, none failed), always as catch-up runs later in the day because the containers were not up at 09:00. 2026-12-20, 2026-12-22 and 2026-12-25 are missing because the system was not switched on, and a missed day cannot be crawled afterwards: running on a laptop is the weak point.
- A price drop can also mean that another seller took over the product page. Such alerts are labelled `SELLER_CHANGE` instead of `STEEP_PRICE_DROP` (5 of the 27 alerts up to 2026-12-24); events published to Kafka before 2026-12-24 do not carry the flag, so replaying the topic from the start would label them as plain drops.
- Day-over-day revenue is not comparable: the estimate is the current price times the all-time units sold, so it grows when products are added to the list (19.2 of the 14.7 billion VND rise on 2026-12-16) and when prices go up without any sale (2.4 billion on 2026-12-18 with 31 more units sold).
- Price changes are only counted for products with a seller on both days, because Tiki keeps showing a different price after a product loses its seller. A change that happens while a product has no seller is therefore missed by the events; `vw_price_changes` compares with the last day that had a seller.
- `quantity_sold` (all-time, as shown by Tiki) is not monotonic: it falls to 0 when a product loses its seller and changes when another seller takes over. Even with the same seller it can jump (one juicer gained 2,047 units in a day), so day-over-day sales cannot be derived from it reliably.
- At most 20 reviews are fetched per product and crawl day, newest first since 2026-12-15. The reviews collected before that were ordered by helpfulness, so the current review set is not a random or a most-recent sample, and a product that gets more than 20 new reviews between two crawls still loses some.
- Power BI reads the exported Excel/CSV files, not PostgreSQL. The model was checked in Power BI Desktop by querying its engine after a refresh (relationships, measures, numbers equal to the SQL views); the seven pages were reviewed visually on 2026-12-26, which uncovered two tables that never loaded and a chart built on a flag that is always false (`is_official_seller`); both are fixed.
- MinIO/S3A settings exist but the `hadoop-aws` jar is not wired in; storage is the local filesystem.
- Telegram failure notifications: a test message sent by hand arrived (2026-12-15). `tiki_quality_gate_drill` (started by hand, expected to fail) exercises the gate and the notification on a damaged copy of Silver; run in Airflow on 2026-12-16: the gate failed on the planted errors, Gold did not run and the real lakehouse was unchanged.
- The Airflow image (`docker/airflow/Dockerfile`) is about 3.7 GB and each Spark task starts its own local driver, so the ETL takes about 8.5 minutes in Airflow against about 2.5 minutes in one local session.
- Spark 3.5 Python workers do not run on Python 3.12 on Windows; the pipeline avoids Python UDFs, so it works there anyway.

---

## 🗺️ Roadmap & journal

- [docs/roadmap.md](docs/roadmap.md) – phased plan from demo to a daily production-style run (in Vietnamese).
- [docs/journal.md](docs/journal.md) – dated log of what was changed, why, and how it was verified (in Vietnamese).

---

## 👤 Author
- **GitHub:** [@TrungPham233](https://github.com/TrungPham233)
