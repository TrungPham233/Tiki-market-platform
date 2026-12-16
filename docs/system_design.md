# 🏗️ System Design Document (SDD)

## 1. Executive Summary
- **Project Name:** Real-time E-Commerce Market & Price Monitoring Platform
- **Domain:** Kitchen Appliances on Tiki.vn (expandable to all categories)
- **Primary Users:** Category Manager, Pricing Strategy Analyst, Brand Relationship Lead
- **Architecture Style:** Kappa + Lambda hybrid (Event-driven streaming via Kafka + Medallion Lakehouse via Spark & Delta Lake + DWH serving for BI)

---

## 2. Business Objectives & SLA
1. **Flash Sale & Price Drop Alert:** Detect price drops > 30% within 10 seconds of occurrence.
2. **Daily Category Market Pulse:** Refresh market share, CR5 index, and assortment gap metrics by 06:00 AM daily.
3. **Voice of Customer (VoC) Tracking:** Automatically detect surge in negative review keywords (`trả hàng`, `hàng giả`, `lỗi`).
4. **Data Integrity:** Zero silent schema violations; fail-fast validation before promoting data to Gold layer.

---

## 3. Architecture Overview

```
 [Tiki public APIs]  -- daily crawl (Airflow, 09:00 Vietnam time)
        |
        v
 data/raw/<dataset>/<dataset>_YYYYMMDD.jsonl   (one set of files per crawl day)
        |                                   \
        | batch                              \  diff of the two latest days
        v                                     v
 [PySpark + Delta Lake]                  [Apache Kafka]  topic: raw-price-events
   Bronze -> Silver -> quality gate           |
   -> Gold (star schema, SCD2)                v
        |                              [Spark Structured Streaming]
        |<------ gold/price_alerts ----  alert when the price drops by 30% or more
        v
 serving Parquet --> [PostgreSQL DWH] --> [Power BI]

 Any failed task --> log + [Telegram]
```

---

> The diagram shows what runs today. Storage is the local filesystem (MinIO is configured but not
> wired in) and Spark runs in `local[*]` mode inside the Airflow container. See section 4b and [roadmap.md](roadmap.md).

---

## 4. Key Design Decisions & Trade-Offs

| Decision | Alternative Considered | Justification |
|:---|:---|:---|
| **Kafka (KRaft mode)** | Kafka + Zookeeper / RabbitMQ | KRaft eliminates Zookeeper overhead, saving ~500MB RAM locally. Kafka provides replayability and offset management critical for data recovery. |
| **Delta Lake over Parquet** | Raw Parquet / CSV | Delta Lake enables ACID transactions, `MERGE INTO` (Upsert for SCD Type 2), and Time Travel audit. |
| **LocalExecutor for Airflow** | CeleryExecutor / DockerOperator | Lightweight for local single-node development, zero Redis dependency required. |
| **MinIO** | AWS S3 directly | 100% free, runs offline, zero AWS billing risk, S3-API compatible. |
| **PostgreSQL for Serving** | Snowflake / ClickHouse | Lightweight, native integration with Power BI via DirectQuery / Import mode. |
| **MERGE-based writes everywhere** | Append / overwrite | Bronze (insert-only on payload hash), Silver (upsert, newer crawl wins), SCD2 dimension, facts and stream sink are all MERGEs, so any task can be re-run safely. |
| **No Python UDFs** | pandas UDFs | Transforms are native Spark SQL expressions (JVM-side, no Python serialization). Only underthesea tokenization runs on the driver, over distinct review texts. |
| **List price in SCD2, selling price in facts** | Price as SCD2 attribute | Selling price changes almost daily; tracking it in the dimension would explode `dim_product`. Daily selling price history lives in `fact_product_snapshot` (grain: product x day). |

---

## 4b. Implementation Status (what runs today)

| Component | Status |
|:---|:---|
| Crawler (recursive price bisection) | Runs against Tiki's public APIs; last run: 2,000 kitchen-appliance products + reviews |
| Bronze / Silver / Gold | PySpark 3.5 + Delta Lake 3.2, `local[*]` mode, local filesystem |
| Quality gate | 12 checks on Silver Delta tables, blocks Gold on failure |
| SCD Type 2 | Delta MERGE on `dim_product`; covered by `tests/test_spark_delta.py` |
| Price-alert stream | Spark Structured Streaming, Kafka source in the scheduled run (`--source kafka --trigger available-now`), file source for runs without a broker. Latency benchmarked on both (`spark/streaming/measure_latency.py`) |
| Price-change events | Real since 2026-12-15: `data_collection/detect_price_changes.py` compares the two latest crawl days and publishes one event per changed price, for products with a seller on both days (`event_source = snapshot_diff`, stable `event_id`). The simulator remains for load tests only; alerts of simulated events are not exported to the serving layer |
| Kafka topics | Only `raw-price-events`. `raw-products` and `raw-reviews` were removed: nothing consumed them, and a once-a-day batch crawl does not need a broker between the crawler and Bronze |
| Daily crawl | Repeatable since 2026-12-15: one set of files per crawl day, every tracked product is fetched again, an interrupted day can be resumed. Scheduled by the Airflow crawl DAG, or by hand with `run.bat crawl` |
| Failure notification | `dags/alerting.py` is the `on_failure_callback` of both DAGs: it logs the failed task and sends it to Telegram when `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` are set. Verified with a real failed task (log line) and with unit tests (fake HTTP call); no real Telegram message sent yet |
| Power BI source | Excel/CSV exported to `dashboard/data/`, not a live PostgreSQL connection |
| MinIO / S3A | Config present (`USE_MINIO=true`) but the `hadoop-aws` jar is not wired in; default storage is the local filesystem |
| Airflow in Docker | Runs since 2026-12-15 (`run.bat airflow`). Custom image `docker/airflow/Dockerfile`: Airflow 2.8.3 + Java 17 + a separate virtualenv with the project requirements (Airflow pins SQLAlchemy < 2, the project needs 2). Metadata in its own `airflow` database, not in `tiki_dwh`. `tiki_daily_market_crawl` (02:00 UTC = 09:00 Vietnam) starts `tiki_medallion_etl_pipeline` when the crawl is complete; the ETL ends with the PostgreSQL load and the dashboard source refresh. Tasks are listed in `dags/pipeline_tasks.py`. Not yet observed: a scheduled run on a new crawl day, a week without manual intervention |

---

## 5. Port Allocation Reference

- **Kafka UI:** `http://localhost:8080`
- **Spark Master UI:** `http://localhost:8081`
- **Airflow Web UI:** `http://localhost:8085` (admin/admin)
- **MinIO Console:** `http://localhost:9001` (admin/admin12345)
- **MinIO S3 API:** `http://localhost:9000`
- **PostgreSQL DWH:** `localhost:5432` (db: `tiki_dwh`, user: `postgres`, pw: `postgres`)

