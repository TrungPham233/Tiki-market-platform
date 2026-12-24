"""
Integration tests for the PySpark + Delta Lake pipeline (run on a local SparkSession).

Covers: idempotent Bronze ingestion, Silver dedup/cleaning rules, SCD Type 2 MERGE,
Structured Streaming alerts, and the quality gate over Delta tables.
Skipped automatically when Java/PySpark is not available.
"""
import json
import shutil
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

pyspark = pytest.importorskip("pyspark")
if shutil.which("java") is None and not __import__("os").environ.get("JAVA_HOME"):
    pytest.skip("Java is required for Spark tests", allow_module_level=True)

import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

# Test DataFrames are built from pandas (Arrow) rather than Python lists: the pipeline
# itself uses no Python UDFs/workers, so the tests avoid them too (PySpark 3.5 workers
# do not run on Python 3.12 on Windows).


def sdf(spark, rows, schema=None):
    pdf = pd.DataFrame(rows, columns=schema)
    return spark.createDataFrame(pdf)


@pytest.fixture(scope="module")
def spark():
    from spark.spark_session import get_spark_session
    session = get_spark_session("pytest_spark_delta")
    yield session
    session.stop()


def write_jsonl(path: Path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8")


def product(pid, price, original, brand="Philips", seller="1", crawled="2026-11-01T00:00:00+00:00", **kw):
    row = {
        "product_id": pid, "name": f"Product {pid}", "price": price, "original_price": original,
        "discount_rate": 0, "rating_average": 4.5, "review_count": 10, "quantity_sold": 100,
        "brand_id": "b1", "brand_name": brand, "seller_id": seller, "seller_name": "Tiki Trading",
        "is_official_seller": True, "subcategory_id": "s1", "subcategory_name": "Nồi chiên",
        "crawled_at": crawled,
    }
    row.update(kw)
    return row


def test_bronze_ingestion_is_idempotent(spark, tmp_path):
    from spark.jobs.ingest_to_bronze import ingest_jsonl_to_bronze

    raw = tmp_path / "products_raw.jsonl"
    write_jsonl(raw, [product(1, 100_000, 120_000), product(2, 200_000, 200_000)])
    bronze = (tmp_path / "bronze").as_posix()

    assert ingest_jsonl_to_bronze(spark, raw, "products", bronze) == 2
    assert ingest_jsonl_to_bronze(spark, raw, "products", bronze) == 0  # same file again
    assert spark.read.format("delta").load(f"{bronze}/products").count() == 2


def test_silver_products_blank_keys_become_unknown(spark, tmp_path):
    from spark.jobs.bronze_to_silver_products import process_bronze_to_silver_products
    from spark.jobs.ingest_to_bronze import ingest_jsonl_to_bronze

    raw = tmp_path / "products_raw.jsonl"
    write_jsonl(raw, [
        product(1, 100_000, 100_000, subcategory_id="", subcategory_name=""),
        product(2, 100_000, 100_000, seller=None, seller_name=" ", brand_id=" "),
        product(3, 100_000, 100_000),
    ])
    bronze, silver = (tmp_path / "bronze").as_posix(), (tmp_path / "silver").as_posix()
    ingest_jsonl_to_bronze(spark, raw, "products", bronze)
    process_bronze_to_silver_products(spark, bronze, silver)

    rows = {r["product_id"]: r for r in spark.read.format("delta").load(f"{silver}/products").collect()}
    assert (rows[1]["subcategory_id"], rows[1]["subcategory_name"]) == ("unknown", "Chưa phân loại")
    assert (rows[2]["seller_id"], rows[2]["seller_name"], rows[2]["brand_id"]) == ("unknown", "Unknown", "unknown")
    assert (rows[3]["subcategory_id"], rows[3]["seller_id"], rows[3]["brand_id"]) == ("s1", "1", "b1")


def test_silver_products_keeps_latest_and_normalizes(spark, tmp_path):
    from spark.jobs.bronze_to_silver_products import (
        normalize_brand, normalize_brand_col, process_bronze_to_silver_products,
    )
    from spark.jobs.ingest_to_bronze import ingest_jsonl_to_bronze

    raw = tmp_path / "products_raw.jsonl"
    write_jsonl(raw, [
        product(1, 100_000, 200_000, brand=" locknlock ", crawled="2026-11-01T00:00:00+00:00"),
        product(1, 90_000, 200_000, brand="LocknLock", crawled="2026-11-02T00:00:00+00:00"),
        product(2, 300_000, 250_000, brand="", crawled="2026-11-02T00:00:00+00:00"),
    ])
    bronze, silver = (tmp_path / "bronze").as_posix(), (tmp_path / "silver").as_posix()
    ingest_jsonl_to_bronze(spark, raw, "products", bronze)
    assert process_bronze_to_silver_products(spark, bronze, silver) == 2

    rows = {r["product_id"]: r for r in spark.read.format("delta").load(f"{silver}/products").collect()}
    assert rows[1]["price"] == 90_000            # newest crawl wins
    assert rows[1]["brand_name"] == "Lock&Lock"
    assert rows[1]["discount_rate_calc"] == 55.0
    assert rows[2]["brand_name"] == "Unknown"
    assert rows[2]["is_price_anomaly"] is True   # original < price

    # Spark expression and Python reference agree
    samples = ["PHILIPS", "lock and lock", "  Tefal ", "", None, "NewBrand"]
    df = sdf(spark, {"b": pd.Series(samples, dtype="object")})
    got = [r[0] for r in df.select(normalize_brand_col(F.col("b"))).collect()]
    assert got == [normalize_brand(s) for s in samples]


def test_scd2_creates_new_version_only_on_change(spark, tmp_path):
    from spark.jobs.silver_to_gold_dimensions import apply_scd2, prepare_product_changes

    target = (tmp_path / "dim_product").as_posix()

    def silver(original_price, crawled):
        return sdf(spark, [product(1, 100_000, original_price, crawled=crawled),
                           product(2, 50_000, 60_000, crawled=crawled)]) \
            .withColumn("crawled_at", F.to_timestamp("crawled_at")) \
            .withColumn("original_price", F.col("original_price").cast("double")) \
            .withColumn("origin", F.lit("VN")).withColumn("warranty_type", F.lit("x")) \
            .withColumn("power_wattage", F.lit("")).withColumn("capacity", F.lit(""))

    s1 = apply_scd2(spark, prepare_product_changes(silver(120_000.0, "2026-11-01T00:00:00+00:00")), target)
    assert s1["inserted_versions"] == 2

    # product 1 list price changes, product 2 unchanged
    s2 = apply_scd2(spark, prepare_product_changes(silver(150_000.0, "2026-11-05T00:00:00+00:00")), target)
    assert s2["inserted_versions"] == 1 and s2["expired_versions"] == 1

    dim = spark.read.format("delta").load(target)
    p1 = {r["version"]: r for r in dim.filter("product_id = 1").collect()}
    assert set(p1) == {1, 2}
    assert p1[1]["is_current"] is False and p1[2]["is_current"] is True
    assert p1[1]["valid_to"] == p1[2]["valid_from"]
    assert p1[2]["product_sk"] == "1_v2" and p1[2]["original_price"] == 150_000.0
    assert dim.filter("product_id = 2").count() == 1

    # re-running the same load is a no-op
    s3 = apply_scd2(spark, prepare_product_changes(silver(150_000.0, "2026-11-05T00:00:00+00:00")), target)
    assert s3["inserted_versions"] == 0 and s3["expired_versions"] == 0
    assert dim.count() == 3


def test_structured_streaming_price_alerts(spark, tmp_path):
    from spark.streaming.price_alert_stream import run_price_alert_stream

    events_dir = tmp_path / "events"
    base = {"product_name": "X", "brand_name": "B", "seller_name": "S", "original_price": 1.0,
            "event_timestamp": "2026-11-16T10:00:00+00:00"}
    write_jsonl(events_dir / "e1.jsonl", [
        {**base, "event_id": "a", "product_id": 1, "old_price": 100.0, "new_price": 50.0,
         "price_change_pct": -50.0, "is_flash_sale": False},
        {**base, "event_id": "b", "product_id": 2, "old_price": 100.0, "new_price": 95.0,
         "price_change_pct": -5.0, "is_flash_sale": False},
        {**base, "event_id": "c", "product_id": 3, "old_price": 100.0, "new_price": 90.0,
         "price_change_pct": -10.0, "is_flash_sale": True, "event_source": "simulated"},
        # a real price change, delivered twice (e.g. published again after a retry)
        {**base, "event_id": "d", "product_id": 4, "old_price": 100.0, "new_price": 60.0,
         "price_change_pct": -40.0, "is_flash_sale": False, "event_source": "snapshot_diff"},
        {**base, "event_id": "d", "product_id": 4, "old_price": 100.0, "new_price": 60.0,
         "price_change_pct": -40.0, "is_flash_sale": False, "event_source": "snapshot_diff"},
        # another seller took over the page at a lower price
        {**base, "event_id": "e", "product_id": 5, "old_price": 100.0, "new_price": 60.0,
         "price_change_pct": -40.0, "is_flash_sale": False, "event_source": "snapshot_diff",
         "seller_changed": True},
    ])
    gold, ckpt = (tmp_path / "gold").as_posix(), tmp_path / "ckpt"

    stats = run_price_alert_stream(spark, "files", "available-now", events_dir=events_dir,
                                   gold_path=gold, checkpoint_dir=ckpt)
    assert stats["alerts"] == 4  # a, c, d (once), e
    alerts = {r["event_id"]: r for r in spark.read.format("delta").load(f"{gold}/price_alerts").collect()}
    assert alerts["a"]["event_source"] == "simulated"  # events without a source are not treated as real
    assert alerts["d"]["event_source"] == "snapshot_diff"
    assert alerts["a"]["alert_type"] == "STEEP_PRICE_DROP"
    assert alerts["c"]["alert_type"] == "FLASH_SALE_DETECTED"
    assert alerts["d"]["alert_type"] == "STEEP_PRICE_DROP"
    assert alerts["e"]["alert_type"] == "SELLER_CHANGE"
    assert alerts["a"]["latency_sec"] > 0

    # restart with the same checkpoint: nothing is reprocessed
    stats2 = run_price_alert_stream(spark, "files", "available-now", events_dir=events_dir,
                                    gold_path=gold, checkpoint_dir=ckpt)
    assert stats2["alerts"] == 4

    # the serving layer only gets alerts of real price changes
    import pandas as pd
    from spark.jobs.export_serving import export_real_alerts
    out = tmp_path / "serving" / "price_alerts.parquet"
    assert export_real_alerts(spark, f"{gold}/price_alerts", out) == 2
    served = pd.read_parquet(out)
    assert sorted(served["event_id"]) == ["d", "e"] and "event_source" not in served.columns


def test_quality_gate_reads_delta_and_blocks_bad_data(spark, tmp_path):
    from dags.data_quality import DataQualityError, run_silver_quality_gate_delta

    silver = (tmp_path / "silver").as_posix()
    sdf(spark, [(1, "A", 10.0, 4.0, False), (1, "B", 20.0, 9.0, False)],
        ["product_id", "name", "price", "rating_average", "is_price_anomaly"]) \
        .write.format("delta").save(f"{silver}/products")
    sdf(spark, [(10, 1, 5)], ["review_id", "product_id", "rating"]) \
        .write.format("delta").save(f"{silver}/reviews")

    with pytest.raises(DataQualityError, match="UNIQUE_product_id"):
        run_silver_quality_gate_delta(spark, silver)


def test_bronze_loads_new_daily_files_and_rereads_the_newest(spark, tmp_path):
    from data_collection.config import daily_file
    from spark.jobs.ingest_to_bronze import ingest_raw_dataset, select_files_to_ingest

    a, b, c = Path("products_raw.jsonl"), Path("products_20261215.jsonl"), Path("products_20261216.jsonl")
    assert select_files_to_ingest([a, b, c], []) == [a, b, c]
    assert select_files_to_ingest([a, b, c], [a.name, b.name]) == [c]
    assert select_files_to_ingest([a, b], [a.name, b.name]) == [b]     # newest may have grown

    raw, bronze = tmp_path / "raw", (tmp_path / "bronze").as_posix()
    write_jsonl(raw / "products_raw.jsonl", [product(1, 100_000, 120_000)])
    assert ingest_raw_dataset(spark, "products", raw, bronze)["new_rows"] == 1

    day2 = daily_file("products", "20261215", raw)
    write_jsonl(day2, [product(1, 90_000, 120_000, crawled="2026-12-15T02:00:00+00:00")])
    r = ingest_raw_dataset(spark, "products", raw, bronze)
    assert r["per_file"] == {"products_20261215.jsonl": 1}             # the old file is not read again

    # the crawl of that day is resumed and appends one more product
    with open(day2, "a", encoding="utf-8") as f:
        f.write(json.dumps(product(2, 50_000, 60_000, crawled="2026-12-15T02:05:00+00:00")) + "\n")
    assert ingest_raw_dataset(spark, "products", raw, bronze)["new_rows"] == 1
    assert ingest_raw_dataset(spark, "products", raw, bronze)["new_rows"] == 0
    assert spark.read.format("delta").load(f"{bronze}/products").count() == 3


def test_second_crawl_day_adds_snapshot_and_scd2_version(spark, tmp_path):
    """Roadmap phase 1: two crawl days -> two date_keys per product, v2 when the list price changes."""
    from data_collection.config import daily_file
    from spark.jobs.bronze_to_silver_products import process_bronze_to_silver_products
    from spark.jobs.ingest_to_bronze import ingest_raw_dataset
    from spark.jobs.silver_to_gold_aggregations import compute_business_aggregates
    from spark.jobs.silver_to_gold_dimensions import process_dimensions
    from spark.jobs.silver_to_gold_facts import process_facts

    raw = tmp_path / "raw"
    bronze, silver, gold = [(tmp_path / n).as_posix() for n in ("bronze", "silver", "gold")]

    sdf(spark, [(10, 1, "h", 5, "positive", False, False, 0, "tot",
                 "2019-05-01T00:00:00+00:00", "2026-11-16T12:00:00+00:00")],
        ["review_id", "product_id", "customer_hash", "rating", "sentiment_label",
         "is_after_sales_complaint", "is_defect_complaint", "thank_count", "tokenized_text",
         "created_at", "crawled_at"]) \
        .withColumn("created_at", F.to_timestamp("created_at")) \
        .withColumn("crawled_at", F.to_timestamp("crawled_at")) \
        .write.format("delta").save(f"{silver}/reviews")

    def run_day():
        ingest_raw_dataset(spark, "products", raw, bronze)
        process_bronze_to_silver_products(spark, bronze, silver)
        process_dimensions(spark, silver, gold)
        return process_facts(spark, silver, gold)

    # day 1: file written before the daily layout (no crawl_date field)
    write_jsonl(raw / "products_raw.jsonl", [
        product(1, 100_000, 120_000, crawled="2026-11-16T12:00:00+00:00"),
        product(2, 50_000, 60_000, crawled="2026-11-16T12:00:00+00:00"),
        product(3, 70_000, 70_000, crawled="2026-11-16T12:00:00+00:00"),   # not crawled on day 2
    ])
    assert run_day()["fact_product_snapshot"] == 3

    # day 2: crawled at 01:30 Vietnam time on Dec 15 (still Dec 14 in UTC).
    # product 1: selling price and list price change; product 2: selling price only.
    write_jsonl(daily_file("products", "20261215", raw), [
        product(1, 90_000, 150_000, crawled="2026-12-14T18:30:00+00:00", crawl_date="2026-12-15"),
        product(2, 45_000, 60_000, crawled="2026-12-14T18:31:00+00:00", crawl_date="2026-12-15"),
    ])
    assert run_day()["fact_product_snapshot"] == 5

    snap = {(r["product_id"], r["date_key"]): r
            for r in spark.read.format("delta").load(f"{gold}/fact_product_snapshot").collect()}
    assert set(snap) == {(1, 20261116), (2, 20261116), (3, 20261116), (1, 20261215), (2, 20261215)}
    assert snap[(1, 20261116)]["price"] == 100_000 and snap[(1, 20261215)]["price"] == 90_000
    assert snap[(1, 20261116)]["product_sk"] == "1_v1" and snap[(1, 20261215)]["product_sk"] == "1_v2"
    assert snap[(2, 20261215)]["product_sk"] == "2_v1"       # price-only change: no new version

    dim = spark.read.format("delta").load(f"{gold}/dim_product")
    assert {r["version"] for r in dim.filter("product_id = 1").collect()} == {1, 2}
    assert dim.filter("product_id = 2").count() == 1

    # running the same day again changes nothing
    assert run_day()["fact_product_snapshot"] == 5
    assert dim.count() == 4

    # roadmap phase 2: aggregates describe the latest crawl day only (no double counting)
    stats = compute_business_aggregates(spark, gold)
    assert stats["snapshot_date_key"] == 20261215 and stats["skus"] == 2
    share = spark.read.format("delta").load(f"{gold}/agg_brand_market_share").collect()
    assert sum(r["sku_count"] for r in share) == 2
    assert sum(r["total_estimated_revenue"] for r in share) == (90_000 + 45_000) * 100

    # dim_date reaches back to the oldest review, so every fact date has a dimension row
    date_keys = {r["date_key"] for r in spark.read.format("delta").load(f"{gold}/dim_date").select("date_key").collect()}
    assert min(date_keys) == 20190101
    fact_dates = {r["date_key"] for r in spark.read.format("delta").load(f"{gold}/fact_reviews").select("date_key").collect()}
    assert fact_dates <= date_keys and {20261116, 20261215} <= date_keys
