"""
Tests for the Data Warehouse sync and the analytics views.

The views in data_warehouse/sql/views.sql are shared by PostgreSQL and SQLite, so
running them on SQLite here exercises the same definitions.
"""
import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_warehouse.load_gold_to_postgres import TABLES, run_dwh_sync, view_names

CSV_DIR = PROJECT_ROOT / "dashboard" / "data"


def snapshot_row(pid, date_key, price, qty, discount=0.0, rating=4.0, reviews=10, brand="b1"):
    return {
        "snapshot_id": f"{pid}_{date_key}", "date_key": date_key, "product_sk": f"{pid}_v1",
        "product_id": pid, "brand_id": brand, "seller_id": "s1", "subcategory_id": "c1",
        "price": float(price), "original_price": float(price), "discount_rate_calc": float(discount),
        "quantity_sold": qty, "rating_average": float(rating), "review_count": reviews,
        "price_segment": "Dưới 200k", "is_discount_discrepancy": False,
    }


def write_serving(tmp_path: Path, frames: dict) -> Path:
    serving = tmp_path / "serving"
    serving.mkdir()
    for name, df in frames.items():
        df.to_parquet(serving / f"{name}.parquet", index=False)
    return serving


def query(engine, sql):
    with engine.connect() as conn:
        return conn.execute(text(sql)).fetchall()


def test_views_use_latest_crawl_day_and_shared_rules(tmp_path):
    """Two crawl days: 'current state' views must not add the days together."""
    snap = pd.DataFrame([
        # day 1: three products
        snapshot_row(1, 20261116, 100, 10, discount=49.99),
        snapshot_row(2, 20261116, 200, 5, brand="b2"),
        snapshot_row(3, 20261116, 300, 1),
        # day 2: product 1 got cheaper, product 2 unchanged, product 3 is gone
        snapshot_row(1, 20261215, 80, 12, discount=50.0, rating=3.0, reviews=6),
        snapshot_row(2, 20261215, 200, 5, discount=49.99, rating=0.0, reviews=0, brand="b2"),
    ])
    frames = {
        "fact_product_snapshot": snap,
        "dim_brand": pd.DataFrame({"brand_id": ["b1", "b2"], "brand_name": ["Alpha", "Beta"]}),
        "dim_seller": pd.DataFrame({"seller_id": ["s1"], "seller_name": ["Shop"], "is_official_seller": [True]}),
        "dim_subcategory": pd.DataFrame({"subcategory_id": ["c1"], "subcategory_name": ["Nồi"]}),
        "dim_product": pd.DataFrame({"product_sk": ["1_v1", "2_v1", "3_v1"], "product_id": [1, 2, 3],
                                     "name": ["P1", "P2", "P3"]}),
        "fact_reviews": pd.DataFrame({
            "review_id": [1, 2, 3, 4], "product_sk": ["1_v1"] * 4, "product_id": [1] * 4,
            "sentiment_label": ["negative", "negative", "negative", "positive"],
            "is_after_sales_complaint": [True, False, False, True],
            "is_defect_complaint": [False, True, True, False]}),
    }
    engine = create_engine(f"sqlite:///{tmp_path / 'dwh.db'}")
    serving = write_serving(tmp_path, frames)
    loaded = run_dwh_sync(serving, engine, "sqlite")
    assert loaded["fact_product_snapshot"] == 5
    assert run_dwh_sync(serving, engine, "sqlite") == loaded      # a second load rebuilds cleanly

    day, skus, units, revenue, avg_rating = query(engine, """
        SELECT snapshot_date_key, total_skus, total_units_sold, total_estimated_revenue, category_avg_rating
        FROM analytics_vw_market_overview""")[0]
    assert (day, skus, units) == (20261215, 2, 17)
    assert revenue == 80 * 12 + 200 * 5                           # day 2 only, not both days
    assert avg_rating == 3.0                                      # the unrated product is left out

    shares = dict(query(engine, "SELECT brand_name, revenue_share_pct FROM analytics_vw_brand_market_share"))
    assert shares == {"Beta": 51.02, "Alpha": 48.98}

    brackets = dict(query(engine, "SELECT discount_bracket, sku_count FROM analytics_vw_discount_saturation"))
    assert brackets == {"30 - 50%": 1, "Trên 50%": 1}             # 49.99 is below 50, 50.0 is not

    assert query(engine, "SELECT product_id, product_name FROM analytics_vw_quality_risk_watchlist") == [(1, "P1")]
    assert query(engine, "SELECT total_negative_reviews, after_sales_pct, hardware_defect_pct "
                         "FROM analytics_vw_voice_of_customer") == [(3, 33.33, 66.67)]
    assert query(engine, "SELECT product_id, previous_date_key, date_key, previous_price, price, price_change_pct "
                         "FROM analytics_vw_price_changes") == [(1, 20261116, 20261215, 100.0, 80.0, -20.0)]


def test_price_change_view_skips_days_without_a_seller(tmp_path):
    days = [(20261215, 100, "s1"), (20261216, 40, "unknown"), (20261217, 90, "s1"), (20261218, 45, "s2")]
    snap = pd.DataFrame([{**snapshot_row(1, d, price, 1), "seller_id": seller} for d, price, seller in days])
    frames = {
        "fact_product_snapshot": snap,
        "dim_brand": pd.DataFrame({"brand_id": ["b1"], "brand_name": ["Alpha"]}),
        "dim_seller": pd.DataFrame({"seller_id": ["s1", "s2"], "seller_name": ["Shop", "Other"],
                                    "is_official_seller": [True, False]}),
        "dim_subcategory": pd.DataFrame({"subcategory_id": ["c1"], "subcategory_name": ["Nồi"]}),
        "dim_product": pd.DataFrame({"product_sk": ["1_v1"], "product_id": [1], "name": ["P1"]}),
        "fact_reviews": pd.DataFrame({
            "review_id": [1], "product_sk": ["1_v1"], "product_id": [1], "sentiment_label": ["negative"],
            "is_after_sales_complaint": [True], "is_defect_complaint": [False]}),
    }
    engine = create_engine(f"sqlite:///{tmp_path / 'dwh.db'}")
    run_dwh_sync(write_serving(tmp_path, frames), engine, "sqlite")
    assert query(engine, "SELECT previous_date_key, date_key, price_change_pct, seller_changed "
                         "FROM analytics_vw_price_changes ORDER BY date_key") == [
        (20261215, 20261217, -10.0, 0), (20261217, 20261218, -50.0, 1)]


def test_sqlite_dwh_sync_on_versioned_sample(tmp_path):
    """Full rebuild from the sample extracts kept in dashboard/data/ (two real crawl days)."""
    serving = tmp_path / "serving"
    serving.mkdir()
    for table, source in TABLES.items():
        csv_name = "alerts" if table == "alerts" else table
        pd.read_csv(CSV_DIR / f"{csv_name}.csv").to_parquet(serving / f"{source}.parquet", index=False)

    engine = create_engine(f"sqlite:///{tmp_path / 'test_dwh.db'}")
    loaded = run_dwh_sync(serving, engine, "sqlite")
    assert set(loaded) == set(TABLES) and all(n > 0 for n in loaded.values())

    snap = pd.read_csv(CSV_DIR / "fact_product_snapshot.csv")
    dim_product = pd.read_csv(CSV_DIR / "dim_product.csv")
    assert snap["date_key"].nunique() >= 2, "the sample should hold more than one crawl day"
    assert not snap.duplicated(["product_id", "date_key"]).any()
    assert dim_product["product_sk"].is_unique and not dim_product["product_id"].is_unique  # SCD2 versions
    assert set(snap["product_sk"]) <= set(dim_product["product_sk"])

    latest = snap[snap["date_key"] == snap["date_key"].max()]
    row = query(engine, "SELECT snapshot_date_key, total_skus, total_estimated_revenue, category_avg_rating "
                        "FROM analytics_vw_market_overview")[0]
    assert row[0] == latest["date_key"].max()
    assert row[1] == latest["product_id"].nunique()
    assert abs(row[2] - (latest["price"] * latest["quantity_sold"]).sum()) < 1
    assert row[2] < (snap["price"] * snap["quantity_sold"]).sum()         # all days added up would be larger
    assert 0 < row[3] <= 5

    for view in view_names("sqlite"):                                     # every view runs
        query(engine, f"SELECT * FROM {view} LIMIT 1")
    assert query(engine, "SELECT COUNT(*) FROM analytics_vw_price_changes")[0][0] > 0
