"""
Gold Layer to Data Warehouse Loader (PostgreSQL, or a local SQLite fallback).

The DWH is a serving copy of the Gold layer, so every load is a full rebuild:

  1. drop the analytics views and the dwh tables,
  2. PostgreSQL: create the tables from sql/schema.sql (typed columns, keys);
     SQLite: tables are created from the data,
  3. load the Parquet snapshots exported to data/lakehouse/serving/,
  4. create the analytics views from sql/views.sql (same file for both databases).

Everything runs in one transaction. If a step fails on PostgreSQL, the previous
contents stay in place.
"""
import argparse
import logging
import os
import re
import sys
from pathlib import Path
from typing import Dict, List

import pandas as pd
from sqlalchemy import create_engine, text

# Add parent directory to sys.path
sys.path.append(str(Path(__file__).resolve().parent.parent))

from spark.config import SERVING_DIR

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [DWHLoader] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("dwh_loader")

SQL_DIR = Path(__file__).resolve().parent / "sql"

# DWH table -> serving Parquet file, in load order (dimensions before facts)
TABLES = {
    "dim_brand": "dim_brand",
    "dim_seller": "dim_seller",
    "dim_subcategory": "dim_subcategory",
    "dim_date": "dim_date",
    "dim_product": "dim_product",
    "fact_product_snapshot": "fact_product_snapshot",
    "fact_reviews": "fact_reviews",
    "alerts": "price_alerts",
}


def get_db_engine():
    """Attempt connecting to PostgreSQL, with graceful fallback to local SQLite."""
    pg_host = os.getenv("POSTGRES_HOST", "localhost")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    pg_db = os.getenv("POSTGRES_DB", "tiki_dwh")
    pg_user = os.getenv("POSTGRES_USER", "postgres")
    pg_pw = os.getenv("POSTGRES_PASSWORD", "postgres")

    pg_url = f"postgresql+psycopg2://{pg_user}:{pg_pw}@{pg_host}:{pg_port}/{pg_db}"
    try:
        engine = create_engine(pg_url, connect_args={"connect_timeout": 3})
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("Connected to PostgreSQL DWH at %s:%s/%s", pg_host, pg_port, pg_db)
        return engine, "postgres"
    except Exception as err:
        if os.getenv("DWH_REQUIRE_POSTGRES", "false").lower() == "true":
            raise RuntimeError(
                f"PostgreSQL at {pg_host}:{pg_port}/{pg_db} is not reachable and "
                "DWH_REQUIRE_POSTGRES=true forbids the SQLite fallback"
            ) from err
        logger.warning("Could not connect to PostgreSQL (%s). Falling back to local SQLite DWH.",
                       str(err).splitlines()[0])
        sqlite_path = Path(__file__).resolve().parent.parent / "data" / "tiki_dwh.db"
        engine = create_engine(f"sqlite:///{sqlite_path}")
        logger.info("Using local SQLite Data Warehouse at: %s", sqlite_path)
        return engine, "sqlite"


def _prefixes(db_type: str) -> Dict[str, str]:
    """SQLite has no schemas, so schema names become table-name prefixes there."""
    if db_type == "postgres":
        return {"dwh": "dwh.", "analytics": "analytics."}
    return {"dwh": "dwh_", "analytics": "analytics_"}


def _statements(sql: str) -> List[str]:
    """Split a SQL script on ';' and drop chunks that hold only comments."""
    out = []
    for chunk in sql.split(";"):
        code = "\n".join(line for line in chunk.splitlines() if not line.strip().startswith("--"))
        if code.strip():
            out.append(chunk.strip())
    return out


def view_statements(db_type: str) -> List[str]:
    sql = (SQL_DIR / "views.sql").read_text(encoding="utf-8").format(**_prefixes(db_type))
    return _statements(sql)


def view_names(db_type: str) -> List[str]:
    """Fully qualified view names, in creation order."""
    names = []
    for stmt in view_statements(db_type):
        m = re.search(r"CREATE VIEW\s+(\S+)\s+AS", stmt)
        if m:
            names.append(m.group(1))
    return names


def drop_analytics_views(conn, db_type: str) -> None:
    """Drop the views in reverse creation order (later views read earlier ones)."""
    if db_type == "postgres":
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS analytics"))
    for name in reversed(view_names(db_type)):
        conn.execute(text(f"DROP VIEW IF EXISTS {name}"))


def create_analytics_views(conn, db_type: str) -> int:
    stmts = view_statements(db_type)
    for stmt in stmts:
        conn.execute(text(stmt))
    return len(stmts)


def execute_analytics_views(engine, db_type: str) -> None:
    """(Re)create all analytics views. A broken view raises instead of being skipped."""
    with engine.begin() as conn:
        drop_analytics_views(conn, db_type)
        n = create_analytics_views(conn, db_type)
    logger.info("Created %d analytics views (%s)", n, db_type)


def _write_table(conn, df: pd.DataFrame, table_name: str, db_type: str) -> int:
    if db_type == "postgres":
        # the table already exists with the types from schema.sql
        df.to_sql(table_name, conn, schema="dwh", if_exists="append", index=False,
                  chunksize=1000, method="multi")
    else:
        df.to_sql(f"dwh_{table_name}", conn, if_exists="replace", index=False, chunksize=1000)
    return len(df)


def load_parquet_table(engine, file_path: Path, table_name: str, db_type: str) -> int:
    """Load one Parquet file into its DWH table (SQLite: replaces the table)."""
    if not file_path.exists():
        logger.warning("File %s does not exist, skipping table %s", file_path, table_name)
        return 0
    with engine.begin() as conn:
        n = _write_table(conn, pd.read_parquet(file_path), table_name, db_type)
    logger.info("Loaded %d records into %s", n, table_name)
    return n


def run_dwh_sync(gold_dir: Path = SERVING_DIR, engine=None, db_type: str = None) -> Dict[str, int]:
    """
    Rebuild the Data Warehouse from the Lakehouse serving layer.
    gold_dir holds the Parquet snapshots exported from the Gold Delta tables.
    """
    if engine is None:
        engine, db_type = get_db_engine()

    frames = {}
    for table, source in TABLES.items():
        path = Path(gold_dir) / f"{source}.parquet"
        if path.exists():
            frames[table] = pd.read_parquet(path)
        else:
            logger.warning("File %s does not exist, table %s stays empty", path, table)

    tables_loaded = {}
    with engine.begin() as conn:
        drop_analytics_views(conn, db_type)
        if db_type == "postgres":
            conn.execute(text("SET LOCAL TIME ZONE 'UTC'"))  # serving timestamps are naive UTC
            for table in reversed(list(TABLES)):
                conn.execute(text(f"DROP TABLE IF EXISTS dwh.{table} CASCADE"))
            for stmt in _statements((SQL_DIR / "schema.sql").read_text(encoding="utf-8")):
                conn.execute(text(stmt))
        for table, df in frames.items():
            tables_loaded[table] = _write_table(conn, df, table, db_type)
        n_views = create_analytics_views(conn, db_type)

    logger.info("=====================================================")
    logger.info("DWH SYNC COMPLETED (%s mode, %d views)", db_type.upper(), n_views)
    for tbl, count in tables_loaded.items():
        logger.info("   - %s: %d records", tbl, count)
    logger.info("=====================================================")

    return tables_loaded


def main():
    parser = argparse.ArgumentParser(description="Load Gold Lakehouse into Data Warehouse")
    parser.add_argument("--gold-dir", default=str(SERVING_DIR))
    args = parser.parse_args()

    run_dwh_sync(Path(args.gold_dir))


if __name__ == "__main__":
    main()
