"""
Bronze Layer Ingestion Job (PySpark + Delta Lake).

Lands raw JSONL records unchanged in the Bronze layer (schema-on-read):
- raw_json:       the original payload as a string (nothing is lost if Tiki adds/changes fields)
- _record_hash:   SHA-256 of the payload, used to make re-ingestion idempotent
- _ingested_at, _batch_id, _source_file, ingest_date: audit metadata

Table layout: bronze/<dataset> (Delta, partitioned by ingest_date).
Re-running the job on the same file inserts nothing new (insert-only MERGE on _record_hash).

The crawlers write one file per crawl day (data/raw/<dataset>/<dataset>_YYYYMMDD.jsonl).
ingest_raw_dataset() loads every file that is not in Bronze yet, plus the newest
file again (it may have grown since the last run).
"""
import argparse
import logging
import sys
import uuid
from pathlib import Path
from typing import Iterable, List

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from data_collection.config import RAW_DATA_DIR, list_raw_files
from spark.config import BRONZE_PATH, table_path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("ingest_to_bronze")


def ingest_jsonl_to_bronze(
    spark: SparkSession,
    input_file: Path,
    dataset_name: str,
    bronze_path: str = BRONZE_PATH,
) -> int:
    """Append new raw JSONL lines to bronze/<dataset_name>. Returns rows newly inserted."""
    if not input_file.exists():
        logger.error("Input file %s does not exist!", input_file)
        return 0

    batch_id = uuid.uuid4().hex[:8]
    df = (
        spark.read.text(input_file.as_posix())
        .withColumnRenamed("value", "raw_json")
        .filter(F.length(F.trim("raw_json")) > 0)
        .withColumn("_record_hash", F.sha2("raw_json", 256))
        .dropDuplicates(["_record_hash"])
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(input_file.name))
        .withColumn("ingest_date", F.to_date(F.current_timestamp()))
    )

    target = table_path(bronze_path, dataset_name)
    if not DeltaTable.isDeltaTable(spark, target):
        df.write.format("delta").mode("overwrite").partitionBy("ingest_date").save(target)
        inserted = spark.read.format("delta").load(target).count()
    else:
        before = spark.read.format("delta").load(target).count()
        (
            DeltaTable.forPath(spark, target)
            .alias("t")
            .merge(df.alias("s"), "t._record_hash = s._record_hash")
            .whenNotMatchedInsertAll()
            .execute()
        )
        inserted = spark.read.format("delta").load(target).count() - before

    logger.info("[BRONZE] %s: %d new raw records (batch %s) -> %s",
                dataset_name, inserted, batch_id, target)
    return inserted


def select_files_to_ingest(files: List[Path], ingested_names: Iterable[str]) -> List[Path]:
    """
    Files (oldest first) that still have to be loaded: those Bronze has never seen,
    plus the newest one, which may have received more lines since it was loaded.
    """
    known = set(ingested_names)
    return [f for i, f in enumerate(files) if f.name not in known or i == len(files) - 1]


def ingest_raw_dataset(
    spark: SparkSession,
    dataset_name: str,
    raw_dir: Path = RAW_DATA_DIR,
    bronze_path: str = BRONZE_PATH,
) -> dict:
    """Load all pending daily files of a dataset into bronze/<dataset_name>."""
    files = list_raw_files(dataset_name, raw_dir)
    target = table_path(bronze_path, dataset_name)
    ingested = []
    if DeltaTable.isDeltaTable(spark, target):
        ingested = [r[0] for r in
                    spark.read.format("delta").load(target).select("_source_file").distinct().collect()]

    pending = select_files_to_ingest(files, ingested)
    per_file = {f.name: ingest_jsonl_to_bronze(spark, f, dataset_name, bronze_path) for f in pending}
    result = {"files_found": len(files), "files_read": len(pending),
              "new_rows": sum(per_file.values()), "per_file": per_file}
    logger.info("[BRONZE] %s: %s", dataset_name, result)
    return result


def main():
    from spark.spark_session import get_spark_session

    parser = argparse.ArgumentParser(description="Ingest Raw Data to Bronze Layer")
    parser.add_argument("--products", default=None, help="One products file (default: all pending daily files)")
    parser.add_argument("--reviews", default=None, help="One reviews file (default: all pending daily files)")
    args = parser.parse_args()

    spark = get_spark_session("bronze_ingestion")
    try:
        p = (ingest_jsonl_to_bronze(spark, Path(args.products), "products") if args.products
             else ingest_raw_dataset(spark, "products")["new_rows"])
        r = (ingest_jsonl_to_bronze(spark, Path(args.reviews), "reviews") if args.reviews
             else ingest_raw_dataset(spark, "reviews")["new_rows"])
        logger.info("Bronze ingestion complete: %d products, %d reviews", p, r)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
