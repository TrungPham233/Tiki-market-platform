"""
Prepare a damaged copy of the Silver layer for the quality-gate drill.

    python -m dags.gate_drill_data --target /tmp/tiki_gate_drill

Copies silver/products and silver/reviews to the target folder and damages the copy:
duplicated product IDs and ratings above 5. The real lakehouse is only read.
"""
import argparse
import logging
import shutil
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("gate_drill")

DUPLICATED_ROWS = 5


def copy_silver(source_lakehouse: Path, target: Path) -> Path:
    """Copy the Silver tables to a fresh target folder outside the project data."""
    source, target = source_lakehouse.resolve(), target.resolve()
    data_dir = source.parent
    if target == data_dir or data_dir in target.parents or target in source.parents:
        raise ValueError(f"The drill must not write inside the real data folder: {target}")
    if target.exists():
        shutil.rmtree(target)
    for table in ("products", "reviews"):
        shutil.copytree(source / "silver" / table, target / "silver" / table)
    return target / "silver"


def damage(spark, silver: Path) -> None:
    from pyspark.sql import functions as F

    products = (silver / "products").as_posix()
    bad = (
        spark.read.format("delta").load(products).orderBy("product_id").limit(DUPLICATED_ROWS)
        .withColumn("rating_average", F.lit(9.9))
    )
    bad.write.format("delta").mode("append").save(products)


def main():
    from spark.config import LAKEHOUSE_DIR
    from spark.spark_session import get_spark_session

    parser = argparse.ArgumentParser(description="Damage a copy of Silver for the quality-gate drill")
    parser.add_argument("--target", type=Path, required=True)
    args = parser.parse_args()

    silver = copy_silver(LAKEHOUSE_DIR, args.target)
    spark = get_spark_session("gate_drill")
    try:
        damage(spark, silver)
    finally:
        spark.stop()
    logger.info("Damaged copy ready in %s (%d duplicated products with rating 9.9)", silver, DUPLICATED_ROWS)


if __name__ == "__main__":
    main()
