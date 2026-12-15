"""
Task lists shared by the two scheduled workflows.

Kept free of orchestrator imports so the lists can be checked by plain unit tests:
every task is "run this Python module of the project with these arguments".
"""
import os
from pathlib import Path
from typing import List, NamedTuple

# Inside the container these come from the image (docker/airflow/Dockerfile).
# Outside it, the current interpreter and the repository root are used.
PROJECT_DIR = os.getenv("PROJECT_DIR", str(Path(__file__).resolve().parent.parent))
PROJECT_PYTHON = os.getenv("PROJECT_PYTHON", "python")

CRAWL_DAG_ID = "tiki_daily_market_crawl"
ETL_DAG_ID = "tiki_medallion_etl_pipeline"

# 02:00 UTC = 09:00 in Vietnam. The crawl day is the Vietnam calendar day.
CRAWL_SCHEDULE = "0 2 * * *"


class Task(NamedTuple):
    task_id: str
    module: str
    args: str = ""


def max_products_arg() -> str:
    """`--max-products N` when CRAWL_MAX_PRODUCTS is a positive number, else the whole category."""
    raw = os.getenv("CRAWL_MAX_PRODUCTS", "").strip()
    return f"--max-products {int(raw)}" if raw.isdigit() and int(raw) > 0 else ""


def crawl_tasks() -> List[Task]:
    """One crawl day: listing IDs, product details, then only the new reviews."""
    return [
        Task("crawl_product_ids", "data_collection.crawl_product_ids", max_products_arg()),
        Task("crawl_product_details", "data_collection.crawl_product_detail"),
        Task("crawl_reviews", "data_collection.crawl_reviews", "--max-reviews-per-product 20"),
    ]


# Run one after another: each task starts its own local Spark driver, and two drivers
# at once do not fit in the container's memory.
ETL_TASKS: List[Task] = [
    Task("bronze_ingestion", "spark.jobs.ingest_to_bronze"),
    Task("silver_transform_products", "spark.jobs.bronze_to_silver_products"),
    Task("silver_transform_reviews_nlp", "spark.jobs.bronze_to_silver_reviews"),
    Task("data_quality_gate", "dags.data_quality"),
    Task("gold_build_dimensions_scd2", "spark.jobs.silver_to_gold_dimensions"),
    Task("gold_build_facts", "spark.jobs.silver_to_gold_facts"),
    Task("gold_compute_business_aggregates", "spark.jobs.silver_to_gold_aggregations"),
    # Real price changes between the two latest crawl days, sent through Kafka
    Task("detect_price_changes", "data_collection.detect_price_changes", "--publish-kafka"),
    Task("streaming_price_alerts_detection", "spark.streaming.price_alert_stream",
         "--source kafka --trigger available-now"),
    Task("serving_layer_export", "spark.jobs.export_serving"),
]

# After the serving export, independent of each other (no Spark involved).
PUBLISH_TASKS: List[Task] = [
    Task("load_data_warehouse", "data_warehouse.load_gold_to_postgres"),
    Task("refresh_dashboard_sources", "dashboard.export_dashboard_data"),
]


def command(task: Task) -> str:
    """Shell command for a task, using the project's own interpreter."""
    return f"{PROJECT_PYTHON} -m {task.module} {task.args}".strip()
