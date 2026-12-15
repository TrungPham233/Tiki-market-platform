"""
Airflow DAG: daily crawl of the Tiki category.

Schedule: 02:00 UTC (09:00 in Vietnam), once a day.

  crawl_product_ids -> crawl_product_details -> crawl_reviews -> trigger_medallion_etl

- Each run writes one set of files for the crawl day (Vietnam calendar day). A retry or a
  second run on the same day resumes from those files instead of starting over.
- The crawler exits with an error when Tiki refuses requests (HTTP 403 several times in a
  row), which fails the task and sends a notification.
- When the crawl is done it starts the ETL DAG, so the pipeline runs exactly once per
  crawl day and never on half-written files.
- CRAWL_MAX_PRODUCTS caps the listing (empty or 0 = the whole category).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from dags.alerting import notify_failure
from dags.pipeline_tasks import (
    CRAWL_DAG_ID, CRAWL_SCHEDULE, ETL_DAG_ID, PROJECT_DIR, command, crawl_tasks,
)

default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    # One retry, well spaced: a refused crawl should not be hammered again right away.
    "retries": 1,
    "retry_delay": timedelta(minutes=30),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id=CRAWL_DAG_ID,
    default_args=default_args,
    description="Daily crawl of Tiki products and new reviews, then start the ETL",
    schedule_interval=CRAWL_SCHEDULE,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["tiki", "crawler", "ingestion"],
) as dag:

    previous = None
    for task in crawl_tasks():
        operator = BashOperator(
            task_id=task.task_id,
            bash_command=command(task),
            cwd=PROJECT_DIR,
            append_env=True,
            execution_timeout=timedelta(hours=8),
        )
        if previous is not None:
            previous >> operator
        previous = operator

    trigger_etl = TriggerDagRunOperator(
        task_id="trigger_medallion_etl",
        trigger_dag_id=ETL_DAG_ID,
        wait_for_completion=False,
        retries=0,
    )
    previous >> trigger_etl
