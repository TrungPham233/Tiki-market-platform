"""
Airflow DAG: Medallion ETL with a data-quality gate, DWH load and dashboard refresh.

Not scheduled by time: the crawl DAG starts it when a crawl day is complete
(it can also be started by hand).

  Bronze ingest
       |
  Silver products -> Silver reviews (NLP)
       |
  [ DATA QUALITY GATE ]   stops the run if a critical rule fails
       |
  Gold dimensions (SCD2 MERGE) -> Gold facts -> Gold aggregates
       |
  Price-alert stream (availableNow) -> Serving export (Parquet)
       |
       +--> load PostgreSQL DWH (tables + analytics views)
       +--> refresh Power BI source files

Every Spark task is a PySpark job writing Delta Lake tables (MERGE-based, so a retry or
a manual re-run does not duplicate data). Tasks run one at a time: each starts a local
Spark driver, and two of them do not fit in the container's memory.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from dags.alerting import notify_failure
from dags.pipeline_tasks import ETL_DAG_ID, ETL_TASKS, PROJECT_DIR, PUBLISH_TASKS, command

default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "on_failure_callback": notify_failure,
}

# Retrying cannot repair bad data; fail at once and notify.
NO_RETRY = {"data_quality_gate"}


def bash_task(task) -> BashOperator:
    return BashOperator(
        task_id=task.task_id,
        bash_command=command(task),
        cwd=PROJECT_DIR,
        append_env=True,
        execution_timeout=timedelta(hours=1),
        **({"retries": 0} if task.task_id in NO_RETRY else {}),
    )


with DAG(
    dag_id=ETL_DAG_ID,
    default_args=default_args,
    description="Medallion lakehouse ETL with quality gate, DWH load and dashboard refresh",
    schedule_interval=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["tiki", "lakehouse", "medallion", "etl", "quality_gate"],
) as dag:

    previous = None
    for task in ETL_TASKS:
        operator = bash_task(task)
        if previous is not None:
            previous >> operator
        previous = operator

    for task in PUBLISH_TASKS:
        previous >> bash_task(task)
