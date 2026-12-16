"""
Airflow DAG: quality-gate drill, started by hand only. EXPECTED TO FAIL.

  prepare_damaged_copy -> data_quality_gate (fails) -> gold_build_dimensions_scd2 (must not run)

Runs the same gate command and failure callback as the ETL DAG on a damaged copy of Silver
in a temporary folder, to show that bad data stops before Gold and that a notification is
sent. LAKEHOUSE_DIR points every task after the copy at that folder, so even a gate that
wrongly passed could not touch the real lakehouse.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from dags.alerting import notify_failure
from dags.pipeline_tasks import ETL_TASKS, PROJECT_DIR, Task, command

DRILL_DIR = "/tmp/tiki_gate_drill"
ETL_BY_ID = {task.task_id: task for task in ETL_TASKS}

with DAG(
    dag_id="tiki_quality_gate_drill",
    default_args={
        "owner": "data_engineering_team",
        "retries": 0,
        "on_failure_callback": notify_failure,
    },
    description="Drill: damaged copy of Silver must be stopped by the quality gate (expected to fail)",
    schedule_interval=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["tiki", "quality_gate", "drill"],
) as dag:

    previous = BashOperator(
        task_id="prepare_damaged_copy",
        bash_command=command(Task("prepare_damaged_copy", "dags.gate_drill_data", f"--target {DRILL_DIR}")),
        cwd=PROJECT_DIR,
        append_env=True,
        execution_timeout=timedelta(minutes=20),
    )
    for task_id in ("data_quality_gate", "gold_build_dimensions_scd2"):
        operator = BashOperator(
            task_id=task_id,
            bash_command=command(ETL_BY_ID[task_id]),
            cwd=PROJECT_DIR,
            env={"LAKEHOUSE_DIR": DRILL_DIR},
            append_env=True,
            execution_timeout=timedelta(minutes=20),
        )
        previous >> operator
        previous = operator
