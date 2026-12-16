"""
Tests for the scheduled workflows (phase 3 of the roadmap).

Airflow itself is not installed for the tests, so these check what can break without it:
the task lists point at real modules, the DAG files and docker-compose stay consistent
with them, and the failure notification behaves when Telegram is or is not configured.
The DAGs are additionally parsed and run inside the Airflow container (see docs/journal.md).
"""
import ast
import re
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

from dags import alerting, pipeline_tasks
from dags.pipeline_tasks import ETL_TASKS, PUBLISH_TASKS, Task, command, crawl_tasks

ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------- task lists

def all_tasks():
    return crawl_tasks() + ETL_TASKS + PUBLISH_TASKS


def test_every_task_runs_an_existing_module_with_a_main():
    for task in all_tasks():
        path = ROOT / (task.module.replace(".", "/") + ".py")
        assert path.exists(), f"{task.task_id}: {task.module} not found"
        source = path.read_text(encoding="utf-8")
        assert '__name__ == "__main__"' in source, f"{task.module} cannot be run with -m"


def test_task_ids_are_unique():
    ids = [t.task_id for t in all_tasks()]
    assert len(ids) == len(set(ids))


def test_etl_order_gate_before_gold_and_load_after_export():
    ids = [t.task_id for t in ETL_TASKS]
    gate = ids.index("data_quality_gate")
    assert ids.index("silver_transform_products") < gate
    assert ids.index("silver_transform_reviews_nlp") < gate
    assert all(ids.index(t) > gate for t in ids if t.startswith("gold_"))
    assert ids[-1] == "serving_layer_export"
    assert {t.task_id for t in PUBLISH_TASKS} == {"load_data_warehouse", "refresh_dashboard_sources"}


def test_max_products_comes_from_the_environment(monkeypatch):
    monkeypatch.setenv("CRAWL_MAX_PRODUCTS", "2000")
    assert crawl_tasks()[0].args == "--max-products 2000"
    for whole_category in ("", "0", "abc"):
        monkeypatch.setenv("CRAWL_MAX_PRODUCTS", whole_category)
        assert crawl_tasks()[0].args == ""


def test_command_uses_the_project_interpreter(monkeypatch):
    monkeypatch.setattr(pipeline_tasks, "PROJECT_PYTHON", "/opt/project-venv/bin/python")
    assert command(Task("t", "spark.jobs.export_serving")) == \
        "/opt/project-venv/bin/python -m spark.jobs.export_serving"
    assert command(Task("t", "a.b", "--x 1")).endswith("-m a.b --x 1")


# ---------------------------------------------------------------- DAG files and compose

def dag_source(name: str) -> str:
    return (ROOT / "dags" / name).read_text(encoding="utf-8")


def test_dag_files_are_valid_python_and_notify_on_failure():
    for name in ("dag_daily_market_crawl.py", "dag_medallion_etl.py", "dag_quality_gate_drill.py"):
        source = dag_source(name)
        ast.parse(source)
        assert '"on_failure_callback": notify_failure' in source
        assert "catchup=False" in source and "max_active_runs=1" in source


def test_crawl_dag_triggers_the_etl_instead_of_a_fixed_time():
    crawl = dag_source("dag_daily_market_crawl.py")
    etl = dag_source("dag_medallion_etl.py")
    assert "TriggerDagRunOperator" in crawl and "trigger_dag_id=ETL_DAG_ID" in crawl
    assert "schedule_interval=None" in etl


def test_helper_modules_are_hidden_from_the_dag_parser():
    ignored = (ROOT / "dags" / ".airflowignore").read_text(encoding="utf-8")
    for helper in ("local_dag_runner", "data_quality", "pipeline_tasks", "alerting", "gate_drill_data"):
        assert helper in ignored
    # the patterns are regular expressions searched in the file name: no DAG file may match
    patterns = [p for p in ignored.splitlines() if p and not p.startswith("#")]
    for dag_file in (ROOT / "dags").glob("dag_*.py"):
        assert not any(re.search(p, dag_file.name) for p in patterns), dag_file.name


def test_gate_drill_never_writes_into_the_real_data_folder(tmp_path):
    from dags.gate_drill_data import copy_silver

    lakehouse = tmp_path / "data" / "lakehouse"
    for table in ("products", "reviews"):
        (lakehouse / "silver" / table).mkdir(parents=True)
        (lakehouse / "silver" / table / "part.txt").write_text(table)

    for unsafe in (lakehouse, lakehouse / "drill", tmp_path / "data", tmp_path):
        with pytest.raises(ValueError):
            copy_silver(lakehouse, unsafe)

    silver = copy_silver(lakehouse, tmp_path / "drill")
    assert (silver / "products" / "part.txt").read_text() == "products"
    assert (lakehouse / "silver" / "reviews" / "part.txt").exists()


def test_gate_drill_runs_the_real_gate_on_the_copy():
    source = dag_source("dag_quality_gate_drill.py")
    assert 'env={"LAKEHOUSE_DIR": DRILL_DIR}' in source
    assert '"data_quality_gate", "gold_build_dimensions_scd2"' in source
    assert "schedule_interval=None" in source


def test_compose_mounts_every_package_the_tasks_need():
    yaml = pytest.importorskip("yaml")
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    airflow = compose["services"]["airflow"]
    mounted = {v.split(":")[1].rsplit("/", 1)[-1] for v in airflow["volumes"]}
    needed = {t.module.split(".")[0] for t in all_tasks()}
    assert needed <= mounted, f"not mounted: {needed - mounted}"

    env = dict(e.split("=", 1) for e in airflow["environment"])
    # Airflow metadata lives in its own database, not in the warehouse
    assert env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"].endswith("/airflow")
    assert env["POSTGRES_DB"] == "tiki_dwh"
    host_port = airflow["ports"][0].split(":")[0]
    assert env["AIRFLOW__WEBSERVER__BASE_URL"].endswith(f":{host_port}")
    assert env["DWH_REQUIRE_POSTGRES"] == "true"
    assert airflow["depends_on"]["airflow-db-init"]["condition"] == "service_completed_successfully"


def test_services_of_the_daily_run_start_again_with_docker():
    """After a reboot Airflow alone is useless: its database and Kafka must come back too."""
    yaml = pytest.importorskip("yaml")
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    for name in ("postgres", "kafka", "airflow"):
        assert compose["services"][name]["restart"] == "unless-stopped", name


def test_image_has_java_and_the_project_requirements():
    dockerfile = (ROOT / "docker" / "airflow" / "Dockerfile").read_text(encoding="utf-8")
    assert "openjdk-17" in dockerfile
    assert "requirements.txt" in dockerfile and "/opt/project-venv" in dockerfile


# ---------------------------------------------------------------- DWH loader

def test_loader_refuses_sqlite_fallback_when_postgres_is_required(monkeypatch):
    from data_warehouse.load_gold_to_postgres import get_db_engine

    monkeypatch.setenv("POSTGRES_HOST", "127.0.0.1")
    monkeypatch.setenv("POSTGRES_PORT", "1")  # nothing listens here
    monkeypatch.setenv("DWH_REQUIRE_POSTGRES", "true")
    with pytest.raises(RuntimeError, match="DWH_REQUIRE_POSTGRES"):
        get_db_engine()


# ---------------------------------------------------------------- failure notification

def failure_context(error="boom"):
    ti = SimpleNamespace(dag_id="tiki_medallion_etl_pipeline", task_id="data_quality_gate",
                         try_number=2, prev_attempted_tries=1, log_url="http://localhost:8085/log")
    return {"task_instance": ti, "run_id": "manual__2026-12-15", "exception": RuntimeError(error)}


class FakeResponse:
    def __init__(self, status_code=200):
        self.status_code = status_code


def test_failure_message_names_dag_task_and_error():
    message = alerting.build_failure_message(failure_context("Data Quality Gate Failed: duplicates"))
    assert "tiki_medallion_etl_pipeline" in message and "data_quality_gate" in message
    assert "Data Quality Gate Failed: duplicates" in message
    assert "Try: 1" in message  # the attempt that failed, not the next one
    long_message = alerting.build_failure_message(failure_context("x" * 5000))
    assert len(long_message) < 1000


def test_notification_is_skipped_when_telegram_is_not_configured(monkeypatch):
    import requests

    def must_not_be_called(*args, **kwargs):
        raise AssertionError("no HTTP request expected")

    monkeypatch.setattr(requests, "post", must_not_be_called)
    for token, chat in (("", ""), ("your_bot_token_here", "your_chat_id_here"), ("123:abc", "")):
        monkeypatch.setenv("TELEGRAM_BOT_TOKEN", token)
        monkeypatch.setenv("TELEGRAM_CHAT_ID", chat)
        assert alerting.notify_failure(failure_context()) is False


def test_notification_is_sent_to_the_configured_chat(monkeypatch):
    import requests

    calls = []

    def fake_post(url, json=None, timeout=None):
        calls.append((url, json))
        return FakeResponse(200)

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123:test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")

    assert alerting.notify_failure(failure_context()) is True
    url, payload = calls[0]
    assert url == "https://api.telegram.org/bot123:test-token/sendMessage"
    assert payload["chat_id"] == "42" and "data_quality_gate" in payload["text"]


def test_notification_never_raises_and_never_logs_the_token(monkeypatch, caplog):
    import requests

    def broken_post(url, json=None, timeout=None):
        raise ConnectionError(f"cannot reach {url}")

    monkeypatch.setattr(requests, "post", broken_post)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123:secret-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")

    with caplog.at_level("ERROR"):
        assert alerting.notify_failure(failure_context()) is False
    assert "secret-token" not in caplog.text

    monkeypatch.setattr(requests, "post", lambda *a, **k: FakeResponse(401))
    assert alerting.notify_failure(failure_context()) is False


# ---------------------------------------------------------------- stream checkpoint

def test_file_stream_checkpoint_is_tied_to_the_data_location(tmp_path):
    """The host and the container see the events folder under different paths."""
    from spark.streaming.price_alert_stream import checkpoint_path

    host = checkpoint_path(tmp_path, "files", tmp_path / "host" / "price_events")
    container = checkpoint_path(tmp_path, "files", tmp_path / "container" / "price_events")
    assert host != container
    assert host == checkpoint_path(tmp_path, "files", tmp_path / "host" / "price_events")
    assert checkpoint_path(tmp_path, "kafka", tmp_path).endswith("price_alerts_kafka")
