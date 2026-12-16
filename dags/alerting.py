"""
Failure notifications for the scheduled workflows.

`notify_failure` is used as `on_failure_callback`. It always writes a log line and,
when TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are set, sends the same text to Telegram.
It never raises: a broken notification must not hide the original task failure.
"""
import logging
import os
from typing import Any, Dict, Optional

logger = logging.getLogger("alerting")

TELEGRAM_API = "https://api.telegram.org/bot{token}/sendMessage"
PLACEHOLDERS = {"", "your_bot_token_here", "your_chat_id_here"}
MAX_ERROR_CHARS = 600


def telegram_settings() -> Optional[Dict[str, str]]:
    """Token and chat id from the environment, or None when not configured."""
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if token in PLACEHOLDERS or chat_id in PLACEHOLDERS:
        return None
    return {"token": token, "chat_id": chat_id}


def build_failure_message(context: Dict[str, Any]) -> str:
    """Plain-text description of a failed task, from the callback context."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", None) or "unknown_dag"
    task_id = getattr(ti, "task_id", None) or "unknown_task"
    # Airflow 2.8: try_number is already the NEXT attempt once the task has stopped running
    attempt = getattr(ti, "prev_attempted_tries", None) or getattr(ti, "try_number", "?")
    error = str(context.get("exception") or "no exception text").strip()
    if len(error) > MAX_ERROR_CHARS:
        error = error[:MAX_ERROR_CHARS] + "..."
    lines = [
        "Tiki pipeline: task FAILED",
        f"DAG: {dag_id}",
        f"Task: {task_id}",
        f"Run: {context.get('run_id', 'unknown')}",
        f"Try: {attempt}",
        f"Error: {error}",
    ]
    log_url = getattr(ti, "log_url", None)
    if log_url:
        lines.append(f"Log: {log_url}")
    return "\n".join(lines)


def send_telegram(text: str, timeout: float = 10.0) -> bool:
    """Send a message to the configured chat. Returns False when not configured or on error."""
    settings = telegram_settings()
    if settings is None:
        logger.warning("Telegram is not configured (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID); message not sent")
        return False
    try:
        import requests

        response = requests.post(
            TELEGRAM_API.format(token=settings["token"]),
            json={"chat_id": settings["chat_id"], "text": text, "disable_web_page_preview": True},
            timeout=timeout,
        )
        if response.status_code != 200:
            logger.error("Telegram answered HTTP %s; message not delivered", response.status_code)
            return False
        return True
    except Exception as err:  # network down, bad token, ...
        # The request URL contains the bot token, so only the error type is logged.
        logger.error("Could not send Telegram message (%s)", type(err).__name__)
        return False


def notify_failure(context: Dict[str, Any]) -> bool:
    """on_failure_callback: log the failure and try to send it to Telegram."""
    try:
        message = build_failure_message(context)
        logger.error(message)
        return send_telegram(message)
    except Exception as err:
        logger.error("Failure notification itself failed (%s)", type(err).__name__)
        return False
