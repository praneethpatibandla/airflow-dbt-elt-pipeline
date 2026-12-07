"""What happens when a task fails: retry or not, and who gets told.

Two questions, answered here in plain Python so they can be unit tested
without Airflow:

1. **Is it worth retrying?** Airflow retries every failed task (the DAG sets
   `retries`). That helps when the API or the warehouse had a hiccup, but a
   wrong setting, a corrupt landing file or a failing dbt test will fail in
   exactly the same way on every attempt. `fail_fast()` turns those
   *permanent* errors into Airflow's `AirflowFailException`, which fails the
   task at once and skips the remaining retries.

2. **Who needs to know?** `on_task_failure` is the DAG's failure callback:
   when a task has failed for good it logs an alert and, if
   `ALERT_WEBHOOK_URL` is set, posts it to a chat webhook (Slack incoming
   webhooks, and most tools that accept `{"text": "..."}`).
   `on_task_retry` only logs: a retry is not yet someone's problem.

    with fail_fast():               # inside a task
        run_load(window)

    @dag(default_args={"on_failure_callback": ..., "on_retry_callback": ...})
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from weather_elt.config import ConfigError
from weather_elt.load import LandingFileError
from weather_elt.transform import DBT_EXIT_FAILURE, DbtError

log = logging.getLogger(__name__)

# Seconds to wait for the chat webhook. An alert must never hang the task.
WEBHOOK_TIMEOUT = 10


def is_permanent(exc: BaseException) -> bool:
    """True when retrying cannot help: the same input fails the same way."""
    if isinstance(exc, (ConfigError, LandingFileError)):
        # A bad setting or a corrupt landing file is still bad on the retry.
        return True
    if isinstance(exc, DbtError):
        # A failed model or test (exit code 1) is about the data or the SQL.
        # Exit code 2 (could not connect, ...) may be temporary: retry it.
        return exc.returncode == DBT_EXIT_FAILURE
    # Everything else (timeouts, connection errors, API 5xx after the
    # client's own retries) is treated as temporary.
    return False


@contextmanager
def fail_fast(fail_exception: type[Exception] | None = None) -> Iterator[None]:
    """Re-raise permanent errors as an exception that skips Airflow's retries.

    `fail_exception` defaults to `airflow.exceptions.AirflowFailException`;
    tests pass their own class so they do not need Airflow installed.
    """
    try:
        yield
    except Exception as exc:
        if not is_permanent(exc):
            raise
        if fail_exception is None:
            from airflow.exceptions import AirflowFailException

            fail_exception = AirflowFailException
        # `from exc` keeps the original traceback in the task log.
        raise fail_exception(f"not retrying, permanent error: {exc}") from exc


def _get(obj: Any, name: str, default: Any = None) -> Any:
    return getattr(obj, name, default) if obj is not None else default


def describe_failure(context: Mapping[str, Any]) -> dict[str, Any]:
    """Pick the fields an alert needs out of an Airflow task context.

    Read defensively (getattr with defaults): an alert with a missing field
    is far better than a callback that crashes and sends nothing.
    """
    ti = context.get("ti") or context.get("task_instance")
    exc = context.get("exception")
    try_number = _get(ti, "try_number")
    max_tries = _get(ti, "max_tries")
    return {
        "dag_id": _get(ti, "dag_id", "?"),
        "task_id": _get(ti, "task_id", "?"),
        "run_id": _get(ti, "run_id") or _get(context.get("dag_run"), "run_id", "?"),
        # max_tries counts the retries, so the attempts are max_tries + 1.
        "attempt": f"{try_number} of {max_tries + 1}"
        if isinstance(try_number, int) and isinstance(max_tries, int)
        else "?",
        "error": f"{type(exc).__name__}: {exc}" if exc is not None else "unknown error",
        "log_url": _get(ti, "log_url"),
    }


def format_alert(failure: Mapping[str, Any]) -> str:
    """A short, readable alert: what failed, where, why, and where to look."""
    lines = [
        f":red_circle: Airflow task failed: {failure['dag_id']}.{failure['task_id']}",
        f"Run: {failure['run_id']} (attempt {failure['attempt']})",
        f"Error: {failure['error']}",
    ]
    if failure.get("log_url"):
        lines.append(f"Logs: {failure['log_url']}")
    return "\n".join(lines)


def send_alert(
    message: str,
    env: Mapping[str, str] | None = None,
    post: Callable[..., Any] | None = None,
) -> bool:
    """Log the alert and post it to ALERT_WEBHOOK_URL if set. Never raises.

    Returns True when the webhook accepted the message. `post` defaults to
    `requests.post`; tests pass a fake.
    """
    log.error("ALERT\n%s", message)
    env = os.environ if env is None else env
    url = env.get("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        return False
    if post is None:
        import requests

        post = requests.post
    try:
        response = post(url, json={"text": message}, timeout=WEBHOOK_TIMEOUT)
        response.raise_for_status()
    except Exception:
        # The task has already failed; a broken webhook must not hide that
        # failure behind a second one. Log it and carry on.
        log.exception("Could not send the alert to the webhook")
        return False
    return True


def on_task_failure(context: Mapping[str, Any], **kwargs: Any) -> bool:
    """Airflow on_failure_callback: the task failed and has no retries left."""
    return send_alert(format_alert(describe_failure(context)), **kwargs)


def on_task_retry(context: Mapping[str, Any]) -> None:
    """Airflow on_retry_callback: log only, the next attempt may well succeed."""
    failure = describe_failure(context)
    log.warning(
        "Task %s.%s will be retried after attempt %s: %s",
        failure["dag_id"],
        failure["task_id"],
        failure["attempt"],
        failure["error"],
    )
