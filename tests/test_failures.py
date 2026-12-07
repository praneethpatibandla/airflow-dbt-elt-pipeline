"""Tests for weather_elt.failures: retry decisions and failure alerts.

No Airflow needed: the task context is a plain dict with a fake task
instance, and the webhook is a fake `post` function.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from weather_elt.config import ConfigError
from weather_elt.failures import (
    describe_failure,
    fail_fast,
    format_alert,
    is_permanent,
    on_task_failure,
    on_task_retry,
    send_alert,
)
from weather_elt.load import LandingFileError
from weather_elt.transform import DbtError


class StopRetrying(Exception):
    """Stands in for airflow.exceptions.AirflowFailException."""


@pytest.mark.parametrize(
    "exc, permanent",
    [
        (ConfigError("bad WEATHER_LOCATIONS"), True),
        (LandingFileError("x.json: not valid JSON"), True),
        (DbtError("dbt build failed with exit code 1", returncode=1), True),
        (DbtError("dbt build failed with exit code 2", returncode=2), False),
        (TimeoutError("read timed out"), False),
        (ConnectionError("warehouse refused the connection"), False),
    ],
)
def test_is_permanent(exc, permanent):
    assert is_permanent(exc) is permanent


def test_fail_fast_converts_permanent_errors():
    with pytest.raises(StopRetrying, match="permanent error: bad setting") as caught:
        with fail_fast(StopRetrying):
            raise ConfigError("bad setting")
    # The original error stays attached, so the task log shows the cause.
    assert isinstance(caught.value.__cause__, ConfigError)


def test_fail_fast_lets_temporary_errors_through_for_a_retry():
    with pytest.raises(TimeoutError):
        with fail_fast(StopRetrying):
            raise TimeoutError("read timed out")


def test_fail_fast_does_nothing_on_success():
    with fail_fast(StopRetrying):
        result = 1 + 1
    assert result == 2


def make_context(**ti_fields) -> dict:
    ti = SimpleNamespace(
        dag_id="weather_elt_daily",
        task_id="load",
        run_id="scheduled__2026-12-02T06:00:00+00:00",
        try_number=3,
        max_tries=2,
        log_url="http://localhost:8080/dags/weather_elt_daily/runs/x/tasks/load",
    )
    for key, value in ti_fields.items():
        setattr(ti, key, value)
    return {"ti": ti, "exception": ConnectionError("warehouse refused the connection")}


def test_describe_failure_reads_the_task_context():
    failure = describe_failure(make_context())
    assert failure == {
        "dag_id": "weather_elt_daily",
        "task_id": "load",
        "run_id": "scheduled__2026-12-02T06:00:00+00:00",
        "attempt": "3 of 3",
        "error": "ConnectionError: warehouse refused the connection",
        "log_url": "http://localhost:8080/dags/weather_elt_daily/runs/x/tasks/load",
    }


def test_describe_failure_survives_a_sparse_context():
    # A callback must still produce an alert when fields are missing.
    failure = describe_failure({"dag_run": SimpleNamespace(run_id="manual__1")})
    assert failure["run_id"] == "manual__1"
    assert failure["task_id"] == "?"
    assert failure["attempt"] == "?"
    assert failure["error"] == "unknown error"
    assert "Logs:" not in format_alert(failure)


def test_format_alert():
    message = format_alert(describe_failure(make_context()))
    assert message.splitlines() == [
        ":red_circle: Airflow task failed: weather_elt_daily.load",
        "Run: scheduled__2026-12-02T06:00:00+00:00 (attempt 3 of 3)",
        "Error: ConnectionError: warehouse refused the connection",
        "Logs: http://localhost:8080/dags/weather_elt_daily/runs/x/tasks/load",
    ]


class FakePost:
    def __init__(self, status_error: Exception | None = None):
        self.calls: list[tuple[str, dict]] = []
        self.status_error = status_error

    def __call__(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self

    def raise_for_status(self):
        if self.status_error:
            raise self.status_error


def test_send_alert_only_logs_without_a_webhook(caplog):
    post = FakePost()
    with caplog.at_level(logging.ERROR):
        assert send_alert("task failed", env={}, post=post) is False
    assert post.calls == []
    assert "task failed" in caplog.text


def test_send_alert_posts_to_the_webhook():
    post = FakePost()
    env = {"ALERT_WEBHOOK_URL": "https://hooks.example.com/abc"}
    assert send_alert("task failed", env=env, post=post) is True
    ((url, kwargs),) = post.calls
    assert url == "https://hooks.example.com/abc"
    assert kwargs["json"] == {"text": "task failed"}
    assert kwargs["timeout"] > 0


def test_send_alert_never_raises_when_the_webhook_fails(caplog):
    post = FakePost(status_error=RuntimeError("404 Not Found"))
    env = {"ALERT_WEBHOOK_URL": "https://hooks.example.com/gone"}
    assert send_alert("task failed", env=env, post=post) is False
    assert "Could not send the alert" in caplog.text


def test_on_task_failure_sends_the_formatted_alert():
    post = FakePost()
    env = {"ALERT_WEBHOOK_URL": "https://hooks.example.com/abc"}
    assert on_task_failure(make_context(), env=env, post=post) is True
    text = post.calls[0][1]["json"]["text"]
    assert "weather_elt_daily.load" in text
    assert "ConnectionError" in text


def test_on_task_retry_only_logs(caplog):
    with caplog.at_level(logging.WARNING):
        on_task_retry(make_context(try_number=1))
    assert "will be retried after attempt 1 of 3" in caplog.text
