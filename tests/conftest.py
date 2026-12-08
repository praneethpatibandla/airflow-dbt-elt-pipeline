"""Shared pytest setup.

Some tests need a heavy tool (Airflow, PyYAML) and skip themselves when it
is not installed, so `pytest` works on any laptop. In CI a skip would hide
a broken setup: if the Airflow install silently failed, the DAG tests
would be skipped and the job would still be green. Setting
WEATHER_ELT_NO_SKIPS=1 turns every skip into a failure, so a CI job that
is meant to run those tests really runs them.
"""

from __future__ import annotations

import os

import pytest

NO_SKIPS_ENV = "WEATHER_ELT_NO_SKIPS"


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    # xfail results are reported as skipped too; leave those alone.
    if report.skipped and not hasattr(report, "wasxfail") and os.environ.get(NO_SKIPS_ENV) == "1":
        # longrepr of a skip is (file, line, "Skipped: reason").
        reason = report.longrepr[2] if isinstance(report.longrepr, tuple) else str(report.longrepr)
        report.outcome = "failed"
        report.longrepr = f"test was skipped, but {NO_SKIPS_ENV}=1 forbids skips: {reason}"
