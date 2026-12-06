"""Static checks on the dbt data tests (step 16).

dbt runs the tests against the warehouse; these checks only read the files
and make sure the test suite itself is wired correctly: every fact key is
checked against its dimension, the custom generic test is used with valid
arguments, and singular tests read models through ref() / source().
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests.test_dbt_staging import sql_without_comments

yaml = pytest.importorskip("yaml")

DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
TESTS_DIR = DBT_DIR / "tests"
GENERIC_TEST = TESTS_DIR / "generic" / "accepted_range.sql"
SINGULAR_TESTS = sorted(TESTS_DIR.glob("*.sql"))
MODEL_YMLS = sorted((DBT_DIR / "models").rglob("_*__models.yml"))

# Fact key column -> the dimension it must point to.
FOREIGN_KEYS = {"location_key": "dim_location", "date_key": "dim_date"}
FACTS = ["fct_weather_hourly", "fct_weather_daily"]


def all_models() -> dict[str, dict]:
    models = {}
    for path in MODEL_YMLS:
        for model in yaml.safe_load(path.read_text(encoding="utf-8"))["models"]:
            models[model["name"]] = model
    return models


def column_tests(model: dict) -> list[tuple[str, str, dict]]:
    """(column, test name, arguments) for every test on the model's columns."""
    found = []
    for column in model.get("columns", []):
        for test in column.get("data_tests", []):
            name, args = (test, {}) if isinstance(test, str) else next(iter(test.items()))
            found.append((column["name"], name, args or {}))
    return found


def test_column_tests_reads_both_forms():
    model = {"columns": [{"name": "a", "data_tests": ["unique", {"accepted_range": {"min_value": 0}}]}]}
    assert column_tests(model) == [("a", "unique", {}), ("a", "accepted_range", {"min_value": 0})]


@pytest.mark.parametrize("fact", FACTS)
@pytest.mark.parametrize("column", sorted(FOREIGN_KEYS))
def test_fact_keys_have_relationships_to_their_dimension(fact, column):
    tests = column_tests(all_models()[fact])
    relationships = [args for col, name, args in tests if col == column and name == "relationships"]
    assert relationships == [{"to": f"ref('{FOREIGN_KEYS[column]}')", "field": column}]


def test_generic_test_is_defined_with_the_expected_signature():
    text = GENERIC_TEST.read_text(encoding="utf-8")
    assert re.search(
        r"\{% test accepted_range\(model, column_name, min_value=none, max_value=none\) %\}", text
    )
    assert "{% endtest %}" in text


def test_accepted_range_is_always_given_a_bound():
    uses = [
        (model, col, args)
        for model, spec in all_models().items()
        for col, name, args in column_tests(spec)
        if name == "accepted_range"
    ]
    assert uses, "expected accepted_range to be used"
    for model, col, args in uses:
        assert set(args) <= {"min_value", "max_value", "config"}, (model, col)
        assert {"min_value", "max_value"} & set(args), (model, col)
        if {"min_value", "max_value"} <= set(args):
            assert args["min_value"] < args["max_value"], (model, col)


def test_numeric_accepted_values_are_not_quoted():
    # Without quote: false dbt compares integer columns with '1', '2', ...
    for model, spec in all_models().items():
        for col, name, args in column_tests(spec):
            if name == "accepted_values" and all(isinstance(v, int) for v in args["values"]):
                assert args.get("quote") is False, (model, col)


def test_there_are_singular_tests():
    assert len(SINGULAR_TESTS) >= 3


@pytest.mark.parametrize("path", SINGULAR_TESTS, ids=lambda p: p.stem)
def test_singular_tests_are_documented_and_use_ref(path):
    text = path.read_text(encoding="utf-8")
    assert path.stem.startswith("assert_")
    # A comment block saying what the test guards against.
    assert text.lstrip().startswith("{#")
    sql = sql_without_comments(text)
    assert "{{ ref(" in sql or "{{ source(" in sql
    # Hard-coded schemas would skip dbt's dependency graph (and run the
    # test before the model it checks is built).
    assert not re.search(r"\b(raw|staging|marts|reference)\.\w", sql)
    assert "select" in sql.lower()
