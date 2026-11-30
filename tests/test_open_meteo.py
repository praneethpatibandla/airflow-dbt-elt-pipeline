"""Tests for the Open-Meteo client. A fake session replaces the network."""

from __future__ import annotations

import copy
from datetime import date

import pytest
import requests

from weather_elt.config import Location
from weather_elt.open_meteo import (
    FORECAST_URL,
    HOURLY_VARIABLES,
    RETRY_STATUSES,
    InvalidResponseError,
    OpenMeteoClient,
    OpenMeteoError,
    build_session,
    expected_hours,
    validate_hourly_response,
)

PORTLAND = Location("portland", 45.5152, -122.6784)
DAY = date(2026, 11, 27)


def make_payload(start: date = DAY, end: date = DAY) -> dict:
    """A response shaped like the real API's, with made-up values."""
    times = expected_hours(start, end)
    return {
        "latitude": 45.52,
        "longitude": -122.68,
        "utc_offset_seconds": 0,
        "timezone": "GMT",
        "hourly_units": {"time": "iso8601", **{v: "unit" for v in HOURLY_VARIABLES}},
        "hourly": {"time": times, **{v: [1.5] * len(times) for v in HOURLY_VARIABLES}},
    }


class FakeResponse:
    def __init__(self, status_code: int = 200, body: object = None, text: str = "") -> None:
        self.status_code = status_code
        self._body = body
        self.text = text

    def json(self) -> object:
        if self._body is None:
            raise ValueError("no JSON")
        return self._body


class FakeSession:
    """Records each call and returns a canned response (or raises)."""

    def __init__(self, response: FakeResponse | Exception) -> None:
        self.response = response
        self.calls: list[dict] = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


def test_expected_hours_covers_whole_days():
    hours = expected_hours(date(2026, 11, 27), date(2026, 11, 28))
    assert len(hours) == 48
    assert hours[0] == "2026-11-27T00:00"
    assert hours[23] == "2026-11-27T23:00"
    assert hours[-1] == "2026-11-28T23:00"


def test_build_params():
    params = OpenMeteoClient(session=FakeSession(FakeResponse())).build_params(PORTLAND, DAY, DAY)
    assert params == {
        "latitude": "45.5152",
        "longitude": "-122.6784",
        "hourly": ",".join(HOURLY_VARIABLES),
        "start_date": "2026-11-27",
        "end_date": "2026-11-27",
        "timezone": "UTC",
    }


def test_fetch_hourly_returns_validated_payload_and_uses_timeout():
    session = FakeSession(FakeResponse(200, make_payload()))
    client = OpenMeteoClient(session=session, timeout=(1.0, 2.0))
    payload = client.fetch_hourly(PORTLAND, DAY, DAY)
    assert payload["hourly"]["time"][0] == "2026-11-27T00:00"
    assert session.calls[0]["url"] == FORECAST_URL
    assert session.calls[0]["timeout"] == (1.0, 2.0)


def test_http_error_includes_api_reason():
    body = {"error": True, "reason": "Parameter 'start_date' is out of allowed range"}
    client = OpenMeteoClient(session=FakeSession(FakeResponse(400, body)))
    with pytest.raises(OpenMeteoError, match="HTTP 400: Parameter 'start_date'"):
        client.fetch_hourly(PORTLAND, DAY, DAY)


def test_network_error_becomes_open_meteo_error():
    client = OpenMeteoClient(session=FakeSession(requests.ConnectionError("no route")))
    with pytest.raises(OpenMeteoError, match="portland: request failed"):
        client.fetch_hourly(PORTLAND, DAY, DAY)


def test_non_json_body_is_invalid():
    client = OpenMeteoClient(session=FakeSession(FakeResponse(200, None, "<html>")))
    with pytest.raises(InvalidResponseError, match="not JSON"):
        client.fetch_hourly(PORTLAND, DAY, DAY)


def test_valid_payload_passes():
    validate_hourly_response(make_payload(), HOURLY_VARIABLES, DAY, DAY)


def test_a_single_null_hour_is_allowed():
    payload = make_payload()
    payload["hourly"]["precipitation"][5] = None
    validate_hourly_response(payload, HOURLY_VARIABLES, DAY, DAY)


def _broken(change) -> dict:
    payload = copy.deepcopy(make_payload())
    change(payload)
    return payload


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ([], "not a JSON object"),
        ({"error": True, "reason": "boom"}, "API returned an error: boom"),
        (_broken(lambda p: p.update(utc_offset_seconds=3600)), "not in UTC"),
        (_broken(lambda p: p.pop("hourly")), "no 'hourly'"),
        (_broken(lambda p: p["hourly"]["time"].pop()), "expected 24 hourly timestamps"),
        (_broken(lambda p: p["hourly"].pop("time")), "got no timestamps"),
        (_broken(lambda p: p["hourly"].pop("weather_code")), "'weather_code' is missing"),
        (_broken(lambda p: p["hourly"]["precipitation"].pop()), "'precipitation' is missing"),
        (_broken(lambda p: p["hourly_units"].pop("wind_speed_10m")), "has no unit"),
        (_broken(lambda p: p["hourly"]["temperature_2m"].__setitem__(0, "7")), "non-numeric"),
        (_broken(lambda p: p["hourly"]["temperature_2m"].__setitem__(0, True)), "non-numeric"),
        (
            _broken(lambda p: p["hourly"].update(temperature_2m=[None] * 24)),
            "'temperature_2m' has no values",
        ),
    ],
)
def test_invalid_payloads_are_rejected(payload, message):
    with pytest.raises(InvalidResponseError, match=message):
        validate_hourly_response(payload, HOURLY_VARIABLES, DAY, DAY)


def test_wrong_date_range_is_rejected():
    payload = make_payload(date(2026, 11, 26), date(2026, 11, 26))
    with pytest.raises(InvalidResponseError, match="from 2026-11-27T00:00"):
        validate_hourly_response(payload, HOURLY_VARIABLES, DAY, DAY)


def test_session_retries_only_temporary_failures():
    retry = build_session(retries=4, backoff_factor=0.5).get_adapter(FORECAST_URL).max_retries
    assert retry.total == 4
    assert retry.backoff_factor == 0.5
    assert set(retry.status_forcelist) == set(RETRY_STATUSES)
    assert 400 not in retry.status_forcelist  # a bad request will not get better
    assert retry.allowed_methods == frozenset({"GET"})
