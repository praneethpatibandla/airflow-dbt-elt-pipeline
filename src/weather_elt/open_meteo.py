"""A small client for the Open-Meteo weather API.

Open-Meteo is free and needs no API key. One GET request returns hourly
values for one location and a date range:

    GET https://api.open-meteo.com/v1/forecast
        ?latitude=45.5152&longitude=-122.6784
        &hourly=temperature_2m,relative_humidity_2m,...
        &start_date=2026-11-27&end_date=2026-11-27&timezone=UTC

    {"latitude": 45.52, "longitude": -122.68, "utc_offset_seconds": 0,
     "hourly_units": {"time": "iso8601", "temperature_2m": "°C", ...},
     "hourly": {"time": ["2026-11-27T00:00", ...], "temperature_2m": [7.1, ...]}}

The client does three things the extractor should not have to think about:

- **Timeouts**: every request gives up instead of hanging a worker forever.
- **Retries**: temporary failures (connection errors, 429, 5xx) are retried
  with exponential backoff. Bad requests (other 4xx) are not, because
  sending the same wrong request again cannot succeed.
- **Validation**: the response is checked against what we asked for before
  anything is saved, so a malformed answer fails the task loudly instead
  of becoming bad rows in the warehouse.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from weather_elt.config import Location

log = logging.getLogger(__name__)

# The forecast endpoint also serves the recent past (the last few months),
# which is all a daily pipeline needs. For older dates the archive endpoint,
# https://archive-api.open-meteo.com/v1/archive, takes the same parameters and
# returns the same shape, so only `base_url` would change.
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"

# Hourly variables requested for every location. Changing this list changes
# the raw data, so the dbt staging model must change with it.
HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)

# (connect timeout, read timeout) in seconds. Connecting should be quick;
# the read timeout leaves room for the server to compute the answer.
DEFAULT_TIMEOUT = (5.0, 30.0)

# Status codes worth retrying: rate limited, or a temporary server problem.
RETRY_STATUSES = (429, 500, 502, 503, 504)


class OpenMeteoError(RuntimeError):
    """The API could not be reached or refused the request."""


class InvalidResponseError(OpenMeteoError):
    """The API answered, but not with the data that was asked for."""


def build_session(retries: int = 3, backoff_factor: float = 1.0) -> requests.Session:
    """Return a requests Session that retries temporary failures.

    With backoff_factor=1 the waits between attempts are about 1s, 2s and
    4s: exponential backoff gives a struggling server time to recover
    instead of hammering it. A `Retry-After` header on a 429 is respected.
    """
    retry = Retry(
        total=retries,
        connect=retries,
        read=retries,
        status=retries,
        backoff_factor=backoff_factor,
        status_forcelist=RETRY_STATUSES,
        allowed_methods=frozenset({"GET"}),  # GET is safe to repeat
        respect_retry_after_header=True,
        # Return the last response instead of raising, so the error message
        # can include the status code and the API's own reason.
        raise_on_status=False,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    return session


class OpenMeteoClient:
    """Fetches hourly weather for one location and date range per call.

    `session` can be replaced in tests by any object with a compatible
    `get(url, params=..., timeout=...)` method, so no test touches the network.
    """

    def __init__(
        self,
        session: Any | None = None,
        base_url: str = FORECAST_URL,
        variables: Sequence[str] = HOURLY_VARIABLES,
        timeout: tuple[float, float] = DEFAULT_TIMEOUT,
    ) -> None:
        self.session = session if session is not None else build_session()
        self.base_url = base_url
        self.variables = tuple(variables)
        self.timeout = timeout

    def build_params(self, location: Location, start: date, end: date) -> dict[str, str]:
        """Query parameters for one request. Also saved next to the raw data."""
        return {
            "latitude": str(location.latitude),
            "longitude": str(location.longitude),
            "hourly": ",".join(self.variables),
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            # UTC timestamps: every day has exactly 24 hours (no daylight
            # saving gaps), and all locations line up on the same clock.
            "timezone": "UTC",
        }

    def fetch_hourly(self, location: Location, start: date, end: date) -> dict[str, Any]:
        """Return the validated JSON response for `location` from `start` to `end`."""
        params = self.build_params(location, start, end)
        log.info("Requesting %s from %s to %s", location.name, start, end)
        try:
            response = self.session.get(self.base_url, params=params, timeout=self.timeout)
        except requests.RequestException as exc:
            # Raised after the retries are used up (or for a timeout).
            raise OpenMeteoError(f"{location.name}: request failed: {exc}") from exc

        if response.status_code != 200:
            raise OpenMeteoError(
                f"{location.name}: HTTP {response.status_code}: {_error_reason(response)}"
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise InvalidResponseError(f"{location.name}: response is not JSON") from exc

        validate_hourly_response(payload, self.variables, start, end)
        return payload


def _error_reason(response: Any) -> str:
    # Open-Meteo explains bad requests as {"error": true, "reason": "..."}.
    try:
        body = response.json()
    except ValueError:
        return response.text[:200]
    if isinstance(body, Mapping) and body.get("reason"):
        return str(body["reason"])
    return str(body)[:200]


def _is_number_or_null(value: Any) -> bool:
    if value is None:
        return True
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def expected_hours(start: date, end: date) -> list[str]:
    """Every hourly timestamp from start 00:00 to end 23:00, as Open-Meteo formats them."""
    # Open-Meteo prints UTC timestamps without an offset, so the tz is only
    # used for the arithmetic and is not part of the formatted string.
    first = datetime(start.year, start.month, start.day, tzinfo=timezone.utc)
    count = ((end - start).days + 1) * 24
    return [(first + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in range(count)]


def validate_hourly_response(
    payload: Any, variables: Sequence[str], start: date, end: date
) -> None:
    """Raise InvalidResponseError unless `payload` holds the hours and variables asked for.

    This is a data contract at the edge of the pipeline: checking here
    is cheap, and a failure names the problem. The alternative is finding
    out days later that one city has 23 hours, or that a renamed variable
    silently turned a column into NULLs.
    """
    if not isinstance(payload, Mapping):
        raise InvalidResponseError("response is not a JSON object")
    if payload.get("error"):
        raise InvalidResponseError(f"API returned an error: {payload.get('reason')}")
    if payload.get("utc_offset_seconds") != 0:
        raise InvalidResponseError("timestamps are not in UTC (utc_offset_seconds != 0)")

    hourly = payload.get("hourly")
    units = payload.get("hourly_units")
    if not isinstance(hourly, Mapping) or not isinstance(units, Mapping):
        raise InvalidResponseError("response has no 'hourly' / 'hourly_units' section")

    times = hourly.get("time")
    expected = expected_hours(start, end)
    if times != expected:
        got = len(times) if isinstance(times, list) else "no"
        raise InvalidResponseError(
            f"expected {len(expected)} hourly timestamps from {expected[0]} to "
            f"{expected[-1]}, got {got} timestamps"
        )

    for name in variables:
        values = hourly.get(name)
        if not isinstance(values, list) or len(values) != len(expected):
            raise InvalidResponseError(f"variable {name!r} is missing or has the wrong length")
        if name not in units:
            raise InvalidResponseError(f"variable {name!r} has no unit")
        # null is allowed for a single hour (a gap in the source data), but
        # bool is a subclass of int in Python, so it is rejected explicitly.
        if not all(_is_number_or_null(v) for v in values):
            raise InvalidResponseError(f"variable {name!r} has non-numeric values")
        # A whole day of nulls means the API has no data for that range, not
        # a gap; loading it would only create empty rows downstream.
        if all(v is None for v in values):
            raise InvalidResponseError(f"variable {name!r} has no values at all")
