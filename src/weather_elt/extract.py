"""Extract: save raw Open-Meteo responses to the landing folder.

One file per location and day:

    data/landing/portland/2026-11-27.json

Each file is a small envelope around the untouched API response:

    {
      "location":     {"name": "portland", "latitude": 45.5152, "longitude": -122.6784},
      "date":         "2026-11-27",
      "extracted_at": "2026-11-28T06:00:12+00:00",
      "source":       {"url": "https://api.open-meteo.com/v1/forecast", "params": {...}},
      "response":     { ...exactly what the API returned... }
    }

Run it on its own (from the repo root):

    PYTHONPATH=src python -m weather_elt.extract
    WEATHER_START_DATE=2026-11-20 WEATHER_END_DATE=2026-11-22 PYTHONPATH=src python -m weather_elt.extract
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from weather_elt.config import Location, Settings
from weather_elt.open_meteo import OpenMeteoClient

log = logging.getLogger(__name__)


def landing_path(landing_dir: Path, location_name: str, day: date) -> Path:
    """Where the raw response for one location and day is stored."""
    return landing_dir / location_name / f"{day.isoformat()}.json"


def build_record(
    location: Location,
    day: date,
    response: dict[str, Any],
    source_url: str,
    params: dict[str, str],
    extracted_at: datetime,
) -> dict[str, Any]:
    """Wrap a raw API response with the metadata needed to trace and reload it."""
    return {
        "location": {
            "name": location.name,
            "latitude": location.latitude,
            "longitude": location.longitude,
        },
        "date": day.isoformat(),
        "extracted_at": extracted_at.isoformat(),
        "source": {"url": source_url, "params": params},
        # Kept exactly as received: transformations happen later, in dbt.
        "response": response,
    }


def write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    """Write JSON so that `path` is either the old file or the complete new one.

    The data goes to a temporary file in the same folder first and is then
    renamed over the target. A rename within one filesystem is atomic, so a
    crash halfway through never leaves a half-written file for the loader.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as tmp:
            json.dump(data, tmp, ensure_ascii=False, indent=2)
            tmp.write("\n")
        os.replace(tmp_name, path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def extract(
    settings: Settings,
    client: OpenMeteoClient | None = None,
    now: datetime | None = None,
) -> list[Path]:
    """Fetch every location and day in `settings` and save each response.

    One request per location and day keeps each landing file an exact API
    response for exactly one day, and matches how Airflow will run the
    pipeline: one run per day. An existing file for the same location and
    day is replaced, so running the extract twice gives the same files.

    Any error stops the extract (after the client's own retries): Airflow
    will retry the whole task, and files already written are simply
    overwritten on the next attempt.
    """
    client = client or OpenMeteoClient()
    written: list[Path] = []
    for location in settings.locations:
        for day in settings.dates():
            response = client.fetch_hourly(location, day, day)
            record = build_record(
                location,
                day,
                response,
                source_url=client.base_url,
                params=client.build_params(location, day, day),
                # When this file was fetched; `now` fixes it in tests.
                extracted_at=now or datetime.now(timezone.utc),
            )
            path = landing_path(settings.landing_dir, location.name, day)
            write_json_atomic(path, record)
            log.info("Saved %s", path)
            written.append(path)
    log.info(
        "Extracted %d file(s): %d location(s) x %d day(s)",
        len(written),
        len(settings.locations),
        len(settings.dates()),
    )
    return written


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = Settings.from_env()
    paths = extract(settings)
    print(f"Wrote {len(paths)} file(s) under {settings.landing_dir}")


if __name__ == "__main__":
    main()
