"""Load: copy landing files into the warehouse's raw schema.

For every location and day in the settings, the loader reads

    data/landing/<location>/<YYYY-MM-DD>.json

and inserts one row into `raw.weather_responses` (see `sql/raw_schema.sql`):
the untouched API response as JSONB, plus load metadata (when it was
extracted, when it was loaded, which run loaded it, which file it came from).

The work is done in two phases:

1. Read and check *every* file first. A missing or malformed file stops the
   load before the database is touched.
2. In a single transaction, delete what the table already holds for those
   locations and dates, then insert the new rows. Either the whole batch is
   committed or none of it is, so a failure never leaves half a load behind,
   and running the load again for the same window *replaces* the rows
   instead of duplicating them (the load is idempotent).

Run it on its own (from the repo root, with the Docker warehouse running):

    PYTHONPATH=src python -m weather_elt.load
    docker compose exec airflow-scheduler python -m weather_elt.load
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

from weather_elt.config import REPO_ROOT, Settings
from weather_elt.extract import landing_path

log = logging.getLogger(__name__)

RAW_SCHEMA_SQL = REPO_ROOT / "sql" / "raw_schema.sql"
RAW_TABLE = "raw.weather_responses"

# Columns the loader fills. `loaded_at` is left to the database default,
# now(), which is the *transaction* start time: every row of one load gets
# the same loaded_at, so a whole batch can be found (or removed) together.
INSERT_COLUMNS: tuple[str, ...] = (
    "location_name",
    "latitude",
    "longitude",
    "weather_date",
    "response",
    "source_url",
    "source_params",
    "extracted_at",
    "load_id",
    "source_file",
)
# JSON columns are sent as text and cast, so the loader needs nothing
# beyond the plain DB-API (no psycopg2-specific adapters).
_PLACEHOLDERS = {"response": "%s::jsonb", "source_params": "%s::jsonb"}
INSERT_SQL = (
    f"insert into {RAW_TABLE} ({', '.join(INSERT_COLUMNS)}) values ("
    + ", ".join(_PLACEHOLDERS.get(col, "%s") for col in INSERT_COLUMNS)
    + ")"
)

# Removes the rows a load is about to replace. `= any(%s)` takes a Python
# list, which psycopg2 sends as a PostgreSQL array.
DELETE_WINDOW_SQL = (
    f"delete from {RAW_TABLE} "
    "where location_name = any(%s) and weather_date between %s and %s"
)


class LandingFileError(ValueError):
    """A landing file is missing, is not valid JSON, or does not match its path."""


@dataclass(frozen=True)
class RawRow:
    """One row for raw.weather_responses, built from one landing file."""

    location_name: str
    latitude: float
    longitude: float
    weather_date: date
    response: dict[str, Any]
    source_url: str
    source_params: dict[str, Any]
    extracted_at: datetime
    source_file: str

    def as_params(self, load_id: str) -> tuple[Any, ...]:
        """Values in INSERT_COLUMNS order, ready for cursor.execute."""
        return (
            self.location_name,
            self.latitude,
            self.longitude,
            self.weather_date,
            json.dumps(self.response),
            self.source_url,
            json.dumps(self.source_params),
            self.extracted_at,
            load_id,
            self.source_file,
        )


def parse_landing_record(
    record: Any, expected_location: str, expected_day: date, source_file: str
) -> RawRow:
    """Turn one landing file's JSON into a RawRow, checking it is the file we expect.

    The file name says which location and day it holds; the envelope says
    so too. If they disagree (a file copied into the wrong folder, a bug in
    the extractor), loading it would put data under the wrong key, so the
    load stops instead.
    """
    try:
        location = record["location"]
        row = RawRow(
            location_name=location["name"],
            latitude=float(location["latitude"]),
            longitude=float(location["longitude"]),
            weather_date=date.fromisoformat(record["date"]),
            response=record["response"],
            source_url=record["source"]["url"],
            source_params=record["source"]["params"],
            extracted_at=datetime.fromisoformat(record["extracted_at"]),
            source_file=source_file,
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise LandingFileError(f"{source_file}: missing or invalid field: {exc}") from exc

    if row.location_name != expected_location or row.weather_date != expected_day:
        raise LandingFileError(
            f"{source_file}: holds {row.location_name} / {row.weather_date}, "
            f"expected {expected_location} / {expected_day}"
        )
    if row.extracted_at.tzinfo is None:
        # A naive timestamp would be read in the database session's time zone.
        raise LandingFileError(f"{source_file}: extracted_at has no time zone")
    if not isinstance(row.response, dict) or not isinstance(row.source_params, dict):
        raise LandingFileError(f"{source_file}: 'response' and 'source.params' must be objects")
    return row


def read_landing_files(settings: Settings) -> list[RawRow]:
    """Read and check the landing file for every location and day in `settings`."""
    rows = []
    for location in settings.locations:
        for day in settings.dates():
            path = landing_path(settings.landing_dir, location.name, day)
            # Stored relative to the landing folder, so the value is the same
            # on the laptop and in the containers (different absolute paths).
            source_file = path.relative_to(settings.landing_dir).as_posix()
            if not path.exists():
                raise LandingFileError(
                    f"{source_file}: not found in {settings.landing_dir}; run the extract first"
                )
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                raise LandingFileError(f"{source_file}: not valid JSON: {exc}") from exc
            rows.append(parse_landing_record(record, location.name, day, source_file))
    return rows


def ensure_raw_schema(cursor: Any, ddl_path: Path = RAW_SCHEMA_SQL) -> None:
    """Create the raw schema and table if they do not exist yet."""
    cursor.execute(ddl_path.read_text(encoding="utf-8"))


def replace_window(
    conn: Any,
    rows: list[RawRow],
    load_id: str,
    location_names: list[str],
    start: date,
    end: date,
) -> int:
    """Replace everything stored for `location_names` from `start` to `end` with `rows`.

    Delete and insert run in one transaction. Other sessions (dbt, a
    dashboard) keep seeing the old rows until the commit and then see the
    new ones: never an empty or half-loaded window. Returns the number of
    rows deleted, which is 0 on a first load and the old row count on a rerun.
    """
    for row in rows:
        if row.location_name not in location_names or not start <= row.weather_date <= end:
            # The delete would not cover this row, so a rerun would duplicate it.
            raise ValueError(
                f"row {row.location_name} / {row.weather_date} is outside the load window"
            )

    try:
        with conn.cursor() as cur:
            ensure_raw_schema(cur)
            cur.execute(DELETE_WINDOW_SQL, (list(location_names), start, end))
            deleted = cur.rowcount
            for row in rows:
                cur.execute(INSERT_SQL, row.as_params(load_id))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return deleted


def load(settings: Settings, conn: Any, load_id: str | None = None) -> int:
    """Load every landing file in the settings' window. Returns the number of rows.

    Safe to run any number of times for the same window: each run replaces
    the rows of the previous one.
    """
    load_id = load_id or str(uuid.uuid4())
    rows = read_landing_files(settings)  # phase 1: fail before touching the database
    deleted = replace_window(  # phase 2: one transaction
        conn,
        rows,
        load_id,
        location_names=[loc.name for loc in settings.locations],
        start=settings.start_date,
        end=settings.end_date,
    )
    log.info(
        "Loaded %d row(s) into %s (load_id=%s, replaced %d): %d location(s) x %d day(s)",
        len(rows),
        RAW_TABLE,
        load_id,
        deleted,
        len(settings.locations),
        len(settings.dates()),
    )
    return len(rows)


def main() -> None:
    # Imported here, not at the top, so the rest of the module (and its
    # tests) work without the PostgreSQL driver installed.
    import psycopg2

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = Settings.from_env()
    conn = psycopg2.connect(**settings.warehouse.connect_kwargs())
    try:
        count = load(settings, conn)
    finally:
        conn.close()
    print(f"Loaded {count} row(s) into {RAW_TABLE}")


if __name__ == "__main__":
    main()
