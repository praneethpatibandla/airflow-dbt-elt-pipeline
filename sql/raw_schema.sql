-- Raw layer of the warehouse: API responses exactly as they were received.
--
-- One row per location and day, matching one landing file
-- (data/landing/<location>/<date>.json). The API response is kept whole in a
-- JSONB column; dbt flattens it into typed hourly rows later (step 11).
--
-- Every statement is safe to run again ("if not exists"), and the loader
-- runs this file at the start of every load, so a fresh warehouse gets its
-- tables without a separate setup step.

create schema if not exists raw;

create table if not exists raw.weather_responses (
    -- What the data describes (the "business key" of a row).
    location_name   text             not null,
    latitude        double precision not null,
    longitude       double precision not null,
    weather_date    date             not null,

    -- The untouched payload, and exactly how it was requested (lineage).
    response        jsonb            not null,
    source_url      text             not null,
    source_params   jsonb            not null,

    -- Load metadata: when and how the row got here.
    extracted_at    timestamptz      not null,  -- when the API was called
    loaded_at       timestamptz      not null default now(),  -- when the row was inserted
    load_id         uuid             not null,  -- one id per loader run
    source_file     text             not null   -- landing file, relative to the landing folder
);

comment on table raw.weather_responses is
    'Raw Open-Meteo hourly responses, one row per location and day. Loaded by weather_elt.load; do not edit by hand.';

-- One-time clean-up for tables created before reruns were idempotent
-- (step 06 appended, so loading a day twice stored it twice). Keeps the most
-- recently loaded copy of each location and day; on a clean table it deletes
-- nothing. Without it the unique index below could not be created.
delete from raw.weather_responses as older
using raw.weather_responses as newer
where older.location_name = newer.location_name
  and older.weather_date = newer.weather_date
  and (older.loaded_at, older.ctid) < (newer.loaded_at, newer.ctid);

-- The plain index from step 06 is replaced by the unique one below.
drop index if exists raw.weather_responses_location_date_idx;

-- At most one row per location and day. The loader already guarantees this
-- by replacing a whole window at a time; the index makes the database
-- enforce it too, so a bug or a manual insert fails loudly instead of
-- silently doubling every number downstream. It also serves the loader's
-- delete and dbt's lookups by location and day.
create unique index if not exists weather_responses_location_date_key
    on raw.weather_responses (location_name, weather_date);
