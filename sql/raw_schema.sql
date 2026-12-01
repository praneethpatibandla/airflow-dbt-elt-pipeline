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

-- dbt and the loader look rows up by location and day.
create index if not exists weather_responses_location_date_idx
    on raw.weather_responses (location_name, weather_date);
