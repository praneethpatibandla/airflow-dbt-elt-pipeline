{#
  fct_weather_hourly: one row per location and hour (UTC), the fact table
  of the star schema. Narrow on purpose: keys to the dimensions, the
  measures, and lineage columns. Names, countries and calendars live in
  dim_location and dim_date.

  Incremental: the first run (or `dbt build --full-refresh`) builds the
  whole table; every later run only reads raw rows loaded since the last
  build, minus a small lookback, and replaces the matching location-days.

  unique_key is the key of a *raw row* (one location-day), not of a fact
  row. With delete+insert, dbt deletes every existing fact row whose
  (location_key, date_key) is in the new batch, then inserts the batch. So
  a reloaded day replaces all 24 of its hours, exactly like the loader
  replaces the raw row (step 07), and no stale hour survives a reload.
  (weather_hour_id is the fact row's own key; it is tested for uniqueness.)

  on_schema_change='fail': a new or renamed column needs a deliberate
  --full-refresh, instead of a table where old rows quietly hold NULLs.
#}

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['location_key', 'date_key'],
        on_schema_change='fail'
    )
}}

with hours as (

    select * from {{ ref('stg_weather_hourly') }}

    {% if is_incremental() %}
    -- Only raw rows loaded since the newest row already in this table.
    -- loaded_at is the load *transaction's* start time, so a load that
    -- started earlier but committed later than the last build could have
    -- an older loaded_at than max(loaded_at); the lookback re-reads a few
    -- hours to catch it. Re-reading is harmless: those days are replaced.
    where loaded_at > (
        select coalesce(max(loaded_at), '1900-01-01'::timestamptz)
        from {{ this }}
    ) - interval '{{ var("fct_weather_hourly_lookback_hours") }} hours'
    {% endif %}

)

select
    weather_hour_id,
    -- Same md5 as dim_location.location_key: no lookup needed.
    md5(location_name) as location_key,
    -- The UTC day as YYYYMMDD, matching dim_date.date_key.
    to_char(weather_date, 'YYYYMMDD')::integer as date_key,
    observed_at,

    -- Measures.
    temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    weather_code,

    -- Lineage, and the column the incremental filter above reads.
    loaded_at,
    load_id
from hours
