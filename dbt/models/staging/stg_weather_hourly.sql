{#
  stg_weather_hourly: one typed row per location and hour.

  Each raw row holds one location-day, with the hourly values stored as
  parallel JSON arrays of the same length:

    response -> 'hourly' = {"time":           ["2026-11-27T00:00", "2026-11-27T01:00", ...],
                            "temperature_2m": [7.1, 6.8, ...],
                            "precipitation":  [0.0, 0.2, ...], ...}

  The model unnests the "time" array WITH ORDINALITY (which numbers the
  elements 1, 2, 3, ...) and uses that position to pick the matching value
  out of every other array. 24 hours x one row per location-day = 24 rows.

  The hourly variables are the ones requested in
  src/weather_elt/open_meteo.py (HOURLY_VARIABLES); if that list changes,
  this model must change with it (tests/test_dbt_staging.py checks this).
#}

with responses as (

    select * from {{ source('open_meteo', 'weather_responses') }}

),

hours as (

    select
        responses.location_name,
        responses.latitude,
        responses.longitude,
        responses.weather_date,
        responses.response -> 'hourly' as hourly,
        -- JSON arrays are 0-based; ordinality is 1-based. Ordinality is a
        -- bigint, and the jsonb ->> operator takes an integer index.
        (hour_slot.position - 1)::integer as idx,
        hour_slot.time_text,
        responses.extracted_at,
        responses.loaded_at,
        responses.load_id
    from responses
    cross join lateral jsonb_array_elements_text(responses.response -> 'hourly' -> 'time')
        with ordinality as hour_slot (time_text, position)

),

typed as (

    select
        -- Surrogate key: one value per location and hour, handy for joins
        -- and for the uniqueness test.
        md5(location_name || '|' || time_text) as weather_hour_id,
        location_name,
        -- Open-Meteo prints UTC times without an offset ("2026-11-27T05:00",
        -- requested with timezone=UTC), so they are read as UTC explicitly.
        (time_text::timestamp at time zone 'UTC') as observed_at,
        weather_date,
        latitude,
        longitude,

        -- ->> returns text (NULL for a JSON null, i.e. a gap in the source),
        -- which is then cast to a proper SQL type. Units are Open-Meteo's
        -- defaults, written into the column names so nobody has to guess.
        (hourly -> 'temperature_2m' ->> idx)::double precision as temperature_c,
        (hourly -> 'relative_humidity_2m' ->> idx)::double precision as relative_humidity_pct,
        (hourly -> 'precipitation' ->> idx)::double precision as precipitation_mm,
        (hourly -> 'wind_speed_10m' ->> idx)::double precision as wind_speed_kmh,
        -- WMO weather code (0 = clear sky, 61 = slight rain, ...). Via
        -- numeric so a value sent as 3.0 still becomes the integer 3.
        (hourly -> 'weather_code' ->> idx)::numeric::integer as weather_code,

        -- Lineage: which load produced this hour.
        extracted_at,
        loaded_at,
        load_id
    from hours

)

select * from typed
