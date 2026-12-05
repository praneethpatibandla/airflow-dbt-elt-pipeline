{#
  fct_weather_daily: one row per location and *local* calendar day, with
  the daily figures people actually ask for: min / max / mean temperature,
  total precipitation, strongest wind.

  Local day, not UTC day: "the high in Portland on 3 December" means
  midnight to midnight in Portland. The hourly facts are in UTC, so each
  hour is converted with the location's IANA time zone from dim_location
  (UTC when the seed has no time zone for it yet).

  The loader works in UTC days, so a local day is made of hours from two
  UTC days. Until both are loaded, the newest local day is incomplete:
  is_complete_day says whether every hour of the day is there, and reports
  should filter on it.

  A table, rebuilt on every run: one row per location and day is tiny
  next to the hourly facts, and a full rebuild means a reloaded hour can
  never leave an old daily figure behind.
#}

with hours as (

    select * from {{ ref('fct_weather_hourly') }}

),

locations as (

    select
        location_key,
        coalesce(timezone, 'UTC') as timezone
    from {{ ref('dim_location') }}

),

local_hours as (

    select
        hours.location_key,
        locations.timezone,
        -- timestamptz AT TIME ZONE '<zone>' gives the wall-clock time in
        -- that zone; its date is the local day the hour belongs to.
        (hours.observed_at at time zone locations.timezone)::date as local_date,
        hours.temperature_c,
        hours.precipitation_mm,
        hours.wind_speed_kmh
    from hours
    inner join locations
        on hours.location_key = locations.location_key

),

daily as (

    select
        location_key,
        timezone,
        local_date,
        count(*) as hours_observed,
        -- count(column) skips NULLs: hours with a gap in the source.
        count(temperature_c) as hours_with_temperature,
        min(temperature_c) as min_temperature_c,
        max(temperature_c) as max_temperature_c,
        avg(temperature_c) as mean_temperature_c,
        sum(precipitation_mm) as total_precipitation_mm,
        count(*) filter (where precipitation_mm > 0) as hours_with_precipitation,
        max(wind_speed_kmh) as max_wind_speed_kmh
    from local_hours
    group by location_key, timezone, local_date

),

with_expected_hours as (

    select
        daily.*,
        -- Hours between local midnight and the next local midnight: 24,
        -- but 23 on the day clocks spring forward and 25 when they fall
        -- back. timestamp AT TIME ZONE '<zone>' reads a wall-clock time in
        -- that zone and returns the real instant (timestamptz).
        (extract(epoch from
            ((local_date + 1)::timestamp at time zone timezone)
            - (local_date::timestamp at time zone timezone)
        ) / 3600)::integer as expected_hours
    from daily

)

select
    md5(location_key || '|' || local_date::text) as weather_day_id,
    location_key,
    -- The *local* day as YYYYMMDD, matching dim_date.date_key.
    to_char(local_date, 'YYYYMMDD')::integer as date_key,
    local_date,
    expected_hours,
    hours_observed,
    hours_with_temperature = expected_hours as is_complete_day,
    min_temperature_c,
    max_temperature_c,
    -- Rounded: a mean, or a sum of floats (0.1 + 0.2 = 0.30000000000000004),
    -- has more digits than the source. min / max are source values as-is.
    round(mean_temperature_c::numeric, 2) as mean_temperature_c,
    round(total_precipitation_mm::numeric, 2) as total_precipitation_mm,
    hours_with_precipitation,
    max_wind_speed_kmh
from with_expected_hours
