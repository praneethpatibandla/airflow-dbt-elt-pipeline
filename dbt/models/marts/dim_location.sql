{#
  dim_location: one row per location the pipeline has loaded.

  Built from the data itself (stg_weather_hourly), so a city added to
  WEATHER_LOCATIONS shows up here after its first load without editing any
  SQL. The seed dbt/seeds/locations.csv adds what the API does not know
  (city name, country, time zone); a location missing from the seed still
  gets a row, with a readable name made from its slug and NULL country and
  time zone, instead of silently disappearing from the dimension.
#}

with hours as (

    select * from {{ ref('stg_weather_hourly') }}

),

-- Coordinates as of the most recent load. If someone moves "portland" to
-- slightly different coordinates in the config, the dimension shows the
-- current ones (overwrite in place: a "type 1" dimension).
-- DISTINCT ON is PostgreSQL's "first row per group, by this order".
latest_coordinates as (

    select distinct on (location_name)
        location_name,
        latitude,
        longitude
    from hours
    order by location_name, loaded_at desc

),

coverage as (

    select
        location_name,
        min(weather_date) as first_weather_date,
        max(weather_date) as last_weather_date,
        count(distinct weather_date) as days_loaded
    from hours
    group by location_name

),

reference as (

    select * from {{ ref('locations') }}

)

select
    -- Surrogate key. The fact model (step 14) computes the same md5 of the
    -- slug, so facts and dimension join without a lookup.
    md5(latest_coordinates.location_name) as location_key,
    latest_coordinates.location_name,
    coalesce(reference.city, initcap(replace(latest_coordinates.location_name, '_', ' '))) as city,
    reference.country_code,
    -- IANA name, e.g. America/Los_Angeles: what a "local day" means here.
    reference.timezone,
    latest_coordinates.latitude,
    latest_coordinates.longitude,
    coverage.first_weather_date,
    coverage.last_weather_date,
    coverage.days_loaded
from latest_coordinates
inner join coverage
    on latest_coordinates.location_name = coverage.location_name
left join reference
    on latest_coordinates.location_name = reference.location_name
