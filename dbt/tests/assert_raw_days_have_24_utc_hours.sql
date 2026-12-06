{#
  Singular test: every raw row (one location and UTC day) must flatten into
  exactly 24 hours in stg_weather_hourly, all inside that UTC day.

  Catches a source that changed shape: a request that silently came back
  in local time instead of UTC (hours spill into the next day), a response
  cut short, or arrays of the wrong length. Starting from the source with
  a LEFT JOIN also catches a raw row whose "time" array is empty, which
  would otherwise simply produce no hours and no error.

  Like every dbt test, it returns the bad rows; zero rows = pass.
#}

with raw_days as (

    select location_name, weather_date
    from {{ source('open_meteo', 'weather_responses') }}

),

hours as (

    select
        location_name,
        weather_date,
        count(*) as hours,
        count(*) filter (
            where (observed_at at time zone 'UTC')::date <> weather_date
        ) as hours_outside_the_day
    from {{ ref('stg_weather_hourly') }}
    group by location_name, weather_date

)

select
    raw_days.location_name,
    raw_days.weather_date,
    coalesce(hours.hours, 0) as hours,
    coalesce(hours.hours_outside_the_day, 0) as hours_outside_the_day
from raw_days
left join hours
    on raw_days.location_name = hours.location_name
    and raw_days.weather_date = hours.weather_date
where coalesce(hours.hours, 0) <> 24
   or coalesce(hours.hours_outside_the_day, 0) > 0
