{#
  Singular test: a reconciliation between the two fact tables. For every
  location, the hours counted in fct_weather_daily must add up to the rows
  in fct_weather_hourly.

  Each hour belongs to exactly one local day, so nothing may be lost or
  counted twice on the way. A mismatch means hours were dropped (for
  example a location missing from dim_location, which the daily model
  inner-joins for its time zone) or duplicated by a join.

  The FULL OUTER JOIN also reports a location that exists on one side only.
#}

with hourly as (

    select location_key, count(*) as hours
    from {{ ref('fct_weather_hourly') }}
    group by location_key

),

daily as (

    select location_key, sum(hours_observed) as hours
    from {{ ref('fct_weather_daily') }}
    group by location_key

)

select
    coalesce(hourly.location_key, daily.location_key) as location_key,
    hourly.hours as hours_in_hourly_fact,
    daily.hours as hours_in_daily_fact
from hourly
full outer join daily
    on hourly.location_key = daily.location_key
where hourly.hours is distinct from daily.hours
