{#
  The query behind the daily_weather_report exposure (models/exposures.yml):
  the last 14 complete local days per city.

  An analysis is SQL that dbt compiles but never runs or materializes.
  ref() still works, so the query always points at the right schemas, and
  the exposure puts it on the lineage graph. To get runnable SQL:

      dbt compile --select daily_weather_report
      # -> target/compiled/weather_elt/analyses/daily_weather_report.sql
#}

select
    location.city,
    location.country_code,
    calendar.date_day,
    calendar.day_name,
    daily.min_temperature_c,
    daily.max_temperature_c,
    daily.mean_temperature_c,
    daily.total_precipitation_mm,
    daily.max_wind_speed_kmh
from {{ ref('fct_weather_daily') }} as daily
inner join {{ ref('dim_location') }} as location
    on daily.location_key = location.location_key
inner join {{ ref('dim_date') }} as calendar
    on daily.date_key = calendar.date_key
where daily.is_complete_day
  and calendar.date_day >= current_date - 14
order by location.city, calendar.date_day
