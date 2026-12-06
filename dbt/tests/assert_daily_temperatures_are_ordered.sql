{#
  Singular test: in fct_weather_daily, min <= mean <= max temperature.

  Always true for correct SQL, so a failure means a bug in the model (for
  example a join that mixes two locations' hours) rather than bad data.
  The mean is rounded to 2 decimals in the model, so it is compared with a
  tolerance of half a unit in the last decimal.
#}

select
    weather_day_id,
    location_key,
    local_date,
    min_temperature_c,
    mean_temperature_c,
    max_temperature_c
from {{ ref('fct_weather_daily') }}
where min_temperature_c > mean_temperature_c + 0.005
   or mean_temperature_c > max_temperature_c + 0.005
