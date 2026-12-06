{#
  Docs blocks: longer descriptions written once in Markdown and reused in
  the YAML files through the doc() function, by block name. The block
  named __overview__ replaces the front page of the generated docs site.
#}

{% docs __overview__ %}
# Weather ELT pipeline

Hourly weather from the free [Open-Meteo](https://open-meteo.com/) API,
extracted and loaded by Python, scheduled by Airflow, and transformed by
this dbt project inside PostgreSQL.

| Layer | Schema | What is in it |
| --- | --- | --- |
| Source | `raw` | `weather_responses`: one untouched JSON response per location and UTC day |
| Seed | `reference` | `locations`: city, country and time zone for each location |
| Staging | `staging` | `stg_weather_hourly`: one typed row per location and hour (a view) |
| Marts | `marts` | `dim_location`, `dim_date`, `fct_weather_hourly`, `fct_weather_daily` |

**Where to start:** `fct_weather_daily` answers most questions ("how warm
was it in Portland last week?"). Join it to `dim_location` on
`location_key` and to `dim_date` on `date_key`, and filter on
`is_complete_day`.

**Times:** everything hourly is in UTC. Only `fct_weather_daily` uses
local days, in each location's own time zone.

Open the lineage graph (the button at the bottom right) to see how each
model is built, from the raw table to the exposure that uses the marts.
{% enddocs %}

{% docs location_key %}
Key of the location in `dim_location`: the md5 hash of the location slug
(`location_name`). Every model computes it the same way, so facts join the
dimension without a lookup.
{% enddocs %}

{% docs weather_hour_id %}
Surrogate key of one location and hour: md5 of `location_name`, a `|` and
the hour as Open-Meteo prints it (`2026-11-27T05:00`). Unique in both
`stg_weather_hourly` and `fct_weather_hourly`.
{% enddocs %}

{% docs loaded_at %}
When the raw row was inserted by the loader (the start of the load
transaction, UTC). Drives the source freshness check and the incremental
filter of `fct_weather_hourly`.
{% enddocs %}

{% docs load_id %}
Id (UUID) of the loader run that inserted the raw row. All rows of one run
share it, so it answers "which load produced this number?".
{% enddocs %}

{% docs is_complete_day %}
True when every hour of the local day (`expected_hours`: 24, or 23 / 25 on
daylight-saving change days) has a temperature.

The loader works in UTC days, so the first and last local day of what has
been loaded only have part of their hours, and a gap in the source makes a
day incomplete too. **Filter on this column** before reporting daily
figures: a "daily maximum" built from 8 hours is not one.
{% enddocs %}
