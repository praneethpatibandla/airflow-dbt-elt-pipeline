{#
  dim_date: one row per calendar day, from var('dim_date_start') to
  var('dim_date_end') (set in dbt_project.yml).

  Generated, not loaded: the calendar does not depend on the weather data,
  so it has no gaps even on days the pipeline missed. Every attribute a
  report might group or filter by (month name, ISO week, weekend) is worked
  out once here instead of in every query.
#}

with days as (

    -- date + integer = date, so a plain integer series gives one row per
    -- day with no time zones involved (a timestamp series would depend on
    -- the session time zone around daylight-saving changes).
    select
        '{{ var("dim_date_start") }}'::date + offset_days as date_day
    from generate_series(
        0,
        '{{ var("dim_date_end") }}'::date - '{{ var("dim_date_start") }}'::date
    ) as offset_days

)

select
    -- 20261203: a readable integer key, the usual convention for date dims.
    to_char(date_day, 'YYYYMMDD')::integer as date_key,
    date_day,
    extract(year from date_day)::integer as year,
    extract(quarter from date_day)::integer as quarter,
    extract(month from date_day)::integer as month,
    -- FM = no padding: 'May', not 'May      '.
    to_char(date_day, 'FMMonth') as month_name,
    extract(day from date_day)::integer as day_of_month,
    extract(doy from date_day)::integer as day_of_year,
    -- ISO weeks start on Monday; week 1 holds the year's first Thursday.
    -- So 2024-12-30 is in week 1 of ISO year 2025: group weeks by
    -- (iso_year, iso_week), never by (year, iso_week).
    extract(isoyear from date_day)::integer as iso_year,
    extract(week from date_day)::integer as iso_week,
    -- ISO day of week: 1 = Monday ... 7 = Sunday (extract(dow) would make
    -- Sunday 0, a classic off-by-one in weekend logic).
    extract(isodow from date_day)::integer as day_of_week,
    to_char(date_day, 'FMDay') as day_name,
    extract(isodow from date_day) in (6, 7) as is_weekend,
    date_trunc('month', date_day)::date as month_start_date
from days
