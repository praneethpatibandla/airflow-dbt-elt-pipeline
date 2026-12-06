{#
  accepted_range: a custom generic test. Fails for every non-NULL value of
  the column below min_value or above max_value (both inclusive).

      columns:
        - name: relative_humidity_pct
          data_tests:
            - accepted_range:
                min_value: 0
                max_value: 100

  A generic test is a macro that returns the *failing* rows: dbt runs it
  for every column it is attached to, and the test passes when the query
  returns nothing. dbt-utils ships a similar test; writing this one keeps
  the project free of packages (no `dbt deps` step in the image) and shows
  that a generic test is just parameterised SQL.

  NULLs are skipped on purpose: "is it there?" is the job of not_null, and
  the source does have gaps (see stg_weather_hourly).
#}

{% test accepted_range(model, column_name, min_value=none, max_value=none) %}

{% if min_value is none and max_value is none %}
    {{ exceptions.raise_compiler_error(
        "accepted_range on " ~ column_name ~ " needs min_value, max_value or both"
    ) }}
{% endif %}

select
    {{ column_name }} as out_of_range_value
from {{ model }}
where {{ column_name }} is not null
  and (
      false
      {% if min_value is not none %}
      or {{ column_name }} < {{ min_value }}
      {% endif %}
      {% if max_value is not none %}
      or {{ column_name }} > {{ max_value }}
      {% endif %}
  )

{% endtest %}
