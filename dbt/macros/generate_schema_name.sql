{#
  Use a model's +schema as the schema name, exactly as written.

  By default dbt *prefixes* custom schemas with the target schema, so
  +schema: staging becomes "analytics_staging". That default lets several
  developers share one database (each with their own target schema). This
  project has one warehouse per person (the Docker container), so plain
  names - staging, marts - are easier to read and to query.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
