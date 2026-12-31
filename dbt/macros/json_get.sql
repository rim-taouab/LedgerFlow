{#-
  Warehouse-specific JSON extraction, via adapter dispatch, so the same staging
  SQL runs on DuckDB (local) and Snowflake (Phase 5). Returns text; cast at the
  call site.
-#}
{% macro json_get(column, field) -%}
  {{ return(adapter.dispatch('json_get', 'ledgerflow')(column, field)) }}
{%- endmacro %}

{% macro default__json_get(column, field) -%}
  json_extract_string({{ column }}, '$.{{ field }}')
{%- endmacro %}

{% macro duckdb__json_get(column, field) -%}
  json_extract_string({{ column }}, '$.{{ field }}')
{%- endmacro %}
