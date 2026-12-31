{#-
  Read every CDC landing file into one typed relation. The landing record schema
  is uniform across tables, so a single read with explicit column types works for
  all of them. Handles the no-files-yet case (an empty, correctly-typed result)
  so `dbt build` succeeds before any data has landed.
-#}
{% macro read_landing_events() -%}
  {%- set path = var('landing_dir', 'data/landing') ~ '/*/*.jsonl' -%}
  {%- set columns -%}
    {
      'source_table': 'VARCHAR', 'record_key': 'VARCHAR', 'operation': 'VARCHAR',
      'source_ts': 'BIGINT', 'source_lsn': 'BIGINT', 'source_tx_id': 'BIGINT',
      'ingested_at': 'VARCHAR', 'kafka_topic': 'VARCHAR', 'kafka_partition': 'INTEGER',
      'kafka_offset': 'BIGINT', 'before_data': 'JSON', 'after_data': 'JSON',
      'raw_payload': 'JSON'
    }
  {%- endset -%}

  {%- set file_count = 0 -%}
  {%- if execute -%}
    {%- set result = run_query("select count(*) as n from glob('" ~ path ~ "')") -%}
    {%- set file_count = result.columns[0].values()[0] | int -%}
  {%- endif -%}

  {%- if file_count > 0 -%}
    select * from read_json(
      '{{ path }}',
      format = 'newline_delimited',
      columns = {{ columns }}
    )
  {%- else -%}
    select
      cast(null as varchar) as source_table,
      cast(null as varchar) as record_key,
      cast(null as varchar) as operation,
      cast(null as bigint)  as source_ts,
      cast(null as bigint)  as source_lsn,
      cast(null as bigint)  as source_tx_id,
      cast(null as varchar) as ingested_at,
      cast(null as varchar) as kafka_topic,
      cast(null as integer) as kafka_partition,
      cast(null as bigint)  as kafka_offset,
      cast(null as json)    as before_data,
      cast(null as json)    as after_data,
      cast(null as json)    as raw_payload
    where false
  {%- endif -%}
{%- endmacro %}
