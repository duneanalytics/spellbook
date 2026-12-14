{% macro mark_as_spell(this, materialization) %}
  {%- if target.name == 'prod' -%}
    {%- if model.config.materialized == "view" -%}
      {%- set properties = {
              'dune.created_by': 'dbt_spellbook',
              'dune.public': 'true',
              'dune.visible': 'false',
              'dune.data_explorer.category': 'abstraction'
            } -%}
    {%- else -%}
      {%- set properties = {
              'dune.created_by': 'dbt_spellbook',
              'dune.public': 'true',
              'dune.visible': 'false',
              'dune.data_explorer.category': 'abstraction',
              'dune.vacuum': '{"enabled":true}'
            } -%}
    {%- endif -%}
    {%- do apply_filtering_columns(properties) -%}
    {%- do apply_unique_key_columns(properties) -%}
    {%- if model.config.materialized == "view" -%}
      CALL {{ model.database }}._internal.alter_view_properties('{{ model.schema }}', '{{ model.alias }}',
        {{ trino_properties(properties) }}
      )
    {%- else -%}
      ALTER TABLE {{ this }}
      SET PROPERTIES extra_properties = {{ trino_properties(properties) }}
    {%- endif -%}
  {%- endif -%}
{%- endmacro -%}
