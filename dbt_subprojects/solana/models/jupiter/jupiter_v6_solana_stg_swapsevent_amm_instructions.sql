{# amm instructions executed inside a jupiter v6 route call; split out of swapsevent_aggregator_swaps to keep its plan under the trino planner timeout #}
{{
  config(
    schema = 'jupiter_v6_solana'
    , alias = 'stg_swapsevent_amm_instructions'
    , partition_by = ['block_month']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , unique_key = ['block_month', 'block_date', 'block_slot', 'tx_index', 'outer_instruction_index', 'inner_instruction_index']
  )
}}

{% set project_start_date = '2026-12-08' %} {# TEMP ci window, revert to 2025-09-17 before merge #}
{% set route_tables = [
    'jupiter_call_exact_out_route_v2'
    , 'jupiter_call_route_v2'
    , 'jupiter_call_shared_accounts_exact_out_route_v2'
    , 'jupiter_call_shared_accounts_route_v2'
] %}

WITH route_calls AS (
    {% for route_table in route_tables %}
    SELECT
          call_block_date
        , call_block_slot
        , call_tx_index
        , call_outer_instruction_index
        , COALESCE(call_inner_instruction_index, 0) AS call_inner_instruction_index
    FROM {{ source('jupiter_v6_solana', route_table) }}
    WHERE
        {% if is_incremental() -%}
        {{ incremental_predicate('call_block_date') }}
        {% else -%}
        call_block_date >= DATE '{{ project_start_date }}'
        {% endif -%}
    {% if not loop.last %}
    UNION ALL
    {% endif %}
    {% endfor %}
)

SELECT DISTINCT
      CAST(date_trunc('month', a.block_date) AS DATE) AS block_month
    , a.block_date
    , a.block_slot
    , a.tx_index
    , a.tx_id
    , a.executing_account AS amm
    , a.outer_instruction_index
    , a.inner_instruction_index
FROM {{ source('solana', 'instruction_calls') }} a
INNER JOIN route_calls b
    ON  a.block_date = b.call_block_date
    AND a.block_slot = b.call_block_slot
    AND a.tx_index = b.call_tx_index
    AND a.outer_instruction_index = b.call_outer_instruction_index
    AND a.inner_instruction_index > b.call_inner_instruction_index
INNER JOIN {{ ref('jupiter_v6_solana_stg_swapevent_amms') }} amm
    ON a.executing_account = amm.amm
WHERE cardinality(a.account_arguments) >= 5
  {% if is_incremental() -%}
  AND {{ incremental_predicate('a.block_date') }}
  {% else -%}
  AND a.block_date >= DATE '{{ project_start_date }}'
  {% endif -%}
