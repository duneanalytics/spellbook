{# every amm ever seen in SwapEvent; kept incrementally so downstream models stop rescanning the full event history #}
{{
  config(
    schema = 'jupiter_v6_solana'
    , alias = 'stg_swapevent_amms'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['amm']
  )
}}

SELECT
    amm
FROM {{ source('jupiter_v6_solana', 'jupiter_evt_swapevent') }}
{% if is_incremental() -%}
WHERE {{ incremental_predicate('evt_block_date') }}
{% endif -%}
GROUP BY
    amm
