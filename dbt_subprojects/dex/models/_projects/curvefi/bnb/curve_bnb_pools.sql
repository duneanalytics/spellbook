{{ config(
    schema = 'curve_bnb'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on bnb: one row per (pool, coin_type, coin index), resolved from
   the ERC-20 and native transfers in each swap. See curve_compatible_trades for the method. #}

{% set exclude_pools %}
    select swapContract from {{ source('pancakeswap_v2_bnb', 'PancakeStableSwapFactory_evt_NewStableSwapPair') }}
    union all
    -- only pools the Ellipsis model emits trades for; its pool table lists more than it covers
    select distinct project_contract_address from {{ ref('ellipsis_finance_bnb_base_trades') }}
    union all
    select pool_address from {{ ref('lista_smartswap_bnb_view_pools') }}
{% endset %}

{{
    curve_compatible_pools(
        blockchain = 'bnb'
        , exclude_pools = exclude_pools
    )
}}
