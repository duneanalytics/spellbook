{{ config(
    schema = 'curve_arbitrum'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on arbitrum: one row per (pool, coin_type, coin index), resolved from
   the ERC-20 and native transfers in each swap. See curve_compatible_trades for the method. #}

{% set exclude_pools %}
    select swapContract from {{ source('pancakeswap_v2_arbitrum', 'PancakeStableSwapFactory_evt_NewStableSwapPair') }}
    union all
    select swapContract from {{ source('arbswap_arbitrum', 'ArbswapStableSwapFactory_evt_NewStableSwapPair') }}
{% endset %}

{{
    curve_compatible_pools(
        blockchain = 'arbitrum'
        , exclude_pools = exclude_pools
    )
}}
