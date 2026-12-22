{{ config(
    schema = 'curve_ethereum'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on ethereum: one row per (pool, coin_type, coin index), resolved from
   the ERC-20 and native transfers in each swap. See curve_compatible_trades for the method. #}

{% set exclude_pools %}
    select swapContract from {{ source('pancakeswap_v2_ethereum', 'PancakeStableSwapFactory_evt_NewStableSwapPair') }}
    union all
    select pool_address from {{ ref('lista_smartswap_ethereum_view_pools') }}
{% endset %}

{{
    curve_compatible_pools(
        blockchain = 'ethereum'
        , exclude_pools = exclude_pools
    )
}}
