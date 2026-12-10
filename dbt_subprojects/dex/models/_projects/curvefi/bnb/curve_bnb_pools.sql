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
    select pool from {{ ref('ellipsis_finance_bnb_pool_tokens') }}
    union all
    -- Ellipsis factory pools, most of which are missing from ellipsis_finance_bnb_pool_tokens
    select address from {{ source('bnb', 'creation_traces') }}
    where "from" in (0xf65bed27e96a367c61e0e06c54e14b16b84a5870, 0xabc00210a691ce0f3d7d0602d7d84aea4d91cdfd)
    union all
    select pool_address from {{ ref('lista_smartswap_bnb_view_pools') }}
{% endset %}

{{
    curve_compatible_pools(
        blockchain = 'bnb'
        , exclude_pools = exclude_pools
    )
}}
