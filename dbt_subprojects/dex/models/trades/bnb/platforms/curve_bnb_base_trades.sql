{{
    config(
        schema = 'curve_bnb'
        , alias = 'base_trades'
        , materialized = 'incremental'
        , file_format = 'delta'
        , incremental_strategy = 'merge'
        , unique_key = ['tx_hash', 'evt_index']
        , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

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
    curve_compatible_trades(
        blockchain = 'bnb'
        , pools_model = ref('curve_bnb_pools')
        , wrapped_native_address = '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c'
        , exclude_pools = exclude_pools
    )
}}
