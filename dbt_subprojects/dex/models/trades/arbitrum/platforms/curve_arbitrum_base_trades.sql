{{
    config(
        schema = 'curve_arbitrum'
        , alias = 'base_trades'
        , materialized = 'incremental'
        , file_format = 'delta'
        , incremental_strategy = 'merge'
        , unique_key = ['tx_hash', 'evt_index']
        , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

{% set exclude_pools %}
    select swapContract from {{ source('pancakeswap_v2_arbitrum', 'PancakeStableSwapFactory_evt_NewStableSwapPair') }}
    union all
    select swapContract from {{ source('arbswap_arbitrum', 'ArbswapStableSwapFactory_evt_NewStableSwapPair') }}
{% endset %}

{{
    curve_compatible_trades(
        blockchain = 'arbitrum'
        , pools_model = ref('curve_arbitrum_pools')
        , wrapped_native_address = '0x82af49447d8a07e3bd95bd0d56f35241523fbab1'
        , exclude_pools = exclude_pools
    )
}}
