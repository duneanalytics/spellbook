{{
    config(
        schema = 'curve_ethereum'
        , alias = 'base_trades'
        , materialized = 'incremental'
        , file_format = 'delta'
        , incremental_strategy = 'merge'
        , unique_key = ['tx_hash', 'evt_index']
        , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

{% set exclude_pools %}
    select swapContract from {{ source('pancakeswap_v2_ethereum', 'PancakeStableSwapFactory_evt_NewStableSwapPair') }}
    union all
    select pool_address from {{ ref('lista_smartswap_ethereum_view_pools') }}
{% endset %}

{{
    curve_compatible_trades(
        blockchain = 'ethereum'
        , pools_model = ref('curve_ethereum_pools')
        , wrapped_native_address = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2'
        , exclude_pools = exclude_pools
    )
}}
