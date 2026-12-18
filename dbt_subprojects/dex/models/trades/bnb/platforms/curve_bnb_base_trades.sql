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
    -- only pools the Ellipsis model emits trades for; its pool table lists more than it covers
    select distinct project_contract_address from {{ ref('ellipsis_finance_bnb_base_trades') }}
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
