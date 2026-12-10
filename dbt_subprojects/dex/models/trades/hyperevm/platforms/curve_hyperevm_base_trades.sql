{{
    config(
        schema = 'curve_hyperevm'
        , alias = 'base_trades'
        , materialized = 'incremental'
        , file_format = 'delta'
        , incremental_strategy = 'merge'
        , unique_key = ['tx_hash', 'evt_index']
        , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

{{
    curve_compatible_trades(
        blockchain = 'hyperevm'
        , pools_model = ref('curve_hyperevm_pools')
        , wrapped_native_address = '0x5555555555555555555555555555555555555555'
    )
}}
