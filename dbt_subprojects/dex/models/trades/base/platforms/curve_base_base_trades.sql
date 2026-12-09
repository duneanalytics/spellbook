{{
    config(
        schema = 'curve_base'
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
        blockchain = 'base'
        , pools_model = ref('curve_base_pools')
        , wrapped_native_address = '0x4200000000000000000000000000000000000006'
    )
}}
