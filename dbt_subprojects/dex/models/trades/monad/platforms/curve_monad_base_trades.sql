{{
    config(
        schema = 'curve_monad'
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
        blockchain = 'monad'
        , pools_model = ref('curve_monad_pools')
        , wrapped_native_address = '0x3bd359c1119da7da1d913d1c4d2b7c461115433a'
    )
}}
