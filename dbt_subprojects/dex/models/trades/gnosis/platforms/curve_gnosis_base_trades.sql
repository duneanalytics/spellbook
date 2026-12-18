{{
    config(
        schema = 'curve_gnosis'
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
        blockchain = 'gnosis'
        , pools_model = ref('curve_gnosis_pools')
        , wrapped_native_address = '0xe91d153e0b41518a2ce8dd3d7944fa863463a97d'
    )
}}
