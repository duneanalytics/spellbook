{{
    config(
        schema = 'curvefi_fantom'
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
        blockchain = 'fantom'
        , pools_model = ref('curve_fantom_pools')
        , wrapped_native_address = '0x21be370d5312f44cb42ce377bc9b8a0cef1a4c83'
    )
}}
