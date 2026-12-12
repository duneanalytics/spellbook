{{
    config(
        schema = 'curvefi_celo'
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
        blockchain = 'celo'
        , pools_model = ref('curve_celo_pools')
        , wrapped_native_address = '0x471ece3750da237f93b8e339c536989b8978a438'
    )
}}
