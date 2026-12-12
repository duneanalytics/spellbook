{{
    config(
        schema = 'curvefi_avalanche_c'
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
        blockchain = 'avalanche_c'
        , pools_model = ref('curve_avalanche_c_pools')
        , wrapped_native_address = '0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7'
    )
}}
