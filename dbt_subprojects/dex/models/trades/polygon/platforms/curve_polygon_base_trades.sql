{{
    config(
        schema = 'curve_polygon'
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
        blockchain = 'polygon'
        , pools_model = ref('curve_polygon_pools')
        , wrapped_native_address = '0x0d500b1d8e8ef31e21c99d1db9a6444d3adf1270'
    )
}}
