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

{{
    curve_compatible_trades(
        blockchain = 'bnb'
        , pools_model = ref('curve_bnb_pools')
        , wrapped_native_address = '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c'
    )
}}
