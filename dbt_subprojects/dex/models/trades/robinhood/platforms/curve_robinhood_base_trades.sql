{{
    config(
        schema = 'curve_robinhood'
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
        blockchain = 'robinhood'
        , pools_model = ref('curve_robinhood_pools')
        , wrapped_native_address = '0x0bd7d308f8e1639fab988df18a8011f41eacad73'
    )
}}
