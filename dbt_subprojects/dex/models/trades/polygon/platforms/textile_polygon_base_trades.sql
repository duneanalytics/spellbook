{{
    config(
        schema = 'textile_polygon'
        , alias = 'base_trades'
        , materialized = 'incremental'
        , file_format = 'delta'
        , incremental_strategy = 'merge'
        , unique_key = ['tx_hash', 'evt_index']
        , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

{{
    textile_fx_compatible_trades(
        blockchain = 'polygon'
        , reactor_address = '0xF3ffCF21E621552CFcCC724B965e901cDF0D83fe'
        , vault_executor_address = '0x1680649095EfF961E14E7888bAc3B2439db2D993'
        , start_date = '2026-06-16'
    )
}}
