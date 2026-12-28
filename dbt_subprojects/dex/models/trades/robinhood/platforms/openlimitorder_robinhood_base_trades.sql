{{
    config(
        schema = 'openlimitorder_robinhood',
        alias = 'base_trades',
        materialized = 'incremental',
        file_format = 'delta',
        incremental_strategy = 'merge',
        unique_key = ['tx_hash', 'evt_index'],
        incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

{{
    openlimitorder_compatible_trades(
        blockchain = 'robinhood',
        project = 'openlimitorder',
        version = '1',
        book_address = '0xbf6ff6396d192a8e34f986203e745a95cf34b780',
        project_start_date = '2026-12-07'
    )
}}
