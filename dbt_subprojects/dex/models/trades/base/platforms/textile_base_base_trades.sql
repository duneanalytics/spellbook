{{
    config(
        schema = 'textile_base'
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
        blockchain = 'base'
        , reactor_address = '0xEb5A29F869FF084B3Fce18d3487a38A56feDC59E'
        , vault_executor_address = '0xB117C9F2C744E109dDB31B4ef62922A454Eb936A'
        , start_date = '2026-06-07'
    )
}}
