{{
    config(
        schema = 'textile_ethereum'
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
        blockchain = 'ethereum'
        , reactor_address = '0x26A1aedaa26aFFc4fd9F910acFcA754A31bC43c6'
        , vault_executor_address = '0xB14f2BC3587080DbD9b650D6c1dA30F620bAa473'
        , start_date = '2026-07-01'
    )
}}
