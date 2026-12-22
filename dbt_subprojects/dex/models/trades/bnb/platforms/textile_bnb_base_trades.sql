{{
    config(
        schema = 'textile_bnb'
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
        blockchain = 'bnb'
        , reactor_address = '0xe03261c0436DB575F92F09EdDF3591E2566B7D97'
        , vault_executor_address = '0x23d61C82e1c38a6f115d4f5a8807f88d271E05b4'
        , start_date = '2026-06-15'
    )
}}
