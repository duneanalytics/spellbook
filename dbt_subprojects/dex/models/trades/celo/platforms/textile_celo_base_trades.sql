{{
    config(
        schema = 'textile_celo'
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
        blockchain = 'celo'
        , reactor_address = '0xa9AA0a64769cBed4d3B1Ceb4Df01CdE915C235b3'
        , vault_executor_address = '0x01b006d5c687bde182aa36F542f1f014144742e2'
        , start_date = '2026-07-15'
    )
}}
