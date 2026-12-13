{{ config(
    schema = 'floor_robinhood'
    , alias = 'base_trades'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['tx_hash', 'evt_index']
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
) }}

{{ floor_compatible_trades(
    blockchain = 'robinhood'
    , project = 'floor'
    , version = '1'
    , floor_amm = '0xF10000bd05c2C01793C6d55F027346469683d225'
    , start_date = '2026-11-02'
) }}
