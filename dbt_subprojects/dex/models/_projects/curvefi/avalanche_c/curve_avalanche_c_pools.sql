{{ config(
    schema = 'curve_avalanche_c'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on avalanche_c: one row per (pool, coin_type, coin index), resolved from
   the ERC-20 and native transfers in each swap. See curve_compatible_trades for the method. #}

{{
    curve_compatible_pools(
        blockchain = 'avalanche_c'
    )
}}
