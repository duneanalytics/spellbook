{{ config(
    schema = 'curve_gnosis'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on gnosis: one row per (pool, coin_type, coin index).
   Feeds curve_gnosis_base_trades, which reads TokenExchange logs and maps
   sold_id / bought_id to token addresses through this table. #}

{% set coins_calls = [
    (source('curvefi_gnosis', 'curvetwocryptooptimized_call_coins'), 'arg0'),
    (source('curvefi_gnosis', 'sgno_gno_pool_swap_call_coins'), 'arg0'),
    (source('curvefi_gnosis', 'x3pool_swap_call_coins'), 'arg0'),
    (source('curvefi_gnosis', 'vyper_contract_call_coins'), 'i')
] %}
{% set deploy_calls = [
    
] %}
{% set metapool_calls = [
    
] %}
{% set deploy_events = [
    source('curvefi_gnosis', 'curvetwocryptofactory_evt_twocryptopooldeployed'),
    source('curvefi_gnosis', 'curvel2tricryptofactory_evt_tricryptopooldeployed')
] %}

{{ curve_compatible_pools(
    coins_calls = coins_calls
    , deploy_calls = deploy_calls
    , metapool_calls = metapool_calls
    , deploy_events = deploy_events
) }}
