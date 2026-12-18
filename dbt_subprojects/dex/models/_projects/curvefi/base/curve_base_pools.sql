{{ config(
    schema = 'curve_base'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on base: one row per (pool, coin_type, coin index).
   Feeds curve_base_base_trades, which reads TokenExchange logs and maps
   sold_id / bought_id to token addresses through this table. #}

{% set coins_calls = [
    (source('curvefi_base', 'cryptopool_call_coins'), 'arg0'),
    (source('curvefi_base', 'curvestableswapng_call_coins'), 'arg0'),
    (source('curvefi_base', 'curvetricryptooptimizedweth_call_coins'), 'arg0'),
    (source('curvefi_base', 'curvetwocryptooptimized_call_coins'), 'arg0'),
    (source('curvefi_base', 'stableswap_call_coins'), 'arg0')
] %}
{% set deploy_calls = [
    source('curvefi_base', 'curvestableswapfactoryng_call_deploy_plain_pool'),
    source('curvefi_base', 'plainpoolfactory_call_deploy_plain_pool'),
    source('curvefi_base', 'cryptopoolfactory_call_deploy_pool')
] %}
{% set metapool_calls = [
    source('curvefi_base', 'curvestableswapfactoryng_call_deploy_metapool'),
    source('curvefi_base', 'plainpoolfactory_call_deploy_metapool')
] %}
{% set deploy_events = [
    source('curvefi_base', 'curvetwocryptofactory_evt_twocryptopooldeployed'),
    source('curvefi_base', 'curvel2tricryptofactory_evt_tricryptopooldeployed')
] %}

{{ curve_compatible_pools(
    coins_calls = coins_calls
    , deploy_calls = deploy_calls
    , metapool_calls = metapool_calls
    , deploy_events = deploy_events
) }}
