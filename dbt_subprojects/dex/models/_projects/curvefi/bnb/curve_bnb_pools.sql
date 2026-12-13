{{ config(
    schema = 'curve_bnb'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on bnb: one row per (pool, coin_type, coin index).
   Feeds curve_bnb_base_trades, which reads TokenExchange logs and maps
   sold_id / bought_id to token addresses through this table. #}

{% set coins_calls = [
    (source('curvefi_bnb', 'curvestableswapng_call_coins'), 'arg0'),
    (source('curvefi_bnb', 'curvetwocryptooptimized_call_coins'), 'arg0')
] %}
{% set deploy_calls = [
    source('curvefi_bnb', 'curvestableswapfactoryng_call_deploy_plain_pool')
] %}
{% set metapool_calls = [
    source('curvefi_bnb', 'curvestableswapfactoryng_call_deploy_metapool')
] %}
{% set deploy_events = [
    source('curvefi_bnb', 'curvetwocryptofactory_evt_twocryptopooldeployed')
] %}

{{ curve_compatible_pools(
    coins_calls = coins_calls
    , deploy_calls = deploy_calls
    , metapool_calls = metapool_calls
    , deploy_events = deploy_events
) }}
