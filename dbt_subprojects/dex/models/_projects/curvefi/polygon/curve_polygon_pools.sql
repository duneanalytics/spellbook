{{ config(
    schema = 'curve_polygon'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on polygon: one row per (pool, coin_type, coin index).
   Feeds curve_polygon_base_trades, which reads TokenExchange logs and maps
   sold_id / bought_id to token addresses through this table. #}

{% set coins_calls = [
    (source('curvefi_polygon', '2cadpool_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2eur_eurtjeur_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2eur_parjeur_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2jpy_2_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2jpy_f_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2ngn_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2nzd_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2php_call_coins'), 'arg0'),
    (source('curvefi_polygon', '2sgd_call_coins'), 'arg0'),
    (source('curvefi_polygon', '4eurpool_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'ageurjeur_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'curvestableswapng_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'eure_f_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'eurejeur_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'jjpy_jpyc_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'mai_3crv_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'parjeur_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'ren_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'stableswap_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'stmatic_wmatic_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'twocrypto_call_coins'), 'arg0'),
    (source('curvefi_polygon', 'atricrypto_call_coins'), 'i'),
    (source('curvefi_polygon', 'atricrypto2_call_coins'), 'i'),
    (source('curvefi_polygon', 'atricrypto3_call_coins'), 'i'),
    (source('curvefi_polygon', 'vyper_contract_call_coins'), 'i')
] %}
{% set deploy_calls = [
    source('curvefi_polygon', 'stableswapfactory_call_deploy_plain_pool')
] %}
{% set metapool_calls = [
    source('curvefi_polygon', 'stableswapfactory_call_deploy_metapool')
] %}
{% set deploy_events = [
    source('curvefi_polygon', 'curvetwocryptofactory_evt_twocryptopooldeployed'),
    source('curvefi_polygon', 'curvel2tricryptofactory_evt_tricryptopooldeployed'),
    source('curvefi_polygon', 'stableswapfactory_evt_tricryptopooldeployed')
] %}

{{ curve_compatible_pools(
    coins_calls = coins_calls
    , deploy_calls = deploy_calls
    , metapool_calls = metapool_calls
    , deploy_events = deploy_events
) }}
