{{ config(
    schema = 'curve_arbitrum'
    , alias = 'pools'
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['pool', 'coin_type', 'coin_index']
    , post_hook = '{{ hide_spells() }}'
    )
}}

{# Coin registry for Curve pools on arbitrum: one row per (pool, coin_type, coin index).
   Feeds curve_arbitrum_base_trades, which reads TokenExchange logs and maps
   sold_id / bought_id to token addresses through this table. #}

{% set coins_calls = [
    (source('curve_arbitrum', 'trigemach_call_coins'), 'arg0'),
    (source('curve_fi_arbitrum', 'ethplus_weth_curve_pool_call_coins'), 'arg0'),
    (source('curve_fi_arbitrum', 'eusd_crvusd_curvestableswapng_call_coins'), 'arg0'),
    (source('curve_fi_arbitrum', 'eusd_usdc_curvestableswapng_call_coins'), 'arg0'),
    (source('curve_fi_arbitrum', 'knox_eusd_curvepool_call_coins'), 'arg0'),
    (source('curve_fi_arbitrum', 'knox_rgusd_curvestableswapng_call_coins'), 'arg0'),
    (source('curve_fi_arbitrum', 'rgusd_usdc_curvestableswapng_call_coins'), 'arg0'),
    (source('curve_fi_arbitrum', 'trirsr_curve_pool_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', '2btcng_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'crv_asdcrv_vsdcrv_pool_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'curvebobr_pool_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'curvestableswapng_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'curvetricryptooptimizedweth_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'curvetwocryptooptimized_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'stableswap2emaoracle_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'vst_frax_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'vyper_contract_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'vyper_contract_frax_usdc_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'vyper_contract_mim_usdt_usdc_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'wsteth_swap_call_coins'), 'arg0'),
    (source('curvefi_arbitrum', 'tricrypto_call_coins'), 'i'),
    (source('curvefi_arbitrum', 'vyper_contract_2crv_eurs_call_coins'), 'i')
] %}
{% set deploy_calls = [
    source('curvefi_arbitrum', 'curvestableswapfactoryng_call_deploy_plain_pool'),
    source('curvefi_arbitrum', 'stableswap_factory_call_deploy_plain_pool')
] %}
{% set metapool_calls = [
    source('curvefi_arbitrum', 'curvestableswapfactoryng_call_deploy_metapool'),
    source('curvefi_arbitrum', 'stableswap_factory_call_deploy_metapool')
] %}
{% set deploy_events = [
    source('curvefi_arbitrum', 'curvetwocryptofactory_evt_twocryptopooldeployed'),
    source('curvefi_arbitrum', 'curvel2tricryptofactory_evt_tricryptopooldeployed')
] %}

{{ curve_compatible_pools(
    coins_calls = coins_calls
    , deploy_calls = deploy_calls
    , metapool_calls = metapool_calls
    , deploy_events = deploy_events
) }}
