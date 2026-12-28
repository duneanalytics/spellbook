{{ config(
    schema = 'dex_robinhood'
    , alias = 'base_trades'
    , partition_by = ['block_month']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['blockchain', 'project', 'version', 'tx_hash', 'evt_index']
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

{% set base_models = [
    ref('aero_robinhood_base_trades')
    , ref('uniswap_v2_robinhood_base_trades')
    , ref('uniswap_v3_robinhood_base_trades')
    , ref('uniswap_v4_robinhood_base_trades')
    , ref('ekubo_v3_robinhood_base_trades')
    , ref('ramsesxyz_legacy_robinhood_base_trades')
    , ref('ramsesxyz_cl_robinhood_base_trades')
    , ref('ramsesxyz_dlmm_robinhood_base_trades')
    , ref('swaphood_v2_robinhood_base_trades')
    , ref('swaphood_v3_robinhood_base_trades')
    , ref('pancakeswap_v2_robinhood_base_trades')
    , ref('pancakeswap_v3_robinhood_base_trades')
    , ref('sheriff_v2_robinhood_base_trades')
    , ref('sheriff_v4_robinhood_base_trades')
    , ref('sushiswap_v2_robinhood_base_trades')
    , ref('sushiswap_v3_robinhood_base_trades')
    , ref('robinswap_v3_robinhood_base_trades')
    , ref('catnip_v1_robinhood_base_trades')
    , ref('uponrh_v3_robinhood_base_trades')
    , ref('gigadex_v2_robinhood_base_trades')
    , ref('gigadex_v3_robinhood_base_trades')
    , ref('metric_robinhood_base_trades')
    , ref('curve_robinhood_base_trades')
    , ref('openlimitorder_robinhood_base_trades')
] %}

{{ dex_base_trades_macro(
    blockchain = 'robinhood',
    base_models = base_models
) }}
