{{ config(
    schema = 'dex_arbitrum'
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
    ref('aero_arbitrum_base_trades')
    , ref('uniswap_v4_arbitrum_base_trades')
    , ref('uniswap_v3_arbitrum_base_trades')
    , ref('uniswap_v2_arbitrum_base_trades')
    , ref('camelot_v2_arbitrum_base_trades')
    , ref('camelot_v3_arbitrum_base_trades')
    , ref('airswap_arbitrum_base_trades')
    , ref('sushiswap_v1_arbitrum_base_trades')
    , ref('sushiswap_v2_arbitrum_base_trades')
    , ref('arbswap_arbitrum_base_trades')
    , ref('trader_joe_v2_arbitrum_base_trades')
    , ref('trader_joe_v2_1_arbitrum_base_trades')
    , ref('trader_joe_v2_2_arbitrum_base_trades')
    , ref('pancakeswap_v2_arbitrum_base_trades')
    , ref('pancakeswap_v3_arbitrum_base_trades')
    , ref('balancer_v2_arbitrum_base_trades')
    , ref('balancer_v3_arbitrum_base_trades')
    , ref('dodo_arbitrum_base_trades')
    , ref('gmx_arbitrum_base_trades')
    , ref('integral_arbitrum_base_trades')
    , ref('kyberswap_arbitrum_base_trades')
    , ref('clipper_arbitrum_base_trades')
    , ref('ramses_arbitrum_base_trades')
    , ref('xchange_arbitrum_base_trades')
    , ref('fraxswap_arbitrum_base_trades')
    , ref('chronos_arbitrum_base_trades')
    , ref('zyberswap_arbitrum_base_trades')
    , ref('solidlizard_arbitrum_base_trades')
    , ref('rubicon_arbitrum_base_trades')
    , ref('apeswap_arbitrum_base_trades')
    , ref('oasisswap_arbitrum_base_trades')
    , ref('smardex_arbitrum_base_trades')
    , ref('swaap_v2_arbitrum_base_trades')
    , ref('woofi_arbitrum_base_trades')
    , ref('zigzag_arbitrum_base_trades')
    , ref('gridex_arbitrum_base_trades')
    , ref('sterling_finance_arbitrum_base_trades')
    , ref('sharkyswap_arbitrum_base_trades')
    , ref('auragi_arbitrum_base_trades')
    , ref('wombat_exchange_arbitrum_base_trades')
    , ref('solidly_v3_arbitrum_base_trades')
    , ref('dackieswap_v3_arbitrum_base_trades')
    , ref('dackieswap_v2_arbitrum_base_trades')
    , ref('maverick_v2_arbitrum_base_trades')
    , ref('valantis_hot_arbitrum_base_trades')
    , ref('spartadex_arbitrum_base_trades')
    , ref('akronswap_arbitrum_base_trades')
    , ref('mindgames_arbitrum_base_trades')
    , ref('fluid_v1_arbitrum_base_trades')
    , ref('elk_finance_arbitrum_base_trades')
    , ref('gammaswap_arbitrum_base_trades')
    , ref('native_arbitrum_base_trades')
    , ref('eulerswap_arbitrum_base_trades')
    , ref('zeroex_arbitrum_base_trades')
    , ref('zeroex_settler_arbitrum_base_trades')
    , ref('metric_arbitrum_base_trades')
    , ref('curve_arbitrum_base_trades')
] %}

{{ dex_base_trades_macro(
    blockchain = 'arbitrum',
    base_models = base_models
) }}
