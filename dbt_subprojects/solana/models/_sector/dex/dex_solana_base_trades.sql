{#- Backfill: pass dex_solana_backfill_start and _end (half-open, 'YYYY-MM-DD') to read and merge only that
    range, and optionally dex_solana_backfill_projects to read only those projects. dex_solana_trades reads the
    same vars, so select both models in one run. Without the vars, the normal incremental lookback applies. -#}
{% set bf_start = var('dex_solana_backfill_start', none) %}
{% set bf_end = var('dex_solana_backfill_end', none) %}
{% set bf_projects = var('dex_solana_backfill_projects', []) %}
{% if (bf_start is none) != (bf_end is none) %}
  {{ exceptions.raise_compiler_error('Set both dex_solana_backfill_start and dex_solana_backfill_end, or neither') }}
{% endif %}

{{
  config(
        schema = 'dex_solana',
        alias = 'base_trades',
        materialized = 'incremental',
        file_format = 'delta',
        incremental_strategy = 'merge',
        partition_by = ['block_month'],
        incremental_predicates = [
          "DBT_INTERNAL_DEST.block_month >= date_trunc('month', date '" ~ bf_start ~ "') AND DBT_INTERNAL_DEST.block_month < date '" ~ bf_end ~ "'"
          ~ " AND DBT_INTERNAL_DEST.block_time >= timestamp '" ~ bf_start ~ "' AND DBT_INTERNAL_DEST.block_time < timestamp '" ~ bf_end ~ "'"
          if bf_start else incremental_predicate('DBT_INTERNAL_DEST.block_time')
        ],
        unique_key = ['tx_id', 'outer_instruction_index', 'inner_instruction_index', 'tx_index','block_month']
  )
}}

{% set solana_dexes = [ 
      ref('raydium_version_clmm_base_trades')
      , ref('raydium_v4_base_trades')
      , ref('raydium_v5_base_trades')
      , ref('raydium_launchlab_version_1_base_trades')
      , ref('orca_whirlpool_version_v1_base_trades')
      , ref('orca_whirlpool_version_v2_base_trades')
      , ref('phoenix_version_1_base_trades')
      , ref('lifinity_version_v1_base_trades')
      , ref('lifinity_version_v2_base_trades')
      , ref('meteora_version_amm_base_trades')
      , ref('meteora_version_dlmm_base_trades')
      , ref('meteora_version_cpamm_base_trades')
      , ref('meteora_v4_solana_base_trades')
      , ref('goosefx_version_ssl_base_trades')
      , ref('pumpdotfun_version_1_base_trades')
      , ref('pumpswap_version_1_base_trades')
      , ref('pancakeswap_version_v3_base_trades') 
      , ref('stabble_version_1_base_trades')
      , ref('solfi_version_1_base_trades') 
      , ref('zerofi_solana_base_trades')
      , ref('humidifi_solana_base_trades')  
      , ref('tessera_solana_base_trades')
      , ref('goonfi_solana_base_trades')
      , ref('obric_solana_base_trades')
      , ref('aquifer_solana_base_trades')
      , ref('aquifer_v2_solana_base_trades')
      , ref('alphaq_solana_base_trades')
      , ref('bisonfi_solana_base_trades')
      , ref('goonfi_v2_solana_base_trades')
      , ref('solfi_v2_solana_base_trades')
      , ref('whalestreet_solana_base_trades')
      , ref('manifest_solana_base_trades')
      , ref('byreal_solana_base_trades')
      , ref('scorch_solana_base_trades')
      , ref('jupiterz_solana_base_trades')
      , ref('jupiter_lend_solana_base_trades')
      , ref('quantum_solana_base_trades')
      , ref('deriverse_solana_base_trades')
      , ref('escapehub_solana_base_trades')
      , ref('escapeswap_solana_base_trades')
      ]
%}

/*
intentionally excluded:
    , ref('sanctum_router_base_trades')
*/

{% for dex in solana_dexes %}
SELECT
      blockchain
      , project
      , version
      , version_name
      , CAST(date_trunc('month', block_time) AS DATE) as block_month
      , CAST(date_trunc('day', block_time) AS DATE) as block_date
      , block_time
      , block_slot
      , trade_source
      , token_bought_amount_raw
      , token_sold_amount_raw
      {% if dex == ref('phoenix_v1_base_trades') %}
      , token_bought_decimal_project_specific
      , token_sold_decimal_project_specific
      {% else %}
      , CAST(NULL AS BIGINT) as token_bought_decimal_project_specific
      , CAST(NULL AS BIGINT) as token_sold_decimal_project_specific
      {% endif %}
      , fee_tier
      , token_bought_mint_address
      , token_sold_mint_address
      , token_bought_vault
      , token_sold_vault
      , project_program_id
      , project_main_id
      , trader_id
      , tx_id
      , outer_instruction_index
      , inner_instruction_index
      , tx_index
FROM
      {{ dex }}
WHERE
      1=1
      {% if bf_start -%}
      AND block_time >= timestamp '{{ bf_start }}' AND block_time < timestamp '{{ bf_end }}'
      {% if bf_projects -%}
      AND project IN ('{{ bf_projects | join("', '") }}')
      {% endif -%}
      {% elif is_incremental() -%}
      AND {{incremental_predicate('block_time')}}
      {% elif target.name == 'ci' -%}
      AND block_time >= NOW() - INTERVAL '7' DAY -- TEMP: 7-day CI window, revert before merge
      {% endif -%}
{% if not loop.last -%}
UNION ALL
{% endif -%}
{% endfor %}