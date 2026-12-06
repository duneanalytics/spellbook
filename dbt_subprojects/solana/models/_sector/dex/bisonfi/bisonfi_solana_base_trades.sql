{# TEMP: 7-day CI window (extended back to the fixture date where one exists). Revert before merge. #}
{% set temp_ci_start = [(run_started_at.date() - modules.datetime.timedelta(days=7)).isoformat(), '2026-11-22'] | min if target.name == 'ci' else none %}
{{
  config(
    schema = 'bisonfi_solana'
    , alias = 'base_trades'
    , partition_by = ['block_month']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , unique_key = ['block_month', 'block_date', 'surrogate_key']
  )
}}

-- ci-stamp: 1 (rebuild in CI so the seed test sees 0x13 swaps from staging)

{{ solana_amm_base_trades(
    project = 'bisonfi'
    , project_main_id = 'BiSoNHVpsVZW2F7rx2eQ59yQwKxzU5NvBcmKshCSUypi'
    , project_start_date = temp_ci_start or '2025-11-05'
    , stg_raw_swaps_model = ref('bisonfi_solana_stg_raw_swaps')
    , token_bought_offset = 2
    , token_sold_offset = 1
) }}
