{# TEMP: 7-day CI window (extended back to the fixture date where one exists). Revert before merge. #}
{% set temp_ci_start = [(run_started_at.date() - modules.datetime.timedelta(days=7)).isoformat(), '2026-11-28'] | min if target.name == 'ci' else none %}
{{
  config(
    schema = 'deriverse_solana'
    , alias = 'base_trades'
    , partition_by = ['block_month']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , unique_key = ['block_month', 'block_date', 'surrogate_key']
  )
}}

-- The second data byte sets the swap direction: 0x00 transfers the sold token first, 0x01 transfers the bought token first.
SELECT * FROM (
{{ solana_amm_base_trades(
    project = 'deriverse'
    , project_main_id = 'DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD'
    , project_start_date = temp_ci_start or '2025-12-17'
    , stg_raw_swaps_model = ref('deriverse_solana_stg_raw_swaps_a_to_b')
    , token_bought_offset = 2
    , token_sold_offset = 1
) }}
)

UNION ALL

SELECT * FROM (
{{ solana_amm_base_trades(
    project = 'deriverse'
    , project_main_id = 'DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD'
    , project_start_date = temp_ci_start or '2025-12-17'
    , stg_raw_swaps_model = ref('deriverse_solana_stg_raw_swaps_b_to_a')
    , token_bought_offset = 1
    , token_sold_offset = 2
) }}
)
