{# TEMP: 7-day CI window (extended back to the fixture date where one exists). Revert before merge. #}
{% set temp_ci_start = [(run_started_at.date() - modules.datetime.timedelta(days=7)).isoformat(), '2026-11-20'] | min if target.name == 'ci' else none %}
{{
  config(
    schema = 'quantum_solana'
    , alias = 'base_trades'
    , partition_by = ['block_month']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , unique_key = ['block_month', 'block_date', 'surrogate_key']
  )
}}

{{ solana_amm_base_trades(
    project = 'quantum'
    , project_main_id = 'QuaNtZsgYRe5Z9Bk4LZ4cTD9tbkVoyCNf1R2BN9bBDv'
    , project_start_date = temp_ci_start or '2026-01-28'
    , stg_raw_swaps_model = ref('quantum_solana_stg_raw_swaps')
    , token_bought_offset = 2
    , token_sold_offset = 1
) }}
