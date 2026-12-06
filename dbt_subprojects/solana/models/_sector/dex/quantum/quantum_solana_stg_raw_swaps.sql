{# TEMP: 7-day CI window (extended back to the fixture date where one exists). Revert before merge. #}
{% set temp_ci_start = [(run_started_at.date() - modules.datetime.timedelta(days=7)).isoformat(), '2026-11-20'] | min if target.name == 'ci' else none %}
{{
  config(
    schema = 'quantum_solana'
    , alias = 'stg_raw_swaps'
    , partition_by = ['block_month']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , unique_key = ['block_month', 'block_date', 'surrogate_key']
  )
}}

{{ solana_amm_stg_raw_swaps(
    program_id = 'QuaNtZsgYRe5Z9Bk4LZ4cTD9tbkVoyCNf1R2BN9bBDv'
    , discriminator_filter = "BYTEARRAY_SUBSTRING(data, 1, 1) = 0x07 AND cardinality(account_arguments) >= 10"
    , project_start_date = temp_ci_start or '2026-01-28'
    , pool_id_expression = "account_arguments[4]"
) }}
