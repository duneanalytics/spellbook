{{
  config(
    schema = 'xmm_solana'
    , alias = 'stg_raw_swaps'
    , partition_by = ['block_month']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , unique_key = ['block_month', 'block_date', 'surrogate_key']
  )
}}

{% set program_id = 'xmm9LkUX7yWLoMNEpeGwxtVF8BZjJsNUih5bqx1in1Z' %}
{% set project_start_date = '2026-11-01' %}

-- One row per fill.
-- Instruction tag (data byte 1): 0x06 swap (concentrated liquidity), 0x2e swap_base_input (posted price),
-- 0x2f swap_batch (K posted-price fills in one instruction, K = data byte 2).
-- Every fill makes two plain SPL Transfer CPIs, input then output, so fill i of a call at inner index n
-- has its transfers at n + 2i + 1 (sold) and n + 2i + 2 (bought). Keying fill i at n + 2i lets
-- solana_amm_base_trades join them at its default offsets.
WITH calls AS (
    SELECT
          block_slot
        , CAST(date_trunc('month', block_date) AS DATE) AS block_month
        , block_date
        , block_time
        , COALESCE(inner_instruction_index, 0) AS call_inner_instruction_index
        , outer_instruction_index
        , outer_executing_account
        , is_inner
        , tx_id
        , tx_signer
        , tx_index
        , CASE
            WHEN BYTEARRAY_SUBSTRING(data, 1, 1) = 0x06 THEN account_arguments[3]
            ELSE account_arguments[2]
          END AS pool_id
        , CASE
            WHEN BYTEARRAY_SUBSTRING(data, 1, 1) = 0x2f THEN CAST(bytearray_to_uint256(BYTEARRAY_SUBSTRING(data, 2, 1)) AS INTEGER)
            ELSE 1
          END AS fills
    FROM {{ source('solana', 'instruction_calls') }}
    WHERE 1=1
        AND executing_account_prefix = '{{ program_id[:2] }}'
        AND executing_account = '{{ program_id }}'
        AND tx_success = true
        AND BYTEARRAY_SUBSTRING(data, 1, 1) IN (0x06, 0x2e, 0x2f)
        {% if is_incremental() -%}
        AND {{ incremental_predicate('block_date') }}
        {% else -%}
        AND block_date >= DATE '{{ project_start_date }}'
        {% endif -%}
)

SELECT
      c.block_slot
    , c.block_month
    , c.block_date
    , c.block_time
    , CAST(c.call_inner_instruction_index + 2 * l.leg AS INTEGER) AS inner_instruction_index
    , c.outer_instruction_index
    , c.outer_executing_account
    , c.is_inner
    , c.tx_id
    , c.tx_signer
    , c.tx_index
    , c.pool_id
    , {{ solana_instruction_key(
          'c.block_slot'
        , 'c.tx_index'
        , 'c.outer_instruction_index'
        , 'c.call_inner_instruction_index + 2 * l.leg'
      ) }} AS surrogate_key
FROM calls c
CROSS JOIN UNNEST(sequence(0, c.fills - 1)) AS l(leg)
