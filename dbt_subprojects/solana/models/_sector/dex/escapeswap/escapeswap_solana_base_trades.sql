{{
  config(
        schema = 'escapeswap_solana',
        alias = 'base_trades',
        partition_by = ['block_month'],
        materialized = 'incremental',
        file_format = 'delta',
        incremental_strategy = 'merge',
        incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
        unique_key = ['tx_id', 'outer_instruction_index', 'inner_instruction_index', 'tx_index', 'block_month'],
        pre_hook = '{{ enforce_join_distribution("PARTITIONED") }}'
  )
}}

-- EscapeSwap, the constant-product AMM EscapeHub coins graduate into: swap_base_input and swap_base_output.
-- Amounts are read from the program's EscapeSwapSwapEvent, an Anchor event-CPI emitted after each swap.
-- Within one transaction and outer instruction, the n-th swap instruction is paired with the n-th swap event,
-- so each row keeps the swap instruction's own indexes and its pool and vault accounts.
-- trader_id is the event's swapper: the trader the calling program names, if it passes one, otherwise the payer.

{% set project_start_date = '2026-11-14' %}
{% set escape_swap = 'EscapeSwCMQocQoabyGaXDyN1BmhCR6orUV7kmxFRmY' %}
{% set wsol_mint = 'So11111111111111111111111111111111111111112' %}

WITH program_calls AS (
    SELECT
          block_slot
        , block_time
        , block_date
        , tx_id
        , tx_index
        , outer_instruction_index
        , COALESCE(inner_instruction_index, 0) AS inner_instruction_index
        , is_inner
        , outer_executing_account
        , executing_account
        , account_arguments
        , data
    FROM {{ source('solana', 'instruction_calls') }}
    WHERE executing_account = '{{ escape_swap }}'
        AND executing_account_prefix = 'Es'
        AND tx_success = true
        AND (
            -- swap instructions (initialize_canonical_pool, the graduation liquidity move, is not a trade)
            (executing_account = '{{ escape_swap }}' AND bytearray_substring(data, 1, 8) IN (
                  0x8fbe5adac41e33de  -- swap_base_input
                , 0x37d96256a34ab4ad  -- swap_base_output
            ))
            -- EscapeSwapSwapEvent: event-CPI tag + event discriminator, 242 bytes
            OR (executing_account = '{{ escape_swap }}' AND is_inner = true
                AND bytearray_substring(data, 1, 16) = 0xe445a52e51cb9a1deac10367dc1dbe72
                AND bytearray_length(data) = 242)
        )
        {% if is_incremental() -%}
        AND {{ incremental_predicate('block_time') }}
        {% else -%}
        AND block_time >= TIMESTAMP '{{ project_start_date }}'
        {% endif -%}
)

, trade_instructions AS (
    SELECT
          block_slot
        , block_time
        , block_date
        , tx_id
        , tx_index
        , outer_instruction_index
        , inner_instruction_index
        , executing_account
        , CASE WHEN is_inner = false THEN 'direct' ELSE outer_executing_account END AS trade_source
        -- pool and vault accounts (account_arguments is 1-indexed, order as in the IDL)
        , account_arguments[5] AS pool_id                                                               -- pool_state
        , account_arguments[8] AS vault_1                                                               -- input_vault
        , account_arguments[9] AS vault_2                                                               -- output_vault
        , ROW_NUMBER() OVER (
            PARTITION BY block_slot, tx_id, outer_instruction_index, executing_account
            ORDER BY inner_instruction_index
          ) AS trade_rank
    FROM program_calls
    WHERE bytearray_substring(data, 1, 8) <> 0xe445a52e51cb9a1d
)

, trade_events AS (
    SELECT
          block_slot
        , tx_id
        , outer_instruction_index
        , inner_instruction_index AS event_inner_instruction_index
        , executing_account
        , data
        , ROW_NUMBER() OVER (
            PARTITION BY block_slot, tx_id, outer_instruction_index, executing_account
            ORDER BY inner_instruction_index
          ) AS trade_rank
    FROM program_calls
    WHERE bytearray_substring(data, 1, 8) = 0xe445a52e51cb9a1d
)

, swap_trades AS (
    -- EscapeSwapSwapEvent: pool[17..48] swapper[49..80] base_mint[81..112] is_buy[113]
    --   amount_in[114..121] amount_out[122..129] gross_quote[130..137]
    --   protocol_fee[138..145] creator_fee[146..153] lp_fee[154..161]
    SELECT
          ti.*
        , to_base58(bytearray_substring(ev.data, 81, 32)) AS base_mint
        , to_base58(bytearray_substring(ev.data, 49, 32)) AS trader
        , bytearray_substring(ev.data, 113, 1) = 0x01 AS is_buy
        , bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 114, 8))) AS amount_in
        , bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 122, 8))) AS amount_out
        , bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 130, 8))) AS gross_quote
        , bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 138, 8)))
          + bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 146, 8)))
          + bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 154, 8))) AS fee_quote
    FROM trade_instructions ti
    INNER JOIN trade_events ev
        ON  ev.block_slot = ti.block_slot
        AND ev.tx_id = ti.tx_id
        AND ev.outer_instruction_index = ti.outer_instruction_index
        AND ev.executing_account = ti.executing_account
        AND ev.trade_rank = ti.trade_rank
        AND ev.event_inner_instruction_index > ti.inner_instruction_index
    WHERE ti.executing_account = '{{ escape_swap }}'
)

, trades AS (
    SELECT
          1 AS version
        , '1' AS version_name
        , block_slot
        , block_time
        , trade_source
        , CASE WHEN is_buy THEN base_mint ELSE '{{ wsol_mint }}' END AS token_bought_mint_address
        , CASE WHEN is_buy THEN '{{ wsol_mint }}' ELSE base_mint END AS token_sold_mint_address
        -- amount_in includes the fees on a buy; amount_out is after the fees on a sell
        , amount_out AS token_bought_amount_raw
        , amount_in AS token_sold_amount_raw
        , CAST(fee_quote AS DOUBLE) / NULLIF(CAST(gross_quote AS DOUBLE), 0) AS fee_tier
        -- vault_1 = input_vault, vault_2 = output_vault
        , vault_2 AS token_bought_vault
        , vault_1 AS token_sold_vault
        , pool_id AS project_program_id
        , '{{ escape_swap }}' AS project_main_id
        , trader AS trader_id
        , tx_id
        , outer_instruction_index
        , inner_instruction_index
        , tx_index
    FROM swap_trades
)

SELECT
      'solana' AS blockchain
    , 'escapeswap' AS project
    , version
    , version_name
    , CAST(date_trunc('month', block_time) AS DATE) AS block_month
    , CAST(date_trunc('day', block_time) AS DATE) AS block_date
    , block_time
    , block_slot
    , trade_source
    , token_bought_amount_raw
    , token_sold_amount_raw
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
FROM trades
