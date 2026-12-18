{{
  config(
        schema = 'escapehub_solana',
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

-- Escape Curve, EscapeHub's bonding curve: buy, sell and create_staged_and_buy.
-- Amounts are read from the program's TradeEvent, an Anchor event-CPI emitted after each trade.
-- Within one transaction and outer instruction, the n-th trade instruction is paired with the n-th TradeEvent,
-- so each row keeps the trade instruction's own indexes and its curve and vault accounts.
-- The curve holds SOL natively and fees are split through escape_fee, so token transfers are not used.

{% set project_start_date = '2026-11-14' %}
{% set escape_curve = 'EscapeCu75SSPg24kyh7R6NvwgMUT8QEpCLY6kKHYCeD' %}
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
    WHERE executing_account = '{{ escape_curve }}'
        AND executing_account_prefix = 'Es'
        AND tx_success = true
        AND (
            -- trade instructions
            (executing_account = '{{ escape_curve }}' AND bytearray_substring(data, 1, 8) IN (
                  0x66063d1201daebea  -- buy
                , 0x33e685a4017f83ad  -- sell
                , 0xc3d325934ad1ffe1  -- create_staged_and_buy
            ))
            -- TradeEvent: event-CPI tag + event discriminator, 129 bytes
            OR (executing_account = '{{ escape_curve }}' AND is_inner = true
                AND bytearray_substring(data, 1, 16) = 0xe445a52e51cb9a1dbddb7fd34ee661ee
                AND bytearray_length(data) = 129)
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
        -- bonding curve and vault accounts (account_arguments is 1-indexed, order as in the IDL)
        , CASE
            WHEN bytearray_substring(data, 1, 8) = 0xc3d325934ad1ffe1 THEN account_arguments[4]           -- staged: bonding_curve
            ELSE account_arguments[2]                                                                     -- buy/sell: bonding_curve
          END AS pool_id
        , CASE
            WHEN bytearray_substring(data, 1, 8) = 0xc3d325934ad1ffe1 THEN account_arguments[5]           -- staged: curve_vault (SOL)
            ELSE account_arguments[3]                                                                     -- buy/sell: curve_vault (SOL)
          END AS vault_1
        , CASE
            WHEN bytearray_substring(data, 1, 8) = 0xc3d325934ad1ffe1 THEN account_arguments[6]           -- staged: token_vault
            ELSE account_arguments[4]                                                                     -- buy/sell: token_vault
          END AS vault_2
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

, curve_trades AS (
    -- TradeEvent: mint[17..48] trader[49..80] is_buy[81] sol_amount[82..89] token_amount[90..97] fee[98..105]
    SELECT
          ti.*
        , to_base58(bytearray_substring(ev.data, 17, 32)) AS base_mint
        , to_base58(bytearray_substring(ev.data, 49, 32)) AS trader
        , bytearray_substring(ev.data, 81, 1) = 0x01 AS is_buy
        , bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 82, 8))) AS sol_amount
        , bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 90, 8))) AS token_amount
        , bytearray_to_uint256(bytearray_reverse(bytearray_substring(ev.data, 98, 8))) AS fee_amount
    FROM trade_instructions ti
    INNER JOIN trade_events ev
        ON  ev.block_slot = ti.block_slot
        AND ev.tx_id = ti.tx_id
        AND ev.outer_instruction_index = ti.outer_instruction_index
        AND ev.executing_account = ti.executing_account
        AND ev.trade_rank = ti.trade_rank
        AND ev.event_inner_instruction_index > ti.inner_instruction_index
    WHERE ti.executing_account = '{{ escape_curve }}'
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
        -- sol_amount excludes the fee: a buy sells sol_amount + fee, a sell buys sol_amount
        , CASE WHEN is_buy THEN token_amount ELSE sol_amount END AS token_bought_amount_raw
        , CASE WHEN is_buy THEN sol_amount + fee_amount ELSE token_amount END AS token_sold_amount_raw
        , CAST(fee_amount AS DOUBLE) / NULLIF(CAST(sol_amount + fee_amount AS DOUBLE), 0) AS fee_tier
        -- vault_1 = curve_vault (native SOL), vault_2 = token_vault (Token-2022 ATA of the curve)
        , CASE WHEN is_buy THEN vault_2 ELSE vault_1 END AS token_bought_vault
        , CASE WHEN is_buy THEN vault_1 ELSE vault_2 END AS token_sold_vault
        , pool_id AS project_program_id
        , '{{ escape_curve }}' AS project_main_id
        , trader AS trader_id
        , tx_id
        , outer_instruction_index
        , inner_instruction_index
        , tx_index
    FROM curve_trades
)

SELECT
      'solana' AS blockchain
    , 'escapehub' AS project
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
