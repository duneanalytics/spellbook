{{
  config(
        schema = 'floor_solana',
        alias = 'launches',
        materialized = 'incremental',
        file_format = 'delta',
        incremental_strategy = 'merge',
        incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
        unique_key = ['launch']
  )
}}

{% set project_start_date = var('floor_solana_start_date', '2026-11-01') %}
{# gen:begin: generated from the program's event layouts; do not edit by hand #}
{% set floor_program = 'GUhcaRccPyjdXtXmRWWopvsERfTEweqSS1Sa1FsFLooR' %}
{% set floor_program_prefix = 'GU' %}
{% set floor_event_authority = '7Sqf5uRUvQbS6eLzC52p1EoeQvA6oMJXWTCYcp89NjVw' %}
{% set floor_trade_len = 356 %}
{% set floor_launch_len = 337 %}
{% set floor_trade_x = {'launch': "to_base58(bytearray_substring(data, 17, 32))", 'trader': "to_base58(bytearray_substring(data, 49, 32))", 'is_buy': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 81, 1)))", 'quote_gross': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 82, 8)))", 'quote_net': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 90, 8)))", 'refund': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 98, 8)))", 'tokens': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 106, 8)))", 'fees_0': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 114, 8)))", 'fees_1': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 122, 8)))", 'fees_2': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 130, 8)))", 'fees_3': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 138, 8)))", 'fees_4': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 146, 8)))", 'kind': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 276, 1)))", 'recipient': "to_base58(bytearray_substring(data, 285, 32))"} %}
{% set floor_launch_x = {'launch': "to_base58(bytearray_substring(data, 17, 32))", 'mint': "to_base58(bytearray_substring(data, 49, 32))", 'quote_mint': "to_base58(bytearray_substring(data, 81, 32))", 'creator': "to_base58(bytearray_substring(data, 113, 32))", 'listed': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 296, 1)))"} %}
{# gen:end #}
{# One launch is one LaunchCreatedV2 event (create_launch and both genesis opens emit it). The mint, quote mint, creator and
   `listed` come from the event; the two vaults from the creating instruction's accounts, found by its launch account. #}
WITH created AS (
    SELECT
        block_time
        , block_slot
        , tx_id
        , {{ floor_launch_x['launch'] }} AS launch
        , {{ floor_launch_x['mint'] }} AS token_mint_address
        , {{ floor_launch_x['quote_mint'] }} AS quote_mint_address
        , {{ floor_launch_x['creator'] }} AS creator
        , {{ floor_launch_x['listed'] }} = 1 AS listed
    FROM {{ source('solana', 'instruction_calls') }}
    WHERE executing_account = '{{ floor_program }}'
        AND executing_account_prefix = '{{ floor_program_prefix }}'
        -- gen:launch_tag begin
        AND bytearray_substring(data, 1, 16) = 0xe445a52e51cb9a1d4c0e9eb9ef6b568e
    -- gen:launch_tag end
        AND length(data) = {{ floor_launch_len }}
        AND inner_instruction_index IS NOT NULL
        AND account_arguments[1] = '{{ floor_event_authority }}'
        AND tx_success = true
        {% if is_incremental() -%}
        AND {{ incremental_predicate('block_time') }}
        {% else -%}
        AND block_time >= TIMESTAMP '{{ project_start_date }}'
        {% endif -%}
)

, opens AS (
    -- the creating instruction: its accounts name the launch and the two vaults (positions from the Accounts structs)
    SELECT
        tx_id
    -- gen:open_cols begin
    , CASE
        WHEN bytearray_substring(data, 1, 8) = 0xefdfff8627797f3e THEN account_arguments[7]
        WHEN bytearray_substring(data, 1, 8) = 0xf79a67b552f64576 THEN account_arguments[10]
        WHEN bytearray_substring(data, 1, 8) = 0x89fd637b5b4903de THEN account_arguments[8]
    END AS launch
    , CASE
        WHEN bytearray_substring(data, 1, 8) = 0xefdfff8627797f3e THEN account_arguments[8]
        WHEN bytearray_substring(data, 1, 8) = 0xf79a67b552f64576 THEN account_arguments[11]
        WHEN bytearray_substring(data, 1, 8) = 0x89fd637b5b4903de THEN account_arguments[9]
    END AS token_vault
    , CASE
        WHEN bytearray_substring(data, 1, 8) = 0xefdfff8627797f3e THEN account_arguments[9]
        WHEN bytearray_substring(data, 1, 8) = 0xf79a67b552f64576 THEN account_arguments[12]
        WHEN bytearray_substring(data, 1, 8) = 0x89fd637b5b4903de THEN account_arguments[10]
    END AS quote_vault
    -- gen:open_cols end
    FROM {{ source('solana', 'instruction_calls') }}
    WHERE executing_account = '{{ floor_program }}'
        AND executing_account_prefix = '{{ floor_program_prefix }}'
        AND tx_success = true
        -- gen:open_disc begin
        AND bytearray_substring(data, 1, 8) IN (0xefdfff8627797f3e, 0xf79a67b552f64576, 0x89fd637b5b4903de)
    -- gen:open_disc end
        {% if is_incremental() -%}
        AND {{ incremental_predicate('block_time') }}
        {% else -%}
        AND block_time >= TIMESTAMP '{{ project_start_date }}'
        {% endif -%}
)

SELECT
    c.block_time
    , CAST(date_trunc('month', c.block_time) AS DATE) AS block_month
    , c.block_slot
    , c.tx_id
    , c.launch
    , c.token_mint_address
    , c.quote_mint_address
    , c.creator
    , c.listed
    , o.token_vault
    , o.quote_vault
FROM created c
INNER JOIN opens o ON o.tx_id = c.tx_id AND o.launch = c.launch
