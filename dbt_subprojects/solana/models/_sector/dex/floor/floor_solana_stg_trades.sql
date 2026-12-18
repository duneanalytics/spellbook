{{
  config(
        schema = 'floor_solana',
        alias = 'stg_trades',
        partition_by = ['block_month'],
        materialized = 'incremental',
        file_format = 'delta',
        incremental_strategy = 'merge',
        incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
        unique_key = ['tx_id', 'outer_instruction_index', 'inner_instruction_index', 'tx_index', 'block_month']
  )
}}

{# the program's first day; a var so local test runs can move it #}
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
{# One FLOOR trade is the program's own event, an Anchor event-CPI: an inner instruction to the program with data =
   e445a52e51cb9a1d (event tag) + 1c323d791c4ec606 (TradeV2) + the 340-byte Borsh body. Decoded from the event, never from
   the token transfers: their count varies with the trade (fees, referrals, the hook). All fields are little-endian. #}
SELECT
    block_time
    , CAST(date_trunc('month', block_time) AS DATE) AS block_month
    , block_slot
    , tx_id
    , tx_index
    , outer_instruction_index
    , inner_instruction_index
    , outer_executing_account
    , tx_signer
    , {{ floor_trade_x['launch'] }} AS launch
    , {{ floor_trade_x['trader'] }} AS trader
    , {{ floor_trade_x['is_buy'] }} = 1 AS is_buy
    , {{ floor_trade_x['quote_gross'] }} AS quote_gross
    , {{ floor_trade_x['quote_net'] }} AS quote_net
    , {{ floor_trade_x['refund'] }} AS refund
    , {{ floor_trade_x['tokens'] }} AS tokens
    {% for leg in ['backing', 'team', 'platform', 'floor', 'holder'] -%}
    , {{ floor_trade_x['fees_' ~ loop.index0] }} AS fee_{{ leg }}
    {% endfor -%}
    , {{ floor_trade_x['kind'] }} AS kind
    , {{ floor_trade_x['recipient'] }} AS recipient
FROM {{ source('solana', 'instruction_calls') }}
WHERE executing_account = '{{ floor_program }}'
    AND executing_account_prefix = '{{ floor_program_prefix }}'
    -- gen:trade_tag begin
    AND bytearray_substring(data, 1, 16) = 0xe445a52e51cb9a1d1c323d791c4ec606
    -- gen:trade_tag end
    AND length(data) = {{ floor_trade_len }}
    -- an event CPI is an inner instruction whose first account is the program's event authority
    AND inner_instruction_index IS NOT NULL
    AND account_arguments[1] = '{{ floor_event_authority }}'
    AND tx_success = true
    {% if is_incremental() -%}
    AND {{ incremental_predicate('block_time') }}
    {% else -%}
    AND block_time >= TIMESTAMP '{{ project_start_date }}'
    {% endif -%}
