{{
  config(
        schema = 'floor_solana',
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

{# gen:begin: generated from the program's event layouts; do not edit by hand #}
{% set floor_program = 'GUhcaRccPyjdXtXmRWWopvsERfTEweqSS1Sa1FsFLooR' %}
{% set floor_program_prefix = 'GU' %}
{% set floor_event_authority = '7Sqf5uRUvQbS6eLzC52p1EoeQvA6oMJXWTCYcp89NjVw' %}
{% set floor_trade_len = 356 %}
{% set floor_launch_len = 337 %}
{% set floor_trade_x = {'launch': "to_base58(bytearray_substring(data, 17, 32))", 'trader': "to_base58(bytearray_substring(data, 49, 32))", 'is_buy': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 81, 1)))", 'quote_gross': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 82, 8)))", 'quote_net': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 90, 8)))", 'refund': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 98, 8)))", 'tokens': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 106, 8)))", 'fees_0': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 114, 8)))", 'fees_1': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 122, 8)))", 'fees_2': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 130, 8)))", 'fees_3': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 138, 8)))", 'fees_4': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 146, 8)))", 'kind': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 276, 1)))", 'recipient': "to_base58(bytearray_substring(data, 285, 32))"} %}
{% set floor_launch_x = {'launch': "to_base58(bytearray_substring(data, 17, 32))", 'mint': "to_base58(bytearray_substring(data, 49, 32))", 'quote_mint': "to_base58(bytearray_substring(data, 81, 32))", 'creator': "to_base58(bytearray_substring(data, 113, 32))", 'listed': "bytearray_to_uint256(bytearray_reverse(bytearray_substring(data, 296, 1)))"} %}
{# gen:end #}
{# One row per buy or sell of a listed launch. A launch is one pair: the launch token and the quote.
   Amounts, the same on every FLOOR listing: a buy pays quote_gross minus refund of quote, a sell receives quote_gross.
   The five fees sit on top: a buy has gross = net + fees + refund, a sell has net = gross - fees.
   The fee tier is the five fees over that same quote amount. The Marketcap Milestones, ms_paid, are inside the price and not counted. #}
{% set include_unlisted = var('floor_solana_include_unlisted', false) %}

WITH trades AS (
    SELECT
        s.*
        , s.fee_backing + s.fee_team + s.fee_platform + s.fee_floor + s.fee_holder AS fees_total
        , CASE WHEN s.is_buy THEN s.quote_gross - s.refund ELSE s.quote_gross END AS quote_traded
    FROM {{ ref('floor_solana_stg_trades') }} s
    {% if is_incremental() -%}
    WHERE {{ incremental_predicate('s.block_time') }}
    {% endif -%}
)

SELECT
    'solana' AS blockchain
    , 'floor' AS project
    , 1 AS version
    , '1' AS version_name
    , t.block_month
    , t.block_time
    , t.block_slot
    , CASE WHEN t.outer_executing_account = '{{ floor_program }}' THEN 'direct' ELSE t.outer_executing_account END AS trade_source
    -- a buy: the trader receives the launch token and pays the quote; a sell the reverse
    , CASE WHEN t.is_buy THEN t.tokens ELSE t.quote_traded END AS token_bought_amount_raw
    , CASE WHEN t.is_buy THEN t.quote_traded ELSE t.tokens END AS token_sold_amount_raw
    , CASE WHEN t.quote_traded = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(t.fees_total AS DOUBLE) / CAST(t.quote_traded AS DOUBLE) END AS fee_tier
    , CASE WHEN t.is_buy THEN l.token_mint_address ELSE l.quote_mint_address END AS token_bought_mint_address
    , CASE WHEN t.is_buy THEN l.quote_mint_address ELSE l.token_mint_address END AS token_sold_mint_address
    , CASE WHEN t.is_buy THEN l.token_vault ELSE l.quote_vault END AS token_bought_vault
    , CASE WHEN t.is_buy THEN l.quote_vault ELSE l.token_vault END AS token_sold_vault
    , t.launch AS project_program_id
    , '{{ floor_program }}' AS project_main_id
    -- the person: the signer on kinds 1 and 2 (the creator's own buy, a team-share buy), otherwise the wallet the output reaches
    , CASE WHEN t.kind IN (1, 2) THEN t.trader ELSE t.recipient END AS trader_id
    , t.tx_id
    , t.outer_instruction_index
    , t.inner_instruction_index
    , t.tx_index
FROM trades t
INNER JOIN {{ ref('floor_solana_launches') }} l ON l.launch = t.launch
{% if not include_unlisted -%}
WHERE l.listed
{% endif -%}
