{#- Backfill: same vars as dex_solana_base_trades; see that model. -#}
{# TEMP: 7-day CI window. Revert before merge. #}
{% set bf_start = var('dex_solana_backfill_start', (run_started_at.date() - modules.datetime.timedelta(days=7)).isoformat() if target.name == 'ci' else none) %}
{% set bf_end = var('dex_solana_backfill_end', (run_started_at.date() + modules.datetime.timedelta(days=1)).isoformat() if target.name == 'ci' else none) %}
{% set bf_projects = var('dex_solana_backfill_projects', []) %}
{% if (bf_start is none) != (bf_end is none) %}
  {{ exceptions.raise_compiler_error('Set both dex_solana_backfill_start and dex_solana_backfill_end, or neither') }}
{% endif %}

{{
  config(
        schema = 'dex_solana',
        alias = 'trades',
        materialized = 'incremental',
        file_format = 'delta',
        incremental_strategy = 'merge',
        partition_by = ['block_month'],
        incremental_predicates = [
          "DBT_INTERNAL_DEST.block_time >= timestamp '" ~ bf_start ~ "' AND DBT_INTERNAL_DEST.block_time < timestamp '" ~ bf_end ~ "'"
          if bf_start else incremental_predicate('DBT_INTERNAL_DEST.block_time')
        ],
        unique_key = ['tx_id', 'outer_instruction_index', 'inner_instruction_index', 'tx_index','block_month'],
        merge_skip_unchanged = true,
        post_hook='{{ expose_spells(\'["solana"]\',
                                    "sector",
                                    "dex_solana") }}')
}}

with base_trades as (
    SELECT
        *
    FROM
        {{ ref('dex_solana_base_trades')}}    
    {% if bf_start -%}
        WHERE block_time >= timestamp '{{ bf_start }}' AND block_time < timestamp '{{ bf_end }}'
        {% if bf_projects -%}
        AND project IN ('{{ bf_projects | join("', '") }}')
        {% endif -%}
    {% elif is_incremental() -%}
        WHERE {{incremental_predicate('block_time')}}
    {% endif -%}
)
, block_filters as (
    SELECT
        block_date_filter
        , block_time_filter
        , block_slot_filter
    FROM
        {{ ref('dex_solana_stg_max_block_slot') }}
)
SELECT bt.blockchain
      , bt.project
      , bt.version
      , bt.version_name
      , bt.block_month
      , bt.block_date
      , bt.block_time
      , bt.block_slot
      , bt.trade_source
      , token_bought.symbol as token_bought_symbol
      , token_sold.symbol as token_sold_symbol
      , case when lower(token_bought.symbol) > lower(token_sold.symbol)
            then concat(token_bought.symbol, '-', token_sold.symbol)
            else concat(token_sold.symbol, '-', token_bought.symbol)
        end as token_pair
      , bt.token_bought_amount_raw / pow(10, coalesce(bt.token_bought_decimal_project_specific, token_bought.decimals)) as token_bought_amount
      , bt.token_sold_amount_raw / pow(10, coalesce(bt.token_sold_decimal_project_specific, token_sold.decimals)) as token_sold_amount
      , bt.token_bought_amount_raw
      , bt.token_sold_amount_raw
      , COALESCE(
            -- if bought token is trusted, prefer that price, else default to sold token then bought token.
            case when tt_bought.contract_address is not null then
                bt.token_bought_amount_raw / pow(10, coalesce(bt.token_bought_decimal_project_specific, token_bought.decimals)) * p_bought.price
                else null end
               , bt.token_sold_amount_raw / pow(10, coalesce(bt.token_sold_decimal_project_specific, token_sold.decimals)) * p_sold.price
               , bt.token_bought_amount_raw / pow(10, coalesce(bt.token_bought_decimal_project_specific, token_bought.decimals)) * p_bought.price)
            as amount_usd
      , bt.fee_tier
      , bt.fee_tier * COALESCE(
            -- if bought token is trusted, prefer that price, else default to sold token then bought token.
            case when tt_bought.contract_address is not null then
                bt.token_bought_amount_raw / pow(10, coalesce(bt.token_bought_decimal_project_specific, token_bought.decimals)) * p_bought.price
                else null end
            , bt.token_sold_amount_raw / pow(10, coalesce(bt.token_sold_decimal_project_specific, token_sold.decimals)) * p_sold.price
            , bt.token_bought_amount_raw / pow(10, coalesce(bt.token_bought_decimal_project_specific, token_bought.decimals)) * p_bought.price
        ) as fee_usd
      , bt.token_bought_mint_address
      , bt.token_sold_mint_address
      , bt.token_bought_vault
      , bt.token_sold_vault
      , bt.project_program_id
      , bt.project_main_id
      , bt.trader_id
      , bt.tx_id
      , bt.outer_instruction_index
      , bt.inner_instruction_index
      , bt.tx_index
      , current_timestamp AS _updated_at
FROM
    base_trades bt
CROSS JOIN
    block_filters bf
LEFT JOIN
    {{ source('tokens_solana','fungible') }} token_bought
    ON token_bought.token_mint_address = bt.token_bought_mint_address
LEFT JOIN 
    {{ source('tokens_solana','fungible') }} token_sold 
    ON token_sold.token_mint_address = bt.token_sold_mint_address
LEFT JOIN 
    {{ source('prices', 'usd') }} p_bought
    ON p_bought.blockchain = 'solana'
    AND date_trunc('minute', bt.block_time) = p_bought.minute
    AND bt.token_bought_mint_address = toBase58(p_bought.contract_address)
    {% if bf_start %}
    AND p_bought.minute >= timestamp '{{ bf_start }}' AND p_bought.minute < timestamp '{{ bf_end }}'
    {% elif is_incremental() %}
    AND {{incremental_predicate('p_bought.minute')}}
    {% endif %}
LEFT JOIN 
    {{ source('prices', 'usd') }} p_sold
    ON p_sold.blockchain = 'solana'
    AND date_trunc('minute', bt.block_time) = p_sold.minute
    AND bt.token_sold_mint_address = toBase58(p_sold.contract_address)
    {% if bf_start %}
    AND p_sold.minute >= timestamp '{{ bf_start }}' AND p_sold.minute < timestamp '{{ bf_end }}'
    {% elif is_incremental() %}
    AND {{incremental_predicate('p_sold.minute')}}
    {% endif %}
-- if bought token is trusted, prefer that price, else default to sold token then bought token.
LEFT JOIN 
    {{ source('prices','trusted_tokens') }} tt_bought
    ON bt.token_bought_mint_address = toBase58(tt_bought.contract_address)
    AND bt.blockchain = tt_bought.blockchain
WHERE
    bt.block_date <= bf.block_date_filter
    AND bt.block_time <= bf.block_time_filter
    AND bt.block_slot <= bf.block_slot_filter