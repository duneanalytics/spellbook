{{
  config(
        schema = 'floor_solana',
        alias = 'trades',
        materialized = 'view'
  )
}}

{# FLOOR's trades in `dex_solana.trades` come from the base trades through the sector model; this view is the project's own
   read of the same rows, with the pair named. #}
SELECT
    blockchain
    , project
    , version
    , version_name
    , block_month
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
FROM {{ ref('floor_solana_base_trades') }}
