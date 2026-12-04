{{config(
    schema = 'tokens_tron',
    alias = 'transfers',
    partition_by = ['block_month'],
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    merge_skip_unchanged = true,
    unique_key = ['block_date','unique_key'],
    incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , post_hook='{{ expose_spells(blockchains = \'["tron"]\',
                                        spell_type = "sector",
                                        spell_name = "tokens_tron") }}'
    )
}}

{% set transfers_start_date = '2018-10-11' %}

WITH base_transfers as (
    SELECT
        *
    FROM
        {{ ref('tokens_tron_base_transfers') }}
    WHERE
        1=1
        {% if is_incremental() -%}
        AND {{ incremental_predicate('block_date') }}
        {% else -%}
        AND block_date >= date '{{ transfers_start_date }}'
        {% endif -%}
)
, prices AS (
    SELECT
        timestamp
        , blockchain
        , contract_address
        , decimals
        , symbol
        , price
    FROM
        {{ source('prices_external', 'hour') }}    
    WHERE
        1=1
        {% if is_incremental() -%}
        AND {{ incremental_predicate('timestamp') }}
        {% else -%}
        AND timestamp >= timestamp '{{ transfers_start_date }}'
        {% endif -%}
)
, trusted_tokens AS (
    SELECT
        blockchain
        , contract_address
    FROM {{ source('prices', 'trusted_tokens') }}
)
, native_token AS (
    SELECT token_symbol, token_decimals
    FROM {{ source('dune', 'blockchains') }}
    WHERE name = 'tron'
)
, transfers as (
    SELECT
        t.unique_key
        , t.blockchain
        , t.block_month
        , t.block_date
        , t.block_time
        , t.block_number
        , t.tx_hash
        , t.evt_index
        , t.trace_address
        , t.token_standard
        , t.token_id
        , t.tx_from
        , t.tx_to
        , t.tx_index
        , t."from"
        , t.to
        , t.contract_address
        , t.tx_hash_varchar
        , t.contract_address_varchar
        , t.from_varchar
        , t.to_varchar
        , t.tx_from_varchar
        , t.tx_to_varchar
        -- Each token standard has its own metadata: TRC-10 is keyed on token_id, not an address
        , CASE t.token_standard
            WHEN 'native' THEN native_token.token_symbol
            WHEN 'trc10' THEN trc10.symbol
            ELSE coalesce(tokens_erc20.symbol, prices.symbol)
            END AS symbol
        , CASE t.token_standard
            WHEN 'native' THEN native_token.token_decimals
            WHEN 'trc10' THEN trc10.decimals
            ELSE coalesce(tokens_erc20.decimals, prices.decimals)
            END AS decimals
        , t.amount_raw
        -- TRC-10 transfers have no contract_address, so they get no price
        , prices.price AS price_usd
        , CASE WHEN trusted_tokens.blockchain IS NOT NULL THEN true ELSE false END AS is_trusted_token
        , t._updated_at
    FROM
        base_transfers as t
    CROSS JOIN
        native_token
    LEFT JOIN
        {{ source('tokens', 'erc20') }} as tokens_erc20
        ON t.token_standard = 'trc20'
        AND tokens_erc20.blockchain = t.blockchain
        AND tokens_erc20.contract_address = t.contract_address
    LEFT JOIN
        {{ source('tokens_tron', 'trc10') }} as trc10
        ON t.token_standard = 'trc10'
        AND trc10.token_id = t.token_id
    LEFT JOIN
        trusted_tokens
        ON trusted_tokens.blockchain = t.blockchain
        AND trusted_tokens.contract_address = t.contract_address
    LEFT JOIN
        prices
        ON date_trunc('hour', t.block_time) = prices.timestamp
        AND t.blockchain = prices.blockchain
        AND t.contract_address = prices.contract_address
)
, final as (
    SELECT
        unique_key
        , blockchain
        , block_month
        , block_date
        , block_time
        , block_number
        , tx_hash
        , evt_index
        , trace_address
        , token_standard
        , tx_from
        , tx_to
        , tx_index
        , "from"
        , to
        , contract_address
        , tx_hash_varchar
        , contract_address_varchar
        , from_varchar
        , to_varchar
        , tx_from_varchar
        , tx_to_varchar
        , symbol
        , amount_raw
        , amount_raw / power(10, decimals) AS amount
        , price_usd
        , CASE
            WHEN is_trusted_token = true THEN amount_raw / power(10, decimals) * price_usd
            WHEN amount_raw / power(10, decimals) * price_usd < 1000000000 THEN amount_raw / power(10, decimals) * price_usd
            ELSE CAST(NULL as double) /* ignore inflated outlier prices */
            END AS amount_usd
        , token_id
        , _updated_at
    FROM
        transfers
)
SELECT
    *
FROM
    final