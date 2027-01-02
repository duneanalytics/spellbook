{{ config(
    schema = 'ignix_v4_xlayer',
    alias = 'base_trades',
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    unique_key = ['tx_hash', 'evt_index'],
    incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
    filtering_columns = ['block_time']
) }}

-- Swap reports the caller's signed pool deltas before any hook adjustments.
-- Positive deltas are received by the caller. The indexed sender may be a router.
WITH swaps AS (
    SELECT block_time, block_date, block_number, contract_address, tx_hash,
        "index" AS evt_index, topic1 AS pool_id,
        varbinary_to_int256(varbinary_substring(data, 1, 32)) AS amount0,
        varbinary_to_int256(varbinary_substring(data, 33, 32)) AS amount1
    FROM {{ source('xlayer', 'logs') }}
    WHERE block_date >= DATE '2026-10-16'
      AND block_number >= 73361037
      AND contract_address = 0x2bb8ee40f88e2917b8794398a00d98962b27b3ff
      AND topic0 = 0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f
    {% if is_incremental() %}
      AND {{ incremental_predicate('block_time') }}
    {% endif %}
)
SELECT 'xlayer' AS blockchain, 'ignix' AS project, '4' AS version,
    CAST(date_trunc('month', s.block_time) AS date) AS block_month,
    s.block_date, s.block_time, s.block_number,
    CAST(IF(s.amount0 > 0, s.amount0, s.amount1) AS uint256) AS token_bought_amount_raw,
    CAST(-IF(s.amount0 > 0, s.amount1, s.amount0) AS uint256) AS token_sold_amount_raw,
    IF(s.amount0 > 0, p.token0, p.token1) AS token_bought_address,
    IF(s.amount0 > 0, p.token1, p.token0) AS token_sold_address,
    CAST(NULL AS varbinary) AS taker, -- enriched from tx_from
    s.pool_id AS maker,
    s.contract_address AS project_contract_address,
    s.tx_hash, s.evt_index
FROM swaps s
JOIN {{ ref('ignix_xlayer_pools') }} p
    ON p.version = '4' AND p.pool_id = s.pool_id
WHERE (s.amount0 > 0 AND s.amount1 < 0)
   OR (s.amount1 > 0 AND s.amount0 < 0)
