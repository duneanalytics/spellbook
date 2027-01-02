{{ config(
    schema = 'ignix_xlayer',
    alias = 'pools',
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    unique_key = ['tx_hash', 'evt_index'],
    incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
    filtering_columns = ['version', 'pool_id']
) }}

-- Index pool creation once. Swaps in each incremental window still need older pools.
WITH creations AS (
    SELECT block_time, tx_hash, "index" AS evt_index, topic1, topic2, topic3, data,
        CASE contract_address
            WHEN 0x03e033a2e064ebf028f4e2423395f7611bfda5c1 THEN '2'
            WHEN 0xa6109b7f4237d2ac28b8009fbd21b88cff194cfe THEN '3'
            WHEN 0x2bb8ee40f88e2917b8794398a00d98962b27b3ff THEN '4'
        END AS version
    FROM {{ source('xlayer', 'logs') }}
    WHERE block_date >= DATE '2026-10-16'
      AND block_number >= 73361037
    {% if is_incremental() %}
      AND {{ incremental_predicate('block_time') }}
    {% endif %}
      AND (
          -- PairCreated
          (contract_address = 0x03e033a2e064ebf028f4e2423395f7611bfda5c1
           AND topic0 = 0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9)
          -- PoolCreated
          OR (contract_address = 0xa6109b7f4237d2ac28b8009fbd21b88cff194cfe
              AND topic0 = 0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118)
          -- Initialize
          OR (contract_address = 0x2bb8ee40f88e2917b8794398a00d98962b27b3ff
              AND topic0 = 0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438)
      )
)
SELECT version,
    CASE version
        WHEN '2' THEN varbinary_substring(data, 13, 20)
        WHEN '3' THEN varbinary_substring(data, 45, 20)
        WHEN '4' THEN topic1
    END AS pool_id,
    varbinary_substring(IF(version = '4', topic2, topic1), 13, 20) AS token0,
    varbinary_substring(IF(version = '4', topic3, topic2), 13, 20) AS token1,
    block_time, tx_hash, evt_index
FROM creations
