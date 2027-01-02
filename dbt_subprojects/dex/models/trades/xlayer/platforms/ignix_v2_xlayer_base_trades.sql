{{ config(
    schema = 'ignix_v2_xlayer',
    alias = 'base_trades',
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    unique_key = ['tx_hash', 'evt_index'],
    incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
    filtering_columns = ['block_time']
) }}

-- Present the raw Swap and the factory-scoped pool registry to the standard V2 model.
{% set swaps %}
(
    SELECT block_number AS evt_block_number, block_time AS evt_block_time,
        tx_hash AS evt_tx_hash, "index" AS evt_index, contract_address,
        varbinary_substring(topic2, 13, 20) AS "to",
        varbinary_to_uint256(varbinary_substring(data, 1, 32)) AS amount0In,
        varbinary_to_uint256(varbinary_substring(data, 33, 32)) AS amount1In,
        varbinary_to_uint256(varbinary_substring(data, 65, 32)) AS amount0Out,
        varbinary_to_uint256(varbinary_substring(data, 97, 32)) AS amount1Out
    FROM {{ source('xlayer', 'logs') }}
    WHERE block_date >= DATE '2026-10-16'
      AND block_number >= 73361037
      AND topic0 = 0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822
)
{% endset %}

{% set pools %}
(
    SELECT pool_id AS pair, token0, token1
    FROM {{ ref('ignix_xlayer_pools') }}
    WHERE version = '2'
)
{% endset %}

{{ uniswap_compatible_v2_trades(
    blockchain = 'xlayer',
    project = 'ignix',
    version = '2',
    Pair_evt_Swap = swaps,
    Factory_evt_PairCreated = pools
) }}
