{{config(
    schema = 'tokens_tron',
    alias = 'base_transfers',
    partition_by = ['block_month'],
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
    unique_key = ['block_date','unique_key'],
    merge_skip_unchanged = true,
)
}}

-- TRC20 (ERC20) transfers
SELECT
    {{dbt_utils.generate_surrogate_key(['t.evt_block_number', 'tx.index', 't.evt_index'])}} as unique_key
    , 'tron' as blockchain
    , cast(date_trunc('month', t.evt_block_time) as date) AS block_month
    , cast(date_trunc('day', t.evt_block_time) as date) AS block_date
    , t.evt_block_time AS block_time
    , t.evt_block_number AS block_number
    , t.evt_tx_hash AS tx_hash
    , SUBSTR( cast(t.evt_tx_hash as varchar), 3) as tx_hash_varchar
    , t.evt_index
    , CAST(NULL AS ARRAY<BIGINT>) AS trace_address
    , t.contract_address
    , to_tron_address(t.contract_address) as contract_address_varchar
    , 'trc20' AS token_standard
    , CAST(NULL AS VARCHAR) AS token_id
    , t."from"
    , to_tron_address(t."from") as from_varchar
    , t.to
    , to_tron_address(t.to) as to_varchar
    , tx."index" AS tx_index
    , tx."from" as tx_from
    , to_tron_address(tx."from") as tx_from_varchar
    , tx.to as tx_to
    , to_tron_address(tx.to) as tx_to_varchar
    , t.value AS amount_raw
    , current_timestamp as _updated_at
FROM {{ source('erc20_tron','evt_Transfer') }} t
INNER JOIN {{ source('tron','transactions') }} tx 
    ON tx.block_date = t.evt_block_date
    AND tx.block_time = t.evt_block_time 
    AND tx.block_number = t.evt_block_number
    AND tx.hash = t.evt_tx_hash
    {% if is_incremental() -%}
    AND {{ incremental_predicate('tx.block_time') }}
    {% endif -%}
{% if is_incremental() -%}
WHERE {{ incremental_predicate('t.evt_block_time') }}
{% endif -%}

UNION ALL

-- Native TRX transfers. transactions.value holds the amount of every contract type (TRC-10
-- transfers, votes, freezes), so only these types move TRX.
SELECT
    {{dbt_utils.generate_surrogate_key(['tx.block_number', 'tx.index'])}} as unique_key
    , 'tron' as blockchain
    , cast(date_trunc('month', tx.block_time) as date) AS block_month
    , cast(date_trunc('day', tx.block_time) as date) AS block_date
    , tx.block_time AS block_time
    , tx.block_number AS block_number
    , tx.hash AS tx_hash
    , SUBSTR( cast(tx.hash as varchar), 3) as tx_hash_varchar
    , CAST(NULL AS BIGINT) AS evt_index
    , CAST(NULL AS ARRAY<BIGINT>) AS trace_address
    , (SELECT token_address FROM {{source('dune','blockchains')}} WHERE name = 'tron') AS contract_address
    , to_tron_address((SELECT token_address FROM {{source('dune','blockchains')}} WHERE name = 'tron')) as contract_address_varchar
    , 'native' AS token_standard
    , CAST(NULL AS VARCHAR) AS token_id
    , tx."from"
    , to_tron_address(tx."from") as from_varchar
    , tx.to
    , to_tron_address(tx.to) as to_varchar
    , tx."index" AS tx_index
    , tx."from" as tx_from
    , to_tron_address(tx."from") as tx_from_varchar
    , tx.to as tx_to
    , to_tron_address(tx.to) as tx_to_varchar
    , tx.value AS amount_raw
    , current_timestamp as _updated_at
FROM {{ source('tron','transactions') }} tx
WHERE tx.success = true
    AND tx.value > UINT256 '0'
    AND tx.contract_type IN ('TransferContract', 'TriggerSmartContract', 'CreateSmartContract')
    {% if is_incremental() -%}
    AND {{ incremental_predicate('tx.block_time') }}
    {% endif -%}

UNION ALL

-- Internal TRX transfers. The source already drops rejected rows and rows of failed transactions.
SELECT
    {{dbt_utils.generate_surrogate_key(['it.block_number', 'it.tx_index', 'it.index', "'internal'"])}} as unique_key
    , 'tron' as blockchain
    , cast(date_trunc('month', it.block_time) as date) AS block_month
    , cast(date_trunc('day', it.block_time) as date) AS block_date
    , it.block_time AS block_time
    , it.block_number AS block_number
    , it.tx_hash AS tx_hash
    , SUBSTR( cast(it.tx_hash as varchar), 3) as tx_hash_varchar
    , CAST(NULL AS BIGINT) AS evt_index
    , ARRAY[it.index] AS trace_address
    , (SELECT token_address FROM {{source('dune','blockchains')}} WHERE name = 'tron') AS contract_address
    , to_tron_address((SELECT token_address FROM {{source('dune','blockchains')}} WHERE name = 'tron')) as contract_address_varchar
    , 'native' AS token_standard
    , CAST(NULL AS VARCHAR) AS token_id
    , it."from"
    , to_tron_address(it."from") as from_varchar
    , it.to
    , to_tron_address(it.to) as to_varchar
    , it.tx_index AS tx_index
    , tx."from" as tx_from
    , to_tron_address(tx."from") as tx_from_varchar
    , tx.to as tx_to
    , to_tron_address(tx.to) as tx_to_varchar
    , CAST(it.value AS UINT256) AS amount_raw
    , current_timestamp as _updated_at
FROM {{ source('tron','internal_transactions') }} it
INNER JOIN {{ source('tron','transactions') }} tx
    ON tx.block_date = it.block_date
    AND tx.block_number = it.block_number
    AND tx."index" = it.tx_index
    {% if is_incremental() -%}
    AND {{ incremental_predicate('tx.block_time') }}
    {% endif -%}
WHERE it.value > 0
    {% if is_incremental() -%}
    AND {{ incremental_predicate('it.block_time') }}
    {% endif -%}

UNION ALL

-- TRC-10 transfers, top-level (internal_index null) and internal. Transfers from before
-- AllowSameTokenName carry the token name: resolve it to the lowest token_id with that name.
SELECT
    {{dbt_utils.generate_surrogate_key(['t.block_number', 't.tx_index', 't.internal_index', "'trc10'"])}} as unique_key
    , 'tron' as blockchain
    , cast(date_trunc('month', t.block_time) as date) AS block_month
    , cast(date_trunc('day', t.block_time) as date) AS block_date
    , t.block_time AS block_time
    , t.block_number AS block_number
    , t.tx_hash AS tx_hash
    , SUBSTR( cast(t.tx_hash as varchar), 3) as tx_hash_varchar
    , CAST(NULL AS BIGINT) AS evt_index
    , CASE WHEN t.internal_index IS NOT NULL THEN ARRAY[t.internal_index] END AS trace_address
    , CAST(NULL AS VARBINARY) AS contract_address
    , CAST(NULL AS VARCHAR) as contract_address_varchar
    , 'trc10' AS token_standard
    , coalesce(by_name.token_id, t.token_id) AS token_id
    , t."from"
    , to_tron_address(t."from") as from_varchar
    , t.to
    , to_tron_address(t.to) as to_varchar
    , t.tx_index AS tx_index
    , tx."from" as tx_from
    , to_tron_address(tx."from") as tx_from_varchar
    , tx.to as tx_to
    , to_tron_address(tx.to) as tx_to_varchar
    , CAST(t.amount AS UINT256) AS amount_raw
    , current_timestamp as _updated_at
FROM {{ source('tron','trc10_transfers') }} t
INNER JOIN {{ source('tron','transactions') }} tx
    ON tx.block_date = t.block_date
    AND tx.block_number = t.block_number
    AND tx."index" = t.tx_index
    {% if is_incremental() -%}
    AND {{ incremental_predicate('tx.block_time') }}
    {% endif -%}
LEFT JOIN (
    SELECT name, min_by(token_id, try_cast(token_id AS BIGINT)) AS token_id
    FROM {{ source('tokens_tron','trc10') }}
    GROUP BY name
) by_name
    ON try_cast(t.token_id AS BIGINT) IS NULL
    AND by_name.name = t.token_id
{% if is_incremental() -%}
WHERE {{ incremental_predicate('t.block_time') }}
{% endif -%}
