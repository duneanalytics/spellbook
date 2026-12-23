{% set blockchain = 'base' %}

{{ config(
    schema = 'gas_' + blockchain
    ,alias = 'fees'
    ,partition_by = ['block_month']
    ,materialized = 'incremental'
    ,file_format = 'delta'
    ,incremental_strategy='merge'
    ,merge_skip_unchanged = true
    ,unique_key = ['block_month', 'tx_hash']
    ,incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')]
    )
}}

{% set test_short_ci=false %}

WITH native_token_prices as (
    {{ native_token_prices(blockchain) }}
)
, base_model as (
    SELECT
        txns.block_time
        ,txns.block_number
        ,txns.hash AS tx_hash
        ,txns."index" AS tx_index
        ,coalesce(txns.payer, txns."from") AS tx_from
        ,txns.to AS tx_to
        ,cast(gas_price as uint256) as gas_price
        ,txns.gas_used as gas_used
        ,cast(coalesce(l1_fee,0) as uint256) +cast(gas_price as uint256) * cast(txns.gas_used as uint256) as tx_fee_raw
        -- fee breakdown parts, null-filled once; the final select builds each breakdown map from them
        ,(txns.priority_fee_per_gas is null or txns.priority_fee_per_gas < 0) as is_legacy_fee
        ,cast(coalesce(l1_fee,0) as uint256) as l1_fee_raw
        ,coalesce(case when txns.priority_fee_per_gas is null or txns.priority_fee_per_gas < 0
                then cast(gas_price as uint256) * cast(txns.gas_used as uint256)
                else cast(base_fee_per_gas as uint256) * cast(txns.gas_used as uint256)
                end, 0) as base_fee_raw
        ,case when not (txns.priority_fee_per_gas is null or txns.priority_fee_per_gas < 0)
                then coalesce(cast(priority_fee_per_gas as uint256) * cast(txns.gas_used as uint256), 0)
                end as priority_fee_raw
        ,blocks.miner AS block_proposer
        ,txns.max_fee_per_gas
        ,txns.priority_fee_per_gas
        ,txns.max_priority_fee_per_gas
        ,blocks.base_fee_per_gas
        ,txns.gas_limit
        ,CASE  --safe divide-by-zero
            WHEN txns.gas_limit = 0 THEN NULL
            WHEN txns.gas_limit != 0 THEN cast(txns.gas_used as double) / cast(txns.gas_limit as double)
        END AS gas_limit_usage        
      ,l1_fee
      ,l1_gas_used
      ,l1_gas_price
      ,l1_fee_scalar
    FROM {{ source(blockchain, 'transactions') }} txns
    INNER JOIN {{ source(blockchain, 'blocks') }} blocks
        ON txns.block_number = blocks.number
        {% if is_incremental() %}
        AND {{ incremental_predicate('blocks.time') }}
        {% elif target.name == 'ci' %}
        AND (
            blocks.time >= current_date - interval '1' day
            OR txns.hash in (select tx_hash from {{ref('evm_gas_fees')}})
        )
        {% endif %}
    {% if test_short_ci %}
    WHERE {{ incremental_predicate('txns.block_time') }}
    OR txns.hash in (select tx_hash from {{ref('evm_gas_fees')}})
    {% elif is_incremental() %}
    WHERE {{ incremental_predicate('txns.block_time') }}
    {% elif target.name == 'ci' %}
    WHERE (
        txns.block_time >= current_date - interval '1' day
        OR txns.hash in (select tx_hash from {{ref('evm_gas_fees')}})
    )
    {% endif %}
    )
SELECT
    '{{blockchain}}' as blockchain
    ,CAST(date_trunc('month', b.block_time) AS DATE) AS block_month
    ,CAST(date_trunc('day', b.block_time) AS DATE) AS block_date
    ,b.block_time
    ,b.block_number
    ,b.tx_hash
    ,b.tx_index
    ,b.tx_from
    ,b.tx_to
    ,b.gas_price
    ,b.gas_used
    ,p.symbol as currency_symbol
    ,coalesce(b.tx_fee_raw, 0) as tx_fee_raw
    ,coalesce(b.tx_fee_raw, 0) / pow(10,p.decimals) as tx_fee
    ,coalesce(b.tx_fee_raw, 0) / pow(10,p.decimals) * p.price as tx_fee_usd
    -- key order matches the previous map_concat output: base_fee, priority_fee, l1_fee
    ,case when b.is_legacy_fee
        then map(array['base_fee','l1_fee'], array[b.base_fee_raw, b.l1_fee_raw])
        else map(array['base_fee','priority_fee','l1_fee'], array[b.base_fee_raw, b.priority_fee_raw, b.l1_fee_raw])
        end as tx_fee_breakdown_raw
    ,case when b.is_legacy_fee
        then map(array['base_fee','l1_fee'], array[b.base_fee_raw / pow(10,p.decimals), b.l1_fee_raw / pow(10,p.decimals)])
        else map(array['base_fee','priority_fee','l1_fee'], array[b.base_fee_raw / pow(10,p.decimals), b.priority_fee_raw / pow(10,p.decimals), b.l1_fee_raw / pow(10,p.decimals)])
        end as tx_fee_breakdown
    ,case when b.is_legacy_fee
        then map(array['base_fee','l1_fee'], array[b.base_fee_raw / pow(10,p.decimals) * p.price, b.l1_fee_raw / pow(10,p.decimals) * p.price])
        else map(array['base_fee','priority_fee','l1_fee'], array[b.base_fee_raw / pow(10,p.decimals) * p.price, b.priority_fee_raw / pow(10,p.decimals) * p.price, b.l1_fee_raw / pow(10,p.decimals) * p.price])
        end as tx_fee_breakdown_usd
    ,p.contract_address as tx_fee_currency
    ,b.block_proposer
    ,b.max_fee_per_gas
    ,b.priority_fee_per_gas
    ,b.max_priority_fee_per_gas
    ,b.base_fee_per_gas
    ,b.gas_limit
    ,b.gas_limit_usage    
    ,b.l1_fee
    ,b.l1_gas_used
    ,b.l1_gas_price
    ,b.l1_fee_scalar
FROM base_model as b
LEFT JOIN native_token_prices as p
    ON p.timestamp = date_trunc('day', b.block_time)
