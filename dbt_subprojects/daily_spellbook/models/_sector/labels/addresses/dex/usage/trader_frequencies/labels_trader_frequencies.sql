{{
    config(
        
        alias = 'trader_frequencies'
        , post_hook='{{ hide_spells() }}'
    )
}}

with
 -- One row per trader and transaction, so the next step counts transactions without
 -- count(distinct). A distinct aggregation keeps every trader's tx_hash set in memory
 -- and cannot spill; this plain group-by can. count(tx_hash) skips the null tx_hash
 -- group, as count(distinct tx_hash) does.
 trader_txs as (
    select
        blockchain,
        taker,
        tx_hash,
        min(block_date) as min_block_date,
        max(block_date) as max_block_date
    from (
        select blockchain, taker, block_date, tx_hash
        from {{ source('dex_aggregator', 'trades') }}
        UNION ALL
        select blockchain, taker, block_date, tx_hash
        from {{ source('dex', 'trades') }}
    )
    group by blockchain, taker, tx_hash
 )

 , trader_frequencies as (
    select
        blockchain,
        taker as address,
        case
            when date_diff('day', min(min_block_date), max(max_block_date)) = 0 then null
            else count(tx_hash) / date_diff('day', min(min_block_date), max(max_block_date))
        end as trades_per_day
    from trader_txs
    group by taker, blockchain
    -- That have at least more than 1 trade
    having date_diff('day', min(min_block_date), max(max_block_date)) > 0
 )

select blockchain       AS blockchain,
        address,
        case
           when trades_per_day >= 1 then 'Daily Trader'
           when trades_per_day >= 0.142857142857 then 'Weekly Trader'
           when trades_per_day >= 0.0333333333333 then 'Monthly Trader'
           when trades_per_day >= 0.0027397260274 then 'Yearly Trader'
           else 'Sparse Trader'
           end                 AS name,
        'dex'    AS category,
        'gentrexha'             AS contributor,
        'query'                 AS source,
        timestamp '2022-12-14' AS created_at,
        now()                   AS updated_at,
        'trader_frequencies' as model_name,
        'usage' as label_type
from trader_frequencies
