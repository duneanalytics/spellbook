{{ config(
        schema='prices',
        alias = 'usd_daily',
        materialized = 'table',
        file_format = 'delta',
        post_hook = '{{ hide_spells() }}'
        )
}}

-- prices.usd is coinpaprika_raw inner joined to tokens_old on token_id. One token_id fans out to
-- many tokens, so aggregate per token_id and day first, then join the much smaller result.
-- The outer aggregation stays general in case several token_ids share one output group.
-- DP-5641: one BNB DOGE token stopped tracking Dogecoin when unlimited minting began on 2026-12-20
-- at 14:51 UTC. DP-5761: CoinPaprika's price for PolyDoge on Polygon is 0 or far too high from
-- 2026-05-24 19:25 UTC. DP-5789: its price for AU on Robinhood keeps jumping to several times the
-- DEX price from 2026-10-10 23:40 UTC. Splitting those days at the cutoff keeps their earlier prices.
-- curated-data applies the same rules to prices.usd in the macro coinpaprika_price_applies.
with token_day as (
    select
        token_id
        , cast(date_trunc('day', minute) as date) as day
        , minute >= timestamp '2026-12-20 14:51 UTC' as after_bnb_doge_cutoff
        , minute >= timestamp '2026-05-24 19:25 UTC' as after_polydoge_cutoff
        , minute >= timestamp '2026-10-10 23:40 UTC' as after_au_cutoff
        , sum(price) as price_sum
        , count(price) as price_count
        , min_by(price, minute) as price_open
        , min(minute) as minute_open
        , max(price) as price_high
        , min(price) as price_low
        , max_by(price, minute) as price_close
        , max(minute) as minute_close
    from {{ source('prices', 'coinpaprika_raw') }}
    where cast(date_trunc('day', minute) as date) < cast(date_trunc('day', now()) as date) -- exclude ongoing day
    group by 1, 2, 3, 4, 5
)

select
    p.day
    , t.blockchain
    , t.contract_address
    , t.decimals
    , t.symbol
    , sum(p.price_sum) / sum(p.price_count) as price
    , min_by(p.price_open, p.minute_open) as price_open
    , max(p.price_high) as price_high
    , min(p.price_low) as price_low
    , max_by(p.price_close, p.minute_close) as price_close
from token_day as p
inner join {{ source('prices', 'tokens_old') }} as t
    on p.token_id = t.token_id
where (not p.after_bnb_doge_cutoff
    or t.blockchain is distinct from 'bnb'
    or t.contract_address is distinct from 0x4206931337dc273a630d328da6441786bfad668f)
    and (not p.after_polydoge_cutoff
    or t.blockchain is distinct from 'polygon'
    or t.contract_address is distinct from 0x8a953cfe442c5e8855cc6c61b1293fa648bae472)
    and (not p.after_au_cutoff
    or t.blockchain is distinct from 'robinhood'
    or t.contract_address is distinct from 0xd4aae326ddd1a2537a92c00e6576e4605e5d1e18)
group by 1, 2, 3, 4, 5
