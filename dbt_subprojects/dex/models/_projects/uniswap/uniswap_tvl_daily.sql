{{ config(
    schema = 'uniswap'
    , alias = 'tvl_daily'
    , partition_by = ['block_month', 'blockchain', 'project']
    , materialized = 'incremental'
    , file_format = 'delta'
    , incremental_strategy = 'merge'
    , unique_key = ['blockchain', 'project', 'version', 'id', 'block_date']
    , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
    , post_hook='{{ hide_spells() }}')
}}

{% if is_incremental() %}

with

daily_events as (
    select 
        block_month
        , block_date
        , blockchain
        , project
        , version
        , id
        , token0 
        , token1 
        , token0_symbol 
        , token1_symbol 
        , amount0_raw 
        , amount1_raw 
        , amount0 
        , amount1
    from 
    {{ ref('uniswap_daily_agg_liquidity_events') }}
    where {{ incremental_predicate('block_date') }}
),

min_daily as (
    select 
        min(block_date) as block_date 
    from 
   {{this}} -- get the earliest date from existing table instead
   where {{ incremental_predicate('block_date') }}
),

tvl_min_daily as (
    select 
        block_month
        , block_date
        , blockchain
        , project
        , version
        , id
        , token0 
        , token1 
        , token0_symbol 
        , token1_symbol 
        , token0_balance_raw as amount0_raw 
        , token1_balance_raw as amount1_raw 
        , token0_balance as amount0 
        , token1_balance as amount1
    from 
    {{this}}
    where block_date = (select block_date - interval '1' day from min_daily) -- use last day before incremental
),

daily_events_final as (
    select 
        *
        , 'include' as check_filter
    from 
    daily_events 

    union all 

    select 
        *
        , 'exclude' as check_filter
    from 
    tvl_min_daily 
),

daily_cum as (
    select 
        * 
        , sum(amount0_raw) over (partition by blockchain, project, version, id order by block_date asc) as token0_balance_raw
        , sum(amount1_raw) over (partition by blockchain, project, version, id order by block_date asc) as token1_balance_raw
        , sum(amount0) over (partition by blockchain, project, version, id order by block_date asc) as token0_balance
        , sum(amount1) over (partition by blockchain, project, version, id order by block_date asc) as token1_balance
        , lead(block_date, 1, current_timestamp) over (partition by blockchain, project, version, id order by block_date asc) as next_day
    from 
    daily_events_final 
),

days as (
    select
        timestamp as day 
    from 
    {{ source('utils','days') }}
    -- bound the calendar to the forward-fill window: the join below only matches days >= the earliest
    -- anchor (block_date), so earlier days can never join. Without this, ~6.4k days of full history get
    -- cross-joined against every anchor row, exploding into a nested-loop scan (the model's top cost).
    -- Every anchor is >= the incremental start minus one day (events are >= the start; the carried-forward
    -- row is min_daily - 1 with min_daily >= the start), so this static bound drops only days no anchor
    -- can reach, without re-running daily_events_final and its two self-scans just to take a min().
    where {{ incremental_predicate("timestamp + interval '1' day") }}
),

tvl_daily as (
    select 
        cast(date_trunc('month', d.day) as date) as block_month
        , cast(date_trunc('day', d.day) as date) as block_date
        , blockchain
        , project
        , version
        , id
        , token0 
        , token1 
        , token0_symbol 
        , token1_symbol 
        , token0_balance_raw 
        , token1_balance_raw 
        , token0_balance
        , token1_balance
        , case 
            when c.block_date = d.day then check_filter
            else 'include'
          end as check_filter
    from 
    daily_cum c
    inner join 
    days d 
        on c.block_date <= d.day 
        and d.day < c.next_day
),

prices as (
    select
        cast(date_trunc('day', minute) as date) as block_date
        , blockchain
        , contract_address
        , max_by(price, minute) as price
    from 
    {{ source('prices','usd_with_native') }}
    where {{ incremental_predicate('minute') }}
    group by 1, 2, 3 
),

prices_day as (
    select
        cast(date_trunc('day', timestamp) as date) as block_date
        , blockchain
        , contract_address
        , price
    from 
    {{ source('prices','day') }}
    where volume is not null 
    and volume > 500000 -- greater than $500k day volume 
    and {{ incremental_predicate('timestamp') }}
),

-- minute price with the >$500k-volume daily price as fallback, resolved once per token-day so each
-- output row probes one lookup per token instead of two. Same rows and values as left-joining prices
-- and prices_day separately: prices is unique per key, and a full join keeps every prices_day match.
prices_fallback as (
    select
        coalesce(p.block_date, pd.block_date) as block_date
        , coalesce(p.blockchain, pd.blockchain) as blockchain
        , coalesce(p.contract_address, pd.contract_address) as contract_address
        , coalesce(p.price, pd.price) as price
    from 
    prices p 
    full outer join 
    prices_day pd 
        on p.contract_address = pd.contract_address 
        and p.block_date = pd.block_date 
        and p.blockchain = pd.blockchain 
)

    select 
        block_month
        , tl.block_date
        , tl.blockchain
        , project
        , version
        , id
        , token0 
        , token1 
        , token0_symbol 
        , token1_symbol 
        , token0_balance_raw 
        , token1_balance_raw 
        , token0_balance
        , token1_balance
        , token0_balance * pa.price as token0_balance_usd
        , token1_balance * pb.price as token1_balance_usd
    from 
    tvl_daily tl 
    left join 
    prices_fallback pa 
        on tl.token0 = pa.contract_address 
        and tl.block_date = pa.block_date 
        and tl.blockchain = pa.blockchain 
    left join 
    prices_fallback pb
        on tl.token1 = pb.contract_address 
        and tl.block_date = pb.block_date 
        and tl.blockchain = pb.blockchain
    where check_filter = 'include'  

{% else %}

with

daily_events as (
    select 
        block_month
        , block_date
        , blockchain
        , project
        , version
        , id
        , token0 
        , token1 
        , token0_symbol 
        , token1_symbol 
        , amount0_raw 
        , amount1_raw 
        , amount0 
        , amount1
    from 
    {{ ref('uniswap_daily_agg_liquidity_events') }}
    {% if target.name == 'ci' %}
    -- bound the CI full-refresh scan so the initial build completes under the 90-min timeout and the
    -- unique_combination_of_columns test runs on real CI data; prod renders without this.
    where block_date >= current_date - interval '14' day
    {% endif %}
),

daily_cum as (
    select 
        * 
        , sum(amount0_raw) over (partition by blockchain, project, version, id order by block_date asc) as token0_balance_raw
        , sum(amount1_raw) over (partition by blockchain, project, version, id order by block_date asc) as token1_balance_raw
        , sum(amount0) over (partition by blockchain, project, version, id order by block_date asc) as token0_balance
        , sum(amount1) over (partition by blockchain, project, version, id order by block_date asc) as token1_balance
        , lead(block_date, 1, current_timestamp) over (partition by blockchain, project, version, id order by block_date asc) as next_day
    from 
    daily_events
),

days as (
    select
        timestamp as day 
    from 
    {{ source('utils','days') }}
    -- bound the calendar to the forward-fill window (see incremental branch); prunes the same
    -- full-history cross-join on a full refresh.
    where timestamp >= (select min(block_date) from daily_events)
),

tvl_daily as (
    select 
        cast(date_trunc('month', d.day) as date) as block_month
        , cast(date_trunc('day', d.day) as date) as block_date
        , blockchain
        , project
        , version
        , id
        , token0 
        , token1 
        , token0_symbol 
        , token1_symbol 
        , token0_balance_raw 
        , token1_balance_raw 
        , token0_balance
        , token1_balance
    from 
    daily_cum c
    inner join 
    days d 
        on c.block_date <= d.day 
        and d.day < c.next_day
),

prices as (
    select
        cast(date_trunc('day', minute) as date) as block_date
        , blockchain
        , contract_address
        , max_by(price, minute) as price
    from 
    {{ source('prices','usd_with_native') }}
    group by 1, 2, 3 
),

prices_day as (
    select
        cast(date_trunc('day', timestamp) as date) as block_date
        , blockchain
        , contract_address
        , price
    from 
    {{ source('prices','day') }}
    where volume is not null 
    and volume > 500000 -- greater than $500k day volume 
)

    select 
        block_month
        , tl.block_date
        , tl.blockchain
        , project
        , version
        , id
        , token0 
        , token1 
        , token0_symbol 
        , token1_symbol 
        , token0_balance_raw 
        , token1_balance_raw 
        , token0_balance
        , token1_balance
        , token0_balance * coalesce(pa.price, pd_a.price) as token0_balance_usd
        , token1_balance * coalesce(pb.price, pd_b.price) as token1_balance_usd
    from 
    tvl_daily tl 
    left join 
    prices pa 
        on tl.token0 = pa.contract_address 
        and tl.block_date = pa.block_date 
        and tl.blockchain = pa.blockchain 
    left join 
    prices pb
        on tl.token1 = pb.contract_address 
        and tl.block_date = pb.block_date 
        and tl.blockchain = pb.blockchain 
    left join 
    prices_day pd_a
        on tl.token0 = pd_a.contract_address 
        and tl.block_date = pd_a.block_date 
        and tl.blockchain = pd_a.blockchain 
    left join 
    prices_day pd_b
        on tl.token1 = pd_b.contract_address 
        and tl.block_date = pd_b.block_date 
        and tl.blockchain = pd_b.blockchain 
{% endif %}

-- trigger refresh 