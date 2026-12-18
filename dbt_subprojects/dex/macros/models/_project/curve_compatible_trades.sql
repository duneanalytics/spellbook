{#
    Curve trades on any EVM chain, ported from Echo's Curve module (duneanalytics/echo,
    crates/dex-trades-indexer/src/modules/curve.rs). No pool or token lists.

    Any contract that emits a Curve TokenExchange or TokenExchangeUnderlying event is a candidate
    pool. All four topics share the same first four data words:
    sold_id, tokens_sold, bought_id, tokens_bought.

    curve_compatible_pools builds the (pool, coin_type, coin_index) -> token registry from the
    ERC-20 transfers and native value transfers in the same transaction as each exchange: the sold
    coin moves into the pool and the bought coin moves out of it, for the logged amount. Each
    matching transfer votes for a token and the registry keeps the token with the most votes, so a
    pool shows up as soon as it trades. Contracts whose swaps never match a transfer get no
    registry rows and no trades, which plays the part of Echo's coins() gate.

    version is 'cryptoswap' or 'stableswap', as in Echo. Echo calls gamma(), which reverts on
    stableswap pools; here a pool is cryptoswap when its runtime code (or its proxy implementation's)
    contains the gamma() selector, the same bytecode check Echo runs before the call. This matched
    Echo's label on every pool that traded on 10 chains, 16-22 Nov 2026, and does not depend on the
    incremental window.

    exclude_pools takes SQL returning one column of pool addresses for contracts that emit the
    same events but already have their own dex.trades model (PancakeSwap StableSwap, Ellipsis, Lista).

    ci_start_date bounds the raw scans in CI only (target 'ci'). Keep it before the oldest seed row.
#}

{% macro curve_exchange_logs(blockchain, exclude_pools = none, ci_start_date = '2026-10-01') %}
    select
        l.block_time
        , l.block_date
        , l.block_number
        , l.tx_hash
        , l.index as evt_index
        , l.contract_address as pool
        , bytearray_substring(l.topic1, 13, 20) as taker
        , if(l.topic0 = 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b, 'underlying', 'coin') as coin_type
        , try_cast(bytearray_to_uint256(bytearray_substring(l.data, 1, 32)) as bigint) as sold_id
        , bytearray_to_uint256(bytearray_substring(l.data, 33, 32)) as token_sold_amount_raw
        , try_cast(bytearray_to_uint256(bytearray_substring(l.data, 65, 32)) as bigint) as bought_id
        , bytearray_to_uint256(bytearray_substring(l.data, 97, 32)) as token_bought_amount_raw
    from {{ source(blockchain, 'logs') }} l
    where l.topic0 in (
            0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140 -- TokenExchange (int128 ids)
            , 0xb2e76ae99761dc136e598d4a629bb347eccb9532a5f8bbd72e18467c3c34cc98 -- TokenExchange (uint256 ids)
            , 0x143f1f8e861fbdeddd5b46e844b7d3ac7b86a122f36e8c463859ee6811b1f29c -- TokenExchange (twocrypto-ng / tricrypto-ng, adds fee and price scale)
            , 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b -- TokenExchangeUnderlying
        )
        and bytearray_length(l.data) >= 128
        {% if exclude_pools is not none -%}
        and l.contract_address not in ({{ exclude_pools }})
        {% endif -%}
        {% if target.name == 'ci' -%}
        and l.block_date >= date '{{ ci_start_date }}'
        {% endif -%}
        {% if is_incremental() -%}
        and {{ incremental_predicate('l.block_time') }}
        {% endif -%}
{% endmacro %}


{% macro curve_compatible_pools(
    blockchain = null
    , exclude_pools = none
    , ci_start_date = '2026-10-01'
    )
%}

{#- Trino does not materialize CTEs, so each CTE below is referenced once and logs, ERC-20
    transfers and traces are each scanned a single time. -#}

with exchanges as (
    select
        l.block_time
        , l.block_date
        , l.block_number
        , l.tx_hash
        , l.contract_address as pool
        , if(l.topic0 = 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b, 'underlying', 'coin') as coin_type
        , try_cast(bytearray_to_uint256(bytearray_substring(l.data, 1, 32)) as bigint) as sold_id
        , bytearray_to_uint256(bytearray_substring(l.data, 33, 32)) as sold_amount
        , try_cast(bytearray_to_uint256(bytearray_substring(l.data, 65, 32)) as bigint) as bought_id
        , bytearray_to_uint256(bytearray_substring(l.data, 97, 32)) as bought_amount
    from {{ source(blockchain, 'logs') }} l
    where l.topic0 in (
            0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140 -- TokenExchange (int128 ids)
            , 0xb2e76ae99761dc136e598d4a629bb347eccb9532a5f8bbd72e18467c3c34cc98 -- TokenExchange (uint256 ids)
            , 0x143f1f8e861fbdeddd5b46e844b7d3ac7b86a122f36e8c463859ee6811b1f29c -- TokenExchange (twocrypto-ng / tricrypto-ng)
            , 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b -- TokenExchangeUnderlying
        )
        and bytearray_length(l.data) >= 128
        {% if exclude_pools is not none -%}
        and l.contract_address not in ({{ exclude_pools }})
        {% endif -%}
        {% if target.name == 'ci' -%}
        and l.block_date >= date '{{ ci_start_date }}'
        {% endif -%}
        {% if is_incremental() -%}
        and {{ incremental_predicate('l.block_time') }}
        {% endif -%}
)

, legs as (
    -- one row per leg: the sold coin moves into the pool, the bought coin moves out
    select
        e.pool
        , e.coin_type
        , e.block_time
        , e.block_date
        , e.block_number
        , e.tx_hash
        , leg.coin_index
        , leg.amount
        , leg.direction
    from exchanges e
    cross join unnest(
        array[e.sold_id, e.bought_id]
        , array[e.sold_amount, e.bought_amount]
        , array['in', 'out']
    ) as leg(coin_index, amount, direction)
    where leg.coin_index is not null
        -- a metapool's TokenExchangeUnderlying that sells a base pool coin for coin 0 logs the sold
        -- amount in base pool LP units, so that leg would vote for the LP token; leave it out
        and not (leg.direction = 'in' and e.coin_type = 'underlying' and e.bought_id = 0 and e.sold_id > 0)
)

, transfers as (
    select evt_block_date as block_date, evt_block_number as block_number, evt_tx_hash as tx_hash, contract_address as token, "from", "to", value
    from {{ source('erc20_' ~ blockchain, 'evt_Transfer') }}
    where value > uint256 '0'
        {% if target.name == 'ci' -%}
        and evt_block_date >= date '{{ ci_start_date }}'
        {% endif -%}
        {% if is_incremental() -%}
        and {{ incremental_predicate('evt_block_time') }}
        {% endif -%}

    union all

    select block_date, block_number, tx_hash, 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee as token, "from", "to", value
    from {{ source(blockchain, 'traces') }}
    where value > uint256 '0'
        and success
        and (call_type not in ('delegatecall', 'callcode', 'staticcall') or call_type is null)
        {% if target.name == 'ci' -%}
        and block_date >= date '{{ ci_start_date }}'
        {% endif -%}
        {% if is_incremental() -%}
        and {{ incremental_predicate('block_time') }}
        {% endif -%}
)

-- a leg votes for every token that moved into (sold) or out of (bought) the pool for the logged
-- amount in the same transaction. ERC-20 legs get 2 wei of slack for rebasing tokens such as
-- stETH, whose transfers round down; native legs must match exactly.
, votes as (
    select l.pool, l.coin_type, l.coin_index, t.token, l.block_time
    from legs l
    join transfers t
        on t.block_date = l.block_date
        and t.block_number = l.block_number
        and t.tx_hash = l.tx_hash
    where ((l.direction = 'in' and t."to" = l.pool) or (l.direction = 'out' and t."from" = l.pool))
        and case when t.value >= l.amount then t.value - l.amount else l.amount - t.value end
            <= if(t.token = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee, uint256 '0', uint256 '2')
)

, tallies as (
    select
        pool
        , coin_type
        , coin_index
        , token
        , count(*) as votes
        , min(block_time) as first_seen_time
    from votes
    -- a pool never holds itself; this drops LP mints and burns that happen to share an amount
    where token != pool
    group by 1, 2, 3, 4
)

-- creation_traces is large and carries bytecode, so it always sits on the probe (left) side of a
-- RIGHT JOIN: Trino builds the hash table from the few hundred registry rows and prunes the
-- creation_traces scan with a dynamic filter. As the build side of a LEFT JOIN it would hash
-- the whole table and spill.
, ranked as (
    -- ties come from forwarding tokens, where an old address forwards to a new contract and both
    -- emit Transfer (Monerium EURe on gnosis). Pools register the old address, so prefer the older
    -- contract. The native coin has no creation trace and sorts last.
    select
        ta.*
        , row_number() over (
            partition by ta.pool, ta.coin_type, ta.coin_index
            order by ta.votes desc, ct.block_number asc nulls last, ta.token
        ) as rn
    from {{ source(blockchain, 'creation_traces') }} ct
    right join tallies ta
        on ct.address = ta.token
)

, with_pool_code as (
    select
        r.*
        , pc.code as pool_code
        -- EIP-1167 and Vyper forwarder proxies embed their implementation's address
        , if(
            bytearray_length(pc.code) <= 64 and bytearray_position(pc.code, 0x363d3d373d3d3d363d73) > 0
            , bytearray_substring(pc.code, bytearray_position(pc.code, 0x363d3d373d3d3d363d73) + 10, 20)
        ) as implementation
    from {{ source(blockchain, 'creation_traces') }} pc
    right join ranked r
        on pc.address = r.pool
    where r.rn = 1
)

select
    t.pool
    , t.coin_type
    , t.coin_index
    , t.token
    -- Echo calls gamma(), which reverts on stableswap pools. Here the pool's runtime code (or its
    -- proxy implementation's) must contain the gamma() selector.
    , if(bytearray_position(coalesce(impl.code, t.pool_code), 0xb1373929) > 0, 'cryptoswap', 'stableswap') as version
    , t.first_seen_time
from {{ source(blockchain, 'creation_traces') }} impl
right join with_pool_code t
    on impl.address = t.implementation
{% if is_incremental() -%}
-- coins are fixed at deploy, so keep the first resolution of each index
left join {{ this }} existing
    on existing.pool = t.pool
    and existing.coin_type = t.coin_type
    and existing.coin_index = t.coin_index
where existing.pool is null
{% endif %}

{% endmacro %}


{% macro curve_compatible_trades(
    blockchain = null
    , pools_model = null
    , wrapped_native_address = null
    , exclude_pools = none
    , ci_start_date = '2026-10-01'
    , project = 'curve'
    )
%}

with exchanges as (
    {{ curve_exchange_logs(blockchain, exclude_pools, ci_start_date) }}
)

, mapped as (
    select
        e.*
        , s.version
        -- native coins are recorded as 0xeeee...; map them to the wrapped native token so they price
        , if(b.token = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee, {{ wrapped_native_address }}, b.token) as token_bought_address
        , if(s.token = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee, {{ wrapped_native_address }}, s.token) as token_sold_address
    from exchanges e
    join {{ pools_model }} s
        on s.pool = e.pool
        and s.coin_type = e.coin_type
        and s.coin_index = e.sold_id
    join {{ pools_model }} b
        on b.pool = e.pool
        and b.coin_type = e.coin_type
        and b.coin_index = e.bought_id
)

select
    '{{ blockchain }}' as blockchain
    , '{{ project }}' as project
    , m.version
    , cast(date_trunc('month', m.block_time) as date) as block_month
    , cast(date_trunc('day', m.block_time) as date) as block_date
    , m.block_time
    , m.block_number
    , m.token_bought_amount_raw
    -- TokenExchangeUnderlying on a metapool that buys coin 0 with a base pool coin logs the sold
    -- amount in base pool LP units (18 decimals). Rescale with integer division; power(10, n) is
    -- exact as a double for n <= 18, so the cast to uint256 loses nothing.
    , case
        when m.coin_type = 'underlying' and m.bought_id = 0 and m.sold_id > 0 and erc20_sold.decimals between 0 and 18
            then m.token_sold_amount_raw / cast(power(10, 18 - erc20_sold.decimals) as uint256)
        else m.token_sold_amount_raw
    end as token_sold_amount_raw
    , m.token_bought_address
    , m.token_sold_address
    , m.taker
    , cast(null as varbinary) as maker
    , m.pool as project_contract_address
    , m.tx_hash
    , m.evt_index
from mapped m
left join {{ source('tokens', 'erc20') }} erc20_sold
    on erc20_sold.blockchain = '{{ blockchain }}'
    and erc20_sold.contract_address = m.token_sold_address

{% endmacro %}
