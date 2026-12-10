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

    version is 'cryptoswap' or 'stableswap', as in Echo. Echo calls gamma(); SQL can't, so a pool
    counts as cryptoswap once it emits one of the liquidity or fee events that only cryptoswap
    pools emit (their signatures differ from the stableswap ones). Checked against Echo's label on
    every pool that traded on ethereum, optimism, bnb, polygon, base and arbitrum, 16-22 Nov 2026.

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

{#- Trino does not materialize CTEs, so every CTE below is referenced once: logs, transfers
    and traces are each scanned a single time. -#}

with pool_logs as (
    -- exchange events and cryptoswap-only events in one scan; is_crypto flags the pool's version
    select
        l.block_time
        , l.block_date
        , l.block_number
        , l.tx_hash
        , l.contract_address as pool
        , l.topic0
        , l.data
        , bool_or(l.topic0 in (
            0x6059a38198b1dc42b3791087d1ff0fbd72b3179553c25f678cd246f52ffaaf59 -- ClaimAdminFee(address,uint256)
            , 0x3bbd5f2f4711532d6e9ee88dfdf2f1468e9a4c3ae5e14d2e1a67bf4242d008d0 -- ClaimAdminFee(address,uint256[2])
            , 0x540ab385f9b5d450a27404172caade516b3ba3f4be88239ac56a2ad1de2a1f5a -- AddLiquidity(address,uint256[2],uint256,uint256)
            , 0x7196cbf63df1f2ec20638e683ebe51d18260be510592ee1e2efe3f3cfd4c33e9 -- AddLiquidity(address,uint256[2],uint256,uint256,uint256)
            , 0x0e1f3c59f25a027e14a3f55c68245d22089c42b1dcd09f123a11d4af3c0d6f72 -- AddLiquidity(address,address,uint256[2],uint256,uint256,uint256)
            , 0x96b486485420b963edd3fdec0b0195730035600feb7de6f544383d7950fa97ee -- AddLiquidity(address,uint256[3],uint256,uint256)
            , 0xe1b60455bd9e33720b547f60e4e0cfbf1252d0f2ee0147d53029945f39fe3c1a -- AddLiquidity(address,uint256[3],uint256,uint256,uint256)
            , 0xdd3c0336a16f1b64f172b7bb0dad5b2b3c7c76f91e8c4aafd6aae60dce800153 -- RemoveLiquidity(address,uint256[2],uint256)
            , 0xd6cc314a0b1e3b2579f8e64248e82434072e8271290eef8ad0886709304195f5 -- RemoveLiquidity(address,uint256[3],uint256)
            , 0xe200e24d4a4c7cd367dd9befe394dc8a14e6d58c88ff5e2f512d65a9e0aa9c5c -- RemoveLiquidityOne(address,uint256,uint256,uint256,uint256,uint256)
            , 0x22f9ea3e7d7b113cb423896d2e121f96a66c17814ac7f63d69096769fa3e2a55 -- RemoveLiquidityImbalance(address,uint256,uint256[2],uint256,uint256)
            , 0xc05458c16b884817a70d3d18223db5fe4adb4cb541a5573bef0daae7a6f20542 -- Donation(address,uint256[2])
            , 0x78e81206388ab3ee5e73c68b87da16f8cc8968c831d517adec68a516c75d09b0 -- cryptoswap-only, signature not in Dune's ABI table
            , 0xd8c40ef62d8608ade62e6c2363caa4cc6909f666deb8c973df9113c41e32950f -- cryptoswap-only, signature not in Dune's ABI table
        )) over (partition by l.contract_address) as is_crypto
    from {{ source(blockchain, 'logs') }} l
    where l.topic0 in (
            0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140 -- TokenExchange (int128 ids)
            , 0xb2e76ae99761dc136e598d4a629bb347eccb9532a5f8bbd72e18467c3c34cc98 -- TokenExchange (uint256 ids)
            , 0x143f1f8e861fbdeddd5b46e844b7d3ac7b86a122f36e8c463859ee6811b1f29c -- TokenExchange (twocrypto-ng / tricrypto-ng)
            , 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b -- TokenExchangeUnderlying
            , 0x6059a38198b1dc42b3791087d1ff0fbd72b3179553c25f678cd246f52ffaaf59 -- ClaimAdminFee(address,uint256)
            , 0x3bbd5f2f4711532d6e9ee88dfdf2f1468e9a4c3ae5e14d2e1a67bf4242d008d0 -- ClaimAdminFee(address,uint256[2])
            , 0x540ab385f9b5d450a27404172caade516b3ba3f4be88239ac56a2ad1de2a1f5a -- AddLiquidity(address,uint256[2],uint256,uint256)
            , 0x7196cbf63df1f2ec20638e683ebe51d18260be510592ee1e2efe3f3cfd4c33e9 -- AddLiquidity(address,uint256[2],uint256,uint256,uint256)
            , 0x0e1f3c59f25a027e14a3f55c68245d22089c42b1dcd09f123a11d4af3c0d6f72 -- AddLiquidity(address,address,uint256[2],uint256,uint256,uint256)
            , 0x96b486485420b963edd3fdec0b0195730035600feb7de6f544383d7950fa97ee -- AddLiquidity(address,uint256[3],uint256,uint256)
            , 0xe1b60455bd9e33720b547f60e4e0cfbf1252d0f2ee0147d53029945f39fe3c1a -- AddLiquidity(address,uint256[3],uint256,uint256,uint256)
            , 0xdd3c0336a16f1b64f172b7bb0dad5b2b3c7c76f91e8c4aafd6aae60dce800153 -- RemoveLiquidity(address,uint256[2],uint256)
            , 0xd6cc314a0b1e3b2579f8e64248e82434072e8271290eef8ad0886709304195f5 -- RemoveLiquidity(address,uint256[3],uint256)
            , 0xe200e24d4a4c7cd367dd9befe394dc8a14e6d58c88ff5e2f512d65a9e0aa9c5c -- RemoveLiquidityOne(address,uint256,uint256,uint256,uint256,uint256)
            , 0x22f9ea3e7d7b113cb423896d2e121f96a66c17814ac7f63d69096769fa3e2a55 -- RemoveLiquidityImbalance(address,uint256,uint256[2],uint256,uint256)
            , 0xc05458c16b884817a70d3d18223db5fe4adb4cb541a5573bef0daae7a6f20542 -- Donation(address,uint256[2])
            , 0x78e81206388ab3ee5e73c68b87da16f8cc8968c831d517adec68a516c75d09b0 -- cryptoswap-only, signature not in Dune's ABI table
            , 0xd8c40ef62d8608ade62e6c2363caa4cc6909f666deb8c973df9113c41e32950f -- cryptoswap-only, signature not in Dune's ABI table
        )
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

, exchanges as (
    select
        block_time
        , block_date
        , block_number
        , tx_hash
        , pool
        , is_crypto
        , if(topic0 = 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b, 'underlying', 'coin') as coin_type
        , try_cast(bytearray_to_uint256(bytearray_substring(data, 1, 32)) as bigint) as sold_id
        , bytearray_to_uint256(bytearray_substring(data, 33, 32)) as sold_amount
        , try_cast(bytearray_to_uint256(bytearray_substring(data, 65, 32)) as bigint) as bought_id
        , bytearray_to_uint256(bytearray_substring(data, 97, 32)) as bought_amount
    from pool_logs
    where topic0 in (
            0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140
            , 0xb2e76ae99761dc136e598d4a629bb347eccb9532a5f8bbd72e18467c3c34cc98
            , 0x143f1f8e861fbdeddd5b46e844b7d3ac7b86a122f36e8c463859ee6811b1f29c
            , 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b
        )
        and bytearray_length(data) >= 128
)

, legs as (
    -- one row per leg: the sold coin moves into the pool, the bought coin moves out
    select
        e.pool
        , e.coin_type
        , e.is_crypto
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
    select l.pool, l.coin_type, l.coin_index, t.token, l.is_crypto, l.block_time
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
        , bool_or(is_crypto) as is_crypto
        , count(*) as votes
        , min(block_time) as first_seen_time
    from votes
    -- a pool never holds itself; this drops LP mints and burns that happen to share an amount
    where token != pool
    group by 1, 2, 3, 4
)

{% if is_incremental() -%}
, existing_pools as (
    select pool, max(version) as version
    from {{ this }}
    group by 1
)
{% endif -%}

select
    t.pool
    , t.coin_type
    , t.coin_index
    , t.token
    {% if is_incremental() -%}
    -- a pool keeps the version it was first registered with
    , coalesce(ep.version, if(t.is_crypto, 'cryptoswap', 'stableswap')) as version
    {% else -%}
    , if(t.is_crypto, 'cryptoswap', 'stableswap') as version
    {% endif -%}
    , t.first_seen_time
from (
    -- ties come from forwarding tokens, where an old address forwards to a new contract and both
    -- emit Transfer (Monerium EURe on gnosis). Pools register the old address, so prefer the older
    -- contract. The native coin has no creation trace and sorts last.
    select
        ta.*
        , row_number() over (
            partition by ta.pool, ta.coin_type, ta.coin_index
            order by ta.votes desc, ct.block_number asc nulls last, ta.token
        ) as rn
    from tallies ta
    left join {{ source(blockchain, 'creation_traces') }} ct
        on ct.address = ta.token
) t
{% if is_incremental() -%}
left join existing_pools ep
    on ep.pool = t.pool
-- coins are fixed at deploy, so keep the first resolution of each index
left join {{ this }} existing
    on existing.pool = t.pool
    and existing.coin_type = t.coin_type
    and existing.coin_index = t.coin_index
where t.rn = 1
    and existing.pool is null
{% else -%}
where t.rn = 1
{% endif -%}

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
