{#
    Curve on chains where pools are decoded under many contract names.

    curve_compatible_pools builds a (pool, coin_type, coin_index) -> token registry from:
      - coins_calls:    list of (relation, index column) for decoded <pool>_call_coins tables
      - deploy_calls:   factory deploy_plain_pool / deploy_pool calls (_coins, output_0)
      - metapool_calls: factory deploy_metapool calls (_coin, _base_pool, output_0)
      - deploy_events:  factory *PoolDeployed events that carry (pool, coins)
    coin_type 'coin' maps TokenExchange ids; 'underlying' maps TokenExchangeUnderlying ids
    on factory metapools (index 0 = metapool coin, index n = base pool coin n-1).
    A metapool's coin index 1 (the base pool LP token) only comes from coins() calls,
    because older base pools use an LP token address that differs from the pool.

    curve_compatible_trades reads the four TokenExchange topics from raw logs for every
    pool in the registry. All four share the same first four data words:
    sold_id, tokens_sold, bought_id, tokens_bought. Amounts are emitted in token units.

    ci_start_date bounds the raw log scan in CI only (target 'ci'). Keep it before the oldest seed row.
#}

{% macro curve_compatible_pools(
    coins_calls = []
    , deploy_calls = []
    , metapool_calls = []
    , deploy_events = []
    )
%}

{%- set parts = [] -%}

{%- for rel, idx in coins_calls -%}
{%- set part -%}
    select
        contract_address as pool
        , 'coin' as coin_type
        , try_cast({{ idx }} as bigint) as coin_index
        , output_0 as token
        , 1 as priority
        , call_block_time as block_time
    from {{ rel }}
    where call_success
        and output_0 is not null
        {% if is_incremental() -%}
        and {{ incremental_predicate('call_block_time') }}
        {% endif -%}
{%- endset -%}
{%- do parts.append(part) -%}
{%- endfor -%}

{%- for rel in deploy_calls -%}
{%- set part -%}
    select
        c.output_0 as pool
        , 'coin' as coin_type
        , t.idx - 1 as coin_index
        , t.token
        , 2 as priority
        , c.call_block_time as block_time
    from {{ rel }} c
    cross join unnest(c._coins) with ordinality as t(token, idx)
    where c.call_success
        and c.output_0 is not null
        and t.token != 0x0000000000000000000000000000000000000000
        {% if is_incremental() -%}
        and {{ incremental_predicate('c.call_block_time') }}
        {% endif -%}
{%- endset -%}
{%- do parts.append(part) -%}
{%- endfor -%}

{%- for rel in deploy_events -%}
{%- set part -%}
    select
        e.pool
        , 'coin' as coin_type
        , t.idx - 1 as coin_index
        , t.token
        , 2 as priority
        , e.evt_block_time as block_time
    from {{ rel }} e
    cross join unnest(e.coins) with ordinality as t(token, idx)
    where e.pool is not null
        and t.token != 0x0000000000000000000000000000000000000000
        {% if is_incremental() -%}
        and {{ incremental_predicate('e.evt_block_time') }}
        {% endif -%}
{%- endset -%}
{%- do parts.append(part) -%}
{%- endfor -%}

{%- for rel in metapool_calls -%}
{%- set part -%}
    select
        c.output_0 as pool
        , 'coin' as coin_type
        , cast(0 as bigint) as coin_index
        , c._coin as token
        , 2 as priority
        , c.call_block_time as block_time
    from {{ rel }} c
    where c.call_success
        and c.output_0 is not null
        {% if is_incremental() -%}
        and {{ incremental_predicate('c.call_block_time') }}
        {% endif -%}
{%- endset -%}
{%- do parts.append(part) -%}
{%- endfor -%}

with new_coins as (
    {{ parts | join('\n    union all\n') }}
)

{%- if metapool_calls | length > 0 %}
, metapools as (
    {% for rel in metapool_calls -%}
    select c.output_0 as pool, c._coin as coin, c._base_pool as base_pool, c.call_block_time as block_time
    from {{ rel }} c
    where c.call_success
        and c.output_0 is not null
        {% if is_incremental() -%}
        and {{ incremental_predicate('c.call_block_time') }}
        {% endif -%}
    {% if not loop.last %}
    union all
    {% endif %}
    {%- endfor %}
)
, base_pool_coins as (
    -- base pools are usually deployed long before their metapools, so read already-registered coins too
    select pool, coin_index, token from new_coins where coin_type = 'coin'
    {% if is_incremental() -%}
    union all
    select pool, coin_index, token from {{ this }} where coin_type = 'coin'
    {% endif -%}
)
, underlying as (
    select pool, 'underlying' as coin_type, cast(0 as bigint) as coin_index, coin as token, 2 as priority, block_time
    from metapools
    union all
    select distinct m.pool, 'underlying' as coin_type, b.coin_index + 1 as coin_index, b.token, 2 as priority, m.block_time
    from metapools m
    join base_pool_coins b on b.pool = m.base_pool
)
{%- endif %}

, all_coins as (
    select pool, coin_type, coin_index, token, priority, block_time from new_coins
    {%- if metapool_calls | length > 0 %}
    union all
    select pool, coin_type, coin_index, token, priority, block_time from underlying
    {%- endif %}
)

select
    pool
    , coin_type
    , coin_index
    , token
    , block_time as first_seen_time
from (
    select
        *
        , row_number() over (partition by pool, coin_type, coin_index order by priority, block_time) as rn
    from all_coins
    where coin_index is not null
        and coin_index >= 0
        and token is not null
)
where rn = 1

{% endmacro %}


{% macro curve_compatible_trades(
    blockchain = null
    , pools_model = null
    , wrapped_native_address = null
    , ci_start_date = '2026-10-01'
    , project = 'curve'
    , version = '1'
    )
%}

with exchanges as (
    select
        l.block_time
        , l.block_number
        , l.tx_hash
        , l.index as evt_index
        , l.contract_address as pool
        , bytearray_substring(l.topic1, 13, 20) as taker
        , case
            when l.topic0 = 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b then 'underlying'
            else 'coin'
        end as coin_type
        , try_cast(bytearray_to_uint256(bytearray_substring(l.data, 1, 32)) as bigint) as sold_id
        , bytearray_to_uint256(bytearray_substring(l.data, 33, 32)) as token_sold_amount_raw
        , try_cast(bytearray_to_uint256(bytearray_substring(l.data, 65, 32)) as bigint) as bought_id
        , bytearray_to_uint256(bytearray_substring(l.data, 97, 32)) as token_bought_amount_raw
    from {{ source(blockchain, 'logs') }} l
    where l.topic0 in (
            0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140 -- TokenExchange (stableswap, int128 ids)
            , 0xb2e76ae99761dc136e598d4a629bb347eccb9532a5f8bbd72e18467c3c34cc98 -- TokenExchange (cryptoswap, uint256 ids)
            , 0x143f1f8e861fbdeddd5b46e844b7d3ac7b86a122f36e8c463859ee6811b1f29c -- TokenExchange (twocrypto-ng / tricrypto-ng, adds fee and price scale)
            , 0xd013ca23e77a65003c2c659c5442c00c805371b7fc1ebd4c206c41d1536bd90b -- TokenExchangeUnderlying
        )
        and l.contract_address in (select pool from {{ pools_model }})
        {% if target.name == 'ci' -%}
        and l.block_date >= date '{{ ci_start_date }}'
        {% endif -%}
        {% if is_incremental() -%}
        and {{ incremental_predicate('l.block_time') }}
        {% endif -%}
)

, mapped as (
    select
        e.*
        -- native coins are listed as 0xeeee...; map them to the wrapped native token so they price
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
    , '{{ version }}' as version
    , cast(date_trunc('month', m.block_time) as date) as block_month
    , cast(date_trunc('day', m.block_time) as date) as block_date
    , m.block_time
    , m.block_number
    , m.token_bought_amount_raw
    -- TokenExchangeUnderlying on a metapool that buys coin 0 with a base pool coin reports the
    -- sold amount in base pool LP units (18 decimals), as in curve_ethereum_base_trades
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
