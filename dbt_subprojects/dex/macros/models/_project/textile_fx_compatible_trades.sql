{#
    Textile FX: an RFQ venue that settles signed maker quotes through its own deployment of the
    UniswapX LimitOrderReactor (https://docs.textilecredit.com/protocol/address-book).

    Roles differ from UniswapX: the order signer (the reactor's `swapper`, topic3 of Fill) is the
    market maker, and the user who executes the quote is the `filler` (topic2). When a quote fills
    from an Operator Vault, the filler is the chain's VaultOrderExecutor and the user is tx_from.

    Legs come from ERC-20 transfers in the same transaction:
      - token_bought (by the taker): the order input, swapper -> filler. The reactor pulls every
        order input of a batch before the first Fill, so inputs are matched to fills by rank per swapper.
      - token_sold (by the taker): the order outputs, filler -> swapper plus the fee leg in the same
        token, transferred after the previous Fill of the transaction and before this Fill.

    ci_start_date bounds the scans in CI only (target 'ci'). Keep it before the oldest seed row.
#}

{% macro textile_fx_compatible_trades(
    blockchain = null
    , reactor_address = null
    , vault_executor_address = null
    , start_date = null
    , ci_start_date = '2026-10-01'
    , project = 'textile'
    , version = '1'
    )
%}

with fills as (
    select
        block_date
        , block_time
        , block_number
        , tx_hash
        , tx_from
        , index as evt_index
        , contract_address
        , bytearray_substring(topic2, 13, 20) as filler
        , bytearray_substring(topic3, 13, 20) as swapper
        , lag(index, 1, -1) over (partition by tx_hash order by index) as prev_fill_index
        , max(index) over (partition by tx_hash) as last_fill_index
        , row_number() over (partition by tx_hash, topic3 order by index) as swapper_fill_rank
    from {{ source(blockchain, 'logs') }}
    where contract_address = {{ reactor_address }}
        and topic0 = 0x78ad7ec0e9f89e74012afa58738b6b661c024cb0fd185ee2f616c0a28924bd66 -- Fill
        and block_date >= date '{{ start_date }}'
        {% if target.name == 'ci' -%}
        and block_date >= date '{{ ci_start_date }}'
        {% endif -%}
        {% if is_incremental() -%}
        and {{ incremental_predicate('block_time') }}
        {% endif -%}
)

, transfers as (
    select
        t.evt_block_date as block_date
        , t.evt_tx_hash as tx_hash
        , t.evt_index
        , t."from"
        , t.to
        , t.contract_address as token
        , t.value
    from {{ source('erc20_' + blockchain, 'evt_Transfer') }} t
    join (select distinct block_date, tx_hash from fills) ft
        on ft.block_date = t.evt_block_date
        and ft.tx_hash = t.evt_tx_hash
    where t.evt_block_date >= date '{{ start_date }}'
        and t.value > uint256 '0'
        {% if target.name == 'ci' -%}
        and t.evt_block_date >= date '{{ ci_start_date }}'
        {% endif -%}
        {% if is_incremental() -%}
        and {{ incremental_predicate('t.evt_block_time') }}
        {% endif -%}
)

, order_pairs as (
    select distinct tx_hash, block_date, filler, swapper, last_fill_index
    from fills
)

, inputs as (
    select
        t.tx_hash
        , t."from" as swapper
        , t.token
        , t.value
        , row_number() over (partition by t.tx_hash, t."from" order by t.evt_index) as input_rank
    from transfers t
    join order_pairs p
        on p.block_date = t.block_date
        and p.tx_hash = t.tx_hash
        and p.swapper = t."from"
        and p.filler = t.to
        and t.evt_index < p.last_fill_index
)

, outputs as (
    select
        f.tx_hash
        , f.evt_index as fill_index
        , t.token
        , t.value
        , max_by(t.token, t.to = f.swapper) over (partition by f.tx_hash, f.evt_index) as swapper_token
        , bool_or(t.to = f.swapper) over (partition by f.tx_hash, f.evt_index) as has_swapper_leg
    from fills f
    join transfers t
        on t.block_date = f.block_date
        and t.tx_hash = f.tx_hash
        and t."from" = f.filler
        and t.evt_index > f.prev_fill_index
        and t.evt_index < f.evt_index
)

, sold as (
    select tx_hash, fill_index, token, sum(value) as amount
    from outputs
    where has_swapper_leg
        and token = swapper_token
    group by 1, 2, 3
)

select
    '{{ blockchain }}' as blockchain
    , '{{ project }}' as project
    , '{{ version }}' as version
    , cast(date_trunc('month', f.block_time) as date) as block_month
    , cast(date_trunc('day', f.block_time) as date) as block_date
    , f.block_time
    , f.block_number
    , i.value as token_bought_amount_raw
    , s.amount as token_sold_amount_raw
    , i.token as token_bought_address
    , s.token as token_sold_address
    , case
        {% if vault_executor_address is not none -%}
        when f.filler = {{ vault_executor_address }} then f.tx_from
        {% endif -%}
        else f.filler
    end as taker
    , f.swapper as maker
    , f.contract_address as project_contract_address
    , f.tx_hash
    , f.evt_index
from fills f
join inputs i
    on i.tx_hash = f.tx_hash
    and i.swapper = f.swapper
    and i.input_rank = f.swapper_fill_rank
join sold s
    on s.tx_hash = f.tx_hash
    and s.fill_index = f.evt_index
where i.token != s.token -- a handful of same-token fills are inventory moves, not trades

{% endmacro %}
