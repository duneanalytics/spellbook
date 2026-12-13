{#- FLOOR on dex.trades: one row per Trade log of the FloorAmm contract, from raw logs. -#}
{#- BEGIN GENERATED -#}
{% macro floor_evm_consts() %}
{{ return({
    'LAUNCH_CREATED_TOPIC0': '0xe484fc74438ba25825d3967d814e27f10e8dab75644fcc23a8135715ecb7c75e',
    'LAUNCH_LISTED_START': 385,
    'TRADE_IS_BUY_START': 1,
    'TRADE_QUOTE_GROSS_START': 33,
    'TRADE_REFUND_START': 97,
    'TRADE_TOKENS_START': 129,
    'TRADE_KIND_START': 769,
    'TRADE_DATA_BYTES': 992,
    'PROOF_SOLD_TOPIC0': '0x2f98de5567d3e106b30ade6ac0a72704fb436c78fd2dea60ae1e74fe196bdac2',
    'PROOF_BOUGHT_TOPIC0': '0x2b26eaf41fa0217fe35fa7eb1ab33b9536d9032a6f40c60b7060ee297f72517b',
    'PROOF_ZAPPED_TOPIC0': '0x36aa83898fa2c140de53979017b8a1e0fad6877e871af80e44818db5dbe386f8',
    'ROUTERS': {
        'ethereum': ['0x56f22be922ffc9e955169e0673d3ae42b1151995', '0xb7acc822eb51226277b1ac3814e90ba6c71fcfde', '0xf100e263e30aeb5a356558cd685c41ac2c652341'],
        'base': ['0x56f22be922ffc9e955169e0673d3ae42b1151995', '0xb7acc822eb51226277b1ac3814e90ba6c71fcfde', '0xc662617d009fded9ea074ba9e4fafdccffbb7e12', '0xd8329a195f26c27a911b5ce697b11947984dc0d1', '0xd862571b9027df6dfadda6c17786d70329e26982', '0xe4335aac829a788bb6988a372edfe3cda41b0931', '0xf100e202888ee79d13c6c740ee40c747201450e7', '0xf100e263e30aeb5a356558cd685c41ac2c652341', '0xf100e2d2c74861b59de8b2137a9be0cd7119eb22'],
        'bnb': ['0x56f22be922ffc9e955169e0673d3ae42b1151995', '0xb7acc822eb51226277b1ac3814e90ba6c71fcfde', '0xd862571b9027df6dfadda6c17786d70329e26982', '0xe4335aac829a788bb6988a372edfe3cda41b0931', '0xf100e202888ee79d13c6c740ee40c747201450e7', '0xf100e263e30aeb5a356558cd685c41ac2c652341'],
        'arbitrum': ['0x56f22be922ffc9e955169e0673d3ae42b1151995', '0xb7acc822eb51226277b1ac3814e90ba6c71fcfde', '0xf100e263e30aeb5a356558cd685c41ac2c652341'],
        'arc': ['0x56f22be922ffc9e955169e0673d3ae42b1151995', '0xb7acc822eb51226277b1ac3814e90ba6c71fcfde', '0xf100e263e30aeb5a356558cd685c41ac2c652341'],
        'robinhood': ['0x119265957bcadc4ee9c2aaec01008cd9d018c293', '0x4b22d4b3f104d76ab92a2ca4e5e4a08a27f18f52', '0x56f22be922ffc9e955169e0673d3ae42b1151995', '0xb7acc822eb51226277b1ac3814e90ba6c71fcfde', '0xf100e263e30aeb5a356558cd685c41ac2c652341', '0xf100e26b1780c98ff769ea39367870fb54898fa6'],
        'hyperevm': ['0x02e658b2b205f76850cf6d584477a58cd797e46a', '0x119265957bcadc4ee9c2aaec01008cd9d018c293', '0x34c41c05ed27fc8ab0ac21c74c1d4640756563e7', '0x4b22d4b3f104d76ab92a2ca4e5e4a08a27f18f52', '0x58da2a3f4ee02373c2ff130914aa99d987917c8a', '0x782db7e687e16bfe00c9a0ce41a76a7cc507566f', '0x8c2b426b19456d6a15e607c9063544df6a33d119', '0x93ac608aa016271bbb92924c3838a0b550c34ce1', '0xf100e218bbfc3301bd82f548109e0b9cfc7ca204', '0xf100e24da2d7190a6e4819beb4b12d4a81145e46', '0xf100e24e8742838e1632b140025c5238abbe1e33', '0xf100e26b1780c98ff769ea39367870fb54898fa6']
    },
    'TRADE_TOPIC0S': ['0xf13d84552bb2de89213afd3ee8de6d2f901a8ef3c46baecd3ba56d079ec5bbee']
}) }}
{% endmacro %}
{#- END GENERATED -#}

{% macro floor_compatible_trades(blockchain, project, version, floor_amm, start_date) %}
{% set c = floor_evm_consts() %}
{#- launches: launchId (topic1) -> token (topic2), quote (topic3), listed (data word LISTED_WORD). Unlisted launches are out. -#}
with launches as (
    select
        topic1 as launch_id
        , bytearray_substring(topic2, 13, 20) as launch_token
        , bytearray_substring(topic3, 13, 20) as quote_token
    from {{ source(blockchain, 'logs') }}
    where contract_address = {{ floor_amm }}
        and topic0 = {{ c.LAUNCH_CREATED_TOPIC0 }}
        and bytearray_to_uint256(bytearray_substring(data, {{ c.LAUNCH_LISTED_START }}, 32)) = 1
)

, trades as (
    select
        l.block_time
        , l.block_number
        , l.tx_hash
        , l.index as evt_index
        , l.contract_address
        , l.topic1 as launch_id
        , bytearray_substring(l.topic2, 13, 20) as trader
        , bytearray_substring(l.topic3, 13, 20) as recipient
        , bytearray_to_uint256(bytearray_substring(l.data, {{ c.TRADE_IS_BUY_START }}, 32)) as is_buy
        , bytearray_to_uint256(bytearray_substring(l.data, {{ c.TRADE_QUOTE_GROSS_START }}, 32)) as quote_gross
        , bytearray_to_uint256(bytearray_substring(l.data, {{ c.TRADE_REFUND_START }}, 32)) as refund
        , bytearray_to_uint256(bytearray_substring(l.data, {{ c.TRADE_TOKENS_START }}, 32)) as tokens
        , bytearray_to_uint256(bytearray_substring(l.data, {{ c.TRADE_KIND_START }}, 32)) as kind
    from {{ source(blockchain, 'logs') }} as l
    where l.contract_address = {{ floor_amm }}
        and l.topic0 in ({{ c.TRADE_TOPIC0S | join(', ') }})
        and length(l.data) = {{ c.TRADE_DATA_BYTES }}
        and l.block_time >= cast('{{ start_date }}' as timestamp)
        {% if is_incremental() %}
        and {{ incremental_predicate('l.block_time') }}
        {% endif %}
)

{#- the router / zap proofs (Sold, Bought, Zapped), only from the chain's listed FloorRouters (both builds) and FloorZaps -#}
, proofs as (
    select
        p.tx_hash
        , p.index as p_index
        , p.contract_address as emitter
        , case when p.topic0 = {{ c.PROOF_SOLD_TOPIC0 }} then 'sold' when p.topic0 = {{ c.PROOF_BOUGHT_TOPIC0 }} then 'bought' else 'zapped' end as p_kind
        , bytearray_substring(p.topic1, 13, 20) as p_sender
        , bytearray_substring(p.topic2, 13, 20) as p_to
        , p.topic3 as p_launch
    from {{ source(blockchain, 'logs') }} as p
    where p.contract_address in ({{ c.ROUTERS[blockchain] | join(', ') }})
        and p.topic0 in ({{ c.PROOF_SOLD_TOPIC0 }}, {{ c.PROOF_BOUGHT_TOPIC0 }}, {{ c.PROOF_ZAPPED_TOPIC0 }})
        and p.block_time >= cast('{{ start_date }}' as timestamp)
        {% if is_incremental() %}
        and {{ incremental_predicate('p.block_time') }}
        {% endif %}
)

{#- a Trade reads only its own call's proof: the first proof after it in the same transaction by log index, so two router calls in one tx keep their own proofs -#}
, own as (
    select
        t.tx_hash
        , t.evt_index
        , p.emitter
        , p.p_kind
        , p.p_sender
        , p.p_to
        , p.p_launch
        , row_number() over (partition by t.tx_hash, t.evt_index order by p.p_index) as rn
    from trades as t
    inner join proofs as p on p.tx_hash = t.tx_hash and p.p_index > t.evt_index
)

{#- the router resolution, as far as a taker reads it (kinds 1 and 2 read the trader, which no router call changes): a sell of the proof's OWN launch
    (a: new build, trader = the seller, recipient = the router; c: older build, trader = recipient = the router) is paid Sold.to, the seller when the router kept the quote.
    Every other Trade keeps its recipient: a buy's (the person, or the router on a pass-through hop), a hop on another launch (the router's), a foreign emitter's. -#}
, resolved as (
    select
        t.*
        , case
            when o.emitter is null then t.recipient
            when o.p_launch = t.launch_id and o.p_kind = 'sold' and t.is_buy = 0 and t.recipient = o.emitter and t.trader = o.p_sender and t.trader <> o.emitter
                then case when o.p_to = o.emitter then o.p_sender else o.p_to end
            when o.p_launch = t.launch_id and o.emitter = t.trader and o.p_kind = 'sold' and t.is_buy = 0 and t.recipient = t.trader
                then case when o.p_to = o.emitter then o.p_sender else o.p_to end
            else t.recipient
        end as r_recipient
    from trades as t
    left join own as o on o.tx_hash = t.tx_hash and o.evt_index = t.evt_index and o.rn = 1
)

select
    '{{ blockchain }}' as blockchain
    , '{{ project }}' as project
    , '{{ version }}' as version
    , cast(date_trunc('month', t.block_time) as date) as block_month
    , cast(date_trunc('day', t.block_time) as date) as block_date
    , t.block_time
    , t.block_number
    {#- a buy pays the quote (gross less the refund), a sell pays the launch token -#}
    , case when t.is_buy = 1 then t.tokens else t.quote_gross end as token_bought_amount_raw
    , case when t.is_buy = 1 then t.quote_gross - t.refund else t.tokens end as token_sold_amount_raw
    , case when t.is_buy = 1 then lt.launch_token else lt.quote_token end as token_bought_address
    , case when t.is_buy = 1 then lt.quote_token else lt.launch_token end as token_sold_address
    {#- the taker: the payer on kind 1 (the create's Team Buy) and 2 (teamShareBuy, recipient = FloorAmm), else the recipient; both after the router proof (`resolved`) -#}
    , case when t.kind in (1, 2) then t.trader else t.r_recipient end as taker
    , cast(null as varbinary) as maker
    , t.contract_address as project_contract_address
    , t.tx_hash
    , t.evt_index
from resolved as t
inner join launches as lt on lt.launch_id = t.launch_id
{% endmacro %}
