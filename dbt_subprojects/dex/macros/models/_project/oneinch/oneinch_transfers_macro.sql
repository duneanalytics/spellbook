{%- macro
    oneinch_transfers_macro(
        blockchain,
        streams
    )
-%}

{%- set wrapper = blockchain.wrapped_native_token_address -%}
{%- set nsymbol = blockchain.native_token_symbol -%}
{%- set same = '0x0000000000000000000000000000000000000000, 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' -%}
{#- chains onboarded to the legacy tokens schema expose transfers_from_traces; newer chains (e.g. robinhood) expose base_transfers instead -#}
{%- set transfers_from_traces = blockchain.get('transfers_from_traces', true) -%}
{#- transfers_from_traces is a view that joins tokens and prices to these two tables; read them directly, as only raw transfer columns are needed here -#}
{%- set transfers_tables = ['transfers_from_traces_base', 'transfers_from_traces_base_wrapper_deposits'] if transfers_from_traces else ['base_transfers'] -%}



with

calls as (
    select *
        , array_agg(call_trace_address) over(partition by block_number, tx_hash) as call_trace_addresses -- need all streams for this
    from (
        {%- for stream in streams %}
        -- STREAM: {{ stream }} --
            {% set date_from = stream.start %}
            select
                block_number
                , block_month
                , block_date
                , tx_hash
                , call_trace_address
                , call_to
                , protocol
                , contract_name
                , call_method
                , call_selector
            from {{ ref('oneinch_' + blockchain.name + '_' + stream.name + '_raw_calls') }}
            where true
                and call_success
                and block_time >= timestamp '{{ date_from }}' -- it is only needed for simple/easy dates
                {% if is_incremental() -%} and {{ incremental_predicate('block_time') }} {%- endif %}
            
            {% if not loop.last -%} union all {%- endif %}
        {%- endfor %}
    )
)

{% if blockchain.atokens %}, atokens as (
    select
        contract_address -- atoken_address
        , max_by(underlyingAsset, evt_block_time) as underlying_address
        , max_by(aTokenSymbol, evt_block_time) as atoken_symbol
    from {{ source('aave_v3_' + blockchain.name, 'AToken_evt_Initialized') }}
    where underlyingAsset is not null
    group by 1 -- take the latest event only
){%- endif %}

, merging as (
    select
        blockchain
        , block_number
        , block_time
        , tx_hash
        , call_trace_address
        , call_to
        , protocol
        , contract_name
        , call_method
        , call_selector
        {%- if transfers_from_traces %}
        , trace_address as transfer_trace_address
        {%- else %}
        , coalesce(trace_address, array[-1, evt_index]) as transfer_trace_address -- event-based transfers in base_transfers have no trace_address; build a unique non-null pseudo trace from evt_index (real traces never contain negative elements)
        {%- endif %}
        , contract_address as transfer_contract_address -- original
        , if(token_standard = 'native', {{ wrapper }}, {% if blockchain.atokens %}coalesce(underlying_address, contract_address){% else %}contract_address{% endif %}) as contract_address
        , if(token_standard = 'native', {{ nsymbol }}{% if blockchain.atokens %}, atoken_symbol{% endif %}) as _symbol
        , if(token_standard = 'native', array_union(array[{{ same }}, {{ wrapper }}], array[contract_address]), array[contract_address]) as same
        , amount_raw as amount
        , "from" as transfer_from
        , "to" as transfer_to
        , date_trunc('minute', block_time) as minute
        , block_date
        {%- if transfers_from_traces %}
        , slice(trace_address, 1, cardinality(call_trace_address)) = call_trace_address as nested -- nested transfers only
        , reduce(call_trace_addresses, call_trace_address, (r, x) -> if(slice(trace_address, 1, cardinality(x)) = x and x > r, x, r), r -> r) = call_trace_address as related -- transfers related to the call only, i.e. without transfers in nested calls
        {%- else %}
        {#- event-based transfers can't be placed in the call subtree; attribute them to the call only when all tracked calls of the tx are within this call's subtree (i.e. the call is the outermost one), so sibling calls in batched txs are never cross-attributed -#}
        , coalesce(
            slice(trace_address, 1, cardinality(call_trace_address)) = call_trace_address
            , all_match(call_trace_addresses, x -> slice(x, 1, cardinality(call_trace_address)) = call_trace_address)
        ) as nested -- nested transfers only
        , if(trace_address is not null
            , reduce(call_trace_addresses, call_trace_address, (r, x) -> if(slice(trace_address, 1, cardinality(x)) = x and x > r, x, r), r -> r) = call_trace_address
            , all_match(call_trace_addresses, x -> slice(x, 1, cardinality(call_trace_address)) = call_trace_address)
        ) as related -- transfers related to the call only, i.e. without transfers in nested calls
        {%- endif %}
    from calls
    join (
        {%- for transfers_table in transfers_tables %}
        select
            blockchain
            , block_month
            , block_date
            , block_time
            , block_number
            , tx_hash
            , trace_address
            {%- if not transfers_from_traces %}
            , evt_index
            {%- endif %}
            , token_standard
            , contract_address
            , amount_raw
            , "from"
            , "to"
        from {{ source('tokens_' + blockchain.name, transfers_table) }}
        {% if not loop.last -%} union all {%- endif %}
        {%- endfor %}
    ) using(block_month, block_date, block_number, tx_hash)
    {% if blockchain.atokens %}left join atokens using(contract_address){% endif %}
)

, tokens as (
    select
        contract_address
        , symbol as token_symbol
        , decimals as token_decimals
    from {{ source('tokens', 'erc20') }}
    where blockchain = '{{ blockchain.name }}'
)

, prices as (
    select
        contract_address
        , minute
        , price
        , decimals
        , symbol
    from {{ source('prices', 'usd') }}
    where true
        and blockchain = '{{ blockchain.name }}'
        and minute >= least({% for stream in streams %}date('{{ stream.start }}'){% if not loop.last %}, {% endif %}{% endfor %})
        {% if is_incremental() -%} and {{ incremental_predicate('minute') }} {%- endif %}
)

, trusted_tokens as (
    select
        contract_address
        , true as trusted
    from {{ source('prices', 'trusted_tokens') }}
    where blockchain = '{{ blockchain.name }}'
    group by 1, 2
)

-- output --

select 
    blockchain
    , block_number
    , block_time
    , tx_hash
    , call_trace_address
    , call_selector
    , call_method
    , call_to
    , protocol
    , contract_name
    , transfer_trace_address
    , transfer_contract_address
    , transfer_from
    , transfer_to
    , coalesce(_symbol, symbol, token_symbol) as transfer_symbol
    , amount as transfer_amount
    , amount * price / pow(10, coalesce(token_decimals, decimals)) as transfer_amount_usd
    , coalesce(token_decimals, decimals) as transfer_decimals
    , coalesce(trusted, false) as trusted
    , nested
    , related
    , same
    , price
    , block_date
    , date(date_trunc('month', block_time)) as block_month
    , sha1(to_utf8(concat_ws('|'
        , blockchain
        , cast(tx_hash as varchar)
        , array_join(transfer_trace_address, ',')
        , cast(contract_address as varchar)
    ))) as transfer_id
    , sha1(to_utf8(concat_ws('|'
        , blockchain
        , cast(tx_hash as varchar)
        , array_join(call_trace_address, ',')
        , array_join(transfer_trace_address, ',')
        , cast(contract_address as varchar)
    ))) as unique_key
from merging
left join prices using(contract_address, minute)
left join tokens using(contract_address)
left join trusted_tokens using(contract_address)

{%- endmacro -%}
