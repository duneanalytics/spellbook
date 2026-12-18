{% set blockchain = 'opbnb' %}

{{ config(
        schema = 'tokens_' + blockchain
        , alias = 'net_transfers_daily_asset'
        , materialized = 'incremental'
        , file_format = 'delta'
        , incremental_strategy = 'merge'
        , unique_key = ['blockchain', 'block_date', 'contract_address']
        , incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_date')]
        )
}}

with transfers as (
    select
        blockchain
        , block_date
        , coalesce(contract_address, {{ var('ETH_ERC20_ADDRESS') }}) as contract_address
        , symbol
        , amount_usd
        -- Unpriced transfers contribute no USD. Avoid grouping them by wallet.
        , case when amount_usd is not null then "from" end as sender
        , case when amount_usd is not null then "to" end as recipient
    from {{ source('tokens_' ~ blockchain, 'transfers') }}
    where blockchain = '{{ blockchain }}'
    {% if is_incremental() -%}
        and {{ incremental_predicate('block_date') }}
    {% endif -%}
), net_transfers as (
    select
        blockchain
        , block_date
        , contract_address
        , symbol
        , address
        , coalesce(sum(amount_usd) filter (where direction = 2), 0)
            - coalesce(sum(amount_usd) filter (where direction = 1), 0) as net_transfer_amount_usd
    from transfers
    cross join unnest(array[sender, recipient]) with ordinality as u(address, direction)
    group by 1, 2, 3, 4, 5
)

select
    blockchain
    , block_date
    , contract_address
    , symbol
    , sum(net_transfer_amount_usd) as net_transfer_amount_usd
from net_transfers
where net_transfer_amount_usd > 0
group by 1, 2, 3, 4
