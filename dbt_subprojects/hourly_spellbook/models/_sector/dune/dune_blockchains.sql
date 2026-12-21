{{ config(
        schema='dune',
        alias = 'blockchains',
        materialized = 'view',
        post_hook = '{{ hide_spells() }}')
}}


select 
        name
        ,display_name
        ,cast(chain_id as integer) as chain_id
        ,protocol
        ,token_address
        ,token_symbol
        ,token_decimals
        ,decoding_enabled
        ,start_date
from {{ source('dune', 'core_blockchains') }}
