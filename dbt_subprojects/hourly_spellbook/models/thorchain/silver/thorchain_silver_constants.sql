{{ config(
    schema = 'thorchain_silver',
    alias = 'constants',
    materialized = 'view',
    tags = ['prod_exclude', 'thorchain', 'constants', 'silver', 'reference']
) }}

SELECT
    key,
    value
FROM {{ source('thorchain', 'constants') }}

