{{ config(
    schema = 'blur_seaport_ethereum',
    
    alias = 'base_trades',
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    unique_key = ['block_number','tx_hash','sub_tx_trade_id'],
    )
}}

{% set seaport_usage_start_date = "2023-01-25" %}

SELECT
      'ethereum' as blockchain
    , 'blur' as project
    , 'seaport' as project_version
    , s.evt_block_time AS block_time
    , s.evt_block_number AS block_number
    , from_hex(JSON_EXTRACT_SCALAR(s.offer[1], '$.token')) AS nft_contract_address
    , cast(JSON_EXTRACT_SCALAR(s.offer[1], '$.identifier') as uint256) AS nft_token_id
    , CAST(JSON_EXTRACT_SCALAR(s.offer[1], '$.amount') AS uint256) AS nft_amount
    , s.offerer AS seller
    , s.recipient AS buyer
    , 'Buy' AS trade_category
    , 'secondary' AS trade_type
    , reduce(filter(s.consideration, x -> CAST(JSON_EXTRACT_SCALAR(x, '$.itemType') AS integer) IN (0, 1)), uint256 '0', (acc, x) -> acc + CAST(JSON_EXTRACT_SCALAR(x, '$.amount') AS uint256), acc -> acc) AS price_raw
    , from_hex(JSON_EXTRACT_SCALAR(element_at(s.consideration,1), '$.token')) AS currency_contract
    , s.contract_address AS project_contract_address
    , s.evt_tx_hash AS tx_hash
    , uint256 '0' AS platform_fee_amount_raw -- Hardcoded 0% platform fee
    , reduce(filter(s.consideration, x -> CAST(JSON_EXTRACT_SCALAR(x, '$.itemType') AS integer) IN (0, 1) AND from_hex(JSON_EXTRACT_SCALAR(x, '$.recipient')) != s.offerer), uint256 '0', (acc, x) -> acc + CAST(JSON_EXTRACT_SCALAR(x, '$.amount') AS uint256), acc -> acc) AS royalty_fee_amount_raw
    , from_hex(JSON_EXTRACT_SCALAR(element_at(filter(s.consideration, x -> CAST(JSON_EXTRACT_SCALAR(x, '$.itemType') AS integer) IN (0, 1) AND from_hex(JSON_EXTRACT_SCALAR(x, '$.recipient')) != s.offerer), 1), '$.recipient')) AS royalty_fee_address
    , cast(NULL as varbinary) as platform_fee_address
    , s.evt_index as sub_tx_trade_id
FROM {{ source('seaport_ethereum','Seaport_evt_OrderFulfilled') }} s
WHERE s.zone=0x0000000000d80cfcb8dfcd8b2c4fd9c813482938
    {% if is_incremental() %}
    AND {{incremental_predicate('s.evt_block_time')}}
    {% else %}
    AND s.evt_block_time >= timestamp '{{seaport_usage_start_date}}'
    {% endif %}
