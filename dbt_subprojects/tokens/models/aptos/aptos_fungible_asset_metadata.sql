{{ config(
    schema = 'aptos_fungible_asset',
    alias = 'metadata',
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    incremental_predicates = [incremental_predicate('DBT_INTERNAL_DEST.block_time')],
    unique_key = ['block_month', 'tx_hash', 'asset_type'],
    partition_by = ['block_month'],
    post_hook='{{ expose_spells(blockchains = \'["aptos"]\',
        spell_type = "project",
        spell_name = "fungible_asset") }}'
) }}

-- `fungible_asset_metadata` from indexer is a current table, this table has historical
-- for FA, the 3 resources are grouped under the same state key hash (fungible_asset::Metadata, fungible_asset::ConcurrentSupply, object::ObjectCore)
-- so will be emitted together (parse without new lookup)
-- edge cases:
-- indexer table removes assets when LENGTH(asset_type) > 1_000 Ex 521538257
-- asset_name can be unicode: Ex 321165430
-- creator_address is the asset address for v1 and owner for v2 (can change for v2)
-- creator_address is not needed for coins/fa, it's a holdover from tokens (where it is used as key with name)

-- v1 CoinInfo and the 3 co-emitted v2 FA resources (Metadata, Supply/ConcurrentSupply, ObjectCore)
-- all come from move_resources under module address 0x1, so read them in ONE scan. Trino inlines
-- CTEs, so the only way to share the scan is one aggregation that keeps the two kinds apart:
--   * FA rows group by (tx_version, move_address) and fan their resources out with conditional
--     aggregation; HAVING keeps only groups with a Metadata resource.
--   * each CoinInfo row gets its own group (its write_set_change_index is unique within a tx) and
--     can never share a group with FA rows (is_coin is part of the key). coin_rows re-expands a
--     group in case the source ever repeats a row, so the output multiset matches a plain select.
-- The final SELECT reads the aggregate once (a UNION ALL of two selects would re-scan).
WITH mr AS (
    SELECT
        tx_version,
        move_address,
        move_resource_module = 'coin' AS is_coin,
        COUNT(*) AS coin_rows,
        -- columns shared by the CoinInfo row (v1) and the Metadata row (v2)
        MAX(CASE WHEN move_resource_module = 'coin' OR move_resource_name = 'Metadata' THEN tx_hash END) AS tx_hash,
        MAX(CASE WHEN move_resource_module = 'coin' OR move_resource_name = 'Metadata' THEN block_date END) AS block_date,
        MAX(CASE WHEN move_resource_module = 'coin' OR move_resource_name = 'Metadata' THEN block_time END) AS block_time,
        MAX(CASE WHEN move_resource_module = 'coin' OR move_resource_name = 'Metadata' THEN write_set_change_index END) AS write_set_change_index,
        MAX(CASE WHEN move_resource_module = 'coin' OR move_resource_name = 'Metadata' THEN json_extract_scalar(move_data, '$.name') END) AS asset_name,
        MAX(CASE WHEN move_resource_module = 'coin' OR move_resource_name = 'Metadata' THEN json_extract_scalar(move_data, '$.symbol') END) AS asset_symbol,
        MAX(CASE WHEN move_resource_module = 'coin' OR move_resource_name = 'Metadata' THEN CAST(json_extract_scalar(move_data, '$.decimals') AS INTEGER) END) AS decimals,
        -- v1 only
        MAX(CASE WHEN move_resource_module = 'coin' THEN array_join(move_resource_generic_type_params, '') END) AS coin_asset_type,
        MAX(CASE WHEN move_resource_module = 'coin' THEN CAST(json_extract_scalar(move_data, '$.supply.vec[0].integer.vec[0].value') AS UINT256) END) AS supply_v1,
        -- only APT uses aggregator
        -- json_extract_scalar(move_data, '$.supply.vec[0].aggregator.vec[0].handle') AS supply_aggregator_table_handle_v1,
        -- json_extract_scalar(move_data, '$.supply.vec[0].aggregator.vec[0].key') AS supply_aggregator_table_key_v1,
        -- v2 only
        MAX(CASE WHEN move_resource_module = 'fungible_asset' AND move_resource_name = 'Metadata' THEN json_extract_scalar(move_data, '$.icon_uri') END) AS icon_uri,
        MAX(CASE WHEN move_resource_module = 'fungible_asset' AND move_resource_name = 'Metadata' THEN json_extract_scalar(move_data, '$.project_uri') END) AS project_uri,
        MAX(CASE WHEN move_resource_module = 'fungible_asset' AND move_resource_name IN ('Supply', 'ConcurrentSupply') THEN
            CAST(
                COALESCE(
                    json_extract_scalar(move_data, '$.current'),
                    json_extract_scalar(move_data, '$.current.value')
                ) AS UINT256
            )
        END) AS supply_v2,
        MAX(CASE WHEN move_resource_module = 'fungible_asset' AND move_resource_name IN ('Supply', 'ConcurrentSupply') THEN
            CAST(
                COALESCE(
                    json_extract_scalar(move_data, '$.maximum.vec[0]'),
                    json_extract_scalar(move_data, '$.current.max_value')
                ) AS UINT256
            )
        END) AS maximum_v2,
        MAX(CASE WHEN move_resource_module = 'object' AND move_resource_name = 'ObjectCore' THEN
            '0x' || LPAD(LTRIM(json_extract_scalar(move_data, '$.owner'), '0x'), 64, '0')
        END) AS owner_address_v2
    FROM {{ source('aptos', 'move_resources') }}
    WHERE 1=1
        AND move_module_address = 0x0000000000000000000000000000000000000000000000000000000000000001
        AND (
            (move_resource_module = 'coin' AND move_resource_name = 'CoinInfo')
            OR (
                (
                    (move_resource_module = 'fungible_asset' AND move_resource_name IN ('Metadata', 'Supply', 'ConcurrentSupply'))
                    OR (move_resource_module = 'object' AND move_resource_name = 'ObjectCore')
                )
                {% if not is_incremental() -%}
                AND block_date >= DATE('2023-07-27') -- beginning of FA (v2)
                {% endif -%}
            )
        )
    {% if is_incremental() -%}
        AND {{ incremental_predicate('block_time') }}
    {% endif -%}
    {% if target.name == 'ci' %}
    -- bound the full-refresh scan in CI so the build completes and the regression test runs; prod is unaffected
    AND block_date >= current_date - interval '14' day
    {% endif %}
    GROUP BY
        tx_version,
        move_address,
        move_resource_module = 'coin',
        IF(move_resource_module = 'coin', write_set_change_index)
    -- v2: only emit assets that have a Metadata resource (matches the old Metadata-driven LEFT JOINs)
    HAVING move_resource_module = 'coin'
        OR MAX(CASE WHEN move_resource_module = 'fungible_asset' AND move_resource_name = 'Metadata' THEN 1 ELSE 0 END) = 1
), mr_typed AS (
    SELECT
        mr.*,
        IF(is_coin,
            IF(LENGTH(SPLIT(coin_asset_type, '::')[1]) != 66,
                '0x' || LPAD(LTRIM(SPLIT(coin_asset_type, '::')[1],'0x'),64, '0') ||
                SUBSTR(coin_asset_type, LENGTH(SPLIT(coin_asset_type, '::')[1])+1, LENGTH(coin_asset_type)),
                coin_asset_type
            ),
            '0x' || LPAD(lower(to_hex(move_address)), 64, '0')
        ) AS asset_type
    FROM mr
)

SELECT
    m.tx_version,
    m.tx_hash,
    m.block_date,
    m.block_time,
    date(date_trunc('month', m.block_time)) as block_month,
    --
    m.write_set_change_index,
    m.asset_type,
    IF(m.is_coin, m.move_address, from_hex(m.owner_address_v2)) AS owner_address,
    m.asset_name,
    m.asset_symbol,
    m.decimals,
    IF(m.is_coin, m.supply_v1, m.supply_v2) AS supply,
    IF(m.is_coin, 'v1', 'v2') AS token_standard,
    IF(m.is_coin, mig_v1.asset_type_v2, mig_v2.asset_type_v1) AS asset_type_migrated,
    -- below are v2 only
    m.icon_uri,
    m.project_uri,
    m.maximum_v2 AS maximum
FROM mr_typed AS m
CROSS JOIN UNNEST(sequence(1, IF(m.is_coin, m.coin_rows, 1))) AS dup(n)
-- v1 coins join on the raw (unnormalized) type, v2 assets on the normalized address, as before
LEFT JOIN {{ ref('aptos_fungible_asset_migration') }} AS mig_v1
    ON mig_v1.asset_type_v1 = IF(m.is_coin, m.coin_asset_type)
LEFT JOIN {{ ref('aptos_fungible_asset_migration') }} AS mig_v2
    ON mig_v2.asset_type_v2 = IF(NOT m.is_coin, m.asset_type)
