-- Raw 0x16 messages: three refs, two nonzero legs, and supply only.
-- A missing leg must produce no row, even if the other leg is present.
WITH expected (block_date, tx_hash, supply_amount, withdrawal_amount, withdrawal_asset) AS (
    VALUES
        (DATE '2025-09-04', '554Q4bxxr0aIiynzYCUc59kUnKQ1LFklAv/AWD3629Q=', NULL, 47082082791, 'NOT'),
        (DATE '2025-09-24', 'Qhnu3yfgmTn8ojHGft+/RxLi7MAw9o0jOwhc0eomZuw=', 861389351, 4347468, 'USDT'),
        (DATE '2026-06-01', 'S8PgmQJ9KP6dEe/G9gLcxi77WEoO22+ycQ5nAwadoEQ=', 50000000, NULL, NULL)
)
SELECT e.block_date, e.tx_hash
FROM expected e
LEFT JOIN {{ ref('evaa_ton_supply') }} s
    ON s.block_date = e.block_date AND s.tx_hash = e.tx_hash
LEFT JOIN {{ ref('evaa_ton_withdraw') }} w
    ON w.block_date = e.block_date AND w.tx_hash = e.tx_hash
LEFT JOIN {{ ref('evaa_ton_assets') }} a ON w.asset_id = a.asset_id
WHERE (s.tx_hash IS NULL) <> (e.supply_amount IS NULL)
    OR (w.tx_hash IS NULL) <> (e.withdrawal_amount IS NULL)
    OR s.amount_supplied IS DISTINCT FROM CAST(e.supply_amount AS UINT256)
    OR w.withdraw_amount_current IS DISTINCT FROM CAST(e.withdrawal_amount AS UINT256)
    OR a.asset_name IS DISTINCT FROM e.withdrawal_asset
