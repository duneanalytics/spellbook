{{
  config(
    schema = 'pumpswap_solana'
    , alias = 'base_trades'
    , materialized = 'view'
  )
}}

-- Quote-mint allowlist: keeps PumpSwap pools quoted in these mints and drops the wash-trade pools quoted in other tokens.
-- pumpswap_solana.stg_base_trades holds every swap; edit this list to change what reaches dex_solana.trades without a rebuild.
SELECT *
FROM {{ ref('pumpswap_solana_stg_base_trades') }}
WHERE project_program_id IN (
    SELECT pool
    FROM {{ ref('pumpswap_solana_pools') }}
    WHERE quoteMint IN (
          'So11111111111111111111111111111111111111112' -- SOL
        , 'mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So' -- mSOL
        , 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v' -- USDC
        , 'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB' -- USDT
        , 'pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn' -- PUMP
        , 'DEkqHyPN7GMRJ5cArtQFAWefqbZb33Hyf6s5iCwjEonT' -- BONK
    )
)
