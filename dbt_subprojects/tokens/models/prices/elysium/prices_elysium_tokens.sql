{% set blockchain = 'elysium' %}

{{ config(
    schema = 'prices_' + blockchain,
    alias = 'tokens',
    materialized = 'table',
    file_format = 'delta',
    tags = ['static']
    )
}}

-- Native HYPE is priced through prices_native_tokens / dune.blockchains, not here.
--
-- Every row is the Elysium representation of a token already priced in prices_hyperevm_tokens,
-- minted 1:1 by Elysium's canonical (Arbitrum Nitro) bridge against tokens locked on HyperEVM.
-- Addresses come from IGatewayRouter(0x5D24f760DD7664b4214bDD4B04a3f62B9edd68c0).calculateL2TokenAddress
-- on HyperEVM; symbol and decimals were read from each contract on chain 99901.
-- https://elysium.kinetiq.xyz/docs/bridging-hyperevm-tokens-to-elysium
-- WHYPE on Elysium is a native-HYPE wrapper whose supply matches the HYPE it holds.

SELECT
    token_id
    , '{{ blockchain }}' as blockchain
    , symbol
    , contract_address
    , decimals
FROM
(
    VALUES
    ('hype-hyperliquid', 'WHYPE', 0xba876237b0f021a6c6d852d6c26e107997cc5e81, 18)
    , ('usdc-usd-coin', 'USDC', 0xb47c4c8f73f009cc0c0d3f92b388d13e293f0b65, 6)
    , ('kntq-kinetiq', 'KNTQ', 0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0, 18)
    , ('usdt-tether', 'USDT0', 0x3bde42a1da8f1d95564f2c4a51a0cf73a725674c, 6)
    , ('eth-ethereum', 'UETH', 0x7a66a75fe41bc26867c17fe1bc7d1c076ebd4ecd, 18)
    , ('btc-bitcoin', 'UBTC', 0xe9c29585eae4b9a55b02a9605aea892b40d972e8, 8)
    , ('pump-pumpfun', 'UPUMP', 0x5a7de8b5acd66291617e790ebc7234a4860821cf, 6)
    , ('sol-solana', 'USOL', 0xd78ec40ac7412069ca0f223413c7e5e1d18f4315, 9)
    , ('usde-ethena-usde', 'USDE', 0x7380b48f6bb40cb6d624e34496987f9818fbaa64, 18)
) as temp (token_id, symbol, contract_address, decimals)
