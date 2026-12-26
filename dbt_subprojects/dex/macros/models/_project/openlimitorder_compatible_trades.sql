{#
    OpenLimitOrder (OLO) — base_trades macro.

    Methodology
    -----------
    OLO is a fully on-chain limit order book: makers escrow orders in the book contract (OloBook) and takers fill
    them. Every fill a taker makes, whether a direct take, a take inside a multicall or a swap through OloRouter,
    is logged by the book as one Take event, which can fill several makers' orders at once. Spec of the events and
    their encodings: https://github.com/limitorder-org/v1-core and https://docs.limitorder.org.

    The contracts are not decoded on Dune, so the events are read from the chain's raw logs. Only logs emitted by
    the book address count (OloBookExt, the book's extension, can log MarketListed from its own address for its own
    registry, which the book never reads).

    One row per Take event (tx_hash, evt_index):
      Take(uint48 indexed marketKey, address indexed taker, uint256 packed, uint256 baseAmount, uint256 quote,
           uint256 fee, bytes fills)
        topic1    marketKey = marketId << 16 | version (the market's 32-bit id is bytes 27-30 of the topic)
        topic2    taker: the caller of the book (OloRouter for a router swap)
        packed    bit 0 = buyBase (the taker buys the base token), bits 8+ = the number of order fills
        baseAmount  base filled (base token wei)
        quote     the quote amount before the fee (quote token wei)
        fee       the taker fee, in the quote token
      A buy pays quote + fee for baseAmount; a sell receives quote - fee for baseAmount. The amounts below are what the
      taker paid and received.
    The fills name orders by book position, not by maker address, so a take of several makers' orders has no single
    maker: maker is null.

    Tokens: a market's base and quote token addresses are logged by its listing,
      MarketListed(uint32 indexed marketId, address base, address quote, uint256 config)
    and are fixed for the market's life. Fee changes make new versions of a market (MarketConfigSet) under the same
    market id and tokens, so the join is on the market id alone.

    version is the protocol version ('1'), not the market version.
#}

{% macro openlimitorder_compatible_trades(
    blockchain = null,
    project = 'openlimitorder',
    version = '1',
    book_address = '0xbf6ff6396d192a8e34f986203e745a95cf34b780',
    project_start_date = '2026-12-07',
    take_topic0 = '0x4c07ba3db217ac137e823b21232f1dc5d592a06e096514b0682c75aca3b1366f',
    market_listed_topic0 = '0x22791d779fdf6dde978ee722bbd48f442cd63d0216ef35e14d7364a77e56dc07'
    )
%}

WITH markets AS (
    SELECT
        bytearray_to_uint256(l.topic1) AS market_id,
        bytearray_substring(l.data, 13, 20) AS base_token,
        bytearray_substring(l.data, 45, 20) AS quote_token
    FROM {{ source(blockchain, 'logs') }} l
    WHERE l.contract_address = {{ book_address }}
    AND l.topic0 = {{ market_listed_topic0 }}
    AND l.block_date >= DATE '{{ project_start_date }}'
),

takes AS (
    SELECT
        l.block_time,
        l.block_number,
        l.tx_hash,
        l.index AS evt_index,
        l.contract_address AS project_contract_address,
        bytearray_to_uint256(bytearray_substring(l.topic1, 27, 4)) AS market_id,
        bytearray_substring(l.topic2, 13, 20) AS taker,
        bytearray_substring(l.data, 32, 1) = 0x01 AS buy_base,
        bytearray_to_uint256(bytearray_substring(l.data, 33, 32)) AS base_amount,
        bytearray_to_uint256(bytearray_substring(l.data, 65, 32)) AS quote_amount,
        bytearray_to_uint256(bytearray_substring(l.data, 97, 32)) AS fee_amount
    FROM {{ source(blockchain, 'logs') }} l
    WHERE l.contract_address = {{ book_address }}
    AND l.topic0 = {{ take_topic0 }}
    AND l.block_date >= DATE '{{ project_start_date }}'
    {% if is_incremental() -%}
    AND {{ incremental_predicate('l.block_time') }}
    {% endif -%}
)

SELECT
    '{{ blockchain }}' AS blockchain,
    '{{ project }}' AS project,
    '{{ version }}' AS version,
    CAST(date_trunc('month', t.block_time) AS date) AS block_month,
    CAST(date_trunc('day', t.block_time) AS date) AS block_date,
    t.block_time,
    t.block_number,
    CASE
        WHEN t.buy_base THEN t.base_amount
        WHEN t.fee_amount >= t.quote_amount THEN UINT256 '0'
        ELSE t.quote_amount - t.fee_amount
    END AS token_bought_amount_raw,
    CASE
        WHEN t.buy_base THEN t.quote_amount + t.fee_amount
        ELSE t.base_amount
    END AS token_sold_amount_raw,
    CASE WHEN t.buy_base THEN m.base_token ELSE m.quote_token END AS token_bought_address,
    CASE WHEN t.buy_base THEN m.quote_token ELSE m.base_token END AS token_sold_address,
    t.taker,
    CAST(NULL AS varbinary) AS maker,
    t.project_contract_address,
    t.tx_hash,
    t.evt_index
FROM takes t
INNER JOIN markets m
    ON m.market_id = t.market_id

{% endmacro %}
