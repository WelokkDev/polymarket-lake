-- markets: one row per market per listing page it appears on, typed from Gamma's event listings.
--
-- Reads `pages` (the bronze rows of the day's selected listings); defines `silver`.
--
-- A row says what Gamma said at recv_ms. Nothing is carried from one listing to another, so a
-- market missing from a listing has no row for it.

CREATE OR REPLACE TEMP VIEW silver AS
WITH events AS (
    SELECT unit, page, recv_ms, unnest(from_json(payload->'events', '["JSON"]')) AS e
    FROM pages
), fields AS (
    -- A step of its own, so that these are read once per event and not once per market: DuckDB
    -- unnests before it works out anything else in the same SELECT.
    SELECT
        unit, page, recv_ms,
        e->>'id' AS event_id,
        e->>'slug' AS event_slug,
        e->>'title' AS event_title,
        e->'tags' AS sent_tags,
        e->>'seriesSlug' AS series_slug,
        e->'markets' AS sent_markets
    FROM events
), markets AS (
    -- All of a market's fields in one read: each m->>'field' would parse the whole market again.
    -- They are read as text here, and typed below.
    SELECT * EXCLUDE (sent_markets), unnest(from_json(sent_markets, '[{
        "id": "VARCHAR", "conditionId": "VARCHAR", "questionID": "VARCHAR", "slug": "VARCHAR",
        "question": "VARCHAR", "groupItemTitle": "VARCHAR", "description": "VARCHAR",
        "resolutionSource": "VARCHAR", "outcomes": "VARCHAR", "clobTokenIds": "VARCHAR",
        "active": "VARCHAR", "closed": "VARCHAR", "archived": "VARCHAR",
        "acceptingOrders": "VARCHAR", "restricted": "VARCHAR", "negRisk": "VARCHAR",
        "negRiskMarketID": "VARCHAR", "createdAt": "VARCHAR", "startDate": "VARCHAR",
        "endDate": "VARCHAR", "closedTime": "VARCHAR", "umaEndDate": "VARCHAR",
        "updatedAt": "VARCHAR", "volumeNum": "VARCHAR", "volume24hr": "VARCHAR",
        "volume1wk": "VARCHAR", "volume1mo": "VARCHAR", "volume1yr": "VARCHAR",
        "liquidityNum": "VARCHAR", "bestBid": "VARCHAR", "bestAsk": "VARCHAR",
        "lastTradePrice": "VARCHAR", "spread": "VARCHAR", "outcomePrices": "VARCHAR",
        "orderPriceMinTickSize": "VARCHAR", "orderMinSize": "VARCHAR",
        "secondsDelay": "VARCHAR", "umaResolutionStatus": "VARCHAR", "version": "VARCHAR",
        "feeType": "VARCHAR"
    }]')) AS m
    FROM fields
)
SELECT
    unit AS listing,
    split_part(unit, '/', 2) AS kind,
    split_part(unit, '/', 3) AS tag,
    page,
    recv_ms,
    recv_ms AS available_ms,
    'received' AS availability,

    event_id,
    event_slug,
    event_title,
    -- checked here and not above, so that only an event with markets can stop the build
    list_transform(
        must(sent_tags->>'$', try(from_json(sent_tags, '[{"slug": "VARCHAR"}]')), 'tags'), lambda t: t.slug
    ) AS event_tags,
    series_slug,

    m.id AS market_id,
    -- empty until the market is deployed
    nullif(m.conditionId, '') AS condition,
    nullif(m.questionID, '') AS question_id,
    m.slug AS slug,
    m.question AS question,
    m.groupItemTitle AS group_item_title,
    m.description AS description,
    m.resolutionSource AS resolution_source,
    list_of(m.outcomes, 'outcomes') AS outcomes,
    list_of(m.clobTokenIds, 'clobTokenIds') AS tokens,
    -- the first outcome's: the one whose prices are pulled
    list_of(m.clobTokenIds, 'clobTokenIds')[1] AS token,

    flag_of(m.active, 'active') AS active,
    flag_of(m.closed, 'closed') AS closed,
    flag_of(m.archived, 'archived') AS archived,
    flag_of(m.acceptingOrders, 'acceptingOrders') AS accepting_orders,
    flag_of(m.restricted, 'restricted') AS restricted,
    flag_of(m.negRisk, 'negRisk') AS neg_risk,
    nullif(m.negRiskMarketID, '') AS neg_risk_market_id,

    instant_of(m.createdAt, 'createdAt') AS created_at,
    instant_of(m.startDate, 'startDate') AS start_date,
    instant_of(m.endDate, 'endDate') AS end_date,
    instant_of(m.closedTime, 'closedTime') AS closed_time,
    instant_of(m.umaEndDate, 'umaEndDate') AS uma_end_date,
    instant_of(m.updatedAt, 'updatedAt') AS updated_at,

    amount_of(m.volumeNum, 'volumeNum') AS volume,
    amount_of(m.volume24hr, 'volume24hr') AS volume_24h,
    amount_of(m.volume1wk, 'volume1wk') AS volume_1w,
    amount_of(m.volume1mo, 'volume1mo') AS volume_1mo,
    amount_of(m.volume1yr, 'volume1yr') AS volume_1yr,
    amount_of(m.liquidityNum, 'liquidityNum') AS liquidity,

    price_of(m.bestBid, 'bestBid') AS best_bid,
    price_of(m.bestAsk, 'bestAsk') AS best_ask,
    price_of(m.lastTradePrice, 'lastTradePrice') AS last_trade_price,
    price_of(m.spread, 'spread') AS spread,
    -- rounded: markets settled before about March 2023 have up to 40 decimals, more than any DECIMAL holds
    list_transform(
        list_of(m.outcomePrices, 'outcomePrices'),
        lambda p: must(p, try_cast(p AS DECIMAL(12, 10)), 'outcomePrices')
    ) AS outcome_prices,
    price_of(m.orderPriceMinTickSize, 'orderPriceMinTickSize') AS tick_size,
    size_of(m.orderMinSize, 'orderMinSize') AS min_size,
    whole_of(m.secondsDelay, 'secondsDelay')::INTEGER AS seconds_delay,

    m.umaResolutionStatus AS uma_resolution_status,
    m.version AS market_version,
    m.feeType AS fee_type
FROM markets;
