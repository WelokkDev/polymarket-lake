-- fills: both sides of every trade Polymarket sent for the day.
--
-- A pull stores a market's trade feed as windows of whole days (walk.py), each parsed once for all of
-- its days: `parsed` is the fills of the windows in `pages` (bronze rows), and `held` keeps them
-- while a day still needs them. `silver` is the rows of the day in `job` (day, start_s, end_s), from
-- the windows in `held` that are also in `job_units`.
--
-- The feed is newest first, and one transaction's fills come together, the taker's first. A page at
-- the edge of a window also has fills from outside it: they are left out here, and are in the window
-- beside it.

CREATE OR REPLACE TEMP VIEW parsed AS
WITH answers AS (
    SELECT unit, page, condition, recv_ms, start_s, end_s, from_json(payload->'data', '[{
        "transaction_hash": "VARCHAR", "timestamp": "VARCHAR", "proxy_wallet": "VARCHAR",
        "side": "VARCHAR", "token_id": "VARCHAR", "outcome_index": "VARCHAR", "price": "VARCHAR",
        "size": "VARCHAR"
    }]') AS sent
    FROM pages
), fills AS (
    SELECT * EXCLUDE (sent), generate_subscripts(sent, 1) AS n, unnest(sent) AS f
    FROM answers
), timed AS (
    SELECT *, whole_of(f.timestamp, 'timestamp') AS ts
    FROM fills
)
SELECT
    unit, page, n, condition, recv_ms, ts,
    f.transaction_hash AS tx,
    row_number() OVER (PARTITION BY unit, f.transaction_hash ORDER BY page, n) AS position,
    f.proxy_wallet AS wallet,
    f.side AS side,
    f.token_id AS token,
    f.outcome_index AS sent_outcome,  -- read in `silver`, like the two below
    f.price AS sent_price,
    f.size AS sent_size
FROM timed
WHERE ts >= start_s AND ts < end_s;

CREATE OR REPLACE TEMP TABLE held AS SELECT * FROM parsed LIMIT 0;

-- balanced: whether the trade adds up, its taker's fill being as large as its makers' together. If it
-- does not, one of its fills is missing or wrong, and which one cannot be told.
CREATE OR REPLACE TEMP VIEW silver AS
SELECT
    * REPLACE (coalesce(
        sum(size) FILTER (WHERE position = 1) OVER trade = sum(size) FILTER (WHERE position > 1) OVER trade, false
    ) AS balanced)
FROM (SELECT
    condition,
    token,
    whole_of(sent_outcome, 'outcome_index')::INTEGER AS outcome_index,
    row_number() OVER (PARTITION BY condition ORDER BY page DESC, n DESC) AS seq,
    ts,
    tx,
    position::INTEGER AS position,
    if(position = 1, 'taker', 'maker') AS role,
    side,
    price_of(sent_price, 'price') AS price,
    size_of(sent_size, 'size') AS size,
    wallet,
    NULL::BOOLEAN AS balanced,
    ts * 1000 AS available_ms,
    'reconstructed' AS availability,
    recv_ms,
    unit
FROM held, job
WHERE ts >= job.start_s AND ts < job.end_s AND unit IN (SELECT unit FROM job_units))
WINDOW trade AS (PARTITION BY condition, tx);
