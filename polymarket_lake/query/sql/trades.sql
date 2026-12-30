-- Loaded by connect(), after the views `fills` and `coverage`.
--
-- usd_of(price, size): exact. Without the cast DuckDB multiplies in 64 bits, which overflow at $923.

CREATE OR REPLACE MACRO usd_of(price, size) AS price::DECIMAL(28, 10) * size;

-- trades: one row per transaction in a market, its taker's fill. `fills` has both sides of each, so
-- adding up all its rows counts every trade twice.
--
--   chance  the price as the chance of the market's first outcome, like `prices`; NULL if Polymarket
--           did not label the outcome
--   usd     what the taker paid or was paid. Polymarket's own volume figures are `size`, in shares
--   balanced  false if the trade does not add up: its size, side and price may be wrong

CREATE OR REPLACE VIEW trades AS
SELECT
    condition, token, outcome_index, seq, ts, tx, side, price,
    CASE outcome_index WHEN 0 THEN price WHEN 1 THEN 1 - price END AS chance,
    size,
    usd_of(price, size) AS usd,
    wallet, balanced, available_ms, day
FROM fills
WHERE position = 1;

-- traded_before(conditions, moments): what was traded in each market in the 24 hours before each of
-- `moments`, and how many of those trades do not add up. NULL if the lake does not hold the market's
-- fills for all of them.

CREATE OR REPLACE MACRO traded_before(conditions, moments) AS TABLE
WITH asked AS (
    SELECT condition, asked_at, epoch(asked_at)::BIGINT AS end_s
    FROM (SELECT DISTINCT unnest(conditions::VARCHAR[]) AS condition)
    CROSS JOIN (SELECT DISTINCT unnest(moments::TIMESTAMPTZ[]) AS asked_at)
), days AS (
    -- the UTC days those 24 hours touch: one if they start at midnight, or else two
    SELECT DISTINCT condition, asked_at, end_s, unnest([
        make_timestamp((end_s - 86400) * 1000000)::DATE, make_timestamp((end_s - 1) * 1000000)::DATE
    ]) AS day
    FROM asked
), covered AS (
    SELECT d.condition, d.asked_at, bool_and(c.market IS NOT NULL) AS whole
    FROM days d
    LEFT JOIN coverage c ON c.table_name = 'fills' AND c.market = d.condition AND c.day = d.day
    GROUP BY d.condition, d.asked_at
), traded AS (
    SELECT d.condition, d.asked_at, sum(t.size) AS shares, sum(t.usd) AS usd,
        count(*) FILTER (WHERE NOT t.balanced) AS unbalanced
    FROM trades t
    JOIN days d ON t.condition = d.condition AND t.day = d.day
    WHERE t.ts >= d.end_s - 86400 AND t.ts < d.end_s
    GROUP BY d.condition, d.asked_at
)
SELECT
    condition,
    asked_at,
    CASE WHEN whole THEN coalesce(shares, 0) END AS shares_24h,
    CASE WHEN whole THEN coalesce(usd, 0) END AS usd_24h,
    CASE WHEN whole THEN coalesce(unbalanced, 0) END AS unbalanced_24h
FROM covered
LEFT JOIN traded USING (condition, asked_at);
