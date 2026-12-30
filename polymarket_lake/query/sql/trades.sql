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
-- `moments`, or in the N hours before with hours := N. One row per condition and moment:
--
--   trades      how many
--   shares, usd their size and worth, added up
--   unbalanced  how many of them do not add up, and may be wrong
--
-- All four are NULL if the lake does not hold the market's fills for every UTC day those hours touch,
-- and 0 only if it holds them and nothing was traded.
-- paired := true asks for each condition only at the moment in the same place in its list.

CREATE OR REPLACE MACRO traded_before(conditions, moments, hours := 24, paired := false) AS TABLE
WITH asked AS (
    SELECT
        name AS condition, asked_at, epoch_ms(asked_at) AS end_ms,
        epoch_ms(asked_at) - (hours::DOUBLE * 3600000)::BIGINT AS start_ms
    FROM asked_for(conditions, moments, paired)
    WHERE CASE WHEN hours > 0 THEN true ELSE error('hours must be a number above 0') END
), days AS (
    -- every UTC day the hours touch; the moment itself is not one of them, so midnight ends the day before
    SELECT condition, asked_at, start_ms, end_ms, unnest(generate_series(
        make_timestamp(start_ms * 1000)::DATE, make_timestamp((end_ms - 1) * 1000)::DATE, INTERVAL 1 DAY
    ))::DATE AS day
    FROM asked
), covered AS (
    SELECT d.condition, d.asked_at, bool_and(c.market IS NOT NULL) AS whole
    FROM days d
    LEFT JOIN coverage c ON c.table_name = 'fills' AND c.market = d.condition AND c.day = d.day
    GROUP BY d.condition, d.asked_at
), traded AS (
    SELECT d.condition, d.asked_at, count(*) AS trades, sum(t.size) AS shares, sum(t.usd) AS usd,
        count(*) FILTER (WHERE NOT t.balanced) AS unbalanced
    FROM trades t
    JOIN days d ON t.condition = d.condition AND t.day = d.day
    WHERE t.available_ms >= d.start_ms AND t.available_ms < d.end_ms
    GROUP BY d.condition, d.asked_at
)
SELECT
    condition,
    asked_at,
    CASE WHEN whole THEN coalesce(trades, 0) END AS trades,
    CASE WHEN whole THEN coalesce(shares, 0) END AS shares,
    CASE WHEN whole THEN coalesce(usd, 0) END AS usd,
    CASE WHEN whole THEN coalesce(unbalanced, 0) END AS unbalanced
FROM covered
LEFT JOIN traded USING (condition, asked_at);
