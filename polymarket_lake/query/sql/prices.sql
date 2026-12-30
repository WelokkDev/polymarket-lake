-- Loaded by connect(), after the views `prices` (every resolution) and `price_coverage`, and asked.sql.
--
-- prices_at(tokens, moments): the price of each token known at each of `moments`, a list of
-- TIMESTAMPTZ. One row per token and moment:
--
--   asked_at      the moment
--   price         the newest point whose bucket had ended by then
--   ts, bucket_s  that point's bucket
--   known_at      when it was known: the end of its bucket
--   age_s         seconds from known_at to asked_at
--   status        ok           the newest point its series could have at that moment
--                 stale        older than that: buckets were skipped, or the market stopped trading
--                 no_price     the day is held, but no price was known yet
--                 not_covered  the day of the moment is not held for this token: everything is NULL
--
-- max_age_s := N makes a price stale when it is more than N seconds old instead.
-- paired := true asks for each token only at the moment in the same place in its list.
--
-- The newest point at a moment is in the latest of the token's days with prices, up to the day of
-- the moment, or in the one before: early in a day, the last bucket of the day before is newer than
-- any of the day's own.

CREATE OR REPLACE MACRO prices_at(tokens, moments, max_age_s := NULL, paired := false) AS TABLE
WITH asked AS (
    SELECT name AS token, asked_at, epoch_ms(asked_at) AS asked_ms, timezone('UTC', asked_at)::DATE AS day
    FROM asked_for(tokens, moments, paired)
), held AS (
    SELECT market AS token, day, rows, bucket_s
    FROM price_coverage
    WHERE market IN (SELECT token FROM asked) AND day <= (SELECT max(day) FROM asked)
), covered AS (
    -- due_ms: the end of the last bucket that had ended by the moment, in the buckets of its own
    -- day: the point found can be from the day before, held at another resolution
    SELECT a.token, a.asked_at, max(a.asked_ms - a.asked_ms % (h.bucket_s * 1000)) AS due_ms
    FROM asked a
    JOIN held h ON h.token = a.token AND h.day = a.day
    GROUP BY a.token, a.asked_at
), priced AS (
    SELECT token, day, lag(day) OVER (PARTITION BY token ORDER BY day) AS before
    FROM (SELECT DISTINCT token, day FROM held WHERE rows > 0)
), recent AS (
    SELECT a.token, a.asked_at, a.asked_ms, unnest([p.day, p.before]) AS day
    FROM asked a
    ASOF JOIN priced p ON p.token = a.token AND a.day >= p.day
), newest AS (
    SELECT
        r.token, r.asked_at,
        arg_max(
            struct_pack(price := p.price, ts := p.ts, bucket_s := p.bucket_s, available_ms := p.available_ms),
            row(p.available_ms, -p.bucket_s)  -- of two resolutions held for a day, the finer
        ) AS point
    FROM prices p
    JOIN recent r ON p.token = r.token AND p.day = r.day
    WHERE p.available_ms <= r.asked_ms
    GROUP BY r.token, r.asked_at
), answer AS (
    SELECT
        a.token, a.asked_at, a.asked_ms,
        c.token IS NOT NULL AS covered,
        c.due_ms,
        CASE WHEN c.token IS NOT NULL THEN n.point END AS point
    FROM asked a
    LEFT JOIN covered c ON c.token = a.token AND c.asked_at = a.asked_at
    LEFT JOIN newest n ON n.token = a.token AND n.asked_at = a.asked_at
)
SELECT
    token,
    asked_at,
    point.price AS price,
    point.ts AS ts,
    point.bucket_s AS bucket_s,
    make_timestamptz(point.available_ms * 1000) AS known_at,
    (asked_ms - point.available_ms) / 1000 AS age_s,
    CASE
        WHEN NOT covered THEN 'not_covered'
        WHEN point IS NULL THEN 'no_price'
        WHEN max_age_s IS NULL AND point.available_ms < due_ms THEN 'stale'
        WHEN max_age_s IS NOT NULL AND asked_ms - point.available_ms > max_age_s * 1000 THEN 'stale'
        ELSE 'ok'
    END AS status
FROM answer;

-- prices_asof(tokens, moment): the same at one moment.
CREATE OR REPLACE MACRO prices_asof(tokens, moment, max_age_s := NULL) AS TABLE
SELECT * EXCLUDE (asked_at) FROM prices_at(tokens, [moment], max_age_s := max_age_s);

-- price_asof(token, moment): the same for one token, as a struct.
CREATE OR REPLACE MACRO price_asof(one_token, moment, max_age_s := NULL) AS (
    SELECT struct_pack(
        price := price, ts := ts, bucket_s := bucket_s, known_at := known_at, age_s := age_s, status := status
    )
    FROM prices_asof([one_token], moment, max_age_s := max_age_s)
);
