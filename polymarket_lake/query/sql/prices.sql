-- Loaded by connect(), after the views `prices` (every resolution) and `price_coverage`.
--
-- prices_asof(tokens, moment): the price of each token known at `moment`, a TIMESTAMPTZ. One row
-- per token:
--
--   price         the newest point whose bucket had ended by `moment`
--   ts, bucket_s  that point's bucket
--   known_at      when it was known: the end of its bucket
--   age_s         seconds from known_at to `moment`
--   status        ok           the newest point its series could have at `moment`
--                 stale        older than that: buckets were skipped, or the market stopped trading
--                 no_price     the day is held, but no price was known yet
--                 not_covered  the day of `moment` is not held for this token: everything is NULL
--
-- max_age_s := N makes a price stale when it is more than N seconds old instead.
--
-- The newest point at `moment` is in the latest of the token's days with prices, up to the day of
-- `moment`, or in the one before: early in a day, the last bucket of the day before is newer than
-- any of the day's own.

CREATE OR REPLACE MACRO prices_asof(tokens, moment, max_age_s := NULL) AS TABLE
WITH asked AS (
    SELECT DISTINCT unnest(tokens::VARCHAR[]) AS token
), asked_at AS (
    SELECT epoch_ms(moment::TIMESTAMPTZ) AS at_ms, timezone('UTC', moment::TIMESTAMPTZ)::DATE AS day
), held AS (
    SELECT c.market AS token, c.day, c.rows, c.bucket_s
    FROM price_coverage c, asked_at a
    WHERE c.market IN (SELECT token FROM asked) AND c.day <= a.day
), covered AS (
    -- due_ms: the end of the last bucket that had ended by `moment`, in the buckets of its own day:
    -- the point found can be from the day before, held at another resolution
    SELECT h.token, max(a.at_ms - a.at_ms % (h.bucket_s * 1000)) AS due_ms
    FROM held h, asked_at a
    WHERE h.day = a.day
    GROUP BY h.token
), recent AS (
    SELECT token, day FROM held WHERE rows > 0
    QUALIFY row_number() OVER (PARTITION BY token ORDER BY day DESC) <= 2
), newest AS (
    SELECT
        p.token,
        arg_max(
            struct_pack(price := p.price, ts := p.ts, bucket_s := p.bucket_s, available_ms := p.available_ms),
            p.available_ms
        ) AS point
    FROM prices p
    JOIN recent r ON p.token = r.token AND p.day = r.day
    CROSS JOIN asked_at a
    WHERE p.available_ms <= a.at_ms
    GROUP BY p.token
), answer AS (
    SELECT
        q.token,
        c.token IS NOT NULL AS covered,
        c.due_ms,
        CASE WHEN c.token IS NOT NULL THEN n.point END AS point,
        a.at_ms
    FROM asked q
    CROSS JOIN asked_at a
    LEFT JOIN covered c ON c.token = q.token
    LEFT JOIN newest n ON n.token = q.token
)
SELECT
    token,
    point.price AS price,
    point.ts AS ts,
    point.bucket_s AS bucket_s,
    make_timestamptz(point.available_ms * 1000) AS known_at,
    (at_ms - point.available_ms) / 1000 AS age_s,
    CASE
        WHEN NOT covered THEN 'not_covered'
        WHEN point IS NULL THEN 'no_price'
        WHEN max_age_s IS NULL AND point.available_ms < due_ms THEN 'stale'
        WHEN max_age_s IS NOT NULL AND at_ms - point.available_ms > max_age_s * 1000 THEN 'stale'
        ELSE 'ok'
    END AS status
FROM answer;

-- price_asof(token, moment): the same for one token, as a struct.
CREATE OR REPLACE MACRO price_asof(one_token, moment, max_age_s := NULL) AS (
    SELECT struct_pack(
        price := price, ts := ts, bucket_s := bucket_s, known_at := known_at, age_s := age_s, status := status
    )
    FROM prices_asof([one_token], moment, max_age_s := max_age_s)
);
