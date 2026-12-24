-- prices_1m, prices_5m, prices_30m: one row per price point Polymarket sent for the day.
--
-- A window covers up to 14 days and is parsed once for all of them: `parsed` is the points of the
-- windows in `pages` (bronze rows), and `points` holds them while a day still needs them. `silver`
-- is the rows of the day in `job` (day, start_s, end_s), from the windows in `points` that are also
-- in `job_units`: `points` may hold others, for other days.
--
-- A point stamped ts covers [ts, ts + bucket_s) and was known at its end. Points with
-- resolution_seconds 0 are dropped, always: once a market settles, its outcome is added as one to
-- the end of every window, including windows from days before it closed.

CREATE OR REPLACE TEMP VIEW parsed AS
WITH sent AS (
    SELECT unit, token, condition, recv_ms, unnest(from_json(payload->'data', '["JSON"]')) AS point
    FROM pages
)
SELECT
    unit, token, condition, recv_ms,
    whole_of(point->>'timestamp', 'timestamp') AS ts,
    whole_of(point->>'resolution_seconds', 'resolution_seconds') AS bucket_s,
    point->>'price' AS sent_price  -- read in `silver`, so that one that cannot be fails its own day only
FROM sent;

CREATE OR REPLACE TEMP TABLE points AS SELECT * FROM parsed LIMIT 0;

CREATE OR REPLACE TEMP VIEW silver AS
SELECT
    token,
    condition,
    ts,
    price_of(sent_price, 'price') AS price,
    bucket_s::INTEGER AS bucket_s,
    (ts + bucket_s) * 1000 AS available_ms,
    'reconstructed' AS availability,
    recv_ms,
    unit
FROM points, job
WHERE bucket_s > 0 AND ts >= job.start_s AND ts < job.end_s AND unit IN (SELECT unit FROM job_units);
