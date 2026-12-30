-- Run before every transform. Reading values out of Polymarket's JSON: a value that was sent but
-- cannot be read as its type, or only by rounding it, stops the day's build with the field and the
-- value. Silver never turns something it was sent into NULL or into a different number, but for
-- outcome_prices in markets.sql, which are rounded.

CREATE OR REPLACE MACRO must(sent, typed, what) AS
    CASE WHEN sent IS NOT NULL AND typed IS NULL
         THEN error(concat('cannot read ', what, ': ', sent))
         ELSE typed END;

CREATE OR REPLACE MACRO exact(sent, typed, what) AS
    CASE WHEN sent IS NULL THEN NULL
         WHEN typed IS NULL OR typed::DOUBLE <> try_cast(sent AS DOUBLE)
         THEN error(concat('cannot read ', what, ' without rounding it: ', sent))
         ELSE typed END;

CREATE OR REPLACE MACRO price_of(sent, what) AS exact(sent, try_cast(sent AS DECIMAL(12, 10)), what);
CREATE OR REPLACE MACRO size_of(sent, what) AS exact(sent, try_cast(sent AS DECIMAL(18, 6)), what);
CREATE OR REPLACE MACRO whole_of(sent, what) AS exact(sent, try_cast(sent AS BIGINT), what);
-- dollar amounts Gamma works out in floating point, sent with up to 12 decimal places
CREATE OR REPLACE MACRO amount_of(sent, what) AS must(sent, try_cast(sent AS DOUBLE), what);
CREATE OR REPLACE MACRO flag_of(sent, what) AS must(sent, try_cast(sent AS BOOLEAN), what);
-- a JSON list sent as text, as Gamma sends outcomes, outcomePrices and clobTokenIds
CREATE OR REPLACE MACRO list_of(sent, what) AS must(sent, try(from_json(sent, '["VARCHAR"]')), what);

-- Gamma writes one instant as 2026-10-28T20:01:40.279893Z, 2026-10-28 20:01:40.279893+00 or
-- 2026-10-28 20:01:40.279893+00:00:00. Markets from before mid-2023 can have a day, as in
-- February 1, 2023: that is its midnight.
CREATE OR REPLACE MACRO instant_of(sent, what) AS must(
    sent,
    coalesce(
        try_strptime(
            replace(regexp_replace(sent, '(Z|[+]00:00:00|[+]00:00|[+]00)$', '+00:00'), 'T', ' '),
            ['%Y-%m-%d %H:%M:%S.%f%z', '%Y-%m-%d %H:%M:%S%z']
        ),
        try_strptime(sent || ' +00:00', '%B %d, %Y %z')
    ),
    what
);
