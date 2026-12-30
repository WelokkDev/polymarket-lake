-- Loaded by connect(), before prices.sql and trades.sql.
--
-- asked_for(names, moments, paired): the rows those macros answer, each once: every name at every
-- moment or, if paired, each name only at the moment in the same place in its list. Paired lists of
-- different lengths are refused.

CREATE OR REPLACE MACRO asked_for(names, moments, paired) AS TABLE
SELECT name, asked_at
FROM (SELECT DISTINCT unnest(names::VARCHAR[]) AS name)
CROSS JOIN (SELECT DISTINCT unnest(moments::TIMESTAMPTZ[]) AS asked_at)
WHERE NOT paired
UNION ALL
SELECT DISTINCT unnest(names::VARCHAR[]) AS name, unnest(moments::TIMESTAMPTZ[]) AS asked_at
WHERE CASE
    WHEN NOT paired THEN false
    WHEN len(names) = len(moments) THEN true
    ELSE error('paired needs a time for each market')
END;
