# What is on disk

For reading the lake without this package. The layout can still change while the project is a
work in progress. All times are UTC.

```
<data_path>/
  silver/<table>/day=<day>/data.parquet                typed rows: start here
                           coverage.parquet            which markets the day covers
                           day.json                    what the day was made from
  bronze/<stream>/start=<day>/part=<N>/data.parquet    responses as received
                                       part.json       hashes, and where the part came from
                                       checks.json     problems found
  bronze/<stream>/start=<day>/selection.json           only after `pmlake select`
  manifest/<stream>.parquet                            which bronze version counts
  landing/                                             raw logs of each pull, deleted after `keep_days`
  ledger/                                              which logs were built into bronze
  followed.json                                        markets to keep up to date that one-off pulls got first
  .staging/                                            folders still being written
```

A folder appears in `bronze/` or `silver/` only once it is complete. Every Parquet file names its
format in its footer, under `lake.format`.

## silver

Tables: `prices_1m`, `prices_5m`, `prices_30m`, `prices_12h`, `fills` and `markets`.

```sql
SELECT token, ts, price
FROM read_parquet('<data_path>/silver/prices_1m/day=*/data.parquet', hive_partitioning = true)
WHERE day = DATE '2026-11-29';
```

Read `day=*/data.parquet`, never `day=*/*.parquet`: `coverage.parquet` is in the same folder.

**A price is the chance of the market's first outcome.** That is usually Yes, but it can be a team,
Over, or even Nothing, so look up its name:

```sql
SELECT p.token, m.question, m.outcome, p.ts, p.price
FROM read_parquet('<data_path>/silver/prices_1m/day=*/data.parquet', hive_partitioning = true) p
LEFT JOIN (
  SELECT token, arg_max(question, recv_ms) AS question, arg_max(outcomes[1], recv_ms) AS outcome
  FROM read_parquet('<data_path>/silver/markets/day=*/data.parquet')
  GROUP BY token
) m USING (token)
WHERE p.day = DATE '2026-11-29';
```

Keep the `GROUP BY`: `markets` has a row for every listing a market appears in, so a plain join
repeats prices.

A day is built once it has ended, and again when its bronze or its SQL changes. If a rebuild fails,
the old day stays and `pmlake verify` names it. A value that cannot be read exactly fails its day
(only `outcome_prices` are rounded), and gaps are never filled.

### prices_1m, prices_5m, prices_30m, prices_12h

One row per price point, ordered by `token`, `ts`.

| Column | Type | |
|---|---|---|
| `token` | VARCHAR | the first outcome's token |
| `condition` | VARCHAR | its market |
| `ts` | BIGINT | start of the bucket, in seconds |
| `price` | DECIMAL(12, 10) | the first price in the bucket, exactly as sent |
| `bucket_s` | INTEGER | 60, 300, 1800 or 43200 |
| `available_ms` | BIGINT | end of the bucket: when the price was known |
| `availability` | VARCHAR | `reconstructed`: `available_ms` is worked out, not observed |
| `recv_ms` | BIGINT | when it was pulled |
| `unit` | VARCHAR | the bronze unit it came from |

### fills

One row per side of a trade, ordered by `condition`, `seq`. A trade is one transaction in one market:
a taker's order, filled by one or more makers.

**Keep only `position = 1`, the taker's row, before adding anything up.** It is as large as its
makers' rows together, so a sum over all rows counts every trade twice.

```sql
SELECT condition, sum(size) AS shares, sum(price::DECIMAL(28, 10) * size) AS usd
FROM read_parquet('<data_path>/silver/fills/day=*/data.parquet', hive_partitioning = true)
WHERE day = DATE '2026-11-29' AND position = 1
GROUP BY condition;
```

Without the cast, DuckDB stops with an overflow error on a trade of more than $922.

| Column | Type | |
|---|---|---|
| `condition` | VARCHAR | the market |
| `token`, `outcome_index` | VARCHAR, INTEGER | the outcome this side traded; 0 is the first, and 999 means Polymarket did not label it, so go by `token` |
| `seq` | BIGINT | 1, 2, ... within the market's day, oldest first |
| `ts` | BIGINT | when its block was made, in seconds |
| `tx` | VARCHAR | the transaction |
| `position` | INTEGER | 1 for the taker, then its makers |
| `role` | VARCHAR | `taker` or `maker` |
| `side` | VARCHAR | `BUY` or `SELL`: what this wallet did |
| `price` | DECIMAL(12, 10) | of the outcome traded, not always the first; exactly as sent |
| `size` | DECIMAL(18, 6) | in shares, exactly as sent |
| `wallet` | VARCHAR | |
| `balanced` | BOOLEAN | `false` if the trade does not add up (below) |
| `available_ms`, `availability` | BIGINT, VARCHAR | `ts` in milliseconds; `reconstructed` |
| `recv_ms` | BIGINT | when it was pulled |
| `unit` | VARCHAR | the bronze unit it came from |

Fills have no id. Two rows can look the same and both be real, so never remove duplicates.

**A trade with `balanced = false` may be wrong.** Its taker's row is not as large as its makers' rows
together, so a row is missing or wrong, and there is no telling which. Add `AND balanced` to leave such
trades out.

### markets

One row per market per listing page, as Gamma (Polymarket's catalog API) described it at the time.

| Column | Type | |
|---|---|---|
| `listing` | VARCHAR | the bronze unit it came from |
| `kind`, `tag` | VARCHAR | `open` or `closed`, and the tag listed; or `event`, and its slug |
| `page` | INTEGER | |
| `recv_ms`, `available_ms` | BIGINT | when the page arrived |
| `availability` | VARCHAR | `received` |
| `event_id`, `event_slug`, `event_title`, `series_slug` | VARCHAR | |
| `event_tags` | VARCHAR[] | tag slugs |
| `market_id` | VARCHAR | Gamma's id: the key here |
| `condition`, `question_id` | VARCHAR | NULL until the market is deployed |
| `slug`, `question`, `group_item_title`, `description`, `resolution_source` | VARCHAR | |
| `outcomes`, `tokens` | VARCHAR[] | in the same order |
| `token` | VARCHAR | the first outcome's: the one whose prices are pulled |
| `active`, `closed`, `archived`, `accepting_orders`, `restricted`, `neg_risk` | BOOLEAN | |
| `neg_risk_market_id` | VARCHAR | |
| `created_at`, `start_date`, `end_date`, `closed_time`, `uma_end_date`, `updated_at` | TIMESTAMPTZ | midnight if only a day was sent |
| `volume`, `volume_24h`, `volume_1w`, `volume_1mo`, `volume_1yr` | DOUBLE | in shares, not dollars |
| `liquidity` | DOUBLE | |
| `best_bid`, `best_ask`, `last_trade_price`, `spread`, `tick_size` | DECIMAL(12, 10) | |
| `outcome_prices` | DECIMAL(12, 10)[] | rounded: Polymarket sent up to 40 decimals until early 2023 |
| `min_size` | DECIMAL(18, 6) | |
| `seconds_delay` | INTEGER | |
| `uma_resolution_status`, `market_version`, `fee_type` | VARCHAR | |

### coverage.parquet

One row per market: `market` (a `token` for prices, a `condition` for fills, a `market_id` for
markets), `rows`, `first_s`, `last_s` and `sha256`, a fingerprint of its rows.

It tells an empty day from a missing one. A market with 0 rows was pulled, and Polymarket had
nothing for it that day. A market that is not listed was not pulled.

## bronze

Streams: `catalog`, `prices_1m`, `prices_5m`, `prices_30m`, `prices_12h`, `fills`. `data.parquet` has
one row per response page:

| Column | Type | |
|---|---|---|
| `unit` | VARCHAR | one market's prices or fills over one window, or one catalog listing; a long listing is several units, ending in `/1`, `/2`, ..., stored only if all of them arrived and can be read |
| `page` | INTEGER | 0, 1, ... within the unit |
| `recv_ms` | BIGINT | when the answer arrived |
| `url`, `query` | VARCHAR | the request |
| `token`, `condition` | VARCHAR | the market; NULL for the catalog |
| `start_s`, `end_s` | BIGINT | the window; NULL for the catalog |
| `payload` | VARCHAR | the response body, exactly as received, but without each fill's `name`, `pseudonym`, `bio`, `profile_image` and `profile_image_optimized` |

Four things to know before reading it:

- **A plain glob counts some windows twice.** Asking again and getting a different answer adds a
  part beside the first. Join the manifest to get the version that counts:

  ```sql
  SELECT d.*
  FROM read_parquet('<data_path>/bronze/prices_1m/start=*/part=*/data.parquet', hive_partitioning = true) d
  JOIN read_parquet('<data_path>/manifest/prices_1m.parquet') m USING (unit, part)
  WHERE m.selected;
  ```

- **Drop price points with `resolution_seconds` 0, or you see the future.** Once a market settles,
  Polymarket adds its outcome (0 or 1) to the end of every window, even windows from days before it
  closed. Silver leaves these out.
- **A day can be in an earlier folder.** A window sits under its first day, and can cover 14 days of
  prices or years of fills. Use `start_s` and `end_s`, not the folder.
- **Pages of fills reach outside their window.** A page across a window's edge is stored whole, in both
  windows. Keep only the fills from `start_s` up to `end_s`.

## manifest

One row per version of every unit in bronze. The version that counts is the lowest-numbered part
that passed its checks, unless `pmlake select` chose another.

| Column | Type | |
|---|---|---|
| `unit`, `part` | VARCHAR, BIGINT | |
| `selected` | BOOLEAN | the version that counts; at most one per unit |
| `ok`, `problems` | BOOLEAN, VARCHAR[] | whether it passed its checks, and why not |
| `token`, `condition` | VARCHAR | |
| `start_s`, `end_s` | BIGINT | |
| `recv_ms` | BIGINT | when its last page arrived |

The other columns are for `pmlake` itself.
