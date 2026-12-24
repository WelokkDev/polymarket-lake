# What is on disk

Everything `pmlake` writes, for anyone reading the lake without this package. The layout
can still change while the project is a work in progress; each file names its format.

```
<data_path>/
  landing/<stream>/<UTC day of the pull>/<HHMMSS>-<pid>.jsonl.gz
  bronze/<stream>/start=<UTC day>/part=<N>/data.parquet
                                           part.json
                                           checks.json
  bronze/<stream>/start=<UTC day>/selection.json      only after `pmlake select`
  manifest/<stream>.parquet
  ledger/<stream>/<UTC day>/<HHMMSS>-<pid>.json
  .staging/bronze/                                    folders still being written
```

A part is made in `.staging/` and moved into `bronze/` only once it is complete, so a glob over
`bronze/` finds whole folders only.

Streams: `catalog`, `prices_1m`, `prices_5m`, `prices_30m`. All times are UTC.

## Reading it

A folder can hold the same window more than once (see [Versions](#versions)), so a plain
glob over `bronze` double-counts. Join against the manifest instead:

```sql
SELECT d.*
FROM read_parquet('<data_path>/bronze/prices_1m/start=*/part=*/data.parquet', hive_partitioning = true) d
JOIN read_parquet('<data_path>/manifest/prices_1m.parquet') m USING (unit, part)
WHERE m.selected;
```

One price per row:

```sql
SELECT token, p.timestamp AS ts, p.price::DECIMAL(12, 10) AS price
FROM (
  SELECT m.token,
         unnest(from_json(d.payload->'data',
           '[{"timestamp":"BIGINT","price":"VARCHAR","resolution_seconds":"INTEGER"}]')) AS p
  FROM read_parquet('<data_path>/bronze/prices_1m/start=*/part=*/data.parquet', hive_partitioning = true) d
  JOIN read_parquet('<data_path>/manifest/prices_1m.parquet') m USING (unit, part)
  WHERE m.selected
)
WHERE p.resolution_seconds > 0;
```

The price is read as text and then cast, so it is exactly the number Polymarket sent.

**Keep that last line.** A point with `resolution_seconds` 0 is the latest tick, and once
a market has settled it is the outcome (0 or 1). Polymarket adds it to the end of every
window, including windows from days before the market closed. Bronze keeps it because
bronze keeps everything; a study that reads it sees the future.

## Units and windows

A unit is the smallest thing pulled and stored: one market's prices over one window, or
one catalog listing. It can span several response pages.

| Stream | Unit id | Window |
|---|---|---|
| `prices_1m` | `prices_1m/<token>/<start_s>-<end_s>` | one UTC day |
| `prices_5m`, `prices_30m` | same shape | 1 to 14 UTC days |
| `catalog` | `catalog/<open or closed>/<tag>/<YYYYMMDDTHHMMSSZ>` | one listing of one tag |

`start=` is the UTC day a price window begins, or the day a listing was taken. A 5- or
30-minute window covering several days sits under its first day only, so a day's prices
can be in a folder up to 13 days earlier. Use `start_s` and `end_s`, not the folder, to
find what covers a day.

Each day of a market is taken once, from the finest resolution Polymarket still promised
when it was asked. A window answered after that promise ran out is never stored as held.

## bronze

A part is a folder. `data.parquet` and `part.json` are never rewritten.

`data.parquet` has one row per response page:

| Column | Type | |
|---|---|---|
| `unit` | VARCHAR | unit id |
| `page` | INTEGER | 0, 1, ... within the unit |
| `recv_ms` | BIGINT | when the answer arrived |
| `url` | VARCHAR | |
| `query` | VARCHAR | JSON list of `[name, value]` pairs, as sent |
| `token`, `condition` | VARCHAR | the market; NULL for the catalog |
| `start_s`, `end_s` | BIGINT | the window; NULL for the catalog |
| `payload` | VARCHAR | the response body, exactly as received |

Its footer carries `lake.format` (`polymarket-lake.bronze.v1`), `lake.stream`,
`lake.start` and `lake.part`, so a file copied out of the lake still says what it is.

`part.json` describes the part: its row count, the SHA-256 of `data.parquet`, the landing
file it came from, and for each unit its page count and SHA-256. A unit's SHA-256 is the
SHA-256 of its pages' payload hashes joined in page order.

`checks.json` holds, per unit, the problems found and a few counts (`points`, `first_s`,
`last_s`, `tail` for prices; `events`, `markets` for the catalog). It is recomputed when
the checks change, and says which version of them wrote it. A unit that fails is kept
exactly as it came and never counts as held.

## Versions

Nothing in bronze is overwritten. Asking again for a window already held does nothing if
the answer is the same. A different answer is stored as a further part beside the first.

The version that counts is **the lowest-numbered part that passed its checks**, unless
`selection.json` in that `start=` folder names another (`{"<unit id>": <part>}`, written
by `pmlake select`). A unit with no version that passed is not held.

## manifest

`manifest/<stream>.parquet` has one row per version of every unit in bronze, with the
rule above already applied:

| Column | Type | |
|---|---|---|
| `stream` | VARCHAR | |
| `start` | DATE | the bronze folder |
| `part` | BIGINT | |
| `unit` | VARCHAR | |
| `selected` | BOOLEAN | the version that counts; at most one per unit |
| `ok` | BOOLEAN | passed its checks |
| `problems` | VARCHAR[] | why not |
| `facts` | VARCHAR | JSON, the counts from `checks.json` |
| `token`, `condition` | VARCHAR | |
| `start_s`, `end_s` | BIGINT | |
| `sha256` | VARCHAR | the unit's |
| `pages` | INTEGER | |
| `recv_ms` | BIGINT | when its last page arrived |
| `checks_version` | INTEGER | |
| `selection_sha256` | VARCHAR | of the folder's `selection.json`, if it has one |

Its footer carries `lake.format` (`polymarket-lake.manifest.v1`) and `lake.stream`.

The manifest holds nothing the sidecars do not, so it is safe to delete: `pmlake build`
writes it again. `pull`, `build` and `select` keep it current, and `pmlake verify` works it
out again from every sidecar and compares. A folder whose sidecars cannot be read when its
rows are worked out is left out; `verify` reports the folder.

## landing and ledger

A landing file is the raw log of one pull of one stream, as gzip JSON lines:

```
{"k":"start"}  {"k":"unit"}  {"k":"resp", "p": <body as received>}
{"k":"done"}   {"k":"fail"}  {"k":"end"}
```

A unit counts only once its `done` line is there. Landing is temporary: a file is deleted
`keep_days` after its bronze copy was verified. Read bronze, not landing.

A ledger file records that a landing file was built into bronze, when, into which parts,
and whether it was damaged. It is what `clean` consults before deleting anything.
