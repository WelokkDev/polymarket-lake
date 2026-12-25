# polymarket-lake

> **Work in progress.** Early and incomplete: commands, file formats and the
> Python API can change without notice.

Save [Polymarket](https://polymarket.com) market data on your own disk, as Parquet.

Unofficial, and not affiliated with Polymarket. It calls Polymarket's public API,
without a key and well under the published rate limits. Read
[their terms](https://polymarket.com/tos) before using it, and don't republish what
you collect.

## Status

**Built:** the daily catalog (events, markets, rules, volume), 1-minute prices (5- and 30-minute
for older days), typed tables, search, and price lookups.

**Not yet:** trades, the live order book.

## Quick start

Needs Python 3.12 and [uv](https://docs.astral.sh/uv/).

```sh
uv sync
cp polymarket-lake.example.toml polymarket-lake.toml   # what to watch, where to put it
uv run pmlake pull
uv run pmlake status
```

Polymarket keeps 1-minute prices for about a week, so run `pull` at least every
5 days. It asks only for what is missing.

## Reading the lake

```sh
uv run pmlake find iran ceasefire     # search, most traded first
uv run pmlake show <market>           # ids, rules, and which prices are held
uv run pmlake price <market> --at "2026-11-29 09:30 America/New_York"
uv run pmlake sql "SELECT * FROM prices LIMIT 5"
```

`<market>` is a slug, a polymarket.com link, or the start of an id. Times must include a zone.
Every command takes `--json`.

From Python:

```python
import polymarket_lake

lake = polymarket_lake.connect()
p = lake.price_asof("<market>", "2026-11-29 09:30 America/New_York")
p.price, p.age_s, p.status
lake.find("ceasefire")
lake.sql("SELECT * FROM markets_latest").fetchall()
```

You get the newest price known at that time, never a later one. Its `status` is:

| | |
|---|---|
| `ok` | nothing newer could have been known |
| `stale` | Polymarket skipped some prices, or trading stopped; `age_s` is its age in seconds |
| `no_price` | the day is held, but no price was known yet |
| `not_covered` | the lake does not hold that day for the market |

In SQL:

| | |
|---|---|
| `prices` | every price; `prices_1m`, `prices_5m` and `prices_30m` hold one resolution each |
| `markets_latest` | each market as last listed |
| `markets` | every listing of every market |
| `coverage`, `price_coverage` | which days are held for each market |
| `price_asof(token, time)`, `prices_asof(tokens, time)` | prices at a time |

## How data is stored

- **landing**: every response as received. Deleted `keep_days` (default 7) after its bronze copy
  is verified.
- **bronze**: the same text in Parquet, never edited or overwritten.
- **manifest**: which copy of each window in bronze counts.
- **silver**: typed prices and markets, one folder per UTC day. Every price, and the main market
  fields, are checked against bronze by separate code before a day is stored.

The manifest and silver are worked out from bronze: `pmlake build` makes them again.

To read the files without this package, see [FORMAT.md](FORMAT.md).

## Development

```sh
uv run ruff check
uv run pyright
uv run pytest
```

Don't run `ruff format`: it would rewrite most files. Follow the style of the file you are editing.

| | |
|---|---|
| `source/` | Polymarket: the HTTP client, the requests, reading its answers. Never touches the lake. |
| `store/` | The lake on disk, as in [FORMAT.md](FORMAT.md). Never makes a request. |
| `silver/` | The typed tables: their SQL, building them, checking them. |
| `query/` | Reading the lake: `connect()`, its views, and the commands that read. |
| `plan.py`, `pull.py`, `status.py` | What to ask for, asking for it, what is held. |
| `cli.py`, `report.py`, `config.py` | `pmlake` and its settings. |
| `errors.py`, `units.py`, `times.py`, `values.py`, `version.py` | Shared by all of them. |

## License

[MIT](LICENSE)
