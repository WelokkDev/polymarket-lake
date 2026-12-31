# polymarket-lake

> **Work in progress.** Early and incomplete: commands, file formats and the
> Python API can change without notice.

Save [Polymarket](https://polymarket.com) market data on your own disk, as Parquet.

Unofficial, and not affiliated with Polymarket. It calls Polymarket's public API,
without a key and well under the published rate limits. Read
[their terms](https://polymarket.com/tos) before using it, and don't republish what
you collect. Professional firms need a written agreement with Polymarket to use its data.

## Status

**Built:** the daily catalog (events, markets, rules, volume), 1-minute prices (coarser for
older days), every trade, typed tables, search, and price lookups.

**Not yet:** the live order book.

## Quick start

Needs Python 3.12 and [uv](https://docs.astral.sh/uv/).

```sh
uv sync
cp polymarket-lake.example.toml polymarket-lake.toml   # what to watch, where to put it
uv run pmlake pull
uv run pmlake status
```

Polymarket keeps 1-minute prices for 7 days, so run `pull` at least every 5. It asks only for what is
missing. Older days come at 5 minutes (up to 60 days back), 30 minutes (90) or 12 hours (any age).

Trades are off until you set `fills = true` in the settings. The first pull then goes back up to 3 years,
which can take hours. You can stop it: the next one goes on from there.

All pulls on your computer share one speed, so you don't have to think about rate limits. A big pull says
what it will take and asks first; in a script, add `--yes`.

### Getting just one thing

```sh
uv run pmlake pull --tag box-office --from 2026-10-12 --to 2026-10-25
uv run pmlake pull <market>        # or an event: a slug, a link or a whole id
```

This needs no settings, and later pulls don't keep it up to date. To follow a tag from a given day on, set
`from` in the settings instead.

With days (UTC), you get every market open on any of them, including those closed since. A tag alone gives
the markets open now, back to their start. `--fills` adds every trade.

## Reading the lake

```sh
uv run pmlake find iran ceasefire     # search, most traded first
uv run pmlake show <market>           # ids, rules, and which days are held
uv run pmlake price <market> --at "2026-11-29 09:30 America/New_York"
uv run pmlake fills <market> --day 2026-11-29    # its trades on a UTC day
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
lake.fills("<market>", "2026-11-29T14:00Z", "2026-11-29T15:00Z")
lake.sql("SELECT * FROM markets_latest").fetchall()
```

You get the newest price known at that time, never a later one. Its `status` is:

| | |
|---|---|
| `ok` | nothing newer could have been known |
| `stale` | Polymarket skipped some prices, or trading stopped; `age_s` is its age in seconds |
| `no_price` | the day is held, but no price was known yet |
| `not_covered` | the lake does not hold that day for the market |

`age_s` counts from the end of the price's bucket. Polymarket gives the first price in a bucket, so the
price itself can be up to a bucket older: a minute for 1-minute prices, 12 hours for 12-hour ones. Check
`bucket_s` before relying on an old price.

**Volume is in shares, not dollars.** For dollars, use `usd` in `trades`.

A trade whose two sides don't add up is kept, with `balanced` false: its numbers may be wrong.

In SQL:

| | |
|---|---|
| `prices` | every price; `prices_1m`, `prices_5m`, `prices_30m` and `prices_12h` hold one resolution each |
| `trades` | one row per trade; `chance` is its price as the chance of the first outcome, as in `prices` |
| `fills` | both sides of every trade, so a sum counts each trade twice |
| `markets_latest` | each market as last listed |
| `markets` | every listing of every market |
| `coverage`, `price_coverage` | which days are held for each market |
| `price_asof(token, time)`, `prices_asof(tokens, time)`, `prices_at(tokens, times)` | prices at a time, or several |
| `traded_before(conditions, times, hours := 24)` | what was traded in the hours before each time |

### Building your own table

`prices_at` and `traded_before` take many markets and times. Joined, they give one row per market and time:

```python
markets = lake.find("ceasefire", limit=None)
times = [f"2026-11-{day} 12:00 Europe/London" for day in (24, 25, 26, 27)]

prices = lake.prices_at(markets, times)                    # price, age_s, status, bucket_s, ...
traded = lake.traded_before(markets, times, hours=48)      # trades, shares, usd, unbalanced
table = prices.join(traded, "slug, condition, token, asked_at", how="left")
table.fetchall()                                           # or .df() with pandas, .pl() with Polars and PyArrow
```

What was traded is empty unless all of those hours are held, so 0 means nothing was traded. If each market
has its own time, give two lists of the same length and `paired=True`.

**`find` has hindsight:** it knows which markets went on to be traded, or have closed. To study the past,
choose markets by what was known then, such as `shares` in this table.

## How data is stored

- **landing**: every response as received, minus the names, bios and pictures in trades. Deleted
  `keep_days` (default 7) after its bronze copy is verified.
- **bronze**: the same text in Parquet, never edited or overwritten.
- **manifest**: which copy of each window in bronze counts.
- **silver**: typed prices, fills and markets, one folder per UTC day. Every price and fill, and the
  main market fields, are checked against bronze by separate code before a day is stored.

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
| `plan.py`, `estimate.py`, `pull.py`, `walk.py`, `status.py` | What to ask for, how much that is, asking for it, cutting the trade feed into days, what is held. |
| `cli.py`, `report.py`, `config.py` | `pmlake` and its settings. |
| `errors.py`, `units.py`, `times.py`, `values.py`, `filelock.py`, `version.py` | Shared by all of them. |

## License

[MIT](LICENSE)
