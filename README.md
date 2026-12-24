# polymarket-lake

> **Work in progress.** Early and incomplete: commands, file formats and the
> Python API can change without notice.

Save [Polymarket](https://polymarket.com) market data on your own disk, as Parquet.

Unofficial, and not affiliated with Polymarket. It calls Polymarket's public API,
without a key and well under the published rate limits. Read
[their terms](https://polymarket.com/tos) before using it, and don't republish what
you collect.

## Status

**Built:** the daily catalog (events, markets, rules, volume), 1-minute prices, 5- and 30-minute
prices for older days, and typed tables of all of them.

**Not yet:** query and search commands, trades, the live order book.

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

## How data is stored

- **landing**: every response as received. Deleted `keep_days` (default 7) after its bronze copy
  is verified.
- **bronze**: the same text in Parquet, never edited or overwritten.
- **manifest**: which copy of each window in bronze counts.
- **silver**: typed prices and markets, one folder per UTC day. Every price, and the main market
  fields, are checked against bronze by separate code before a day is stored.

The manifest and silver are worked out from bronze: `pmlake build` makes them again.

To read the lake from DuckDB, start with silver. [FORMAT.md](FORMAT.md) has the queries, the
columns, and what to watch out for.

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
| `plan.py`, `pull.py`, `status.py` | What to ask for, asking for it, what is held. |
| `cli.py`, `config.py` | `pmlake` and its settings. |
| `units.py`, `times.py`, `values.py` | Shared by all of them. |

## License

[MIT](LICENSE)
