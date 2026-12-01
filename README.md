# polymarket-lake

> **Work in progress.** Early and incomplete: commands, file formats and the
> Python API can change without notice.

Save [Polymarket](https://polymarket.com) market data on your own disk, as Parquet.

Unofficial, and not affiliated with Polymarket. It calls Polymarket's public API,
without a key and well under the published rate limits. Read
[their terms](https://polymarket.com/tos) before using it, and don't republish what
you collect.

## Status

| | |
|---|---|
| Daily catalog (events, markets, rules, volume) | Built |
| 1-minute prices, plus 5- and 30-minute prices for older days | Built |
| Raw files checked into Parquet | Built |
| Typed tables, DuckDB queries, search | Not built yet |
| Trades | Not built yet |
| Live order book recorder | Not built yet |

## Quick start

Needs Python 3.12 and [uv](https://docs.astral.sh/uv/).

```sh
uv sync
cp polymarket-lake.example.toml polymarket-lake.toml   # what to watch, where to put it
uv run pmlake pull
uv run pmlake status
```

Polymarket keeps 1-minute prices for about a week, so run `pull` at least every
5 days. It asks only for what isn't held yet, so a missed night costs nothing.

## How data is stored

- **landing**: every response as received, in gzip JSON lines.
- **bronze**: the same text in Parquet. Nothing is edited or overwritten. Each file
  is read back and compared before it counts.
- **manifest**: one small Parquet file per stream that lists what bronze holds and which
  copy of each window counts. It is worked out from bronze and safe to delete.

To read the lake from DuckDB without this package, join bronze against the manifest;
[FORMAT.md](FORMAT.md) has the query and every file's layout.

A landing file is deleted `keep_days` (default 7) after its bronze copy was verified,
and only if the two still match. Damaged or unfinished files are never deleted.

A market's day counts as held only if Polymarket still promised that resolution when
it was asked, the answer was complete, and it passed its checks.

## Development

```sh
uv run ruff check
uv run pyright
uv run pytest
```

| | |
|---|---|
| `source/` | Polymarket: the HTTP client, the requests, reading its answers. Never touches the lake. |
| `store/` | The lake on disk, as in [FORMAT.md](FORMAT.md). Never makes a request. |
| `plan.py`, `pull.py`, `status.py` | What to ask for, asking for it, what is held. |
| `cli.py`, `config.py` | `pmlake` and its settings. |
| `units.py`, `times.py`, `values.py` | Shared by all of them. |

## License

[MIT](LICENSE)
