"""The views and macros a `Lake` answers from, made on its connection when it opens:

    prices_1m, prices_5m, prices_30m,
    prices_12h, fills, markets           the silver tables, each with a `day` column
    prices                               the price tables in one
    trades                               a row per transaction: its taker's fill (sql/trades.sql)
    coverage                             a row per table, day and market silver covers
    price_coverage                       the price tables' rows of `coverage`, with bucket_s
    markets_latest                       a row per market: the newest that was listed
    prices_at, prices_asof, price_asof   macros: the price known at an instant (sql/prices.sql)
    traded_before                        macro: what was traded in the hours before an instant (sql/trades.sql)

Silver builds a catalog day only once it has ended, so `markets_latest` also reads the bronze
listings of days silver does not hold yet, with silver's own SQL."""

from __future__ import annotations

from importlib import resources
from pathlib import Path

import duckdb

from polymarket_lake.silver import transform
from polymarket_lake.silver.inputs import wanted
from polymarket_lake.silver.tables import COVERAGE, MARKETS, PRICES, TABLES, Table
from polymarket_lake.store import layout, parquet

_COVERAGE = (("table_name", "VARCHAR"), ("day", "DATE"), *COVERAGE)


def create(con: duckdb.DuckDBPyConnection, root: Path) -> list[str]:
    """Make them all on a new connection. Returns the catalog listings `markets_latest` leaves out
    because they cannot be read, and why."""
    con.execute("SET TimeZone = 'UTC'")
    # DuckDB plans a list given as a parameter as one row, and would join it as of a time by nested
    # loops: a year of days for thousands of markets then takes minutes instead of seconds
    con.execute("SET asof_loop_join_threshold = 0")
    for table in TABLES:
        _silver(con, root, table)
    con.execute(f"CREATE VIEW prices AS {' UNION ALL BY NAME '.join(f'SELECT * FROM {t.name}' for t in PRICES)}")
    _coverage(con, root)
    skipped = _listed(con, root)
    _markets_latest(con)
    for name in ("asked.sql", "prices.sql", "trades.sql"):
        con.execute(resources.files("polymarket_lake.query").joinpath("sql", name).read_text(encoding="utf-8"))
    return skipped


def _silver(con: duckdb.DuckDBPyConnection, root: Path, table: Table) -> None:
    folder = layout.silver_table_dir(root, table.name)
    if any(folder.glob(f"day=*/{layout.DATA}")):
        con.execute(
            f"CREATE VIEW {table.name} AS SELECT * FROM read_parquet({parquet.lit(folder / 'day=*' / layout.DATA)}, "
            "hive_partitioning = true, hive_types = {'day': 'DATE'}, union_by_name = true)"
        )
    else:
        con.execute(f"CREATE VIEW {table.name} AS {_no_rows((*_columns(table), ('day', 'DATE')))}")


def _columns(table: Table) -> parquet.Columns:
    """A silver table's columns, from its transform."""
    with duckdb.connect() as con:
        transform.prepare(con, table)
        return tuple((str(name), str(kind)) for name, kind, *_ in con.execute("DESCRIBE silver").fetchall())


def _no_rows(columns: parquet.Columns) -> str:
    return f"SELECT {', '.join(f'NULL::{kind} AS {name}' for name, kind in columns)} WHERE false"


def _coverage(con: duckdb.DuckDBPyConnection, root: Path) -> None:
    columns = ", ".join(name for name, _ in COVERAGE)
    parts: list[str] = []
    for table in TABLES:
        folder = layout.silver_table_dir(root, table.name)
        if any(folder.glob(f"day=*/{layout.COVERAGE}")):
            parts.append(
                f"SELECT {parquet.lit(table.name)} AS table_name, day, {columns} "
                f"FROM read_parquet({parquet.lit(folder / 'day=*' / layout.COVERAGE)}, "
                "hive_partitioning = true, hive_types = {'day': 'DATE'})"
            )
    con.execute(f"CREATE VIEW coverage AS {' UNION ALL '.join(parts) or _no_rows(_COVERAGE)}")
    buckets = ", ".join(f"({parquet.lit(t.name)}, {t.bucket_s})" for t in PRICES)
    con.execute(
        "CREATE VIEW price_coverage AS SELECT c.*, b.bucket_s FROM coverage c "
        f"JOIN (VALUES {buckets}) b(table_name, bucket_s) USING (table_name)"
    )


def _listed(con: duckdb.DuckDBPyConnection, root: Path) -> list[str]:
    """Table `listed`: the markets of the bronze listings from days silver does not hold yet. Each
    listing is read on its own, so that one that cannot be read does not take the others with it;
    returns those, and why."""
    con.execute("CREATE TEMP TABLE listed AS SELECT * FROM markets WHERE false")
    built = set(layout.silver_days(root, MARKETS.name))
    waiting = [(day, i) for day, found in wanted(root, MARKETS).items() if day not in built for i in found]
    skipped: list[str] = []
    if waiting:
        with transform.prepared(con, MARKETS):
            for day, listing in waiting:
                try:
                    transform.read(con, root, MARKETS, [listing])
                    con.execute(
                        f"INSERT INTO listed BY NAME SELECT *, DATE {parquet.lit(day)} AS day FROM silver "
                        "WHERE market_id IS NOT NULL"
                    )
                except duckdb.Error as e:
                    skipped.append(f"{listing.unit}: {e}")
    return skipped


def _markets_latest(con: duckdb.DuckDBPyConnection) -> None:
    every = "(SELECT * FROM markets UNION ALL BY NAME SELECT * FROM listed)"
    # The window keeps every column of every row it is given in memory, so the join first cuts the
    # rows to each market's newest, and the window only settles ties.
    con.execute(
        "CREATE VIEW markets_latest AS "
        f"SELECT * FROM {every} "
        f"SEMI JOIN (SELECT market_id, max(recv_ms) AS recv_ms FROM {every} GROUP BY market_id) "
        "USING (market_id, recv_ms) "
        "QUALIFY row_number() OVER (PARTITION BY market_id ORDER BY recv_ms DESC, listing, page, event_id) = 1"
    )
