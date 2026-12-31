"""The transforms are the SQL files in sql/, run in order by `prepare`; `read` then hands them
bronze and `run` makes one day of it at a time. Windows of prices and fills cover several days, so
they are parsed once by `hold` and kept until `release`. A table's version is the SHA-256 of its definition
in tables.py and of the files it runs, so changing either rebuilds every day of the table."""

from __future__ import annotations

import hashlib
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from datetime import date
from importlib import resources
from pathlib import Path
from typing import NamedTuple

import duckdb

from polymarket_lake.silver.inputs import Input
from polymarket_lake.silver.tables import Table
from polymarket_lake.store import layout, parquet, parts
from polymarket_lake.times import DAY_S, midnight

RUNNER = 1  # bump when what `run` hands the SQL changes
SHARED = ("macros.sql",)
_BRONZE = ", ".join(f"d.{name}" for name, _ in parts.COLUMNS)


class Page(NamedTuple):
    """One row of bronze, as far as silver reads it."""

    unit: str
    page: int
    token: str | None
    payload: str
    condition: str | None = None


def files(table: Table) -> tuple[str, ...]:
    return (*SHARED, table.sql)


def text(name: str) -> str:
    return resources.files("polymarket_lake.silver").joinpath("sql", name).read_text(encoding="utf-8")


def version(table: Table) -> str:
    digest = hashlib.sha256(f"runner {RUNNER}\n{table!r}\n".encode())
    for name in files(table):
        body = text(name).encode()
        digest.update(f"{name} {len(body)}\n".encode() + body)
    return digest.hexdigest()


def prepare(con: duckdb.DuckDBPyConnection, table: Table) -> None:
    """Run the table's files, in order, on a connection that then builds any number of its days."""
    con.execute("SET TimeZone = 'UTC'")
    con.execute("CREATE OR REPLACE TEMP TABLE job (day DATE, start_s BIGINT, end_s BIGINT)")
    con.execute("CREATE OR REPLACE TEMP TABLE job_units (unit VARCHAR)")
    con.execute(f"CREATE OR REPLACE TEMP TABLE pages ({parquet.declare(parts.COLUMNS)})")
    for name in files(table):
        con.execute(text(name))


@contextmanager
def prepared(con: duckdb.DuckDBPyConnection, table: Table) -> Generator[None]:
    """`prepare`, for a connection that has other uses: when the block ends, the tables, views and
    macros made on it meanwhile are dropped."""
    before = _made(con)
    try:
        prepare(con, table)
        yield
    finally:
        for kind, name in sorted(_made(con) - before):
            con.execute(f"DROP {kind} {name}")


def _made(con: duckdb.DuckDBPyConnection) -> set[tuple[str, str]]:
    """What a transform can leave on a connection: temporary tables and views, and macros."""
    return set(
        con.execute(
            "SELECT 'TABLE', table_name FROM duckdb_tables() WHERE temporary AND NOT internal "
            "UNION ALL SELECT 'VIEW', view_name FROM duckdb_views() WHERE temporary AND NOT internal "
            "UNION ALL SELECT if(function_type = 'table_macro', 'MACRO TABLE', 'MACRO'), function_name "
            "FROM duckdb_functions() WHERE function_type IN ('macro', 'table_macro') AND NOT internal"
        ).fetchall()
    )


def read(con: duckdb.DuckDBPyConnection, root: Path, table: Table, inputs: Sequence[Input]) -> list[Page]:
    """On a prepared connection: make `pages` the bronze rows of these inputs, and return them
    in order of unit and page."""
    found = [(layout.part_dir(root, table.stream, i.start, i.part) / layout.DATA).as_posix() for i in inputs]
    con.execute(
        "CREATE OR REPLACE TEMP TABLE wanted AS SELECT unnest(?::VARCHAR[]) AS file, unnest(?::VARCHAR[]) AS unit",
        [found, [i.unit for i in inputs]],
    )
    con.execute(f"CREATE OR REPLACE TEMP TABLE pages ({parquet.declare(parts.COLUMNS)})")
    con.execute(
        f"INSERT INTO pages SELECT {_BRONZE} "
        "FROM read_parquet(?, hive_partitioning = false, filename = true) d "
        "SEMI JOIN wanted w ON d.filename = w.file AND d.unit = w.unit",
        [sorted(set(found))],
    )
    rows = con.execute("SELECT unit, page, token, payload, condition FROM pages ORDER BY unit, page").fetchall()
    return [Page(*row) for row in rows]


def hold(con: duckdb.DuckDBPyConnection, kept: str) -> None:
    """Parse the windows in `pages` and add their rows to `kept`, the table the transform reads."""
    con.execute(f"INSERT INTO {kept} SELECT * FROM parsed")


def release(con: duckdb.DuckDBPyConnection, kept: str, units: Sequence[str]) -> None:
    """Drop these windows from `kept`. A copy without them, because rows DuckDB deletes can go on
    taking up memory."""
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE {kept} AS SELECT * FROM {kept} WHERE unit NOT IN (SELECT unnest(?::VARCHAR[]))",
        [units],
    )


def run(con: duckdb.DuckDBPyConnection, table: Table, day: str, inputs: Sequence[Input]) -> None:
    """Leave the day's rows in table `out`, in file order, made from `pages` or, for prices and
    fills, from the windows held that are among these inputs."""
    start_s = midnight(date.fromisoformat(day))
    con.execute("DELETE FROM job")
    con.execute("INSERT INTO job VALUES (?::DATE, ?, ?)", [day, start_s, start_s + DAY_S])
    con.execute("DELETE FROM job_units")
    con.execute("INSERT INTO job_units SELECT unnest(?::VARCHAR[])", [[i.unit for i in inputs]])
    con.execute(f"CREATE OR REPLACE TEMP TABLE out AS SELECT * FROM silver ORDER BY {', '.join(table.order)}")
