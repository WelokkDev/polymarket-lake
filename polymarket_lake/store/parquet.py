"""DuckDB, as the one thing that reads and writes Parquet here."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

Columns = tuple[tuple[str, str], ...]


def query(sql: str, *params: object) -> list[tuple[Any, ...]]:
    with duckdb.connect() as con:
        return con.execute(sql, params).fetchall()


def one_row(con: duckdb.DuckDBPyConnection, sql: str) -> tuple[int, ...]:
    found = con.execute(sql).fetchone()
    assert found is not None
    return tuple(int(v) for v in found)


def records(cur: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """The rows of the query just run on `cur`, each by column name."""
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def declare(columns: Columns) -> str:
    return ", ".join(f"{name} {kind}" for name, kind in columns)


def copy_out(con: duckdb.DuckDBPyConnection, select: str, file: Path, meta: dict[str, str]) -> None:
    kv = ", ".join(f"{lit(k)}: {lit(v)}" for k, v in meta.items())
    con.execute(f"COPY ({select}) TO {lit(file)} (FORMAT PARQUET, COMPRESSION zstd, KV_METADATA {{{kv}}})")


def read(file: Path) -> str:
    """SQL for the rows of one file, without the columns DuckDB would make of folders like day=."""
    return f"read_parquet({lit(file)}, hive_partitioning = false)"


def differing(con: duckdb.DuckDBPyConnection, table: str, file: Path, where: str = "true") -> int:
    """Rows in `table` or in the file but not in both, counting repeats, of those `where` picks."""
    here, there = f"SELECT * FROM {table} WHERE {where}", f"SELECT * FROM {read(file)} WHERE {where}"
    (off,) = one_row(con, f"SELECT count(*) FROM (({here} EXCEPT ALL {there}) UNION ALL ({there} EXCEPT ALL {here}))")
    return off


def lit(value: str | Path) -> str:
    text = value.as_posix() if isinstance(value, Path) else value
    return "'" + text.replace("'", "''") + "'"
