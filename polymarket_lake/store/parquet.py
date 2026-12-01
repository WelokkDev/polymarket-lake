"""DuckDB, as the one thing that reads and writes Parquet here."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

Columns = tuple[tuple[str, str], ...]


def query(sql: str, *params: object) -> list[tuple[Any, ...]]:
    with duckdb.connect() as con:
        return con.execute(sql, params).fetchall()


def declare(columns: Columns) -> str:
    return ", ".join(f"{name} {kind}" for name, kind in columns)


def copy_out(con: duckdb.DuckDBPyConnection, select: str, file: Path, meta: dict[str, str]) -> None:
    kv = ", ".join(f"{lit(k)}: {lit(v)}" for k, v in meta.items())
    con.execute(f"COPY ({select}) TO {lit(file)} (FORMAT PARQUET, COMPRESSION zstd, KV_METADATA {{{kv}}})")


def lit(value: str | Path) -> str:
    text = value.as_posix() if isinstance(value, Path) else value
    return "'" + text.replace("'", "''") + "'"
