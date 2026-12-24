"""Bringing silver up to date with bronze.

A day is a function of the bronze versions the manifest selects for it and of its table's
transform. It is built once it has ended, built again when either changes, and removed when bronze
holds nothing for it any more. If building one again fails, the old day stays: `verify` says it is
behind until a build succeeds."""

from __future__ import annotations

import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from polymarket_lake.silver import transform
from polymarket_lake.silver.days import SilverError, day_builder
from polymarket_lake.silver.inputs import ended, up_to_date, wanted
from polymarket_lake.silver.tables import TABLES, Table
from polymarket_lake.store import layout
from polymarket_lake.store.files import remove_folder
from polymarket_lake.store.parts import BronzeError
from polymarket_lake.times import Clock, to_ms


@dataclass
class TableBuild:
    table: str
    built: list[str] = field(default_factory=list[str])
    removed: list[str] = field(default_factory=list[str])
    failed: dict[str, str] = field(default_factory=dict[str, str])  # day, or "" for the whole table: why
    rows: int = 0
    bytes: int = 0


def build(root: Path, *, clock: Clock = time.time) -> list[TableBuild]:
    """Bring every table up to date with bronze. Only for a process that holds the lake's lock."""
    for leftover in layout.silver_leftovers(root):
        shutil.rmtree(leftover)
    out: list[TableBuild] = []
    for table in TABLES:
        result = TableBuild(table.name)
        try:
            _update(root, table, clock, result)
        except Exception as e:  # one table must not block the others
            result.failed[""] = _why(e)
        out.append(result)
    return out


def _update(root: Path, table: Table, clock: Clock, result: TableBuild) -> None:
    # Never skip a bronze folder whose sidecars cannot be read: it would look empty, and its days
    # would be removed.
    try:
        want = wanted(root, table)
    except BronzeError as e:
        raise SilverError(f"{e}; nothing was changed") from e
    for day in layout.silver_days(root, table.name):
        if day not in want:
            remove_folder(root, layout.silver_day_dir(root, table.name, day))
            result.removed.append(day)
    version = transform.version(table)
    todo = {
        day: inputs for day, inputs in want.items()
        if ended(day, clock()) and not up_to_date(layout.silver_day_dir(root, table.name, day), version, inputs)
    }
    if not todo:
        return
    with duckdb.connect() as con:
        builder = day_builder(con, root, table, version, todo)
        for day in todo:
            try:
                rows, size = builder.build(day, to_ms(clock()))
            except Exception as e:  # one day must not block the others
                result.failed[day] = _why(e)
            else:
                result.built.append(day)
                result.rows += rows
                result.bytes += size


def _why(e: Exception) -> str:
    return str(e) if isinstance(e, SilverError) else f"{type(e).__name__}: {e}"
