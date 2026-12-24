"""Which days silver should hold, the bronze versions each is made from, and whether the day on disk
was made from them."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from polymarket_lake.silver.tables import Table
from polymarket_lake.store import layout, manifest
from polymarket_lake.store.files import read_json, sha256_text
from polymarket_lake.times import ONE_DAY, days_between, midnight

FORMAT = "polymarket-lake.silver.v1"


@dataclass(frozen=True, slots=True, order=True)
class Input:
    """One bronze version a day is made from: a unit as the manifest selects it."""

    unit: str
    start: str
    part: int
    sha256: str
    token: str | None


def wanted(root: Path, table: Table, *, fresh: bool = False) -> dict[str, list[Input]]:
    """Every day bronze has a selected version for, with those versions."""
    with duckdb.connect() as con:
        manifest.load(con, root, table.stream, fresh=fresh)
        rows = con.execute(
            "SELECT unit, strftime(start, '%Y-%m-%d'), part, sha256, token, start_s, end_s FROM m WHERE selected"
        ).fetchall()
    out: dict[str, list[Input]] = {}
    for unit, start, part, digest, token, start_s, end_s in rows:
        found = Input(str(unit), str(start), int(part), str(digest), None if token is None else str(token))
        days = [date.fromisoformat(found.start)] if start_s is None else days_between(start_s, end_s)
        for day in days:
            out.setdefault(day.isoformat(), []).append(found)
    return {day: sorted(found) for day, found in sorted(out.items())}


def ended(day: str, now_s: float) -> bool:
    return midnight(date.fromisoformat(day) + ONE_DAY) <= now_s


def inputs_sha256(inputs: Sequence[Input]) -> str:
    return sha256_text(json.dumps([[i.unit, i.start, i.part, i.sha256] for i in inputs], separators=(",", ":")))


def read_meta(folder: Path) -> dict[str, Any] | None:
    """A day's day.json, or None if it cannot be read."""
    try:
        return read_json(folder / layout.DAY)
    except (OSError, ValueError):
        return None


def stale(meta: dict[str, Any] | None, version: str, inputs: Sequence[Input]) -> str | None:
    """Why the day with this day.json has to be built again, if it has to."""
    if meta is None or meta.get("format") != FORMAT:
        return f"{layout.DAY} is unreadable or in another format"
    if meta.get("transform") != version:
        return "made by another version of its transform"
    if meta.get("inputs_sha256") != inputs_sha256(inputs):
        return "behind bronze"
    return None


def up_to_date(folder: Path, version: str, inputs: Sequence[Input]) -> bool:
    """Whether the day on disk is whole and was made from these inputs by this transform."""
    whole = (folder / layout.DATA).is_file() and (folder / layout.COVERAGE).is_file()
    return whole and stale(read_meta(folder), version, inputs) is None
