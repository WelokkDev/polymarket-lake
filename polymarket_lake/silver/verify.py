"""Silver on disk against what bronze holds: everything wrong with it, or how far behind it is."""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path

from polymarket_lake.silver import transform
from polymarket_lake.silver.inputs import Input, ended, read_meta, stale, up_to_date, wanted
from polymarket_lake.silver.tables import TABLES, Table
from polymarket_lake.store import layout
from polymarket_lake.store.files import read_json, sha256_file
from polymarket_lake.times import Clock


@dataclass(frozen=True, slots=True)
class TableStatus:
    table: str
    days: int
    first: str | None
    last: str | None
    rows: int
    bytes: int
    behind: int  # days missing, out of date, or with nothing in bronze behind them


def verify(root: Path, *, clock: Clock = time.time) -> tuple[int, list[str]]:
    """How many silver days there are, and everything wrong with them: damage, and days that are
    missing or no longer say what bronze holds."""
    issues = [f"{p.relative_to(root).as_posix()}: left over from an interrupted build" for p in layout.silver_leftovers(root)]
    count = 0
    for table in TABLES:
        version = transform.version(table)
        try:
            want: dict[str, list[Input]] | None = wanted(root, table, fresh=True)
        except Exception as e:  # unreadable sidecars: reported, never fatal to the rest of verify
            issues.append(f"silver/{table.name}: could not work out what it should hold ({type(e).__name__}: {e})")
            want = None
        days = layout.silver_days(root, table.name)
        count += len(days)
        for day in days:
            folder = layout.silver_day_dir(root, table.name, day)
            where = folder.relative_to(root).as_posix()
            try:
                issues.extend(f"{where}: {w}" for w in _day_issues(folder, version, want, day))
            except Exception as e:
                issues.append(f"{where}: unreadable ({type(e).__name__}: {e})")
        for day in want or {}:
            if ended(day, clock()) and day not in days:
                issues.append(f"silver/{table.name}/day={day} is missing; run build")
    return count, issues


def _day_issues(folder: Path, version: str, want: dict[str, list[Input]] | None, day: str) -> list[str]:
    meta = read_json(folder / layout.DAY)
    issues: list[str] = []
    for name, key in ((layout.DATA, "data_sha256"), (layout.COVERAGE, "coverage_sha256")):
        file = folder / name
        if not file.exists():
            issues.append(f"{name} is missing; run build")
        elif sha256_file(file) != meta[key]:
            issues.append(f"{name} differs from its recorded SHA-256; delete the folder and run build")
    if want is not None:
        why = stale(meta, version, want[day]) if day in want else "bronze holds nothing for it any more"
        if why is not None:
            issues.append(f"{why}; run build")
    return issues


def status(root: Path, *, clock: Clock = time.time) -> list[TableStatus]:
    return [_status(root, table, clock()) for table in TABLES]


def _status(root: Path, table: Table, now_s: float) -> TableStatus:
    version = transform.version(table)
    want = wanted(root, table)
    folders = {day: layout.silver_day_dir(root, table.name, day) for day in layout.silver_days(root, table.name)}
    unwanted = folders.keys() - want.keys()
    due = [
        day for day, inputs in want.items()
        if ended(day, now_s) and not up_to_date(layout.silver_day_dir(root, table.name, day), version, inputs)
    ]
    metas = [meta for folder in folders.values() if (meta := read_meta(folder)) is not None]
    return TableStatus(
        table=table.name, days=len(folders), first=min(folders, default=None), last=max(folders, default=None),
        rows=sum(int(meta["rows"]) for meta in metas),
        bytes=sum(p.stat().st_size for folder in folders.values() for p in folder.iterdir()),
        behind=len(unwanted) + len(due),
    )
