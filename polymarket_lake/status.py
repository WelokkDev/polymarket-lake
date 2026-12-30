"""What the lake holds, what is waiting, and when the next day of prices expires."""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from polymarket_lake import plan
from polymarket_lake.silver import verify
from polymarket_lake.silver.verify import TableStatus
from polymarket_lake.store import followed, layout, manifest
from polymarket_lake.store.held import UNREADABLE, selected
from polymarket_lake.times import ONE_DAY, Clock, midnight, utc
from polymarket_lake.units import ONCE, STREAMS, TIERS


@dataclass(frozen=True, slots=True)
class StreamStatus:
    stream: str
    units: int
    markets: int
    first: str | None
    last: str | None
    bytes: int
    not_ok: int
    different: int
    unbalanced: int


@dataclass(frozen=True, slots=True)
class Status:
    root: Path
    streams: list[StreamStatus]
    silver: list[TableStatus]
    landing_files: int
    landing_bytes: int
    waiting: int
    last_minute_day: date | None  # of the markets the settings watch
    pull_before: datetime | None


def status(root: Path, *, clock: Clock = time.time) -> Status:
    files = layout.landing_files(root)
    minute = TIERS[0]
    last = max((d for d in (_last_watched(root, minute.stream), _found_held(root)) if d is not None), default=None)
    before = None
    if last is not None and minute.retention_days is not None:
        before = utc(plan.promised_until(minute.retention_days, midnight(last + ONE_DAY)) - plan.MARGIN_S)
    return Status(
        root, [_stream(root, s) for s in STREAMS], verify.status(root, clock=clock), len(files),
        sum(p.stat().st_size for p in files),
        len(layout.unbuilt(root)), last, before,
    )


def _last_watched(root: Path, stream: str) -> date | None:
    """The newest day held of what the settings watch. A pull of other markets does not count: the
    days still owed to the watched ones would look safe."""
    for start in reversed(layout.starts(root, stream)):
        try:
            found = selected(root, stream, start)
        except UNREADABLE:
            continue
        if any(s.unit.asked != ONCE for s in found.values()):
            return date.fromisoformat(start)
    return None


def _found_held(root: Path) -> date | None:
    """The day the last sync with no 1-minute prices to pull found them all held through."""
    try:
        return followed.read(root).through
    except UNREADABLE:
        return None


def _stream(root: Path, stream: str) -> StreamStatus:
    starts = layout.starts(root, stream)
    held = manifest.summary(root, stream)
    size = sum(
        p.stat().st_size for start in starts for p in layout.start_dir(root, stream, start).rglob("*") if p.is_file()
    )
    return StreamStatus(
        stream, held.units, held.markets, starts[0] if starts else None, starts[-1] if starts else None, size,
        held.not_ok, held.different, held.unbalanced,
    )
