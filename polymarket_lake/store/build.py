"""Landing -> bronze. Nothing is overwritten: an answer already held is left alone, and a
different one becomes a further part."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from itertools import groupby
from pathlib import Path

from polymarket_lake.store import layout, parts
from polymarket_lake.store.files import write_json
from polymarket_lake.store.held import versions
from polymarket_lake.store.landing import Fetched, LandingReader, Scan, fetched, scan
from polymarket_lake.times import Clock, to_ms

PART_BYTES = 96 << 20


@dataclass
class Built:
    landing: Path
    parts: list[Path] = field(default_factory=list[Path])
    stored: int = 0
    already_held: int = 0
    different: list[str] = field(default_factory=list[str])
    not_ok: list[str] = field(default_factory=list[str])
    unbalanced: list[str] = field(default_factory=list[str])  # trades kept that do not add up
    incomplete: list[str] = field(default_factory=list[str])
    damage: str | None = None
    error: str | None = None
    bytes: int = 0


def build_all(root: Path, *, clock: Clock = time.time) -> list[Built]:
    parts.recheck(root)
    out: list[Built] = []
    for path in layout.unbuilt(root):
        try:
            out.append(build(root, path, clock=clock))
        except Exception as e:  # one bad file must not block the others
            out.append(Built(path, error=f"{type(e).__name__}: {e}"))
    return out


def build(root: Path, landing: Path, *, clock: Clock = time.time) -> Built:
    seen = scan(landing)
    result = Built(landing, damage=seen.damage)
    verified_ms = None
    if not seen.untrusted:
        _store(root, seen, result, clock)
        verified_ms = to_ms(clock())
    write_json(layout.ledger_path(root, landing), _ledger(root, seen, result, verified_ms))
    return result


def _store(root: Path, seen: Scan, result: Built, clock: Clock) -> None:
    def flush() -> None:
        if batch:
            w = parts.write(root, list(batch.values()), result.landing, seen, to_ms(clock()))
            result.parts.append(w.folder)
            result.not_ok.extend(w.not_ok)
            result.unbalanced.extend(w.unbalanced)
            result.stored += len(batch)
            result.bytes += w.bytes

    units = fetched(LandingReader(result.landing), result.incomplete)
    for place, group in groupby(units, key=lambda f: f.unit.place):
        held = versions(root, *place)
        batch: dict[str, Fetched] = {}
        size = 0
        for f in group:
            uid, digest = f.unit.id, f.sha256
            twin = batch.get(uid)
            if size + f.bytes > PART_BYTES or (twin is not None and twin.sha256 != digest):
                flush()
                held, batch, size = versions(root, *place), {}, 0
            before = held.get(uid, [])
            if uid in batch or any(s.sha256 == digest for s in before):
                result.already_held += 1
                continue
            if any(s.ok for s in before):
                result.different.append(uid)
            batch[uid] = f
            size += f.bytes
        flush()


def _ledger(root: Path, seen: Scan, b: Built, verified_ms: int | None) -> dict[str, object]:
    return {
        "landing": b.landing.relative_to(root).as_posix(), "sha256": seen.sha256, "size": seen.size,
        "damage": seen.damage, "untrusted": seen.untrusted, "verified_ms": verified_ms,
        "parts": [p.relative_to(root).as_posix() for p in b.parts],
        "stored": b.stored, "already_held": b.already_held, "different": b.different, "incomplete": b.incomplete,
    }
