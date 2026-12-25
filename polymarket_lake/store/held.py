"""What bronze holds, and which version of a unit readers use."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from polymarket_lake.errors import BronzeError
from polymarket_lake.store import layout, parts
from polymarket_lake.store.files import read_json, write_json
from polymarket_lake.units import Unit, unit_from_json


@dataclass(frozen=True, slots=True)
class Stored:
    """One version of a unit, as its part.json and checks.json describe it."""

    unit: Unit
    part: int
    sha256: str
    ok: bool
    problems: tuple[str, ...]
    facts: dict[str, object]
    pages: int
    recv_ms: int
    folder: Path
    checks: int  # the version of the checks that judged it

    def payloads(self) -> list[str]:
        return parts.payloads(self.folder, self.unit.id)


def versions(root: Path, stream: str, start: str) -> dict[str, list[Stored]]:
    out: dict[str, list[Stored]] = {}
    for folder in layout.parts(layout.start_dir(root, stream, start)).values():
        meta = read_json(folder / layout.PART)
        judged = read_json(folder / layout.CHECKS)
        for u in meta["units"]:
            unit = unit_from_json(u["unit"])
            v = judged["units"][unit.id]
            out.setdefault(unit.id, []).append(
                Stored(
                    unit, int(meta["part"]), str(u["sha256"]), not v["problems"], tuple(v["problems"]),
                    dict(v["facts"]), int(u["pages"]), int(u["recv_ms"]), folder, int(judged["version"]),
                )
            )
    return out


def overrides(root: Path, stream: str, start: str) -> dict[str, int]:
    path = layout.start_dir(root, stream, start) / layout.SELECTION
    return {str(k): int(v) for k, v in read_json(path).items()} if path.exists() else {}


def pick(held: dict[str, list[Stored]], chosen: dict[str, int]) -> dict[str, Stored]:
    """The version readers use: the first one that passed its checks, unless `select` changed it."""
    out: dict[str, Stored] = {}
    for uid, found in held.items():
        want = chosen.get(uid)
        use = next((s for s in found if (s.part == want if want is not None else s.ok)), None)
        if use is not None:
            out[uid] = use
    return out


def selected(root: Path, stream: str, start: str) -> dict[str, Stored]:
    return pick(versions(root, stream, start), overrides(root, stream, start))


def newest(root: Path, stream: str, prefix: str, *, start: str | None = None) -> Stored | None:
    """The selected unit that arrived last of those whose id begins with `prefix`, on `start` if given."""
    for day in [start] if start is not None else reversed(layout.starts(root, stream)):
        found = [s for uid, s in selected(root, stream, day).items() if uid.startswith(prefix)]
        if found:
            return max(found, key=lambda s: s.recv_ms)
    return None


def select(root: Path, unit_id: str, start: str, part: int) -> Stored:
    stream = unit_id.split("/", 1)[0]
    found = versions(root, stream, start).get(unit_id, [])
    use = next((s for s in found if s.part == part), None)
    if use is None:
        raise BronzeError(f"{unit_id} has no version in part {part}; held: {[s.part for s in found] or 'none'}")
    if not use.ok:
        raise BronzeError(f"{unit_id} part {part} failed its checks: {'; '.join(use.problems)}")
    chosen = overrides(root, stream, start) | {unit_id: part}
    write_json(layout.start_dir(root, stream, start) / layout.SELECTION, chosen)
    return use
