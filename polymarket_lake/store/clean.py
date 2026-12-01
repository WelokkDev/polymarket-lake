"""Deletes landing files, once bronze is proven to hold everything in them."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from polymarket_lake.store import layout, parts
from polymarket_lake.store.files import read_json, sha256_file
from polymarket_lake.store.held import versions
from polymarket_lake.store.landing import LandingReader, fetched
from polymarket_lake.times import DAY_S


@dataclass(frozen=True, slots=True)
class Verdict:
    path: Path
    delete: bool
    why: str
    size: int


def clean(root: Path, keep_days: int | None, now_ms: int, *, dry_run: bool = False) -> list[Verdict]:
    verdicts = [_review(root, p, keep_days, now_ms) for p in layout.landing_files(root)]
    if not dry_run:
        for v in verdicts:
            if v.delete:
                v.path.unlink()
    return verdicts


def _review(root: Path, path: Path, keep_days: int | None, now_ms: int) -> Verdict:
    size = path.stat().st_size

    def keep(why: str) -> Verdict:
        return Verdict(path, False, why, size)

    ledger_file = layout.ledger_path(root, path)
    if not ledger_file.exists():
        return keep("not in bronze yet")
    ledger = read_json(ledger_file)
    if ledger["damage"]:
        return keep(f"damaged: {ledger['damage']}")
    if ledger["incomplete"]:
        return keep(_never_finished(ledger["incomplete"]))
    if ledger["verified_ms"] is None:
        return keep("bronze was never verified")
    if keep_days is None:
        return keep("keep_days is forever")
    age = (now_ms - int(ledger["verified_ms"])) / (DAY_S * 1000)
    if age < keep_days:
        return keep(f"verified {age:.1f} days ago, kept for {keep_days}")
    try:
        why = _differs_from_bronze(root, path, str(ledger["sha256"]))
    except Exception as e:  # unreadable bronze or landing: never a reason to delete
        why = f"could not compare with bronze ({type(e).__name__}: {e})"
    if why is not None:
        return keep(why)
    return Verdict(path, True, f"verified {age:.1f} days ago and matches bronze", size)


def _never_finished(units: list[str]) -> str:
    return f"{len(units)} unit(s) never finished, so not in bronze"


def _differs_from_bronze(root: Path, path: Path, recorded: str) -> str | None:
    if sha256_file(path) != recorded:
        return "the file changed since it was built"
    rows: dict[tuple[str, str], set[tuple[str, int, str]]] = {}  # place -> unit, page, payload digest
    failed: dict[tuple[str, str], set[tuple[str, str]]] = {}  # place -> unit, digest
    bad = 0
    unfinished: list[str] = []
    reader = LandingReader(path)
    for f in fetched(reader, unfinished):
        uid, place = f.unit.id, f.unit.place
        if place not in rows:
            rows[place] = set()
            for folder in layout.parts(layout.start_dir(root, *place)).values():
                issues = parts.part_issues(folder)
                if issues:
                    return f"bronze is damaged: {folder.relative_to(root).as_posix()}: {issues[0]}"
                back = parts.read_back(folder / layout.DATA)
                rows[place] |= {(u, n, digest) for (u, n), (digest, _) in back.items()}
            failed[place] = {(u, s.sha256) for u, found in versions(root, *place).items() for s in found if not s.ok}
        for p in f.pages:
            if (uid, p.n, p.sha256) not in rows[place]:
                return f'bronze does not match "{uid}" page {p.n}'
        bad += (uid, f.sha256) in failed[place]
    if reader.damage is not None:
        return f"damaged: {reader.damage}"
    if unfinished:
        return _never_finished(unfinished)
    return f"{bad} unit(s) failed a check" if bad else None
