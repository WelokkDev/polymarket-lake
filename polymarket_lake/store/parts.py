"""A part is a folder of bronze holding data.parquet (one row per response, payload text as
received) and part.json, which are never rewritten, and checks.json, which is recomputed when
the checks change."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import duckdb

from polymarket_lake.errors import BronzeError
from polymarket_lake.store import checks, layout, parquet
from polymarket_lake.store.files import combined, read_json, sha256_file, staged_folder, write_json
from polymarket_lake.store.landing import Fetched, Scan
from polymarket_lake.times import day_of
from polymarket_lake.units import Unit, unit_from_json
from polymarket_lake.version import __version__

FORMAT = "polymarket-lake.bronze.v1"
COLUMNS = (
    ("unit", "VARCHAR"),
    ("page", "INTEGER"),
    ("recv_ms", "BIGINT"),
    ("url", "VARCHAR"),
    ("query", "VARCHAR"),
    ("token", "VARCHAR"),
    ("condition", "VARCHAR"),
    ("start_s", "BIGINT"),
    ("end_s", "BIGINT"),
    ("payload", "VARCHAR"),
)


# ---------- writing ----------


@dataclass(frozen=True, slots=True)
class Written:
    folder: Path
    not_ok: list[str]  # units that failed a check
    unbalanced: list[str]  # trades that do not add up, and where they are
    bytes: int


def write(root: Path, batch: Sequence[Fetched], landing: Path, seen: Scan, now_ms: int) -> Written:
    """Store units of one start folder as its next part. Read back and compared before it counts."""
    stream, start = batch[0].unit.place
    part = max(layout.parts(layout.start_dir(root, stream, start)), default=0) + 1
    final = layout.part_dir(root, stream, start, part)
    with staged_folder(root, final) as tmp:
        file = tmp / layout.DATA
        meta = {"lake.format": FORMAT, "lake.stream": stream, "lake.start": start, "lake.part": str(part)}
        _write_data(file, batch, meta)
        if read_back(file) != {(f.unit.id, p.n): (p.sha256, p.recv_ms) for f in batch for p in f.pages}:
            raise BronzeError(f"{final}: what was read back differs from what was written")
        verdicts = _write_checks(tmp, ((f.unit, [p.payload for p in f.pages]) for f in batch))
        write_json(
            tmp / layout.PART,
            {
                "format": FORMAT, "writer": f"polymarket-lake {__version__}", "engine": f"duckdb {duckdb.__version__}",
                "stream": stream, "start": start, "part": part, "rows": sum(len(f.pages) for f in batch),
                "file_sha256": sha256_file(file), "landing": landing.relative_to(root).as_posix(),
                "landing_sha256": seen.sha256, "created_ms": now_ms,
                "units": [
                    {
                        "unit": f.unit.to_json(), "sha256": f.sha256, "pages": len(f.pages), "bytes": f.bytes,
                        "recv_ms": max(p.recv_ms for p in f.pages),
                    }
                    for f in batch
                ],
            },
        )
        size = sum(p.stat().st_size for p in tmp.iterdir())
    return Written(final, [uid for uid, (problems, _) in verdicts.items() if problems], _unbalanced(verdicts), size)


def _write_data(file: Path, batch: Sequence[Fetched], meta: dict[str, str]) -> None:
    rows = [
        (
            f.unit.id, p.n, p.recv_ms, p.url, p.query, f.unit.token, f.unit.condition, f.unit.start_s, f.unit.end_s,
            p.payload,
        )
        for f in batch
        for p in f.pages
    ]
    with duckdb.connect() as con:
        con.execute("SET temp_directory = ''")
        con.execute(f"CREATE TABLE t ({parquet.declare(COLUMNS)})")
        con.executemany(f"INSERT INTO t VALUES ({', '.join('?' * len(COLUMNS))})", rows)
        parquet.copy_out(con, "SELECT * FROM t", file, meta)


def _write_checks(folder: Path, units: Iterable[tuple[Unit, Sequence[str]]]) -> dict[str, checks.Verdict]:
    """Judge the units; returns the verdicts, by unit."""
    verdicts = {unit.id: checks.check(unit, texts) for unit, texts in units}
    judged = {uid: {"problems": problems, "facts": facts} for uid, (problems, facts) in verdicts.items()}
    write_json(folder / layout.CHECKS, {"version": checks.VERSION, "units": judged})
    return verdicts


def _unbalanced(verdicts: dict[str, checks.Verdict]) -> list[str]:
    return [
        f"{trade['tx']} on {day_of(trade['ts'])} in {uid.split('/')[1]}"
        for uid, (_, facts) in verdicts.items() for trade in cast(list[dict[str, Any]], facts.get("unbalanced", []))
    ]


def recheck(root: Path) -> int:
    """Re-run the checks on every part checked by another version of them, or whose verdicts cannot be read."""
    count = 0
    for folder in layout.all_parts(root):
        try:
            if read_json(folder / layout.CHECKS)["version"] == checks.VERSION:
                continue
        except (OSError, ValueError, KeyError, TypeError):
            pass
        if data_issues(folder):
            raise BronzeError(f"{folder}: damaged; run verify")
        texts: dict[str, list[str]] = {}
        for uid, payload in parquet.query(
            "SELECT unit, payload FROM read_parquet(?) ORDER BY unit, page", str(folder / layout.DATA)
        ):
            texts.setdefault(uid, []).append(payload)
        units = [unit_from_json(u["unit"]) for u in read_json(folder / layout.PART)["units"]]
        _write_checks(folder, ((u, texts[u.id]) for u in units))
        count += 1
    return count


# ---------- reading ----------


def payloads(folder: Path, unit_id: str) -> list[str]:
    rows = parquet.query(
        "SELECT payload FROM read_parquet(?) WHERE unit = ? ORDER BY page", str(folder / layout.DATA), unit_id
    )
    return [payload for (payload,) in rows]


def read_back(file: Path) -> dict[tuple[str, int], tuple[str, int]]:
    """(unit, page) -> its payload's SHA-256 and when it arrived."""
    rows = parquet.query("SELECT unit, page, sha256(payload), recv_ms FROM read_parquet(?)", str(file))
    return {(uid, n): (digest, recv_ms) for uid, n, digest, recv_ms in rows}


# ---------- verify ----------


def verify(root: Path) -> tuple[int, list[str]]:
    """How many parts there are, and everything wrong with them."""
    issues = [
        f"{folder.relative_to(root).as_posix()}: left over from an interrupted build"
        for folder in layout.unfinished_parts(root)
    ]
    found = layout.all_parts(root)
    for folder in found:
        where = folder.relative_to(root).as_posix()
        try:
            issues.extend(f"{where}: {w}" for w in part_issues(folder))
        except Exception as e:
            issues.append(f"{where}: unreadable ({type(e).__name__}: {e})")
    return len(found), issues


def part_issues(folder: Path) -> list[str]:
    issues = data_issues(folder)
    if not (folder / layout.CHECKS).exists():
        issues.append(f"{layout.CHECKS} is missing; run build")
    return issues


def data_issues(folder: Path) -> list[str]:
    meta = read_json(folder / layout.PART)
    file = folder / layout.DATA
    if not file.exists():
        return [f"{layout.DATA} is missing"]
    issues: list[str] = []
    if sha256_file(file) != meta["file_sha256"]:
        issues.append(f"{layout.DATA} differs from its recorded SHA-256")
    got: dict[str, list[tuple[int, str]]] = {}
    for (uid, n), (digest, _) in read_back(file).items():
        got.setdefault(uid, []).append((n, digest))
    want = {str(u["unit"]["id"]): str(u["sha256"]) for u in meta["units"]}
    if got.keys() != want.keys():
        issues.append(f"{layout.DATA} and {layout.PART} list different units")
    for uid, pages in got.items():
        if combined(digest for _, digest in sorted(pages)) != want.get(uid):
            issues.append(f"{uid}: payload differs from its recorded SHA-256")
    return issues
