"""The manifest: one Parquet file per stream, <root>/manifest/<stream>.parquet, with a row for
every version of every window in bronze and `selected` on the one readers use.

    SELECT d.*
    FROM read_parquet('<root>/bronze/prices_1m/*/*/data.parquet', hive_partitioning = true) d
    JOIN read_parquet('<root>/manifest/prices_1m.parquet') m USING (unit, part)
    WHERE m.selected

It is worked out from the sidecars (part.json, checks.json, selection.json) and says nothing they
do not, so deleting it is always safe: the next build writes it again. What to pull and what to
delete are still decided from the sidecars; the manifest is for readers and for `status`.

A start folder's rows are kept for as long as the folder holds the same parts, they were judged
by this version of the checks, and its selection.json is the one they were worked out from. Any
other folder is read again from its sidecars. `verify` reads every folder again and compares."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import duckdb

from polymarket_lake.store import checks, held, layout, parquet
from polymarket_lake.store.files import replacing, sha256_file
from polymarket_lake.store.parts import BronzeError
from polymarket_lake.units import STREAMS

FORMAT = "polymarket-lake.manifest.v1"
COLUMNS = (
    ("stream", "VARCHAR"),
    ("start", "DATE"),  # the bronze folder
    ("part", "BIGINT"),
    ("unit", "VARCHAR"),
    ("selected", "BOOLEAN"),  # at most one version of a unit
    ("ok", "BOOLEAN"),
    ("problems", "VARCHAR[]"),
    ("facts", "VARCHAR"),  # JSON: what the checks counted
    ("token", "VARCHAR"),
    ("condition", "VARCHAR"),
    ("start_s", "BIGINT"),
    ("end_s", "BIGINT"),
    ("sha256", "VARCHAR"),
    ("pages", "INTEGER"),
    ("recv_ms", "BIGINT"),
    ("checks_version", "INTEGER"),
    ("selection_sha256", "VARCHAR"),  # of the folder's selection.json, when it has one
)
_NAMES = ", ".join(c for c, _ in COLUMNS)
_TABLE = f"CREATE OR REPLACE TABLE m ({parquet.declare(COLUMNS)})"
_SHAPE = json.dumps([{c: ["VARCHAR"] if t.endswith("[]") else t for c, t in COLUMNS}])
_BATCH = 50_000  # rows handed to DuckDB at a time

Row = dict[str, object]


@dataclass(frozen=True, slots=True)
class Summary:
    units: int  # windows with a version readers use
    markets: int
    not_ok: int  # windows with none
    different: int  # windows held in more than one version that passed its checks


def rows(root: Path, stream: str, start: str) -> list[Row]:
    """One start folder, as its sidecars have it."""
    found = held.versions(root, stream, start)
    used = held.pick(found, held.overrides(root, stream, start))
    mark = _selection(layout.start_dir(root, stream, start))
    return [
        {
            "stream": stream, "start": start, "part": s.part, "unit": uid, "selected": used.get(uid) is s, "ok": s.ok,
            "problems": list(s.problems), "facts": json.dumps(s.facts, sort_keys=True, separators=(",", ":")),
            "token": s.unit.token, "condition": s.unit.condition, "start_s": s.unit.start_s, "end_s": s.unit.end_s,
            "sha256": s.sha256, "pages": s.pages, "recv_ms": s.recv_ms, "checks_version": s.checks,
            "selection_sha256": mark,
        }
        for uid, versions in found.items()
        for s in versions
    ]


def sync(root: Path) -> list[str]:
    """Bring every stream's file up to date with bronze; returns the streams rewritten.
    Only for a process that holds the lake's lock. A folder whose sidecars cannot be read is left
    out rather than stopping a pull: `verify` is what reports it."""
    done: list[str] = []
    with duckdb.connect() as con:
        for stream in STREAMS:
            keep, again, current = _standing(con, root, stream)
            if not current:
                _load(con, root, stream, keep, again, skip_unreadable=True)
                _write(con, layout.manifest_path(root, stream), stream)
                done.append(stream)
    return done


def load(con: duckdb.DuckDBPyConnection, root: Path, stream: str, *, fresh: bool = False) -> None:
    """Make table `m` in `con` the stream's rows: from the file where it is current and from the
    sidecars where it is not, or with `fresh` all from the sidecars. Writes nothing; a folder whose
    sidecars cannot be read raises BronzeError naming it."""
    if fresh:
        _load(con, root, stream, [], layout.starts(root, stream))
    else:
        keep, again, _ = _standing(con, root, stream)
        _load(con, root, stream, keep, again)


def summary(root: Path, stream: str) -> Summary:
    """Counted from the file where it is current and from the sidecars where it is not."""
    with duckdb.connect() as con:
        load(con, root, stream)
        units, not_ok, different = parquet.one_row(
            con,
            "SELECT count(*) FILTER (WHERE used), count(*) FILTER (WHERE NOT used), count(*) FILTER (WHERE answers > 1) "
            "FROM (SELECT bool_or(selected) AS used, count(DISTINCT sha256) FILTER (WHERE ok) AS answers FROM m GROUP BY unit)",
        )
        (markets,) = parquet.one_row(con, "SELECT count(DISTINCT token) FROM m WHERE selected")
    return Summary(units, markets, not_ok, different)


def issues(root: Path) -> list[str]:
    """For `verify`: every folder read again from its sidecars and compared with the file."""
    out: list[str] = []
    with duckdb.connect() as con:
        for stream in STREAMS:
            file = layout.manifest_path(root, stream)
            name = file.relative_to(root).as_posix()
            try:
                load(con, root, stream, fresh=True)
                (count,) = parquet.one_row(con, "SELECT count(*) FROM m")
                if file.exists():
                    off = parquet.differing(con, "m", file)
                    if off:
                        out.append(f"{name} is behind bronze ({off} rows differ); run build")
                elif count:
                    out.append(f"{name} is missing; run build")
            except Exception as e:  # unreadable sidecars or file: reported, never fatal to the rest of verify
                out.append(f"{name}: could not be compared with bronze ({type(e).__name__}: {e})")
    return out


# ---------- working it out ----------


def _selection(folder: Path) -> str | None:
    file = folder / layout.SELECTION
    return sha256_file(file) if file.exists() else None


def _on_disk(root: Path, stream: str) -> dict[str, tuple[list[int], str | None]]:
    """start -> its parts and its selection.json, from a listing alone."""
    out: dict[str, tuple[list[int], str | None]] = {}
    for start in layout.starts(root, stream):
        folder = layout.start_dir(root, stream, start)
        parts = list(layout.parts(folder))
        if parts:
            out[start] = (parts, _selection(folder))
    return out


def _in_file(con: duckdb.DuckDBPyConnection, file: Path) -> dict[str, tuple[list[int], str | None, bool]]:
    """start -> its parts, its selection.json and whether these checks judged it, as the file has them.
    A file that is missing, unreadable or in another format holds nothing."""
    if not file.exists():
        return {}
    try:
        kind = con.execute("SELECT value FROM parquet_kv_metadata(?) WHERE key = 'lake.format'", [str(file)]).fetchone()
        if kind is None or bytes(kind[0]).decode() != FORMAT:
            return {}
        found = con.execute(
            "SELECT strftime(start, '%Y-%m-%d'), list(DISTINCT part ORDER BY part), any_value(selection_sha256), "
            "bool_and(checks_version = ?) FROM read_parquet(?) GROUP BY start",
            [checks.VERSION, str(file)],
        ).fetchall()
    except duckdb.Error:
        return {}
    return {
        str(start): ([int(p) for p in parts], None if mark is None else str(mark), bool(judged))
        for start, parts, mark, judged in found
    }


def _standing(con: duckdb.DuckDBPyConnection, root: Path, stream: str) -> tuple[list[str], list[str], bool]:
    """The start folders whose rows in the file still stand, the ones to read again from their
    sidecars, and whether the file already says exactly what bronze holds."""
    file = layout.manifest_path(root, stream)
    listed, disk = _in_file(con, file), _on_disk(root, stream)
    keep = [start for start, seen in disk.items() if listed.get(start) == (*seen, True)]
    again = [start for start in disk if listed.get(start) != (*disk[start], True)]
    unusable = file.exists() and not listed
    return keep, again, not again and not unusable and set(keep) == set(listed)


def _load(
    con: duckdb.DuckDBPyConnection, root: Path, stream: str, keep: list[str], again: Iterable[str], *,
    skip_unreadable: bool = False,
) -> None:
    """Make `m` the stream's rows: those of `keep` from the file, those of `again` from the sidecars."""
    con.execute(_TABLE)
    if keep:
        con.execute(
            f"INSERT INTO m SELECT {_NAMES} FROM read_parquet(?) "
            "WHERE strftime(start, '%Y-%m-%d') IN (SELECT unnest(?::VARCHAR[]))",
            [str(layout.manifest_path(root, stream)), keep],
        )
    batch: list[Row] = []

    def flush() -> None:
        if batch:
            con.execute("INSERT INTO m SELECT r.* FROM (SELECT unnest(from_json(?::JSON, ?)) AS r)", [json.dumps(batch), _SHAPE])
            batch.clear()

    for start in again:
        try:
            batch.extend(rows(root, stream, start))
        except (OSError, ValueError, KeyError, TypeError) as e:
            if not skip_unreadable:
                folder = layout.start_dir(root, stream, start).relative_to(root).as_posix()
                raise BronzeError(f"{folder}: its sidecars cannot be read ({type(e).__name__}: {e})") from e
        if len(batch) >= _BATCH:
            flush()
    flush()


def _write(con: duckdb.DuckDBPyConnection, file: Path, stream: str) -> None:
    (count,) = parquet.one_row(con, "SELECT count(*) FROM m")
    if not count:
        file.unlink(missing_ok=True)
        return
    with replacing(file) as tmp:
        meta = {"lake.format": FORMAT, "lake.stream": stream}
        parquet.copy_out(con, "SELECT * FROM m ORDER BY start, unit, part", tmp, meta)
        if parquet.differing(con, "m", tmp):
            raise BronzeError(f"{file}: what was read back differs from what was written")
