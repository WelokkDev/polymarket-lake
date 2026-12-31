"""Landing files: one gzip JSON-lines file per stream and pull, flushed every 5 s.

    {"k":"start"}  {"k":"unit"}  {"k":"resp", "p": <body as received>}
    {"k":"done"}   {"k":"fail"}  {"k":"end"}

A unit counts only once its "done" line is there, and a piece of a listing only with all the others."""

from __future__ import annotations

import gzip
import json
import os
import time
import zlib
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any, cast

from polymarket_lake.store import layout
from polymarket_lake.store.files import combined, sha256_file, sha256_text
from polymarket_lake.times import Clock, to_ms, utc
from polymarket_lake.units import Unit, unit_from_json
from polymarket_lake.values import is_object

VERSION = "landing.v1"
FLUSH_EVERY_S = 5.0
_CHUNK = 1 << 16


class LandingError(Exception):
    pass


# ---------- writing ----------


class LandingWriter:
    def __init__(self, root: Path, stream: str, *, clock: Clock = time.time) -> None:
        self._clock = clock
        at = utc(clock())
        folder = layout.landing_dir(root) / stream / at.date().isoformat()
        folder.mkdir(parents=True, exist_ok=True)
        self.path, self._file = _create(folder, f"{at:%H%M%S}-{os.getpid()}")
        self._gz = gzip.GzipFile(fileobj=self._file, mode="wb", compresslevel=6, mtime=0)
        self._last_flush = clock()
        self._write("start", v=VERSION, stream=stream, pid=os.getpid())

    def _write(self, kind: str, recv_ms: int | None = None, **rest: object) -> None:
        line = {"k": kind, "r": to_ms(self._clock()) if recv_ms is None else recv_ms, **rest}
        self._gz.write((json.dumps(line, separators=(",", ":"), ensure_ascii=False) + "\n").encode())
        if self._clock() - self._last_flush >= FLUSH_EVERY_S:
            self.flush()

    def flush(self) -> None:
        self._gz.flush()
        self._last_flush = self._clock()

    def unit(self, unit: Unit) -> None:
        self._write("unit", unit=unit.to_json())

    def resp(
        self, unit: Unit, page: int, url: str, params: Sequence[tuple[str, str]], recv_ms: int, text: str
    ) -> None:
        self._write("resp", recv_ms, u=unit.id, n=page, url=url, q=[list(p) for p in params], p=text)

    def done(self, unit: Unit, pages: int) -> None:
        self._write("done", u=unit.id, pages=pages)

    def fail(self, unit: Unit, status: int | None, why: str) -> None:
        self._write("fail", u=unit.id, status=status, why=why)

    def close(self, reason: str) -> None:
        self._write("end", reason=reason)
        self._gz.close()
        self._file.close()


def _create(folder: Path, stem: str) -> tuple[Path, IO[bytes]]:
    n = 0
    while True:
        path = folder / (f"{stem}.jsonl.gz" if n == 0 else f"{stem}-{n}.jsonl.gz")
        try:
            return path, open(path, "xb")
        except FileExistsError:
            n += 1


# ---------- reading ----------


class LandingReader:
    """Iterates the readable lines; afterwards `damage` says what cut it short, if anything."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.damage: str | None = None

    def __iter__(self) -> Iterator[dict[str, object]]:
        self.damage = None
        tail: list[bytes] = []  # a line can be many chunks long: joined once, when it ends
        for chunk in self._inflate():
            first, *parts = chunk.split(b"\n")
            tail.append(first)
            if not parts:
                continue
            parts.insert(0, b"".join(tail))
            tail = [parts.pop()]
            for part in parts:
                try:
                    obj: object = json.loads(part)
                except ValueError:
                    obj = None
                if not is_object(obj):
                    self.damage = "a line is not a JSON object"
                    return
                yield obj
        if any(tail) and self.damage is None:
            self.damage = "the last line is cut off"

    def _inflate(self) -> Iterator[bytes]:
        d = zlib.decompressobj(wbits=31)
        with self.path.open("rb") as f:
            while data := f.read(_CHUNK):
                if d.eof:
                    self.damage = "data after the end of the file"
                    return
                before = d.copy()
                try:
                    out = d.decompress(data)
                except zlib.error as e:
                    self.damage = f"bad compressed data: {e}"
                    yield _salvage(before, data)
                    return
                if out:
                    yield out
        if d.unused_data:
            self.damage = "data after the end of the file"
        elif not d.eof:
            self.damage = "the file is cut off"


def _salvage(d: Any, data: bytes) -> bytes:
    out = bytearray()
    for i in range(len(data)):
        try:
            out += d.decompress(data[i : i + 1])
        except zlib.error:
            break
    return bytes(out)


@dataclass(frozen=True, slots=True)
class Scan:
    sha256: str
    size: int
    damage: str | None
    untrusted: bool  # the checksum at the end of the file does not match its content


def scan(path: Path) -> Scan:
    reader = LandingReader(path)
    for _ in reader:
        pass
    return Scan(
        sha256_file(path), path.stat().st_size, reader.damage, "incorrect data check" in (reader.damage or "")
    )


# ---------- units ----------


@dataclass(frozen=True, slots=True)
class Page:
    n: int
    recv_ms: int
    url: str
    query: str
    payload: str

    @property
    def sha256(self) -> str:
        return sha256_text(self.payload)


@dataclass
class Fetched:
    unit: Unit
    pages: list[Page]

    @property
    def sha256(self) -> str:
        return combined(p.sha256 for p in self.pages)

    @property
    def bytes(self) -> int:
        return sum(len(p.payload) for p in self.pages)


def fetched(reader: LandingReader, unfinished: list[str]) -> Iterator[Fetched]:
    """Units with their 'done' line, in file order; the others end up in `unfinished`."""
    begun: dict[str, Fetched] = {}
    for line in reader:
        kind = line.get("k")
        if kind == "unit":
            unit = unit_from_json(line.get("unit"))
            if unit.id in begun:
                unfinished.append(unit.id)
            begun[unit.id] = Fetched(unit, [])
        elif kind == "resp":
            begun[str(line["u"])].pages.append(_page(line))
        elif kind == "done":
            f = begun.pop(str(line["u"]))
            if [p.n for p in f.pages] != list(range(cast(int, line["pages"]))):
                raise LandingError(f"{reader.path.name}: {f.unit.id} is missing pages")
            yield f
    unfinished.extend(begun)


def _page(line: dict[str, object]) -> Page:
    return Page(
        cast(int, line["n"]), cast(int, line["r"]), str(line["url"]),
        json.dumps(line["q"], separators=(",", ":")), str(line["p"]),
    )
