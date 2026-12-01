from __future__ import annotations

from pathlib import Path

import pytest

from polymarket_lake.store.landing import LandingReader, LandingWriter, fetched, scan
from polymarket_lake.units import Unit, catalog_unit
from tests.fake import NOON, Clock

PAYLOADS = ['{"events":[]}', '{"events": [ ],\t"x":"“é漢\\\\ \\u0000 \\" \\n"}', "not json at all", ""]


def write(root: Path, clock: Clock, payloads: list[str], *, close: bool = True) -> tuple[Path, list[Unit]]:
    w = LandingWriter(root, "catalog", clock=clock)
    units: list[Unit] = []
    for i, text in enumerate(payloads):
        u = catalog_unit("open", f"tag{i}", NOON)
        units.append(u)
        w.unit(u)
        w.resp(u, 0, "https://x.test", (("a", "b"),), 1, text)
        w.done(u, 1)
        w.flush()
    if close:
        w.close("complete")
    return w.path, units


def test_payloads_come_back_exactly(tmp_path: Path) -> None:
    path, units = write(tmp_path, Clock(), PAYLOADS)
    reader = LandingReader(path)
    got = {str(x["u"]): x["p"] for x in reader if x["k"] == "resp"}
    assert reader.damage is None
    assert got == {u.id: p for u, p in zip(units, PAYLOADS, strict=True)}


def test_a_file_cut_anywhere_reads_up_to_the_cut(tmp_path: Path) -> None:
    path, units = write(tmp_path, Clock(), [f'{{"events":[],"n":{i}}}' for i in range(40)])
    whole = path.read_bytes()
    best = 0
    for cut in range(0, len(whole), 7):
        path.write_bytes(whole[:cut])
        incomplete: list[str] = []
        reader = LandingReader(path)
        got = [p.unit.id for p in fetched(reader, incomplete)]
        assert reader.damage is not None
        assert got == [u.id for u in units[: len(got)]]
        best = max(best, len(got))
    assert best >= 38


def test_junk_after_a_crash_loses_only_the_junk(tmp_path: Path) -> None:
    path, units = write(tmp_path, Clock(), PAYLOADS, close=False)
    path.write_bytes(path.read_bytes() + b"\x00" * 500 + b"\xff" * 500)
    reader = LandingReader(path)
    assert [p.unit.id for p in fetched(reader, [])] == [u.id for u in units]
    assert reader.damage is not None


def test_a_file_whose_checksum_is_wrong_is_not_trusted(tmp_path: Path) -> None:
    path, _ = write(tmp_path, Clock(), PAYLOADS)
    data = bytearray(path.read_bytes())
    data[-8] ^= 1
    path.write_bytes(bytes(data))
    seen = scan(path)
    assert seen.untrusted and seen.damage


def test_the_reader_spans_more_than_one_read(tmp_path: Path) -> None:
    import random

    rng = random.Random(1)
    big = ["".join(rng.choices("abcdefghij0123456789", k=90_000)) for _ in range(5)]
    path, _ = write(tmp_path, Clock(), big)
    reader = LandingReader(path)
    assert [x["p"] for x in reader if x["k"] == "resp"] == big
    assert reader.damage is None


def test_two_runs_in_one_second_do_not_share_a_file(tmp_path: Path) -> None:
    clock = Clock()
    a, _ = write(tmp_path, clock, ["{}"])
    b, _ = write(tmp_path, clock, ["{}"])
    assert a != b


def test_flushes_at_most_five_seconds_apart(tmp_path: Path) -> None:
    clock = Clock()
    w = LandingWriter(tmp_path, "catalog", clock=clock)
    u = catalog_unit("open", "x", NOON)
    w.unit(u)
    clock.now += 5
    w.resp(u, 0, "https://x.test", (), 1, "kept")
    assert [x["k"] for x in LandingReader(w.path)] == ["start", "unit", "resp"]


def test_a_window_begun_twice_is_unfinished_even_if_the_second_try_finished(tmp_path: Path) -> None:
    w = LandingWriter(tmp_path, "catalog", clock=Clock())
    u = catalog_unit("open", "x", NOON)
    for text in ("first", "second"):
        w.unit(u)
        w.resp(u, 0, "https://x.test", (), 1, text)
    w.done(u, 1)
    w.close("complete")
    unfinished: list[str] = []
    assert [f.pages[0].payload for f in fetched(LandingReader(w.path), unfinished)] == ["second"]
    assert unfinished == [u.id]


@pytest.mark.parametrize("junk", [b"", b"not gzip"])
def test_a_file_that_is_not_gzip_is_damaged(tmp_path: Path, junk: bytes) -> None:
    path = tmp_path / "x.jsonl.gz"
    path.write_bytes(junk)
    reader = LandingReader(path)
    assert list(reader) == []
    assert reader.damage is not None
