from __future__ import annotations

import gzip
import os
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest

from polymarket_lake.errors import BronzeError, PullRefused
from polymarket_lake.status import status
from polymarket_lake.store import build, checks, held, layout, parquet, parts
from polymarket_lake.store.build import build_all
from polymarket_lake.store.landing import LandingWriter
from polymarket_lake.times import DAY_S, day_of
from polymarket_lake.units import catalog_unit
from tests.fake import NOON, Clock
from tests.world import YESTERDAY, World, flip


def test_the_same_day_pulled_again_is_a_no_op(world: World) -> None:
    world.pull()
    before = {p: (p / "data.parquet").read_bytes() for p in world.parts()}
    world.clock.now += 60
    r = world.pull(repull_day=date.fromisoformat(YESTERDAY))
    assert sum(b.already_held for b in r.built) == 2 and sum(b.stored for b in r.built) == 0
    assert {p: (p / "data.parquet").read_bytes() for p in world.parts()} == before


def test_a_different_answer_is_stored_but_not_read_until_selected(world: World) -> None:
    world.pull()
    r = world.repull()
    assert sum(len(b.different) for b in r.built) == 2
    used = held.selected(world.root, "prices_1m", YESTERDAY)
    assert {s.part for s in used.values()} == {1}
    uid = next(iter(used))
    assert '"price":0.25' in used[uid].payloads()[0].replace(" ", "")
    held.select(world.root, uid, YESTERDAY, 2)
    assert '"price":0.75' in held.selected(world.root, "prices_1m", YESTERDAY)[uid].payloads()[0].replace(" ", "")
    with pytest.raises(BronzeError, match="no version in part 9"):
        held.select(world.root, uid, YESTERDAY, 9)
    assert next(t for t in status(world.root).streams if t.stream == "prices_1m").different == 2


def test_repulling_an_expired_or_unfinished_day_is_refused(world: World) -> None:
    world.pull()
    with pytest.raises(PullRefused, match="not ended"):
        world.pull(repull_day=day_of(NOON))
    with pytest.raises(PullRefused, match="no longer promises"):
        world.pull(repull_day=day_of(NOON) - timedelta(days=9))


def test_building_the_same_landing_file_twice_stores_nothing_new(world: World) -> None:
    world.pull()
    parts = world.parts()
    for f in (world.root / "ledger").rglob("*.json"):
        f.unlink()
    built = build_all(world.root)
    assert sum(b.stored for b in built) == 0
    assert world.parts() == parts


def test_one_bad_landing_file_does_not_block_the_others(world: World) -> None:
    world.pull()
    bad = world.root / "landing" / "prices_1m" / YESTERDAY / "000000-1.jsonl.gz"
    bad.parent.mkdir(parents=True, exist_ok=True)
    bad.write_bytes(gzip.compress(b'{"k":"resp","u":"nope","n":0,"r":1,"url":"","q":[],"p":""}\n'))
    world.clock.now += DAY_S
    r = world.pull()
    assert any(b.error for b in r.built) and r.wanted == {"prices_1m": 2}
    assert [v.why for v in world.clean(0) if v.path == bad] == ["not in bronze yet"]


def test_new_checks_are_applied_to_what_is_already_stored(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    def strict(unit: object, payloads: object) -> tuple[list[str], dict[str, object]]:
        return ["too strict"], {}

    with monkeypatch.context() as patch:
        patch.setattr(checks, "check", strict)
        patch.setattr(checks, "VERSION", checks.VERSION - 1)
        with pytest.raises(PullRefused, match="cannot be read"):
            world.pull()
    assert parts.recheck(world.root) == 1
    r = world.pull()
    assert r.failed == [] and r.markets == 2
    assert parts.recheck(world.root) == 0
    (world.parts()[0] / "checks.json").unlink()
    assert any("checks.json" in i for i in parts.verify(world.root)[1])
    assert parts.recheck(world.root) == 1 and parts.verify(world.root)[1] == []


def landed(root: Path, *answers: tuple[str, str]) -> Path:
    """A finished landing file: a tag and what it was answered, in order."""
    w = LandingWriter(root, "catalog", clock=Clock())
    for tag, text in answers:
        u = catalog_unit("open", tag, NOON)
        w.unit(u)
        w.resp(u, 0, "https://x.test", (), 1, text)
        w.done(u, 1)
    w.close("complete")
    return w.path


EMPTY, ONE = '{"events":[]}', '{"events":[{"id":"1"}]}'


def test_the_same_answer_twice_in_one_file_is_stored_once(tmp_path: Path) -> None:
    landed(tmp_path, ("x", EMPTY), ("x", EMPTY))
    (built,) = build_all(tmp_path)
    assert (built.stored, built.already_held, built.different, len(built.parts)) == (1, 1, [], 1)


def test_two_answers_in_one_file_become_two_parts_and_the_first_counts(tmp_path: Path) -> None:
    landed(tmp_path, ("x", EMPTY), ("x", ONE), ("x", EMPTY))
    (built,) = build_all(tmp_path)
    uid = catalog_unit("open", "x", NOON).id
    assert (built.stored, built.already_held, built.different, len(built.parts)) == (2, 1, [uid], 2)
    assert held.selected(tmp_path, "catalog", day_of(NOON).isoformat())[uid].payloads() == [EMPTY]
    assert parts.verify(tmp_path) == (2, [])


def test_a_part_stops_growing_at_its_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(build, "PART_BYTES", 2 * len(EMPTY))
    landed(tmp_path, *((tag, EMPTY) for tag in "abcde"))
    (built,) = build_all(tmp_path)
    assert (built.stored, len(built.parts)) == (5, 3)
    assert parts.verify(tmp_path) == (3, [])


def test_a_window_with_a_missing_page_is_not_built(tmp_path: Path) -> None:
    w = LandingWriter(tmp_path, "catalog", clock=Clock())
    u = catalog_unit("open", "x", NOON)
    w.unit(u)
    w.resp(u, 1, "https://x.test", (), 1, EMPTY)
    w.done(u, 2)
    w.close("complete")
    (built,) = build_all(tmp_path)
    assert built.error is not None and "missing pages" in built.error
    assert layout.all_parts(tmp_path) == [] and layout.unbuilt(tmp_path) == [w.path]


def test_a_part_that_does_not_read_back_as_written_is_not_kept(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def nothing(_: Path) -> dict[tuple[str, int], tuple[str, int]]:
        return {}

    path = landed(tmp_path, ("x", EMPTY))
    with monkeypatch.context() as patch:
        patch.setattr(parts, "read_back", nothing)
        (built,) = build_all(tmp_path)
    assert built.error is not None and "read back differs" in built.error
    assert [p for p in (tmp_path / "bronze").rglob("*") if p.is_file()] == [] and layout.unbuilt(tmp_path) == [path]
    assert [b.stored for b in build_all(tmp_path)] == [1]


# ---------- verify ----------


def test_one_flipped_byte_fails_verify(world: World) -> None:
    world.pull()
    for part in world.parts():
        good = (part / "data.parquet").read_bytes()
        flip(part / "data.parquet")
        assert parts.verify(world.root)[1], part
        (part / "data.parquet").write_bytes(good)
    assert parts.verify(world.root)[1] == []


def test_a_missing_file_and_a_leftover_folder_fail_verify(world: World) -> None:
    world.pull()
    part = world.parts()[0]
    (part / "data.parquet").unlink()
    (layout.staging_dir(world.root, "bronze") / f"prices_1m.{part.parent.name}.part=9.tmp-1").mkdir(parents=True)
    issues = parts.verify(world.root)[1]
    assert any("missing" in i for i in issues) and any("interrupted" in i for i in issues)


def test_a_glob_over_bronze_finds_whole_parts_only_while_one_is_written(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.pull()
    real = os.rename
    seen: list[str] = []
    errors: list[str] = []

    def looking(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        if Path(dst).name.startswith("part="):  # a part made and checked, about to take its place
            try:
                seen.extend(
                    f for (f,) in parquet.query(
                        f"SELECT DISTINCT filename FROM read_parquet('{world.root}/bronze/*/*/*/data.parquet', "
                        "hive_partitioning = true, filename = true)"
                    )
                )
            except duckdb.Error as e:  # raised from here, it would fail only the part
                errors.append(str(e))
        real(src, dst)

    monkeypatch.setattr(os, "rename", looking)
    world.repull()
    assert errors == []
    assert seen and all(Path(f).parent.name.startswith("part=") for f in seen)
