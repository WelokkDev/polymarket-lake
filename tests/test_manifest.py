from __future__ import annotations

import json
import shutil
from datetime import date

import duckdb
import httpx
import pytest

from polymarket_lake.status import status
from polymarket_lake.store import checks, held, manifest, parts
from tests.world import YESTERDAY, World, bronze_payloads, through_manifest, used


def test_a_plain_reader_gets_each_window_once_through_the_manifest(world: World) -> None:
    world.pull()
    world.poly.price = 0.75
    world.clock.now += 60
    world.pull(repull_day=date.fromisoformat(YESTERDAY))
    everything = [u for u, _, _ in bronze_payloads(world.root) if u.startswith("prices_1m/")]
    read = through_manifest(world.root, "prices_1m")
    assert len(everything) == len(read) + 2
    assert set(read) == used(world.root, "prices_1m")
    assert all('"price":0.25' in p.replace(" ", "") for p in read.values())
    uid = next(iter(held.selected(world.root, "prices_1m", YESTERDAY)))
    held.select(world.root, uid, YESTERDAY, 2)
    assert any("behind" in i for i in manifest.issues(world.root))
    assert manifest.sync(world.root) == ["prices_1m"]
    assert '"price":0.75' in through_manifest(world.root, "prices_1m")[uid].replace(" ", "")
    for stream in ("catalog", "prices_5m", "prices_30m"):
        assert set(through_manifest(world.root, stream)) == used(world.root, stream)


def test_a_window_that_failed_its_checks_is_listed_but_not_selected(world: World) -> None:
    world.poly.broken["101"] = httpx.Response(200, text="oops")
    world.pull()
    con = duckdb.connect()
    rows = con.execute(
        f"SELECT ok, selected, problems FROM read_parquet('{world.root}/manifest/prices_1m.parquet') WHERE token = '101'"
    ).fetchall()
    assert rows and all(not ok and not selected and problems == ["page 0 is not JSON"] for ok, selected, problems in rows)
    assert not any(u.startswith("prices_1m/101/") for u in through_manifest(world.root, "prices_1m"))


def test_the_manifest_can_be_deleted_and_never_misleads_while_it_is_behind(world: World) -> None:
    world.pull()
    before = status(world.root)
    shutil.rmtree(world.root / "manifest")
    assert status(world.root) == before
    assert len([i for i in manifest.issues(world.root) if "missing" in i]) == 4
    assert manifest.sync(world.root) == ["catalog", "prices_1m", "prices_5m", "prices_30m"]
    assert manifest.issues(world.root) == [] and manifest.sync(world.root) == []
    shutil.rmtree(world.root / "bronze" / "prices_1m" / f"start={YESTERDAY}" / "part=1")
    assert any("prices_1m.parquet is behind" in i for i in manifest.issues(world.root))
    minute = next(t for t in status(world.root).streams if t.stream == "prices_1m")
    assert minute.units == next(t for t in before.streams if t.stream == "prices_1m").units - 2
    assert manifest.sync(world.root) == ["prices_1m"] and manifest.issues(world.root) == []


def test_a_manifest_judged_by_older_checks_is_worked_out_again(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.pull()
    assert manifest.sync(world.root) == []
    monkeypatch.setattr(checks, "VERSION", checks.VERSION + 1)
    assert parts.recheck(world.root) == len(world.parts())
    assert manifest.sync(world.root) == ["catalog", "prices_1m", "prices_5m", "prices_30m"]
    assert manifest.issues(world.root) == [] and manifest.sync(world.root) == []


def test_a_folder_that_cannot_be_read_does_not_stop_the_manifest(world: World) -> None:
    world.pull()
    part = sorted((world.root / "bronze" / "prices_30m").glob("start=*/part=1"))[0]
    start = part.parent.name.removeprefix("start=")
    lost = (part / "part.json").read_bytes()
    inside = {str(u["unit"]["id"]) for u in json.loads(lost)["units"]}
    (part / "part.json").unlink()
    shutil.rmtree(world.root / "manifest")
    (world.root / "manifest").mkdir()
    (world.root / "manifest" / "catalog.parquet").write_bytes(b"not parquet")
    assert manifest.sync(world.root) == ["catalog", "prices_1m", "prices_5m", "prices_30m"]
    read = set(through_manifest(world.root, "prices_30m"))
    assert read and not read & inside
    assert set(through_manifest(world.root, "catalog")) == used(world.root, "catalog")
    assert any("prices_30m.parquet: could not be compared" in i for i in manifest.issues(world.root))
    assert any(start in i and "unreadable" in i for i in parts.verify(world.root)[1])
    (part / "part.json").write_bytes(lost)
    assert manifest.sync(world.root) == ["prices_30m"] and manifest.issues(world.root) == []
