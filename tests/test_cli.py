from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path

import pytest

from polymarket_lake import cli
from polymarket_lake.status import status
from polymarket_lake.store import held
from polymarket_lake.store.lock import LockHeld, lock
from polymarket_lake.times import DAY_S
from tests.fake import MIDNIGHT
from tests.world import YESTERDAY, World, through_manifest


def test_build_verify_and_select_keep_the_manifest(world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv("POLYMARKET_LAKE_PATH", raising=False)
    settings = tmp_path / "polymarket-lake.toml"
    settings.write_text(f'data_path = "{world.root.as_posix()}"\n', encoding="utf-8")
    at = ["--config", str(settings)]
    world.pull()
    world.poly.price = 0.75
    world.clock.now += 60
    world.pull(repull_day=date.fromisoformat(YESTERDAY))
    shutil.rmtree(world.root / "manifest")
    assert cli.main(["verify", *at]) == cli.PROBLEM and "manifest/prices_1m.parquet is missing; run build" in capsys.readouterr().out
    assert cli.main(["build", *at]) == cli.OK
    assert cli.main(["verify", *at]) == cli.OK
    uid = next(iter(held.selected(world.root, "prices_1m", YESTERDAY)))
    assert cli.main(["select", uid, "--start", YESTERDAY, "--part", "2", *at]) == cli.OK
    assert '"price":0.75' in through_manifest(world.root, "prices_1m")[uid].replace(" ", "")
    assert cli.main(["verify", *at]) == cli.OK


def test_status_says_when_the_next_day_expires(world: World) -> None:
    world.pull()
    s = status(world.root)
    assert s.last_minute_day is not None and s.last_minute_day.isoformat() == YESTERDAY
    assert s.pull_before is not None
    assert s.pull_before.timestamp() == MIDNIGHT + 7 * DAY_S - 3600
    assert s.waiting == 0


def test_only_one_writer(tmp_path: Path) -> None:
    with lock(tmp_path), pytest.raises(LockHeld), lock(tmp_path):
        pass
    with lock(tmp_path):
        pass
