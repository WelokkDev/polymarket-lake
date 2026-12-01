from __future__ import annotations

import gzip
import shutil
from collections.abc import Callable
from datetime import date
from pathlib import Path

import httpx
import pytest

from polymarket_lake.store import clean, layout, parts
from polymarket_lake.store.build import build_all
from polymarket_lake.store.files import read_json, sha256_file, write_json
from polymarket_lake.times import DAY_S
from tests.world import YESTERDAY, World, flip


def test_landing_is_deleted_only_after_keep_days(world: World) -> None:
    world.pull()
    total = len(layout.landing_files(world.root))
    world.clock.now += 7 * DAY_S - 120
    assert not any(v.delete for v in world.clean())
    world.clock.now += 600
    assert all(v.delete for v in world.clean())
    assert total > 0 and layout.landing_files(world.root) == []
    assert parts.verify(world.root)[1] == []


def test_keep_days_zero_and_forever(world: World) -> None:
    world.pull()
    world.clock.now += 1000 * DAY_S
    assert not any(v.delete for v in world.clean(None))
    world.clock.now -= 1000 * DAY_S
    assert all(v.delete for v in world.clean(0))


def test_the_clock_starts_at_verification_not_at_writing(world: World) -> None:
    world.pull()
    for f in (world.root / "ledger").rglob("*.json"):
        f.unlink()
    world.clock.now += 30 * DAY_S
    assert {v.why for v in world.clean()} == {"not in bronze yet"}
    build_all(world.root, clock=world.clock)
    assert not any(v.delete for v in world.clean())


def test_a_dry_run_deletes_nothing(world: World) -> None:
    world.pull()
    before = layout.landing_files(world.root)
    verdicts = clean.clean(world.root, 0, world.now_ms(), dry_run=True)
    assert all(v.delete for v in verdicts) and layout.landing_files(world.root) == before


def _minute_file(world: World) -> Path:
    return next(p for p in layout.landing_files(world.root) if "prices_1m" in p.as_posix())


def _part(world: World) -> Path:
    return world.root / "bronze" / "prices_1m" / f"start={YESTERDAY}" / "part=1"


def _cut(world: World) -> None:
    f = _minute_file(world)
    f.write_bytes(f.read_bytes()[:-40])
    for ledger in (world.root / "ledger").rglob("*.json"):
        ledger.unlink()
    build_all(world.root, clock=world.clock)


def _cut_unrecorded(world: World) -> None:
    """Only the gzip trailer is gone, and the ledger does not know."""
    f = _minute_file(world)
    f.write_bytes(f.read_bytes()[:-4])
    _rewrite_ledgers(world, sha256=sha256_file(f))


def _add_a_byte(world: World) -> None:
    f = _minute_file(world)
    f.write_bytes(f.read_bytes() + b"x")


def _recompress(world: World) -> None:
    f = _minute_file(world)
    f.write_bytes(gzip.compress(gzip.decompress(f.read_bytes()), 1))


def _break_bronze(world: World) -> None:
    flip(_part(world) / "data.parquet")


def _lose_the_data(world: World) -> None:
    (_part(world) / "data.parquet").unlink()


def _lose_the_part(world: World) -> None:
    shutil.rmtree(_part(world))


def _hold_only_another_answer(world: World) -> None:
    world.poly.price = 0.75
    world.clock.now += 60
    world.pull(repull_day=date.fromisoformat(YESTERDAY))
    shutil.rmtree(_part(world))


def _rewrite_ledgers(world: World, **facts: object) -> None:
    for ledger in (world.root / "ledger").rglob("*.json"):
        write_json(ledger, read_json(ledger) | facts)


@pytest.mark.parametrize(
    ("harm", "why"),
    [
        (_cut, "damaged: the file is cut off"), (_cut_unrecorded, "damaged: the file is cut off"),
        (_add_a_byte, "the file changed since it was built"), (_recompress, "the file changed since it was built"),
        (_break_bronze, "bronze"), (_lose_the_data, "bronze is damaged"),
        (_lose_the_part, "bronze does not match"), (_hold_only_another_answer, "bronze does not match"),
    ],
)
def test_landing_that_is_damaged_or_no_longer_matches_is_never_deleted(
    world: World, harm: Callable[[World], None], why: str
) -> None:
    world.pull()
    file = _minute_file(world)
    harm(world)
    world.clock.now += 1000 * DAY_S
    (verdict,) = [v for v in world.clean(0) if v.path == file]
    assert not verdict.delete and file.exists()
    assert why in verdict.why


def test_a_day_with_a_failed_check_is_never_deleted(world: World) -> None:
    world.poly.broken["101"] = httpx.Response(200, text="oops")
    world.pull()
    world.clock.now += 1000 * DAY_S
    kept = [v for v in world.clean(0) if not v.delete]
    assert kept and all("failed a check" in v.why for v in kept)


def test_a_file_with_an_unfinished_window_is_never_deleted(world: World) -> None:
    world.poly.broken["101"] = httpx.Response(400)
    world.pull()
    world.clock.now += 1000 * DAY_S
    assert any("never finished" in v.why for v in world.clean(0))


def test_an_unfinished_window_is_found_even_if_the_ledger_does_not_list_it(world: World) -> None:
    world.poly.broken["101"] = httpx.Response(400)
    world.pull()
    file = _minute_file(world)
    _rewrite_ledgers(world, incomplete=[])
    world.clock.now += 1000 * DAY_S
    (verdict,) = [v for v in world.clean(0) if v.path == file]
    assert not verdict.delete and "never finished" in verdict.why
