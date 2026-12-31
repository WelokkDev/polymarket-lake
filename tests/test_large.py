"""Pulls that are large, refused, cut off from Polymarket, or out of disk."""

from __future__ import annotations

import errno
import io
from datetime import date, timedelta
from types import ModuleType
from typing import NamedTuple

import duckdb
import httpx
import pytest

from polymarket_lake import cli, estimate, pull
from polymarket_lake.errors import PullRefused
from polymarket_lake.plan import Once
from polymarket_lake.query.lake import Lake
from polymarket_lake.silver import build as silver
from polymarket_lake.silver.verify import verify
from polymarket_lake.store import held, layout, manifest, parts
from polymarket_lake.store.landing import LandingWriter
from polymarket_lake.times import DAY_S, day_of
from tests.fake import NOON, event, market
from tests.world import World

TODAY = day_of(NOON)
ONCE = Once(tags=("geo",), first=TODAY - timedelta(days=2))


def closed_events(first: int, n: int, *, minutes: int = 1) -> list[dict[str, object]]:
    """Newest first, one closing every so many minutes before noon today."""
    out: list[dict[str, object]] = []
    for i in range(n):
        at = f"{pull.utc(NOON - (i + 1) * minutes * 60):%Y-%m-%dT%H:%M:%SZ}"
        out.append(event(first + i, market(first + i, closed=True, closedTime=at, volumeNum=1.0), closedTime=at))
    return out


def listing_units(world: World, kind: str) -> list[str]:
    start = TODAY.isoformat()
    return sorted(uid for uid in held.selected(world.root, "catalog", start) if f"/{kind}/" in uid)


# ---------- long listings ----------


def test_a_long_listing_is_stored_in_pieces_and_read_as_one(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pull, "WINDOW_BYTES", 1500)
    world.poly.page = 1
    world.poly.closed = closed_events(10, 9)
    world.pull(once=Once(tags=("geo",), first=TODAY - timedelta(days=1), min_volume=1.0))
    units = listing_units(world, "closed")
    assert len(units) > 2 and [int(u.rsplit("/", 1)[1]) for u in units] == list(range(1, len(units) + 1))
    assert set(layout.starts(world.root, "prices_1m")) and world.tokens() == {f"{n}01" for n in range(10, 19)}
    world.poly.asked.clear()
    world.pull(once=Once(tags=("geo",), first=TODAY - timedelta(days=1), min_volume=1.0))
    assert world.poly.asked == []  # today's listing is known to be whole
    for _ in range(2):  # read from bronze today, and from silver tomorrow
        assert not any(r.failed for r in silver.build(world.root, clock=world.clock))
        with Lake(world.root) as lake:
            assert len(lake.find(limit=None)) == 12 and lake.skipped == []
        world.clock.now += DAY_S
    assert layout.silver_days(world.root, "markets") == [TODAY.isoformat()]
    assert verify(world.root, clock=world.clock)[1] == []


def test_a_listing_that_broke_off_is_not_taken_for_a_whole_one(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pull, "WINDOW_BYTES", 1500)
    world.poly.page = 1
    world.poly.closed = closed_events(10, 9)
    world.poly.die_after = 8
    with pytest.raises(SystemExit):
        world.pull(once=ONCE)
    world.poly.die_after = None
    world.poly.asked.clear()
    world.pull(once=ONCE)
    assert len([u for u in world.poly.asked if u.params.get("closed") == "true"]) == 9
    assert world.tokens() >= {f"{n}01" for n in range(10, 19)}


def test_a_listing_that_broke_off_is_not_stored(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Silver would show the markets that arrived as all there were."""
    monkeypatch.setattr(pull, "WINDOW_BYTES", 1500)
    world.poly.page = 1
    world.poly.open = [event(n, market(n)) for n in range(1, 11)]
    answer, asked, online = world.poly.handle, 0, False

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal asked
        asked += 1
        if asked > 8 and not online:
            raise httpx.ConnectError("gone", request=request)
        return answer(request)

    monkeypatch.setattr(world.poly, "handle", handle)
    with pytest.raises(PullRefused):
        world.pull()
    assert layout.starts(world.root, "catalog") == []
    (landing,) = layout.landing_files(world.root)
    assert "unit(s) never finished" in {v.path: v.why for v in world.clean(0)}[landing] and landing.exists()
    online = True
    assert world.pull().failed == []
    assert len(listing_units(world, "open")) == 2
    with Lake(world.root) as lake:
        assert len(lake.find(limit=None)) == 10


def test_a_listing_with_a_piece_that_cannot_be_read_is_not_stored(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pull, "WINDOW_BYTES", 1500)
    world.poly.page = 1
    world.poly.open = [event(n, market(n)) for n in range(1, 11)]
    answer = world.poly.handle

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("closed") == "false" and request.url.params.get("after_cursor") == "7":
            return httpx.Response(200, text="<html>busy</html>")
        return answer(request)

    monkeypatch.setattr(world.poly, "handle", handle)
    with pytest.raises(PullRefused, match="what Polymarket sent cannot be read"):
        world.pull()
    assert listing_units(world, "open") == [] and len(listing_units(world, "closed")) == 1


def test_a_listing_can_have_more_pages_than_a_window(world: World) -> None:
    world.poly.page = 1
    world.poly.closed = closed_events(10, pull.MAX_PAGES + 50)
    r = world.pull(once=Once(tags=("geo",), first=TODAY - timedelta(days=1), min_volume=1e9))
    assert r.failed == [] and len(world.poly.asked) > pull.MAX_PAGES + 50


def test_a_listing_that_goes_round_in_circles_is_given_up(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.poly.page = 1
    answer = world.poly.handle

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("after_cursor") == "2":
            return httpx.Response(200, json={"events": [event(5, market(5))], "next_cursor": "1"})
        return answer(request)

    monkeypatch.setattr(world.poly, "handle", handle)
    world.poly.closed = closed_events(10, 9)
    with pytest.raises(PullRefused, match="round in circles"):
        world.pull(once=ONCE)


# ---------- what it takes, and whether to go on ----------


@pytest.fixture
def small(monkeypatch: pytest.MonkeyPatch) -> None:
    """Count anything over 2 seconds as big."""
    monkeypatch.setattr(estimate, "BIG_S", 2)


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def run(world: World, monkeypatch: pytest.MonkeyPatch, *args: str, answer: str | None = None) -> int:
    """The command, with someone at the terminal to answer if `answer` is given."""
    settings = world.root.parent / "settings.toml"
    settings.write_text(f'data_path = "{world.root.as_posix()}"\n[watch.g]\ntags = ["geo"]\n', encoding="utf-8")
    monkeypatch.delenv("POLYMARKET_LAKE_PATH", raising=False)
    monkeypatch.setattr(cli, "_clock", world.clock)
    monkeypatch.setattr(cli, "Client", world.poly.client)
    monkeypatch.setattr("sys.stdin", io.StringIO() if answer is None else Terminal(answer))
    if answer is not None:
        monkeypatch.setattr("sys.stderr", Terminal())
    return cli.main(["pull", "--config", str(settings), *args])


@pytest.mark.usefixtures("small")
@pytest.mark.parametrize(("args", "answer", "want"), [
    (("--tag", "geo"), None, cli.REFUSED),
    (("--tag", "geo", "--yes"), None, cli.OK),
    ((), None, cli.OK),  # the settings' own pull is not held up when nobody is there
    ((), "n\n", cli.REFUSED),
    ((), "\n", cli.REFUSED),
    ((), "", cli.REFUSED),
    ((), "y\n", cli.OK),
    (("--tag", "geo"), "yes\n", cli.OK),
])
def test_a_big_pull_asks_first(
    world: World, monkeypatch: pytest.MonkeyPatch, args: tuple[str, ...], answer: str | None, want: int
) -> None:
    assert run(world, monkeypatch, *args, answer=answer) == want
    assert bool(layout.starts(world.root, "prices_1m")) == (want == cli.OK)


@pytest.mark.usefixtures("small")
def test_what_it_would_take_is_said(world: World, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    run(world, monkeypatch, "--tag", "geo", "--fills")
    said = capsys.readouterr().err
    assert "REFUSED: this is a big pull: " in said and "of disk free" in said
    assert "every trade of 3 markets" in said and "not known in advance" in said and "Add --yes" in said


def test_a_small_pull_does_not_ask(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    assert run(world, monkeypatch, "--tag", "geo", "--from", (TODAY - timedelta(days=2)).isoformat()) == cli.OK


@pytest.mark.usefixtures("small")
def test_a_list_that_will_be_long_asks_after_its_first_pages(world: World) -> None:
    world.poly.page = 1
    world.poly.closed = closed_events(10, 1500, minutes=2)
    told: list[str] = []

    def no(what: str) -> None:
        told.append(what)
        raise PullRefused("not pulled")

    puller = pull.Puller(world.cfg, world.poly.client(), once=ONCE, clock=world.clock, approve=no)
    with pytest.raises(PullRefused):
        puller.run()
    assert len(world.poly.asked) == 2 + pull.LISTING_SAMPLE  # the open list is one page a market here
    # since 12 March, at one a page every 2 minutes
    assert "the list alone of the geo markets closed since 2030-03-12 takes 6,4" in told[0]


@pytest.mark.usefixtures("small")
def test_a_refused_pull_asked_again_stores_nothing_more(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pull, "WINDOW_BYTES", 5000)
    world.poly.page = 1
    world.poly.closed = closed_events(10, 200, minutes=2)

    def no(_: str) -> None:
        raise PullRefused("not pulled")

    for _ in range(3):
        with pytest.raises(PullRefused, match="not pulled"):
            pull.Puller(world.cfg, world.poly.client(), once=ONCE, clock=world.clock, approve=no).run()
        world.clock.now += 60
    assert len([u for u in world.poly.asked if u.params.get("closed") == "false"]) == len(world.poly.open)
    assert len(listing_units(world, "open")) == 1 and listing_units(world, "closed") == []
    world.clock.now += DAY_S
    assert all(v.delete for v in world.clean(0) if v.why != "not in bronze yet")


class Disk(NamedTuple):
    free: int


def test_a_guess_at_the_length_of_a_list_only_asks(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    def nearly_full(_: object) -> Disk:
        return Disk(1000)

    monkeypatch.setattr("shutil.disk_usage", nearly_full)
    world.poly.page = 1
    world.poly.closed = closed_events(10, 30)
    told: list[str] = []
    once = Once(tags=("geo",), first=date(2015, 1, 1), min_volume=1e9)
    r = pull.Puller(world.cfg, world.poly.client(), once=once, clock=world.clock, approve=told.append).run()
    assert r.failed == [] and len(told) == 1 and "the list alone of the geo markets" in told[0]


def test_a_pull_that_does_not_fit_on_the_disk(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    def full(_: object) -> Disk:
        return Disk(1000)

    monkeypatch.setattr("shutil.disk_usage", full)
    with pytest.raises(PullRefused, match=r"needs about .* of disk, and 1,000 B is free"):
        world.pull(once=ONCE)
    assert world.pull().failed == []  # the settings' own takes what fits


def test_a_full_disk_is_said_and_the_next_pull_finishes(
    world: World, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    done, count = LandingWriter.done, 0

    def fail(self: LandingWriter, *args: object) -> None:
        nonlocal count
        count += 1
        if count == 6:
            raise OSError(errno.ENOSPC, "No space left on device")
        done(self, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(LandingWriter, "done", fail)
    assert run(world, monkeypatch) == cli.PROBLEM
    assert "the disk is full" in capsys.readouterr().err
    run(world, monkeypatch)
    assert world.pull().wanted == {}


@pytest.mark.parametrize(("module", "name", "error"), [
    (parts, "write", OSError(errno.ENOSPC, "No space left on device")),
    (parts, "write", duckdb.IOException('IO Error: Could not write file "x": No space left on device')),
    (manifest, "sync", duckdb.IOException('IO Error: Cannot open file "x": No space left on device')),
])
def test_a_disk_that_fills_up_while_building_is_not_blamed_on_polymarket(
    world: World, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], module: ModuleType, name: str, error: Exception
) -> None:
    def fail(*_: object) -> None:
        raise error

    with monkeypatch.context() as patch:
        patch.setattr(module, name, fail)
        assert run(world, patch) == cli.PROBLEM
    said = capsys.readouterr().err
    assert "the disk is full" in said and "REFUSED" not in said
    assert world.pull().failed == [] and world.pull().wanted == {}


# ---------- Polymarket does not answer ----------


def test_told_to_slow_down_for_good_a_pull_stops_and_the_next_goes_on(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    answer, refused = world.poly.handle, 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal refused
        if len(world.poly.asked) >= 8 and refused < 3:
            refused += 1
            return httpx.Response(429, text="Too Many Requests")
        return answer(request)

    monkeypatch.setattr(world.poly, "handle", handle)
    r = world.pull()
    assert refused == 3 and r.stopped is not None and "asks for a pause" in r.stopped and len(r.failed) == 1
    before = world.clock.now
    again = world.pull()
    assert again.stopped is None and again.failed == [] and world.clock.now - before >= 300
    assert 0 < sum(again.wanted.values()) < sum(r.wanted.values())


def test_pulls_in_a_loop_during_a_long_pause_ask_and_leave_nothing(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    asked = 0

    def handle(_: httpx.Request) -> httpx.Response:
        nonlocal asked
        asked += 1
        return httpx.Response(429, headers={"retry-after": "3600"})

    monkeypatch.setattr(world.poly, "handle", handle)
    for _ in range(3):
        r = world.pull()
        assert r.stopped is not None and "asks for a pause" in r.stopped
    assert asked == 1 and len(list((world.root / "landing").rglob("*.jsonl.gz"))) == 1


@pytest.mark.parametrize("once", [None, Once(markets=("will-1-happen",))])
def test_no_internet_is_said_and_the_tag_not_blamed(
    world: World, monkeypatch: pytest.MonkeyPatch, once: Once | None
) -> None:
    def offline(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("nodename nor servname provided", request=request)

    monkeypatch.setattr(world.poly, "handle", offline)
    with pytest.raises(PullRefused, match=r"no answer from gamma-api\.polymarket\.com .*is this computer online"):
        world.pull(once=once)
