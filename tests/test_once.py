"""Pulls of just some markets, tags or days, and watches that start on a day."""

from __future__ import annotations

import json
from collections.abc import Collection
from datetime import date, timedelta
from pathlib import Path

import httpx
import pytest

from polymarket_lake import cli, plan
from polymarket_lake.config import Config, Watch
from polymarket_lake.errors import PullRefused
from polymarket_lake.plan import Once
from polymarket_lake.query.lake import Lake
from polymarket_lake.silver import build as silver
from polymarket_lake.silver.verify import verify
from polymarket_lake.status import status
from polymarket_lake.store import held, layout
from polymarket_lake.times import DAY_S, day_of
from tests.fake import MIDNIGHT, NOON, event, market, trade
from tests.world import YESTERDAY, World, watching_fills

TODAY = day_of(NOON)
C1 = "0xc1"
LONG_TOKEN = "7" * 77  # as long as real ones


def ago(n: int) -> date:
    return TODAY - timedelta(days=n)


def span(first: int, last: int) -> set[date]:
    return {ago(n) for n in range(last, first + 1)}


def closed(n: int, on: date, **over: object) -> dict[str, object]:
    stamp = f"{on.isoformat()}T09:00:00Z"
    fields: dict[str, object] = {"closed": True, "closedTime": stamp, "volumeNum": 9000.0, "volume24hr": 0.0, "volume1wk": 0.0}
    return event(n, market(n, **(fields | over)), closedTime=stamp)


def opened(n: int, **over: object) -> dict[str, object]:
    fields: dict[str, object] = {"volumeNum": 9000.0, "volume24hr": 5000.0}
    return event(n, market(n, **(fields | over)))


def days(world: World) -> dict[str, set[date]]:
    return plan.held(world.root).days


def listed_back_to(world: World, *, skip: date | None = None) -> list[tuple[str | None, str | None]]:
    """Of each listing of closed markets, oldest first: why it was taken, and how far back it goes.
    `skip`: a day that cannot be read."""
    found = [
        s for start in layout.starts(world.root, "catalog") if start != str(skip)
        for uid, s in held.selected(world.root, "catalog", start).items() if "/closed/" in uid
    ]
    return [(s.unit.asked, s.unit.since) for s in sorted(found, key=lambda s: s.recv_ms)]


# ---------- the settings do not follow what was pulled once ----------


@pytest.mark.parametrize("once", [Once(tags=("geo",)), Once(markets=("will-3-happen",))])
def test_what_was_pulled_once_is_not_followed(world: World, once: Once) -> None:
    world.poly.open = [opened(1), opened(3, volume24hr=10.0)]
    world.pull(once=once)
    assert YESTERDAY in {d.isoformat() for d in days(world)["301"]}
    world.clock.now += DAY_S
    r = world.pull()
    assert r.markets == 1 and TODAY not in days(world)["301"]
    world.poly.open = [opened(1)]
    world.poly.closed = [closed(3, TODAY)]
    world.clock.now += DAY_S
    assert world.pull().markets == 1  # nor finished off once it closes


def test_a_range_pulled_once_is_not_filled_in_around_it(world: World) -> None:
    world.poly.open = [opened(1, volume24hr=10.0), opened(2)]
    world.pull(once=Once(tags=("geo",), first=ago(4), last=ago(3)))
    world.pull()
    assert days(world)["101"] == span(4, 3)
    assert span(6, 1) <= days(world)["201"]  # this one the settings follow


def test_a_market_pulled_once_is_followed_when_it_trades_enough(world: World) -> None:
    world.poly.open = [opened(1, volume24hr=10.0)]
    world.pull(once=Once(markets=("will-1-happen",), first=ago(3), last=ago(3)))
    world.poly.open = [opened(1)]
    world.pull(fresh_catalog=True)
    assert span(6, 1) <= days(world)["101"]
    world.poly.open = [opened(1, volume24hr=10.0)]
    world.clock.now += DAY_S
    world.pull()
    assert TODAY in days(world)["101"]


def test_a_market_the_settings_follow_stays_followed_after_a_pull_of_it(world: World) -> None:
    world.poly.open = [opened(1)]
    world.pull()
    world.clock.now += DAY_S
    world.pull(once=Once(markets=("will-1-happen",)))
    world.poly.open = [opened(1, volume24hr=0.0)]
    world.clock.now += DAY_S
    world.pull()
    assert {TODAY, TODAY + timedelta(days=1)} <= days(world)["101"]


def test_a_pull_of_something_else_does_not_hide_what_closed_since_the_last_sync(world: World) -> None:
    world.poly.open = [opened(1), opened(2)]
    world.pull()
    world.clock.now += 16 * DAY_S
    world.poly.open = [opened(2)]
    world.poly.closed = [closed(1, day_of(world.clock.now) - timedelta(days=12))]
    world.pull(once=Once(tags=("geo",), first=day_of(world.clock.now) - timedelta(days=1)))
    world.clock.now += DAY_S
    world.pull()
    assert {TODAY + timedelta(days=n) for n in range(5)} <= days(world)["101"]


def test_a_pull_of_something_else_does_not_make_the_watched_markets_look_safe(world: World) -> None:
    world.pull(once=Once(markets=("will-1-happen",)))
    assert status(world.root).pull_before is None  # the settings watch nothing held yet
    world.pull()
    before = status(world.root).pull_before
    world.clock.now += DAY_S
    world.pull(once=Once(markets=("will-1-happen",)))
    s = status(world.root)
    assert s.last_minute_day == ago(1) and s.pull_before == before


@pytest.mark.parametrize("once", [Once(tags=("geo",), fills=True), Once(markets=("will-1-happen",), fills=True)])
def test_a_market_the_settings_choose_is_followed_though_its_days_were_all_pulled_once(world: World, once: Once) -> None:
    world.cfg = watching_fills(world.root)
    world.poly.open = [opened(1)]
    world.poly.fills = {C1: trade(1, MIDNIGHT - DAY_S + 60, "5")}
    world.pull(once=once)
    assert not layout.followed_path(world.root).exists()
    assert world.pull().wanted == {}
    s = status(world.root)
    assert s.last_minute_day == ago(1) and s.pull_before is not None
    world.poly.open = [opened(1, volume24hr=10.0)]
    world.clock.now += DAY_S
    assert world.pull().wanted == {"prices_1m": 1, "fills": 1}
    have = plan.held(world.root)
    assert TODAY in have.days["101"] and TODAY in have.fills["101"]


def test_status_counts_a_sync_that_found_everything_held(world: World) -> None:
    world.pull()
    world.clock.now += DAY_S
    world.pull(once=Once(tags=("geo",)))
    assert status(world.root).last_minute_day == ago(1)  # the settings' markets were not looked at
    world.pull()
    assert status(world.root).last_minute_day == TODAY


def test_a_sync_that_left_something_out_does_not_make_its_day_look_held(world: World) -> None:
    world.poly.open = [opened(1)]
    world.pull(once=Once(tags=("geo",)))
    world.cfg = Config(world.root, 7, (*world.cfg.watches, Watch("f", ("films",), True, 0.0)), None)
    world.poly.only_under = {"1": "geo"}
    r = world.pull()
    assert r.wanted == {} and "'films' lists no markets" in r.failed[0]
    assert status(world.root).last_minute_day is None


def test_a_damaged_followed_file_is_named_and_left_alone(world: World) -> None:
    layout.followed_path(world.root).parent.mkdir(parents=True)
    layout.followed_path(world.root).write_text("{", encoding="utf-8")
    world.pull(once=Once(tags=("geo",)))
    r = world.pull()
    assert len(r.failed) == 1 and r.failed[0].startswith("followed.json cannot be read")
    assert r.markets == 2 and status(world.root).last_minute_day is None
    assert layout.followed_path(world.root).read_text(encoding="utf-8") == "{"


# ---------- a tag, and days ----------


def test_a_range_takes_every_market_alive_in_it_open_or_closed(world: World) -> None:
    first, last = ago(40), ago(30)
    world.poly.open = [
        opened(1, volume24hr=0.0), opened(2, createdAt=f"{ago(29)}T00:00:00Z"), opened(3, createdAt=f"{last}T23:00:00Z"),
    ]
    world.poly.closed = [closed(4, ago(20)), closed(5, first), closed(6, ago(41))]
    r = world.pull(once=Once(tags=("geo",), first=first, last=last))
    assert r.failed == [] and set(r.wanted) == {"prices_5m"}
    have = days(world)
    assert set(have) == {"101", "301", "401", "501"}
    assert have["101"] == have["401"] == span(40, 30) and have["501"] == {first}
    assert last in have["301"] and have["301"] <= span(40, 30)


def test_a_range_can_leave_out_what_traded_little_in_all(world: World) -> None:
    world.poly.open = [opened(1), opened(2, volumeNum=50.0)]
    once = Once(tags=("geo",), first=ago(2), min_volume=1000.0)
    assert world.pull(once=once).markets == 1
    assert world.pull(once=Once(tags=("geo",), first=ago(2))).markets == 2


def test_a_tag_alone_takes_the_open_markets_back_to_their_start(world: World) -> None:
    world.poly.open = [opened(1, volume24hr=0.0, createdAt=f"{ago(3)}T00:00:00Z")]
    world.poly.closed = [closed(2, ago(1))]
    world.pull(once=Once(tags=("geo",)))
    assert days(world) == {"101": span(3, 1)}


def test_only_that_tag_is_listed_and_pulled(world: World) -> None:
    world.poly.open, world.poly.only_under = [opened(1), opened(2)], {"1": "geo", "2": "films"}
    world.pull(once=Once(tags=("films",), first=ago(1)))
    assert set(days(world)) == {"201"}
    assert {u.params["tag_slug"] for u in world.poly.asked if "tag_slug" in u.params} == {"films"}


def test_days_alone_are_those_days_of_what_the_settings_watch(world: World) -> None:
    world.poly.open = [opened(1), opened(2, volumeNum=50.0)]
    world.pull(once=Once(first=ago(3), last=ago(2)))
    assert days(world) == {"101": span(3, 2)}


def test_an_interrupted_pull_goes_on_with_what_is_missing(world: World) -> None:
    once = Once(tags=("geo",), first=ago(6))
    world.poly.open = [opened(1), opened(2)]
    world.poly.die_after = 7
    with pytest.raises(SystemExit):
        world.pull(once=once)
    world.poly.die_after = None
    world.poly.asked.clear()
    r = world.pull(once=once)
    assert 0 < sum(r.wanted.values()) < 12 and len(world.poly.asked) == sum(r.wanted.values())
    assert days(world) == {"101": span(6, 1), "201": span(6, 1)}
    world.poly.asked.clear()
    assert world.pull(once=once).wanted == {} and world.poly.asked == []


def test_trades_come_too_if_asked_for(world: World) -> None:
    world.poly.fills = {C1: [*trade(1, MIDNIGHT - DAY_S + 60, "5"), *trade(1, MIDNIGHT - 3 * DAY_S + 60, "7")]}
    world.pull(once=Once(markets=("will-1-happen",), first=ago(3), last=ago(2), fills=True))
    have = plan.held(world.root)
    assert have.fills == {"101": span(3, 2)} and have.loose_fills == {"101"}


# ---------- a market by name ----------


@pytest.mark.parametrize("ref", [
    "will-7-happen", "https://polymarket.com/event/event-7/will-7-happen", "https://polymarket.com/market/will-7-happen?tid=1",
    "0xc7", "1007", LONG_TOKEN, "event-7", "https://polymarket.com/event/event-7",
])
@pytest.mark.parametrize("still_open", [True, False])
def test_a_market_is_found_by_any_of_its_names(world: World, ref: str, still_open: bool) -> None:
    world.cfg = Config(world.root, 7, (), None)
    tokens = json.dumps(["701", LONG_TOKEN])
    if still_open:
        world.poly.open.append(opened(7, clobTokenIds=tokens))
    else:
        world.poly.closed = [closed(7, ago(30), clobTokenIds=tokens)]
    r = world.pull(once=Once(markets=(ref,), first=ago(35), last=ago(33)))
    assert r.markets == 1 and days(world) == {"701": span(35, 33)}
    assert not any("tag_slug" in u.params for u in world.poly.asked)


def test_an_event_brings_its_markets_and_a_market_only_itself(world: World) -> None:
    world.poly.open = [event(1, market(1), market(2), market(3, createdAt=f"{ago(1)}T00:00:00Z"))]
    world.pull(once=Once(markets=("will-2-happen",), first=ago(3), last=ago(2)))
    assert set(days(world)) == {"201"}
    world.pull(once=Once(markets=("event-1",), first=ago(3), last=ago(2)))
    assert set(days(world)) == {"101", "201"}


def test_an_event_is_listed_once_a_day_unless_asked_or_a_market_was_added(world: World) -> None:
    def listings() -> int:
        world.clock.now += 60
        found = held.selected(world.root, "catalog", TODAY.isoformat())
        return sum("/event/" in uid for uid in found)

    world.poly.open = [event(1, market(1))]
    one, two = Once(markets=("will-1-happen",), first=ago(2)), Once(markets=("will-2-happen",), first=ago(2))
    world.pull(once=one)
    assert listings() == 1
    world.pull(once=one)
    assert listings() == 1
    world.poly.open = [event(1, market(1), market(2))]
    assert world.pull(once=two).markets == 1 and listings() == 2
    world.pull(once=one, fresh_catalog=True)
    assert listings() == 3


def test_a_market_pulled_by_name_can_be_read_back(world: World) -> None:
    world.cfg = Config(world.root, 7, (), None)
    world.poly.closed = [closed(7, ago(1), question="Will it happen?")]
    world.pull(once=Once(markets=("will-7-happen",), first=ago(3)))
    for _ in range(2):  # its listing is read from bronze until its day has ended, then from silver
        assert not any(r.failed for r in silver.build(world.root, clock=world.clock))
        with Lake(world.root) as lake:
            assert [m.slug for m in lake.find("happen")] == ["will-7-happen"] and lake.skipped == []
            assert lake.price_asof("event-7", f"{ago(2)}T12:00Z").price is not None
        world.clock.now += DAY_S
    assert layout.silver_days(world.root, "markets") == [TODAY.isoformat()]
    assert verify(world.root, clock=world.clock)[1] == []


# ---------- a watch that starts on a day ----------


def since(world: World, first: date, *more: Watch, min_volume: float = 0.0) -> None:
    world.cfg = Config(world.root, 7, (Watch("since", ("geo",), True, min_volume, first=first), *more), None)


def test_a_watch_from_a_day_holds_every_market_alive_since_and_goes_on(world: World) -> None:
    since(world, ago(30))
    world.poly.open = [opened(1, volume24hr=0.0)]
    world.poly.closed = [closed(2, ago(20)), closed(3, ago(31))]
    world.pull()
    assert days(world) == {"101": span(30, 1), "201": span(30, 20)}
    world.clock.now += DAY_S
    assert world.pull().wanted == {"prices_1m": 1}


def test_a_new_listing_of_an_event_that_cannot_be_read_is_not_replaced_by_an_older_one(world: World) -> None:
    one = Once(markets=("event-1",))
    world.pull(once=one)
    world.clock.now += 3600
    world.poly.open[0].pop("id")
    with pytest.raises(PullRefused, match="no list of the markets of 'event-1': what Polymarket sent cannot be read"):
        world.pull(once=one, fresh_catalog=True)


def test_the_closed_markets_since_that_day_are_listed_in_full_only_once(world: World) -> None:
    since(world, ago(30))
    world.poly.closed = [closed(3, ago(20))]
    world.pull()
    world.poly.broken = {}
    world.clock.now += 12 * DAY_S
    late = closed(4, TODAY + timedelta(days=1), createdAt=f"{ago(1)}T00:00:00Z")
    world.poly.closed = [late, closed(3, ago(20))]
    r = world.pull()
    assert listed_back_to(world) == [(None, ago(30).isoformat()), (None, ago(1).isoformat())]
    assert r.markets == 4 and {TODAY, TODAY + timedelta(days=1)} <= days(world)["401"]
    since(world, ago(45))  # an earlier day than any listing goes back to
    world.pull()
    assert listed_back_to(world)[-1] == (None, ago(45).isoformat())
    assert min(days(world)["301"]) == ago(45)


def test_another_watch_does_not_follow_a_market_held_only_from_a_day(world: World) -> None:
    since(world, ago(5), Watch("big", ("geo",), True, 1000.0))
    world.poly.open = [opened(1), opened(2, volume24hr=10.0)]
    for _ in range(2):
        world.pull()
        world.clock.now += DAY_S
    assert min(days(world)["201"]) == ago(5)
    assert min(days(world)["101"]) < ago(80)


def test_a_market_closed_on_a_day_not_known_is_not_asked_for_for_good(world: World) -> None:
    since(world, ago(5))
    world.poly.open = [opened(1)]
    world.poly.closed = [event(5, market(5, closed=True, volumeNum=9000.0), closedTime=f"{ago(3)}T09:00:00Z")]
    world.pull()
    assert set(days(world)) == {"101"}
    world.pull(once=Once(tags=("geo",), first=ago(5), last=ago(4)))  # days with an end can be had
    assert days(world)["501"] == span(5, 4)


@pytest.mark.parametrize("from_a_day", [False, True])
def test_a_listing_that_cannot_be_read_is_named_and_what_it_held_listed_again(world: World, from_a_day: bool) -> None:
    world.poly.page = 1
    world.poly.open = [opened(1)]
    first = ago(10)
    if from_a_day:
        since(world, first)
        world.poly.broken = {"701": httpx.Response(400, text="no")}
    world.poly.closed = [closed(9, ago(30))]
    world.pull()
    world.clock.now += 20 * DAY_S
    middle = day_of(world.clock.now)
    gone = closed(7, middle - timedelta(days=12))
    world.poly.closed = [closed(8, middle - timedelta(days=1)), gone, closed(9, ago(30))]
    world.pull()
    world.clock.now += 20 * DAY_S
    late = [closed(n, day_of(world.clock.now) - timedelta(days=back)) for n, back in ((10, 1), (11, 19), (12, 22))]
    world.poly.closed = [*late, *world.poly.closed]
    world.pull()
    (sidecar,) = layout.start_dir(world.root, "catalog", middle.isoformat()).glob("*/part.json")
    whole = sidecar.read_text(encoding="utf-8")
    sidecar.write_text("{", encoding="utf-8")
    world.poly.broken = {}
    r = world.pull(once=None if from_a_day else Once(tags=("geo",), first=first), fresh_catalog=from_a_day)
    assert r.failed == [f"bronze/catalog/start={middle} cannot be read (see verify); its listings are left out"]
    assert middle - timedelta(days=12) in days(world)["701"]
    if from_a_day:  # the long listing is taken again, but only once
        assert listed_back_to(world, skip=middle)[-1] == (None, first.isoformat())
        world.clock.now += DAY_S
        world.pull()
        assert listed_back_to(world, skip=middle)[-1] != (None, first.isoformat())
    sidecar.write_text(whole, encoding="utf-8")


def test_a_watch_from_a_day_goes_by_what_was_traded_in_all(world: World) -> None:
    since(world, ago(5), min_volume=1000.0)
    world.poly.open = [opened(1, volume24hr=0.0), opened(2, volumeNum=50.0)]
    world.pull()
    assert set(days(world)) == {"101"}


# ---------- what is refused ----------


@pytest.mark.parametrize(("once", "why"), [
    (Once(markets=("a",), tags=("geo",)), "not both"),
    (Once(tags=("Box Office",)), "not a tag slug"),
    (Once(tags=("geo",), last=ago(2)), "give --from too"),
    (Once(tags=("geo",), first=ago(2), last=ago(3)), "is after"),
    (Once(tags=("geo",), first=ago(2), last=ago(0)), "has not ended yet"),
    (Once(markets=("no-such-market",)), "no market or event 'no-such-market'"),
    (Once(markets=("https://polymarket.com/event/nope",)), "no market or event"),
    (Once(markets=("will-1-happen",), first=date(2029, 1, 1), last=date(2029, 1, 2)), "was open on those days"),
])
def test_what_cannot_be_pulled_is_refused(world: World, once: Once, why: str) -> None:
    with pytest.raises(PullRefused, match=why):
        world.pull(once=once)
    assert layout.starts(world.root, "prices_1m") == []


def test_days_alone_need_something_to_watch(world: World) -> None:
    world.cfg = Config(world.root, 7, (), None)
    with pytest.raises(PullRefused, match="nothing to watch"):
        world.pull(once=Once(first=ago(2)))


# ---------- the command ----------


def run(world: World, monkeypatch: pytest.MonkeyPatch, *args: Collection[str] | str) -> int:
    monkeypatch.setenv("POLYMARKET_LAKE_PATH", str(world.root))
    monkeypatch.setattr("polymarket_lake.config.CONFIG_NAME", "no-such-settings.toml")
    monkeypatch.setattr(cli, "_clock", world.clock)
    monkeypatch.setattr(cli, "Client", world.poly.client)
    return cli.main(["pull", *(str(a) for a in args)])


def test_a_pull_of_days_needs_no_settings_and_says_first_what_it_will_do(
    world: World, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    world.poly.open = [opened(1), opened(2)]
    args = ("--tag", "geo", "--from", ago(9).isoformat(), "--to", ago(5).isoformat())
    assert run(world, monkeypatch, *args) == cli.OK
    said = capsys.readouterr()
    assert (
        f"prices: 2 markets, 1m prices for {ago(6)} to {ago(5)}, "
        f"5m prices for {ago(9)} to {ago(7)}"
    ) in said.err
    assert "to pull: 6 requests, about 46.9 KB of disk" in said.err
    assert "2 markets; 8 requests" in said.out
    assert days(world) == {"101": span(9, 5), "201": span(9, 5)}


def test_options_of_a_pull_of_days_are_refused_without_any(
    world: World, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(world, monkeypatch, "--fills") == cli.REFUSED
    assert run(world, monkeypatch, "--tag", "geo", "--repull-day", YESTERDAY) == cli.REFUSED
    assert run(world, monkeypatch) == cli.REFUSED
    assert "name a market or a --tag" in capsys.readouterr().err


def test_a_lake_from_before_listings_said_how_far_they_go_back(tmp_path: Path, world: World) -> None:
    world.pull()
    for sidecar in world.root.glob("bronze/catalog/*/*/part.json"):
        text = sidecar.read_text(encoding="utf-8")
        assert '"since"' in text
        sidecar.write_text(text.replace('"since"', '"was"'), encoding="utf-8")
    world.poly.asked.clear()
    assert world.pull().wanted == {} and world.poly.asked == []
    world.pull(once=Once(tags=("geo",), first=ago(20), last=ago(20)))
    assert listed_back_to(world) == [(None, None), ("once", ago(20).isoformat())]
