from __future__ import annotations

import json
from datetime import timedelta

import httpx
import pytest

from polymarket_lake import plan
from polymarket_lake.config import Config, Watch
from polymarket_lake.errors import PullRefused
from polymarket_lake.store import held, layout, parts
from polymarket_lake.store.landing import LandingReader
from polymarket_lake.times import DAY_S, day_of
from tests.fake import MIDNIGHT, NOON, event, market
from tests.world import YESTERDAY, World, bronze_payloads, landing_payloads, watching_fills


def test_a_pull_fills_every_tier_and_bronze_equals_landing(world: World) -> None:
    r = world.pull()
    assert r.failed == [] and r.stopped is None
    assert r.markets == 2
    assert r.wanted["prices_1m"] == 12
    assert r.wanted["prices_5m"] > 0 and r.wanted["prices_30m"] > 0
    assert all(b.error is None and not b.not_ok and not b.incomplete for b in r.built)
    assert bronze_payloads(world.root) == landing_payloads(world.root)
    n, issues = parts.verify(world.root)
    assert n == len(world.parts()) and issues == []


def test_catalog_text_survives_exactly(world: World) -> None:
    world.poly.open[0]["title"] = "“é漢\\   \x7f 'quote' \""
    world.pull()
    stored = [s for s in held.selected(world.root, "catalog", day_of(NOON).isoformat()).values() if "/open/" in s.unit.id]
    assert json.loads(stored[0].payloads()[0])["events"][0]["title"] == world.poly.open[0]["title"]


def test_a_second_pull_the_same_day_asks_for_nothing(world: World) -> None:
    world.pull()
    world.poly.asked.clear()
    r = world.pull()
    assert world.poly.asked == [] and r.wanted == {}


def test_the_next_night_asks_for_one_day_per_market(world: World) -> None:
    world.pull()
    world.clock.now += DAY_S
    world.poly.asked.clear()
    r = world.pull()
    assert r.wanted == {"prices_1m": 2}


def test_a_market_that_goes_quiet_stays_watched_and_a_new_one_is_backfilled(world: World) -> None:
    world.pull()
    world.clock.now += DAY_S
    world.poly.open = [event(1, market(1, volume24hr=0.0), market(2)), event(2, market(3))]
    r = world.pull()
    assert r.markets == 3
    assert r.wanted["prices_1m"] == 2 + 6


def test_a_closed_market_is_finished_then_dropped(world: World) -> None:
    world.pull()
    world.clock.now += DAY_S
    shut = day_of(world.clock.now).isoformat()
    world.poly.open = [event(1, market(2))]
    world.poly.closed = [event(9, market(1, closed=True, closedTime=f"{shut}T09:00:00Z"), closedTime=f"{shut}T09:00:00Z")]
    world.pull()
    for _ in range(11):
        world.clock.now += DAY_S
        world.pull()
    world.clock.now += DAY_S
    assert world.pull().markets == 1
    assert (world.root / "bronze" / "prices_1m" / f"start={shut}" / "part=1").exists()
    assert world.tokens(shut) == {"101", "201"}


def test_a_market_that_closed_during_a_long_gap_is_still_finished(world: World) -> None:
    world.pull()
    world.clock.now += 16 * DAY_S
    shut = day_of(world.clock.now) - timedelta(days=9)
    stamp = f"{shut.isoformat()}T09:00:00Z"
    world.poly.open = [event(1, market(2))]
    world.poly.closed = [event(9, market(1, closed=True, closedTime=stamp), closedTime=stamp)]
    r = world.pull()
    assert r.markets == 2 and r.failed == []
    assert {shut - timedelta(days=i) for i in range(8)} <= plan.held(world.root).days["101"]
    assert world.pull().markets == 1


def test_closed_listings_stop_once_they_are_old_enough(world: World) -> None:
    world.poly.page = 1
    old = [event(n, closedTime="2030-01-01T00:00:00Z") for n in range(50)]
    world.poly.closed = [event(99, closedTime="2030-03-19T00:00:00Z"), *old]
    world.pull()
    closed = [u for u in world.poly.asked if u.params.get("closed") == "true"]
    assert len(closed) == 2


def test_paged_answers_are_kept_as_one_window(world: World) -> None:
    world.poly.page, world.poly.point_limit = 1, 500
    r = world.pull()
    assert r.failed == []
    minute = held.selected(world.root, "prices_1m", YESTERDAY)
    assert {s.pages for s in minute.values()} == {3}
    assert {s.facts["points"] for s in minute.values()} == {1440}
    assert all(s.facts["tail"] == 1 for s in minute.values())


def test_a_tag_with_no_markets_is_refused(world: World) -> None:
    world.poly.open = []
    with pytest.raises(PullRefused, match="geo"):
        world.pull()


@pytest.mark.parametrize("fails", [True, False])
def test_a_tag_with_no_list_does_not_stop_the_others(world: World, monkeypatch: pytest.MonkeyPatch, fails: bool) -> None:
    world.pull()
    world.clock.now += DAY_S
    world.cfg = Config(world.root, 7, (*world.cfg.watches, Watch("f", ("films",), True, 0.0)), None)
    world.poly.only_under = {"1": "geo", "2": "geo"}
    answer = world.poly.handle

    def handle(request: httpx.Request) -> httpx.Response:
        if fails and request.url.params.get("tag_slug") == "films":
            return httpx.Response(400, text="no")
        return answer(request)

    monkeypatch.setattr(world.poly, "handle", handle)
    r = world.pull()
    assert r.wanted == {"prices_1m": 2}
    assert r.failed[-1] == ("no readable closed listing of 'films'; is it a Polymarket tag?" if fails else "tag 'films' lists no markets; is it a Polymarket tag?")


def test_nothing_to_watch_is_refused(world: World) -> None:
    world.cfg = Config(world.root, 7, (), None)
    with pytest.raises(PullRefused, match="nothing to watch"):
        world.pull()


# ---------- failures ----------


def test_a_failed_window_is_reported_and_asked_for_again(world: World) -> None:
    world.poly.broken["101"] = httpx.Response(400, text="no such token")
    r = world.pull()
    assert len(r.failed) >= 6 and "no such token" in r.failed[0]
    world.poly.broken.clear()
    again = world.pull()
    assert again.wanted["prices_1m"] == 6 and again.failed == []


def test_a_dead_site_stops_the_pull_early(world: World) -> None:
    world.poly.broken = {"101": httpx.Response(500), "201": httpx.Response(500)}
    r = world.pull()
    assert r.stopped is not None and len(r.failed) == 10
    (minute,) = [f for f in layout.landing_files(world.root) if "prices_1m" in f.as_posix()]
    assert [x["reason"] for x in LandingReader(minute) if x["k"] == "end"] == [r.stopped]


@pytest.mark.parametrize(
    "body",
    [
        "<html>oops</html>", "[]", '{"data": 3, "pagination": {"has_more": false}}',
        '{"data":[{"timestamp":1,"price":0.5,"resolution_seconds":60}],"pagination":{"has_more":false}}',
        '{"data":[{"timestamp":"x","price":0.5,"resolution_seconds":60}],"pagination":{"has_more":false}}',
    ],
)
def test_an_unreadable_answer_is_kept_but_never_counts_as_held(world: World, body: str) -> None:
    world.poly.broken["101"] = httpx.Response(200, text=body)
    r = world.pull()
    assert any(b.not_ok for b in r.built)
    assert (f"prices_1m/101/{MIDNIGHT - DAY_S}-{MIDNIGHT}", 0, body) in bronze_payloads(world.root)
    assert world.tokens() == {"201"}
    world.poly.broken.clear()
    assert world.pull().wanted["prices_1m"] == 6
    assert world.tokens() == {"101", "201"}


@pytest.mark.parametrize("resolution", [300, 10800])
def test_a_coarser_answer_than_asked_is_not_accepted(world: World, resolution: int) -> None:
    start = MIDNIGHT - DAY_S
    point = {"timestamp": start, "price": 0.5, "resolution_seconds": resolution}
    world.poly.broken["101"] = httpx.Response(200, json={"data": [point], "pagination": {"has_more": False}})
    world.pull()
    assert world.tokens() == {"201"}


def test_a_settled_market_is_held_with_its_outcome_confined_to_the_tail(world: World) -> None:
    world.poly.settled["101"] = 1.0
    world.pull()
    s = next(s for s in held.selected(world.root, "prices_1m", YESTERDAY).values() if s.unit.token == "101")
    assert s.ok and s.facts["points"] == 1440 and s.facts["tail"] == 2
    assert s.facts["last_s"] == (s.unit.end_s or 0) - 60


def test_a_resolution_0_point_before_the_end_is_not_accepted(world: World) -> None:
    start = MIDNIGHT - DAY_S
    data = [
        {"timestamp": start, "price": 1.0, "resolution_seconds": 0},
        {"timestamp": start + 60, "price": 0.5, "resolution_seconds": 60},
    ]
    world.poly.broken["101"] = httpx.Response(200, json={"data": data, "pagination": {"has_more": False}})
    world.pull()
    assert world.tokens() == {"201"}


def test_an_empty_day_inside_the_promise_counts_as_held(world: World) -> None:
    world.poly.broken["101"] = httpx.Response(200, json={"data": [], "pagination": {"has_more": False}})
    world.pull()
    world.poly.asked.clear()
    assert world.pull().wanted == {}


def test_a_pull_killed_part_way_is_finished_by_the_next(world: World) -> None:
    world.poly.die_after = 9
    with pytest.raises(SystemExit):
        world.pull()
    for f in layout.landing_files(world.root):
        if "prices" in f.as_posix():
            f.write_bytes(f.read_bytes()[:-30])
    world.poly.die_after = None
    r = world.pull()
    assert any(b.damage for b in r.built)
    minute = [held.selected(world.root, "prices_1m", s) for s in layout.starts(world.root, "prices_1m")]
    assert sum(len(x) for x in minute) == 12
    assert parts.verify(world.root)[1] == []


def test_a_window_whose_promise_ran_out_mid_pull_is_not_held(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    oldest = day_of(NOON) - timedelta(days=6)
    in_flight = f"prices_1m/201/{MIDNIGHT - 6 * DAY_S}-{MIDNIGHT - 5 * DAY_S}"
    sleep = world.clock.sleep

    def nap(seconds: float) -> None:  # the machine sleeps for 13 hours after the first price request
        sleep(seconds + (13 * 3600 if len(world.poly.prices_asked()) == 1 else 0))

    monkeypatch.setattr(world.clock, "sleep", nap)
    r = world.pull()
    # the request that was waiting through the nap went out late: kept in landing, never held
    assert in_flight in r.expired and r.failed == [] and r.stopped is None
    assert world.tokens(oldest.isoformat()) == {"101"}
    # the windows behind it whose promise had also run out were never asked for
    asked = {(u.params["start"], u.params["bucket_seconds"]) for u in world.poly.prices_asked()}
    assert (str(MIDNIGHT - 59 * DAY_S), "300") not in asked
    assert sum(u.startswith("prices_5m/") for u in r.expired) == 2
    # later days were still promised, and taken
    assert world.tokens((oldest + timedelta(days=1)).isoformat()) == {"101", "201"}
    again = world.pull()
    assert again.expired == [] and again.failed == []
    assert oldest in plan.held(world.root).days["201"]
    assert world.tokens(oldest.isoformat()) == {"101"}


@pytest.mark.parametrize(
    ("stream", "still", "after"),
    [("prices_30m", {"prices_1m": 2, "fills": 2}, {}), ("fills", {"prices_1m": 2}, {"fills": 2})],
)
def test_a_damaged_folder_does_not_stop_the_prices_that_expire(
    world: World, stream: str, still: dict[str, int], after: dict[str, int]
) -> None:
    world.cfg = watching_fills(world.root)
    world.pull()
    folder = layout.start_dir(world.root, stream, layout.starts(world.root, stream)[0])
    sidecar = next(folder.rglob(layout.PART))
    whole = sidecar.read_text(encoding="utf-8")
    sidecar.write_text(whole[:40], encoding="utf-8")
    world.clock.now += DAY_S
    r = world.pull()
    assert r.wanted == still
    assert [f.split(" ")[0] for f in r.failed] == [folder.relative_to(world.root).as_posix()]
    sidecar.write_text(whole, encoding="utf-8")
    r = world.pull()
    assert (r.failed, r.wanted) == ([], after)  # and what it held was not taken twice


def test_checks_that_cannot_be_read_are_worked_out_again(world: World) -> None:
    world.pull()
    checked = next(world.root.glob(f"bronze/prices_30m/*/*/{layout.CHECKS}"))
    whole = checked.read_bytes()
    checked.write_bytes(whole[:20])
    assert world.pull().failed == []
    assert checked.read_bytes() == whole
