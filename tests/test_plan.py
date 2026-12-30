from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from polymarket_lake import plan
from polymarket_lake.config import Watch
from polymarket_lake.source.catalog import Market, parse_day, parse_time
from polymarket_lake.times import DAY_S, day_of, midnight
from polymarket_lake.units import TIERS, Unit
from tests.fake import NOON

TODAY = day_of(NOON)
OLD = date(2029, 1, 1)


def m(token: str = "101", **over: object) -> Market:
    base: dict[str, object] = {
        "condition": f"c{token}", "token": token, "question": "?", "closed": False, "created": OLD,
        "closed_on": None, "volume_24h": 5000.0, "volume_1w": 9000.0,
    }
    return Market(**(base | over))  # type: ignore[arg-type]


def ask(token: str = "101", **over: object) -> plan.Ask:
    return plan.Ask(m(token, **over))


def none() -> plan.Held:
    return plan.Held()


def days(units: list[Unit], stream: str | None = None) -> list[date]:
    out: list[date] = []
    for u in units:
        if stream is None or u.stream == stream:
            out.extend(u.days())
    return sorted(out)


def test_every_day_is_taken_once_from_the_finest_tier_left() -> None:
    units = plan.wanted_units([ask()], none(), NOON)
    all_days = days(units)
    assert len(all_days) == len(set(all_days))
    assert all_days == [all_days[0] + timedelta(days=i) for i in range(len(all_days))]
    assert all_days[-1] == TODAY - timedelta(days=1)
    for tier in TIERS:
        mine = days(units, tier.stream)
        assert mine
        if tier.retention_days is not None:
            assert midnight(mine[0]) >= NOON - tier.retention_days * DAY_S + plan.MARGIN_S
    assert len(days(units, "prices_1m")) == 6
    assert OLD - timedelta(days=13) <= all_days[0] <= OLD  # 12-hour prices reach back to its first day


def test_windows_never_exceed_the_chunk_or_overlap() -> None:
    units = plan.wanted_units([ask(), ask("201")], none(), NOON)
    for u in units:
        assert u.start_s is not None and u.end_s is not None
        limit = {"prices_1m": 1, "prices_5m": 14, "prices_30m": 14, "prices_12h": 14}[u.stream]
        assert 0 < u.end_s - u.start_s <= limit * DAY_S
    assert len({u.id for u in units}) == len(units)


def test_the_finest_prices_go_first_oldest_day_first() -> None:
    units = plan.wanted_units([ask()], none(), NOON)
    assert [u.stream for u in units][:6] == ["prices_1m"] * 6
    assert [u.start for u in units][:6] == sorted(u.start for u in units[:6])


def test_the_day_that_just_ended_waits_to_settle() -> None:
    at = midnight(TODAY)
    assert plan.last_day(at + 60) == TODAY - timedelta(days=2)
    assert plan.last_day(at + plan.SETTLE_S) == TODAY - timedelta(days=1)


def test_held_days_are_not_asked_for_again() -> None:
    have = plan.Held({"101": {TODAY - timedelta(days=i) for i in range(1, 460)}})
    assert plan.wanted_units([ask()], have, NOON) == []
    have.days["101"].discard(TODAY - timedelta(days=3))
    assert days(plan.wanted_units([ask()], have, NOON)) == [TODAY - timedelta(days=3)]


def test_a_gap_is_filled_from_the_finest_tier_that_still_holds_it() -> None:
    gap = {TODAY - timedelta(days=i) for i in range(1, 21)}
    have = plan.Held({"101": {TODAY - timedelta(days=i) for i in range(1, 460)} - gap})
    units = plan.wanted_units([ask()], have, NOON)
    assert set(days(units)) == gap
    assert len(days(units, "prices_1m")) == 6
    assert len(days(units, "prices_5m")) == 14
    assert not days(units, "prices_30m")


def test_days_before_the_market_existed_are_not_asked_for() -> None:
    born = TODAY - timedelta(days=3)
    assert days(plan.wanted_units([ask(created=born)], none(), NOON)) == [born + timedelta(days=i) for i in range(3)]


def test_markets_share_window_starts_whatever_their_age() -> None:
    a = {u.start for u in plan.wanted_units([ask()], none(), NOON) if u.stream == "prices_5m"}
    b = {u.start for u in plan.wanted_units([ask("2", created=TODAY - timedelta(days=30))], none(), NOON) if u.stream == "prices_5m"}
    assert b <= a


def test_a_closed_market_stops_on_its_closing_day() -> None:
    shut = TODAY - timedelta(days=3)
    assert days(plan.wanted_units([ask(closed=True, closed_on=shut)], none(), NOON))[-1] == shut


def watch(markets: list[Market], have: plan.Held) -> set[str]:
    watches = (Watch("g", ("geo",), True, 1000.0),)
    return {a.market.token for a in plan.watched(watches, {"geo": {x.condition: x for x in markets}}, have, NOON).values()}


def test_a_market_is_watched_from_its_threshold_until_it_closes() -> None:
    quiet = m("1", volume_24h=10.0)
    assert watch([quiet, m("2")], none()) == {"2"}
    assert watch([quiet], plan.Held({"1": set()})) == {"1"}


def test_a_watch_goes_by_its_own_threshold_whatever_another_holds() -> None:
    watches = (Watch("all", ("geo",), True, 1000.0), Watch("big", ("geo",), False, 50_000.0, True))
    listed = {"geo": {x.condition: x for x in (m("1"), m("2", volume_24h=90_000.0), m("3", volume_24h=10.0))}}
    have = plan.Held({"1": set(), "2": set()}, {"3": set()})
    assert {a.market.token for a in plan.watched_for_fills(watches, listed, have, NOON, NOON).values()} == {"2", "3"}
    assert {a.market.token for a in plan.watched(watches, listed, have, NOON).values()} == {"1", "2"}


def held_through(last: date) -> plan.Held:
    return plan.Held({"1": {last - timedelta(days=i) for i in range(460)}})


def test_recently_closed_markets_are_finished_off() -> None:
    recent, old = TODAY - timedelta(days=2), TODAY - timedelta(days=30)
    assert watch([m("1", closed=True, closed_on=recent, volume_24h=0.0)], none()) == {"1"}
    assert watch([m("1", closed=True, closed_on=old)], held_through(old)) == set()
    assert watch([m("1", closed=True, closed_on=recent, volume_1w=5.0)], none()) == set()
    assert watch([m("1", closed=True, closed_on=recent, volume_1w=5.0)], plan.Held({"1": set()})) == {"1"}


def test_a_market_that_closed_while_nobody_pulled_is_kept_until_its_days_are_held() -> None:
    last_pull, shut = TODAY - timedelta(days=16), TODAY - timedelta(days=12)
    closed, have = m("1", closed=True, closed_on=shut), held_through(last_pull)
    assert watch([closed], have) == {"1"}
    units = plan.wanted_units([plan.Ask(closed)], have, NOON)
    assert days(units) == [last_pull + timedelta(days=i) for i in range(1, 5)]
    assert {u.stream for u in units} == {"prices_5m"}
    have.days["1"].update(days(units))
    assert watch([closed], have) == set()
    assert watch([closed], none()) == set()  # never watched: not picked up after the fact
    assert watch([m("1", closed=True)], have) == set()  # no closing day: nothing to finish


def test_gamma_date_spellings() -> None:
    for text in ("2030-03-18T20:01:40.279893Z", "2030-03-18 20:01:40.279893+00", "2030-03-18 20:01:40+00:00:00"):
        assert parse_day(text) == date(2030, 3, 18)
        assert parse_time(text) == datetime(2030, 3, 18, 20, 1, 40, tzinfo=UTC)
    assert parse_day(None) is None
    assert parse_day("soon") is None
