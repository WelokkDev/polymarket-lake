from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest

from polymarket_lake.silver import build as silver
from polymarket_lake.silver import checks, transform, verify
from polymarket_lake.silver.inputs import Input
from polymarket_lake.silver.tables import MARKETS, PRICES, TABLES, PriceTable, Table
from polymarket_lake.silver.transform import Page
from polymarket_lake.status import status
from polymarket_lake.store import held, layout, parquet
from polymarket_lake.store.files import read_json, sha256_text
from polymarket_lake.times import DAY_S, ONE_DAY, day_of, midnight
from tests.fake import NOON, event, market
from tests.world import YESTERDAY, World, flip, used, watching_fills

TODAY = day_of(NOON).isoformat()
TOMORROW = midnight(day_of(NOON) + ONE_DAY)


def rows(root: Path, table: str, day: str = "*", where: str = "TRUE") -> list[dict[str, Any]]:
    folder = f"day={day}" if day != "*" else "*"
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    cur = con.execute(
        f"SELECT * FROM read_parquet('{root}/silver/{table}/{folder}/data.parquet', hive_partitioning = false) "
        f"WHERE {where}"
    )
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def per_market(root: Path, table: str, day: str) -> dict[str, tuple[int, int | None, int | None, str]]:
    found = duckdb.connect().execute(
        f"SELECT * FROM read_parquet('{layout.silver_day_dir(root, table, day) / layout.COVERAGE}', hive_partitioning = false)"
    ).fetchall()
    return {m: (n, first, last, digest) for m, n, first, last, digest in found}


def pull(world: World) -> list[silver.TableBuild]:
    """A pull, then silver brought up to date with it."""
    world.pull()
    return silver.build(world.root, clock=world.clock)


def built(results: list[silver.TableBuild]) -> dict[str, list[str]]:
    return {r.table: r.built for r in results if r.built}


def failed(results: list[silver.TableBuild]) -> dict[str, dict[str, str]]:
    return {r.table: r.failed for r in results if r.failed}


def state(root: Path) -> dict[str, dict[str, Any]]:
    """Every silver day as it stands, except when it was written."""
    out: dict[str, dict[str, Any]] = {}
    for table in TABLES:
        for day in layout.silver_days(root, table.name):
            meta = read_json(layout.silver_day_dir(root, table.name, day) / layout.DAY)
            del meta["created_ms"]
            out[f"{table.name}/{day}"] = meta
    return out


def same_as_from_scratch(world: World) -> None:
    """Silver kept up to date step by step equals silver built again from nothing, byte for byte."""
    silver.build(world.root, clock=world.clock)
    kept = state(world.root)
    shutil.rmtree(world.root / "silver")
    silver.build(world.root, clock=world.clock)
    assert state(world.root) == kept


def issues(world: World) -> list[str]:
    return verify.verify(world.root, clock=world.clock)[1]


# ---------- what silver holds ----------


def test_every_point_sent_and_never_a_resolution_0_one(world: World) -> None:
    world.poly.settled["101"] = 1.0
    r = pull(world)
    assert failed(r) == {}
    got = rows(world.root, "prices_1m", YESTERDAY, "token = '101'")
    start = midnight(date.fromisoformat(YESTERDAY))
    assert [g["ts"] for g in got] == list(range(start, start + DAY_S, 60))
    # the outcome (1.0) and the last tick ride at the end of every bronze window; neither is in silver
    assert {g["price"] for g in got} == {Decimal("0.25")}
    assert all(g["available_ms"] == (g["ts"] + 60) * 1000 and g["availability"] == "reconstructed" for g in got)
    assert {g["condition"] for g in got} == {"0xc1"}
    assert {g["unit"] for g in got} == {f"prices_1m/101/{start}-{start + DAY_S}"}
    n, first, last, digest = per_market(world.root, "prices_1m", YESTERDAY)["101"]
    assert (n, first, last) == (1440, start, start + DAY_S - 60)
    assert digest == sha256_text("\n".join(f"{t},0.2500000000" for t in range(start, start + DAY_S, 60)))


def test_a_window_of_several_days_is_cut_into_its_days(world: World) -> None:
    pull(world)
    for table, bucket in (("prices_5m", 300), ("prices_30m", 1800)):
        days = layout.silver_days(world.root, table)
        assert len(days) > 14, table  # windows hold up to 14 days
        for day in days:
            start = midnight(date.fromisoformat(day))
            got = rows(world.root, table, day)
            assert all(start <= g["ts"] < start + DAY_S for g in got)
            assert {n for n, *_ in per_market(world.root, table, day).values()} == {DAY_S // bucket}


def test_a_day_covered_before_a_market_traded_has_no_prices_and_still_counts(world: World) -> None:
    born = day_of(NOON) - timedelta(days=30)
    world.poly.born["101"] = midnight(born)
    pull(world)
    before, after = (born - ONE_DAY).isoformat(), born.isoformat()
    assert per_market(world.root, "prices_5m", before)["101"] == (0, None, None, sha256_text(""))
    assert per_market(world.root, "prices_5m", after)["101"][0] == 288
    assert rows(world.root, "prices_5m", before, "token = '101'") == []


def test_markets_are_typed_as_sent(world: World) -> None:
    world.poly.open = [
        event(
            1,
            market(
                1, closedTime="2030-03-19 20:01:40.279893+00", umaEndDate="2030-03-19 20:01:40+00:00:00",
                outcomePrices='["0.0625", "0.9375"]', bestBid=0.06, volume24hr=5000.123456789012, orderMinSize=5,
            ),
            market(2, conditionId="", clobTokenIds=None),
            tags=[{"id": "1", "slug": "geo"}, {"id": "2", "slug": "war"}],
        )
    ]
    pull(world)
    assert layout.silver_days(world.root, "markets") == []  # today's listing waits for the day to end
    world.clock.now = TOMORROW
    assert built(silver.build(world.root, clock=world.clock)) == {"markets": [TODAY]}
    one, two = rows(world.root, "markets", TODAY, "kind = 'open' ORDER BY market_id")
    assert one["closed_time"] == datetime(2030, 3, 19, 20, 1, 40, 279893, tzinfo=UTC)
    assert one["uma_end_date"] == datetime(2030, 3, 19, 20, 1, 40, tzinfo=UTC)
    assert one["created_at"] == datetime(2029, 12, 10, tzinfo=UTC)
    assert one["outcome_prices"] == [Decimal("0.0625"), Decimal("0.9375")]
    assert (one["best_bid"], one["volume_24h"], one["min_size"]) == (Decimal("0.06"), 5000.123456789012, Decimal(5))
    assert (one["tokens"], one["token"], one["outcomes"]) == (["101", "102"], "101", ["Yes", "No"])
    assert (one["event_id"], one["event_tags"], one["listing"].split("/")[:3]) == ("1", ["geo", "war"], ["catalog", "open", "geo"])
    assert one["available_ms"] == one["recv_ms"] and one["availability"] == "received"
    assert (two["condition"], two["token"], two["tokens"]) == (None, None, None)
    assert set(per_market(world.root, "markets", TODAY)) == {one["market_id"], two["market_id"]}


def test_a_day_without_a_time_is_its_midnight(world: World) -> None:
    world.poly.open = [event(1, market(1, umaEndDate="February 1, 2023"))]
    pull(world)
    world.clock.now = TOMORROW
    assert built(silver.build(world.root, clock=world.clock)) == {"markets": [TODAY]}
    (one,) = rows(world.root, "markets", TODAY, "kind = 'open'")
    assert one["uma_end_date"] == datetime(2023, 2, 1, tzinfo=UTC)


def test_outcome_prices_are_rounded_and_other_prices_are_not(world: World) -> None:
    long = '["0.0000006790604019750458485477134798103502", "0.9999993209395980249541514522865202"]'
    world.poly.open = [event(1, market(1, outcomePrices=long))]
    pull(world)
    world.clock.now = TOMORROW
    assert built(silver.build(world.root, clock=world.clock)) == {"markets": [TODAY]}
    (one,) = rows(world.root, "markets", TODAY, "kind = 'open'")
    assert one["outcome_prices"] == [Decimal("0.0000006791"), Decimal("0.9999993209")]
    world.poly.open = [event(1, market(1, outcomePrices='["soon", "0.5"]')), event(2, market(2, bestBid="0.00000067906"))]
    for wrong, why in (("1", "cannot read outcomePrices: soon"), ("2", "cannot read bestBid without rounding it")):
        world.poly.only_under = {"1": "geo" if wrong == "1" else "x", "2": "geo" if wrong == "2" else "x"}
        world.pull(fresh_catalog=True)
        day = day_of(world.clock.now).isoformat()
        world.clock.now += DAY_S
        assert why in failed(silver.build(world.root, clock=world.clock))["markets"][day]


def test_every_markets_column_is_read_from_its_own_field(world: World) -> None:
    gamma = ("active", "closed", "archived", "acceptingOrders", "restricted", "negRisk")
    flags = ("active", "closed", "archived", "accepting_orders", "restricted", "neg_risk")
    # no two flags alike in all three markets, so reading one for another is noticed
    patterns = [
        (True, False, False, True, True, False),
        (False, True, False, True, False, True),
        (False, False, True, False, True, True),
    ]
    first = market(
        1, **dict(zip(gamma, patterns[0], strict=True)),
        questionID="0xq1", slug="will-1-happen", groupItemTitle="Group 1", description="How 1 resolves.",
        resolutionSource="https://example.com/1", outcomes='["Yes", "No"]', negRiskMarketID="0xn1",
        createdAt="2029-01-01T00:00:00Z", startDate="2029-01-02T00:00:00Z", endDate="2029-01-03T00:00:00Z",
        closedTime="2029-01-04T00:00:00Z", umaEndDate="2029-01-05T00:00:00Z", updatedAt="2029-01-06T00:00:00Z",
        volumeNum=1.5, volume24hr=2.5, volume1wk=3.5, volume1mo=4.5, volume1yr=5.5, liquidityNum=6.5,
        bestBid=0.06, bestAsk=0.07, lastTradePrice=0.065, spread=0.01, outcomePrices='["0.0625", "0.9375"]',
        orderPriceMinTickSize=0.001, orderMinSize=5, secondsDelay=3, umaResolutionStatus="proposed",
        version="v2", feeType="fee-1",
    )
    others = [market(n, **dict(zip(gamma, p, strict=True))) for n, p in enumerate(patterns[1:], 2)]
    tags = [{"id": "1", "slug": "geo"}, {"id": "2", "slug": "war"}]
    world.poly.open = [event(1, first, *others, slug="event-1", seriesSlug="series-1", tags=tags)]
    pull(world)
    world.clock.now = TOMORROW
    silver.build(world.root, clock=world.clock)
    found = rows(world.root, "markets", TODAY, "kind = 'open' ORDER BY market_id")
    day = [datetime(2029, 1, n, tzinfo=UTC) for n in range(1, 7)]
    expected: dict[str, Any] = {
        "kind": "open", "tag": "geo", "page": 0, "availability": "received",
        "event_id": "1", "event_slug": "event-1", "event_title": event(1)["title"], "event_tags": ["geo", "war"],
        "series_slug": "series-1", "market_id": "1001", "condition": "0xc1", "question_id": "0xq1",
        "slug": "will-1-happen", "question": "Will 1 happen?", "group_item_title": "Group 1",
        "description": "How 1 resolves.", "resolution_source": "https://example.com/1", "outcomes": ["Yes", "No"],
        "tokens": ["101", "102"], "token": "101", **dict(zip(flags, patterns[0], strict=True)),
        "neg_risk_market_id": "0xn1", "created_at": day[0], "start_date": day[1], "end_date": day[2],
        "closed_time": day[3], "uma_end_date": day[4], "updated_at": day[5],
        "volume": 1.5, "volume_24h": 2.5, "volume_1w": 3.5, "volume_1mo": 4.5, "volume_1yr": 5.5, "liquidity": 6.5,
        "best_bid": Decimal("0.06"), "best_ask": Decimal("0.07"), "last_trade_price": Decimal("0.065"),
        "spread": Decimal("0.01"), "outcome_prices": [Decimal("0.0625"), Decimal("0.9375")],
        "tick_size": Decimal("0.001"), "min_size": Decimal(5), "seconds_delay": 3,
        "uma_resolution_status": "proposed", "market_version": "v2", "fee_type": "fee-1",
    }
    one = found[0]
    assert set(one) == {*expected, "listing", "recv_ms", "available_ms"}  # a new column needs a line above
    assert {k: one[k] for k in expected} == expected
    assert one["listing"].startswith("catalog/open/geo/") and one["available_ms"] == one["recv_ms"]
    assert [tuple(r[f] for f in flags) for r in found] == patterns


def test_an_event_with_no_markets_has_no_rows(world: World) -> None:
    world.poly.open = [event(1), event(2, markets=None), event(3, market(3))]
    pull(world)
    world.clock.now = TOMORROW
    assert failed(silver.build(world.root, clock=world.clock)) == {}
    assert [(g["event_id"], g["market_id"]) for g in rows(world.root, "markets", TODAY, "kind = 'open'")] == [("3", "1003")]


# ---------- refusing ----------


def test_a_value_that_cannot_be_read_refuses_its_day(world: World) -> None:
    world.poly.open = [event(1, market(1), market(2, createdAt="yesterday"))]
    pull(world)
    world.clock.now = TOMORROW
    r = silver.build(world.root, clock=world.clock)
    assert "cannot read createdAt: yesterday" in failed(r)["markets"][TODAY]
    assert layout.silver_days(world.root, "markets") == []
    assert built(r) == {}
    assert f"silver/markets/day={TODAY} is missing; run build" in issues(world)


def test_tags_that_cannot_be_read_refuse_the_day(world: World) -> None:
    world.poly.open = [event(1, market(1), tags="geo"), event(2, market(2))]
    pull(world)
    world.clock.now = TOMORROW
    r = silver.build(world.root, clock=world.clock)
    assert "cannot read tags: geo" in failed(r)["markets"][TODAY]
    assert layout.silver_days(world.root, "markets") == []


def test_tags_that_cannot_be_read_on_an_event_with_no_markets_refuse_nothing(world: World) -> None:
    world.poly.open = [event(1, tags="geo"), event(2, market(2), tags=[{"id": "1", "slug": "geo"}])]
    pull(world)
    world.clock.now = TOMORROW
    r = silver.build(world.root, clock=world.clock)
    assert failed(r) == {} and built(r) == {"markets": [TODAY]}
    assert [(g["event_id"], g["event_tags"]) for g in rows(world.root, "markets", TODAY, "kind = 'open'")] == [("2", ["geo"])]


def test_a_price_silver_would_round_refuses_its_day(world: World) -> None:
    world.poly.price = 0.07500000000000001
    r = pull(world)
    assert "without rounding it: 0.07500000000000001" in failed(r)["prices_1m"][YESTERDAY]
    assert layout.silver_days(world.root, "prices_1m") == []
    found, problems = checks.on_day([window("u", (0, "0.07500000000000001"), (DAY_S, "0.075"))], 0)
    assert problems == ["u: price 0.07500000000000001 has more than 10 decimal places"] and found["t"].rows == 0


def window(unit: str, *points: tuple[int, str]) -> checks.Window:
    """Token t's 1-minute window holding these timestamps and prices."""
    data = ",".join(f'{{"timestamp":{ts},"price":{price},"resolution_seconds":60}}' for ts, price in points)
    return checks.windows([Page(unit, 0, "t", f'{{"data":[{data}]}}')], 60)[unit]


def test_a_problem_belongs_to_the_day_it_is_in() -> None:
    twice = window("u", (0, "0.5"), (0, "0.5"), (DAY_S, "0.5"))
    assert checks.on_day([twice], 0)[1] == ["u: a timestamp appears more than once"]
    assert checks.on_day([twice], DAY_S)[1] == []
    empty, full = window("a"), window("b", (0, "0.5"))
    assert checks.on_day([empty, full], 0) == checks.on_day([full, empty], 0) == ({"t": full.days[0]}, [])
    assert checks.on_day([full, twice], DAY_S)[1] == []
    assert "t: more than one window has rows for the day" in checks.on_day([full, twice], 0)[1]


def test_silver_that_differs_from_bronze_is_not_stored(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    real = transform.text

    def losing_first_points(name: str) -> str:
        return real(name).replace("ts >= job.start_s", "ts > job.start_s")

    # the check in Python, not the SQL, is what notices
    monkeypatch.setattr(transform, "text", losing_first_points)
    r = pull(world)
    assert set(failed(r)) == {t.name for t in PRICES}
    assert "1439" in failed(r)["prices_1m"][YESTERDAY] and "1440" in failed(r)["prices_1m"][YESTERDAY]
    assert all(layout.silver_days(world.root, t.name) == [] for t in PRICES)


def test_markets_that_differ_from_the_listings_are_not_stored(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    real = transform.text

    def losing_a_market(name: str) -> str:
        return real(name).replace("FROM markets;", "FROM markets WHERE m.id <> '1002';")

    monkeypatch.setattr(transform, "text", losing_a_market)
    world.poly.open = [event(1, market(1), market(2))]
    pull(world)
    world.clock.now = TOMORROW
    r = silver.build(world.root, clock=world.clock)
    assert "the markets in silver differ from those in the listings" in failed(r)["markets"][TODAY]
    assert layout.silver_days(world.root, "markets") == []


def test_a_market_field_that_differs_from_bronze_is_not_stored(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    listed = market(
        1, questionID="0xq1", active=True, startDate="2029-01-02T00:00:00Z", endDate="2029-01-03T00:00:00Z",
        closedTime="2029-01-04 00:00:00.5+00", umaEndDate="2029-01-05T00:00:00Z",
    )
    tokens, outcomes = "list_of(m.clobTokenIds, 'clobTokenIds')", "list_of(m.outcomes, 'outcomes')"
    bugs = [  # what is misread, how, and what the refusal says
        ("nullif(m.conditionId, '')", "nullif(m.questionID, '')", "condition 0xq1 in silver, 0xc1 in bronze"),
        (f"{tokens} AS tokens", f"list_reverse({tokens}) AS tokens", "tokens ('102', '101') in silver, ('101', '102') in bronze"),
        (f"{tokens}[1]", f"{tokens}[2]", "token 102 in silver, 101 in bronze"),
        (outcomes, f"list_reverse({outcomes})", "outcomes ('No', 'Yes') in silver, ('Yes', 'No') in bronze"),
        ("flag_of(m.closed, 'closed')", "flag_of(m.active, 'active')", "closed True in silver, False in bronze"),
        ("flag_of(m.closed, 'closed')", "NULL::BOOLEAN", "closed None in silver, False in bronze"),
        (
            "instant_of(m.endDate, 'endDate')", "instant_of(m.startDate, 'startDate')",
            "end_date 2029-01-02T00:00:00.000000Z in silver, 2029-01-03T00:00:00.000000Z in bronze",
        ),
        (
            "instant_of(m.closedTime, 'closedTime')", "instant_of(m.umaEndDate, 'umaEndDate')",
            "closed_time 2029-01-05T00:00:00.000000Z in silver, 2029-01-04T00:00:00.500000Z in bronze",
        ),
    ]
    monkeypatch.setattr(silver, "TABLES", (MARKETS,))
    world.poly.open = [event(1, listed)]
    world.pull()
    world.clock.now = TOMORROW
    real = transform.text
    for right, wrong, why in bugs:
        assert real("markets.sql").count(right) == 1, right

        def misreading(name: str, right: str = right, wrong: str = wrong) -> str:
            return real(name).replace(right, wrong)

        monkeypatch.setattr(transform, "text", misreading)
        assert f"market 1001 has {why}" in failed(silver.build(world.root, clock=world.clock))["markets"][TODAY]
        assert layout.silver_days(world.root, "markets") == []
    monkeypatch.setattr(transform, "text", real)
    assert built(silver.build(world.root, clock=world.clock)) == {"markets": [TODAY]}


def test_a_market_sent_without_a_field_always_sent_refuses_its_day(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    renamed = market(2)
    renamed["isClosed"] = renamed.pop("closed")
    monkeypatch.setattr(silver, "TABLES", (MARKETS,))
    world.poly.open = [event(1, market(1), renamed)]
    world.pull()
    world.clock.now = TOMORROW
    why = failed(silver.build(world.root, clock=world.clock))["markets"][TODAY]
    assert "market 1002 was sent without closed" in why and "1001" not in why
    assert layout.silver_days(world.root, "markets") == []


def test_bronze_that_cannot_be_read_stops_its_table_and_changes_nothing(world: World) -> None:
    pull(world)
    before = state(world.root)
    start = layout.start_dir(world.root, "prices_1m", YESTERDAY)
    (start / layout.SELECTION).write_text('{"oops"')
    r = silver.build(world.root, clock=world.clock)
    why = failed(r)["prices_1m"][""]
    assert start.relative_to(world.root).as_posix() in why and "nothing was changed" in why
    assert set(failed(r)) == {"prices_1m"} and state(world.root) == before
    assert any(start.relative_to(world.root).as_posix() in i for i in issues(world))
    (start / layout.SELECTION).unlink()
    assert failed(silver.build(world.root, clock=world.clock)) == {} and state(world.root) == before


def test_a_day_that_fails_leaves_the_other_days_of_its_windows(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    bad = (day_of(NOON) - timedelta(days=20)).isoformat()
    real = transform.text

    def refusing_one_point(name: str) -> str:
        price = "price_of(sent_price, 'price')"
        at = midnight(date.fromisoformat(bad)) + 1800
        return real(name).replace(price, f"CASE WHEN ts = {at} THEN error('refused') ELSE {price} END")

    monkeypatch.setattr(transform, "text", refusing_one_point)
    r = pull(world)
    assert {table: list(days) for table, days in failed(r).items()} == {"prices_5m": [bad]}
    assert issues(world) == [f"silver/prices_5m/day={bad} is missing; run build"]


def test_a_damaged_window_fails_the_days_it_covers_and_no_others(world: World) -> None:
    pull(world)
    days = layout.silver_days(world.root, "prices_5m")
    start = layout.starts(world.root, "prices_5m")[1]
    covered = [d.isoformat() for d in next(iter(held.selected(world.root, "prices_5m", start).values())).unit.days()]
    assert len(covered) == 14
    shutil.rmtree(world.root / "silver")
    flip(layout.part_dir(world.root, "prices_5m", start, 1) / layout.DATA)
    r = silver.build(world.root, clock=world.clock)
    assert {table: list(bad) for table, bad in failed(r).items()} == {"prices_5m": covered}
    assert layout.silver_days(world.root, "prices_5m") == [d for d in days if d not in covered]


def test_a_day_that_cannot_be_built_again_keeps_the_old_one(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    pull(world)
    before = state(world.root)
    start = layout.starts(world.root, "prices_5m")[1]
    data = layout.part_dir(world.root, "prices_5m", start, 1) / layout.DATA
    flip(data)
    real = transform.text

    def edited(name: str) -> str:
        return real(name) + "\n-- edited\n"

    monkeypatch.setattr(transform, "text", edited)
    r = silver.build(world.root, clock=world.clock)
    kept = failed(r)["prices_5m"]
    assert len(kept) == 14 and set(failed(r)) == {"prices_5m"}
    after = state(world.root)
    assert after.keys() == before.keys()
    assert {day for day in after if after[day] == before[day]} == {f"prices_5m/{day}" for day in kept}
    assert issues(world) == [f"silver/prices_5m/day={day}: made by another version of its transform; run build" for day in kept]
    flip(data)  # bronze is whole again
    assert built(silver.build(world.root, clock=world.clock)) == {"prices_5m": list(kept)}
    assert issues(world) == []


# ---------- windows of several days ----------


def test_a_window_is_parsed_once_and_held_only_while_a_day_needs_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    in_sql: list[str] = []
    in_python: list[str] = []
    hold, run, windows = transform.hold, transform.run, checks.windows

    def holding(con: duckdb.DuckDBPyConnection, kept: str) -> None:
        in_sql.extend(unit for (unit,) in con.execute("SELECT unit FROM pages").fetchall())
        hold(con, kept)

    def parsing(pages: Sequence[Page], bucket_s: int) -> dict[str, checks.Window]:
        in_python.extend(page.unit for page in pages)
        return windows(pages, bucket_s)

    def running(con: duckdb.DuckDBPyConnection, table: Table, day: str, inputs: Sequence[Input]) -> None:
        if isinstance(table, PriceTable):
            kept = {unit for (unit,) in con.execute("SELECT DISTINCT unit FROM points").fetchall()}
            assert kept == {i.unit for i in inputs}
        run(con, table, day, inputs)

    monkeypatch.setattr(transform, "hold", holding)
    monkeypatch.setattr(transform, "run", running)
    monkeypatch.setattr(checks, "windows", parsing)
    assert failed(pull(world)) == {}
    every = sorted(unit for table in PRICES for unit in used(world.root, table.stream))
    assert sorted(in_sql) == sorted(in_python) == every


def test_days_missing_here_and_there_are_built_alone(world: World) -> None:
    pull(world)
    before = state(world.root)
    days = layout.silver_days(world.root, "prices_5m")
    gone = [days[1], days[5], days[-1]]
    for day in gone:
        shutil.rmtree(layout.silver_day_dir(world.root, "prices_5m", day))
    assert built(silver.build(world.root, clock=world.clock)) == {"prices_5m": gone}
    assert state(world.root) == before


# ---------- keeping it up to date ----------


def test_a_second_build_changes_nothing(world: World) -> None:
    pull(world)
    files = {p: p.stat().st_mtime_ns for p in (world.root / "silver").rglob("*")}
    r = silver.build(world.root, clock=world.clock)
    assert all(not (x.built or x.removed or x.failed) for x in r)
    assert {p: p.stat().st_mtime_ns for p in (world.root / "silver").rglob("*")} == files


def test_selecting_another_version_rebuilds_that_day_alone(world: World) -> None:
    pull(world)
    world.repull()
    assert built(silver.build(world.root, clock=world.clock)) == {}  # stored beside the first answer, which readers keep
    token = world.select_second_answer().split("/")[1]
    assert built(silver.build(world.root, clock=world.clock)) == {"prices_1m": [YESTERDAY]}
    assert {g["price"] for g in rows(world.root, "prices_1m", YESTERDAY, f"token = '{token}'")} == {Decimal("0.75")}
    assert {g["price"] for g in rows(world.root, "prices_1m", YESTERDAY, f"token <> '{token}'")} == {Decimal("0.25")}
    same_as_from_scratch(world)


def test_a_changed_transform_rebuilds_the_tables_that_run_it(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.cfg = watching_fills(world.root)
    pull(world)
    world.clock.now = TOMORROW
    silver.build(world.root, clock=world.clock)
    real = transform.text

    def edited(changed: str) -> Callable[[str], str]:
        return lambda name: real(name) + ("\n-- edited\n" if name == changed else "")

    monkeypatch.setattr(transform, "text", edited("markets.sql"))
    assert built(silver.build(world.root, clock=world.clock)) == {"markets": [TODAY]}
    monkeypatch.setattr(transform, "text", edited("macros.sql"))
    assert set(built(silver.build(world.root, clock=world.clock))) == {t.name for t in TABLES}
    assert issues(world) == []


def test_a_changed_table_definition_is_a_new_version() -> None:
    table = PRICES[0]
    base = transform.version(table)
    assert transform.version(replace(table, order=("ts", "token"))) != base
    assert transform.version(replace(table, line="s.price::VARCHAR")) != base
    assert transform.version(replace(table, time=None)) != base


def test_a_day_is_built_once_it_has_ended(world: World) -> None:
    pull(world)
    assert layout.silver_days(world.root, "markets") == []
    world.clock.now = TOMORROW - 1
    assert built(silver.build(world.root, clock=world.clock)) == {}
    assert issues(world) == []  # a day still going is not missing
    world.clock.now = TOMORROW
    assert built(silver.build(world.root, clock=world.clock)) == {"markets": [TODAY]}


def test_a_day_bronze_no_longer_holds_is_removed(world: World) -> None:
    pull(world)
    shutil.rmtree(layout.start_dir(world.root, "prices_1m", YESTERDAY))
    assert any("bronze holds nothing for it any more" in i for i in issues(world))
    r = silver.build(world.root, clock=world.clock)
    assert next(x.removed for x in r if x.table == "prices_1m") == [YESTERDAY]
    assert YESTERDAY not in layout.silver_days(world.root, "prices_1m") and issues(world) == []
    same_as_from_scratch(world)


def test_a_build_stopped_mid_swap_leaves_the_day_missing_and_the_next_build_finishes_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    pull(world)
    world.repull()
    world.select_second_answer()
    real = os.rename

    def stopped(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        real(src, dst)
        if ".old-" in str(dst):
            raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(os, "rename", stopped)
        with pytest.raises(KeyboardInterrupt):
            silver.build(world.root, clock=world.clock)
    assert YESTERDAY not in layout.silver_days(world.root, "prices_1m")
    found = issues(world)
    assert any("left over from an interrupted build" in i for i in found)
    assert f"silver/prices_1m/day={YESTERDAY} is missing; run build" in found
    assert built(silver.build(world.root, clock=world.clock)) == {"prices_1m": [YESTERDAY]}
    assert layout.silver_leftovers(world.root) == [] and issues(world) == []
    same_as_from_scratch(world)


def test_a_glob_over_a_table_finds_whole_days_only_while_one_is_built(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    pull(world)
    world.repull()
    world.select_second_answer()
    final, real = layout.silver_day_dir(world.root, "prices_1m", YESTERDAY), os.rename
    seen: list[str] = []
    errors: list[str] = []

    def looking(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        if Path(src) == final:  # the new day made and checked, the old one about to be moved aside
            try:
                seen.extend(
                    f for (f,) in parquet.query(
                        f"SELECT DISTINCT filename FROM read_parquet('{world.root}/silver/prices_1m/*/data.parquet', "
                        "hive_partitioning = true, filename = true)"
                    )
                )
            except duckdb.Error as e:  # raised from here, it would fail only the day
                errors.append(str(e))
        real(src, dst)

    monkeypatch.setattr(os, "rename", looking)
    results = silver.build(world.root, clock=world.clock)
    assert errors == []
    assert built(results) == {"prices_1m": [YESTERDAY]}
    assert seen and all(Path(f).parent.name.startswith("day=") for f in seen)


# ---------- verify ----------


def test_verify_finds_damage_and_days_that_fell_behind(world: World) -> None:
    pull(world)
    n, found = verify.verify(world.root, clock=world.clock)
    assert n == sum(len(layout.silver_days(world.root, t.name)) for t in TABLES) and found == []
    folder = layout.silver_day_dir(world.root, "prices_1m", YESTERDAY)
    for name in (layout.DATA, layout.COVERAGE):
        good = (folder / name).read_bytes()
        flip(folder / name)
        assert issues(world) == [
            f"silver/prices_1m/day={YESTERDAY}: {name} differs from its recorded SHA-256; delete the folder and run build"
        ]
        (folder / name).write_bytes(good)
    good = (folder / layout.DATA).read_bytes()
    (folder / layout.DATA).unlink()
    assert issues(world) == [f"silver/prices_1m/day={YESTERDAY}: {layout.DATA} is missing; run build"]
    (folder / layout.DATA).write_bytes(good)
    world.repull()
    world.select_second_answer()
    assert issues(world) == [f"silver/prices_1m/day={YESTERDAY}: behind bronze; run build"]
    shutil.rmtree(layout.silver_day_dir(world.root, "prices_30m", layout.silver_days(world.root, "prices_30m")[0]))
    assert len(issues(world)) == 2 and "is missing; run build" in issues(world)[1]
    silver.build(world.root, clock=world.clock)
    assert issues(world) == []


def test_status_counts_silver_and_what_is_behind(world: World) -> None:
    pull(world)
    minute = next(t for t in status(world.root, clock=world.clock).silver if t.table == "prices_1m")
    days = len(layout.silver_days(world.root, "prices_1m"))
    assert (minute.days, minute.rows, minute.last, minute.behind) == (days, 2 * days * 1440, YESTERDAY, 0)
    (layout.silver_day_dir(world.root, "prices_1m", YESTERDAY) / layout.DATA).unlink()
    assert next(t for t in status(world.root, clock=world.clock).silver if t.table == "prices_1m").behind == 1
    world.clock.now = TOMORROW
    markets = next(t for t in status(world.root, clock=world.clock).silver if t.table == "markets")
    assert (markets.days, markets.behind) == (0, 1)
