from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

import polymarket_lake
from polymarket_lake import cli
from polymarket_lake.errors import (
    Ambiguous,
    BronzeError,
    ConfigError,
    LakeError,
    NotCovered,
    NotFound,
    TimeRefused,
)
from polymarket_lake.query import commands
from polymarket_lake.query.lake import Lake, connect
from polymarket_lake.silver import build as silver
from polymarket_lake.store import layout
from polymarket_lake.times import DAY_S, day_of, midnight, utc
from tests.fake import NOON, event, market
from tests.world import YESTERDAY, World

DAY = midnight(date.fromisoformat(YESTERDAY))  # a day held at 1 minute
TODAY = day_of(NOON).isoformat()


def opened(world: World) -> Lake:
    """Pull, bring silver up to date, and connect."""
    world.pull()
    silver.build(world.root, clock=world.clock)
    return Lake(world.root)


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Lake]:
    """One lake for the tests that only read: they share its pull."""
    world = World(tmp_path_factory.mktemp("read") / "lake")
    world.poly.open = [event(1, market(1), market(2)), event(2, market(3, volume24hr=5.0))]
    with opened(world) as found:
        yield found


def at(seconds: int) -> datetime:
    return utc(seconds)


# ---------- one price ----------


def test_a_price_is_the_newest_known_at_the_instant(lake: Lake) -> None:
    t = DAY + 9 * 3600 + 30 * 60
    p = lake.price_asof("will-1-happen", at(t))
    assert (p.token, p.price, p.ts, p.bucket_s, p.status) == ("101", Decimal("0.25"), t - 60, 60, "ok")
    assert p.known_at == at(t) and p.age_s == 0
    later = lake.price_asof("will-1-happen", at(t + 59))
    assert (later.ts, later.age_s, later.status) == (t - 60, 59, "ok")  # the next bucket has not ended


def test_early_in_a_day_the_price_is_the_day_befores_last(lake: Lake) -> None:
    p = lake.price_asof("will-1-happen", at(DAY + 30))
    assert (p.ts, p.known_at, p.age_s, p.status) == (DAY - 60, at(DAY), 30, "ok")


def test_prices_at_many_moments_agree_with_each_asked_alone(lake: Lake) -> None:
    moments = [at(DAY + s) for s in (-90 * DAY_S, -40 * DAY_S + 7, -DAY_S, 30, 34_170, DAY_S - 1, 2 * DAY_S)]
    found = lake.sql("SELECT token, asked_at, price, known_at, age_s, status FROM prices_at(['101', '201'], ?)", [moments]).fetchall()
    alone = [p for moment in moments for p in lake.prices(["101", "201"], moment)]
    assert sorted(found) == sorted((p.token, p.at, p.price, p.known_at, p.age_s, p.status) for p in alone)
    assert {p.status for p in alone} >= {"ok", "not_covered"} and len({p.bucket_s for p in alone}) > 2


def test_a_time_must_name_its_zone(lake: Lake) -> None:
    assert lake.price_asof("will-1-happen", f"{YESTERDAY} 09:30 UTC").ts == DAY + 9 * 3600 + 29 * 60
    with pytest.raises(TimeRefused, match="names no zone"):
        lake.price_asof("will-1-happen", f"{YESTERDAY} 09:30")
    with pytest.raises(TimeRefused, match="names no zone"):
        lake.price_asof("will-1-happen", datetime(2030, 3, 19, 9, 30))


def test_a_skipped_bucket_makes_the_price_stale(world: World) -> None:
    gap = DAY + 9 * 3600
    world.poly.skipped = {gap}
    with opened(world) as lake:
        p = lake.price_asof("will-1-happen", at(gap + 60))
        assert (p.ts, p.age_s, p.status) == (gap - 60, 60, "stale")
        assert lake.price_asof("will-1-happen", at(gap + 60), max_age=120).status == "ok"
        assert lake.price_asof("will-1-happen", at(gap + 60), max_age=timedelta(seconds=30)).status == "stale"
        assert lake.price_asof("will-1-happen", at(gap + 120)).status == "ok"


def test_early_in_a_day_a_price_is_judged_by_that_days_buckets(world: World) -> None:
    world.pull()
    world.clock.now += 9 * DAY_S  # too long between pulls: the first days missed are held at 5 minutes only
    coarse, fine = DAY + DAY_S, DAY + 4 * DAY_S  # the first day held at 5 minutes, and the next at 1 minute
    world.poly.skipped = {fine}
    with opened(world) as lake:
        def asked(t: int) -> tuple[int | None, str]:
            p = lake.price_asof("will-1-happen", at(t))
            return p.bucket_s, p.status

        assert asked(coarse + 299) == (60, "ok")  # the day before's last minute: no bucket has ended since
        assert asked(coarse + 300) == (300, "ok")
        assert asked(fine + 59) == (300, "ok")
        assert asked(fine + 60) == (300, "stale")  # the first minute has ended, and was skipped
        assert asked(fine + 120) == (60, "ok")


def test_after_a_market_stops_trading_its_last_price_is_stale(world: World) -> None:
    world.poly.died["101"] = DAY + 12 * 3600
    with opened(world) as lake:
        p = lake.price_asof("will-1-happen", at(DAY + 18 * 3600))
        assert (p.ts, p.age_s, p.status) == (DAY + 12 * 3600 - 60, 6 * 3600, "stale")


def test_a_day_held_at_two_resolutions_is_answered_from_the_finer(world: World) -> None:
    world.pull()
    first = layout.starts(world.root, "prices_1m")[0]
    (sidecar,) = layout.start_dir(world.root, "prices_1m", first).glob(f"part=*/{layout.PART}")
    whole = sidecar.read_bytes()
    sidecar.write_bytes(whole[:40])
    world.clock.now += 3 * DAY_S  # its minutes are too old to ask for again: it is taken at 5 minutes
    world.pull()
    sidecar.write_bytes(whole)
    with opened(world) as lake:
        held = lake.sql("SELECT bucket_s FROM price_coverage WHERE market = '101' AND day = ? ORDER BY 1", [first])
        assert held.fetchall() == [(60,), (300,)]
        start = midnight(date.fromisoformat(first))
        quarters = [at(start + 900 * n) for n in range(1, 96)]  # when a bucket of each has just ended
        assert {lake.price_asof("will-1-happen", t).bucket_s for t in quarters} == {60}
        (days,) = lake.sql("SELECT count(DISTINCT day) FROM price_coverage").fetchall()[0]
        assert {m.slug: m.price_days for m in lake.find()}["will-1-happen"] == days


def test_a_day_held_before_the_first_trade_has_no_price(world: World) -> None:
    world.poly.born["101"] = DAY + 6 * 3600
    with opened(world) as lake:
        p = lake.price_asof("will-1-happen", at(DAY + 3 * 3600))
        assert (p.price, p.known_at, p.status) == (None, None, "no_price")
        assert lake.price_asof("will-1-happen", at(DAY + 7 * 3600)).status == "ok"


def test_a_day_not_held_is_refused(lake: Lake) -> None:
    with pytest.raises(NotCovered, match=rf"on {TODAY} \(UTC\); held: .* to {YESTERDAY}"):
        lake.price_asof("will-1-happen", at(NOON))
    with pytest.raises(NotCovered, match="held: nothing"):
        lake.price_asof("will-3-happen", at(DAY))  # listed, but too little traded to be watched


# ---------- many prices ----------


def test_many_prices_come_back_in_the_order_asked_with_what_is_missing_empty(lake: Lake) -> None:
    found = lake.prices(["will-3-happen", "201", "will-1-happen"], at(DAY + 3600))
    assert [(p.token, p.price, p.status) for p in found] == [
        ("301", None, "not_covered"), ("201", Decimal("0.25"), "ok"), ("101", Decimal("0.25"), "ok"),
    ]
    assert [p.status for p in lake.prices(["will-1-happen"], at(NOON))] == ["not_covered"]


MOMENTS = [at(DAY + s) for s in (-90 * DAY_S, -40 * DAY_S + 7, 30, 34_170, 2 * DAY_S)]


def test_many_markets_at_many_times_agree_with_each_asked_alone(lake: Lake) -> None:
    refs = ["will-2-happen", "https://polymarket.com/event/event-1/will-1-happen", "0xc3"]
    found = lake.prices_at(refs, MOMENTS)
    assert found.columns == [
        "slug", "condition", "token", "asked_at", "price", "ts", "bucket_s", "known_at", "age_s", "status",
    ]
    alone = [lake.prices([ref], moment)[0] for ref in refs for moment in MOMENTS]
    named = {"101": ("will-1-happen", "0xc1"), "201": ("will-2-happen", "0xc2"), "301": ("will-3-happen", "0xc3")}
    assert found.fetchall() == [  # in the order asked, and with a row for what is not held
        (*named[str(p.token)], p.token, p.at, p.price, p.ts, p.bucket_s, p.known_at, p.age_s, p.status) for p in alone
    ]
    assert {p.status for p in alone} >= {"ok", "not_covered"} and len({p.bucket_s for p in alone}) > 2


def test_markets_can_be_what_find_gave_and_are_answered_once(lake: Lake) -> None:
    listed = lake.find("happen")
    by_name = lake.prices_at([str(m.slug) for m in listed], MOMENTS).fetchall()
    assert len(by_name) == 3 * len(MOMENTS)
    assert lake.prices_at(listed, MOMENTS).fetchall() == by_name
    assert lake.prices_at([*listed, "1001", "will-1-happen", lake.market("101")], [*MOMENTS, *MOMENTS]).fetchall() == by_name
    assert lake.prices_at("101", MOMENTS[2]).fetchall() == lake.prices_at(["101"], [MOMENTS[2]]).fetchall()
    assert lake.prices_at([], MOMENTS).fetchall() == lake.prices_at(listed, []).fetchall() == []


def test_paired_asks_for_each_market_only_at_its_own_time(lake: Lake) -> None:
    refs, times = ["will-2-happen", "will-1-happen", "will-2-happen"], [MOMENTS[3], MOMENTS[2], MOMENTS[1]]
    found = lake.prices_at(refs, times, paired=True).fetchall()
    assert [(slug, moment) for slug, _, _, moment, *_ in found] == [
        ("will-2-happen", MOMENTS[1]), ("will-2-happen", MOMENTS[3]), ("will-1-happen", MOMENTS[2]),
    ]
    assert set(found) < set(lake.prices_at(refs, times).fetchall())
    with pytest.raises(LakeError, match="a time for each market, not 2 for 3"):
        lake.prices_at(refs, times[:2], paired=True)


def test_paired_lists_of_different_lengths_are_refused_in_sql(lake: Lake) -> None:
    for macro in ("prices_at", "traded_before"):
        for names, moments in ((["101", "201"], MOMENTS[:1]), (["101"], MOMENTS[:2])):
            with pytest.raises(duckdb.Error, match="a time for each market"):
                lake.sql(f"FROM {macro}(?, ?, paired := true)", [names, moments]).fetchall()


def test_the_times_of_many_prices_must_name_their_zone(lake: Lake) -> None:
    (row,) = lake.prices_at(["will-1-happen"], [f"{YESTERDAY} 09:30 UTC"]).fetchall()
    assert row[3] == at(DAY + 9 * 3600 + 30 * 60)
    for naive in (f"{YESTERDAY} 09:30", datetime(2030, 3, 19, 9, 30)):
        with pytest.raises(TimeRefused, match="names no zone"):
            lake.prices_at(["will-1-happen"], [MOMENTS[0], naive])
        with pytest.raises(TimeRefused, match="names no zone"):
            lake.traded_before(["will-1-happen"], [MOMENTS[0], naive])


def test_max_age_makes_older_prices_stale_at_every_time(lake: Lake) -> None:
    def statuses(max_age: timedelta | float | None) -> list[str]:
        times = [at(DAY + 3600), at(DAY + 3600 + 45)]
        return [row[-1] for row in lake.prices_at("will-1-happen", times, max_age=max_age).fetchall()]

    assert statuses(None) == ["ok", "ok"]
    assert statuses(30) == statuses(timedelta(seconds=30)) == ["ok", "stale"]


def test_each_market_not_deployed_yet_has_its_own_empty_rows(world: World) -> None:
    waiting = [market(n, conditionId="", clobTokenIds=None) for n in (2, 3)]
    world.poly.open = [event(1, market(1)), event(2, *waiting)]
    with opened(world) as lake:
        refs, t, later = ["will-2-happen", "will-1-happen", "will-3-happen"], at(DAY + 3600), at(DAY + 7200)
        empty = (None,) * 5
        assert [r for r in lake.prices_at(refs, [t, later]).fetchall() if r[0] != "will-1-happen"] == [
            (slug, None, None, moment, *empty, "not_covered") for slug in (refs[0], refs[2]) for moment in (t, later)
        ]
        found = lake.prices_at(refs, [t, t, later], paired=True).fetchall()
        assert [(r[0], r[3]) for r in found] == [("will-2-happen", t), ("will-1-happen", t), ("will-3-happen", later)]
        assert lake.traded_before(["will-3-happen"], [t]).fetchall() == [("will-3-happen", None, None, t, *empty[:4])]


def test_a_token_the_catalog_does_not_list_is_known_by_its_prices(world: World) -> None:
    with opened(world) as lake:
        lake.con.execute("CREATE OR REPLACE VIEW markets_latest AS SELECT * FROM markets")  # silver holds no catalog yet
        assert lake.find("happen") == []
        (row,) = lake.prices_at("101", at(DAY + 3600)).fetchall()
        assert row[:5] == ("101", "0xc1", "101", at(DAY + 3600), Decimal("0.25"))
        assert lake.price_asof("101", at(DAY + 3600)).status == "ok"
        with pytest.raises(NotFound):
            lake.prices_at("102", at(DAY + 3600))


def test_a_market_not_deployed_yet_has_no_price_and_does_not_stop_the_others(world: World) -> None:
    world.poly.open = [event(1, market(1)), event(2, market(2, conditionId="", clobTokenIds=None))]
    with opened(world) as lake:
        found = lake.prices(["will-2-happen", "will-1-happen", "https://polymarket.com/event/event-2"], at(DAY + 3600))
        assert [(p.token, p.status) for p in found] == [(None, "not_covered"), ("101", "ok"), (None, "not_covered")]
        with pytest.raises(NotCovered, match="not deployed"):
            lake.price_asof("will-2-happen", at(DAY + 3600))
        with pytest.raises(NotFound):
            lake.prices(["will-1-happen", "will-9-happen"], at(DAY + 3600))


def test_sql_and_python_give_the_same_price(lake: Lake) -> None:
    t = at(DAY + 3600 + 20)
    (row,) = lake.sql("SELECT price_asof('101', ?)", [t]).fetchall()
    p = lake.price_asof("101", t)
    assert row[0] == {
        "price": p.price, "ts": p.ts, "bucket_s": p.bucket_s, "known_at": p.known_at, "age_s": p.age_s, "status": p.status,
    }
    table = lake.sql("SELECT token, status FROM prices_asof(['101', '301'], ?) ORDER BY token", [t]).fetchall()
    assert table == [("101", "ok"), ("301", "not_covered")]


# ---------- markets ----------


def test_a_market_is_named_by_slug_link_or_id(lake: Lake) -> None:
    for ref in (
        "will-1-happen", "https://polymarket.com/event/event-1/will-1-happen", "https://polymarket.com/market/will-1-happen",
        "1001", "101", "0xC1", "https://polymarket.com/event/event-2",  # an event with one market names it
    ):
        assert lake.market(ref).slug == ("will-3-happen" if "event-2" in ref else "will-1-happen"), ref
    with pytest.raises(Ambiguous, match="fits 2 markets in that event"):
        lake.market("event-1")
    with pytest.raises(Ambiguous, match="fits 3 markets"):
        lake.market("100")  # the start of every market id
    with pytest.raises(NotFound):
        lake.market("will-9-happen")


def test_an_exact_name_comes_before_another_markets_id_that_starts_with_it(world: World) -> None:
    world.poly.open = [event(1, market(1), market(11))]  # 0xc1 and 0xc11; token 101 and market id 1011
    with opened(world) as lake:
        for ref in ("0xc1", "0xC1", "101"):
            assert lake.price_asof(ref, at(DAY + 3600)).token == "101", ref
            assert [p.token for p in lake.prices([ref, "will-11-happen"], at(DAY + 3600))] == ["101", "1101"], ref
        with pytest.raises(Ambiguous, match="fits 2 markets"):
            lake.market("0xc")


def test_find_matches_every_word_and_puts_the_most_traded_first(world: World) -> None:
    world.poly.open = [
        event(1, market(1, question="Ceasefire in the north?", volume24hr=2000.0), market(2, question="Ceasefire in the south?")),
        event(2, market(3, question="An election?", volume24hr=5.0), tags=[{"slug": "politics"}]),
    ]
    with opened(world) as lake:
        assert [m.slug for m in lake.find("ceasefire")] == ["will-2-happen", "will-1-happen"]
        assert [m.slug for m in lake.find("CEASEFIRE north")] == ["will-1-happen"]
        assert [m.slug for m in lake.find(tag="politics")] == ["will-3-happen"]
        assert [m.slug for m in lake.find(limit=1)] == ["will-2-happen"]
        days = {m.slug: m.price_days for m in lake.find()}
        assert days["will-3-happen"] == 0 and days["will-1-happen"] > 0


def test_the_newest_listing_counts_before_silver_holds_its_day(world: World) -> None:
    with opened(world) as lake:
        # silver builds a catalog day only once it has ended: today's listing is read from bronze
        assert lake.sql("SELECT count(*) FROM markets").fetchall() == [(0,)]
        assert lake.market("will-1-happen").question == "Will 1 happen?"
    world.clock.now = midnight(day_of(NOON)) + DAY_S + 600
    world.poly.open = [event(1, market(1, question="Will 1 happen soon?"), market(2))]
    with opened(world) as lake:
        assert lake.sql("SELECT count(DISTINCT day) FROM markets").fetchall() == [(1,)]
        assert lake.market("will-1-happen").question == "Will 1 happen soon?"
        assert lake.market("will-3-happen").question == "Will 3 happen?"  # unlisted today, known from before


def test_a_markets_latest_row_is_its_newest_with_ties_to_the_first_listing_and_page(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    def still(seconds: float) -> None:
        """Time stands still during a pull, so all its pages have the same recv_ms."""

    def listed(n: int, says: str, **over: object) -> dict[str, object]:
        return market(n, question=says, volume24hr=5.0, **over)

    monkeypatch.setattr(world.clock, "sleep", still)
    world.poly.page = 1  # an event a page
    world.poly.open = [event(1, *(listed(n, "day 1") for n in (1, 2, 3, 4)))]
    world.pull()
    world.clock.now += DAY_S
    world.poly.open = [event(1, *(listed(n, "day 2") for n in (1, 2, 3)))]
    world.pull()
    world.clock.now += DAY_S
    world.poly.open = [
        event(1, listed(1, "day 3, open")),
        event(2, listed(2, "day 3, page 1"), listed(5, "day 3, no id", id=None)),  # names no market: left out
        event(3, listed(2, "day 3, page 2")),
    ]
    world.poly.closed = [event(4, listed(1, "day 3, closed", closed=True))]
    with opened(world) as lake:
        assert lake.sql("SELECT count(DISTINCT day) FROM markets").fetchall() == [(2,)]  # day 3 is read from bronze
        newest = lake.sql("SELECT market_id, question, kind, page FROM markets_latest ORDER BY market_id")
        assert newest.fetchall() == [
            ("1001", "day 3, closed", "closed", 0),  # catalog/closed/... sorts before catalog/open/...
            ("1002", "day 3, page 1", "open", 1),
            ("1003", "day 2", "open", 0),
            ("1004", "day 1", "open", 0),
        ]
        assert lake.sql("SELECT * FROM markets_latest").columns == lake.sql("SELECT * FROM markets").columns


def test_a_market_twice_on_a_page_is_shown_under_the_event_whose_id_sorts_first(world: World) -> None:
    world.poly.open = [event(n, market(1, volume24hr=5.0)) for n in (2, 1, 3)]
    with opened(world) as lake:
        assert lake.market("will-1-happen").row["event_id"] == "1"


def test_a_listing_that_cannot_be_read_is_skipped_and_named(
    world: World, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    world.pull()
    world.clock.now += DAY_S
    world.poly.open = [event(1, market(1, question="Unread?"), market(2, bestBid="0.12345678901"))]
    world.poly.closed = [event(2, market(3, question="Closed?", closed=True))]
    with opened(world) as lake:
        (why,) = lake.skipped
        assert why.startswith("catalog/open/geo/") and "cannot read bestBid" in why
        assert lake.price_asof("will-1-happen", at(DAY + 3600)).status == "ok"
        assert lake.market("will-1-happen").question == "Will 1 happen?"  # as listed the day before
        assert lake.market("will-3-happen").question == "Closed?"  # that day's other listing
    settings = tmp_path / "polymarket-lake.toml"
    settings.write_text(f'data_path = "{world.root.as_posix()}"\n', encoding="utf-8")
    assert cli.main(["find", "happen", "--config", str(settings)]) == cli.OK
    assert "cannot read bestBid" in capsys.readouterr().err

    world.clock.now += 2 * DAY_S  # silver can never build that day
    world.poly.open = [event(1, market(1, question="Read again?"), market(2))]
    with opened(world) as lake:
        assert len(lake.skipped) == 1
        assert lake.market("will-1-happen").question == "Read again?"


def test_show_says_what_is_held(lake: Lake) -> None:
    held = lake.show("will-1-happen")
    assert held.market.token == "101"
    assert list(held.market.row) == lake.sql("SELECT * FROM markets_latest").columns
    assert [run.bucket_s for run in held.coverage] == [43_200, 1800, 300, 60]
    assert held.coverage[-1].last == date.fromisoformat(YESTERDAY)
    assert held.newest is not None and held.newest.known_at == at(DAY + DAY_S)
    assert lake.show("will-3-happen").coverage == []


# ---------- the lake itself ----------


def test_an_empty_lake_can_be_read(tmp_path: Path) -> None:
    with connect(tmp_path / "nothing") as lake:
        for view in ("prices", "prices_1m", "markets", "coverage", "price_coverage", "markets_latest"):
            assert lake.sql(f"SELECT count(*) FROM {view}").fetchall() == [(0,)], view
        assert "price" in lake.sql("SELECT * FROM prices").columns
        with pytest.raises(NotFound):
            lake.market("anything")


def test_reading_writes_nothing(world: World) -> None:
    world.pull()
    silver.build(world.root, clock=world.clock)

    def files() -> dict[Path, tuple[int, int]]:
        return {p: (p.stat().st_size, p.stat().st_mtime_ns) for p in world.root.rglob("*")}

    before = files()
    with Lake(world.root) as lake:
        lake.find("happen")
        lake.show("will-1-happen")
        lake.prices(["will-1-happen", "will-2-happen"], at(DAY + 60))
        lake.sql("SELECT count(*) FROM prices").fetchall()
    assert files() == before


def test_reading_a_listing_from_bronze_leaves_nothing_of_silvers_on_the_connection(world: World) -> None:
    with opened(world) as lake:
        assert lake.sql("SELECT count(*) FROM listed").fetchall() != [(0,)]
        made = "SELECT DISTINCT function_name FROM duckdb_functions() WHERE NOT internal ORDER BY ALL"
        assert [name for (name,) in lake.sql(made).fetchall()] == [
            "asked_for", "price_asof", "prices_asof", "prices_at", "traded_before", "usd_of",
        ]
        assert lake.sql("SELECT table_name FROM duckdb_tables() WHERE NOT internal").fetchall() == [("listed",)]
        assert lake.sql("SELECT view_name FROM duckdb_views() WHERE temporary AND NOT internal").fetchall() == []


def test_everything_connect_refuses_is_a_lake_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="does not exist"):
        connect(settings=tmp_path / "none.toml")
    world = World(tmp_path / "lake")
    world.poly.open = [event(1, market(1))]
    world.pull()
    for sidecar in layout.start_dir(world.root, "catalog", TODAY).glob("part=*/part.json"):
        sidecar.write_text("{", encoding="utf-8")
    (world.root / "manifest" / "catalog.parquet").unlink()
    with pytest.raises(BronzeError, match="sidecars cannot be read"):
        connect(world.root)
    for error in (ConfigError, BronzeError, NotFound, Ambiguous, NotCovered, TimeRefused):
        assert issubclass(error, LakeError) and getattr(polymarket_lake, error.__name__) is error
    assert issubclass(ConfigError, ValueError) and issubclass(TimeRefused, ValueError)


# ---------- pmlake ----------


def test_sql_shows_every_column_and_digit(lake: Lake) -> None:
    report = commands.sql(lake, "SELECT 1 AS a, 2 AS a, 0.0012::DOUBLE AS x")
    assert report.payload == {"columns": ["a", "a", "x"], "rows": [(1, 2, 0.0012)]}
    assert [line.split() for line in report.lines] == [["a", "a", "x"], ["1", "2", "0.0012"]]
    report = commands.sql(lake, "SELECT INTERVAL 1 DAY, TIME '09:30', '00000000-0000-0000-0000-000000000001'::UUID")
    assert json.loads(json.dumps(report.payload, default=commands.jsonable))["rows"] == [
        ["1 day, 0:00:00", "09:30:00", "00000000-0000-0000-0000-000000000001"]
    ]
    for nothing in ("", "-- only a comment"):
        with pytest.raises(LakeError, match="empty"):
            commands.sql(lake, nothing)


def test_json_keeps_its_names(lake: Lake) -> None:
    """Programs read these: a field renamed or moved in answers.py must not change them unnoticed."""
    run = ["table_name", "bucket_s", "first", "last", "days", "points", "empty_days"]
    point = ["ts", "price", "bucket_s", "known_at"]
    (found, *_) = commands.find(lake, ["will-1"], tag=None, open_only=False, limit=None).payload["markets"]
    assert list(found) == [
        "slug", "question", "event_slug", "closed", "end_date", "volume_24h", "token", "condition", "market_id", "price_days",
    ]
    show, status = commands.show(lake, "will-1-happen").payload, commands.coverage(lake, "will-1-happen").payload
    assert list(show["market"]) == lake.sql("SELECT * FROM markets_latest").columns
    assert list(status["market"]) == ["slug", "question", "market_id", "condition", "token"]
    for payload in (show, status):
        assert list(payload) == ["market", "coverage", "newest", "fills", "unbalanced"]
        assert [list(r) for r in payload["coverage"]] == [run] * 4 and list(payload["newest"]) == point
    (price,) = commands.prices(lake, ["will-1-happen"], f"{YESTERDAY}T01:00Z", max_age=None).payload["prices"]
    assert list(price) == ["token", "at", "price", "ts", "bucket_s", "known_at", "age_s", "status", "ref"]
    assert commands.show(lake, "will-3-happen").payload["newest"] is None


def test_the_commands_answer_and_refuse(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("POLYMARKET_LAKE_PATH", raising=False)
    world.pull()
    silver.build(world.root, clock=world.clock)
    settings = tmp_path / "polymarket-lake.toml"
    settings.write_text(f'data_path = "{world.root.as_posix()}"\n', encoding="utf-8")

    def run(*argv: str) -> tuple[int, str, str]:
        code = cli.main([*argv, "--config", str(settings)])
        out = capsys.readouterr()
        return code, out.out, out.err

    stamp = f"{YESTERDAY}T01:00Z"
    code, out, _ = run("find", "happen")
    assert code == cli.OK and "will-1-happen" in out and "will-3-happen" in out
    code, out, _ = run("show", "will-1-happen")
    assert code == cli.OK and "prices are the chance of Yes" in out and "1m" in out
    code, out, _ = run("price", "will-1-happen", "--at", stamp, "--json")
    (p,) = json.loads(out)["prices"]
    assert code == cli.OK and (p["price"], p["status"], p["ref"]) == ("0.25", "ok", "will-1-happen")
    code, out, _ = run("price", "will-1-happen", "will-3-happen", "--at", stamp)
    assert code == cli.OK and "not_covered" in out
    code, out, _ = run("sql", "SELECT count(*) AS n FROM markets_latest", "--json")
    assert code == cli.OK and json.loads(out)["rows"] == [[3]]
    code, out, _ = run("status", "will-1-happen")
    assert code == cli.OK and "30m" in out and "newest 0.25" in out
    for argv, says in (
        (("price", "will-1-happen", "--at", f"{TODAY}T12:00Z"), "no prices are held"),
        (("price", "will-1-happen", "--at", f"{YESTERDAY} 01:00"), "names no zone"),
        (("show", "event-1"), "fits 2 markets"),
        (("sql", "SELECT nope"), "nope"),
    ):
        code, _, err = run(*argv)
        assert code == cli.REFUSED and says in err, argv


def test_times_name_their_zone() -> None:
    from polymarket_lake.times import instant

    assert instant("2026-11-29T14:30Z") == datetime(2026, 11, 29, 14, 30, tzinfo=UTC)
    assert instant("2026-11-29 09:30 America/New_York") == datetime(2026, 11, 29, 14, 30, tzinfo=UTC)
    assert instant("2026-07-01 09:30 America/New_York") == datetime(2026, 7, 1, 13, 30, tzinfo=UTC)
    assert instant("2026-11-01 01:30-04:00") == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    for text, says in (
        ("2026-11-29 09:30", "names no zone"),
        ("2026-11-29", "names no zone"),
        ("2026-11-01 01:30 America/New_York", "happens twice"),
        ("2026-03-08 02:30 America/New_York", "never happens"),
        ("2026-11-29 09:30 Mars/Base", "not a time zone"),
        ("2026-11-29 09:30+05:00 UTC", "both an offset and a zone"),
        ("soon", "not a time"),
    ):
        with pytest.raises(TimeRefused, match=says):
            instant(text)
