from __future__ import annotations

import gzip
import itertools
import json
import shutil
from collections.abc import Iterator
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import httpx
import pytest

from polymarket_lake import cli, plan, walk
from polymarket_lake.errors import NotCovered, TimeRefused
from polymarket_lake.query.answers import FillRun
from polymarket_lake.query.lake import Lake
from polymarket_lake.silver import build as silver
from polymarket_lake.silver import transform
from polymarket_lake.source import trades
from polymarket_lake.source.catalog import Market
from polymarket_lake.store import checks, held, layout, parts
from polymarket_lake.times import DAY_S, ONE_DAY, day_of, midnight, utc
from polymarket_lake.units import PERSONAL, Unit, fill_unit
from tests.fake import MIDNIGHT, NOON, event, market, trade
from tests.world import World, landing_payloads, used, watching_fills

TODAY = day_of(NOON)
BORN = TODAY - timedelta(days=5)  # the markets here are five days old


def at(days_ago: int, hour: float = 12) -> int:
    return MIDNIGHT - days_ago * DAY_S + int(hour * 3600)


def feed(*transactions: list[str]) -> list[str]:
    """A feed from transactions given oldest first."""
    return [fill for transaction in reversed(transactions) for fill in transaction]


def young(n: int, **over: object) -> dict[str, object]:
    return market(n, createdAt=f"{BORN}T01:00:00Z") | over


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    """Two markets watched for their fills alone. The first has a trade a day, and two on the last."""
    w = World(tmp_path / "lake")
    w.cfg = watching_fills(w.root, prices=False)
    w.poly.open = [event(1, young(1), young(2))]
    w.poly.fills["0xc1"] = feed(
        *(trade(1, at(d), "10", "2.5") for d in range(5, 0, -1)), trade(1, at(1, 13), "0.004"), trade(1, at(0, 1), "7"),
    )
    yield w
    assert parts.verify(w.root)[1] == []


def windows(world: World) -> dict[str, dict[str, object]]:
    """The fills windows readers use, with what their checks found, by market and start."""
    return {
        f"{s.unit.condition} {s.unit.start}": s.facts
        for start in layout.starts(world.root, "fills") for s in held.selected(world.root, "fills", start).values()
    }


def days_held(world: World, token: str = "101") -> list[int]:
    """How many days ago each day held was."""
    return sorted(((TODAY - d).days for d in plan.held(world.root).fills.get(token, set())), reverse=True)


# ---------- pulling ----------


def test_a_market_is_followed_back_to_its_first_day(world: World) -> None:
    r = world.pull()
    assert (r.failed, r.markets, r.wanted) == ([], 2, {"fills": 2})
    assert windows(world) == {
        f"0xc1 {BORN}": {"fills": 17, "trades": 6, "unbalanced": [], "first_s": at(5), "last_s": at(1, 13)},  # not today's
        f"0xc2 {BORN}": {"fills": 0, "trades": 0, "unbalanced": [], "first_s": None, "last_s": None},
    }
    assert days_held(world) == days_held(world, "201") == [5, 4, 3, 2, 1]


def test_a_second_pull_asks_for_nothing_and_the_next_night_for_one_day(world: World) -> None:
    world.pull()
    world.poly.asked.clear()
    assert world.pull().wanted == {}
    assert [u.path for u in world.poly.asked] == ["/v2/status"]
    world.clock.now += DAY_S
    world.poly.fills["0xc1"][:0] = trade(1, at(-1, 1), "3")
    world.poly.asked.clear()
    assert world.pull().wanted == {"fills": 2}
    asked = [u for u in world.poly.asked if u.path == "/v2/trades"]
    assert len(asked) == 2 and asked[0].params["limit"] == "100"
    assert windows(world)[f"0xc1 {TODAY}"]["fills"] == 2


@pytest.mark.parametrize("size", [1, 2, 3, 5])
def test_a_window_is_whole_whatever_the_page_size(world: World, size: int) -> None:
    world.poly.fills_per_page = size
    assert world.pull().failed == []
    assert windows(world)[f"0xc1 {BORN}"]["fills"] == 17


def test_a_long_history_is_cut_at_midnights(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(walk, "WINDOW_BYTES", 1)
    world.poly.fills_per_page = 2
    r = world.pull()
    assert r.failed == [] and all(not b.not_ok for b in r.built)
    of_first = [facts["fills"] for name, facts in windows(world).items() if name.startswith("0xc1")]
    assert len(of_first) > 2 and sum(int(str(n)) for n in of_first) == 17
    assert days_held(world) == [5, 4, 3, 2, 1]


def test_only_the_days_missing_are_stored(world: World) -> None:
    world.pull()
    for start in layout.starts(world.root, "fills"):
        have = plan.held(world.root)
        have.fills["101"] -= {TODAY - timedelta(days=4), TODAY - timedelta(days=2)}
        listed = Market("0xc1", "101", "?", False, BORN, None, 0.0, 0.0)
        [found] = plan.wanted_walks([plan.Ask(listed)], have, NOON)
        assert start == BORN.isoformat()
        assert found.runs == ((TODAY - timedelta(days=2),) * 2, (TODAY - timedelta(days=4),) * 2)
        cutter = walk.Cutter(found)
        [text] = [p for u, _, p in landing_payloads(world.root) if u.startswith("fills/0xc1")]
        done = cutter.add(walk.Kept((), 0, trades.read(text)))
        assert cutter.finished and [w.unit.start for w in done] == [r[0].isoformat() for r in found.runs]


def test_a_day_the_feed_has_not_finished_waits(world: World) -> None:
    world.poly.lag_s = 13 * 3600  # complete up to 23:00 yesterday
    world.pull()
    assert days_held(world) == [5, 4, 3, 2]
    world.poly.lag_s = 60
    world.poly.behind_blocks = 20_000  # the feed is fresh, but one contract's trades are hours behind
    world.pull()
    assert days_held(world) == [5, 4, 3, 2]
    world.poly.behind_blocks = 0
    world.pull()
    assert days_held(world) == [5, 4, 3, 2, 1]


def test_a_market_that_closes_while_fills_wait_still_gets_its_last_ones(world: World) -> None:
    def closed(n: int, days_ago: float, **over: object) -> dict[str, object]:
        stamp = f"{utc(world.clock.now - days_ago * DAY_S):%Y-%m-%dT%H:%M:%SZ}"
        return event(n, young(n, closed=True, closedTime=stamp, **over), closedTime=stamp)

    world.pull()
    world.poly.fills["0xc1"][:0] = trade(1, at(-1, 11), "3")
    world.poly.open = [event(2, young(2))]
    world.poly.page = 1  # a listing stops at the first page that goes back far enough
    world.clock.now += 5 * DAY_S
    world.poly.lag_s = 6 * DAY_S
    world.poly.closed = [closed(1, 4)]
    world.pull()
    assert days_held(world) == [5, 4, 3, 2, 1]
    world.clock.now += 7 * DAY_S
    world.poly.lag_s = 2
    world.poly.closed = [closed(8, 1, volume1wk=0.0), closed(9, 10, volume1wk=0.0), closed(1, 11)]
    world.pull()
    assert days_held(world) == [5, 4, 3, 2, 1, 0, -1]


def test_no_fills_are_taken_when_the_feeds_freshness_is_unknown(world: World) -> None:
    answers = world.poly.handle

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/status":
            return httpx.Response(200, json={"data": {"computed_at": "2030-03-20T12:00:00Z", "serving": {"lag_seconds": None}, "ingestion": {"cursors": 0}}})
        return answers(request)

    world.poly.handle = handle  # type: ignore[method-assign]
    r = world.pull()
    assert len(r.failed) == 1 and "how far its feed is complete" in r.failed[0]
    assert layout.starts(world.root, "fills") == []


def test_a_walk_that_fails_keeps_the_windows_it_finished(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(walk, "WINDOW_BYTES", 1)
    world.poly.fills_per_page = 2
    answers = world.poly.handle

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("cursor") == "12":
            return httpx.Response(400, text="no")
        return answers(request)

    world.poly.handle = handle  # type: ignore[method-assign]
    r = world.pull()
    assert len(r.failed) == 1 and [len(b.incomplete) for b in r.built if b.incomplete] == [1]
    some = days_held(world)
    assert some and some != [5, 4, 3, 2, 1]
    world.poly.handle = answers  # type: ignore[method-assign]
    assert world.pull().failed == []
    assert days_held(world) == [5, 4, 3, 2, 1]
    assert sum(int(str(f["fills"])) for f in windows(world).values()) == 17


def test_a_killed_pull_is_finished_by_the_next(world: World) -> None:
    world.poly.fills_per_page = 2
    world.poly.die_after = 7  # two listings, the freshness, and part of the first walk
    with pytest.raises(SystemExit):
        world.pull()
    world.poly.die_after = None
    r = world.pull()
    assert r.failed == [] and windows(world)[f"0xc1 {BORN}"]["fills"] == 17


def test_a_slow_clock_does_not_make_a_day_look_empty(world: World) -> None:
    world.pull()
    world.poly.fills["0xc1"][:0] = trade(1, at(0, 20), "500")
    world.clock.now = MIDNIGHT + DAY_S - 120  # 23:58 here, and 00:13 the next day at Polymarket
    world.poly.lag_s, world.poly.behind_blocks = -900, 0
    world.pull()
    assert windows(world)[f"0xc1 {TODAY}"]["fills"] == 4


def test_a_cursor_repeated_on_the_last_page_needed_does_no_harm(world: World) -> None:
    world.poly.fills["0xc1"] += trade(1, at(9), "1")  # from before the market's first day
    world.poly.fills_per_page = 17
    answers = world.poly.handle

    def handle(request: httpx.Request) -> httpx.Response:
        answer = answers(request)
        if request.url.path != "/v2/trades" or request.url.params.get("cursor") != "17":
            return answer
        sent = json.loads(answer.text)
        return httpx.Response(200, json=sent | {"pagination": sent["pagination"] | {"has_more": True, "next_cursor": "17"}})

    world.poly.handle = handle  # type: ignore[method-assign]
    assert world.pull().failed == []
    assert windows(world)[f"0xc1 {BORN}"]["fills"] == 17


# ---------- what is written ----------


def test_personal_fields_never_reach_the_disk_and_nothing_else_changes(world: World) -> None:
    world.pull()
    stored = [p for u, _, p in landing_payloads(world.root) if u.startswith("fills/0xc1")]
    assert stored
    sent = json.loads(f"[{','.join(world.poly.fills['0xc1'])}]")
    kept = [fill for p in stored for fill in json.loads(p)["data"]]
    assert kept == [{k: v for k, v in fill.items() if k not in PERSONAL} for fill in sent]
    everything = b"".join(gzip.decompress(f.read_bytes()) for f in layout.landing_files(world.root))
    assert not any(secret.encode() in everything for secret in ("Sly-Fox", "Ann ", '"bio'))


def page(*rows: str, more: bool = False, offset: int = 0) -> str:
    return f'{{"data":[{",".join(rows)}],"pagination":{{"has_more":{json.dumps(more)},"offset":{offset}}}}}'


@pytest.mark.parametrize(
    ("row", "left"),
    [
        ('{"name":"a","size":1.50,"timestamp":5}', '{"size":1.50,"timestamp":5}'),
        ('{"size":1.50,"timestamp":5,"bio":"x, \\"name\\":\\"y\\""}', '{"size":1.50,"timestamp":5}'),
        ('{"size":1.50, "name" : null, "bio":"\\\\", "timestamp":5}', '{"size":1.50, "timestamp":5}'),
        ('{"title":"\\"name\\":\\"kept\\",","timestamp":5}', '{"title":"\\"name\\":\\"kept\\",","timestamp":5}'),
    ],
)
def test_personal_fields_are_cut_out_of_the_text_as_sent(row: str, left: str) -> None:
    assert trades.read(page(row)).text == page(left)


@pytest.mark.parametrize("row", ['{"name":{"first":"a"},"timestamp":5}', '{"timestamp":5,"bio":["a"]}', '{"timestamp":5,"bio":7}'])
def test_an_answer_that_cannot_be_cleared_is_not_stored(world: World, row: str) -> None:
    with pytest.raises(ValueError, match="could not be taken out"):
        trades.read(page(row))
    world.poly.broken["0xc1"] = httpx.Response(200, text=page(row))
    r = world.pull()
    assert len(r.failed) == 1 and "0xc1" in r.failed[0]
    assert not any(row in p for _, _, p in landing_payloads(world.root))
    assert list(windows(world)) == [f"0xc2 {BORN}"]


# ---------- checking ----------


def test_a_trade_that_does_not_add_up_is_kept_named_and_marked(world: World) -> None:
    del world.poly.fills["0xc1"][-1]  # the first trade loses a maker
    bad = f"0xt1-{at(5)}"
    r = world.pull()
    assert [b.not_ok for b in r.built if b.not_ok] == []
    assert [t for b in r.built for t in b.unbalanced] == [f"{bad} on {BORN} in 0xc1"]
    assert windows(world)[f"0xc1 {BORN}"]["unbalanced"] == [{"tx": bad, "ts": at(5)}]
    assert world.pull().wanted == {}  # the day is held: not asked for again
    with built(world) as lake:
        assert lake.sql("SELECT DISTINCT tx, count(*) FROM fills WHERE NOT balanced GROUP BY tx").fetchall() == [(bad, 2)]
        assert lake.sql("SELECT count(*), count(*) FILTER (WHERE balanced) FROM trades").fetchall() == [(6, 5)]
        asked = [utc(at(5, 18)), utc(at(3, 18))]
        found = lake.sql("SELECT unbalanced, shares FROM traded_before(['0xc1'], [?, ?]) ORDER BY asked_at", asked)
        assert found.fetchall()[1] == (0, Decimal("12.5"))
        assert lake.sql("SELECT unbalanced FROM traded_before(['0xc1'], [?])", [utc(at(4, 6))]).fetchall() == [(1,)]
        assert [f.balanced for f in lake.fills("will-1-happen", utc(at(5)), utc(at(3)), makers=True)] == [False] * 2 + [True] * 3
        assert lake.show("will-1-happen").unbalanced == [BORN]


def test_the_commands_name_a_trade_that_does_not_add_up(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    del world.poly.fills["0xc1"][-1]
    monkeypatch.delenv("POLYMARKET_LAKE_PATH", raising=False)
    monkeypatch.setattr(cli, "_clock", world.clock)
    monkeypatch.setattr(cli, "Client", world.poly.client)
    settings = tmp_path / "polymarket-lake.toml"
    watch = '[watch.g]\ntags = ["geo"]\nprices = false\nfills = true\n'
    settings.write_text(f'data_path = "{world.root.as_posix()}"\n{watch}', encoding="utf-8")

    def said(*command: str) -> str:
        assert cli.main([*command, "--config", str(settings)]) == cli.OK
        return capsys.readouterr().out

    assert f"0xt1-{at(5)} on {BORN} in 0xc1" in said("pull")
    assert "0xt1" not in said("pull")  # said once, when it was found
    assert "1 trade(s) that do not add up" in said("status")
    assert f"1 trade does not add up, and may be wrong: {BORN}" in said("status", "will-1-happen")
    day = said("fills", "will-1-happen", "--day", str(BORN))
    assert "1 trade does not add up, and may be wrong; counted in these totals" in day and "adds up" in day
    assert "add" not in said("fills", "will-1-happen", "--day", str(BORN + ONE_DAY))
    assert "all match" in said("verify")


ONE = fill_unit("101", "0xc1", at(3, 0), at(1, 0))  # two days


def verdict(*pages: tuple[int, list[str], bool], unit: Unit = ONE) -> str:
    """The problem found in these pages, given as offset, fills and whether more follow."""
    texts = [trades.read(page(*fills, more=more, offset=offset)).text for offset, fills, more in pages]
    problems, _ = checks.check(unit, texts)
    return "; ".join(problems)


def test_a_window_must_prove_that_nothing_is_missing() -> None:
    after, late, early, before = (trade(1, at(d), "1") for d in (0, 2, 3, 4))
    assert verdict((0, after + late, True), (4, early + before, True)) == ""
    assert verdict((40, after + late, True), (44, early + before, True)) == ""  # a fill from after it
    assert verdict((0, late, True), (2, early, False)) == ""  # the ends of the feed
    assert verdict((0, [], False)) == ""
    assert "end of the window" in verdict((40, late, True), (42, early + before, True))
    assert "both ends" in verdict((0, late, True), (2, early, True))
    assert "both ends" in verdict((0, after, True))
    assert "starts at fill 5" in verdict((0, after + late, True), (5, early + before, True))


def test_a_malformed_fill_fails_its_window() -> None:
    whole = trade(1, at(2), "1", "2")
    assert verdict((0, whole, False)) == ""

    def changed(old: str, new: str) -> str:
        assert old in whole[1]
        return verdict((0, [whole[0], whole[1].replace(old, new, 1), whole[2]], False))

    assert "in market" in changed('"0xc1"', '"0xc9"')
    assert "is not between 0 and 1" in changed('"price":0.25', '"price":1.25')
    assert "is not above 0" in changed('"size":1', '"size":0')
    assert "side" in changed('"SELL"', '"sell"')
    assert "without its wallet or token" in changed('"0xw1"', '""')
    assert "out of order" in changed(str(at(2)), str(at(2) + 1))
    assert "not an integer" in changed(str(at(2)), f'"{at(2)}"')


def test_which_trades_add_up() -> None:
    def unbalanced(*fills: str) -> list[str]:
        problems, facts = checks.check(ONE, [trades.read(page(*fills)).text])
        assert problems == []
        return [str(t["tx"]) for t in facts["unbalanced"]]  # type: ignore[attr-defined]

    a, b = trade(1, at(2), "1", "2", tx="a"), trade(1, at(2), "1", tx="b")
    assert unbalanced(*a, *b) == []
    assert unbalanced(*a[:2], *b) == unbalanced(*a[1:], *b) == ["a"]  # a maker is missing, or the taker
    assert unbalanced(*a, b[0]) == ["b"]
    assert unbalanced(a[0], a[1].replace('"size":1', '"size":1.000001'), a[2]) == ["a"]
    assert unbalanced(*a, *b, *a) == ["a"]  # sent twice


def test_a_profile_left_in_a_fill_fails_its_window() -> None:
    kept = page(*trade(1, at(2), "1"))
    assert "profile" in "; ".join(checks.check(ONE, [kept])[0])


# ---------- silver ----------


def built(world: World) -> Lake:
    world.pull()
    assert not any(r.failed for r in silver.build(world.root, clock=world.clock))
    return Lake(world.root)


def test_fills_are_typed_and_numbered_oldest_first(world: World) -> None:
    world.poly.fills_per_page = 2
    with built(world) as lake:
        found = lake.sql(
            "SELECT seq, position, role, side, size, price, wallet, ts, available_ms, token, outcome_index FROM fills "
            "WHERE day = ? AND condition = '0xc1' ORDER BY seq",
            [TODAY - ONE_DAY],
        ).fetchall()
        noon, one = at(1), at(1, 13)
        price = Decimal("0.25")
        assert found == [
            (1, 3, "maker", "SELL", Decimal("2.5"), price, "0xw2", noon, noon * 1000, "101", 0),
            (2, 2, "maker", "SELL", Decimal(10), price, "0xw1", noon, noon * 1000, "101", 0),
            (3, 1, "taker", "BUY", Decimal("12.5"), price, "0xw0", noon, noon * 1000, "101", 0),
            (4, 2, "maker", "SELL", Decimal("0.004"), price, "0xw1", one, one * 1000, "101", 0),
            (5, 1, "taker", "BUY", Decimal("0.004"), price, "0xw0", one, one * 1000, "101", 0),
        ]
        assert lake.sql("SELECT rows FROM coverage WHERE market = '0xc2' AND table_name = 'fills'").fetchall() == [(0,)] * 5


def test_fills_that_look_the_same_are_all_kept(world: World) -> None:
    twins = trade(1, at(2), "5", "5", "5")
    twins[1:] = [twins[1]] * 3
    world.poly.fills["0xc1"] = twins
    with built(world) as lake:
        assert lake.sql("SELECT count(*), sum(size) FROM fills WHERE role = 'maker'").fetchall() == [(3, Decimal(15))]


def test_fills_that_differ_from_bronze_are_not_stored(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    real = transform.text

    def newest_first(name: str) -> str:
        return real(name).replace("page DESC, n DESC", "page, n")

    monkeypatch.setattr(transform, "text", newest_first)
    world.pull()
    [r] = [r for r in silver.build(world.root, clock=world.clock) if r.table == "fills"]
    assert len(r.failed) == 5 and not r.built


def test_a_cut_history_gives_the_same_silver(world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    query = "SELECT * EXCLUDE (unit, recv_ms) FROM fills ORDER BY ALL"
    with built(world) as lake:
        whole = lake.sql(query).fetchall()
    other = World(tmp_path / "other")
    other.cfg, other.poly.open, other.poly.fills = watching_fills(other.root, prices=False), world.poly.open, world.poly.fills
    other.poly.fills_per_page = 3
    monkeypatch.setattr(walk, "WINDOW_BYTES", 1)
    with built(other) as lake:
        assert len(used(other.root, "fills")) > len(used(world.root, "fills"))
        assert lake.sql(query).fetchall() == whole


# ---------- reading ----------


def test_trades_count_each_trade_once(world: World) -> None:
    no = [f.replace('"outcome_index":0', '"outcome_index":1').replace('"token_id":"101"', '"token_id":"102"') for f in trade(1, at(2, 14), "4")]
    split = world.poly.fills["0xc1"].index(trade(1, at(2), "10", "2.5")[0])
    world.poly.fills["0xc1"][split:split] = no
    with built(world) as lake:
        found = lake.sql("SELECT outcome_index, chance, size, usd FROM trades WHERE day = ? ORDER BY seq", [day_of(at(2))]).fetchall()
        assert found == [
            (0, Decimal("0.25"), Decimal("12.5"), Decimal("3.125")), (1, Decimal("0.75"), Decimal(4), Decimal(1)),
        ]


def test_what_was_traded_before_a_moment_is_its_24_hours_or_nothing(world: World) -> None:
    with built(world) as lake:
        def traded(condition: str, moment: float) -> tuple[object, ...]:
            query = "SELECT shares, usd FROM traded_before([?], [?::TIMESTAMPTZ])"
            return lake.sql(query, [condition, utc(moment)]).fetchall()[0]

        # neither the trade half an hour too early, nor the one half an hour from now
        assert traded("0xc1", at(1, 12.5)) == (Decimal("12.5"), Decimal("3.125"))
        assert traded("0xc1", at(1)) == (Decimal("12.5"), Decimal("3.125"))  # the one 24 hours ago, not the one now
        assert traded("0xc2", at(1, 12.5)) == (0, 0)
        assert traded("0xc1", at(5, 6)) == traded("0xc1", at(0, 6)) == (None, None)  # a day of it is not held


def test_what_was_traded_in_any_number_of_hours_adds_up_or_is_missing(world: World) -> None:
    del world.poly.fills["0xc1"][-1]  # the first trade loses a maker
    with built(world) as lake:
        trades = lake.fills("will-1-happen", utc(at(5, 0)), utc(at(0, 0)))
        held, end = utc(at(5, 0)), utc(at(0, 0))
        times = [utc(at(d, h)) for d in (5, 4, 3, 1, 0) for h in (0, 12, 12.5, 23)]
        seen: set[str] = set()
        for hours in (0.5, 6, 24, 36, 72, 120):
            found = lake.traded_before(["will-1-happen", "will-2-happen"], times, hours=hours)
            assert found.columns == ["slug", "condition", "token", "asked_at", "trades", "shares", "usd", "unbalanced"]
            rows = found.fetchall()
            assert [(r[0], r[3]) for r in rows] == list(itertools.product(("will-1-happen", "will-2-happen"), sorted(times)))
            for slug, _, _, t, *sums in rows:
                start = t - timedelta(hours=hours)
                inside = [f for f in trades if start <= f.at < t] if slug == "will-1-happen" else []
                if start < held or t > end:
                    assert sums == [None] * 4, (slug, t, hours)
                    seen.add("not held")
                else:
                    assert sums == [
                        len(inside), sum(f.size for f in inside), sum(f.usd for f in inside), sum(not f.balanced for f in inside),
                    ], (slug, t, hours)
                    seen.add("some" if inside else "none")
        assert seen == {"not held", "some", "none"}


def test_a_day_missing_inside_the_hours_makes_them_missing(world: World) -> None:
    built(world).close()
    shutil.rmtree(layout.silver_table_dir(world.root, "fills") / f"day={TODAY - timedelta(days=3)}")
    with Lake(world.root) as lake:
        def shares(moment: int, hours: float) -> object:
            return lake.traded_before("will-1-happen", utc(moment), hours=hours).fetchall()[0][5]

        assert shares(at(1), 48) is None and shares(at(1), 72) is None  # its ends are held, but not its middle
        assert shares(at(1, 0), 24) == Decimal("12.5")
        assert shares(at(2, 0), 0.5) is None and shares(at(3, 0), 24) == Decimal("12.5")  # midnight ends the day before


def test_hours_that_mean_nothing_are_refused(world: World) -> None:
    with built(world) as lake:
        for hours in (0, -1, float("nan"), float("inf")):
            with pytest.raises(TimeRefused, match="above 0"):
                lake.traded_before("will-1-happen", utc(at(1)), hours=hours)
        for hours in (0, -1, -48, None):
            for moment in (at(1), at(1, 0)):  # at midnight, the hours could touch no day at all
                with pytest.raises(duckdb.Error, match="above 0"):
                    lake.sql("FROM traded_before(['0xc1'], [?], hours := ?)", [utc(moment), hours]).fetchall()


def test_prices_and_trades_join_into_one_table(world: World) -> None:
    world.cfg = watching_fills(world.root)
    world.poly.open.append(event(2, young(3, conditionId="", clobTokenIds=None)))  # not deployed yet
    with built(world) as lake:
        markets, times = lake.find("happen"), [utc(at(2, 18)), utc(at(1, 18))]
        prices, day, week = lake.prices_at(markets, times), lake.traded_before(markets, times), lake.traded_before(markets, times, hours=48)
        ids = "slug, condition, token, asked_at"
        both = prices.join(day, ids, how="left").project("slug, asked_at, price, status, shares")
        price = Decimal("0.25")
        assert sorted(both.fetchall()) == [
            ("will-1-happen", times[0], price, "ok", Decimal("12.5")), ("will-1-happen", times[1], price, "ok", Decimal("12.504")),
            ("will-2-happen", times[0], price, "ok", 0), ("will-2-happen", times[1], price, "ok", 0),
            ("will-3-happen", times[0], None, "not_covered", None), ("will-3-happen", times[1], None, "not_covered", None),
        ]
        assert len(day.set_alias("day").join(week.set_alias("week"), ids).fetchall()) == 4
        own = lake.traded_before(["will-2-happen", "will-1-happen"], times, paired=True).fetchall()
        assert [(r[0], r[3], r[5]) for r in own] == [("will-2-happen", times[0], 0), ("will-1-happen", times[1], Decimal("12.504"))]


def test_a_large_trade_is_worth_its_exact_price(world: World) -> None:
    world.poly.fills["0xc1"] = trade(1, at(2), "98765432.123456", price="0.0123456789")
    worth = Decimal("98765432.123456") * Decimal("0.0123456789")
    with built(world) as lake:
        assert lake.sql("SELECT usd FROM trades").fetchall() == [(worth,)]
        assert [f.usd for f in lake.fills("will-1-happen", utc(at(2)), utc(at(1)))] == [worth]
        day_after = lake.sql("SELECT usd FROM traded_before(['0xc1'], [?::TIMESTAMPTZ])", [utc(at(2, 18))])
        assert day_after.fetchall() == [(worth,)]


def test_fills_come_back_oldest_first_and_only_if_every_day_is_held(world: World) -> None:
    with built(world) as lake:
        day = utc(at(1, 0))
        first, last = lake.fills("will-1-happen", day, day + ONE_DAY)
        assert (first.at, first.role, first.side, first.outcome) == (utc(at(1)), "taker", "BUY", "Yes")
        assert (first.size, first.usd, last.size) == (Decimal("12.5"), Decimal("3.125"), Decimal("0.004"))
        both = lake.fills("will-1-happen", utc(at(1)), utc(at(1) + 1), makers=True)
        assert [(f.position, f.size) for f in both] == [(1, Decimal("12.5")), (2, Decimal(10)), (3, Decimal("2.5"))]
        assert lake.fills("will-2-happen", day, day + ONE_DAY) == []
        assert lake.fill_coverage("0xc1") == [FillRun(BORN, TODAY - ONE_DAY, 5, 17)]
        assert lake.show("will-1-happen").fills == lake.fill_coverage("0xc1")
        with pytest.raises(NotCovered, match=f"held: {BORN} to"):
            lake.fills("will-1-happen", day, utc(NOON))
        with pytest.raises(TimeRefused, match="is not after"):
            lake.fills("will-1-happen", day, day)


def test_the_fills_command(world: World, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    built(world).close()
    monkeypatch.setenv("POLYMARKET_LAKE_PATH", str(world.root))
    asked = ["fills", "will-1-happen", "--day", str(TODAY - ONE_DAY)]
    assert cli.main([*asked, "--limit", "1"]) == cli.OK
    out = capsys.readouterr().out
    assert "2 trades, 13 shares for $3" in out and "1 more; see --limit" in out
    assert cli.main([*asked, "--makers", "--json"]) == cli.OK
    payload = json.loads(capsys.readouterr().out)
    assert (payload["trades"], payload["shares"], len(payload["fills"])) == (2, "12.504", 5)
    assert list(payload) == ["day", "trades", "shares", "usd", "unbalanced", "fills"]
    assert list(payload["fills"][0]) == [
        "at", "tx", "position", "role", "side", "outcome", "price", "size", "usd", "wallet", "balanced",
    ]
    assert cli.main(["fills", "will-1-happen", "--day", str(TODAY)]) == cli.REFUSED
    assert cli.main(["status", "will-1-happen"]) == cli.OK
    assert "17 fills" in capsys.readouterr().out


# ---------- planning ----------


def test_fills_are_wanted_from_the_first_day_still_kept_to_the_last() -> None:
    def runs(have: set[date], **over: object) -> tuple[tuple[date, date], ...]:
        base: dict[str, object] = {"closed": False, "created": BORN, "closed_on": None}
        m = Market(condition="c", token="1", question="?", volume_24h=0.0, volume_1w=0.0, **(base | over))  # type: ignore[arg-type]
        found = plan.wanted_walks([plan.Ask(m)], plan.Held({}, {"1": have}), NOON)
        return found[0].runs if found else ()

    last = TODAY - ONE_DAY
    assert runs(set()) == ((BORN, last),)
    assert runs({last}) == ((BORN, last - ONE_DAY),)
    assert runs({BORN, last}) == ((BORN + ONE_DAY, last - ONE_DAY),)
    assert runs(set(), closed=True, closed_on=BORN) == ((BORN, BORN),)
    [(oldest, _)] = runs(set(), created=date(2020, 1, 1))
    assert midnight(oldest) >= NOON - 3 * 365 * DAY_S
