"""Which prices and fills to ask for. Every closed UTC day a market has lived through is taken once,
its prices from the finest resolution Polymarket still promises to hold."""

from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from pathlib import Path

from polymarket_lake.config import Config, Watch
from polymarket_lake.source.catalog import Market
from polymarket_lake.store import followed, layout
from polymarket_lake.store.followed import Followed
from polymarket_lake.store.held import UNREADABLE, selected
from polymarket_lake.times import DAY_S, ONE_DAY, day_of, midnight
from polymarket_lake.units import (
    FILLS,
    FILLS_RETENTION_DAYS,
    FIRST_PRICES,
    FROM_A_DAY,
    ONCE,
    TIER_BY_STREAM,
    TIERS,
    Tier,
    Unit,
    price_unit,
)

SETTLE_S = 600  # wait after midnight UTC before taking the day that just ended
MARGIN_S = 3600  # a day this close to expiring may be gone before its request is sent
CLOSED_LOOKBACK_DAYS = 8


@dataclass
class Held:
    days: dict[str, set[date]] = field(default_factory=dict[str, set[date]])  # by token: whose prices are held
    fills: dict[str, set[date]] = field(default_factory=dict[str, set[date]])  # like `days`
    unreadable: set[tuple[str, str]] = field(default_factory=set[tuple[str, str]])  # bronze folders left out: stream, start
    # of `days` and of `fills`, the tokens nobody follows: they were asked for by day, or once
    loose_days: set[str] = field(default_factory=set[str])
    loose_fills: set[str] = field(default_factory=set[str])
    noted: Followed | None = field(default_factory=Followed)  # None: followed.json cannot be read


@dataclass(frozen=True, slots=True)
class Once:
    """A pull of just these markets, tags or days. Later pulls do not keep them up to date."""

    markets: tuple[str, ...] = ()  # or events, as the user names them
    tags: tuple[str, ...] = ()
    first: date | None = None
    last: date | None = None
    min_volume: float | None = None  # in shares, in all
    fills: bool = False

    def watches(self, cfg: Config) -> tuple[Watch, ...]:
        """Days alone are those days of what the settings watch."""
        if self.markets:
            return ()
        if self.tags:
            return (Watch("once", self.tags, True, self.min_volume or 0.0, self.fills, self.first, self.last, True),)
        return tuple(
            replace(
                w, first=self.first, last=self.last, once=True, fills=w.fills or self.fills,
                min_volume_24h=w.min_volume_24h if self.min_volume is None else self.min_volume,
            )
            for w in cfg.watches
        )


@dataclass(frozen=True, slots=True)
class Ask:
    """A market, and the days wanted of its life: from `first` or its start, to `last` or its end."""

    market: Market
    first: date | None = None
    last: date | None = None
    asked: str | None = None  # as in Unit

    @property
    def lived(self) -> bool:
        """Whether the market was open on any of these days."""
        m = self.market
        begun = self.last is None or m.created is None or m.created <= self.last
        ended = self.first is not None and m.closed and m.closed_on is not None and m.closed_on < self.first
        return begun and not ended

    def within(self, floor: date, newest: date) -> tuple[date, date]:
        """The part of these days that is wanted."""
        return max(floor, self.first or floor), min(newest, self.last or newest)


@dataclass(frozen=True, slots=True)
class Walk:
    """The days of one market whose fills are owed, as runs of consecutive days, newest first."""

    market: Market
    runs: tuple[tuple[date, date], ...]
    asked: str | None = None  # as in Unit


def floor_day(retention_days: int, now_s: float) -> date:
    """The first day whose whole span is still promised."""
    edge = now_s - retention_days * DAY_S + MARGIN_S
    day = day_of(edge)
    return day if midnight(day) >= edge else day + ONE_DAY


def promised_until(retention_days: int, start_s: int) -> int:
    """The last moment Polymarket promises to hold the whole of a window starting at `start_s`."""
    return start_s + retention_days * DAY_S


def last_day(now_s: float) -> date:
    return day_of(now_s - SETTLE_S) - ONE_DAY


def held(root: Path) -> Held:
    """A folder whose sidecars cannot be read is left out and named: it must not stop a pull of
    prices that will soon be gone."""
    out = Held()
    try:
        out.noted = followed.read(root)
    except UNREADABLE:
        out.noted = None
    noted = out.noted or Followed()
    prices, fills = set(noted.prices), set(noted.fills)  # the tokens followed
    for stream in (*(t.stream for t in TIERS), FILLS):
        days = out.fills if stream == FILLS else out.days
        for start in layout.starts(root, stream):
            try:
                found = selected(root, stream, start)
            except UNREADABLE:
                out.unreadable.add((stream, start))
                continue
            for s in found.values():
                assert s.unit.token is not None
                days.setdefault(s.unit.token, set()).update(s.unit.days())
                if s.unit.asked is None:
                    (fills if stream == FILLS else prices).add(s.unit.token)
    out.loose_days, out.loose_fills = out.days.keys() - prices, out.fills.keys() - fills
    return out


def watched(
    watches: Collection[Watch], by_tag: dict[str, dict[str, Market]], have: Held, now_s: float
) -> dict[str, Ask]:
    """The markets whose prices are to be held, by condition."""
    return _watched([w for w in watches if w.prices], by_tag, have, now_s, lambda a: wanted_units([a], have, now_s))


def watched_for_fills(
    watches: Collection[Watch], by_tag: dict[str, dict[str, Market]], have: Held, now_s: float, served_s: float
) -> dict[str, Ask]:
    return _watched([w for w in watches if w.fills], by_tag, have, now_s, lambda a: wanted_walks([a], have, served_s))


def _watched(
    watches: Collection[Watch], by_tag: dict[str, dict[str, Market]], have: Held, now_s: float,
    owed: Callable[[Ask], Collection[object]],
) -> dict[str, Ask]:
    out: dict[str, Ask] = {}
    # of several watches that want a market, the one that reaches furthest back decides
    for w in sorted(watches, key=lambda w: w.first or date.min):
        asked = ONCE if w.once else FROM_A_DAY if w.first is not None else None
        for m in (m for tag in w.tags for m in by_tag.get(tag, {}).values()):
            ask = Ask(m, w.first, w.last, asked)
            if m.condition not in out and _is_watched(ask, w, have, now_s, owed):
                out[m.condition] = ask
    return out


def _is_watched(ask: Ask, w: Watch, have: Held, now_s: float, owed: Callable[[Ask], Collection[object]]) -> bool:
    m = ask.market
    if w.first is not None:
        # closed on a day not known, a watch would ask for its next day for good
        endless = not w.once and m.closed and m.closed_on is None
        return ask.lived and not endless and m.volume >= w.min_volume_24h
    if w.once:
        return not m.closed and m.volume >= w.min_volume_24h
    # held for what this watch pulls: another watch on the same tag can have a lower threshold
    known = (w.prices and m.token in have.days and m.token not in have.loose_days) or (
        w.fills and m.token in have.fills and m.token not in have.loose_fills
    )
    if not m.closed:
        return known or m.volume_24h >= w.min_volume_24h
    if m.closed_on is None:
        return False
    # finished off for a few days after closing, and for as long as it is owed days:
    # a market that closed during a long gap between pulls still gets its last ones
    recently = m.closed_on >= day_of(now_s) - timedelta(days=CLOSED_LOOKBACK_DAYS)
    if recently and (known or m.volume_1w >= w.min_volume_24h):
        return True
    return known and bool(owed(ask))


def wanted_units(asks: Collection[Ask], have: Held, now_s: float) -> list[Unit]:
    """The finest prices first, and the oldest day first within them. The days a folder that cannot be
    read may hold are left out: asked for again, they would be held twice once it is repaired."""
    units: list[Unit] = []
    newest = last_day(now_s)
    unreadable = {stream for stream, _ in have.unreadable}
    for tier in TIERS:
        if tier.retention_days is None and unreadable & TIER_BY_STREAM.keys():
            break  # these can wait, and days held finer would look missing
        lost = {
            date.fromisoformat(start) + timedelta(days=n)
            for stream, start in have.unreadable if stream == tier.stream for n in range(tier.chunk_days)
        }
        floor = FIRST_PRICES if tier.retention_days is None else floor_day(tier.retention_days, now_s)
        found = [
            u for a in asks
            for u in _tier_units(tier, a, have.days.get(a.market.token, set()) | lost, *a.within(floor, newest))
        ]
        units.extend(sorted(found, key=lambda u: (u.start, u.token or "")))
        newest = floor - ONE_DAY
    return units


def wanted_walks(asks: Collection[Ask], have: Held, served_s: float) -> list[Walk]:
    """`served_s`: the instant up to which Polymarket's feed is complete. Fills do not expire for
    years, so a day it has not finished serving is left for the next pull, and so is everything while
    a folder of fills cannot be read."""
    if any(stream == FILLS for stream, _ in have.unreadable):
        return []
    floor, newest = floor_day(FILLS_RETENTION_DAYS, served_s), last_day(served_s)
    walks: list[Walk] = []
    for a in asks:
        m, (first, last) = a.market, a.within(floor, newest)
        runs = _missing(m, have.fills.get(m.token, set()), max(first, m.created or first), last)
        if runs:
            walks.append(Walk(m, tuple((run[0], run[-1]) for run in reversed(runs)), a.asked))
    return walks


def _tier_units(tier: Tier, ask: Ask, done: set[date], floor: date, newest: date) -> list[Unit]:
    m = ask.market
    # days before the market existed are asked for only beside days it lived
    return [
        price_unit(tier, m.token, m.condition, run[0], run[-1], ask.asked)
        for run in _missing(m, done, floor, newest, tier.chunk_days) if m.created is None or run[-1] >= m.created
    ]


def _missing(m: Market, done: set[date], floor: date, newest: date, chunk_days: int | None = None) -> list[list[date]]:
    """The days not held yet, as runs, oldest first, that stay inside one chunk of a fixed grid if
    chunk_days is given."""
    last = min(newest, m.closed_on) if m.closed and m.closed_on is not None else newest
    runs: list[list[date]] = []
    for n in range(floor.toordinal(), last.toordinal() + 1):
        day = date.fromordinal(n)
        if day in done:
            continue
        if runs and runs[-1][-1] == day - ONE_DAY and (chunk_days is None or n % chunk_days):
            runs[-1].append(day)
        else:
            runs.append([day])
    return runs
