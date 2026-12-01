"""Which price windows to ask for. Every closed UTC day a market has lived through
is taken once, from the finest resolution Polymarket still promises to hold."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from polymarket_lake.config import Config
from polymarket_lake.source.catalog import Market
from polymarket_lake.store import layout
from polymarket_lake.store.held import selected
from polymarket_lake.times import DAY_S, ONE_DAY, day_of, midnight
from polymarket_lake.units import TIERS, Tier, Unit, price_unit

SETTLE_S = 600  # wait after midnight UTC before taking the day that just ended
MARGIN_S = 3600  # a day this close to expiring may be gone before its request is sent
CLOSED_LOOKBACK_DAYS = 8


@dataclass
class Held:
    days: dict[str, set[date]]
    tokens: set[str]


def floor_day(tier: Tier, now_s: float) -> date:
    """The first day whose whole span is still promised."""
    edge = now_s - tier.retention_days * DAY_S + MARGIN_S
    day = day_of(edge)
    return day if midnight(day) >= edge else day + ONE_DAY


def promised_until(tier: Tier, start_s: int) -> int:
    """The last moment Polymarket promises to hold the whole of a window starting at `start_s`."""
    return start_s + tier.retention_days * DAY_S


def last_day(now_s: float) -> date:
    return day_of(now_s - SETTLE_S) - ONE_DAY


def held(root: Path, now_s: float) -> Held:
    out = Held({}, set())
    oldest = (floor_day(TIERS[-1], now_s) - timedelta(days=TIERS[-1].chunk_days)).isoformat()
    for tier in TIERS:
        for start in layout.starts(root, tier.stream):
            if start < oldest:
                continue
            for s in selected(root, tier.stream, start).values():
                assert s.unit.token is not None
                out.tokens.add(s.unit.token)
                out.days.setdefault(s.unit.token, set()).update(s.unit.days())
    return out


def watched(cfg: Config, by_tag: dict[str, dict[str, Market]], have: Held, now_s: float) -> dict[str, Market]:
    return {
        m.condition: m
        for w in cfg.watches if w.prices
        for tag in w.tags
        for m in by_tag.get(tag, {}).values()
        if _is_watched(m, w.min_volume_24h, have, now_s)
    }


def _is_watched(m: Market, min_volume: float, have: Held, now_s: float) -> bool:
    known = m.token in have.tokens
    if not m.closed:
        return known or m.volume_24h >= min_volume
    if m.closed_on is None:
        return False
    # finished off for a few days after closing, and for as long as it is owed days:
    # a market that closed during a long gap between pulls still gets its last ones
    recently = m.closed_on >= day_of(now_s) - timedelta(days=CLOSED_LOOKBACK_DAYS)
    if recently and (known or m.volume_1w >= min_volume):
        return True
    return known and bool(wanted_units([m], have, now_s))


def wanted_units(markets: Collection[Market], have: Held, now_s: float) -> list[Unit]:
    """The finest prices first, and the oldest day first within them."""
    units: list[Unit] = []
    newest = last_day(now_s)
    for tier in TIERS:
        floor = floor_day(tier, now_s)
        found = [u for m in markets for u in _tier_units(tier, m, have.days.get(m.token, set()), floor, newest)]
        units.extend(sorted(found, key=lambda u: (u.start, u.token or "")))
        newest = floor - ONE_DAY
    return units


def _tier_units(tier: Tier, m: Market, done: set[date], floor: date, newest: date) -> list[Unit]:
    """The days not held yet, as runs that stay inside one chunk of the tier's fixed grid."""
    last = min(newest, m.closed_on) if m.closed and m.closed_on is not None else newest
    runs: list[list[date]] = []
    for n in range(floor.toordinal(), last.toordinal() + 1):
        day = date.fromordinal(n)
        if day in done:
            continue
        if runs and runs[-1][-1] == day - ONE_DAY and n % tier.chunk_days:
            runs[-1].append(day)
        else:
            runs.append([day])
    # days before the market existed are asked for only beside days it lived
    return [
        price_unit(tier, m.token, m.condition, run[0], run[-1])
        for run in runs if m.created is None or run[-1] >= m.created
    ]
