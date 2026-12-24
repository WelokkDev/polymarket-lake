"""What a day of silver should hold, worked out again in Python from the same bronze, apart from
the SQL that made it: every price point, and for markets which ones each listing page holds and
their MARKET_FIELDS, not their other columns. A day whose silver differs is not stored."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from functools import lru_cache
from itertools import groupby
from typing import Any

from polymarket_lake.silver.inputs import Input
from polymarket_lake.silver.transform import Page
from polymarket_lake.store.files import combined, sha256_text
from polymarket_lake.times import DAY_S

PLACES = Decimal("1E-10")  # silver prices are DECIMAL(12, 10)

MarketKey = tuple[str, int, str | None, str | None]  # listing, page, event id, market id
MARKET_FIELDS = ("condition", "tokens", "token", "outcomes", "closed", "end_date", "closed_time")
MARKET_TIMES = ("end_date", "closed_time")  # compared as text, in UTC, as STAMP writes them
STAMP = "%Y-%m-%dT%H:%M:%S.%fZ"
Values = tuple[object, ...]  # one market's MARKET_FIELDS, lists as tuples
# If Gamma renamed one of these, the SQL and this file would both read nothing, and agree.
ALWAYS_SENT = ("conditionId", "closed", "outcomes")


@dataclass(frozen=True, slots=True)
class Stats:
    """One market's rows in a day. `sha256` is of its rows' fingerprint lines, joined by newlines
    in file order; a market with no rows has that of the empty text."""

    rows: int
    first_s: int | None
    last_s: int | None
    sha256: str


NONE = Stats(0, None, None, sha256_text(""))


@dataclass(frozen=True, slots=True)
class Window:
    """What silver should hold of one price window, worked out once for all the days it covers. Days
    are named by the midnight they start at."""

    token: str
    days: dict[int, Stats]  # a day without points is left out
    problems: dict[int, list[str]]


def inputs(pages: Sequence[Page], wanted: Sequence[Input]) -> list[str]:
    """How the bronze rows read differ from the versions selected."""
    got: dict[str, list[Page]] = {}
    for page in pages:
        got.setdefault(page.unit, []).append(page)
    problems: list[str] = []
    for i in wanted:
        rows = sorted(got.get(i.unit, []))
        if not rows:
            problems.append(f"{i.unit} part {i.part} was not read")
        elif combined(sha256_text(row.payload) for row in rows) != i.sha256:
            problems.append(f"{i.unit} part {i.part} differs from its recorded SHA-256")
        elif any(row.token != i.token for row in rows):
            problems.append(f"{i.unit} part {i.part} is not for the token the manifest names")
    return problems


def windows(pages: Sequence[Page], bucket_s: int) -> dict[str, Window]:
    """The windows in these rows, by unit. A unit's rows must be together."""
    return {unit: _window(unit, list(rows), bucket_s) for unit, rows in groupby(pages, key=lambda page: page.unit)}


def _window(unit: str, pages: list[Page], bucket_s: int) -> Window:
    found: dict[int, list[tuple[int, str]]] = {}
    problems: dict[int, list[str]] = {}
    for page in pages:
        for point in json.loads(page.payload, parse_float=str)["data"]:
            ts, resolution = point["timestamp"], point["resolution_seconds"]
            if resolution == 0:
                continue
            day, price = ts - ts % DAY_S, _stored(point["price"])
            if resolution != bucket_s:
                problems.setdefault(day, []).append(f"{unit}: a point of {resolution} s, asked for {bucket_s}")
            elif price is None:
                problems.setdefault(day, []).append(f"{unit}: price {point['price']} has more than 10 decimal places")
            else:
                found.setdefault(day, []).append((ts, price))
    for day, points in found.items():
        points.sort()
        if len({ts for ts, _ in points}) != len(points):
            problems.setdefault(day, []).append(f"{unit}: a timestamp appears more than once")
    return Window(str(pages[0].token), {day: _stats(points) for day, points in found.items()}, problems)


@lru_cache(maxsize=100_000)  # few prices are distinct
def _stored(sent: str | int) -> str | None:
    """A price as silver writes it, or None if that would round it."""
    price = Decimal(sent)
    rounded = price.quantize(PLACES)
    return format(rounded, "f") if rounded == price else None


def _stats(points: list[tuple[int, str]]) -> Stats:
    return Stats(len(points), points[0][0], points[-1][0], sha256_text("\n".join(f"{ts},{price}" for ts, price in points)))


def prices(covering: Iterable[Window], start_s: int) -> tuple[dict[str, Stats], list[str]]:
    """Each token's points in the UTC day that starts at start_s, from the windows covering it."""
    stats: dict[str, Stats] = {}
    problems: list[str] = []
    for window in covering:
        problems.extend(window.problems.get(start_s, []))
        found, other = window.days.get(start_s, NONE), stats.get(window.token, NONE)
        if found.rows and other.rows:
            problems.append(f"{window.token}: more than one window has points for the day")
        stats[window.token] = found if found.rows else other
    return stats, problems


def markets(pages: Sequence[Page]) -> tuple[dict[MarketKey, list[Values]], list[str]]:
    """Every market in these rows. A list, as a page could hold one twice."""
    found: dict[MarketKey, list[Values]] = {}
    problems: list[str] = []
    for unit, n, _, payload in pages:
        for event in json.loads(payload)["events"]:
            inner: list[dict[str, Any]] = event.get("markets") or []
            for market in inner:
                key = (unit, n, _text(event.get("id")), _text(market.get("id")))
                missing = [name for name in ALWAYS_SENT if name not in market]
                if missing:
                    problems.append(f"{unit} page {n}: market {key[3]} was sent without {', '.join(missing)}")
                tokens = _list(market.get("clobTokenIds"))
                found.setdefault(key, []).append((
                    market.get("conditionId") or None, tokens, tokens[0] if tokens else None,
                    _list(market.get("outcomes")), market.get("closed"),
                    _time(market.get("endDate")), _time(market.get("closedTime")),
                ))
    return found, problems


def differing(silver: Mapping[MarketKey, list[Values]], bronze: Mapping[MarketKey, list[Values]]) -> list[str]:
    """How a day's markets differ from those sent: in which there are or, if those agree, in their fields."""
    if {key: len(held) for key, held in silver.items()} != {key: len(sent) for key, sent in bronze.items()}:
        return ["the markets in silver differ from those in the listings"]
    problems: list[str] = []
    for key, sent in bronze.items():
        held = silver[key]
        if held == sent or Counter(held) == Counter(sent):
            continue
        listing, page, _, market = key
        for name, here, there in zip(MARKET_FIELDS, zip(*held, strict=True), zip(*sent, strict=True), strict=True):
            if here != there:
                problems.append(
                    f"{listing} page {page}: market {market} has {name} {', '.join(map(str, here))} in silver, "
                    f"{', '.join(map(str, there))} in bronze"
                )
    return problems


def _text(value: object) -> str | None:
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value)


def _list(sent: str | None) -> tuple[str | None, ...] | None:
    """A list Gamma sends as JSON text."""
    return None if sent is None else tuple(_text(value) for value in json.loads(sent))


def _time(sent: str | None) -> str | None:
    return None if sent is None else datetime.fromisoformat(sent).astimezone(UTC).strftime(STAMP)
