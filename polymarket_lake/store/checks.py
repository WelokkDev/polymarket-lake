"""What a unit's payloads look like. A failed check never drops data: the unit is
stored as it came, marked not ok, and never counts as coverage.

Bump VERSION when a verdict can change; the next build then rechecks what is stored."""

from __future__ import annotations

import json
from collections.abc import Sequence

from polymarket_lake.units import CATALOG, TIER_BY_STREAM, Unit
from polymarket_lake.values import is_list, is_number, is_object, is_whole

VERSION = 2
MAX_TAIL = 2

Verdict = tuple[list[str], dict[str, object]]  # problems, facts
_Page = dict[str, object]


def check(unit: Unit, payloads: Sequence[str]) -> Verdict:
    problems: list[str] = []
    pages: list[_Page] = []
    for n, text in enumerate(payloads):
        try:
            page: object = json.loads(text)
        except ValueError:
            problems.append(f"page {n} is not JSON")
            continue
        if is_object(page):
            pages.append(page)
        else:
            problems.append(f"page {n} is not an object")
    if problems:
        return problems, {}
    return _catalog(pages) if unit.stream == CATALOG else _prices(unit, pages)


def _catalog(pages: list[_Page]) -> Verdict:
    problems: list[str] = []
    events = markets = 0
    for n, page in enumerate(pages):
        listing = page.get("events")
        if not is_list(listing):
            problems.append(f"page {n} has no events list")
            continue
        for e in listing:
            if not is_object(e) or not isinstance(e.get("id"), str):
                problems.append(f"page {n} holds an event without an id")
                break
            events += 1
            inner = e.get("markets")
            markets += len(inner) if is_list(inner) else 0
    return problems, {"events": events, "markets": markets}


def _prices(unit: Unit, pages: list[_Page]) -> Verdict:
    bucket = TIER_BY_STREAM[unit.stream].bucket_s
    assert unit.start_s is not None and unit.end_s is not None
    points = tail = 0
    first: int | None = None
    last: int | None = None
    before: int | None = None
    for n, page in enumerate(pages):
        data = page.get("data")
        if not is_list(data):
            return [f"page {n} has no data list"], {}
        for raw in data:
            point = _point(raw, bucket, unit.start_s, unit.end_s, before)
            if isinstance(point, str):
                return [f"page {n}: {point}"], {}
            before, resolution = point
            # resolution 0: the last tick, and once a market is settled its OUTCOME,
            # stamped inside windows from days before anyone knew it
            if resolution == 0:
                tail += 1
                continue
            if tail:
                return [f"page {n}: a resolution-0 point before the end"], {}
            first = before if first is None else first
            last = before
            points += 1
    problems = [f"{tail} resolution-0 points"] if tail > MAX_TAIL else []
    return problems, {"points": points, "first_s": first, "last_s": last, "tail": tail}


def _point(raw: object, bucket: int, start: int, end: int, before: int | None) -> tuple[int, object] | str:
    """Its timestamp and resolution, or what is wrong with it."""
    if not is_object(raw):
        return "a point is not an object"
    ts, price, resolution = raw.get("timestamp"), raw.get("price"), raw.get("resolution_seconds")
    if not is_whole(ts):
        return f"timestamp {ts!r} is not an integer"
    if not is_number(price) or not 0 <= price <= 1:
        return f"price {price!r} is not between 0 and 1"
    if resolution not in (0, bucket) or isinstance(resolution, bool):
        return f"resolution {resolution!r}, asked for {bucket}"
    if not start <= ts <= end:
        return f"timestamp {ts} is outside {start}-{end}"
    if before is not None and ts < before:
        return f"timestamp {ts} goes backwards"
    return ts, resolution
