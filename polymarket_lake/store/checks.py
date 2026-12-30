"""What a unit's payloads look like. A failed check never drops data: the unit is
stored as it came, marked not ok, and never counts as coverage.

Bump VERSION when a verdict can change; the next build then rechecks what is stored."""

from __future__ import annotations

import json
from collections.abc import Sequence
from decimal import Decimal

from polymarket_lake.units import CATALOG, FILLS, PERSONAL, TIER_BY_STREAM, Unit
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
            page: object = json.loads(text, parse_float=Decimal if unit.stream == FILLS else None)
        except ValueError:
            problems.append(f"page {n} is not JSON")
            continue
        if is_object(page):
            pages.append(page)
        else:
            problems.append(f"page {n} is not an object")
    if problems:
        return problems, {}
    if unit.stream == CATALOG:
        return _catalog(pages)
    return _fills(unit, pages) if unit.stream == FILLS else _prices(unit, pages)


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


def _fills(unit: Unit, pages: list[_Page]) -> Verdict:
    """Pages of the trade feed, newest first. The window is whole if nothing is missing between them
    (their offsets), above it (the top of the feed, or a fill from after it) or below it (the end of
    the feed, or a fill from before it)."""
    assert unit.start_s is not None and unit.end_s is not None
    inside: list[tuple[int, str, Decimal]] = []  # each fill's timestamp, transaction and size
    before: int | None = None
    top, more, expected = False, True, None
    for n, page in enumerate(pages):
        data, pagination = page.get("data"), page.get("pagination")
        if not is_list(data) or not is_object(pagination):
            return [f"page {n} has no data list or no pagination"], {}
        offset = pagination.get("offset")
        if not is_whole(offset) or (expected is not None and offset != expected):
            return [f"page {n} starts at fill {offset!r} of the feed, not {expected}"], {}
        expected, more = offset + len(data), pagination.get("has_more") is not False
        top = top or offset == 0
        for raw in data:
            fill = _fill(raw, unit.condition, before)
            if isinstance(fill, str):
                return [f"page {n}: {fill}"], {}
            before = fill[0]
            top = top or before >= unit.end_s
            if unit.start_s <= before < unit.end_s:
                if not top:
                    return ["fills may be missing at the end of the window"], {}
                inside.append(fill)
    if not top or (more and (before is None or before >= unit.start_s)):
        return ["the pages do not reach both ends of the window"], {}
    trades, unbalanced = _trades(inside)
    return [], {
        "fills": len(inside), "trades": trades, "unbalanced": unbalanced,
        "first_s": inside[-1][0] if inside else None, "last_s": inside[0][0] if inside else None,
    }


def _fill(raw: object, condition: str | None, before: int | None) -> tuple[int, str, Decimal] | str:
    """Its timestamp, transaction and size, or what is wrong with it."""
    if not is_object(raw):
        return "a fill is not an object"
    if any(name in raw for name in PERSONAL):
        return "a fill still has its wallet's profile"
    if raw.get("condition_id") != condition:
        return f"a fill in market {raw.get('condition_id')!r}"
    ts, tx, side, outcome = (raw.get(k) for k in ("timestamp", "transaction_hash", "side", "outcome_index"))
    price, size = _decimal(raw.get("price")), _decimal(raw.get("size"))
    if not is_whole(ts):
        return f"timestamp {ts!r} is not an integer"
    if not isinstance(tx, str) or not tx:
        return f"transaction {tx!r}"
    if side not in ("BUY", "SELL") or not is_whole(outcome):
        return f"side {side!r} of outcome {outcome!r}"
    if not all(isinstance(raw.get(k), str) and raw.get(k) for k in ("proxy_wallet", "token_id")):
        return "a fill without its wallet or token"
    if price is None or not 0 <= price <= 1:
        return f"price {raw.get('price')!r} is not between 0 and 1"
    if size is None or size <= 0:
        return f"size {raw.get('size')!r} is not above 0"
    if before is not None and ts > before:
        return f"timestamp {ts} is out of order"
    return ts, tx, size


def _trades(fills: list[tuple[int, str, Decimal]]) -> tuple[int, list[dict[str, object]]]:
    """How many transactions these are, and those that do not add up. A transaction is one taker
    order filled by one or more makers: the taker's fill comes first, and is as large as the others
    together. If it is not, a fill is missing or wrong, and which one cannot be told. The window is
    still good: silver marks that transaction's fills."""
    made: dict[str, int] = {}
    owed: dict[str, Decimal] = {}
    for ts, tx, size in fills:
        made.setdefault(tx, ts)
        owed[tx] = owed[tx] - size if tx in owed else size
    return len(owed), [{"tx": tx, "ts": made[tx]} for tx, left in owed.items() if left]


def _decimal(value: object) -> Decimal | None:
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    return Decimal(value) if is_whole(value) else None
