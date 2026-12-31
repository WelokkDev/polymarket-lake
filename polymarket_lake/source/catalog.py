"""Markets, read from Gamma's event listings."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import cast

from polymarket_lake.values import is_list, is_number

# Gamma writes dates as 2026-10-28T20:01:40.279893Z, "2026-10-28 20:01:40+00" and more
_STAMP = re.compile(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})")


@dataclass(frozen=True, slots=True)
class Market:
    condition: str
    token: str  # the first outcome's token, usually but not always Yes
    question: str
    closed: bool
    created: date | None
    closed_on: date | None
    volume_24h: float
    volume_1w: float
    volume: float = 0.0  # in all; every volume is in shares


@dataclass
class Snapshot:
    markets: dict[str, Market]
    skipped: int  # not deployed yet: no condition id or no pair of tokens


def parse_day(value: object) -> date | None:
    m = _STAMP.match(value) if isinstance(value, str) else None
    return date.fromisoformat(m.group(1)) if m else None


def parse_time(value: object) -> datetime | None:
    m = _STAMP.match(value) if isinstance(value, str) else None
    return datetime.fromisoformat(f"{m.group(1)}T{m.group(2)}").replace(tzinfo=UTC) if m else None


def closing_times(payload: str) -> list[datetime]:
    """When the events on a page closed. Empty if it cannot be read."""
    try:
        events = cast(list[dict[str, object]], json.loads(payload)["events"])
        return [t for e in events if (t := parse_time(e.get("closedTime"))) is not None]
    except (ValueError, KeyError, TypeError, AttributeError):
        return []


def parse(payloads: Iterable[str]) -> Snapshot:
    out = Snapshot({}, 0)
    for payload in payloads:
        page = cast(dict[str, list[dict[str, object]]], json.loads(payload))
        for event in page["events"]:
            for raw in cast(list[dict[str, object]], event.get("markets") or []):
                m = _market(raw)
                if m is None:
                    out.skipped += 1
                else:
                    out.markets[m.condition] = m
    return out


def event_of(payload: str) -> tuple[str, str] | None:
    """From an answer about one market: the slug of its event, and its condition. None if there is
    no such market."""
    page = cast(dict[str, list[dict[str, object]]], json.loads(payload))
    for raw in page["markets"]:
        events = cast(list[dict[str, object]], raw.get("events") or [])
        if events:
            return str(events[0]["slug"]), str(raw.get("conditionId") or "")
    return None


def _market(raw: dict[str, object]) -> Market | None:
    condition, ids = raw.get("conditionId"), raw.get("clobTokenIds")
    # Gamma sends an empty condition id until a market is deployed, and markets are keyed by it
    if not isinstance(condition, str) or not condition or not isinstance(ids, str):
        return None
    try:
        tokens: object = json.loads(ids)
    except ValueError:
        return None
    if not is_list(tokens) or len(tokens) != 2:
        return None
    return Market(
        condition, str(tokens[0]), str(raw.get("question") or ""), raw.get("closed") is True,
        parse_day(raw.get("createdAt")), parse_day(raw.get("closedTime")),
        _number(raw.get("volume24hr")), _number(raw.get("volume1wk")), _number(raw.get("volumeNum")),
    )


def _number(value: object) -> float:
    try:
        return float(value) if isinstance(value, str) or is_number(value) else 0.0
    except ValueError:
        return 0.0
