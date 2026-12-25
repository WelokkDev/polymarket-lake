"""A made-up Polymarket: the two routes a pull uses, answered from memory."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime

import httpx

from polymarket_lake.source.client import Client
from polymarket_lake.times import DAY_S

NOON = int(datetime(2030, 3, 20, 12, tzinfo=UTC).timestamp())
MIDNIGHT = NOON - 12 * 3600


class Clock:
    def __init__(self, now: float = NOON) -> None:
        self.now = float(now)

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def market(n: int, **over: object) -> dict[str, object]:
    return {
        "id": str(1000 + n), "slug": f"will-{n}-happen", "conditionId": f"0xc{n}", "clobTokenIds": json.dumps([f"{n}01", f"{n}02"]), "question": f"Will {n} happen?",
        "outcomes": '["Yes", "No"]',
        "closed": False, "createdAt": "2029-01-01T00:00:00Z", "volume24hr": 5000.0, "volume1wk": 9000.0,
    } | over


def event(n: int, *markets: dict[str, object], **over: object) -> dict[str, object]:
    return {"id": str(n), "slug": f"event-{n}", "title": f"Event {n} “quoted” \\ é 漢\t", "markets": list(markets)} | over


@dataclass
class FakePolymarket:
    clock: Clock
    open: list[dict[str, object]] = field(default_factory=lambda: list[dict[str, object]]())
    closed: list[dict[str, object]] = field(default_factory=lambda: list[dict[str, object]]())
    page: int = 100
    price: float = 0.25
    point_limit: int = 10_000
    broken: dict[str, httpx.Response] = field(default_factory=lambda: dict[str, httpx.Response]())
    asked: list[httpx.URL] = field(default_factory=lambda: list[httpx.URL]())
    die_after: int | None = None
    settled: dict[str, float] = field(default_factory=lambda: dict[str, float]())
    born: dict[str, int] = field(default_factory=lambda: dict[str, int]())  # token -> its first trade
    died: dict[str, int] = field(default_factory=lambda: dict[str, int]())  # token -> when it stopped trading
    skipped: set[int] = field(default_factory=lambda: set[int]())  # buckets Polymarket leaves out, for every token

    def client(self) -> Client:
        http = httpx.Client(transport=httpx.MockTransport(self.handle))
        return Client(http, clock=self.clock, sleep=self.clock.sleep)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.die_after is not None and len(self.asked) >= self.die_after:
            raise SystemExit("killed")
        self.asked.append(request.url)
        q = request.url.params
        if request.url.path == "/events/keyset":
            return self._events(q)
        token = q["token_id"]
        if token in self.broken:
            return self.broken[token]
        return self._prices(q)

    def _events(self, q: httpx.QueryParams) -> httpx.Response:
        listing = self.closed if q["closed"] == "true" else self.open
        at = int(q.get("after_cursor", "0"))
        more = at + self.page < len(listing)
        return httpx.Response(
            200, json={"events": listing[at : at + self.page], "next_cursor": str(at + self.page) if more else None}
        )

    def _prices(self, q: httpx.QueryParams) -> httpx.Response:
        start, end, bucket = int(q["start"]), int(q["end"]), int(q["bucket_seconds"])
        keep = {60: 7, 300: 60, 1800: 90}[bucket] * DAY_S
        first = max(self.clock.now - keep, self.born.get(q["token_id"], 0))
        last = self.died.get(q["token_id"], end)
        times = [t for t in range(start, min(end, last), bucket) if t >= first and t not in self.skipped]
        outcome = self.settled.get(q["token_id"])
        at = int(q.get("cursor", "0"))
        points = [{"timestamp": t, "price": self.price, "resolution_seconds": bucket} for t in times]
        points.append({"timestamp": end, "price": self.price, "resolution_seconds": 0})
        if outcome is not None:
            points.append({"timestamp": end, "price": outcome, "resolution_seconds": 0})
        limit = min(self.point_limit, int(q["limit"]))
        more = at + limit < len(points)
        return httpx.Response(
            200,
            json={
                "data": points[at : at + limit],
                "pagination": {"has_more": more, "next_cursor": str(at + limit) if more else None},
            },
        )

    def prices_asked(self, bucket: int | None = None) -> list[httpx.URL]:
        return [
            u for u in self.asked
            if u.path.endswith("prices-history") and (bucket is None or u.params["bucket_seconds"] == str(bucket))
        ]
