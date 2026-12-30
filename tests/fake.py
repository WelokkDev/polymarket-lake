"""A made-up Polymarket: the routes a pull uses, answered from memory."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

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
        "closed": False, "createdAt": "2029-12-10T00:00:00Z", "volume24hr": 5000.0, "volume1wk": 9000.0,
    } | over


def event(n: int, *markets: dict[str, object], **over: object) -> dict[str, object]:
    return {"id": str(n), "slug": f"event-{n}", "title": f"Event {n} “quoted” \\ é 漢\t", "markets": list(markets)} | over


def trade(n: int, ts: int, *makers: str, tx: str | None = None, side: str = "BUY", price: str = "0.25") -> list[str]:
    """One transaction in market n, as its fills appear in the feed: a taker, then the makers whose
    sizes are given, each selling it the first outcome."""
    size = sum(Decimal(m) for m in makers)
    other = "SELL" if side == "BUY" else "BUY"
    return [
        f'{{"proxy_wallet":"0xw{i}","side":"{side if i == 0 else other}","token_id":"{n}01","condition_id":"0xc{n}",'
        f'"size":{s},"price":{price},"timestamp":{ts},"title":"Will {n} happen?","outcome":"Yes","outcome_index":0,'
        f'"name":"Ann \\"A\\" {i}","pseudonym":"Sly-Fox","bio":"\\"bio\\":\\"x\\", é","profile_image":"",'
        f'"profile_image_optimized":"","transaction_hash":"{tx or f"0xt{n}-{ts}"}"}}'
        for i, s in enumerate((str(size), *makers))
    ]


@dataclass
class FakePolymarket:
    clock: Clock
    open: list[dict[str, object]] = field(default_factory=lambda: list[dict[str, object]]())
    closed: list[dict[str, object]] = field(default_factory=lambda: list[dict[str, object]]())
    only_under: dict[str, str] = field(default_factory=lambda: dict[str, str]())  # event id -> its one tag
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
    fills: dict[str, list[str]] = field(default_factory=lambda: dict[str, list[str]]())  # condition -> newest first
    fills_per_page: int = 1000
    lag_s: int = 2
    behind_blocks: int = 1  # how far behind one contract's events are

    def client(self, *, log: Callable[[str], None] = lambda _: None) -> Client:
        http = httpx.Client(transport=httpx.MockTransport(self.handle))
        return Client(http, clock=self.clock, sleep=self.clock.sleep, log=log)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.die_after is not None and len(self.asked) >= self.die_after:
            raise SystemExit("killed")
        self.asked.append(request.url)
        q = request.url.params
        if request.url.path == "/events/keyset":
            return self._events(q)
        if request.url.path == "/markets/keyset":
            return self._markets(q)
        if request.url.path == "/v2/status":
            at = datetime.fromtimestamp(self.clock.now, UTC).isoformat()
            behind = {"source": "a_contract", "block": 1000 - self.behind_blocks, "behind_max": self.behind_blocks}
            return httpx.Response(200, json={"data": {
                "computed_at": at, "serving": {"lag_seconds": self.lag_s},
                "ingestion": {"cursors": 2, "most_lagged": behind if self.behind_blocks else None, "lagging": []},
            }})
        if request.url.path == "/v2/trades":
            return self.broken.get(q["condition"]) or self._trades(q)
        token = q["token_id"]
        if token in self.broken:
            return self.broken[token]
        return self._prices(q)

    def _events(self, q: httpx.QueryParams) -> httpx.Response:
        if "slug" in q:
            listing = [e for e in (*self.open, *self.closed) if e["slug"] == q["slug"]]
        else:
            listing = [
                e for e in (self.closed if q["closed"] == "true" else self.open)
                if self.only_under.get(str(e["id"]), q["tag_slug"]) == q["tag_slug"]
            ]
        at = int(q.get("after_cursor", "0"))
        more = at + self.page < len(listing)
        return httpx.Response(
            200, json={"events": listing[at : at + self.page], "next_cursor": str(at + self.page) if more else None}
        )

    def _markets(self, q: httpx.QueryParams) -> httpx.Response:
        """As the real one: a closed market is found only if closed ones are asked for."""
        name = {"id": "id", "slug": "slug", "condition_ids": "conditionId", "clob_token_ids": "clobTokenIds"}
        ((key, wanted),) = [(name[k], v) for k, v in q.multi_items() if k in name]
        found = [
            m | {"events": [{"slug": e["slug"]}]}
            for e in (*self.open, *self.closed) for m in cast(list[dict[str, object]], e["markets"])
            if wanted in (json.loads(str(m[key])) if key == "clobTokenIds" else [m[key]])
            and m["closed"] is (q["closed"] == "true")
        ]
        return httpx.Response(200, json={"markets": found})

    def _prices(self, q: httpx.QueryParams) -> httpx.Response:
        start, end, bucket = int(q["start"]), int(q["end"]), int(q["bucket_seconds"])
        keep = {60: 7, 300: 60, 1800: 90, 43_200: 10_000}[bucket] * DAY_S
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

    def _trades(self, q: httpx.QueryParams) -> httpx.Response:
        assert (q["taker_only"], q["filter_amount"]) == ("false", "0.000001")
        found = self.fills.get(q["condition"], []) if q["limit"] != "0" else []  # as the real one answers
        at, limit = int(q.get("cursor", "0")), min(self.fills_per_page, int(q["limit"]))
        more = at + limit < len(found)
        pagination = {"limit": limit, "offset": at, "has_more": more, "next_cursor": str(at + limit) if more else None}
        return httpx.Response(200, text=f'{{"data":[{",".join(found[at : at + limit])}],"pagination":{json.dumps(pagination)}}}')

    def prices_asked(self, bucket: int | None = None) -> list[httpx.URL]:
        return [
            u for u in self.asked
            if u.path.endswith("prices-history") and (bucket is None or u.params["bucket_seconds"] == str(bucket))
        ]
