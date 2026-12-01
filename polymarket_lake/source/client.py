"""A paced HTTP client that retries what is worth retrying."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from email.utils import parsedate_to_datetime

import httpx

from polymarket_lake.times import Clock, to_ms

REQUESTS_PER_SECOND = 5.0  # published limit for price history: 20 a second
ATTEMPTS = 5
MAX_WAIT_S = 60.0

Params = Sequence[tuple[str, str]]


class RequestFailed(Exception):
    def __init__(self, status: int | None, why: str) -> None:
        super().__init__(why)
        self.status = status
        self.why = why


@dataclass(frozen=True, slots=True)
class Answer:
    recv_ms: int
    text: str


@dataclass
class Stats:
    requests: int = 0
    wire_bytes: int = 0
    retries: int = 0


class Client:
    def __init__(
        self,
        http: httpx.Client | None = None,
        *,
        clock: Clock = time.time,
        sleep: Callable[[float], None] = time.sleep,
        rate: float = REQUESTS_PER_SECOND,
    ) -> None:
        self._http = http if http is not None else httpx.Client(timeout=60)
        self._clock = clock
        self._sleep = sleep
        self._gap = 1.0 / rate
        self._next = 0.0
        self.stats = Stats()

    def close(self) -> None:
        self._http.close()

    def _pace(self) -> None:
        now = self._clock()
        if now < self._next:
            self._sleep(self._next - now)
        self._next = max(now, self._next) + self._gap

    def get(self, url: str, params: Params) -> Answer:
        why, status = "no attempt made", None
        for attempt in range(ATTEMPTS):
            self._pace()
            wait = min(MAX_WAIT_S, 2.0**attempt)
            try:
                r = self._http.get(url, params=list(params))
            except httpx.TransportError as e:
                why, status = f"{type(e).__name__}: {e}", None
            else:
                self.stats.requests += 1
                self.stats.wire_bytes += r.num_bytes_downloaded
                if r.status_code == 200:
                    try:
                        return Answer(to_ms(self._clock()), r.content.decode("utf-8"))
                    except UnicodeDecodeError as e:
                        raise RequestFailed(200, f"the body is not UTF-8: {e}") from e
                why, status = f"HTTP {r.status_code}: {r.text[:300]}", r.status_code
                if r.status_code != 429 and r.status_code < 500:
                    raise RequestFailed(status, why)
                wait = min(MAX_WAIT_S, max(wait, _retry_after(r.headers.get("retry-after"), self._clock())))
            if attempt + 1 < ATTEMPTS:
                self.stats.retries += 1
                self._sleep(wait)
        raise RequestFailed(status, f"{why} (after {ATTEMPTS} attempts)")


def _retry_after(value: str | None, now: float) -> float:
    if not value:
        return 0.0
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        return max(0.0, parsedate_to_datetime(value).timestamp() - now)
    except ValueError:
        return 0.0
