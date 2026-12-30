"""A paced HTTP client that retries what is worth retrying, and stops when it is told to slow down."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from email.utils import parsedate_to_datetime

import httpx

from polymarket_lake.source.pace import Pace, Paused
from polymarket_lake.times import Clock, to_ms

ATTEMPTS = 5
MAX_WAIT_S = 60.0
# Told to slow down (429), wait as long as asked, and at least this long: Polymarket counts over
# 10 seconds. After the last of them, stop.
PAUSES_S = (10.0, 30.0)
STOPPED_PAUSE_S = 300.0  # and keep every other pull waiting at least this long

Params = Sequence[tuple[str, str]]


class RequestFailed(Exception):
    def __init__(self, status: int | None, why: str) -> None:
        super().__init__(why)
        self.status = status
        self.why = why


class ToldToStop(RequestFailed):
    """Polymarket keeps asking for fewer requests: any other one would be refused too."""

    def __init__(self, until_s: float) -> None:
        at = datetime.fromtimestamp(until_s).astimezone()
        super().__init__(429, f"Polymarket asks for a pause; run the same command again after {at:%Y-%m-%d %H:%M %Z}")
        self.until_s = until_s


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
        log: Callable[[str], None] = lambda _: None,
    ) -> None:
        self._http = http if http is not None else httpx.Client(timeout=60)
        self._clock = clock
        self._sleep = sleep
        self._pace = Pace(clock=clock, sleep=sleep, log=log, patience_s=STOPPED_PAUSE_S)
        self.stats = Stats()

    def close(self) -> None:
        self._http.close()

    def check(self) -> None:
        """Raises ToldToStop if there is a pause too long to wait out."""
        try:
            self._pace.check()
        except Paused as e:
            raise ToldToStop(e.until_s) from e

    def get(self, url: str, params: Params) -> Answer:
        why, status = "", None
        attempt = refused = 0
        while True:
            try:
                self._pace.turn()
            except Paused as e:
                raise ToldToStop(e.until_s) from e
            wait = min(MAX_WAIT_S, 2.0**attempt)
            try:
                r = self._http.get(url, params=list(params))
            except httpx.TransportError as e:
                why, status = f"no answer from {httpx.URL(url).host} ({type(e).__name__}: {e})", None
                if isinstance(e, httpx.ConnectError):
                    why += "; is this computer online?"
            else:
                self.stats.requests += 1
                self.stats.wire_bytes += r.num_bytes_downloaded
                if r.status_code == 200:
                    try:
                        return Answer(to_ms(self._clock()), r.content.decode("utf-8"))
                    except UnicodeDecodeError as e:
                        raise RequestFailed(200, f"the body is not UTF-8: {e}") from e
                asked = _retry_after(r.headers.get("retry-after"), self._clock())
                if r.status_code == 429:
                    if refused == len(PAUSES_S):
                        raise ToldToStop(self._pace.pause(max(asked, STOPPED_PAUSE_S)))
                    self._pace.pause(max(asked, PAUSES_S[refused]))
                    refused += 1
                    self.stats.retries += 1
                    continue
                why, status = f"HTTP {r.status_code}: {r.text[:300]}", r.status_code
                if r.status_code < 500:
                    raise RequestFailed(status, why)
                wait = min(MAX_WAIT_S, max(wait, asked))
            attempt += 1
            if attempt == ATTEMPTS:
                raise RequestFailed(status, f"{why} (after {ATTEMPTS} attempts)")
            self.stats.retries += 1
            self._sleep(wait)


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
