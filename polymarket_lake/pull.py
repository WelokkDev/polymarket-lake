"""One pull: today's catalog, then every day of prices and fills not held yet."""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Callable, Collection, Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, timedelta

from polymarket_lake import plan
from polymarket_lake.config import Config
from polymarket_lake.errors import PullRefused
from polymarket_lake.source import catalog, routes, trades
from polymarket_lake.source.client import Client, RequestFailed
from polymarket_lake.store import manifest
from polymarket_lake.store.build import Built, build_all
from polymarket_lake.store.held import Stored, newest
from polymarket_lake.store.landing import LandingWriter
from polymarket_lake.times import ONE_DAY, Clock, day_of, midnight, utc
from polymarket_lake.units import (
    CATALOG,
    FILLS,
    FILLS_RETENTION_DAYS,
    TIERS,
    Tier,
    Unit,
    catalog_prefix,
    catalog_unit,
    price_unit,
)
from polymarket_lake.walk import Cutter, Kept, Window

MAX_PAGES = 200
GIVE_UP_AFTER = 10  # failures in a row


class _GaveUp(Exception):
    pass


@dataclass
class PullResult:
    wanted: dict[str, int] = field(default_factory=dict[str, int])
    failed: list[str] = field(default_factory=list[str])
    expired: list[str] = field(default_factory=list[str])  # promise ran out before the answer was in
    markets: int = 0
    skipped_markets: int = 0
    stopped: str | None = None
    landing_bytes: dict[str, int] = field(default_factory=dict[str, int])
    built: list[Built] = field(default_factory=list[Built])
    seconds: float = 0.0


class Puller:
    def __init__(
        self, cfg: Config, client: Client, *, clock: Clock = time.time, log: Callable[[str], None] = lambda _: None
    ) -> None:
        if not cfg.watches:
            raise PullRefused(
                "nothing to watch: add a [watch.<name>] table to "
                f"{cfg.source or 'polymarket-lake.toml'} (see polymarket-lake.example.toml)"
            )
        self._cfg = cfg
        self._root = cfg.root
        self._client = client
        self._clock = clock
        self._log = log
        self._failures = 0
        self._watched: set[str] = set()  # conditions, for prices or fills
        self.result = PullResult()

    def run(self, *, fresh_catalog: bool = False, repull_day: date | None = None) -> PullResult:
        started = self._clock()
        self._build()
        try:
            self._catalog(fresh_catalog)
            self._build()
            listed = self._snapshots()
            self._prices(listed, repull_day)
            if repull_day is None and any(w.fills for w in self._cfg.watches):
                self._fills(listed)
        except _GaveUp as e:
            self.result.stopped = str(e)
        self._build()
        self.result.seconds = self._clock() - started
        return self.result

    def _build(self) -> None:
        self.result.built.extend(build_all(self._root, clock=self._clock))
        manifest.sync(self._root)

    # ---------- catalog ----------

    def _catalog(self, fresh: bool) -> None:
        now = self._clock()
        today = day_of(now).isoformat()
        tags = [
            t for t in self._cfg.tags
            if fresh or any(self._listing(kind, t, start=today) is None for kind in ("open", "closed"))
        ]
        if not tags:
            self._log("catalog: today's snapshot is already held")
            return
        held_to = self._fills_held_to()
        with self._landing(CATALOG) as writer:
            for tag in tags:
                before = self._listing("open", tag)
                back = timedelta(days=plan.CLOSED_LOOKBACK_DAYS)
                if before is not None:
                    back = max(back, timedelta(seconds=now - before.recv_ms / 1000) + ONE_DAY)
                if held_to is not None:
                    back = max(back, utc(now) - utc(midnight(held_to)))
                self._fetch(writer, catalog_unit("open", tag, now), routes.open_events(tag))
                self._fetch(writer, catalog_unit("closed", tag, now), routes.closed_events(tag, utc(now) - back))
                self._log(f"catalog: {tag}")

    def _fills_held_to(self) -> date | None:
        """The last day of fills held, if a watch wants them. They can have to wait for weeks, and a market
        that closes meanwhile must still be listed after that to get its last ones."""
        if not any(w.fills for w in self._cfg.watches):
            return None
        return max((max(days) for days in plan.held(self._root).fills.values()), default=None)

    def _listing(self, kind: str, tag: str, *, start: str | None = None) -> Stored | None:
        return newest(self._root, CATALOG, catalog_prefix(kind, tag), start=start)

    def _snapshots(self) -> dict[str, dict[str, catalog.Market]]:
        out: dict[str, dict[str, catalog.Market]] = {}
        for tag in self._cfg.tags:
            found: dict[str, catalog.Market] = {}
            for kind in ("closed", "open"):
                stored = self._listing(kind, tag)
                if stored is None:
                    raise PullRefused(f"no readable {kind} listing of {tag!r}; is it a Polymarket tag?")
                snap = catalog.parse(stored.payloads())
                self.result.skipped_markets += snap.skipped
                found |= snap.markets
            if not found:
                raise PullRefused(f"tag {tag!r} lists no markets; is it a Polymarket tag?")
            out[tag] = found
        return out

    # ---------- prices ----------

    def _prices(self, listed: dict[str, dict[str, catalog.Market]], repull_day: date | None) -> None:
        now = self._clock()
        have = plan.held(self._root)
        for stream, start in sorted(have.unreadable):
            self.result.failed.append(
                f"bronze/{stream}/start={start} cannot be read (see verify); the days it may hold wait until it is repaired"
            )
        markets = plan.watched(self._cfg, listed, have, now).values()
        if repull_day is None:
            units = plan.wanted_units(markets, have, now)
        else:
            units = _again([m for m in markets if repull_day in have.days.get(m.token, set())], repull_day, now)
        self._watch(markets)
        self.result.wanted = dict(Counter(u.stream for u in units))
        self._log(f"prices: {len(markets)} markets watched, {len(units)} windows to pull")
        for tier in TIERS:
            batch = [u for u in units if u.stream == tier.stream]
            if batch:
                self._tier(tier, batch)

    def _watch(self, markets: Collection[catalog.Market]) -> None:
        self._watched.update(m.condition for m in markets)
        self.result.markets = len(self._watched)

    def _tier(self, tier: Tier, batch: list[Unit]) -> None:
        with self._landing(tier.stream) as writer:
            for n, u in enumerate(batch, 1):
                assert u.start_s is not None
                until = None if tier.retention_days is None else plan.promised_until(tier.retention_days, u.start_s)
                if until is not None and self._clock() > until:
                    self.result.expired.append(u.id)
                else:
                    self._fetch(writer, u, routes.prices(u), until)
                if n % 100 == 0 or n == len(batch):
                    self._log(f"{tier.stream}: {n}/{len(batch)}")

    # ---------- fills ----------

    def _fills(self, listed: dict[str, dict[str, catalog.Market]]) -> None:
        try:
            served = trades.served_until(self._client.get(routes.STATUS_URL, ()).text)
        except (RequestFailed, ValueError) as e:
            self.result.failed.append(f"{FILLS}: Polymarket did not say how far its feed is complete ({e})")
            return
        now = self._clock()
        have = plan.held(self._root)
        markets = plan.watched_for_fills(self._cfg, listed, have, now, served).values()
        walks = plan.wanted_walks(markets, have, served)
        self._watch(markets)
        self._log(
            f"fills: {len(markets)} markets watched, {len(walks)} with days to pull; "
            f"Polymarket's feed is complete up to {utc(served):%Y-%m-%d %H:%M}Z"
        )
        if not walks:
            return
        self.result.wanted[FILLS] = len(walks)
        with self._landing(FILLS) as writer:
            for n, walk in enumerate(walks, 1):
                self._walk(writer, walk, now)
                if n % 25 == 0 or n == len(walks):
                    self._log(f"{FILLS}: {n}/{len(walks)}")

    def _walk(self, writer: LandingWriter, walk: plan.Walk, now: float) -> None:
        cutter = Cutter(walk)
        oldest, _ = walk.runs[-1]
        request = routes.trades(walk.market.condition, (day_of(now) - oldest).days)
        ask = request.params
        try:
            while not cutter.finished:
                answer = self._client.get(request.url, ask)
                try:
                    page = trades.read(answer.text)
                    then = request.following(answer.text)
                except (ValueError, KeyError) as e:
                    raise RequestFailed(200, f"an answer that cannot be read: {e}") from e
                for window in cutter.add(Kept(ask, answer.recv_ms, page)):
                    self._land(writer, request.url, window)
                if then == ask and not cutter.finished:
                    raise RequestFailed(200, "the feed does not move on")
                ask = then or ask
        except RequestFailed as e:
            unfinished = cutter.rest()
            self._write(writer, request.url, unfinished)
            self._failed(writer, unfinished.unit, e)
        else:
            self._failures = 0

    def _land(self, writer: LandingWriter, url: str, window: Window) -> None:
        self._write(writer, url, window)
        start_s = window.unit.start_s
        assert start_s is not None
        if window.pages[-1].recv_ms > plan.promised_until(FILLS_RETENTION_DAYS, start_s) * 1000:
            self._expired(writer, window.unit)
        else:
            writer.done(window.unit, len(window.pages))

    def _write(self, writer: LandingWriter, url: str, window: Window) -> None:
        writer.unit(window.unit)
        for n, kept in enumerate(window.pages):
            writer.resp(window.unit, n, url, kept.params, kept.recv_ms, kept.page.text)

    # ---------- requests ----------

    @contextmanager
    def _landing(self, stream: str) -> Generator[LandingWriter]:
        writer = LandingWriter(self._root, stream, clock=self._clock)
        reason = "interrupted"
        try:
            yield writer
            reason = "complete"
        except _GaveUp as e:
            reason = str(e)
            raise
        finally:
            writer.close(reason)
            size = writer.path.stat().st_size
            self.result.landing_bytes[stream] = self.result.landing_bytes.get(stream, 0) + size

    def _fetch(
        self, writer: LandingWriter, unit: Unit, request: routes.Request, promised_until: int | None = None
    ) -> None:
        """`promised_until`: an answer received later is kept in landing but the window is not
        finished. A plan outlives its margin when a pull runs long or the machine sleeps, and an
        empty answer from past the promise would otherwise count as a held day for good."""
        writer.unit(unit)
        page, ask = 0, request.params
        try:
            while True:
                answer = self._client.get(request.url, ask)
                writer.resp(unit, page, request.url, ask, answer.recv_ms, answer.text)
                if promised_until is not None and answer.recv_ms > promised_until * 1000:
                    self._expired(writer, unit)
                    return
                page += 1
                try:
                    then = request.following(answer.text)
                except (ValueError, KeyError, TypeError, AttributeError):
                    then = None  # unreadable: stored as it came, the build's checks mark it
                if then is None:
                    break
                if page >= MAX_PAGES:
                    raise RequestFailed(None, f"still more after {MAX_PAGES} pages")
                ask = then
        except RequestFailed as e:
            self._failed(writer, unit, e)
            return
        self._failures = 0
        writer.done(unit, page)

    def _expired(self, writer: LandingWriter, unit: Unit) -> None:
        writer.fail(unit, None, "answered after the promise ran out")
        self.result.expired.append(unit.id)

    def _failed(self, writer: LandingWriter, unit: Unit, e: RequestFailed) -> None:
        writer.fail(unit, e.status, e.why)
        self.result.failed.append(f"{unit.id}: {e.why}")
        self._failures += 1
        if self._failures >= GIVE_UP_AFTER:
            raise _GaveUp(f"{GIVE_UP_AFTER} requests in a row failed; last: {e.why}") from e


def _again(markets: list[catalog.Market], day: date, now: float) -> list[Unit]:
    minute = TIERS[0]
    if day > plan.last_day(now):
        raise PullRefused(f"{day} (UTC) has not ended yet")
    assert minute.retention_days is not None
    if day < plan.floor_day(minute.retention_days, now):
        raise PullRefused(f"Polymarket no longer promises 1-minute prices for {day}")
    return [price_unit(minute, m.token, m.condition, day, day) for m in markets]
