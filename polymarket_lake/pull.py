"""One pull: today's catalog, then every day of prices and fills not held yet. Either of all that the
settings watch, or once of the markets, tags or days in a command."""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Callable, Collection, Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, timedelta
from itertools import groupby

from polymarket_lake import plan
from polymarket_lake.config import TAG, Config
from polymarket_lake.errors import PullRefused
from polymarket_lake.query.refs import of_link
from polymarket_lake.source import catalog, routes, trades
from polymarket_lake.source.client import Client, RequestFailed, ToldToStop
from polymarket_lake.source.pace import REQUESTS_PER_SECOND
from polymarket_lake.store import followed, layout, manifest
from polymarket_lake.store.build import Built, build_all
from polymarket_lake.store.held import UNREADABLE, Stored, selected
from polymarket_lake.store.landing import LandingWriter
from polymarket_lake.times import ONE_DAY, Clock, day_of, utc
from polymarket_lake.units import (
    CATALOG,
    FILLS,
    FILLS_RETENTION_DAYS,
    ONCE,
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
_Listed = dict[str, dict[str, catalog.Market]]  # by tag, then by condition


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
        self, cfg: Config, client: Client, *, once: plan.Once | None = None,
        clock: Clock = time.time, log: Callable[[str], None] = lambda _: None,
    ) -> None:
        """`once`: pull just this, not what the settings watch."""
        if once is not None:
            _check(once, clock())
        self._watches = cfg.watches if once is None else once.watches(cfg)
        self._tags = tuple(dict.fromkeys(t for w in self._watches for t in w.tags))
        if not self._watches and (once is None or not once.markets):
            raise PullRefused(
                "nothing to watch: add a [watch.<name>] table to "
                f"{cfg.source or 'polymarket-lake.toml'} (see polymarket-lake.example.toml), or name a market or a --tag"
            )
        self._once = once
        self._root = cfg.root
        self._client = client
        self._clock = clock
        self._log = log
        self._unlisted: dict[str, str] = {}  # tags and events whose listing did not arrive, and why
        self._unreadable: set[str] = set()  # the days of catalog folders passed over
        self._failures = 0
        self._markets: set[str] = set()  # conditions, for prices or fills
        self.result = PullResult()

    def run(self, *, fresh_catalog: bool = False, repull_day: date | None = None) -> PullResult:
        if repull_day is not None and self._once is not None:
            raise PullRefused("a day is asked for again for all that the settings watch, not for some markets, tags or days")
        started = self._clock()
        self._build()
        try:
            if self._once is not None and self._once.markets:
                named = self._named(self._once, fresh_catalog)
                self._prices(lambda have, now: named, None)
                if self._once.fills:
                    self._fills(lambda have, now, served: named)
            else:
                self._catalog(fresh_catalog)
                self._build()
                listed = self._snapshots()
                self._prices(lambda have, now: plan.watched(self._watches, listed, have, now), repull_day)
                if repull_day is None and any(w.fills for w in self._watches):
                    self._fills(lambda have, now, served: plan.watched_for_fills(self._watches, listed, have, now, served))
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
        held_to = self._fills_held_to()
        since = {tag: self._ask_back_to(tag, now, held_to) for tag in self._tags}
        tags = [t for t in self._tags if fresh or not self._listed_on(today, t, since[t])]
        if not tags:
            self._log("catalog: today's snapshot is already held")
            return
        asked = ONCE if self._once is not None else None
        with self._landing(CATALOG) as writer:
            for tag in tags:
                closed = catalog_unit("closed", tag, now, since=since[tag], asked=asked)
                self._list(writer, tag, catalog_unit("open", tag, now, asked=asked), routes.open_events(tag))
                self._list(writer, tag, closed, routes.closed_events(tag, since[tag]))
                self._log(f"catalog: {tag}, and its markets closed since {since[tag]}")

    def _listings(self, kind: str, tag: str) -> Iterator[Stored]:
        """Those held, newest first. A folder that cannot be read is passed over and named, as in plan.held."""
        prefix = catalog_prefix(kind, tag)
        for start in reversed(layout.starts(self._root, CATALOG)):
            try:
                found = selected(self._root, CATALOG, start)
            except UNREADABLE:
                if start not in self._unreadable:
                    self._unreadable.add(start)
                    self.result.failed.append(
                        f"bronze/{CATALOG}/start={start} cannot be read (see verify); its listings are left out"
                    )
                continue
            yield from sorted((s for uid, s in found.items() if uid.startswith(prefix)), key=lambda s: -s.recv_ms)

    def _listed_on(self, day: str, tag: str, since: date) -> bool:
        opened = next(self._listings("open", tag), None)
        closed = next(self._listings("closed", tag), None)
        return (
            opened is not None and opened.unit.start == day
            and closed is not None and closed.unit.start == day and _reach(closed.unit) <= since
        )

    def _fills_held_to(self) -> date | None:
        """The last day of fills held, if a sync wants them. They can have to wait for weeks, and a market
        that closes meanwhile must still be listed after that to get its last ones."""
        if self._once is not None or not any(w.fills for w in self._watches):
            return None
        have = plan.held(self._root)
        return max((max(days) for token, days in have.fills.items() if token not in have.loose_fills), default=None)

    def _ask_back_to(self, tag: str, now: float, fills_held_to: date | None) -> date:
        """The day today's listing of closed markets has to go back to: a few days, or to the last
        sync if that is longer ago, so that syncs leave no gap between their listings; to the last day
        of fills held; and to the first day wanted, unless the listings of earlier syncs already do,
        with none between that cannot be read."""
        days = [day_of(now) - timedelta(days=plan.CLOSED_LOOKBACK_DAYS)]
        synced = [s for s in self._listings("closed", tag) if s.unit.asked is None]
        if synced:
            days.append(day_of(synced[0].recv_ms / 1000) - ONE_DAY)
        if fills_held_to is not None:
            days.append(fills_held_to)
        first, gap = self._first(tag), max(self._unreadable, default="")
        if first is not None and not any(_reach(s.unit) <= first and s.unit.start > gap for s in synced):
            days.append(first)
        return min(days)

    def _first(self, tag: str) -> date | None:
        return min((w.first for w in self._watches if w.first is not None and tag in w.tags), default=None)

    def _closed(self, tag: str) -> list[Stored]:
        """The newest listing of closed markets and, if it does not go back to the first day wanted,
        those before it up to the sync's that does. Empty if no listing does."""
        first, out = self._first(tag), list[Stored]()
        for s in self._listings("closed", tag):
            out.append(s)
            if first is None or (_reach(s.unit) <= first and (len(out) == 1 or s.unit.asked is None)):
                return out
        return []

    def _snapshots(self) -> _Listed:
        """A sync goes on without a tag it has no list for: the prices of the others will soon be gone."""
        out: _Listed = {}
        without: list[str] = []
        for tag in self._tags:
            try:
                out[tag] = self._snapshot(tag)
            except PullRefused as e:
                if self._once is not None:
                    raise
                without.append(str(e))
        if not out:
            raise PullRefused("; ".join(without))
        self.result.failed.extend(without)
        return out

    def _snapshot(self, tag: str) -> dict[str, catalog.Market]:
        closed, opened = self._closed(tag), next(self._listings("open", tag), None)
        if not closed or opened is None:
            raise self._no_listing(tag)
        found: dict[str, catalog.Market] = {}
        for stored in (*reversed(closed), opened):  # what is newer replaces what is older
            snap = catalog.parse(stored.payloads())
            found |= snap.markets
            if stored is opened or stored is closed[0]:
                self.result.skipped_markets += snap.skipped
        if not found:
            raise PullRefused(f"tag {tag!r} lists no markets; is it a Polymarket tag?")
        return found

    def _no_listing(self, name: str) -> PullRefused:
        why = self._unlisted.get(name, "what Polymarket sent cannot be read")
        return PullRefused(f"no list of the markets of {name!r}: {why}")

    # ---------- markets by name ----------

    def _named(self, once: plan.Once, fresh: bool) -> dict[str, plan.Ask]:
        """Look up each market or event, and store its event's listing, so that the lake can name it."""
        now = self._clock()
        today = day_of(now).isoformat()
        wanted = [(ref, *self._find(ref)) for ref in once.markets]
        named = {slug: {c for _, s, c in wanted if s == slug and c} for _, slug, _ in wanted}
        units = {
            slug: catalog_unit("event", slug, now, asked=ONCE) for slug, conditions in named.items()
            if fresh or not self._event_on(today, slug, conditions)
        }
        if units:
            with self._landing(CATALOG) as writer:
                for slug, unit in units.items():
                    self._list(writer, slug, unit, routes.event(slug))
                    self._log(f"catalog: {slug}")
            self._build()
        else:
            self._log("catalog: today's snapshot is already held")
        out: dict[str, plan.Ask] = {}
        for ref, slug, condition in wanted:
            stored = next(self._listings("event", slug), None)
            if stored is None or stored.unit != units.get(slug, stored.unit):
                raise self._no_listing(slug)
            markets = catalog.parse(stored.payloads()).markets
            asks = [
                plan.Ask(m, once.first, once.last, ONCE) for m in markets.values()
                if (condition is None or m.condition == condition) and m.volume >= (once.min_volume or 0.0)
            ]
            lived = {a.market.condition: a for a in asks if a.lived}
            if not lived:
                raise PullRefused(f"none of the markets of {ref!r} was open on those days and traded enough")
            out |= lived
        return out

    def _event_on(self, day: str, slug: str, conditions: set[str]) -> bool:
        """Whether that day's listing of the event is held, with these markets: one can be added later."""
        stored = next(self._listings("event", slug), None)
        return stored is not None and stored.unit.start == day and conditions <= catalog.parse(stored.payloads()).markets.keys()

    def _find(self, ref: str) -> tuple[str, str | None]:
        """The slug of the event `ref` names, or of its market's event, with that market's condition."""
        kind, name = of_link(ref) or (None, ref.strip())
        try:
            if kind != "event" and name:
                for closed in (False, True):
                    request = routes.market(name, closed=closed)
                    found = catalog.event_of(self._client.get(request.url, request.params).text)
                    if found is not None:
                        return found
            if kind != "market" and name:
                request = routes.event(name)
                if json.loads(self._client.get(request.url, request.params).text)["events"]:
                    return name, None
        except ToldToStop as e:
            raise _GaveUp(e.why) from e
        except (RequestFailed, ValueError, KeyError, TypeError) as e:
            raise PullRefused(f"could not look up {ref!r} on Polymarket: {e}") from e
        raise PullRefused(f"Polymarket has no market or event {ref!r}: give its slug, a polymarket.com link, or a whole id")

    # ---------- prices ----------

    def _prices(self, choose: Callable[[plan.Held, float], dict[str, plan.Ask]], repull_day: date | None) -> None:
        now = self._clock()
        have = plan.held(self._root)
        for stream, start in sorted(have.unreadable):
            self.result.failed.append(
                f"bronze/{stream}/start={start} cannot be read (see verify); the days it may hold wait until it is repaired"
            )
        if have.noted is None:
            self.result.failed.append(
                "followed.json cannot be read; markets only it names are dropped until they trade enough. Delete it to start a new one"
            )
        asks = choose(have, now).values()
        if repull_day is None:
            units = plan.wanted_units(asks, have, now)
        else:
            units = _again([a for a in asks if repull_day in have.days.get(a.market.token, set())], repull_day, now)
        self._count(asks)
        self.result.wanted = dict(Counter(u.stream for u in units))
        self._log(f"prices: {_markets(len(asks))}, {_outline(units)}")
        if self._once is None and have.noted is not None:
            complete = asks and repull_day is None and not self.result.failed and TIERS[0].stream not in self.result.wanted
            followed.add(
                self._root, have.noted, prices=_followed(asks) & have.loose_days,
                through=plan.last_day(now) if complete else None,
            )
        for tier in TIERS:
            batch = [u for u in units if u.stream == tier.stream]
            if batch:
                self._tier(tier, batch)

    def _count(self, asks: Collection[plan.Ask]) -> None:
        self._markets.update(a.market.condition for a in asks)
        self.result.markets = len(self._markets)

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

    def _fills(self, choose: Callable[[plan.Held, float, float], dict[str, plan.Ask]]) -> None:
        try:
            served = trades.served_until(self._client.get(routes.STATUS_URL, ()).text)
        except ToldToStop as e:
            raise _GaveUp(e.why) from e
        except (RequestFailed, ValueError) as e:
            self.result.failed.append(f"{FILLS}: Polymarket did not say how far its feed is complete ({e})")
            return
        now = self._clock()
        have = plan.held(self._root)
        asks = choose(have, now, served).values()
        walks = plan.wanted_walks(asks, have, served)
        if self._once is None and have.noted is not None:
            followed.add(self._root, have.noted, fills=_followed(asks) & have.loose_fills)
        self._count(asks)
        oldest = min((w.runs[-1][0] for w in walks), default=None)
        back = "" if oldest is None else f", reading back from now to {oldest}"
        self._log(
            f"fills: {_markets(len(asks))}, {len(walks)} with days to pull{back}; "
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
        try:
            self._client.check()  # clean keeps a file without answers for good: make none
        except ToldToStop as e:
            raise _GaveUp(e.why) from e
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

    def _list(self, writer: LandingWriter, name: str, listing: Unit, request: routes.Request) -> None:
        """Fetch a listing. `name`: its tag or event."""
        why = self._fetch(writer, listing, request)
        if why is not None:
            self._unlisted[name] = why

    def _fetch(
        self, writer: LandingWriter, unit: Unit, request: routes.Request, promised_until: int | None = None
    ) -> str | None:
        """Returns why it failed, if a request did.

        `promised_until`: an answer received later is kept in landing but the window is not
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
                    return None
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
            return e.why
        self._failures = 0
        writer.done(unit, page)
        return None

    def _expired(self, writer: LandingWriter, unit: Unit) -> None:
        writer.fail(unit, None, "answered after the promise ran out")
        self.result.expired.append(unit.id)

    def _failed(self, writer: LandingWriter, unit: Unit, e: RequestFailed) -> None:
        writer.fail(unit, e.status, e.why)
        self.result.failed.append(f"{unit.id}: {e.why}")
        if isinstance(e, ToldToStop):
            raise _GaveUp(e.why) from e
        self._failures += 1
        if self._failures >= GIVE_UP_AFTER:
            raise _GaveUp(f"{GIVE_UP_AFTER} requests in a row failed; last: {e.why}") from e


def _check(once: plan.Once, now: float) -> None:
    if once.markets and once.tags:
        raise PullRefused("give markets or tags, not both")
    for tag in once.tags:
        if not TAG.match(tag):
            raise PullRefused(f"{tag!r} is not a tag slug")
    if once.last is not None and once.first is None:
        raise PullRefused("an end needs a start: give --from too")
    for day in (once.first, once.last):
        if day is not None and day > plan.last_day(now):
            raise PullRefused(f"{day} (UTC) has not ended yet")
    if once.first is not None and once.last is not None and once.first > once.last:
        raise PullRefused(f"{once.first} is after {once.last}")


def _followed(asks: Collection[plan.Ask]) -> set[str]:
    """The tokens of those wanted from now on, and not from a day or once."""
    return {a.market.token for a in asks if a.asked is None}


def _reach(listing: Unit) -> date:
    """The day a listing of closed markets goes back to; those stored without one, at least this far."""
    if listing.since is not None:
        return date.fromisoformat(listing.since)
    return date.fromisoformat(listing.start) - timedelta(days=plan.CLOSED_LOOKBACK_DAYS)


def _markets(n: int) -> str:
    return f"{n:,} market{'' if n == 1 else 's'}"


def _outline(units: list[Unit]) -> str:
    """How many requests, how long they take if that is long, and which days come in what detail."""
    if not units:
        return "nothing missing"
    parts: list[str] = []
    for stream, found in groupby(units, key=lambda u: u.stream):
        batch = list(found)
        first, end = min(u.start for u in batch), max(u.end_s or 0 for u in batch)
        parts.append(f"{stream.removeprefix('prices_')} prices for {first} to {day_of(end) - ONE_DAY}")
    minutes = len(units) / REQUESTS_PER_SECOND / 60
    long = f" ({minutes:,.0f} min or more)" if minutes >= 1 else ""
    return f"{len(units):,} request{'' if len(units) == 1 else 's'}{long}: {', '.join(parts)}"


def _again(asks: list[plan.Ask], day: date, now: float) -> list[Unit]:
    minute = TIERS[0]
    if day > plan.last_day(now):
        raise PullRefused(f"{day} (UTC) has not ended yet")
    assert minute.retention_days is not None
    if day < plan.floor_day(minute.retention_days, now):
        raise PullRefused(f"Polymarket no longer promises 1-minute prices for {day}")
    return [price_unit(minute, a.market.token, a.market.condition, day, day, a.asked) for a in asks]
