"""One pull: today's catalog, then every day of prices and fills not held yet. Either of all that the
settings watch, or once of the markets, tags or days in a command."""

from __future__ import annotations

import json
import shutil
import time
from collections import Counter
from collections.abc import Callable, Collection, Generator, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from itertools import groupby

from polymarket_lake import estimate, plan
from polymarket_lake.config import TAG, Config
from polymarket_lake.errors import PullRefused
from polymarket_lake.estimate import Estimate, count
from polymarket_lake.query.refs import of_link
from polymarket_lake.report import size
from polymarket_lake.source import catalog, routes, trades
from polymarket_lake.source.client import Client, Params, RequestFailed, ToldToStop
from polymarket_lake.store import followed, layout, manifest
from polymarket_lake.store.build import Built, build_all
from polymarket_lake.store.held import UNREADABLE, Stored, selected
from polymarket_lake.store.landing import LandingWriter
from polymarket_lake.times import ONE_DAY, Clock, day_of, midnight, utc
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
    piece_of,
    price_unit,
)
from polymarket_lake.walk import WINDOW_BYTES, Cutter, Kept, Window

MAX_PAGES = 200  # of one window
GIVE_UP_AFTER = 10  # failures in a row
LISTING_SAMPLE = 20  # pages of a listing after which its length is estimated, or fewer if they fill a piece
_Listed = dict[str, dict[str, catalog.Market]]  # by tag, then by condition
_Page = tuple[Params, int, str]  # what was asked, when the answer arrived, and the answer


@dataclass(frozen=True, slots=True)
class _Listing:
    """A whole listing: one unit, or all the pieces of a long one."""

    pieces: list[Stored]

    @property
    def unit(self) -> Unit:
        return self.pieces[0].unit

    @property
    def recv_ms(self) -> int:
        return self.pieces[0].recv_ms

    def markets(self) -> tuple[dict[str, catalog.Market], int]:
        """By condition; and how many were skipped."""
        found: dict[str, catalog.Market] = {}
        skipped = 0
        for piece in self.pieces:  # read one at a time: together they can be too large for memory
            snap = catalog.parse(piece.payloads())
            found |= snap.markets
            skipped += snap.skipped
        return found, skipped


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
        approve: Callable[[str], None] = lambda _: None,
    ) -> None:
        """`once`: pull just this, not what the settings watch. `approve` is told what a big pull takes
        before it starts, and raises PullRefused if it should not."""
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
        self._approve = approve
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
                self._download(lambda have, now: named, (lambda have, now, served: named) if self._once.fills else None)
            else:
                self._catalog(fresh_catalog)
                self._build()
                listed = self._snapshots()
                fills = repull_day is None and any(w.fills for w in self._watches)
                self._download(
                    lambda have, now: plan.watched(self._watches, listed, have, now),
                    (lambda have, now, served: plan.watched_for_fills(self._watches, listed, have, now, served)) if fills else None,
                    repull_day,
                )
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
                opened = next(self._listings("open", tag), None)
                if fresh or opened is None or opened.unit.start != today:  # else an earlier pull got no further
                    self._list(writer, tag, catalog_unit("open", tag, now, asked=asked), routes.open_events(tag))
                self._list(writer, tag, closed, routes.closed_events(tag, since[tag]))
                self._log(f"catalog: {tag}, and its markets closed since {since[tag]}")

    def _listings(self, kind: str, tag: str) -> Iterator[_Listing]:
        """Those held whole, newest first. A folder that cannot be read is passed over and named, as in
        plan.held."""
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
            by_listing: dict[str, list[Stored]] = {}
            for uid, s in found.items():
                if uid.startswith(prefix):
                    by_listing.setdefault(uid.removeprefix(prefix).split("/")[0], []).append(s)
            whole = [_Listing(pieces) for pieces in map(_in_order, by_listing.values()) if pieces]
            yield from sorted(whole, key=lambda x: -x.recv_ms)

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

    def _closed(self, tag: str) -> list[_Listing]:
        """The newest listing of closed markets and, if it does not go back to the first day wanted,
        those before it up to the sync's that does. Empty if no listing does."""
        first, out = self._first(tag), list[_Listing]()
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
        for listing in (*reversed(closed), opened):  # what is newer replaces what is older
            markets, skipped = listing.markets()
            found |= markets
            if listing is opened or listing is closed[0]:
                self.result.skipped_markets += skipped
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
            listing = next(self._listings("event", slug), None)
            if listing is None or (slug in units and not listing.unit.id.startswith(units[slug].id)):
                raise self._no_listing(slug)
            markets, _ = listing.markets()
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
        listing = next(self._listings("event", slug), None)
        return listing is not None and listing.unit.start == day and conditions <= listing.markets()[0].keys()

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

    # ---------- how much it is ----------

    def _weigh(self, what: Estimate) -> None:
        """Stop here if it does not fit on the disk, or if it is big and not approved."""
        free = shutil.disk_usage(self._root).free
        if what.bytes > free:
            short = f"this pull needs about {size(what.bytes)} of disk, and {size(free)} is free"
            if self._once is not None:
                raise PullRefused(short)
            self._log(f"WARNING: {short}; pulling what fits, the prices that expire first")
        if what.big:
            self._approve(f"{what} ({size(free)} of disk free)")

    # ---------- prices ----------

    def _download(
        self, for_prices: Callable[[plan.Held, float], dict[str, plan.Ask]],
        for_fills: Callable[[plan.Held, float, float], dict[str, plan.Ask]] | None, repull_day: date | None = None,
    ) -> None:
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
        asks = for_prices(have, now).values()
        if repull_day is None:
            units = plan.wanted_units(asks, have, now)
        else:
            units = _again([a for a in asks if repull_day in have.days.get(a.market.token, set())], repull_day, now)
        self._count(asks)
        self.result.wanted = dict(Counter(u.stream for u in units))
        walks = [] if for_fills is None else plan.wanted_walks(for_fills(have, now, now).values(), have, now)
        what = estimate.of(units, walks)
        self._log(f"prices: {count(len(asks), 'market')}, {_detail(units) if units else 'nothing missing'}")
        if units:
            self._log(f"to pull: {what}")
        self._weigh(what)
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
        if for_fills is not None:
            self._fills(for_fills)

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
            f"fills: {count(len(asks), 'market')}, {len(walks)} with days to pull{back}; "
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
        _write(writer, window.unit, url, ((kept.params, kept.recv_ms, kept.page.text) for kept in window.pages))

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
        """Fetch a listing, however long. More than WINDOW_BYTES of it is stored in pieces, so that
        neither this pull nor what reads the lake has it all in memory. `name`: its tag or event."""
        kept, held, piece, pages, text = list[_Page](), 0, 1, 0, 0
        ask, asked = request.params, {tuple(request.params)}
        times: list[datetime] = []
        weighed = False
        try:
            while True:
                answer = self._client.get(request.url, ask)
                kept.append((ask, answer.recv_ms, answer.text))
                held, text, pages = held + len(answer.text), text + len(answer.text), pages + 1
                try:
                    then = request.following(answer.text)
                except (ValueError, KeyError, TypeError, AttributeError):
                    then = None  # unreadable: stored as it came, the build's checks mark it
                if then is None:
                    break
                if tuple(then) in asked:
                    raise RequestFailed(200, "the list goes round in circles")
                ask = then
                asked.add(tuple(ask))
                full = held >= WINDOW_BYTES
                if listing.since is not None and not weighed:
                    times += catalog.closing_times(answer.text)
                    if full or pages == LISTING_SAMPLE:  # before any of it is written
                        self._weigh_listing(name, date.fromisoformat(listing.since), times, pages, text)
                        weighed = True
                if full:
                    _write(writer, unit := piece_of(listing, piece, last=False), request.url, kept)
                    writer.done(unit, len(kept))
                    kept, held, piece = [], 0, piece + 1
        except RequestFailed as e:
            unit = listing if piece == 1 else piece_of(listing, piece, last=False)
            _write(writer, unit, request.url, kept)
            self._unlisted[name] = e.why
            self._failed(writer, unit, e)
            return
        unit = listing if piece == 1 else piece_of(listing, piece, last=True)
        _write(writer, unit, request.url, kept)
        writer.done(unit, len(kept))
        self._failures = 0

    def _weigh_listing(self, name: str, since: date, times: list[datetime], pages: int, text: int) -> None:
        """Its first pages say how fast this tag's markets close, and so how long its list is. That is a
        guess, so it can ask, but not refuse for want of disk."""
        if not times or max(times) == min(times):
            return
        whole = (max(times).timestamp() - midnight(since)) / (max(times) - min(times)).total_seconds()
        what = Estimate(int(pages * whole), int(text * whole * estimate.LISTING_BYTES))
        if what.big:
            free = size(shutil.disk_usage(self._root).free)
            self._approve(f"the list alone of the {name} markets closed since {since} takes {what} ({free} of disk free)")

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


def _in_order(pieces: list[Stored]) -> list[Stored]:
    """A listing's pieces, first to last; empty if they are not all there."""
    pieces = sorted(pieces, key=lambda s: s.unit.piece or 1)
    if len(pieces) == 1 and pieces[0].unit.piece is None:
        return pieces
    whole = [s.unit.piece for s in pieces] == list(range(1, len(pieces) + 1)) and pieces[-1].unit.pieces == len(pieces)
    return pieces if whole else []


def _write(writer: LandingWriter, unit: Unit, url: str, pages: Iterable[_Page]) -> None:
    writer.unit(unit)
    for n, (params, recv_ms, text) in enumerate(pages):
        writer.resp(unit, n, url, params, recv_ms, text)


def _detail(units: list[Unit]) -> str:
    """Which days come in what detail."""
    parts: list[str] = []
    for stream, found in groupby(units, key=lambda u: u.stream):
        batch = list(found)
        first, end = min(u.start for u in batch), max(u.end_s or 0 for u in batch)
        parts.append(f"{stream.removeprefix('prices_')} prices for {first} to {day_of(end) - ONE_DAY}")
    return ", ".join(parts)


def _again(asks: list[plan.Ask], day: date, now: float) -> list[Unit]:
    minute = TIERS[0]
    if day > plan.last_day(now):
        raise PullRefused(f"{day} (UTC) has not ended yet")
    assert minute.retention_days is not None
    if day < plan.floor_day(minute.retention_days, now):
        raise PullRefused(f"Polymarket no longer promises 1-minute prices for {day}")
    return [price_unit(minute, a.market.token, a.market.condition, day, day, a.asked) for a in asks]
