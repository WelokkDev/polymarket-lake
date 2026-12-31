"""A unit is the smallest thing pulled, stored and selected: one market's prices or fills
over one UTC window, or one catalog listing. It may span several response pages."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import asdict, dataclass, replace
from datetime import date

from polymarket_lake.times import ONE_DAY, day_of, days_between, midnight, utc
from polymarket_lake.values import is_object, is_whole


@dataclass(frozen=True, slots=True)
class Tier:
    stream: str
    bucket_s: int
    retention_days: int | None  # how long Polymarket promises to keep it; None: for good
    chunk_days: int


# finest first; each day is taken from the finest tier that still holds it
TIERS = (
    Tier("prices_1m", 60, 7, 1),
    Tier("prices_5m", 300, 60, 14),
    Tier("prices_30m", 1800, 90, 14),
    Tier("prices_12h", 43_200, None, 14),
)
TIER_BY_STREAM = {t.stream: t for t in TIERS}
FIRST_PRICES = date(2022, 11, 18)  # Polymarket has none from before
FILLS = "fills"
FILLS_RETENTION_DAYS = 3 * 365
# what a fill says about its wallet's owner: taken out before an answer is written anywhere
PERSONAL = ("name", "pseudonym", "bio", "profile_image", "profile_image_optimized")
CATALOG = "catalog"
# why a unit was asked for, when it was not to follow a market from the day it trades enough
FROM_A_DAY = "from"  # a watch with a `from` day wanted it
ONCE = "once"  # a pull of given markets, tags or days did
STREAMS = (CATALOG, *TIER_BY_STREAM, FILLS)


@dataclass(frozen=True, slots=True)
class Unit:
    id: str
    stream: str
    start: str  # UTC day, the bronze folder
    token: str | None = None
    condition: str | None = None
    start_s: int | None = None
    end_s: int | None = None
    asked: str | None = None  # FROM_A_DAY or ONCE: holding it is no reason to follow the market
    since: str | None = None  # of a listing of closed markets: the UTC day it goes back to
    # of a listing too long to hold in memory: which part of it this is, from 1; and, on the last, how many
    # there are, without which the listing broke off
    piece: int | None = None
    pieces: int | None = None

    @property
    def place(self) -> tuple[str, str]:
        """Its bronze folder: stream and start."""
        return self.stream, self.start

    def days(self) -> Iterator[date]:
        """The UTC days a window covers."""
        assert self.start_s is not None and self.end_s is not None
        return days_between(self.start_s, self.end_s)

    def to_json(self) -> dict[str, object]:
        return {k: v for k, v in asdict(self).items() if v is not None}


def unit_from_json(raw: object) -> Unit:
    if not is_object(raw):
        raise ValueError("unit is not an object")

    def text(key: str) -> str | None:
        v = raw.get(key)
        if v is not None and not isinstance(v, str):
            raise ValueError(f"unit field {key!r} is not text: {v!r}")
        return v

    def whole(key: str) -> int | None:
        v = raw.get(key)
        if v is not None and not is_whole(v):
            raise ValueError(f"unit field {key!r} is not an integer: {v!r}")
        return v

    since = text("since")
    if since is not None:
        date.fromisoformat(since)
    uid, stream, start = text("id"), text("stream"), text("start")
    if uid is None or stream is None or start is None:
        raise ValueError("unit has no id, stream or start")
    date.fromisoformat(start)
    if stream not in STREAMS:
        raise ValueError(f"unknown stream {stream!r}")
    window = whole("start_s"), whole("end_s")
    return Unit(uid, stream, start, text("token"), text("condition"), *window, text("asked"), since, whole("piece"), whole("pieces"))


def price_unit(
    tier: Tier, token: str, condition: str, first: date, last: date, asked: str | None = None
) -> Unit:
    start_s, end_s = midnight(first), midnight(last + ONE_DAY)
    return Unit(
        f"{tier.stream}/{token}/{start_s}-{end_s}", tier.stream, first.isoformat(), token, condition, start_s, end_s,
        asked,
    )


def fill_unit(token: str, condition: str, start_s: int, end_s: int, asked: str | None = None) -> Unit:
    """Both outcomes' fills, though `token` is the first's: with `condition` it names the market, as
    in a price unit."""
    return Unit(
        f"{FILLS}/{condition}/{start_s}-{end_s}", FILLS, day_of(start_s).isoformat(), token, condition, start_s, end_s,
        asked,
    )


def catalog_prefix(kind: str, tag: str) -> str:
    return f"{CATALOG}/{kind}/{tag}/"


def catalog_unit(kind: str, tag: str, at_s: float, *, since: date | None = None, asked: str | None = None) -> Unit:
    """A listing: of a tag's open or closed events, or, if `kind` is event, of the one event whose
    slug stands in for the tag."""
    at = utc(at_s)
    return Unit(
        f"{catalog_prefix(kind, tag)}{at:%Y%m%dT%H%M%SZ}", CATALOG, at.date().isoformat(), asked=asked,
        since=None if since is None else since.isoformat(),
    )


def piece_of(listing: Unit, n: int, *, last: bool) -> Unit:
    return replace(listing, id=f"{listing.id}/{n}", piece=n, pieces=n if last else None)
