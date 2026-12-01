"""A unit is the smallest thing pulled, stored and selected: one market's prices
over one UTC window, or one catalog listing. It may span several response pages."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import date

from polymarket_lake.times import DAY_S, ONE_DAY, day_of, midnight, utc
from polymarket_lake.values import is_object, is_whole


@dataclass(frozen=True, slots=True)
class Tier:
    stream: str
    bucket_s: int
    retention_days: int  # how long Polymarket promises to keep it
    chunk_days: int


# finest first; each day is taken from the finest tier that still holds it
TIERS = (
    Tier("prices_1m", 60, 7, 1),
    Tier("prices_5m", 300, 60, 14),
    Tier("prices_30m", 1800, 90, 14),
)
TIER_BY_STREAM = {t.stream: t for t in TIERS}
CATALOG = "catalog"
STREAMS = (CATALOG, *TIER_BY_STREAM)


@dataclass(frozen=True, slots=True)
class Unit:
    id: str
    stream: str
    start: str  # UTC day, the bronze folder
    token: str | None = None
    condition: str | None = None
    start_s: int | None = None
    end_s: int | None = None

    @property
    def place(self) -> tuple[str, str]:
        """Its bronze folder: stream and start."""
        return self.stream, self.start

    def days(self) -> Iterator[date]:
        """The UTC days a price window covers."""
        assert self.start_s is not None and self.end_s is not None
        return (day_of(t) for t in range(self.start_s, self.end_s, DAY_S))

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

    uid, stream, start = text("id"), text("stream"), text("start")
    if uid is None or stream is None or start is None:
        raise ValueError("unit has no id, stream or start")
    date.fromisoformat(start)
    if stream not in STREAMS:
        raise ValueError(f"unknown stream {stream!r}")
    return Unit(uid, stream, start, text("token"), text("condition"), whole("start_s"), whole("end_s"))


def price_unit(tier: Tier, token: str, condition: str, first: date, last: date) -> Unit:
    start_s, end_s = midnight(first), midnight(last + ONE_DAY)
    return Unit(
        f"{tier.stream}/{token}/{start_s}-{end_s}", tier.stream, first.isoformat(), token, condition, start_s, end_s
    )


def catalog_prefix(kind: str, tag: str) -> str:
    return f"{CATALOG}/{kind}/{tag}/"


def catalog_unit(kind: str, tag: str, at_s: float) -> Unit:
    at = utc(at_s)
    return Unit(f"{catalog_prefix(kind, tag)}{at:%Y%m%dT%H%M%SZ}", CATALOG, at.date().isoformat())
