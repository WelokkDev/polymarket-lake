"""What a `Lake` answers with."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Literal

PriceStatus = Literal["ok", "stale", "no_price", "not_covered"]  # what each means: sql/prices.sql


@dataclass(frozen=True, slots=True)
class Price:
    """A market's price at an instant: what `prices_asof` in sql/prices.sql says."""

    token: str | None  # None if the market is not deployed yet
    at: datetime
    price: Decimal | None
    ts: int | None  # start of its bucket, in seconds
    bucket_s: int | None
    known_at: datetime | None  # end of its bucket
    age_s: float | None  # from known_at to `at`
    status: PriceStatus


@dataclass(frozen=True, slots=True)
class PricePoint:
    """One price held."""

    ts: int  # start of its bucket, in seconds
    price: Decimal
    bucket_s: int
    known_at: datetime  # end of its bucket


@dataclass(frozen=True, slots=True)
class LatestMarket:
    """A market as last listed: what names it, and its whole row of `markets_latest`."""

    slug: str | None
    question: str | None
    market_id: str
    condition: str | None  # None until it is deployed
    token: str | None  # the first outcome's; None until it is deployed
    row: dict[str, Any]  # every column, as in FORMAT.md


@dataclass(frozen=True, slots=True)
class FoundMarket:
    """A market that `find` matched."""

    slug: str | None
    question: str | None
    event_slug: str | None
    closed: bool | None
    end_date: datetime | None
    volume_24h: float | None
    token: str | None
    condition: str | None
    market_id: str
    price_days: int  # days of its prices held


@dataclass(frozen=True, slots=True)
class CoverageRun:
    """Consecutive days of a market's prices held at one resolution."""

    table_name: str
    bucket_s: int
    first: date
    last: date
    days: int
    points: int
    empty_days: int  # days on which Polymarket had no prices for it


@dataclass(frozen=True, slots=True)
class MarketHoldings:
    """Everything held about one market."""

    market: LatestMarket
    coverage: list[CoverageRun]
    newest: PricePoint | None  # the last price held
