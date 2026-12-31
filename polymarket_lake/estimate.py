"""How long a pull takes and how much disk it needs, worked out before it starts."""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection
from dataclasses import dataclass

from polymarket_lake.plan import Walk
from polymarket_lake.report import size
from polymarket_lake.source.pace import REQUESTS_PER_SECOND
from polymarket_lake.units import Unit

# Bytes on disk of one market's day, measured: bronze, silver, and the raw file kept for keep_days.
DAY_BYTES = {"prices_1m": 9000, "prices_5m": 2000, "prices_30m": 700, "prices_12h": 400}
LISTING_BYTES = 0.22  # of a listing's text, likewise
# from here on, a pull is big enough to ask first
BIG_S = 600
BIG_BYTES = 1 << 30
BIG_TRADE_DAYS = 5000


@dataclass(frozen=True, slots=True)
class Estimate:
    requests: int
    bytes: int
    # nobody can say what trades take before they are read
    trade_markets: int = 0
    trade_days: int = 0  # summed over the markets

    @property
    def seconds(self) -> float:
        return self.requests / REQUESTS_PER_SECOND

    @property
    def big(self) -> bool:
        return self.seconds >= BIG_S or self.bytes >= BIG_BYTES or self.trade_days >= BIG_TRADE_DAYS

    def __str__(self) -> str:
        time = f" ({_duration(self.seconds)} or more)" if self.seconds >= 60 else ""
        text = f"{count(self.requests, 'request')}{time}, about {size(self.bytes)} of disk"
        if self.trade_markets:
            text += (
                f"; and every trade of {count(self.trade_markets, 'market')} over {count(self.trade_days, 'market-day')}, "
                "which can take far longer: how many there are is not known in advance"
            )
        return text


def of(units: Collection[Unit], walks: Collection[Walk]) -> Estimate:
    days = Counter[str]()
    for u in units:
        days[u.stream] += len(list(u.days()))
    return Estimate(
        len(units), sum(n * DAY_BYTES[stream] for stream, n in days.items()), len(walks),
        sum((last - first).days + 1 for w in walks for first, last in w.runs),
    )


def count(n: int, what: str) -> str:
    return f"{n:,} {what}{'' if n == 1 else 's'}"


def _duration(seconds: float) -> str:
    minutes = round(seconds / 60)
    return f"{minutes} min" if minutes < 90 else f"{minutes // 60:,} h {minutes % 60} min"
