"""Polymarket market data saved as Parquet. `connect()` opens the lake for reading."""

from polymarket_lake.errors import (
    Ambiguous,
    BronzeError,
    ConfigError,
    LakeError,
    NotCovered,
    NotFound,
    TimeRefused,
)
from polymarket_lake.query.answers import (
    CoverageRun,
    Fill,
    FillRun,
    FoundMarket,
    LatestMarket,
    MarketHoldings,
    Price,
    PricePoint,
    PriceStatus,
)
from polymarket_lake.query.lake import Lake, connect
from polymarket_lake.version import __version__

__all__ = [
    "Ambiguous", "BronzeError", "ConfigError", "CoverageRun", "Fill", "FillRun", "FoundMarket", "Lake", "LakeError",
    "LatestMarket", "MarketHoldings", "NotCovered", "NotFound", "Price", "PricePoint", "PriceStatus", "TimeRefused",
    "__version__", "connect",
]
