"""The silver tables: which bronze stream each reads, which transform makes it, and what one
market's rows are."""

from __future__ import annotations

from dataclasses import dataclass

from polymarket_lake.units import CATALOG, FILLS, TIERS


@dataclass(frozen=True, slots=True, kw_only=True)
class Table:
    name: str
    stream: str  # the bronze stream it is made from
    sql: str  # its transform, in sql/
    market: str  # the column naming a market: its rows are counted and fingerprinted together
    order: tuple[str, ...]  # the order of rows in a file
    line: str  # SQL over row `s`: that row's text in its market's fingerprint
    time: str | None = None  # the column of a market's first_s and last_s


@dataclass(frozen=True, slots=True, kw_only=True)
class PriceTable(Table):
    sql: str = "prices.sql"
    market: str = "token"
    order: tuple[str, ...] = ("token", "ts")
    line: str = "s.ts::VARCHAR || ',' || s.price::VARCHAR"
    time: str | None = "ts"
    bucket_s: int


PRICES = tuple(PriceTable(name=t.stream, stream=t.stream, bucket_s=t.bucket_s) for t in TIERS)
FILL_TABLE = Table(
    name=FILLS, stream=FILLS, sql="fills.sql", market="condition", order=("condition", "seq"),
    line="concat_ws(',', s.seq, s.ts, s.tx, s.position, s.role, s.token, s.outcome_index, s.side, s.price, s.size, s.wallet, s.balanced)",
    time="ts",
)
MARKETS = Table(
    name="markets", stream=CATALOG, sql="markets.sql", market="market_id",
    order=("market_id", "listing", "page", "event_id"), line="to_json(s)::VARCHAR",
)
TABLES = (*PRICES, FILL_TABLE, MARKETS)

# the columns of a day's coverage.parquet, for every table
COVERAGE = (
    ("market", "VARCHAR"), ("rows", "BIGINT"), ("first_s", "BIGINT"), ("last_s", "BIGINT"), ("sha256", "VARCHAR"),
)
