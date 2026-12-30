"""Reading the lake. `connect()` gives a `Lake`: an in-memory DuckDB connection, in UTC, with the
views and macros in views.py. It holds no data of its own and writes nothing."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

from polymarket_lake import config
from polymarket_lake.errors import NotCovered, NotFound, TimeRefused
from polymarket_lake.query import views
from polymarket_lake.query.answers import (
    CoverageRun,
    Fill,
    FillRun,
    FoundMarket,
    LatestMarket,
    MarketHoldings,
    Price,
    PricePoint,
)
from polymarket_lake.query.refs import exact_tokens, resolve
from polymarket_lake.store import parquet
from polymarket_lake.times import aware, instant


def connect(data_path: str | Path | None = None, *, settings: Path | None = None) -> Lake:
    """The lake at `data_path`, or else where the settings put it (see polymarket-lake.example.toml).
    Refused with ConfigError if the settings cannot be used, and with BronzeError if the catalog's
    sidecars cannot be read. A damaged Parquet file raises DuckDB's own error."""
    root = Path(data_path).expanduser().resolve() if data_path is not None else config.load(settings).root
    return Lake(root)


class Lake:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.con = duckdb.connect()
        # catalog listings left out because they cannot be read, and why
        self.skipped = views.create(self.con, root)

    def close(self) -> None:
        self.con.close()

    def __enter__(self) -> Lake:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def sql(self, query: str, params: Sequence[object] | None = None) -> duckdb.DuckDBPyRelation:
        return self.con.sql(query, params=params)

    # ---------- markets ----------

    def find(
        self, text: str = "", *, tag: str | None = None, open_only: bool = False, limit: int | None = 50
    ) -> list[FoundMarket]:
        """Markets whose question, slug, event or group title hold every word of `text`, most
        traded first."""
        where: list[str] = []
        params: list[object] = []
        for word in text.lower().split():
            where.append("contains(lower(concat_ws(' ', question, slug, event_title, event_slug, group_item_title)), ?)")
            params.append(word)
        if tag is not None:
            where.append("(tag = ? OR list_contains(event_tags, ?))")
            params += [tag, tag]
        if open_only:
            where.append("closed IS DISTINCT FROM true")
        found = self.con.execute(
            "SELECT m.slug, m.question, m.event_slug, m.closed, m.end_date, m.volume_24h, m.token, m.condition, "
            "m.market_id, coalesce(h.days, 0) AS price_days "
            "FROM markets_latest m "
            "LEFT JOIN (SELECT market, count(DISTINCT day) AS days FROM price_coverage GROUP BY market) h ON h.market = m.token "
            f"WHERE {' AND '.join(where) or 'true'} "
            "ORDER BY m.closed NULLS FIRST, m.volume_24h DESC NULLS LAST, m.market_id"
            + (f" LIMIT {int(limit)}" if limit is not None else ""),
            params,
        )
        return [FoundMarket(**row) for row in parquet.records(found)]

    def market(self, ref: str) -> LatestMarket:
        """The newest listing of the market `ref` names: its slug, a link, or the start of an id."""
        return resolve(self.con, ref)

    def show(self, ref: str) -> MarketHoldings:
        """Everything held about one market."""
        market = self.market(ref)
        if not market.token or not market.condition:
            return MarketHoldings(market, [], None, [], [])
        unbalanced = self.con.execute(
            "SELECT day FROM trades WHERE condition = ? AND NOT balanced ORDER BY day", [market.condition]
        ).fetchall()
        return MarketHoldings(
            market, self.coverage(market.token), self.newest(market.token), self.fill_coverage(market.condition),
            [day for (day,) in unbalanced],
        )

    # ---------- prices ----------

    def coverage(self, token: str) -> list[CoverageRun]:
        """The token's price days, as runs of consecutive days at one resolution."""
        found = self.con.execute(
            "SELECT table_name, bucket_s, min(day) AS first, max(day) AS last, count(*) AS days, "
            "sum(rows) AS points, count(*) FILTER (WHERE rows = 0) AS empty_days "
            "FROM (SELECT *, day - (row_number() OVER (PARTITION BY table_name ORDER BY day))::INTEGER AS run "
            "      FROM price_coverage WHERE market = ?) "
            "GROUP BY table_name, bucket_s, run ORDER BY first",
            [token],
        )
        return [CoverageRun(**row) for row in parquet.records(found)]

    def newest(self, token: str) -> PricePoint | None:
        """The last price held for the token."""
        found = self.con.execute(
            "SELECT ts, price, bucket_s, make_timestamptz(available_ms * 1000) AS known_at FROM prices "
            "WHERE token = ? AND day = (SELECT max(day) FROM price_coverage WHERE market = ? AND rows > 0) "
            "ORDER BY ts DESC LIMIT 1",
            [token, token],
        )
        return next((PricePoint(**row) for row in parquet.records(found)), None)

    def price_asof(self, ref: str, at: datetime | str, *, max_age: timedelta | float | None = None) -> Price:
        """The market's price known at `at`. Refused if the lake does not hold that day for it."""
        token = self._token(ref)
        if token is None:
            raise NotCovered(f"{ref!r} has no outcome tokens yet: it is not deployed")
        (found,) = self._asof([token], at, max_age)
        if found.status == "not_covered":
            held = ", ".join(f"{run.first} to {run.last}" for run in self.coverage(token)) or "nothing"
            raise NotCovered(f"no prices are held for {ref!r} on {found.at.date()} (UTC); held: {held}")
        return found

    def prices(
        self, refs: Sequence[str], at: datetime | str, *, max_age: timedelta | float | None = None
    ) -> list[Price]:
        """Each market's price known at `at`, in the order asked; one the lake does not hold for that
        day has price None and status not_covered."""
        tokens = self._tokens(refs)
        by_token = {p.token: p for p in self._asof(tokens, at, max_age)}
        return [by_token[t] for t in tokens]

    # ---------- fills ----------

    def fill_coverage(self, condition: str) -> list[FillRun]:
        """The market's days of fills held, as runs of consecutive days."""
        found = self.con.execute(
            "SELECT min(day) AS first, max(day) AS last, count(*) AS days, sum(rows)::BIGINT AS fills "
            "FROM (SELECT *, day - (row_number() OVER (ORDER BY day))::INTEGER AS run "
            "      FROM coverage WHERE table_name = 'fills' AND market = ?) "
            "GROUP BY run ORDER BY first",
            [condition],
        )
        return [FillRun(**row) for row in parquet.records(found)]

    def fills(
        self, ref: str, start: datetime | str, end: datetime | str, *, makers: bool = False
    ) -> list[Fill]:
        """The market's trades from `start` up to `end`, oldest first, as their takers' fills: one per
        trade, so sizes can be added up. With `makers`, the other side's fills too, each trade's after
        its taker's. Refused if the lake does not hold every day of it."""
        begin, until = (instant(t) if isinstance(t, str) else aware(t) for t in (start, end))
        if until <= begin:
            raise TimeRefused(f"{until.isoformat()} is not after {begin.isoformat()}")
        market = self.market(ref)
        first, last = begin.date(), (until - timedelta(microseconds=1)).date()
        held = self.fill_coverage(market.condition) if market.condition else []
        if not any(run.first <= first and last <= run.last for run in held):
            days = ", ".join(f"{run.first} to {run.last}" for run in held) or "nothing"
            raise NotCovered(f"the fills of {ref!r} are not all held from {first} to {last} (UTC); held: {days}")
        found = self.con.execute(
            'SELECT make_timestamptz(ts * 1000000) AS "at", tx, position, role, side, '
            "(?::VARCHAR[])[outcome_index + 1] AS outcome, price, size, usd_of(price, size) AS usd, wallet, balanced FROM fills "
            "WHERE condition = ? AND day BETWEEN ? AND ? AND ts >= epoch(?::TIMESTAMPTZ) AND ts < epoch(?::TIMESTAMPTZ) "
            f"{'' if makers else 'AND position = 1 '}"
            # a trade's last maker has its lowest seq
            "ORDER BY day, min(seq) OVER (PARTITION BY day, tx), position",
            [market.row["outcomes"], market.condition, first, last, begin, until],
        )
        return [Fill(**row) for row in parquet.records(found)]

    # ---------- naming a market ----------

    def _token(self, ref: str) -> str | None:
        """The token of the market `ref` names, or None if it is not deployed yet."""
        try:
            return self.market(ref).token
        except NotFound:
            # a token the catalog does not list, but whose prices are held
            if self.con.execute("SELECT 1 FROM price_coverage WHERE market = ? LIMIT 1", [ref.strip()]).fetchone():
                return ref.strip()
            raise

    def _tokens(self, refs: Sequence[str]) -> list[str | None]:
        """Like `_token` for each, with the names that fit exactly one market found in one query."""
        exact = exact_tokens(self.con, [ref.strip() for ref in refs])
        out: list[str | None] = []
        for ref in refs:
            found = exact.get(ref.strip(), [])
            out.append(found[0] if len(found) == 1 else self._token(ref))
        return out

    def _asof(self, tokens: Sequence[str | None], at: datetime | str, max_age: timedelta | float | None) -> list[Price]:
        moment = instant(at) if isinstance(at, str) else aware(at)
        rows = self.con.execute(
            "SELECT token, price, ts, bucket_s, known_at, age_s, status FROM prices_asof(?, ?, max_age_s := ?)",
            [list(tokens), moment, _seconds(max_age)],
        ).fetchall()
        return [Price(token, moment, price, ts, bucket, known, age, status) for token, price, ts, bucket, known, age, status in rows]


def _seconds(age: timedelta | float | None) -> float | None:
    return age.total_seconds() if isinstance(age, timedelta) else age
