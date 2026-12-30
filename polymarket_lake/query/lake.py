"""Reading the lake. `connect()` gives a `Lake`: an in-memory DuckDB connection, in UTC, with the
views and macros in views.py. It holds no data of its own and writes nothing."""

from __future__ import annotations

import itertools
import math
from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

from polymarket_lake import config
from polymarket_lake.errors import LakeError, NotCovered, NotFound, TimeRefused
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
from polymarket_lake.query.refs import Ids, exact_ids, resolve
from polymarket_lake.store import parquet
from polymarket_lake.times import aware, instant

MarketRef = str | FoundMarket | LatestMarket  # a slug, a link or the start of an id; or what `find` or `market` gave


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
        self._asked = itertools.count(1)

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
        token = self._one(ref).token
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
        tokens = [ids.token for ids in self._ids(refs)]
        by_token = {p.token: p for p in self._asof(tokens, at, max_age)}
        return [by_token[t] for t in tokens]

    def prices_at(
        self, markets: MarketRef | Iterable[MarketRef], times: datetime | str | Iterable[datetime | str], *,
        paired: bool = False, max_age: timedelta | float | None = None,
    ) -> duckdb.DuckDBPyRelation:
        """The price of each market known at each time: a row for every market and time, whether or not
        the lake holds it. With `paired`, each market only at the time in the same place in its list.
        Rows are by market, then time, each once: match them by those columns, not by place in your lists.

        Columns: slug, condition, token, asked_at, then price, ts, bucket_s, known_at, age_s and status,
        as in sql/prices.sql. price is NULL if status is no_price or not_covered. A market not deployed
        yet has no condition or token; for a token the catalog does not list, slug is the token.

        The result is a DuckDB relation: nothing is read until it is, and then while the lake is open.
        Take it out with fetchall(), df() (needs pandas) or pl() (needs polars and pyarrow), or join it to
        `traded_before` on its first four columns, with how="left" to keep the markets without ids."""
        return self._at("prices_at", "token", markets, times, paired, "max_age_s", _seconds(max_age))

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
        begin, until = _moment(start), _moment(end)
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

    def traded_before(
        self, markets: MarketRef | Iterable[MarketRef], times: datetime | str | Iterable[datetime | str], *,
        hours: float = 24, paired: bool = False,
    ) -> duckdb.DuckDBPyRelation:
        """What was traded in each market in the `hours` before each time: a row for every market and
        time. With `paired`, each market only at the time in the same place in its list.

        Columns: slug, condition, token, asked_at, then trades, shares, usd, and unbalanced: how many of
        those trades do not add up, and may be wrong. All four are NULL unless the lake holds the
        market's fills for every UTC day the hours touch; 0 means it does, and nothing was traded. A
        window that starts before the market did is not held.

        A DuckDB relation, with its rows in the same order as `prices_at`."""
        if not (math.isfinite(hours) and hours > 0):
            raise TimeRefused(f"hours must be a number above 0, not {hours}")
        return self._at("traded_before", "condition", markets, times, paired, "hours", float(hours))

    # ---------- naming a market ----------

    def _one(self, ref: str) -> Ids:
        try:
            return _ids_of(self.market(ref))
        except NotFound:
            # a token the catalog does not list, but whose prices are held
            token = ref.strip()
            held = self.con.execute(
                "SELECT any_value(p.condition) FROM price_coverage c LEFT JOIN prices p ON p.token = c.market "
                "WHERE c.market = ? HAVING count(*) > 0",
                [token],
            ).fetchall()
            if held:
                return Ids(None, held[0][0], token, None)
            raise

    def _ids(self, markets: Sequence[MarketRef]) -> list[Ids]:
        """Each market's, with the names that fit exactly one market found in one query."""
        exact = exact_ids(self.con, [m.strip() for m in markets if isinstance(m, str)])
        out: list[Ids] = []
        for m in markets:
            fits = exact.get(m.strip(), []) if isinstance(m, str) else [_ids_of(m)]
            out.append(fits[0] if len(fits) == 1 else self._one(str(m)))
        return out

    # ---------- asking the macros ----------

    def _at(
        self, macro: str, key: str, markets: MarketRef | Iterable[MarketRef], times: datetime | str | Iterable[datetime | str],
        paired: bool, option: str, value: float | None,
    ) -> duckdb.DuckDBPyRelation:
        """The macro's rows for these markets and times, each with its market's slug, condition and
        token. `key` is which of those the macro knows a market by."""
        asked = self._ids([markets] if isinstance(markets, MarketRef) else list(markets))
        moments = [_moment(t) for t in ([times] if isinstance(times, datetime | str) else times)]
        if paired and len(asked) != len(moments):
            raise LakeError(f"paired needs a time for each market, not {len(moments):,} for {len(asked):,}")
        # a market without a key is asked for under a name nothing is held for, and its rows say so
        names = [getattr(ids, key) or f"no {key}: {ids.market_id or ids.token}" for ids in asked]
        known = [
            {"place": place, "name": name, "slug": ids.slug or ids.token, "condition": ids.condition, "token": ids.token}
            for place, (name, ids) in enumerate(dict(zip(names, asked, strict=True)).items())
        ]
        n = next(self._asked)  # DuckDB does not join two relations that share a parameter's name
        return self.con.sql(
            f"SELECT m.slug, m.condition, m.token, a.* EXCLUDE ({key}) "
            f"FROM {macro}($names_{n}, $times_{n}, {option} := ${option}_{n}, paired := {paired}) a "
            f"JOIN (SELECT unnest($known_{n}::STRUCT(place INTEGER, name VARCHAR, slug VARCHAR, condition VARCHAR, "
            f"token VARCHAR)[], recursive := true)) m ON m.name = a.{key} "
            "ORDER BY m.place, a.asked_at",
            params={f"names_{n}": names, f"times_{n}": moments, f"{option}_{n}": value, f"known_{n}": known},
        )

    def _asof(self, tokens: Sequence[str | None], at: datetime | str, max_age: timedelta | float | None) -> list[Price]:
        moment = _moment(at)
        rows = self.con.execute(
            "SELECT token, price, ts, bucket_s, known_at, age_s, status FROM prices_asof(?, ?, max_age_s := ?)",
            [list(tokens), moment, _seconds(max_age)],
        ).fetchall()
        return [Price(token, moment, price, ts, bucket, known, age, status) for token, price, ts, bucket, known, age, status in rows]


def _ids_of(market: FoundMarket | LatestMarket) -> Ids:
    return Ids(market.slug, market.condition, market.token, market.market_id)


def _moment(at: datetime | str) -> datetime:
    return instant(at) if isinstance(at, str) else aware(at)


def _seconds(age: timedelta | float | None) -> float | None:
    return age.total_seconds() if isinstance(age, timedelta) else age
