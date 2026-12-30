"""Naming a market: by its slug, a polymarket.com link, or a prefix of one of its ids. A name
that fits more than one market is refused, with the markets it fits."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import NamedTuple

import duckdb

from polymarket_lake.errors import Ambiguous, NotFound
from polymarket_lake.query.answers import LatestMarket
from polymarket_lake.store import parquet

# polymarket.com/event/<event>[/<market>] or /market/<market>, after an optional language
_LINK = re.compile(r"polymarket\.com/(?:[a-z]{2}(?:-[a-z]{2})?/)?(event|market)/([^/?#\s]+)(?:/([^/?#\s]+))?", re.I)
# SQL: whether market `m` has exactly the name {0}
_EXACT = "m.slug = {0} OR m.market_id = {0} OR m.token = {0} OR lower(m.condition) = lower({0})"


class Ids(NamedTuple):
    """What a market is known by. It has no condition or token until it is deployed; a token the
    catalog does not list has no slug or market id."""

    slug: str | None
    condition: str | None
    token: str | None
    market_id: str | None


def resolve(con: duckdb.DuckDBPyConnection, ref: str) -> LatestMarket:
    """The one market `ref` names, from markets_latest. Exact names come before prefixes: a market
    whose slug is `ref` is chosen even if `ref` also starts another market's id."""
    name = ref.strip()
    link = _LINK.search(name)
    if link:
        kind, first, second = link.groups()
        if kind.lower() == "market" or second:
            return _one(ref, _where(con, "m.slug = $1", second or first))
        return _one(ref, _where(con, "m.event_slug = $1", first), " in that event; link to one of them")
    if not name:
        raise NotFound("no market named")
    for where, why in (
        (_EXACT.format("$1"), ""),
        ("m.event_slug = $1", " in that event; name one of them"),
        ("starts_with(m.token, $1) OR starts_with(lower(m.condition), lower($1)) OR starts_with(m.market_id, $1)", ""),
    ):
        fits = _where(con, where, name)
        if fits:
            return _one(ref, fits, why)
    raise NotFound(f"no market is named {ref!r}: give its slug, a polymarket.com link, or the start of an id")


def exact_ids(con: duckdb.DuckDBPyConnection, names: Sequence[str]) -> dict[str, list[Ids]]:
    """For each of these names that is exactly a market's, the markets it names."""
    out: dict[str, list[Ids]] = {}
    for name, *ids in con.execute(
        "SELECT r.name, m.slug, m.condition, m.token, m.market_id FROM (SELECT DISTINCT unnest(?::VARCHAR[]) AS name) r "
        f"JOIN markets_latest m ON {_EXACT.format('r.name')}",
        [list(names)],
    ).fetchall():
        out.setdefault(name, []).append(Ids(*ids))
    return out


def _where(con: duckdb.DuckDBPyConnection, where: str, name: str) -> list[LatestMarket]:
    rows = parquet.records(
        con.execute(f"SELECT m.* FROM markets_latest m WHERE {where} ORDER BY m.slug, m.market_id", [name])
    )
    return [LatestMarket(r["slug"], r["question"], r["market_id"], r["condition"], r["token"], r) for r in rows]


def _one(ref: str, fits: list[LatestMarket], why: str = "") -> LatestMarket:
    if not fits:
        raise NotFound(f"no market is named {ref!r}")
    if len(fits) > 1:
        raise Ambiguous(ref, fits, why)
    return fits[0]
