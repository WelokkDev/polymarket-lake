"""The requests a pull makes: where, with what, and what to ask for next."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from typing import Any, cast

from polymarket_lake.source import catalog
from polymarket_lake.source.client import Params
from polymarket_lake.units import TIER_BY_STREAM, Unit

EVENTS_URL = "https://gamma-api.polymarket.com/events/keyset"
MARKETS_URL = "https://gamma-api.polymarket.com/markets/keyset"
PRICES_URL = "https://data-api.polymarket.com/v2/prices-history"
TRADES_URL = "https://data-api.polymarket.com/v2/trades"
STATUS_URL = "https://data-api.polymarket.com/v2/status"
PAGE = 100
MAX_POINTS = 10_000
FILLS_PER_DAY, MAX_FILLS = 100, 1000  # how large a page of fills to ask for
# both versions are asked for: the docs say Protocol V2 markets are left out otherwise
_VERSIONS = (("version", "v1"), ("version", "v2"))


@dataclass(frozen=True, slots=True)
class Request:
    url: str
    params: Params
    following: Callable[[str], Params | None]  # the next page's params; None: that was the last


def open_events(tag: str) -> Request:
    return _events((("tag_slug", tag), ("closed", "false"), ("limit", str(PAGE)), *_VERSIONS))


def closed_events(tag: str, since: date) -> Request:
    """Newest first, until a page reaches back past `since`."""
    return _events(
        (
            ("tag_slug", tag), ("closed", "true"), ("order", "closedTime"), ("ascending", "false"),
            ("limit", str(PAGE)), *_VERSIONS,
        ),
        since,
    )


def event(slug: str) -> Request:
    """One event, open or closed, with all its markets."""
    return _events((("slug", slug), ("limit", str(PAGE)), *_VERSIONS))


def market(name: str, *, closed: bool) -> Request:
    """The market with this slug, condition, token or Gamma id. Open and closed ones have to be asked for apart."""
    number = "id" if len(name) < 20 else "clob_token_ids"  # an id has about 7 digits, a token about 77
    key = "condition_ids" if name.startswith("0x") else number if name.isdigit() else "slug"
    params = ((key, name), ("closed", "true" if closed else "false"), ("limit", str(PAGE)), *_VERSIONS)
    return Request(MARKETS_URL, params, lambda _: None)


def prices(unit: Unit) -> Request:
    assert unit.token is not None
    params = (
        ("token_id", unit.token), ("start", str(unit.start_s)), ("end", str(unit.end_s)),
        ("bucket_seconds", str(TIER_BY_STREAM[unit.stream].bucket_s)), ("limit", str(MAX_POINTS)),
    )
    return Request(PRICES_URL, params, _by_cursor(params))


def trades(condition: str, days: int) -> Request:
    """Both sides of every trade in a market, newest first: the feed takes no dates, so `days` is
    how far back the caller will follow it. A page is stored whole even if little of it is needed,
    so a short walk asks for small ones, but never for none: `days` is 0 if this machine's clock is
    behind Polymarket's, and an answer to `limit=0` looks like the end of the feed."""
    params = (
        ("condition", condition), ("taker_only", "false"),
        # left out, fills under 0.01 shares are hidden, and their transactions no longer add up
        ("filter_amount", "0.000001"), ("limit", str(min(MAX_FILLS, FILLS_PER_DAY * max(days, 1)))),
    )
    return Request(TRADES_URL, params, _by_cursor(params))


def _by_cursor(params: Params) -> Callable[[str], Params | None]:
    def following(text: str) -> Params | None:
        pagination = _page(text)["pagination"]
        if not pagination.get("has_more"):
            return None
        return (*params, ("cursor", str(pagination["next_cursor"])))

    return following


def _events(params: Params, since: date | None = None) -> Request:
    def following(text: str) -> Params | None:
        page = _page(text)
        listing, cursor = page["events"], page.get("next_cursor")
        if not cursor or not listing:
            return None
        if since is not None:
            days = [d for e in listing if (d := catalog.parse_day(e.get("closedTime"))) is not None]
            if days and min(days) < since:
                return None
        return (*params, ("after_cursor", str(cursor)))

    return Request(EVENTS_URL, params, following)


def _page(text: str) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(text))
