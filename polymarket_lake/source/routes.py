"""The requests a pull makes: where, with what, and what to ask for next."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from polymarket_lake.source import catalog
from polymarket_lake.source.client import Params
from polymarket_lake.units import TIER_BY_STREAM, Unit

EVENTS_URL = "https://gamma-api.polymarket.com/events/keyset"
PRICES_URL = "https://data-api.polymarket.com/v2/prices-history"
PAGE = 100
MAX_POINTS = 10_000
# both versions are asked for: the docs say Protocol V2 markets are left out otherwise
_VERSIONS = (("version", "v1"), ("version", "v2"))


@dataclass(frozen=True, slots=True)
class Request:
    url: str
    params: Params
    following: Callable[[str], Params | None]  # the next page's params; None: that was the last


def open_events(tag: str) -> Request:
    return _events((("tag_slug", tag), ("closed", "false"), ("limit", str(PAGE)), *_VERSIONS))


def closed_events(tag: str, since: datetime) -> Request:
    """Newest first, until a page reaches back past `since`."""
    return _events(
        (
            ("tag_slug", tag), ("closed", "true"), ("order", "closedTime"), ("ascending", "false"),
            ("limit", str(PAGE)), *_VERSIONS,
        ),
        since,
    )


def prices(unit: Unit) -> Request:
    assert unit.token is not None
    params = (
        ("token_id", unit.token), ("start", str(unit.start_s)), ("end", str(unit.end_s)),
        ("bucket_seconds", str(TIER_BY_STREAM[unit.stream].bucket_s)), ("limit", str(MAX_POINTS)),
    )

    def following(text: str) -> Params | None:
        pagination = _page(text)["pagination"]
        if not pagination.get("has_more"):
            return None
        return (*params, ("cursor", str(pagination["next_cursor"])))

    return Request(PRICES_URL, params, following)


def _events(params: Params, since: datetime | None = None) -> Request:
    def following(text: str) -> Params | None:
        page = _page(text)
        listing, cursor = page["events"], page.get("next_cursor")
        if not cursor or not listing:
            return None
        if since is not None:
            times = [t for e in listing if (t := catalog.parse_time(e.get("closedTime"))) is not None]
            if times and min(times) < since:
                return None
        return (*params, ("after_cursor", str(cursor)))

    return Request(EVENTS_URL, params, following)


def _page(text: str) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(text))
