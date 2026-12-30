"""The data API's trade feed: one market's fills, newest first."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from polymarket_lake.units import PERSONAL

# A personal field, with one comma beside it. In JSON text `"name":` can only be a key: a quote
# inside a string is written \".
_FIELD = rf'"(?:{"|".join(PERSONAL)})"\s*:\s*(?:"(?:[^"\\]|\\.)*"|null)'
BLOCK_S = 3  # Polygon makes a block about every 2 seconds
_PERSONAL = re.compile(rf",\s*{_FIELD}|{_FIELD}\s*,?")


@dataclass(frozen=True, slots=True)
class FeedPage:
    text: str  # as received, without the personal fields
    newest_s: int | None  # when its first and last fills were made; None if it has none
    oldest_s: int | None
    last: bool  # the feed ends here


def read(text: str) -> FeedPage:
    """Raises ValueError if the answer cannot be read, or not with certainty cleared of personal
    fields. Its text must then not be stored."""
    kept = _PERSONAL.sub("", text)
    try:
        sent = _load(text)
        rows = cast(list[dict[str, Any]], sent["data"])
        for row in rows:
            for name in PERSONAL:
                row.pop(name, None)
        if _load(kept) != sent:
            raise ValueError("its personal fields could not be taken out")
        times = [int(row["timestamp"]) for row in rows]
        more = bool(sent["pagination"]["has_more"])
    except (KeyError, TypeError, AttributeError) as e:
        raise ValueError(f"not a page of trades ({type(e).__name__}: {e})") from e
    return FeedPage(kept, times[0] if times else None, times[-1] if times else None, not more)


def _load(text: str) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(text, parse_float=str))  # numbers compared as written


def served_until(text: str) -> float:
    """The instant up to which the feed is complete, from the API's own report on its freshness.
    `serving` is how old the feed is, and cannot see that one contract's events are still being read
    in; `ingestion` says how many blocks the furthest behind is. Raises ValueError if it does not say."""
    try:
        data = json.loads(text)["data"]
        at = datetime.fromisoformat(data["computed_at"])
        lag_s, ingestion = float(data["serving"]["lag_seconds"]), data["ingestion"]
        if not ingestion["cursors"]:
            raise ValueError("no freshness in the answer: it follows no contract")
        worst = ingestion["most_lagged"]
        return at.timestamp() - lag_s - (int(worst["behind_max"]) * BLOCK_S if worst is not None else 0)
    except (KeyError, TypeError) as e:
        raise ValueError(f"no freshness in the answer ({type(e).__name__}: {e})") from e
