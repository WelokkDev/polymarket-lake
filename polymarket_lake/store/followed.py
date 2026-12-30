"""followed.json: what a sync settled that bronze cannot show, as one-off pulls had already taken the
days it wanted."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from polymarket_lake.store import layout
from polymarket_lake.store.files import read_json, write_json


@dataclass(frozen=True, slots=True)
class Followed:
    prices: frozenset[str] = frozenset()  # tokens of the markets it chose to follow
    fills: frozenset[str] = frozenset()
    through: date | None = None  # the last day whose 1-minute prices it found held for all it wanted


def read(root: Path) -> Followed:
    path = layout.followed_path(root)
    if not path.exists():
        return Followed()
    raw = read_json(path)
    through = raw["through"]
    return Followed(
        frozenset(map(str, raw["prices"])), frozenset(map(str, raw["fills"])),
        None if through is None else date.fromisoformat(through),
    )


def add(
    root: Path, known: Followed, *, prices: Collection[str] = (), fills: Collection[str] = (), through: date | None = None
) -> None:
    """`known`: what the file says now."""
    new = Followed(known.prices.union(prices), known.fills.union(fills), through or known.through)
    if new != known:
        write_json(layout.followed_path(root), {
            "prices": sorted(new.prices), "fills": sorted(new.fills),
            "through": None if new.through is None else new.through.isoformat(),
        })
