"""The errors a caller of this package can meet. Those a module raises only for its own package to
catch are defined where they are raised."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from polymarket_lake.query.answers import LatestMarket

_SHOWN = 10  # markets named when a name fits several


class LakeError(Exception):
    """What was asked is refused, and why. The base of all the others."""


# ---------- opening the lake ----------


class ConfigError(LakeError, ValueError):
    """The settings cannot be used."""


class BronzeError(LakeError):
    """Bronze does not hold what was asked for, or cannot be read or trusted."""


# ---------- asking it ----------


class NotFound(LakeError):
    """No market has that name."""


class Ambiguous(LakeError):
    """The name fits more than one market: those in `fits`."""

    def __init__(self, ref: str, fits: list[LatestMarket], why: str = "") -> None:
        names = "; ".join(f"{m.slug} ({m.question})" for m in fits[:_SHOWN])
        more = f" and {len(fits) - _SHOWN} more" if len(fits) > _SHOWN else ""
        super().__init__(f"{ref!r} fits {len(fits)} markets{why}: {names}{more}")
        self.fits = fits


class NotCovered(LakeError):
    """The lake does not hold that market's prices, or its fills, for that time."""


class TimeRefused(LakeError, ValueError):
    """The time does not name one instant."""


# ---------- writing to it ----------


class PullRefused(LakeError):
    """The pull asked for cannot be made."""


class LockHeld(LakeError):
    """Another process is writing to the lake."""
