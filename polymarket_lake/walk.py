"""Cutting one market's trade feed into windows of whole UTC days.

The feed comes newest first and cannot be asked for by date, so a pull follows it from the top down
to the oldest day it is missing. A window is closed when the feed passes its first midnight, or
earlier, at the last midnight passed, once it has grown to WINDOW_BYTES.

Pages do not end at midnights. A window keeps every page with one of its fills and, at each end, the
page that reaches past it (or the end of the feed), so what is stored shows by itself that nothing
between is missing. A page across a boundary is therefore stored in both windows."""

from __future__ import annotations

from dataclasses import dataclass

from polymarket_lake.plan import Walk
from polymarket_lake.source.client import Params
from polymarket_lake.source.trades import FeedPage
from polymarket_lake.times import ONE_DAY, day_of, midnight
from polymarket_lake.units import Unit, fill_unit

WINDOW_BYTES = 16 << 20  # what a pull holds in memory, and silver reads at once


@dataclass(frozen=True, slots=True)
class Kept:
    """One answer, with the request it answers."""

    params: Params
    recv_ms: int
    page: FeedPage


@dataclass(frozen=True, slots=True)
class Window:
    unit: Unit
    pages: list[Kept]


class Cutter:
    def __init__(self, walk: Walk) -> None:
        self._market, self._asked = walk.market, walk.asked
        self._runs = [(midnight(first), midnight(last + ONE_DAY)) for first, last in walk.runs]  # newest first
        self._kept: list[Kept] = []

    @property
    def finished(self) -> bool:
        return not self._runs

    def add(self, answer: Kept) -> list[Window]:
        """Take the feed's next page; returns the windows it completes."""
        page = answer.page
        self._kept.append(answer)
        done: list[Window] = []
        while self._runs:
            start_s, end_s = self._runs[0]
            self._forget_before(end_s)
            if page.last or (page.oldest_s is not None and page.oldest_s < start_s):
                done.append(self._window(start_s, end_s))
                self._runs.pop(0)
                continue
            if page.oldest_s is not None and sum(len(k.page.text) for k in self._kept) >= WINDOW_BYTES:
                cut = midnight(day_of(page.oldest_s) + ONE_DAY)  # every fill since then has been seen
                if cut < end_s:
                    done.append(self._window(cut, end_s))
                    self._runs[0] = (start_s, cut)
                    continue
            break
        return done

    def rest(self) -> Window:
        """The window being filled, for a walk that stopped early."""
        return self._window(*self._runs[0])

    def _forget_before(self, end_s: int) -> None:
        """Drop the pages above the last one that reaches past the window's end."""
        above = [n for n, k in enumerate(self._kept) if k.page.newest_s is not None and k.page.newest_s >= end_s]
        if above:
            del self._kept[: above[-1]]

    def _window(self, start_s: int, end_s: int) -> Window:
        unit = fill_unit(self._market.token, self._market.condition, start_s, end_s, self._asked)
        return Window(unit, list(self._kept))
