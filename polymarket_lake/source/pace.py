"""One speed limit for every pull on this computer. Polymarket counts requests by internet address,
so pulls into several lakes at once share an allowance. They take turns through a small file.

The speed follows what Polymarket says. Told to slow down, all of them pause, go on at half the speed,
and climb back as long as it is not said again. A new pull finds the pause and the speed in the file.
How much is pulled, or of which markets, plays no part: only requests in a span of time are counted."""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path

from polymarket_lake.errors import PullRefused
from polymarket_lake.filelock import take
from polymarket_lake.times import Clock
from polymarket_lake.values import is_number, is_object

# At most. The published limits of what a pull asks for start at 10 a second (status, once a pull) and
# 20 (price history), and one pull waits for each answer before it asks again: more would gain nothing.
REQUESTS_PER_SECOND = 5.0
SLOWEST = 0.25  # requests a second
CLIMB = 0.5 / 60  # what each second without a refusal adds: from half speed to full in 5 minutes
LONGEST_PAUSE_S = 86_400.0
_LONGEST_QUEUE_S = 600.0  # a turn further off than this was written by a clock that has since been set back


class Paused(Exception):
    """Polymarket asked for a pause that is too long to wait out here."""

    def __init__(self, until_s: float) -> None:
        super().__init__(until_s)
        self.until_s = until_s


@dataclass
class _State:
    next_s: float = 0.0  # when the next request may go
    pause_s: float = 0.0  # no request before this
    speed: float = REQUESTS_PER_SECOND  # once the pause ends

    def speed_at(self, now: float) -> float:
        return min(REQUESTS_PER_SECOND, self.speed + max(0.0, now - self.pause_s) * CLIMB)


def shared_path() -> Path:
    return Path.home() / ".polymarket-lake" / "pace.json"


class Pace:
    def __init__(
        self, *, clock: Clock = time.time, sleep: Callable[[float], None] = time.sleep,
        log: Callable[[str], None] = lambda _: None, patience_s: float,
    ) -> None:
        """`patience_s`: the longest pause to wait out."""
        self._path = shared_path()
        self._clock = clock
        self._sleep = sleep
        self._log = log
        self._patience_s = patience_s

    def check(self) -> None:
        """Raises Paused if there is a pause too long to wait out."""
        with self._state() as state:
            if state.pause_s - self._clock() > self._patience_s:
                raise Paused(state.pause_s)

    def turn(self) -> None:
        """Return when the next request may be sent. Raises Paused if that is too long."""
        while True:
            with self._state() as state:
                now = self._clock()
                if state.pause_s <= now:
                    turn_s = max(now, state.next_s)
                    state.next_s = turn_s + 1 / state.speed_at(now)
                    break
                until_s, speed = state.pause_s, state.speed
            if until_s - now > self._patience_s:
                raise Paused(until_s)
            self._log(
                f"Polymarket asked for a pause: waiting {until_s - now:,.0f} s, "
                f"then going on at {speed:.2g} requests a second at first"
            )
            self._sleep(until_s - now)
        if turn_s > now:
            self._sleep(turn_s - now)

    def pause(self, seconds: float) -> float:
        """Have every pull wait this long and go on at half the speed. Returns when the pause ends: a
        longer one already asked for stays."""
        with self._state() as state:
            now = self._clock()
            if state.pause_s <= now:  # else another pull was told the same just before
                state.speed = max(SLOWEST, state.speed_at(now) / 2)
            state.pause_s = max(state.pause_s, now + min(seconds, LONGEST_PAUSE_S))
            return state.pause_s

    @contextmanager
    def _state(self) -> Generator[_State]:
        """What the file holds, while no other process can read or change it; written back at the end."""
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with self._path.open("a+b") as f:
                take(f, wait=True)
                f.seek(0)
                state = _read(f.read(), self._clock())
                yield state
                f.seek(0)
                f.truncate()
                f.write(json.dumps(asdict(state)).encode())
        except OSError as e:
            raise PullRefused(f"the speed limit all pulls share cannot be kept in {self._path}: {e}") from e


def _read(raw: bytes, now: float) -> _State:
    try:
        found: object = json.loads(raw)
    except ValueError:
        return _State()
    if not is_object(found):
        return _State()
    next_s, pause_s, speed = found.get("next_s"), found.get("pause_s"), found.get("speed")
    return _State(
        next_s if is_number(next_s) and next_s - now <= _LONGEST_QUEUE_S else 0.0,
        pause_s if is_number(pause_s) and pause_s - now <= LONGEST_PAUSE_S else 0.0,
        speed if is_number(speed) and SLOWEST <= speed <= REQUESTS_PER_SECOND else REQUESTS_PER_SECOND,
    )
