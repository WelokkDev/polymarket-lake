from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest

from polymarket_lake.source import pace
from polymarket_lake.source.client import ATTEMPTS, Client, RequestFailed, ToldToStop
from tests.fake import Clock


def client(clock: Clock, handler: Callable[[httpx.Request], httpx.Response]) -> Client:
    return Client(httpx.Client(transport=httpx.MockTransport(handler)), clock=clock, sleep=clock.sleep)


def test_requests_are_paced() -> None:
    clock = Clock(0)
    c = client(clock, lambda _: httpx.Response(200, text="{}"))
    for _ in range(11):
        c.get("https://x.test/a", ())
    assert clock.now == pytest.approx(2.0)


def test_the_user_agent_is_generic() -> None:
    seen: list[str] = []

    def handler(r: httpx.Request) -> httpx.Response:
        seen.append(r.headers["user-agent"])
        return httpx.Response(200, text="{}")

    client(Clock(), handler).get("https://x.test/a", ())
    assert seen[0].startswith("python-httpx/")


def test_retry_after_is_honoured() -> None:
    clock = Clock(0)
    answers = [httpx.Response(429, headers={"retry-after": "17"}), httpx.Response(200, text="ok")]
    assert client(clock, lambda _: answers.pop(0)).get("https://x.test/a", ()).text == "ok"
    assert clock.now >= 17


def refusing(asked: list[float], clock: Clock, *, headers: dict[str, str] | None = None, times: int = 10**9) -> Client:
    """A client of a site that answers this many requests with 429."""

    def handler(_: httpx.Request) -> httpx.Response:
        asked.append(clock.now)
        return httpx.Response(429, headers=headers) if len(asked) <= times else httpx.Response(200, text="ok")

    return client(clock, handler)


def test_told_to_slow_down_for_good_it_stops_after_three_tries() -> None:
    clock, asked = Clock(1000), list[float]()
    with pytest.raises(ToldToStop, match="run the same command again after"):
        refusing(asked, clock).get("https://x.test/a", ())
    assert asked == [1000, 1010, 1040]


def test_a_short_retry_after_does_not_use_up_the_tries() -> None:
    clock, asked = Clock(1000), list[float]()
    with pytest.raises(ToldToStop):
        refusing(asked, clock, headers={"retry-after": "1"}).get("https://x.test/a", ())
    assert asked == [1000, 1010, 1040]


def test_the_next_pull_waits_out_the_pause_too() -> None:
    clock, asked = Clock(1000), list[float]()
    with pytest.raises(ToldToStop):
        refusing(asked, clock, times=3).get("https://x.test/a", ())
    assert refusing(asked, clock, times=3).get("https://x.test/a", ()).text == "ok"
    assert asked[3] == 1040 + 300


def test_a_long_pause_stops_this_pull_and_any_other_until_it_ends() -> None:
    clock, asked = Clock(1000), list[float]()
    for _ in range(5):
        with pytest.raises(ToldToStop) as e:
            refusing(asked, clock, headers={"retry-after": "3600"}, times=1).get("https://x.test/a", ())
        assert e.value.until_s == 4600
    assert asked == [1000] and clock.now == 1000
    clock.now = 4600
    assert refusing(asked, clock, times=1).get("https://x.test/a", ()).text == "ok"


def test_told_to_slow_down_it_goes_on_at_half_the_speed_and_climbs_back() -> None:
    clock, asked = Clock(1000), list[float]()
    c = refusing(asked, clock, times=1)

    def gap() -> float:
        for _ in range(2):
            c.get("https://x.test/a", ())
        return asked[-1] - asked[-2]

    assert gap() == pytest.approx(0.4, abs=0.01)  # 2.5 a second
    clock.now += 150
    assert gap() == pytest.approx(1 / 3.75, abs=0.01)
    clock.now += 600
    assert gap() == pytest.approx(0.2)


def test_two_pulls_told_the_same_slow_down_once() -> None:
    clock = Clock(1000)
    a, b = (pace.Pace(clock=clock, sleep=clock.sleep, patience_s=300) for _ in range(2))
    a.pause(10)
    b.pause(10)
    assert json.loads(pace.shared_path().read_text())["speed"] == 2.5


def test_pulls_share_one_speed() -> None:
    clock, asked = Clock(0), list[float]()
    pulls = [refusing(asked, clock, times=0) for _ in range(4)]
    for _ in range(5):
        for c in pulls:
            c.get("https://x.test/a", ())
    assert asked[-1] == pytest.approx(19 / 5)


def test_processes_share_one_speed(home: Path) -> None:
    one = (
        "import time; from polymarket_lake.source.pace import Pace\n"
        "p = Pace(patience_s=1)\nfor _ in range(5): p.turn(); print(time.time())"
    )
    running = [subprocess.Popen([sys.executable, "-c", one], stdout=subprocess.PIPE, text=True) for _ in range(3)]
    at = sorted(float(line) for p in running for line in p.communicate()[0].split())
    assert len(at) == 15 and at[-1] - at[0] >= 14 / 5 - 0.1


@pytest.mark.parametrize("found", ["", "{", "[]", '{"next_s": "x"}', '{"next_s": 9e9, "pause_s": 9e9, "speed": 0}'])
def test_a_file_that_makes_no_sense_does_not_hold_a_pull_up(found: str) -> None:
    pace.shared_path().parent.mkdir(parents=True)
    pace.shared_path().write_text(found, encoding="utf-8")
    clock, asked = Clock(1000), list[float]()
    refusing(asked, clock, times=0).get("https://x.test/a", ())
    assert asked == [1000]


def test_server_errors_are_retried_then_given_up() -> None:
    calls: list[int] = []

    def handler(_: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(503, text="down")

    with pytest.raises(RequestFailed, match="503") as e:
        client(Clock(), handler).get("https://x.test/a", ())
    assert len(calls) == ATTEMPTS
    assert e.value.status == 503


def test_a_network_failure_is_retried() -> None:
    calls: list[int] = []

    def handler(r: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) < 3:
            raise httpx.ConnectError("no network", request=r)
        return httpx.Response(200, text="ok")

    assert client(Clock(), handler).get("https://x.test/a", ()).text == "ok"


def test_a_rejected_request_is_not_retried() -> None:
    calls: list[int] = []

    def handler(_: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(400, text="bad token")

    with pytest.raises(RequestFailed, match="bad token"):
        client(Clock(), handler).get("https://x.test/a", ())
    assert len(calls) == 1


def test_a_body_that_is_not_utf8_fails() -> None:
    with pytest.raises(RequestFailed, match="UTF-8"):
        client(Clock(), lambda _: httpx.Response(200, content=b"\xff\xfe")).get("https://x.test/a", ())
