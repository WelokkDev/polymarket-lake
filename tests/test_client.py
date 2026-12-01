from __future__ import annotations

from collections.abc import Callable

import httpx
import pytest

from polymarket_lake.source.client import ATTEMPTS, Client, RequestFailed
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
