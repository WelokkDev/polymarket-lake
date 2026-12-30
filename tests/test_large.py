"""Pulls that Polymarket refuses, or that cannot reach it."""

from __future__ import annotations

import httpx
import pytest

from polymarket_lake.errors import PullRefused
from polymarket_lake.plan import Once
from tests.world import World


def test_told_to_slow_down_for_good_a_pull_stops_and_the_next_goes_on(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    answer, refused = world.poly.handle, 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal refused
        if len(world.poly.asked) >= 8 and refused < 3:
            refused += 1
            return httpx.Response(429, text="Too Many Requests")
        return answer(request)

    monkeypatch.setattr(world.poly, "handle", handle)
    r = world.pull()
    assert refused == 3 and r.stopped is not None and "asks for a pause" in r.stopped and len(r.failed) == 1
    before = world.clock.now
    again = world.pull()
    assert again.stopped is None and again.failed == [] and world.clock.now - before >= 300
    assert 0 < sum(again.wanted.values()) < sum(r.wanted.values())


def test_pulls_in_a_loop_during_a_long_pause_ask_and_leave_nothing(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    asked = 0

    def handle(_: httpx.Request) -> httpx.Response:
        nonlocal asked
        asked += 1
        return httpx.Response(429, headers={"retry-after": "3600"})

    monkeypatch.setattr(world.poly, "handle", handle)
    for _ in range(3):
        r = world.pull()
        assert r.stopped is not None and "asks for a pause" in r.stopped
    assert asked == 1 and len(list((world.root / "landing").rglob("*.jsonl.gz"))) == 1


@pytest.mark.parametrize("once", [None, Once(markets=("will-1-happen",))])
def test_no_internet_is_said_and_the_tag_not_blamed(
    world: World, monkeypatch: pytest.MonkeyPatch, once: Once | None
) -> None:
    def offline(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("nodename nor servname provided", request=request)

    monkeypatch.setattr(world.poly, "handle", offline)
    with pytest.raises(PullRefused, match=r"no answer from gamma-api\.polymarket\.com .*is this computer online"):
        world.pull(once=once)
