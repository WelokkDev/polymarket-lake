from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from polymarket_lake.store import manifest
from tests.fake import event, market
from tests.world import World


@pytest.fixture(scope="session", autouse=True)
def no_real_home(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    """For fixtures shared by several tests, which are made before `home` is."""
    with pytest.MonkeyPatch.context() as patch:
        folder = str(tmp_path_factory.mktemp("home"))
        patch.setenv("HOME", folder)
        patch.setenv("USERPROFILE", folder)
        yield


@pytest.fixture(autouse=True)
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A home of its own: the speed limit every pull shares is kept there."""
    folder = tmp_path / "home"
    monkeypatch.setenv("HOME", str(folder))
    monkeypatch.setenv("USERPROFILE", str(folder))
    return folder


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    w = World(tmp_path / "lake")
    w.poly.open = [event(1, market(1), market(2)), event(2, market(3, volume24hr=5.0))]
    yield w
    # whatever the test did: a manifest kept up to date step by step equals one worked out from scratch
    manifest.sync(w.root)
    assert manifest.issues(w.root) == []
