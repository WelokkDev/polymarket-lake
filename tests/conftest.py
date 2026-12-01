from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from polymarket_lake.store import manifest
from tests.fake import event, market
from tests.world import World


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    w = World(tmp_path / "lake")
    w.poly.open = [event(1, market(1), market(2)), event(2, market(3, volume24hr=5.0))]
    yield w
    # whatever the test did: a manifest kept up to date step by step equals one worked out from scratch
    manifest.sync(w.root)
    assert manifest.issues(w.root) == []
