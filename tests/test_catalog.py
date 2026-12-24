from __future__ import annotations

import json

from polymarket_lake.source import catalog
from tests.fake import event, market


def test_a_market_not_yet_deployed_is_skipped_not_keyed_by_its_empty_condition() -> None:
    page = {"events": [event(1, market(1), market(2, conditionId=""), market(3, conditionId=""))]}
    snap = catalog.parse([json.dumps(page)])
    assert list(snap.markets) == ["0xc1"]
    assert snap.skipped == 2
