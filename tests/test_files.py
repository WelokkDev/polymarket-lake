from __future__ import annotations

from pathlib import Path

import pytest

from polymarket_lake.store.files import read_json, replacing, write_json


def test_a_file_is_replaced_whole_or_not_at_all(tmp_path: Path) -> None:
    path = tmp_path / "new folder" / "x.json"
    write_json(path, {"a": 1})
    with pytest.raises(RuntimeError), replacing(path) as tmp:
        tmp.write_text("half")
        raise RuntimeError
    assert read_json(path) == {"a": 1} and list(path.parent.iterdir()) == [path]
