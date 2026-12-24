from __future__ import annotations

from pathlib import Path

import pytest

from polymarket_lake.store.files import read_json, replacing, staged_folder, write_json


def test_a_file_is_replaced_whole_or_not_at_all(tmp_path: Path) -> None:
    path = tmp_path / "new folder" / "x.json"
    write_json(path, {"a": 1})
    with pytest.raises(RuntimeError), replacing(path) as tmp:
        tmp.write_text("half")
        raise RuntimeError
    assert read_json(path) == {"a": 1} and list(path.parent.iterdir()) == [path]


def test_a_folder_is_put_in_place_whole_or_not_at_all(tmp_path: Path) -> None:
    final = tmp_path / "silver" / "prices_1m" / "day=2030-03-19"

    def put(text: str, *, replace: bool, fail: bool = False) -> None:
        with staged_folder(tmp_path, final, replace=replace) as tmp:
            (tmp / "x").write_text(text)
            if fail:
                raise RuntimeError

    with pytest.raises(RuntimeError):
        put("half", replace=True, fail=True)
    assert not final.exists()
    put("first", replace=False)
    with pytest.raises(OSError):  # bronze is never overwritten
        put("second", replace=False)
    with pytest.raises(RuntimeError):
        put("half", replace=True, fail=True)
    assert (final / "x").read_text() == "first"
    put("second", replace=True)
    assert (final / "x").read_text() == "second"
    assert list((tmp_path / ".staging" / "silver").iterdir()) == []
