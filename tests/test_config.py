from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from polymarket_lake import config
from polymarket_lake.config import load
from polymarket_lake.errors import ConfigError


@pytest.fixture(autouse=True)
def no_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("POLYMARKET_LAKE_PATH", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))


def write(tmp_path: Path, text: str) -> Path:
    p = tmp_path / "polymarket-lake.toml"
    p.write_text(text)
    return p


def test_the_example_file_loads() -> None:
    cfg = load(config.REPO_ROOT / "polymarket-lake.example.toml")
    assert cfg.keep_days == 7
    assert [w.tags for w in cfg.watches] == [("geopolitics",)]


def test_defaults(tmp_path: Path) -> None:
    cfg = load(write(tmp_path, '[watch.a]\ntags = ["x", "y"]\n[watch.b]\ntags = ["y"]\nmin_volume_24h = 0\n'))
    assert cfg.keep_days == 7
    assert cfg.root == tmp_path / "home" / ".polymarket-lake"
    assert [w.tags for w in cfg.watches] == [("x", "y"), ("y",)]
    assert [w.min_volume_24h for w in cfg.watches] == [1000.0, 0.0]
    assert [(w.prices, w.fills) for w in cfg.watches] == [(True, False)] * 2


def test_a_watch_can_start_on_a_day(tmp_path: Path) -> None:
    cfg = load(write(tmp_path, '[watch.a]\ntags = ["x"]\nfrom = 2026-10-01\n[watch.b]\ntags = ["x"]\n'))
    assert [w.first for w in cfg.watches] == [date(2026, 10, 1), None]


def test_a_relative_path_is_taken_from_the_config_folder(tmp_path: Path) -> None:
    assert load(write(tmp_path, 'data_path = "lake"')).root == (tmp_path / "lake").resolve()


def test_the_environment_wins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POLYMARKET_LAKE_PATH", str(tmp_path / "env"))
    assert load(write(tmp_path, 'data_path = "lake"')).root == (tmp_path / "env").resolve()


@pytest.mark.parametrize(("text", "want"), [("0", 0), ("30", 30), ('"forever"', None)])
def test_keep_days(tmp_path: Path, text: str, want: int | None) -> None:
    assert load(write(tmp_path, f"[landing]\nkeep_days = {text}\n")).keep_days == want


@pytest.mark.parametrize("text", ["-1", "1.5", "true", '"never"', '"7"', "[]"])
def test_a_bad_keep_days_is_refused(tmp_path: Path, text: str) -> None:
    with pytest.raises(ConfigError, match="keep_days"):
        load(write(tmp_path, f"[landing]\nkeep_days = {text}\n"))


@pytest.mark.parametrize(
    ("text", "match"),
    [
        ("data_path = 3", "data_path"),
        ('data_path = " "', "data_path"),
        ("datapath = 'x'", "unknown setting datapath"),
        ("[landing]\ndays = 3", "unknown setting days"),
        ("[watch.a]\ntags = []", "tags"),
        ("[watch.a]\ntags = 'geopolitics'", "tags"),
        ("[watch.a]\ntags = ['Geo Politics']", "tag slug"),
        ("[watch.a]\ntags = ['x']\nmin_volume_24h = nan", "min_volume_24h"),
        ("[watch.a]\ntags = ['x']\nmin_volume_24h = true", "min_volume_24h"),
        ("[watch.a]\ntags = ['x']\nprices = 'yes'", "prices"),
        ("[watch.a]\ntags = ['x']\nfills = 1", "fills"),
        ("[watch.a]\ntags = ['x']\nfrom = '2026-10-01'", "from must be a day without quotes"),
        ("[watch.a]\ntags = ['x']\nfrom = 2026-10-01T09:30:00Z", "from must be a day without quotes"),
        ("[watch.a]\ntags = ['x']\nlive = 'top'", "live is not built yet"),
        ("watch = 3", "watch"),
        ("not toml", "not valid TOML"),
    ],
)
def test_a_config_that_cannot_be_read_as_meant_is_refused(tmp_path: Path, text: str, match: str) -> None:
    with pytest.raises(ConfigError, match=match):
        load(write(tmp_path, text))


def test_a_named_config_must_exist(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="does not exist"):
        load(tmp_path / "nope.toml")
