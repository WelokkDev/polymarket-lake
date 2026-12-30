from __future__ import annotations

import math
import os
import re
import tomllib
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from polymarket_lake.errors import ConfigError
from polymarket_lake.values import is_list, is_number, is_object, is_whole

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_NAME = "polymarket-lake.toml"
ENV_PATH = "POLYMARKET_LAKE_PATH"
DEFAULT_KEEP_DAYS = 7
DEFAULT_MIN_VOLUME = 1000.0
TAG = re.compile(r"^[a-z0-9][a-z0-9-]*$")


@dataclass(frozen=True, slots=True)
class Watch:
    """What to hold of the markets under some tags. Without days: each market from the day it is seen
    to trade enough until it closes, back to its start. With them: those days, of every market open on
    any of them, that traded enough in all: its volume on a day long gone is not known."""

    name: str
    tags: tuple[str, ...]
    prices: bool
    min_volume_24h: float
    fills: bool = False
    first: date | None = None
    last: date | None = None
    once: bool = False  # from a command, not the settings; without days, it takes the markets open now


@dataclass(frozen=True, slots=True)
class Config:
    root: Path
    keep_days: int | None  # None: forever
    watches: tuple[Watch, ...]
    source: Path | None


def config_path() -> Path:
    # an installed copy has no checkout: its parent folder is site-packages
    in_checkout = (REPO_ROOT / "pyproject.toml").is_file()
    return REPO_ROOT / CONFIG_NAME if in_checkout else Path.home() / ".polymarket-lake" / CONFIG_NAME


def load(path: Path | None = None) -> Config:
    source = path if path is not None else config_path()
    values: dict[str, object] = {}
    found = source.is_file()
    if found:
        try:
            values = tomllib.loads(source.read_text(encoding="utf-8"))
        except tomllib.TOMLDecodeError as e:
            raise ConfigError(f"{source} is not valid TOML: {e}") from e
    elif path is not None:
        raise ConfigError(f"{source} does not exist")
    _known(values, {"data_path", "landing", "watch"}, str(source))
    return Config(
        root=_root(values.get("data_path"), source),
        keep_days=_keep_days(values.get("landing"), source),
        watches=_watches(values.get("watch"), source),
        source=source if found else None,
    )


def _known(table: dict[str, object], allowed: set[str], where: str) -> None:
    unknown = sorted(table.keys() - allowed)
    if unknown:
        raise ConfigError(f"{where}: unknown setting {', '.join(unknown)} (known: {', '.join(sorted(allowed))})")


def _table(value: object, where: str) -> dict[str, object]:
    if not is_object(value):
        raise ConfigError(f"{where} must be a table")
    return value


def _root(value: object, source: Path) -> Path:
    env = os.environ.get(ENV_PATH)
    if env:
        return Path(env).expanduser().resolve()
    if value is None:
        return Path.home() / ".polymarket-lake"
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{source}: data_path must be a non-empty string")
    return (source.parent / Path(value).expanduser()).resolve()


def _keep_days(value: object, source: Path) -> int | None:
    if value is None:
        return DEFAULT_KEEP_DAYS
    table = _table(value, f"{source}: [landing]")
    _known(table, {"keep_days"}, f"{source}: [landing]")
    days = table.get("keep_days", DEFAULT_KEEP_DAYS)
    if days == "forever":
        return None
    if not is_whole(days) or days < 0:
        raise ConfigError(f'{source}: keep_days must be a whole number of days, 0 or more, or "forever"; got {days!r}')
    return days


def _watches(value: object, source: Path) -> tuple[Watch, ...]:
    if value is None:
        return ()
    out: list[Watch] = []
    for name, raw in _table(value, f"{source}: [watch]").items():
        where = f"{source}: [watch.{name}]"
        table = _table(raw, where)
        if "live" in table:
            raise ConfigError(f"{where}: live is not built yet")
        _known(table, {"tags", "prices", "fills", "min_volume_24h", "from"}, where)
        tags = table.get("tags")
        if not is_list(tags) or not tags:
            raise ConfigError(f"{where}: tags must be a non-empty list of tag slugs")
        slugs: list[str] = []
        for t in tags:
            if not isinstance(t, str) or not TAG.match(t):
                raise ConfigError(f"{where}: {t!r} is not a tag slug")
            slugs.append(t)
        prices, fills = _flag(table, "prices", True, where), _flag(table, "fills", False, where)
        volume = table.get("min_volume_24h", DEFAULT_MIN_VOLUME)
        if not is_number(volume) or not math.isfinite(volume) or volume < 0:
            raise ConfigError(f"{where}: min_volume_24h must be a number, 0 or more")
        first = table.get("from")
        if first is not None and (not isinstance(first, date) or isinstance(first, datetime)):
            raise ConfigError(f"{where}: from must be a day without quotes, as in from = 2026-10-01")
        out.append(Watch(name, tuple(slugs), prices, float(volume), fills, first))
    return tuple(out)


def _flag(table: dict[str, object], name: str, default: bool, where: str) -> bool:
    value = table.get(name, default)
    if not isinstance(value, bool):
        raise ConfigError(f"{where}: {name} must be true or false")
    return value
