"""Where everything is under the lake's root."""

from __future__ import annotations

import re
from pathlib import Path

# the files of a part, and of the folder that holds it
DATA = "data.parquet"
PART = "part.json"
CHECKS = "checks.json"
SELECTION = "selection.json"
# the files of a silver day, beside its data.parquet
COVERAGE = "coverage.parquet"
DAY = "day.json"
_PART_DIR = re.compile(r"^part=([1-9][0-9]*)$")


def lock_path(root: Path) -> Path:
    return root / ".lock"


def staging_dir(root: Path, layer: str) -> Path:
    """Where a layer's folders are made before they are moved into place, and put before they are
    deleted: outside the layer, so that no glob over it finds one half made."""
    return root / ".staging" / layer


def followed_path(root: Path) -> Path:
    return root / "followed.json"


def landing_dir(root: Path) -> Path:
    return root / "landing"


def landing_files(root: Path) -> list[Path]:
    return sorted(landing_dir(root).glob("*/*/*.jsonl.gz"))


def ledger_path(root: Path, landing: Path) -> Path:
    return root / "ledger" / landing.relative_to(landing_dir(root)).with_suffix("").with_suffix(".json")


def unbuilt(root: Path) -> list[Path]:
    """Landing files not in bronze yet."""
    return [p for p in landing_files(root) if not ledger_path(root, p).exists()]


def bronze_dir(root: Path) -> Path:
    return root / "bronze"


def starts(root: Path, stream: str) -> list[str]:
    return sorted(p.name.removeprefix("start=") for p in (bronze_dir(root) / stream).glob("start=*"))


def start_dir(root: Path, stream: str, start: str) -> Path:
    return bronze_dir(root) / stream / f"start={start}"


def part_dir(root: Path, stream: str, start: str, part: int) -> Path:
    return start_dir(root, stream, start) / f"part={part}"


def parts(folder: Path) -> dict[int, Path]:
    """A start folder's parts by number, lowest first."""
    if not folder.exists():
        return {}
    found = {int(m.group(1)): p for p in folder.iterdir() if p.is_dir() and (m := _PART_DIR.match(p.name))}
    return dict(sorted(found.items()))


def all_parts(root: Path) -> list[Path]:
    return sorted(bronze_dir(root).glob("*/start=*/part=*"))


def unfinished_parts(root: Path) -> list[Path]:
    return sorted(staging_dir(root, "bronze").glob("*"))


def manifest_path(root: Path, stream: str) -> Path:
    return root / "manifest" / f"{stream}.parquet"


def silver_dir(root: Path) -> Path:
    return root / "silver"


def silver_table_dir(root: Path, table: str) -> Path:
    return silver_dir(root) / table


def silver_day_dir(root: Path, table: str, day: str) -> Path:
    return silver_table_dir(root, table) / f"day={day}"


def silver_days(root: Path, table: str) -> list[str]:
    return sorted(p.name.removeprefix("day=") for p in silver_table_dir(root, table).glob("day=*") if p.is_dir())


def silver_leftovers(root: Path) -> list[Path]:
    """Folders a silver build left behind when it was stopped part way."""
    return sorted(staging_dir(root, "silver").glob("*"))
