"""Where everything is under the lake's root."""

from __future__ import annotations

import re
from pathlib import Path

# the files of a part, and of the folder that holds it
DATA = "data.parquet"
PART = "part.json"
CHECKS = "checks.json"
SELECTION = "selection.json"
_PART_DIR = re.compile(r"^part=([1-9][0-9]*)$")


def lock_path(root: Path) -> Path:
    return root / ".lock"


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


def parts(folder: Path) -> dict[int, Path]:
    """A start folder's parts by number, lowest first."""
    if not folder.exists():
        return {}
    found = {int(m.group(1)): p for p in folder.iterdir() if p.is_dir() and (m := _PART_DIR.match(p.name))}
    return dict(sorted(found.items()))


def all_parts(root: Path) -> list[Path]:
    return sorted(bronze_dir(root).glob("*/start=*/part=*"))


def unfinished_parts(root: Path) -> list[Path]:
    return sorted(bronze_dir(root).glob("*/start=*/.part=*"))


def manifest_path(root: Path, stream: str) -> Path:
    return root / "manifest" / f"{stream}.parquet"
