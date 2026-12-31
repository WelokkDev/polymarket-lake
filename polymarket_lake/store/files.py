"""Hashes, JSON sidecars, and files and folders put in place whole or not at all."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import duckdb

from polymarket_lake.store import layout


def disk_full(e: Exception) -> bool:
    if isinstance(e, OSError):
        return e.errno in (errno.ENOSPC, errno.EDQUOT)
    return isinstance(e, duckdb.IOException) and "No space left" in str(e)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def sha256_file(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def combined(digests: Iterable[str]) -> str:
    """A unit's SHA-256, from those of its pages in order."""
    return sha256_text("".join(digests))


def read_json(path: Path) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(path.read_text(encoding="utf-8")))


def write_json(path: Path, obj: object) -> None:
    with replacing(path) as tmp:
        tmp.write_text(json.dumps(obj, separators=(",", ":")) + "\n", encoding="utf-8")


@contextmanager
def replacing(path: Path) -> Generator[Path]:
    """A temporary file that takes `path`'s place if the block ends well and is gone if it does not."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}")
    try:
        yield tmp
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


@contextmanager
def staged_folder(root: Path, final: Path, *, replace: bool = False) -> Generator[Path]:
    """A folder that becomes `final`, a folder of bronze or silver, if the block ends well and is
    gone if it does not. It is an error for `final` to exist already, unless it is to be replaced."""
    new, old = _staged(root, final, "new"), _staged(root, final, "old")
    if new.exists():
        shutil.rmtree(new)
    new.mkdir(parents=True)
    try:
        yield new
        final.parent.mkdir(parents=True, exist_ok=True)
        if replace and final.exists():
            os.rename(final, old)
        os.rename(new, final)
        if old.exists():
            shutil.rmtree(old)
    finally:
        if new.exists():
            shutil.rmtree(new)


def remove_folder(root: Path, folder: Path) -> None:
    """Out of sight in one step, then deleted."""
    old = _staged(root, folder, "old")
    old.parent.mkdir(parents=True, exist_ok=True)
    os.rename(folder, old)
    shutil.rmtree(old)


def _staged(root: Path, final: Path, kind: str) -> Path:
    layer, *place = final.relative_to(root).parts
    return layout.staging_dir(root, layer) / f"{'.'.join(place)}.{kind}-{os.getpid()}"
