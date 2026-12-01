"""Hashes, JSON sidecars, and files replaced whole or not at all."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast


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
