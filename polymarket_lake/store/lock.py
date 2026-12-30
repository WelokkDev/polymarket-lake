from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from polymarket_lake.errors import LockHeld
from polymarket_lake.filelock import take
from polymarket_lake.store import layout


@contextmanager
def lock(root: Path) -> Generator[None]:
    """One writer per lake."""
    root.mkdir(parents=True, exist_ok=True)
    with layout.lock_path(root).open("a+b") as f:
        try:
            take(f)
        except OSError as e:
            raise LockHeld(f"another pmlake process is writing to {root}") from e
        f.truncate(0)
        f.write(str(os.getpid()).encode())
        f.flush()
        yield
