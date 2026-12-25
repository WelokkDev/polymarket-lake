from __future__ import annotations

import os
import sys
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import IO

from polymarket_lake.errors import LockHeld
from polymarket_lake.store import layout

if sys.platform == "win32":
    import msvcrt

    def _take(f: IO[bytes]) -> None:
        msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
else:
    import fcntl

    def _take(f: IO[bytes]) -> None:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


@contextmanager
def lock(root: Path) -> Generator[None]:
    """One writer per lake. The system drops the lock when its process ends, however it ends."""
    root.mkdir(parents=True, exist_ok=True)
    with layout.lock_path(root).open("a+b") as f:
        try:
            _take(f)
        except OSError as e:
            raise LockHeld(f"another pmlake process is writing to {root}") from e
        f.truncate(0)
        f.write(str(os.getpid()).encode())
        f.flush()
        yield
