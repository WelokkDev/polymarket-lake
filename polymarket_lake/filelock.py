"""Locking a file between processes. The system drops the lock when its process ends, however it ends."""

from __future__ import annotations

import sys
from typing import IO

if sys.platform == "win32":
    import msvcrt

    def take(f: IO[bytes], *, wait: bool = False) -> None:
        """Lock the file, or raise OSError if another process has it. `wait`: until it lets go."""
        while True:
            try:
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_LOCK if wait else msvcrt.LK_NBLCK, 1)
                return
            except OSError:  # LK_LOCK gives up after 10 s
                if not wait:
                    raise
else:
    import fcntl

    def take(f: IO[bytes], *, wait: bool = False) -> None:
        """Lock the file, or raise OSError if another process has it. `wait`: until it lets go."""
        fcntl.flock(f.fileno(), fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
