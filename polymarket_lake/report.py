"""What every `pmlake` command returns."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


def size(n: float) -> str:
    for unit in ("B", "KB", "MB"):
        if n < 1024:
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.2f} GB"


@dataclass
class Report:
    payload: dict[str, Any]  # for --json
    lines: list[str]  # for a terminal
    ok: bool = True  # False if something needs attention
