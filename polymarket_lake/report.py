"""What every `pmlake` command returns."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class Report:
    payload: dict[str, Any]  # for --json
    lines: list[str]  # for a terminal
    ok: bool = True  # False if something needs attention
