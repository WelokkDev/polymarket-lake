"""Making one day of silver: a folder, as in FORMAT.md.

A day is written in .staging/silver/, read back, compared and checked against its bronze apart from
the SQL (checks.py), and only then takes its place. `PriceDays` and `MarketDays` are where the
tables differ: how their bronze is read, and how a day is checked."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path

import duckdb

from polymarket_lake import __version__
from polymarket_lake.silver import checks, transform
from polymarket_lake.silver.checks import NONE, MarketKey, Stats, Values, Window
from polymarket_lake.silver.inputs import FORMAT, Input, inputs_sha256
from polymarket_lake.silver.tables import PriceTable, Table
from polymarket_lake.silver.transform import Page
from polymarket_lake.store import layout, parquet
from polymarket_lake.store.files import sha256_file, staged_folder, write_json
from polymarket_lake.times import midnight
from polymarket_lake.values import is_list

COVERAGE = (
    ("market", "VARCHAR"), ("rows", "BIGINT"), ("first_s", "BIGINT"), ("last_s", "BIGINT"), ("sha256", "VARCHAR"),
)
_SHOWN = 3  # problems named when a day is refused


class SilverError(Exception):
    pass


class DayBuilder(ABC):
    """Builds the days of one table in `todo`, in order, on one connection."""

    def __init__(
        self, con: duckdb.DuckDBPyConnection, root: Path, table: Table, version: str, todo: Mapping[str, Sequence[Input]]
    ) -> None:
        self._con = con
        self._root = root
        self._table = table
        self._version = version
        self._todo = todo
        transform.prepare(con, table)

    def build(self, day: str, now_ms: int) -> tuple[int, int]:
        """Make the day and put it in place; returns its rows and bytes. If it cannot be made, what
        was there before stays."""
        inputs = self._todo[day]
        final = layout.silver_day_dir(self._root, self._table.name, day)
        with staged_folder(self._root, final, replace=True) as tmp:
            data, coverage = tmp / layout.DATA, tmp / layout.COVERAGE
            self._load(day, inputs)
            transform.run(self._con, self._table, day, inputs)
            self._write("out", day, data)
            stats, problems = self._check(day, inputs, data, self._stats(day, data))
            self._refuse(day, problems)
            self._cover(stats)
            self._write("coverage", day, coverage)
            rows = sum(s.rows for s in stats.values())
            write_json(
                tmp / layout.DAY,
                {
                    "format": FORMAT, "writer": f"polymarket-lake {__version__}", "engine": f"duckdb {duckdb.__version__}",
                    "table": self._table.name, "day": day, "transform": self._version,
                    "inputs_sha256": inputs_sha256(inputs), "inputs": len(inputs), "rows": rows, "markets": len(stats),
                    "data_sha256": sha256_file(data), "coverage_sha256": sha256_file(coverage), "created_ms": now_ms,
                },
            )
            size = sum(p.stat().st_size for p in tmp.iterdir())
        return rows, size

    @abstractmethod
    def _load(self, day: str, inputs: Sequence[Input]) -> None:
        """Have the bronze the day is made from ready for the transform and for `_check`."""

    @abstractmethod
    def _check(
        self, day: str, inputs: Sequence[Input], file: Path, found: dict[str, Stats]
    ) -> tuple[dict[str, Stats], list[str]]:
        """The stats to record, and how the file and the markets `found` in it differ from what
        checks.py works out from the same bronze."""

    def _read(self, day: str, inputs: Sequence[Input]) -> list[Page]:
        """The bronze rows of these inputs, which must be exactly the versions the manifest selects."""
        pages = transform.read(self._con, self._root, self._table, inputs)
        self._refuse(day, checks.inputs(pages, inputs))
        return pages

    def _refuse(self, day: str, problems: Sequence[str]) -> None:
        if problems:
            more = f" (and {len(problems) - _SHOWN} more)" if len(problems) > _SHOWN else ""
            raise SilverError(f"silver/{self._table.name}/day={day}: {'; '.join(problems[:_SHOWN])}{more}")

    def _write(self, name: str, day: str, file: Path) -> None:
        """Write the table `name` in `con` to the file, and compare what is read back."""
        meta = {
            "lake.format": FORMAT, "lake.table": self._table.name, "lake.day": day, "lake.transform": self._version,
        }
        parquet.copy_out(self._con, f"SELECT * FROM {name}", file, meta)
        if parquet.differing(self._con, name, file):
            self._refuse(day, [f"{file.name}: what was read back differs from what was written"])

    def _stats(self, day: str, file: Path) -> dict[str, Stats]:
        """Each market's rows in the file as written."""
        t = self._table
        span = f"min(s.{t.time}), max(s.{t.time})" if t.time else "NULL, NULL"
        order = ", ".join(f"s.{c}" for c in t.order)
        found = self._con.execute(
            f"SELECT s.{t.market}, count(*), {span}, sha256(string_agg({t.line}, chr(10) ORDER BY {order}, {t.line})) "
            f"FROM {parquet.read(file)} s GROUP BY 1"
        ).fetchall()
        if any(market is None for market, *_ in found):
            self._refuse(day, ["rows that name no market"])
        return {market: Stats(int(rows), first, last, str(digest)) for market, rows, first, last, digest in found}

    def _cover(self, stats: dict[str, Stats]) -> None:
        """Make the table `coverage`: a row per market."""
        rows = [(market, s.rows, s.first_s, s.last_s, s.sha256) for market, s in sorted(stats.items())]
        self._con.execute(f"CREATE OR REPLACE TEMP TABLE coverage ({parquet.declare(COVERAGE)})")
        self._con.execute(
            f"INSERT INTO coverage SELECT {', '.join(f'unnest(?::{kind}[])' for _, kind in COVERAGE)}",
            [[row[n] for row in rows] for n in range(len(COVERAGE))],
        )


class PriceDays(DayBuilder):
    """A price window covers up to 14 days. It is read once, parsed once in SQL and once in
    checks.py, and held until the last day in `todo` that needs it."""

    def __init__(
        self, con: duckdb.DuckDBPyConnection, root: Path, table: PriceTable, version: str,
        todo: Mapping[str, Sequence[Input]],
    ) -> None:
        super().__init__(con, root, table, version, todo)
        self._bucket_s = table.bucket_s
        self._windows: dict[str, Window] = {}  # by unit: those in the table `points`
        self._last = {i.unit: day for day, inputs in todo.items() for i in inputs}

    def build(self, day: str, now_ms: int) -> tuple[int, int]:
        try:
            return super().build(day, now_ms)
        finally:
            self._release([unit for unit in self._windows if self._last[unit] == day])

    def _load(self, day: str, inputs: Sequence[Input]) -> None:
        new = [i for i in inputs if i.unit not in self._windows]
        if new:
            found = checks.windows(self._read(day, new), self._bucket_s)
            transform.hold(self._con)
            self._windows |= found

    def _release(self, units: list[str]) -> None:
        if units:
            transform.release(self._con, units)
            for unit in units:
                del self._windows[unit]

    def _check(
        self, day: str, inputs: Sequence[Input], file: Path, found: dict[str, Stats]
    ) -> tuple[dict[str, Stats], list[str]]:
        sent, problems = checks.prices((self._windows[i.unit] for i in inputs), midnight(date.fromisoformat(day)))
        problems.extend(f"{token}: rows for a market no window covers" for token in found.keys() - sent.keys())
        problems.extend(
            f"{token}: {found.get(token, NONE)} in silver, {stats} in bronze"
            for token, stats in sorted(sent.items()) if found.get(token, NONE) != stats
        )
        return sent, problems  # a token whose window held no points is covered too, with 0 rows


class MarketDays(DayBuilder):
    """Each listing belongs to one day, so nothing is held from one day to the next."""

    _pages: list[Page]

    def _load(self, day: str, inputs: Sequence[Input]) -> None:
        self._pages = self._read(day, inputs)

    def _check(
        self, day: str, inputs: Sequence[Input], file: Path, found: dict[str, Stats]
    ) -> tuple[dict[str, Stats], list[str]]:
        sent, problems = checks.markets(self._pages)
        problems.extend(checks.differing(self._markets(file), sent))
        return found, problems

    def _markets(self, file: Path) -> dict[MarketKey, list[Values]]:
        """The markets in the file as written, in the form checks.py works them out in."""
        fields = ", ".join(
            f"strftime({c}, '{checks.STAMP}')" if c in checks.MARKET_TIMES else c for c in checks.MARKET_FIELDS
        )
        out: dict[MarketKey, list[Values]] = {}
        for listing, page, event, market, *values in self._con.execute(
            f"SELECT listing, page, event_id, market_id, {fields} FROM {parquet.read(file)}"
        ).fetchall():
            row = tuple(tuple(v) if is_list(v) else v for v in values)
            out.setdefault((listing, int(page), event, market), []).append(row)
        return out


def day_builder(
    con: duckdb.DuckDBPyConnection, root: Path, table: Table, version: str, todo: Mapping[str, Sequence[Input]]
) -> DayBuilder:
    if isinstance(table, PriceTable):
        return PriceDays(con, root, table, version, todo)
    return MarketDays(con, root, table, version, todo)
