"""Making one day of silver: a folder, as in FORMAT.md.

A day is written in .staging/silver/, read back, compared and checked against its bronze apart from
the SQL (checks.py), and only then takes its place. `PriceDays`, `FillDays` and `MarketDays` are
where the tables differ: how their bronze is read, and how a day is checked."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from datetime import date
from itertools import batched
from pathlib import Path

import duckdb

from polymarket_lake.silver import checks, transform
from polymarket_lake.silver.checks import NONE, MarketKey, Stats, Values, Window
from polymarket_lake.silver.inputs import FORMAT, Input, inputs_sha256
from polymarket_lake.silver.tables import COVERAGE, FILL_TABLE, PriceTable, Table
from polymarket_lake.silver.transform import Page
from polymarket_lake.store import layout, parquet
from polymarket_lake.store.files import sha256_file, staged_folder, write_json
from polymarket_lake.times import midnight
from polymarket_lake.values import is_list
from polymarket_lake.version import __version__

_SHOWN = 3  # problems named when a day is refused


class SilverError(Exception):
    pass


class DayBuilder(ABC):
    """Builds the days of one table in `todo`, in order, on one connection."""

    _slices = 1  # how many groups of markets a day is compared and fingerprinted in, to bound memory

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
            self._make(day, inputs)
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
    def _make(self, day: str, inputs: Sequence[Input]) -> None:
        """Leave the day's rows in table `out`, in file order."""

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
        market = self._table.market if name == "out" else "market"
        if any(parquet.differing(self._con, name, file, where) for where in self._sliced(market)):
            self._refuse(day, [f"{file.name}: what was read back differs from what was written"])

    def _sliced(self, market: str) -> list[str]:
        """SQL conditions that each pick a group of markets, and together every row."""
        return [f"coalesce(hash({market}) % {self._slices}, 0) = {n}" for n in range(self._slices)]

    def _stats(self, day: str, file: Path) -> dict[str, Stats]:
        """Each market's rows in the file as written."""
        t = self._table
        span = f"min(s.{t.time}), max(s.{t.time})" if t.time else "NULL, NULL"
        order = ", ".join(f"s.{c}" for c in t.order)
        found = [
            row for where in self._sliced(f"s.{t.market}") for row in self._con.execute(
                f"SELECT s.{t.market}, count(*), {span}, sha256(string_agg({t.line}, chr(10) ORDER BY {order}, {t.line})) "
                f"FROM {parquet.read(file)} s WHERE {where} GROUP BY 1"
            ).fetchall()
        ]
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


class WindowDays(DayBuilder):
    """For tables made from windows of several days. A window is read once, parsed once in SQL and
    once in checks.py, and held until the last day in `todo` that needs it."""

    _kept: str  # the transform's table of rows held
    _at_once: int  # windows whose answers are in memory together

    def __init__(
        self, con: duckdb.DuckDBPyConnection, root: Path, table: Table, version: str,
        todo: Mapping[str, Sequence[Input]],
    ) -> None:
        super().__init__(con, root, table, version, todo)
        self._windows: dict[str, Window] = {}  # by unit: those in the table `_kept`
        self._last = {i.unit: day for day, inputs in todo.items() for i in inputs}

    @abstractmethod
    def _parse(self, pages: list[Page]) -> dict[str, Window]:
        """What checks.py makes of the windows in these rows."""

    def build(self, day: str, now_ms: int) -> tuple[int, int]:
        try:
            return super().build(day, now_ms)
        finally:
            self._release([unit for unit in self._windows if self._last[unit] == day])

    def _make(self, day: str, inputs: Sequence[Input]) -> None:
        for new in batched([i for i in inputs if i.unit not in self._windows], self._at_once):
            found = self._parse(self._read(day, new))
            transform.hold(self._con, self._kept)
            self._windows |= found
        transform.run(self._con, self._table, day, inputs)

    def _release(self, units: list[str]) -> None:
        if units:
            transform.release(self._con, self._kept, units)
            for unit in units:
                del self._windows[unit]

    def _check(
        self, day: str, inputs: Sequence[Input], file: Path, found: dict[str, Stats]
    ) -> tuple[dict[str, Stats], list[str]]:
        sent, problems = checks.on_day((self._windows[i.unit] for i in inputs), midnight(date.fromisoformat(day)))
        problems.extend(f"{market}: rows for a market no window covers" for market in found.keys() - sent.keys())
        problems.extend(
            f"{market}: {found.get(market, NONE)} in silver, {stats} in bronze"
            for market, stats in sorted(sent.items()) if found.get(market, NONE) != stats
        )
        return sent, problems  # a market whose window held nothing is covered too, with 0 rows


class PriceDays(WindowDays):
    _kept = "points"
    _at_once = 1000

    def __init__(
        self, con: duckdb.DuckDBPyConnection, root: Path, table: PriceTable, version: str,
        todo: Mapping[str, Sequence[Input]],
    ) -> None:
        super().__init__(con, root, table, version, todo)
        self._bucket_s = table.bucket_s

    def _parse(self, pages: list[Page]) -> dict[str, Window]:
        return checks.windows(pages, self._bucket_s)


class FillDays(WindowDays):
    _kept = "held"
    _at_once = 16  # each can be as large as walk.WINDOW_BYTES

    def _parse(self, pages: list[Page]) -> dict[str, Window]:
        return checks.fills(pages)


class MarketDays(DayBuilder):
    """Each listing belongs to one day, so nothing is held from one day to the next. Its bronze is read
    twice, a few units at a time, as a day's listings can be too large for memory."""

    _at_once = 1  # units, each about as large as walk.WINDOW_BYTES

    def _make(self, day: str, inputs: Sequence[Input]) -> None:
        self._con.execute("CREATE OR REPLACE TEMP TABLE listed AS SELECT * FROM silver WHERE false")
        for some in batched(inputs, self._at_once):
            self._read(day, some)
            self._con.execute("INSERT INTO listed SELECT * FROM silver")
        order = ", ".join(self._table.order)
        self._con.execute(f"CREATE OR REPLACE TEMP TABLE out AS SELECT * FROM listed ORDER BY {order}")
        self._con.execute("DROP TABLE listed")
        self._slices = 1 + len(inputs) // 8

    def _check(
        self, day: str, inputs: Sequence[Input], file: Path, found: dict[str, Stats]
    ) -> tuple[dict[str, Stats], list[str]]:
        problems: list[str] = []
        for some in batched(inputs, self._at_once):
            sent, wrong = checks.markets(self._read(day, some))
            problems += wrong + checks.differing(self._markets(file, [i.unit for i in some]), sent)
        extra = self._con.execute(
            f"SELECT DISTINCT listing FROM {parquet.read(file)} WHERE listing NOT IN (SELECT unnest(?::VARCHAR[]))",
            [[i.unit for i in inputs]],
        ).fetchall()
        problems.extend(f"{listing}: rows from a listing the day is not made from" for (listing,) in extra)
        return found, problems

    def _markets(self, file: Path, units: list[str]) -> dict[MarketKey, list[Values]]:
        """These listings' markets in the file as written, in the form checks.py works them out in."""
        fields = ", ".join(
            f"strftime({c}, '{checks.STAMP}')" if c in checks.MARKET_TIMES else c for c in checks.MARKET_FIELDS
        )
        out: dict[MarketKey, list[Values]] = {}
        for listing, page, event, market, *values in self._con.execute(
            f"SELECT listing, page, event_id, market_id, {fields} FROM {parquet.read(file)} "
            "WHERE listing IN (SELECT unnest(?::VARCHAR[]))",
            [units],
        ).fetchall():
            row = tuple(tuple(v) if is_list(v) else v for v in values)
            out.setdefault((listing, int(page), event, market), []).append(row)
        return out


def day_builder(
    con: duckdb.DuckDBPyConnection, root: Path, table: Table, version: str, todo: Mapping[str, Sequence[Input]]
) -> DayBuilder:
    if isinstance(table, PriceTable):
        return PriceDays(con, root, table, version, todo)
    if table.name == FILL_TABLE.name:
        return FillDays(con, root, table, version, todo)
    return MarketDays(con, root, table, version, todo)
