"""A lake, the made-up Polymarket it pulls from, and ways to look at what it holds."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb

from polymarket_lake.config import Config, Watch
from polymarket_lake.plan import Once
from polymarket_lake.pull import Puller, PullResult
from polymarket_lake.store import clean, held, layout
from polymarket_lake.store.landing import LandingReader
from polymarket_lake.times import day_of
from tests.fake import NOON, Clock, FakePolymarket

YESTERDAY = (day_of(NOON) - timedelta(days=1)).isoformat()


def watching_fills(root: Path, *, prices: bool = True) -> Config:
    return Config(root, 7, (Watch("g", ("geo",), prices, 1000.0, True),), None)


class World:
    def __init__(self, root: Path) -> None:
        self.clock = Clock()
        self.poly = FakePolymarket(self.clock)
        self.cfg = Config(root, 7, (Watch("g", ("geo",), True, 1000.0),), None)
        self.root = root

    def pull(
        self, *, repull_day: date | None = None, fresh_catalog: bool = False, once: Once | None = None
    ) -> PullResult:
        puller = Puller(self.cfg, self.poly.client(), once=once, clock=self.clock)
        return puller.run(repull_day=repull_day, fresh_catalog=fresh_catalog)

    def repull(self) -> PullResult:
        """Ask again for yesterday's 1-minute prices, a minute later, and get another answer."""
        self.poly.price = 0.75
        self.clock.now += 60
        return self.pull(repull_day=date.fromisoformat(YESTERDAY))

    def select_second_answer(self) -> str:
        """After `repull`: have readers use the new answer for one market. Returns its unit."""
        uid = next(iter(held.selected(self.root, "prices_1m", YESTERDAY)))
        held.select(self.root, uid, YESTERDAY, 2)
        return uid

    def now_ms(self) -> int:
        return int(self.clock.now * 1000)

    def clean(self, keep_days: int | None = 7) -> list[clean.Verdict]:
        return clean.clean(self.root, keep_days, self.now_ms())

    def tokens(self, start: str = YESTERDAY) -> set[str | None]:
        """Whose 1-minute prices are held for a day."""
        return {s.unit.token for s in held.selected(self.root, "prices_1m", start).values()}

    def parts(self) -> list[Path]:
        return sorted((self.root / "bronze").glob("*/start=*/part=*"))


def bronze_payloads(root: Path) -> set[tuple[str, int, str]]:
    con = duckdb.connect()
    rows = con.execute(
        f"SELECT unit, page, payload FROM read_parquet('{root}/bronze/*/*/*/data.parquet', hive_partitioning = false)"
    ).fetchall()
    return {(str(u), int(n), str(p)) for u, n, p in rows}


def landing_payloads(root: Path) -> set[tuple[str, int, str]]:
    return {
        (str(x["u"]), int(str(x["n"])), str(x["p"]))
        for f in layout.landing_files(root) for x in LandingReader(f) if x["k"] == "resp"
    }


def through_manifest(root: Path, stream: str) -> dict[str, str]:
    """What a reader with nothing but DuckDB gets by following the manifest: unit -> its first page."""
    con = duckdb.connect()
    rows = con.execute(
        f"SELECT d.unit, d.payload FROM read_parquet('{root}/bronze/{stream}/*/*/data.parquet', hive_partitioning = true) d "
        f"JOIN read_parquet('{root}/manifest/{stream}.parquet') m USING (unit, part) WHERE m.selected AND d.page = 0"
    ).fetchall()
    assert len({u for u, _ in rows}) == len(rows)
    return {str(u): str(p) for u, p in rows}


def used(root: Path, stream: str) -> set[str]:
    return {uid for start in layout.starts(root, stream) for uid in held.selected(root, stream, start)}


def flip(path: Path) -> None:
    data = bytearray(path.read_bytes())
    data[len(data) // 2] ^= 1
    path.write_bytes(bytes(data))
