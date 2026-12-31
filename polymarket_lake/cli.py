"""pmlake: save Polymarket data as Parquet.

    pull      get all that is missing of what the settings watch; or, given a market, a --tag or
              days, get just that, once
    build     move finished landing files into bronze, update the manifest and silver, then clean
    verify    check every bronze and silver file against its recorded hashes, and the manifest
              and silver against bronze
    status    what is held, what is waiting, and when the next day of prices expires; or,
              given a market, which days of its prices and fills are held
    clean     delete landing files whose bronze copy was verified keep_days ago
    select    which version of a re-pulled window readers use

    find      markets whose question, slug or event holds every word given
    show      everything held about one market
    price     a market's price known at an instant; for several markets, a table
    fills     a market's trades on one UTC day
    sql       a query over the lake's views (see README.md)

A market is named by its slug, a polymarket.com link, or the start of one of its ids. Times name
their zone: 2026-11-29T14:30Z, or 2026-11-29 09:30 America/New_York.

Settings: polymarket-lake.toml (start from polymarket-lake.example.toml)."""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from polymarket_lake import config
from polymarket_lake.config import Config
from polymarket_lake.errors import LakeError, PullRefused
from polymarket_lake.plan import Once
from polymarket_lake.pull import Puller
from polymarket_lake.query import commands
from polymarket_lake.query.lake import Lake
from polymarket_lake.report import Report, size
from polymarket_lake.silver import build as silver
from polymarket_lake.silver.verify import verify as verify_silver
from polymarket_lake.source.client import Client
from polymarket_lake.status import status
from polymarket_lake.store import clean, held, manifest, parts
from polymarket_lake.store.build import Built, build_all
from polymarket_lake.store.files import disk_full
from polymarket_lake.store.lock import lock
from polymarket_lake.times import Clock, to_ms

OK, PROBLEM, REFUSED = 0, 1, 2
_SHOWN = 5  # trades named that do not add up
_clock: Clock = time.time


def _say(text: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%S}Z {text}", file=sys.stderr, flush=True)


def _built(root: Path, built: list[Built]) -> Report:
    out = Report({"built": []}, [])
    for b in built:
        name = b.landing.relative_to(root).as_posix()
        out.payload["built"].append(
            {
                "landing": name, "stored": b.stored, "already_held": b.already_held, "different": b.different,
                "not_ok": b.not_ok, "unbalanced": b.unbalanced, "incomplete": b.incomplete, "damage": b.damage, "error": b.error,
                "bronze_bytes": b.bytes,
            }
        )
        out.lines.append(f"{name}: {b.stored} stored, {b.already_held} already held, {size(b.bytes)} bronze")
        if b.error:
            out.lines.append(f"  NOT BUILT: {b.error}")
        if b.damage:
            out.lines.append(f"  damaged ({b.damage}); kept, read up to the damage")
        for label, ids in (("never finished", b.incomplete), ("failed a check", b.not_ok)):
            if ids:
                out.lines.append(f"  {len(ids)} {label}, e.g. {ids[0]}")
        if b.unbalanced:
            out.lines.append(f"  {len(b.unbalanced):,} trade(s) kept that do not add up, marked balanced = false:")
            out.lines.extend(f"    {trade}" for trade in b.unbalanced[:_SHOWN])
            if len(b.unbalanced) > _SHOWN:
                out.lines.append(f"    and {len(b.unbalanced) - _SHOWN:,} more")
        for uid in b.different:
            out.lines.append(f"  {uid} differs from the version held; stored, readers keep the first (see select)")
        if b.error or b.damage or b.not_ok or b.incomplete:
            out.ok = False
    return out


def _silvered(cfg: Config) -> Report:
    results = silver.build(cfg.root, clock=_clock)
    out = Report({"silver": [asdict(r) for r in results]}, [], not any(r.failed for r in results))
    for r in results:
        if r.built or r.removed:
            out.lines.append(
                f"silver/{r.table}: {len(r.built)} day(s) built, {r.rows:,} rows, {size(r.bytes)}"
                + (f"; {len(r.removed)} removed, bronze holds nothing for them" if r.removed else "")
            )
        for day, why in r.failed.items():
            out.lines.append(f"  silver/{r.table}{f'/day={day}' if day else ''} NOT BUILT: {why}")
    return out


def _cleaned(cfg: Config, *, dry_run: bool = False) -> Report:
    verdicts = clean.clean(cfg.root, cfg.keep_days, to_ms(_clock()), dry_run=dry_run)
    gone = [v for v in verdicts if v.delete]
    verb = "would delete" if dry_run else "deleted"
    lines = [f"landing: {verb} {len(gone)} file(s), {size(sum(v.size for v in gone))}; kept {len(verdicts) - len(gone)}"]
    if dry_run:
        for v in verdicts:
            lines.append(f"  {'delete' if v.delete else 'keep  '} {v.path.relative_to(cfg.root).as_posix()}: {v.why}")
    landing = [
        {"path": v.path.relative_to(cfg.root).as_posix(), "delete": v.delete, "why": v.why, "bytes": v.size}
        for v in verdicts
    ]
    return Report({"dry_run": dry_run, "landing": landing}, lines)


def _once(args: argparse.Namespace) -> Once | None:
    if args.markets or args.tag or args.first or args.last:
        return Once(tuple(args.markets), tuple(args.tag), args.first, args.last, args.min_volume, args.fills)
    if args.fills or args.min_volume is not None:
        raise PullRefused("--fills and --min-volume go with a market, a --tag or days; the settings have their own")
    return None


def _approve(what: str, *, once: bool) -> None:
    """Ask before a big pull. With nobody to ask, the settings' own goes on: days it does not take in
    time are lost. Any other is refused."""
    if sys.stdin.isatty() and sys.stderr.isatty():
        print(f"This is a big pull: {what}.\nGo ahead? [y/N] ", end="", file=sys.stderr, flush=True)
        if sys.stdin.readline().strip().lower() not in ("y", "yes"):
            raise PullRefused("not pulled")
    elif once:
        raise PullRefused(f"this is a big pull: {what}. Add --yes to go ahead")


def _cmd_pull(cfg: Config, args: argparse.Namespace) -> Report:
    once = _once(args)

    def approve(what: str) -> None:
        if not args.yes:
            _approve(what, once=once is not None)

    client = Client(log=_say)
    try:
        with lock(cfg.root):
            puller = Puller(cfg, client, once=once, clock=_clock, log=_say, approve=approve)
            r = puller.run(fresh_catalog=args.fresh_catalog, repull_day=args.repull_day)
            layer = _silvered(cfg)
            tidy = _cleaned(cfg)
    finally:
        client.close()
    out = _built(cfg.root, r.built)
    s = client.stats
    out.payload |= {
        "seconds": round(r.seconds, 1), "requests": s.requests, "retries": s.retries, "wire_bytes": s.wire_bytes,
        "landing_bytes": r.landing_bytes, "markets": r.markets, "skipped_markets": r.skipped_markets,
        "wanted": r.wanted, "failed": r.failed, "expired": r.expired, "stopped": r.stopped,
        "cleaned": tidy.payload["landing"], **layer.payload,
    }
    out.lines.append(
        f"{r.markets:,} market{'' if r.markets == 1 else 's'}; {s.requests:,} requests ({s.retries} retried), {size(s.wire_bytes)} received, "
        f"{size(sum(r.landing_bytes.values()))} landing, {size(sum(b.bytes for b in r.built))} bronze, {r.seconds:,.0f} s"
    )
    out.lines.extend(layer.lines)
    out.lines.extend(tidy.lines)
    if r.failed:
        out.lines.append(f"{len(r.failed)} window(s) failed and will be asked for again, e.g. {r.failed[0]}")
    if r.expired:
        out.lines.append(
            f"{len(r.expired)} window(s) not taken: the pull ran long and Polymarket no longer promised them, "
            f"e.g. {r.expired[0]}; the next pull takes those days' prices from a coarser resolution"
        )
    if r.stopped:
        out.lines.append(f"STOPPED EARLY: {r.stopped}")
    if r.failed or r.expired or r.stopped or not layer.ok:
        out.ok = False
    return out


def _cmd_build(cfg: Config, args: argparse.Namespace) -> Report:
    with lock(cfg.root):
        built = build_all(cfg.root)
        manifest.sync(cfg.root)
        layer = _silvered(cfg)
        tidy = _cleaned(cfg)
    out = _built(cfg.root, built)
    lines = [*out.lines, *layer.lines] or ["nothing to build"]
    return Report(out.payload | layer.payload | tidy.payload, [*lines, *tidy.lines], out.ok and layer.ok)


def _cmd_verify(cfg: Config, args: argparse.Namespace) -> Report:
    n, issues = parts.verify(cfg.root)
    issues.extend(manifest.issues(cfg.root))
    days, more = verify_silver(cfg.root, clock=_clock)
    issues.extend(more)
    found = f"{len(issues)} problem(s)" if issues else "all match"
    lines = [f"verified {n} part(s) and {days} silver day(s): {found}", *(f"  {i}" for i in issues)]
    return Report({"parts": n, "silver_days": days, "issues": issues}, lines, not issues)


def _cmd_status(cfg: Config, args: argparse.Namespace) -> Report:
    if args.market is not None:
        return _read(cfg, lambda lake: commands.coverage(lake, args.market))
    s = status(cfg.root, clock=_clock)
    lines = [f"lake: {s.root}"]
    for t in s.streams:
        span = f"{t.first} to {t.last}" if t.first else "nothing held"
        market = f", {t.markets:,} markets" if t.markets else ""
        lines.append(f"  {t.stream:10} {t.units:>7,} windows{market}, {span}, {size(t.bytes)}")
        if t.not_ok:
            lines.append(f"             {t.not_ok} with no version that passed its checks")
        if t.different:
            lines.append(f"             {t.different} with more than one version (see select)")
        if t.unbalanced:
            lines.append(f"             {t.unbalanced:,} trade(s) that do not add up (balanced = false in trades)")
    for t in s.silver:
        span = f"{t.first} to {t.last}" if t.first else "nothing built"
        lines.append(f"  silver/{t.table:10} {t.days:>4,} days, {t.rows:>10,} rows, {span}, {size(t.bytes)}")
        if t.behind:
            lines.append(f"             {t.behind} day(s) behind bronze; run build")
    lines.append(f"  landing    {s.landing_files:>7,} files, {size(s.landing_bytes)}, {s.waiting} not in bronze yet")
    if s.pull_before is not None:
        lines.append(
            f"1-minute prices are held through {s.last_minute_day}; run pull before "
            f"{s.pull_before.astimezone():%Y-%m-%d %H:%M %Z} or the next day is lost"
        )
    payload = {
        "root": str(s.root),
        "streams": [asdict(t) for t in s.streams],
        "silver": [asdict(t) for t in s.silver],
        "landing": {"files": s.landing_files, "bytes": s.landing_bytes, "waiting": s.waiting},
        "last_minute_day": s.last_minute_day.isoformat() if s.last_minute_day else None,
        "pull_before": s.pull_before.isoformat() if s.pull_before else None,
    }
    return Report(payload, lines)


def _cmd_clean(cfg: Config, args: argparse.Namespace) -> Report:
    with lock(cfg.root):
        return _cleaned(cfg, dry_run=args.dry_run)


def _cmd_select(cfg: Config, args: argparse.Namespace) -> Report:
    with lock(cfg.root):
        use = held.select(cfg.root, args.unit, args.start.isoformat(), args.part)
        manifest.sync(cfg.root)
        layer = _silvered(cfg)
    lines = [f"readers now use part {use.part} of {use.unit.id}", *layer.lines]
    return Report({"unit": use.unit.id, "part": use.part} | layer.payload, lines, layer.ok)


def _read(cfg: Config, question: Callable[[Lake], Report]) -> Report:
    with Lake(cfg.root) as lake:
        for listing in lake.skipped:
            _say(f"skipped a catalog listing that cannot be read: {listing}")
        return question(lake)


def _cmd_find(cfg: Config, args: argparse.Namespace) -> Report:
    return _read(cfg, lambda lake: commands.find(lake, args.words, tag=args.tag, open_only=args.open, limit=args.limit))


def _cmd_show(cfg: Config, args: argparse.Namespace) -> Report:
    return _read(cfg, lambda lake: commands.show(lake, args.market))


def _cmd_price(cfg: Config, args: argparse.Namespace) -> Report:
    return _read(cfg, lambda lake: commands.prices(lake, args.markets, args.at, max_age=args.max_age))


def _cmd_fills(cfg: Config, args: argparse.Namespace) -> Report:
    return _read(cfg, lambda lake: commands.fills(lake, args.market, args.day, makers=args.makers, limit=args.limit))


def _cmd_sql(cfg: Config, args: argparse.Namespace) -> Report:
    return _read(cfg, lambda lake: commands.sql(lake, args.query))


_COMMANDS = {
    "pull": _cmd_pull, "build": _cmd_build, "verify": _cmd_verify, "status": _cmd_status, "clean": _cmd_clean,
    "select": _cmd_select, "find": _cmd_find, "show": _cmd_show, "price": _cmd_price,
    "fills": _cmd_fills, "sql": _cmd_sql,
}


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="pmlake", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    cmd = {name: sub.add_parser(name) for name in _COMMANDS}
    for c in cmd.values():
        c.add_argument("--config", type=Path, default=None, help="settings file")
        c.add_argument("--json", action="store_true", help="print JSON")
    day: dict[str, Any] = {"type": date.fromisoformat, "metavar": "YYYY-MM-DD"}
    cmd["pull"].add_argument("markets", nargs="*", metavar="market", help="just these: a slug, a link, or a whole id; or an event")
    cmd["pull"].add_argument("--tag", action="append", default=[], help="just the markets under this tag")
    cmd["pull"].add_argument("--from", dest="first", **day, default=None, help="just this UTC day and those after it")
    cmd["pull"].add_argument("--to", dest="last", **day, default=None, help="the last of them (default: yesterday)")
    cmd["pull"].add_argument("--fills", action="store_true", help="every trade too")
    cmd["pull"].add_argument(
        "--min-volume", type=float, default=None, metavar="SHARES", help="leave out markets that traded less than this in all",
    )
    cmd["pull"].add_argument("--yes", action="store_true", help="do not ask before a big pull")
    cmd["pull"].add_argument("--fresh-catalog", action="store_true", help="take another snapshot even if today's is held")
    cmd["pull"].add_argument("--repull-day", **day, default=None, help="ask again for a UTC day already held")
    cmd["clean"].add_argument("--dry-run", action="store_true", help="say what would be deleted, and why")
    cmd["select"].add_argument("unit")
    cmd["select"].add_argument("--start", **day, required=True)
    cmd["select"].add_argument("--part", type=int, required=True)
    cmd["status"].add_argument("market", nargs="?", default=None, help="a market: which of its days are held")
    cmd["find"].add_argument("words", nargs="*", help="words the question, slug or event must all hold")
    cmd["find"].add_argument("--tag", default=None, help="only markets listed under this tag")
    cmd["find"].add_argument("--open", action="store_true", help="only markets still open")
    cmd["find"].add_argument("--limit", type=int, default=50, help="markets shown, most traded first (default 50)")
    cmd["show"].add_argument("market")
    cmd["price"].add_argument("markets", nargs="+", metavar="market")
    cmd["price"].add_argument("--at", required=True, help="the instant, with its zone")
    cmd["price"].add_argument(
        "--max-age", type=float, default=None, metavar="SECONDS",
        help="stale when older than this; by default, when not the newest price its series could have",
    )
    cmd["fills"].add_argument("market")
    cmd["fills"].add_argument("--day", **day, required=True, help="the UTC day")
    cmd["fills"].add_argument("--makers", action="store_true", help="also the makers' side of each trade")
    cmd["fills"].add_argument("--limit", type=int, default=50, help="fills shown, oldest first (default 50)")
    cmd["sql"].add_argument("query", help="the query, or - to read it from standard input")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        report = _COMMANDS[args.cmd](config.load(args.config), args)
    except (LakeError, duckdb.Error, OSError) as e:
        if disk_full(e):
            print("STOPPED: the disk is full. What was saved is kept: free some space, then run the same command again", file=sys.stderr)
            return PROBLEM
        if isinstance(e, OSError):
            raise
        print(f"REFUSED: {e}", file=sys.stderr)
        return REFUSED
    except KeyboardInterrupt:
        print("stopped; run the same command again to continue", file=sys.stderr)
        return PROBLEM
    print(json.dumps(report.payload, indent=2, default=commands.jsonable) if args.json else "\n".join(report.lines))
    return OK if report.ok else PROBLEM


if __name__ == "__main__":
    sys.exit(main())
