"""The pmlake commands that read the lake: find, show, price, fills, sql, and status of one market."""

from __future__ import annotations

import sys
import textwrap
from collections.abc import Sequence
from dataclasses import asdict
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from polymarket_lake.errors import LakeError
from polymarket_lake.query.answers import CoverageRun, MarketHoldings, PricePoint
from polymarket_lake.query.lake import Lake
from polymarket_lake.report import Report
from polymarket_lake.times import DAY_S, midnight, utc
from polymarket_lake.values import is_list

Lines = list[str]
_WIDE = 60  # characters of a cell shown in a table
_SHOWN = 5  # days named that hold a trade that does not add up


def find(lake: Lake, words: Sequence[str], *, tag: str | None, open_only: bool, limit: int | None) -> Report:
    found = lake.find(" ".join(words), tag=tag, open_only=open_only, limit=limit)
    if not found:
        listed = lake.sql("SELECT count(*) FROM markets_latest").fetchall()[0][0]
        return Report({"markets": []}, ["no markets found" if listed else "the lake holds no catalog yet; run pull"])
    shown = [
        {
            "slug": m.slug, "question": m.question, "state": "closed" if m.closed else "open",
            "24h shares": _shares(m.volume_24h), "ends": m.end_date, "price days": m.price_days,
        }
        for m in found
    ]
    return Report({"markets": [asdict(m) for m in found]}, _records_table(shown))


def show(lake: Lake, ref: str) -> Report:
    held = lake.show(ref)
    m = held.market.row
    state = f"closed at {plain(m['closed_time'])}" if m["closed"] else "open"
    if m["end_date"] is not None:
        state += f"; ends {plain(m['end_date'])}"
    outcomes = ", ".join(m["outcomes"] or [])
    first = (m["outcomes"] or ["?"])[0]
    lines = [
        str(m["question"]),
        f"  slug        {m['slug']}",
        f"  event       {m['event_title']} ({m['event_slug']})",
        f"  market id   {m['market_id']}",
        f"  condition   {plain(m['condition']) or 'none yet: not deployed'}",
        f"  token       {plain(m['token']) or 'none yet'}",
        f"  outcomes    {outcomes}; prices are the chance of {first}",
        f"  state       {state}",
        f"  volume      {_shares(m['volume_24h'])} shares in 24 h, {_shares(m['volume_1w'])} in a week, "
        f"{_shares(m['volume'])} in all",
        f"  book        bid {plain(m['best_bid'])}, ask {plain(m['best_ask'])}, last trade {plain(m['last_trade_price'])}",
        f"  as listed   {plain(_ms(m['recv_ms']))} ({m['listing']})",
        "prices held",
        *_coverage_lines(held.coverage, held.newest),
        "fills held",
        *_fill_lines(held),
    ]
    if m["description"]:
        lines.append("rules")
        lines.extend(textwrap.wrap(str(m["description"]), 100, initial_indent="  ", subsequent_indent="  "))
    return Report({"market": m} | _coverage_payload(held), lines)


def coverage(lake: Lake, ref: str) -> Report:
    held = lake.show(ref)
    m = held.market
    named = {"slug": m.slug, "question": m.question, "market_id": m.market_id, "condition": m.condition, "token": m.token}
    lines = [
        f"{m.slug}: {m.question}", "prices held", *_coverage_lines(held.coverage, held.newest),
        "fills held", *_fill_lines(held),
    ]
    return Report({"market": named} | _coverage_payload(held), lines)


def _coverage_payload(held: MarketHoldings) -> dict[str, Any]:
    newest = asdict(held.newest) if held.newest is not None else None
    return {
        "coverage": [asdict(run) for run in held.coverage], "newest": newest, "fills": [asdict(run) for run in held.fills],
        "unbalanced": held.unbalanced,
    }


def _coverage_lines(runs: list[CoverageRun], newest: PricePoint | None) -> Lines:
    if not runs:
        return ["  none"]
    lines = [
        f"  {run.first} to {run.last}  {_bucket(run.bucket_s):>4}  {run.days:>3} days  {run.points:>9,} points"
        + (f", {run.empty_days} of the days with none" if run.empty_days else "")
        for run in runs
    ]
    if newest is not None:
        lines.append(f"  newest {plain(newest.price)}, known {plain(newest.known_at)} ({_bucket(newest.bucket_s)})")
    return lines


def _fill_lines(held: MarketHoldings) -> Lines:
    lines = [f"  {r.first} to {r.last}  {r.days:>9,} days  {r.fills:>9,} fills" for r in held.fills] or ["  none"]
    if held.unbalanced:
        days = list(dict.fromkeys(map(str, held.unbalanced)))
        more = f" and {len(days) - _SHOWN} more days" if len(days) > _SHOWN else ""
        lines.append(f"  {_unbalanced(len(held.unbalanced))}: {', '.join(days[:_SHOWN])}{more}")
    return lines


def _unbalanced(count: int) -> str:
    return f"{count:,} {'trade does' if count == 1 else 'trades do'} not add up, and may be wrong"


def prices(lake: Lake, refs: Sequence[str], at: str, *, max_age: float | None) -> Report:
    """One market is refused if the lake does not hold its prices for that day; of several, those
    it does not hold are shown as not_covered."""
    if len(refs) == 1:
        found = [lake.price_asof(refs[0], at, max_age=max_age)]
    else:
        found = lake.prices(refs, at, max_age=max_age)
    payload = {"prices": [asdict(p) | {"ref": ref} for p, ref in zip(found, refs, strict=True)]}
    if len(found) == 1:
        p = found[0]
        lines = [f"{refs[0]}: {plain(p.price) if p.price is not None else 'no price yet'} at {plain(p.at)}"]
        if p.known_at is not None and p.bucket_s is not None and p.age_s is not None:
            lines.append(f"  known {plain(p.known_at)}, {p.age_s:,.0f} s before ({_bucket(p.bucket_s)} prices): {p.status}")
        return Report(payload, lines)
    shown = [
        {"market": ref, "price": p.price, "status": p.status, "age s": p.age_s, "bucket": _bucket(p.bucket_s)}
        for p, ref in zip(found, refs, strict=True)
    ]
    return Report(payload, [f"at {plain(found[0].at)}", *_records_table(shown)])


def fills(lake: Lake, ref: str, day: date, *, makers: bool, limit: int) -> Report:
    """One UTC day of a market's trades. The totals are of the whole day, whatever the limit."""
    start = midnight(day)
    found = lake.fills(ref, utc(start), utc(start + DAY_S), makers=makers)
    trades = [f for f in found if f.role == "taker"]
    unbalanced = sum(not f.balanced for f in trades)
    shares, usd = sum((f.size for f in trades), Decimal(0)), sum((f.usd for f in trades), Decimal(0))
    payload = {
        "day": day, "trades": len(trades), "shares": shares, "usd": usd, "unbalanced": unbalanced,
        "fills": [asdict(f) for f in found[:limit]],
    }
    lines = [f"{ref} on {day} (UTC): {len(trades):,} trades, {_shares(shares)} shares for ${usd:,.0f}"]
    if unbalanced:
        lines.append(f"{_unbalanced(unbalanced)}; counted in these totals")
    if found[:limit]:
        lines.extend(_records_table([
            {
                "at": f.at, "role": f.role, "side": f.side, "outcome": f.outcome, "price": f.price, "shares": f.size,
                "usd": round(f.usd, 2), "wallet": f.wallet,
            } | ({"adds up": "" if f.balanced else "no"} if unbalanced else {})
            for f in found[:limit]
        ]))
    if len(found) > limit:
        lines.append(f"{len(found) - limit:,} more; see --limit")
    return Report(payload, lines)


def sql(lake: Lake, query: str) -> Report:
    text = sys.stdin.read() if query == "-" else query
    if not lake.con.extract_statements(text):
        raise LakeError("the query is empty")
    rel = lake.sql(text)
    columns, rows = list(rel.columns), rel.fetchall()  # not records: a join can name two columns the same
    return Report({"columns": columns, "rows": rows}, table(columns, rows) if rows else ["no rows"])


# ---------- formatting ----------


def table(names: Sequence[str], rows: Sequence[Sequence[object]]) -> Lines:
    cells = [[_cut(plain(value)) for value in row] for row in rows]
    widths = [max(len(n), *(len(row[i]) for row in cells)) for i, n in enumerate(names)]
    head = "  ".join(n.ljust(w) for n, w in zip(names, widths, strict=True))
    return [head, *("  ".join(c.ljust(w) for c, w in zip(row, widths, strict=True)).rstrip() for row in cells)]


def plain(value: object) -> str:
    """A value as a person reads it: exact decimals without trailing zeros, instants in UTC."""
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%SZ")
    if is_list(value):
        return ", ".join(plain(v) for v in value)
    return str(value)


def jsonable(value: object) -> object:
    """For json.dumps: exact decimals as text, so that no digit is lost; dates and instants in ISO
    8601; any other type JSON lacks, as text."""
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    if isinstance(value, datetime | date):
        return value.isoformat()
    return str(value)


def _records_table(records: list[dict[str, Any]]) -> Lines:
    return table(list(records[0]), [list(r.values()) for r in records])


def _cut(text: str) -> str:
    return text if len(text) <= _WIDE else text[: _WIDE - 1] + "…"


def _bucket(seconds: int | None) -> str:
    if seconds is None:
        return ""
    return f"{seconds // 3600}h" if seconds >= 3600 else f"{seconds // 60}m"


def _shares(value: float | Decimal | None) -> str:
    return "?" if value is None else f"{value:,.0f}"


def _ms(value: int | None) -> datetime | None:
    return None if value is None else utc(value / 1000)
