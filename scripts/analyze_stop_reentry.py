#!/usr/bin/env python3
"""Compare historical EMA reentries to the latest losing VERIFIED HARD_STOP.

Read a local JSON array or {"trades": [...]} with one flat row per trade.
Use trades.id, profile_id, strategy_revision, pair, direction, entry_time,
exit_time, status, accounting_status, close_reason, pnl and optionally
entry_price_a, entry_price_b and verified_ms. Times are Unix milliseconds.
Include signal.funding_capture, is_a_higher, limit_price_a, limit_price_b,
structural_spread and break_even_pct under their unprefixed field names.
Keep missing/invalid plans as null fields. Include at least 24h of history.
"""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path


DAY_MS = 86_400_000


def number(value):
    return type(value) in (float, int) and math.isfinite(value)


def flag(value):
    # SQLite json_extract returns 0/1 for JSON booleans. Null is unknown.
    return type(value) in (int, bool) and value in (0, 1)


def gross(a, b, short_a):
    if not (number(a) and number(b) and a > 0 and b > 0):
        return None
    sell, buy = (a, b) if short_a else (b, a)
    pct = (sell / buy - 1.0) * 100.0
    return pct if math.isfinite(pct) else None


def plan(row):
    short_a = row.get("is_a_higher")
    reserve = row.get("structural_spread")
    costs = row.get("break_even_pct")
    if not (flag(short_a) and number(reserve) and reserve >= 0 and number(costs) and costs >= 0):
        return None
    ioc = gross(row.get("limit_price_a"), row.get("limit_price_b"), short_a)
    if ioc is None or not math.isfinite(ioc - reserve - costs):
        return None
    return {
        "id": row["id"],
        "ioc_gross_pct": ioc,
        "structural_spread_pct": reserve,
        "break_even_pct": costs,
        "planned_deviation_pct": ioc - reserve - costs,
        "fill_gross_pct": gross(row.get("entry_price_a"), row.get("entry_price_b"), short_a),
    }


def stats(values):
    return {
        "count": len(values),
        "wins": sum(v > 0 for v in values),
        "losses": sum(v < 0 for v in values),
        "net_pnl_usdt": math.fsum(values) if values else None,
    }


def summarize(data, profile, revision):
    rows = data.get("trades") if isinstance(data, dict) else data
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("Expected a JSON array of trades or an object containing trades")
    skipped = Counter()
    seen = set()
    history = []
    for row in rows:
        if row.get("profile_id") != profile or row.get("strategy_revision") != revision:
            skipped["outside_scope"] += 1
            continue
        if row.get("status") != "CLOSED" or row.get("accounting_status") != "VERIFIED":
            skipped["not_closed_verified"] += 1
            continue
        if (not all(type(row.get(k)) is int and row[k] > 0 for k in ("id", "entry_time", "exit_time"))
                or row["entry_time"] > row["exit_time"]
                or not all(isinstance(row.get(k), str) and row[k].strip() for k in ("pair", "direction"))
                or not number(row.get("pnl"))):
            raise ValueError("Invalid id, timestamps, route or PnL in a CLOSED VERIFIED row")
        known = row.get("verified_ms")
        if known is not None and (type(known) is not int or known < row["exit_time"]):
            raise ValueError("Invalid verified_ms")
        if row["id"] in seen:
            raise ValueError("Duplicate trade id")
        seen.add(row["id"])
        if flag(row.get("funding_capture")) and row["funding_capture"]:
            skipped["funding_capture"] += 1
            continue
        history.append(row)

    stops = defaultdict(list)
    comparisons = []
    first, excluded, kept = [], [], []
    for row in sorted(history, key=lambda r: (r["entry_time"], r["id"])):
        entered = row["entry_time"]
        route = stops[row["pair"], row["direction"]]
        current = plan(row) if flag(row.get("funding_capture")) else None
        # A newer unreadable stop makes the baseline unknown. Never reach
        # through it to a convenient older plan, even when its strategy is null.
        prior = max(
            (s for s in route if entered - DAY_MS <= s["exit_time"] < entered
             and (s.get("verified_ms") or s["exit_time"]) < entered),
            key=lambda s: (s["exit_time"], s["id"]), default=None,
        )
        if current is None:
            skipped["unknown_strategy_or_invalid_plan"] += 1
        elif prior is None:
            first.append(row["pnl"])
        elif prior["baseline"] is None:
            skipped["unknown_stop_plan"] += 1
        else:
            baseline = prior["baseline"]
            weaker = current["planned_deviation_pct"] <= baseline["planned_deviation_pct"] + 1e-9
            (excluded if weaker else kept).append(row["pnl"])
            comparisons.append({
                "pair": row["pair"], "direction": row["direction"],
                "stop": baseline, "reentry": current,
                "elapsed_ms": entered - prior["exit_time"],
                "stop_verified_ms_assumed": prior.get("verified_ms") is None,
                "would_exclude": weaker, "observed_net_pnl_usdt": row["pnl"],
            })
        if row.get("close_reason") == "HARD_STOP" and row["pnl"] < 0:
            route.append(dict(row, baseline=current))

    distinct_stops = len({c["stop"]["id"] for c in comparisons})
    limitations = [
        "Each decision uses the observed history, including any earlier hypothetical exclusions.",
        "Missing verified_ms assumes confirmation at exit. Missing history may hide earlier stops.",
        "Fill spreads are retrospective only. Outcomes exclude funding trades and unevaluable rows.",
        "Counts describe this sample only. Reentries after one stop are dependent observations.",
    ]
    if not comparisons:
        limitations.insert(0, "No comparable reentries. The filter could not be evaluated.")
    elif distinct_stops == 1:
        limitations.insert(0, "All comparisons follow one stop. There is no independent replication.")
    return {
        "profile_id": profile, "strategy_revision": revision,
        "input_count": len(rows), "skipped": dict(skipped),
        "ema_observed": stats(first + excluded + kept),
        "ema_without_prior_stop": stats(first),
        "reentries_excluded": stats(excluded),
        "reentries_kept": stats(kept),
        "ema_remaining": stats(first + kept),
        "comparable_reentries": len(comparisons),
        "distinct_prior_stops": distinct_stops,
        "comparisons": comparisons,
        "limitations": limitations,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--profile", required=True)
    parser.add_argument("--revision", required=True, type=int)
    args = parser.parse_args()
    try:
        data = json.loads(args.file.read_text(encoding="utf-8"))
        print(json.dumps(summarize(data, args.profile, args.revision), indent=2, allow_nan=False))
    except (OSError, ValueError, OverflowError) as exc:
        parser.exit(1, f"Stop reentry analysis failed: {exc}\n")
