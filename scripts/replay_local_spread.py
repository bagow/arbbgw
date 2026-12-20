#!/usr/bin/env python3
"""Replay a local spread hypothesis on an offline copy of shadow-books.db.

Example: python3 -B scripts/replay_local_spread.py shadow-books.db --profile-json status.json

Only discovery rows can start a paper observation. A missing pair in the
shadow recorder gives no information about the rest of the market. A return
to a historical median is a screening assumption. Entry and positive exit
limits must survive the next quotes. Losses are marked at the worst consumed
levels when triggered. Incomplete paths have no estimated PnL.
"""
import argparse
from collections import Counter
from functools import lru_cache
import json
import math
from pathlib import Path

import arb_watch as watch
import replay_opportunities as replay


LANE = "local_converging"
HISTORY_MS = 60_000
HISTORY_LAG_MS = 5_000
MAX_OBSERVATION_GAP_MS = 5_000
MIN_SPAN_MS = 30_000
MIN_POINTS = 12


def model(profile, estimated_fees=None):
    """Keep the supplied sizing and risk limits. The signal uses signed spreads."""
    for key in ("notional_usdt", "max_entry_spread", "min_depth_percent", "min_volume_usd",
                "max_intra_spread_pct", "volume_tolerance_pct", "binance_min_notional",
                "hard_stop_percent", "slippage_percent", "take_profit_percent",
                "trailing_activation_percent", "trailing_distance_percent",
                "max_holding_time_ms", "max_book_skew_ms"):
        value = profile.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"invalid profile field {key}")
    if not 0 < profile["max_holding_time_ms"] <= 3_600_000:
        raise ValueError("the hold must fit inside the funding guard")
    if not profile.get("enabled", True) or {"binance", "kucoin"}.intersection(
            profile.get("disabled_exchanges", [])):
        raise ValueError("inactive profile or disabled venue")
    if estimated_fees is not None and replay.break_even_pct(*estimated_fees) is None:
        raise ValueError("invalid estimated fees")
    return dict(profile, min_entry_spread=-profile["max_entry_spread"], min_structural_deviation=0,
                fee_overrides=dict(zip(("binance", "kucoin"), estimated_fees or ())))


def metadata(row, config, allow_unknown_funding):
    now = row["recorded_ms"]
    runway = max(300_000, config["max_holding_time_ms"])
    estimated = bool(config["fee_overrides"])
    for leg in "ab":
        if not config["fee_overrides"] and not replay.fee_fresh_for_entry(
                row.get("fee_" + leg + "_updated_ms"), now, config):
            return "fee_freshness", False
        funding = row.get("funding_" + leg)
        if funding is None and allow_unknown_funding:
            if 3_600_000 - now % 3_600_000 <= runway:
                return "unknown_near_funding", False
            estimated = True
            continue
        stamp = funding.get("next_ts") if isinstance(funding, dict) else None
        if type(stamp) is not int:
            return "funding_unavailable", False
        if not now + runway < stamp <= now + 86_400_000:
            return "funding_blackout", False
    return None, estimated


def directional_row(row, short_a):
    """Rebuild both directions from the same L2 snapshot, ignoring the frozen EMA."""
    a, b = row["book_a"], row["book_b"]
    sp = dict(row["spread"], structural_spread=0.0,
              bidA=a["bids"][0][0], askA=a["asks"][0][0],
              bidB=b["bids"][0][0], askB=b["asks"][0][0])
    sell, buy = (sp["bidA"], sp["askB"]) if short_a else (sp["bidB"], sp["askA"])
    sp["spread"] = (sell - buy) / buy * 100
    sp["direction"] = ">".join(sp["exchange" + leg] for leg in ("AB" if short_a else "BA"))
    return dict(row, spread=sp)


def price(row, config):
    # The diagnostic pricer sizes from L2 and checks the common grid, reserve,
    # volume, unwind and both stop denominators independently of the EMA budget.
    for leg in "ab":
        spec = row.get("spec_" + leg)
        if not isinstance(spec, dict) or type(spec.get("fetched_ms")) is not int:
            return None, "specification"
        if spec["fetched_ms"] > row["recorded_ms"]:
            return None, "future_specification"
    if not all(replay.finite_positive(row["spread"].get("vol" + leg)) for leg in "AB"):
        return None, "volume"
    event, reason = replay.diagnose_nomination_sample(row, config)
    if reason != "priced":
        return None, reason
    if not event["hard_stop_pass"]:
        return None, "hard_stop"
    q, short = event["quantity"], event["is_a_higher"]
    # A signed local dislocation can have negative raw carry. The EMA IOC
    # budget cannot price it. Require the exact last consumed tick on each
    # side with zero extra movement, then recheck reachability on later books.
    limits = []
    for leg, buy in (("a", not short), ("b", short)):
        spec = row["spec_" + leg]
        side = row["book_" + leg]["asks" if buy else "bids"]
        worst = replay.quote(side, q, buy)["worst"]
        cap = replay.bounded_ioc_price(worst, buy, 0, spec.get("price_tick"))
        epsilon = config["notional_usdt"] * 1e-9
        if (cap is None or not replay.specification_permits(
                spec, row["recorded_ms"], q, cap, spec["quantity_step"])
                or cap * q < config["binance_min_notional"]
                or not event["allowed_volume_min_usdt"] - epsilon <= cap * q
                <= event["allowed_volume_max_usdt"] + epsilon):
            return None, "ioc_limits"
        limits.append(cap)
    sell, buy = limits if short else reversed(limits)
    if abs((sell - buy) / buy * 100) > config["max_entry_spread"]:
        return None, "ioc_spread"
    event.update(entry_a=limits[0], entry_b=limits[1], ioc_limit_a=limits[0],
                 ioc_limit_b=limits[1], ioc_rejection=None)
    worst = replay.exit_valuation(event, row, config["max_book_skew_ms"])["worst"]["net_usdt"]
    if not replay.hard_stop_entry_is_compatible(
            100 * worst / (q * min(limits)), config["hard_stop_percent"], 0):
        return None, "ioc_stop"
    return event, "priced"


@lru_cache(maxsize=4096)
def opposite_cost(raw, short, size, short_fee, long_fee):
    """Signed cost per unit, including both closing fees. Reuse across 100 ms ticks."""
    row = json.loads(raw)
    a, b = row["book_a"], row["book_b"]
    if row["spread"]["exchangeA"] != short:
        a, b = b, a
    buy = replay.quote(a["asks"], size, True)
    sell = replay.quote(b["bids"], size, False)
    if buy and sell:
        close_short, close_long = buy["worst"], sell["worst"]
        cost = close_short * (1 + short_fee) - close_long * (1 - long_fee)
        return cost, close_short - close_long, close_short * short_fee + close_long * long_fee
    return None


def historical_return(history, entry):
    """Median net if this fixed size could exit at past opposing prices."""
    now = entry["recorded_ms"]
    sell, buy = "ab" if entry["is_a_higher"] else "ba"
    fs, fl = entry["fee_" + sell], entry["fee_" + buy]
    short = entry["route"][1 if entry["is_a_higher"] else 2]
    costs = []
    for stamp, raw in reversed(history.by_pair.get(entry["route"][0], ())):
        if now - stamp > HISTORY_MS:
            break
        if now - stamp < HISTORY_LAG_MS:
            continue
        cost = opposite_cost(raw, short, entry["quantity"], fs, fl)
        if cost is not None:
            if not costs:
                latest = stamp
            earliest = stamp
            costs.append(cost)
    if len(costs) < MIN_POINTS or latest - earliest < MIN_SPAN_MS:
        return None
    # Select the middle observation(s) by all-in closing cost. Sorting each
    # component separately would attribute fees from an unrelated exit.
    costs.sort(key=lambda quote: quote[0])
    n = len(costs)
    left, right = costs[(n - 1) // 2], costs[n // 2]
    closing, gap, fees = ((a + b) / 2 for a, b in zip(left, right))
    short_price, long_price = entry["entry_" + sell], entry["entry_" + buy]
    proceeds = short_price * (1 - fs) - long_price * (1 + fl)
    base = max(short_price, long_price)
    return dict(median_net_pct=100 * (proceeds - closing) / base,
                matched_move_pct=100 * (short_price - long_price - gap) / base,
                matched_fees_pct=100 * (short_price * fs + long_price * fl + fees) / base,
                history_points=n)


def replay_rows(rows, config, *, allow_unknown_funding=False, build=None):
    forward = watch.Forward()
    counts, decisions, movement = Counter(), Counter(), Counter()
    seen, observed, best = {}, {}, {}
    session = None
    for row in rows:
        row = replay.discovery_view(row)
        sha, now = row.get("build_sha"), row["recorded_ms"]
        # A filtered-out build can separate two runs of the selected build.
        if session != sha or now < forward.last:
            forward.interrupt(forward.last, "SESSION_CHANGE")
            forward.history = watch.ExitHistory()
            forward.cooldown.clear()
            forward.last = 0
            observed.clear()
            seen.clear()
            session = sha
        if build is not None and sha != build:
            continue
        counts["rows"] += 1
        forward.advance(now)
        sp = row["spread"]
        pair = sp["pair"]
        if {sp.get("exchangeA"), sp.get("exchangeB")} != {"binance", "kucoin"}:
            counts["venues"] += 1
            continue
        # Discovery already describes both directions. The recorder can emit
        # the same books again for an opposite route or a diagnostic mark.
        if seen.get(pair) == now:
            counts["duplicate"] += 1
            continue
        seen[pair] = now
        books = replay.books_for_route(row, (pair, "binance", "kucoin"))
        reason = replay.book_rejection(*books, now, config["max_book_skew_ms"])
        last, clocks = observed.get(pair, (None, ()))
        if not reason:
            stamps = tuple(b.get(key) for b in books for key in ("received_ms", "updated_ms"))
            if any(type(t) is not int or t > now for t in stamps):
                reason = "book_clock"
            elif any(x < y for x, y in zip(stamps, clocks)):
                reason = "clock_regression"
            elif books[1].get("kucoin_pro") is not True:
                reason = "kucoin_pro"
        if reason:
            counts[reason] += 1
            key = LANE, pair
            if key in forward.open:
                forward.close(key, now, "INVALID_BOOK")
            forward.pending = {k: v for k, v in forward.pending.items() if k[1] != pair}
            continue
        # ExitHistory samples once per two seconds. Measure gaps on every
        # valid pair, independently of that cadence and of rejected ticks.
        observed[pair] = now, stamps
        forward.mark(row)
        if last is not None and now - last > MAX_OBSERVATION_GAP_MS:
            counts["history_gap"] += 1
            forward.history.by_pair.pop(pair, None)
        forward.history.observe(row, config)
        if row.get("capture_reason") != "discovery" or row.get("nomination_ms") is not None:
            counts["mark_only"] += 1
            forward.pending = {k: v for k, v in forward.pending.items() if k[1] != pair}
            continue
        counts["discovery"] += 1
        problem, estimated = metadata(row, config, allow_unknown_funding)
        for short in (True, False):
            view = directional_row(row, short)
            event, reason = (None, problem) if problem else price(view, config)
            if event:
                estimate = historical_return(forward.history, event)
                if estimate is None:
                    reason, event = "history", None
                else:
                    net = estimate["median_net_pct"]
                    if estimate["matched_move_pct"] <= 1e-10:
                        movement["no_narrowing"] += 1
                    elif net <= 1e-10:
                        movement["within_fees"] += 1
                    else:
                        movement["above_fees"] += 1
                    direction = event["route"][3]
                    if direction not in best or net > best[direction]["median_net_pct"]:
                        best[direction] = dict(pair=pair, recorded_ms=now, quantity=event["quantity"],
                                               gross_pct=event["gross_pct"], **estimate,
                                               estimated_metadata=estimated)
                    if net < max(0.05, config["take_profit_percent"]):
                        reason, event = "median_net", None
                    else:
                        reason = "candidate"
                        event["estimated_metadata"] = estimated
            decisions[reason] += 1
            forward.consider(LANE, view, event, config)
    forward.interrupt(forward.last, "END_OF_ARCHIVE")
    return dict(mode="offline_paper", build=build, snapshots=dict(counts), directions=dict(decisions),
                movement=dict(movement), best_by_direction=best, estimated_fees=config["fee_overrides"],
                allow_unknown_funding=allow_unknown_funding, paper=forward.totals.get(LANE, {}),
                recent_paper=forward.closed)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--profile-json", type=Path, required=True,
                        help="arb_watch status.json or its profile object")
    parser.add_argument("--build", help="exact build_sha")
    parser.add_argument("--estimated-fees", type=float, nargs=2, metavar=("BINANCE", "KUCOIN"),
                        help="replace captured rates with explicit taker fee fractions")
    parser.add_argument("--allow-unknown-funding", action="store_true",
                        help="estimate absent schedules using the next hourly boundary")
    args = parser.parse_args(argv)
    settings = json.loads(args.profile_json.read_text())
    config = model(settings.get("profile", settings), args.estimated_fees)
    report = replay_rows(replay.iter_samples(args.database), config, build=args.build,
                         allow_unknown_funding=args.allow_unknown_funding)
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
