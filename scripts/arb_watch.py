#!/usr/bin/env python3
"""Read-only ongoing trade verification and forward replay. No exchange client."""
import argparse
from collections import Counter, OrderedDict, deque
from contextlib import closing
from datetime import datetime, timezone
import gzip
from heapq import nlargest
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import time
import zlib

import arb_verified
import replay_opportunities as replay


def now_ms():
    return time.time_ns() // 1_000_000


def stamp(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def atomic(path, value):
    tmp = path.with_suffix(".tmp-" + path.suffix[1:])
    tmp.write_text(value, encoding="utf-8")
    os.replace(tmp, path)


def readonly(path):
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    db.execute("PRAGMA cache_size=-1024")
    db.execute("PRAGMA busy_timeout=1000")
    return db


def profile(db, profile_id):
    row = db.execute("""
        SELECT trade_volume AS notional_usdt, min_entry_spread, max_entry_spread,
            min_structural_deviation, min_depth_percent, take_profit_percent,
            hard_stop_percent, slippage_percent, max_holding_time_ms, min_volume_millions,
            trailing_activation_percent, trailing_stop_percent, is_active, disabled_exchanges
        FROM trading_profiles WHERE id=? AND mode='real' AND strategy_type='ema'
    """, (profile_id,)).fetchone()
    if not row:
        raise ValueError("Missing real profile")
    tech = dict(db.execute("""SELECT key, value FROM technical_settings WHERE key IN
        ('intra_spread_max_pct','vol_tolerance_pct','k_sigma','binance_min_notional')"""))
    config = replay.profile_from_run_config(dict(row), tech)
    config["enabled"] = bool(row["is_active"])
    config["disabled_exchanges"] = json.loads(row["disabled_exchanges"] or "[]")
    return config


def target_met(ledger):
    # A couple of winners and a positive series are a monitoring milestone,
    # never an estimator of sustainable returns.
    return (ledger["clean"] and ledger["unresolved_count"] == 0
            and ledger["verified_count"] >= ledger["wins"] >= 2
            and math.isfinite(ledger["net_usdt"]) and ledger["net_usdt"] > 1e-8)


def in_profile_window(sp, config):
    return (config["min_entry_spread"] <= sp["spread"] <= config["max_entry_spread"]
            and min(sp["volA"], sp["volB"]) >= config["min_volume_usd"])


def trial_event(sample, config, *, confirmation_stage=False):
    """Test a fixed alternative on actual prices, without any real preflight."""
    sp = sample["spread"]
    if not sp.get("structural_verified"):
        return None, "no_history"
    if sample.get("capture_reason") == "low_volume_l1_nomination":
        return None, "volume"
    now = sample["recorded_ms"]
    # A schedule recorded as null cannot prove a safe funding window.
    # Only use a hypothetical trade between hourly boundaries, flag the gap.
    times = [(sample.get("funding_" + leg) or {}).get("next_ts") for leg in "ab"]
    runway = max(300_000, config["max_holding_time_ms"])
    if any(t is not None and not now + runway < t <= now + 86_400_000 for t in times):
        return None, "funding_blackout"
    if None in times and 3_600_000 - now % 3_600_000 <= runway:
        return None, "unknown_near_funding"
    event, reason = replay.diagnose_nomination_sample(sample, config)
    if reason != "priced":
        return None, reason
    if not event["budget_pass"]:
        return None, "entry_budget"
    if not event["hard_stop_pass"]:
        return None, "hard_stop"
    if event["ioc_rejection"] and not confirmation_stage:
        return None, event["ioc_rejection"]
    if not all(leg in sample and sample[leg].get("received_ms") for leg in ("book_a", "book_b")):
        return None, "missing_clock"
    event["estimated_metadata"] = None in times or any(
        not replay.fee_fresh_for_entry(sample.get("fee_" + leg + "_updated_ms"), now, config)
        for leg in "ab"
    )
    return event, event["ioc_rejection"] or "eligible"


def check_next_quote(entry, sample, config, first=None):
    """Require both first quotes and simultaneous full size on the confirming row."""
    books = replay.books_for_route(sample, entry["route"])
    now = sample["recorded_ms"]
    elapsed = now - entry["recorded_ms"]
    if not books or not 0 < elapsed <= 250:
        return "NO_ENTRY_QUOTE"
    if first is None:
        first = {}
    joint = True
    for leg, book, side in zip("ab", books, (not entry["is_a_higher"], entry["is_a_higher"])):
        if not isinstance(book, dict):
            return "NO_ENTRY_QUOTE"
        received, updated = book.get("received_ms"), book.get("updated_ms")
        if not isinstance(received, int) or not isinstance(updated, int):
            return "NO_ENTRY_QUOTE"
        # A packet queued before the decision can arrive afterwards. Its
        # receipt alone cannot establish that the IOC limit survived.
        # Ambiguous future timestamps cannot confirm paper execution either.
        if max(updated, received) > now:
            return "NO_ENTRY_QUOTE"
        previous = first.get(leg)
        if previous is not None:
            if received < previous["received_ms"] or updated < previous["updated_ms"]:
                return "NO_ENTRY_QUOTE"
        elif (min(received, updated) <= entry["recorded_ms"]
              or received <= entry.get("book_" + leg + "_received_ms", 0)
              or updated <= entry["book_" + leg + "_updated_ms"]):
            continue
        if not replay.valid_book(book, now):
            return "NO_ENTRY_QUOTE"
        cap = entry["entry_" + leg]
        quote = replay.quote(book["asks" if side else "bids"], entry["quantity"], side)
        hit = quote is not None and (quote["worst"] <= cap * (1 + 1e-12) if side
                                     else quote["worst"] >= cap * (1 - 1e-12))
        # A first miss is final. A first hit cannot substitute for a later
        # price or size that disappeared while the other venue caught up.
        state = first.setdefault(leg, dict(first_ms=received, hit=hit))
        state.update(received_ms=received, updated_ms=updated)
        joint &= hit
    if len(first) < 2:
        return "WAIT" if elapsed < 250 else "NO_ENTRY_QUOTE"
    if any(abs(first["a"][clock] - first["b"][clock]) > config["max_book_skew_ms"]
           for clock in ("first_ms", "received_ms")):
        return "NO_ENTRY_QUOTE"
    hits = sum(state["hit"] for state in first.values())
    if hits < 2:
        return "ONE_SIDED" if hits else "NO_FILL"
    return "REACHABLE" if joint else "ENTRY_NOT_JOINT"


def exit_limits(entry, sample):
    """Reuse the two independent venue checks with reversed buy/sell sides."""
    request = dict(entry, recorded_ms=sample["recorded_ms"], is_a_higher=not entry["is_a_higher"])
    books = replay.books_for_route(sample, entry["route"])
    if not books:
        return None
    for leg, book, buy in zip("ab", books, (entry["is_a_higher"], not entry["is_a_higher"])):
        if not book or not book.get("received_ms"):
            return None
        quote = replay.quote(book["asks" if buy else "bids"], entry["quantity"], buy)
        if not quote:
            return None
        request["entry_" + leg] = quote["worst"]
        request["book_" + leg + "_received_ms"] = book["received_ms"]
        request["book_" + leg + "_updated_ms"] = book["updated_ms"]
    return request


class ExitHistory:
    """Bounded past quotes for research. No prediction of the next spread."""

    def __init__(self):
        self.by_pair = OrderedDict()
        self.checked = self.passed = 0

    def observe(self, sample, config):
        now, sp = sample["recorded_ms"], sample["spread"]
        pair = sp["pair"]
        rows = self.by_pair.get(pair)
        # One snapshot per two seconds. Both venue clocks must be available.
        if rows and now - rows[-1][0] < 2_000:
            return
        a, b = sample.get("book_a"), sample.get("book_b")
        if (not a or not b or not a.get("received_ms") or not b.get("received_ms")
                or replay.book_rejection(a, b, now, config["max_book_skew_ms"])):
            return
        if rows is None:
            if len(self.by_pair) >= 48:
                self.by_pair.popitem(last=False)
            rows = self.by_pair[pair] = deque(maxlen=301)
        self.by_pair.move_to_end(pair)
        # Keep only public top levels. A truncated book cannot establish
        # executable size when the last consumed level is deeper.
        def compact(book):
            return dict(bids=book["bids"][:5], asks=book["asks"][:5],
                        updated_ms=book["updated_ms"], received_ms=book["received_ms"])
        value = dict(recorded_ms=now, book_a=compact(a), book_b=compact(b),
                     spread={k: sp[k] for k in ("pair", "exchangeA", "exchangeB")})
        rows.append((now, json.dumps(value, separators=(",", ":"))))

    def supports(self, entry, config):
        self.checked += 1
        now = entry["recorded_ms"]
        horizon = min(600_000, config["max_holding_time_ms"] or 600_000)
        hits = 0
        for stamp_ms, sample in reversed(self.by_pair.get(entry["route"][0], ())):
            age = now - stamp_ms
            if age > horizon:
                break
            if age < 5_000:
                continue
            valuation = replay.exit_valuation(entry, json.loads(sample), config["max_book_skew_ms"])
            if valuation and valuation["worst"]["net_pct"] >= max(0.05, config["take_profit_percent"]):
                hits += 1
                if hits == 2:
                    self.passed += 1
                    return True
        return False


class Forward:
    """One position per virtual strategy and pair. Never writes to trading DBs."""

    def __init__(self):
        self.open = {}
        self.history = ExitHistory()
        self.pending = {}
        self.cooldown = {}
        self.closed = []
        self.totals = {}
        self.last = 0

    def interrupt(self, now, reason):
        self.pending.clear()
        for key in list(self.open):
            self.close(key, now, reason)

    def close(self, key, when, reason, value=None):
        pos = self.open.pop(key)
        lane, pair = key
        entry = pos["entry"]
        # Forward prices both legs at their rounded IOC limits. Keep the
        # signal's VWAP spread separate from the spread used for paper PnL.
        sell, buy = ((entry["entry_a"], entry["entry_b"]) if entry["is_a_higher"]
                     else (entry["entry_b"], entry["entry_a"]))
        trade = dict(lane=lane, pair=pair, direction=entry["route"][3],
                     entry_ms=entry["recorded_ms"], end_ms=when, outcome=reason,
                     quantity=entry["quantity"], entry_gross_pct=(sell - buy) / buy * 100,
                     entry_vwap_gross_pct=entry["gross_pct"],
                     estimated_metadata=entry.get("estimated_metadata", False),
                     net_usdt=value)
        if "stop_pct" in pos:
            trade["stop_pct"] = pos["stop_pct"]
        self.closed = (self.closed + [trade])[-24:]
        tally = self.totals.setdefault(lane, dict(wins=0, losses=0, net_usdt=0.0, incomplete=0))
        if value is None:
            tally["incomplete"] += 1
            tally[reason] = tally.get(reason, 0) + 1
        else:
            tally["wins"] += int(value > 1e-8)
            tally["losses"] += int(value < -1e-8)
            tally["net_usdt"] += value
        self.cooldown[key] = when + (60_000 if reason == "TP" else 1_800_000)

    def advance(self, now):
        if now <= self.last:
            return
        # A scanner pass emits both directions with one timestamp. Only after
        # that pass finishes can we tell which individual routes disappeared.
        if self.pending:
            self.pending = {route: seq for route, seq in self.pending.items()
                            if seq[-1]["recorded_ms"] == self.last and now - self.last <= 250}
        self.last = now
        for key, pos in list(self.open.items()):
            if pos.get("pending_fill") and now - pos["last"] > 250:
                self.close(key, now, "NO_ENTRY_QUOTE")
            elif pos.get("pending_exit") and now - pos["last"] > 250:
                self.close(key, now, "NO_EXIT_QUOTE")
            elif now - pos["last"] > 750:
                self.close(key, now, "MISSING_BOOKS")
        if now // 1000 != getattr(self, "pruned", None):
            self.pruned = now // 1000
            self.cooldown = {key: t for key, t in self.cooldown.items() if t > now}

    def mark(self, sample):
        now = sample["recorded_ms"]
        self.advance(now)
        pair = sample["spread"]["pair"]
        for key, pos in list(self.open.items()):
            if key[1] != pair or now <= pos["last"]:
                continue
            entry, config = pos["entry"], pos["config"]
            if pos.get("pending_exit"):
                check = check_next_quote(pos["pending_exit"], sample, config, pos["first_quotes"])
                if check == "REACHABLE":
                    self.close(key, now, pos["trigger"], pos["trigger_net"])
                elif check != "WAIT":
                    self.close(key, now, {"NO_ENTRY_QUOTE": "NO_EXIT_QUOTE",
                                         "NO_FILL": "EXIT_MISSED",
                                         "ENTRY_NOT_JOINT": "EXIT_NOT_JOINT",
                                         "ONE_SIDED": "EXIT_ONE_SIDED"}[check])
                continue
            if pos.get("pending_fill"):
                check = check_next_quote(entry, sample, config, pos["first_quotes"])
                if check == "WAIT":
                    continue
                if check != "REACHABLE":
                    self.close(key, now, check)
                    continue
                pos["pending_fill"] = False
            valuation = replay.exit_valuation(entry, sample, config["max_book_skew_ms"])
            if valuation is None:
                veto = replay.l1_exit_guard(entry, sample, config["hard_stop_percent"], pos)
                if veto:
                    # The stop mark cannot price an emergency market order.
                    self.close(key, now, veto[0].upper())
                continue
            avg = valuation["average"]["net_pct"]
            worst = valuation["worst"]["net_pct"]
            stop_pct = valuation["worst"]["stop_pct"]
            if not all(map(math.isfinite, (avg, worst, stop_pct))):
                continue
            pos["last"] = now
            pos["peak"] = max(pos["peak"], avg)
            distance = config["trailing_distance_percent"]
            if now > pos["deadline"] + 250:
                self.close(key, now, "NO_DEADLINE_QUOTE")
                continue
            if config["hard_stop_percent"] > 0 and stop_pct <= -config["hard_stop_percent"]:
                outcome = "HARD_STOP"
            elif (distance > 0 and pos["peak"] >= config["trailing_activation_percent"]
                  and avg <= max(0, pos["peak"] - distance)):
                outcome = "TRAILING_STOP"
            elif worst >= max(0.05, config["take_profit_percent"]):
                outcome = "TP"
            elif now >= pos["deadline"]:
                outcome = "TIME_STOP"
            else:
                continue
            pos["stop_pct"] = stop_pct
            net = valuation["worst"]["net_usdt"]
            if net > 1e-8:
                # Seeing a positive mark does not establish an attainable exit.
                request = exit_limits(entry, sample)
                if request is None:
                    self.close(key, now, "NO_EXIT_QUOTE")
                else:
                    pos.update(pending_exit=request, first_quotes={}, trigger=outcome, trigger_net=net)
            else:
                self.close(key, now, outcome, net)

    def consider(self, lane, sample, event, config):
        sp = sample["spread"]
        key = lane, sp["pair"]
        route = key + (sp["direction"], sample.get("nomination_ms"))
        now = sample["recorded_ms"]
        self.advance(now)
        if event is None or key in self.open or now < self.cooldown.get(key, 0):
            self.pending.pop(route, None)
            return
        seq = self.pending.setdefault(route, [])
        if seq and not 0 < now - seq[-1]["recorded_ms"] <= 250:
            seq.clear()
        # A step boundary on either venue starts a fresh observation.
        if seq and seq[-1]["quantity"] != event["quantity"]:
            seq.clear()
        seq.append(event)
        if len(seq) > 24:
            del seq[:-24]
        confirmed = next(replay.scanner_confirmations(
            seq, 500, require_convergence=lane.endswith("_converging"),
        ), None)
        if confirmed is None:
            return
        # Both opposing legs must fit the limits. Use the actual rounded caps,
        # not a mid-price or a hindsight-picked best entry.
        self.pending.pop(route, None)
        if confirmed.get("ioc_rejection"):
            return
        entry = dict(confirmed, entry_a=confirmed["ioc_limit_a"], entry_b=confirmed["ioc_limit_b"])
        if lane.endswith("_recent") and not self.history.supports(entry, config):
            return
        for leg in "ab":
            received = sample["book_" + leg].get("received_ms")
            if not received:
                return
            entry["book_" + leg + "_received_ms"] = received
        deadline = now + (config["max_holding_time_ms"] or 3_600_000)
        if entry.get("funding_deadline_ms"):
            deadline = min(deadline, entry["funding_deadline_ms"])
        self.open[key] = dict(entry=entry, config=config, last=now, peak=0.0, deadline=deadline,
                              pending_fill=True, first_quotes={})


def history_reason(spread):
    if spread.get("structural_verified") is not True:
        return "unverified"
    if spread.get("has_structural_spread") is not True:
        return "direction"
    return "stable" if replay.directional_structural_regime_is_stable(spread) else "invalid_range"


def one_tick_stop_estimate(event, sample):
    """Optimistic unwind at the same entry VWAP with a tick per venue.

    A sell VWAP cannot exceed the highest bid, and a buy VWAP cannot be
    below the lowest ask. A real uncrossed book on its tick grid must
    therefore cost at least this much to cross at these entry prices.
    """
    ticks = [(sample.get("spec_" + leg) or {}).get("price_tick") for leg in "ab"]
    if not all(type(t) in (float, int) and replay.finite_positive(t) for t in ticks):
        return None
    short_a = event["is_a_higher"]
    a, b = event["entry_a"], event["entry_b"]
    fa, fb, q = event["fee_a"], event["fee_b"], event["quantity"]
    exit_a = a + ticks[0] if short_a else a - ticks[0]
    exit_b = b - ticks[1] if short_a else b + ticks[1]
    if exit_a == a or exit_b == b:
        return None
    first = replay.initial_liquidation_net_pct(short_a, a, b, exit_a, exit_b, q, fa, fb)
    second = replay.initial_liquidation_net_pct(not short_a, b, a, exit_b, exit_a, q, fb, fa)
    return min(first, second) if first is not None and second is not None else None


def profile_l1_group(row, config, delta):
    """Compare observed L1 economics independently of the first profile rejection."""
    sp, now = row["spread"], row["recorded_ms"]
    if delta is None or not math.isfinite(delta) or row.get("nomination_ms") is not None:
        return "unknown"
    sigma = sp.get("spread_sigma_pct")
    if config.get("k_sigma", 0) > 0 and (
            type(sigma) not in (float, int) or not math.isfinite(sigma) or sigma < 0):
        return "unknown"
    overrides = config.get("fee_overrides") or {}
    for leg in "AB":
        source = sp.get("sourceMs" + leg)
        fee = "fee_" + leg.lower()
        if (type(source) is not int or source > now
                or not replay.fresh_timestamp(source // 1000 * 1000, now, 1999)
                or type(row.get(fee)) not in (float, int)
                or sp.get("exchange" + leg) in overrides
                or not replay.fee_fresh_for_entry(row.get(fee + "_updated_ms"), now, config)):
            return "unknown"
    # The estimate counter also includes equality. A positive budget requires more.
    return "above" if delta > 0 else "insufficient"


class DiscoveryL1:
    """Sample the public ranking independently of which L2 books were retained."""
    MAX_AGE_MS = 3000
    MAX_ROUTES = 4096

    def __init__(self):
        self.snapshots = self.rows = self.errors = 0
        self.latest_ms = None
        self.peaks = {}

    def poll(self, path, config, since_ms):
        try:
            # One indexed row, bounded even if the cache format changes. Close
            # the reader before decoding so no read transaction spans analysis.
            with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.025)) as db:
                cached = db.execute("""
                    SELECT value,expires_at FROM server_cache
                    WHERE key='snapshot' AND length(CAST(value AS BLOB)) <= 1048576
                """).fetchone()
            if not cached:
                raise ValueError("missing or oversized snapshot")
            value, expires = cached
            self.observe(json.loads(value), expires, now_ms(), config, since_ms)
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
            # Cache availability never interrupts verification or paper positions.
            self.errors += 1

    def observe(self, snapshot, expires, now, config, since_ms):
        if not config["enabled"]:
            return
        if not isinstance(snapshot, dict) or type(snapshot.get("ts")) is not int:
            raise ValueError("missing snapshot time")
        ts = snapshot["ts"]
        if ts < since_ms or (self.latest_ms is not None and ts <= self.latest_ms):
            return
        data = snapshot.get("data")
        if (type(expires) is not int or expires <= now or not 0 <= now - ts <= self.MAX_AGE_MS
                or not isinstance(data, list) or len(data) > 500):
            raise ValueError("invalid or stale snapshot")

        # Count a route once per publication, even if a duplicate row appears.
        selected = {}
        for sp in data:
            if not isinstance(sp, dict):
                raise ValueError("invalid discovery row")
            a, b = sp["exchangeA"], sp["exchangeB"]
            if a in config["disabled_exchanges"] or b in config["disabled_exchanges"]:
                continue
            pair, direction = sp["pair"], sp["direction"]
            if (not all(isinstance(s, str) and 0 < len(s) <= 80 and s.isprintable()
                        for s in (pair, a, b)) or a == b or direction not in (f"{a}>{b}", f"{b}>{a}")):
                raise ValueError("invalid discovery route")
            if not all(type(sp[k]) in (int, float) and math.isfinite(sp[k])
                       for k in ("spread", "volA", "volB", "structural_spread")):
                raise ValueError("invalid discovery values")
            if not in_profile_window(sp, config):
                continue
            key = pair, direction
            if key not in selected or sp["spread"] > selected[key]["spread"]:
                selected[key] = sp

        # Track counts outside the top ten so a later peak keeps its full history.
        if len(self.peaks) + len(selected.keys() - self.peaks.keys()) > self.MAX_ROUTES:
            raise ValueError("too many discovery routes")
        for key, sp in selected.items():
            peak = self.peaks.get(key)
            if peak is None or sp["spread"] > peak["spread"]:
                peak = self.peaks[key] = dict(
                    pair=sp["pair"], direction=sp["direction"], spread=float(sp["spread"]),
                    structural_spread=float(sp["structural_spread"]), recorded_ms=ts,
                    reason=history_reason(sp), count=peak["count"] if peak else 0)
            peak["count"] += 1
        self.latest_ms = ts
        self.snapshots += 1
        self.rows += len(selected)

    def snapshot(self):
        top = sorted(self.peaks.values(), key=lambda row: -row["spread"])[:10]
        return dict(snapshots=self.snapshots, rows=self.rows, errors=self.errors,
                    latest_ms=self.latest_ms, top=[row.copy() for row in top])


def paired_depth_capacity(bids, asks, minimum_pct, quantity):
    """Matched base units whose two marginal prices still clear the entry floor.

    This upper bound ignores tick rounding, minimum lot, EMA and fees. Never
    price a larger order or a different route with this diagnostic.
    """
    if (not replay.valid_levels(bids, False) or not replay.valid_levels(asks, True)
            or not replay.finite_positive(quantity)
            or not math.isfinite(minimum_pct) or minimum_pct < 0):
        return None
    # A repeated aggregated level must not inflate available size.
    if any(left[0] == right[0] for levels in (bids, asks)
           for left, right in zip(levels, levels[1:])):
        return None
    i = j = 0
    sell = buy = matched = 0.0
    while i < len(bids) and j < len(asks):
        bid, ask = bids[i][0], asks[j][0]
        if (bid - ask) / ask * 100 <= minimum_pct + 1e-12:
            break
        if sell <= 0:
            sell = bids[i][1]
        if buy <= 0:
            buy = asks[j][1]
        take = min(sell, buy)
        matched += take
        if matched >= quantity:
            return quantity
        sell -= take
        buy -= take
        if sell <= 0:
            i += 1
        if buy <= 0:
            j += 1
    return matched


# Only size-dependent failures can benefit from pricing a smaller common lot.
# Limit this experiment to a single extra quote on the existing discovery books.
SIZE_REJECTIONS = frozenset({
    "entry_depth", "reserve_depth", "unwind_depth", "l2_entry_window",
    "entry_budget", "hard_stop_compatibility", "actual_volume", "specification_a",
    "specification_b", "ioc_volume", "ioc_specification_a", "ioc_specification_b",
    "ioc_entry_budget", "ioc_hard_stop", "ioc_price",
})


class Analysis:
    # Reporting only. Never feed an example into confirmation or paper trading.
    DEPTH_EXAMPLES = 6
    NEAR_L1_PP = 0.15

    def __init__(self):
        self.forward = Forward()
        self.counters = Counter()
        self.pairs = Counter()
        self.profile_routes = {}
        self.funding_routes = OrderedDict()
        self.nearest = {}
        self.execution = {}
        self.stop_rejections = {}
        self.depth_examples = {}
        self.lot_trials = OrderedDict()
        self.last_build = None
        self.last_profile = None
        self.discovery_l1 = DiscoveryL1()

    def record_profile_check(self, sp, reason, now):
        # Aggregate before ranking so routes which enter the top 16 late
        # retain their original bounds. Never retain the sample or its books.
        if type(now) is not int or now <= 0 or not isinstance(sp.get("direction"), str):
            return
        key = sp["pair"], sp["direction"], reason
        spread = sp["spread"]
        stats = self.profile_routes.get(key)
        if stats is None:
            self.profile_routes[key] = dict(count=1, first_ms=now, last_ms=now,
                                            peak_ms=now, peak_spread_pct=spread)
            return
        stats["count"] += 1
        stats["first_ms"] = min(stats["first_ms"], now)
        stats["last_ms"] = max(stats["last_ms"], now)
        if spread > stats["peak_spread_pct"] or (
                spread == stats["peak_spread_pct"] and now < stats["peak_ms"]):
            stats.update(peak_spread_pct=spread, peak_ms=now)

    def record_funding_check(self, sp, reason, now, audit):
        """Summarize one synchronized settlement without reading the books twice."""
        key = audit["settlement_ms"], sp["pair"], sp["direction"]
        route = self.funding_routes.get(key)
        if route is None:
            route = self.funding_routes[key] = dict(count=0, priced=0, reasons=Counter())
            if len(self.funding_routes) > 256:
                self.funding_routes.popitem(last=False)
        else:
            self.funding_routes.move_to_end(key)
        route["count"] += 1
        route["priced"] += int("budget_pct" in audit)
        route["reasons"][reason] += 1
        # Keep all costs and the verdict from the SAME observation. Fall
        # back to the largest rate gap only when no VWAP could be priced.
        rank = (audit.get("budget_pct", -math.inf), audit["edge_pct"], -now)
        if "rank" not in route or rank > route["rank"]:
            route.update(rank=rank, best=dict(audit, recorded_ms=now, reason=reason))

    def record_stop_rejection(self, event, config, sample=None):
        # Reuse the conservative result over both venue notionals. The VWAP
        # liquidation estimate and the later IOC stop use different inputs.
        net = event["initial_stop_net_pct"]
        stop = config["hard_stop_percent"]
        floor = -stop + 2 * config["slippage_percent"]
        if (net is None or not math.isfinite(net) or not math.isfinite(floor)
                or stop <= 0 or net > floor):
            return
        pair, _, _, direction = event["route"]
        key = pair, direction
        stats = self.stop_rejections.get(key)
        if stats is None:
            stats = self.stop_rejections[key] = dict(at_or_below_stop=0, reserve_only=0,
                                                      stop_pct=-stop, floor_pct=floor)
        stats["at_or_below_stop" if net <= -stop else "reserve_only"] += 1
        # Keep the whole observation nearest to passing this check, even
        # when another snapshot had a larger spread on the same route.
        if "stop_net_pct" not in stats or net > stats["stop_net_pct"]:
            stats.update(recorded_ms=event["recorded_ms"], quantity=event["quantity"],
                         gross_pct=event["gross_pct"], required_pct=event["required_pct"],
                         stop_net_pct=net, shortfall_pp=floor - net,
                         one_tick_net_pct=one_tick_stop_estimate(event, sample or {}))

    def funding_examples(self):
        def priority(item):
            (settlement, _, _), stats = item
            return settlement, stats["rank"]

        examples = []
        for (_, pair, direction), stats in nlargest(12, self.funding_routes.items(), key=priority):
            examples.append(dict(stats["best"], pair=pair, direction=direction,
                                 count=stats["count"], priced=stats["priced"],
                                 reasons=dict(stats["reasons"])))
        return examples

    def research(self, row, config):
        """Compare two price caps with and without the unwind confirmation.

        Restrict the input to ordinary observations. Relabeling a frozen
        nomination as live would bias both the direction and the lot size.
        """
        sp = row["spread"]
        if sp["spread"] <= 0 or min(sp["volA"], sp["volB"]) < config["min_volume_usd"]:
            return
        a, b = row.get("book_a"), row.get("book_b")
        quote = None
        if (sp.get("structural_verified") and a and b and a.get("bids") and a.get("asks")
                and b.get("bids") and b.get("asks")):
            short_a = sp["direction"].partition(">")[0] == sp["exchangeA"]
            high, low = (a, b) if short_a else (b, a)
            sell, buy = high["bids"][0][0], low["asks"][0][0]
            gross = 100 * (sell / buy - 1) if buy > 0 else 0
            if 0.50 <= gross <= config["max_entry_spread"]:
                # The trial takes its opening prices from depth. Preserve the
                # original crossing reserve before substituting all four quotes.
                baseline = sp.get("structural_spread")
                if (isinstance(baseline, (int, float)) and math.isfinite(baseline)
                        and all(replay.finite_positive(book[side][0][0])
                                for book in (a, b) for side in ("asks", "bids"))):
                    baseline = max(0.0, baseline) + replay.extra_close_cross_cost_pct(sp, a, b)
                quote = dict(row, spread=dict(sp, spread=gross, structural_spread=baseline,
                             bidA=a["bids"][0][0], askA=a["asks"][0][0],
                             bidB=b["bids"][0][0], askB=b["asks"][0][0]))
        for name, cap in (("ema_next", 0.05), ("tight_next", 0.025)):
            event = None
            model = config
            if quote is not None:
                model = dict(config, min_entry_spread=0.50, min_structural_deviation=0.10,
                             slippage_percent=min(cap, config["slippage_percent"]))
                event, reason = trial_event(quote, model, confirmation_stage=True)
                self.counters[name + "/" + reason] += 1
            if event is not None or self.forward.pending:
                self.forward.consider(name, row, event, model)
                self.forward.consider(name + "_converging", row, event, model)
                self.forward.consider(name + "_recent", row, event, model)

    def depth_candidate(self, row, delta):
        """Only spend an extra quote on a possible improvement near the hurdle."""
        if (row.get("capture_reason") != "discovery" or row.get("nomination_ms") is not None
                or delta < -self.NEAR_L1_PP):
            return False
        sp, now = row["spread"], row["recorded_ms"]
        previous = self.depth_examples.get((sp["pair"], sp["direction"]))
        if previous and delta <= previous["delta_pct"]:
            return False
        if (len(self.depth_examples) >= self.DEPTH_EXAMPLES
                and delta <= min(x["delta_pct"] for x in self.depth_examples.values())):
            return False
        # Diagnostic pricing accepts frozen tickers and legacy clocks. Require
        # an ordinary live ticker and both requested feeds for these examples.
        for leg in "ab":
            source = sp.get("sourceMs" + leg.upper())
            book = row.get("book_" + leg)
            if (type(source) is not int or source > now
                    or not replay.fresh_timestamp(source // 1000 * 1000, now, 1999)
                    or not isinstance(book, dict) or book.get("requested") is not True
                    or any(type(book.get(k)) is not int or book[k] > now
                           for k in ("received_ms", "updated_ms"))):
                return False
        return True

    def estimate_l1(self, row, config):
        sp = row["spread"]
        reason = history_reason(sp)
        if reason != "stable":
            self.counters["l1/unstable"] += 1
            self.counters["history/" + reason] += 1
            return None
        short_a = sp["direction"].partition(">")[0] == sp["exchangeA"]
        cost = replay.directional_ioc_break_even_pct(*replay.sample_fees(row, config), short_a, sp["spread"])
        reserve = sp.get("structural_spread")
        if cost is None or type(reserve) not in (float, int) or not math.isfinite(reserve):
            self.counters["l1/no_estimate"] += 1
            return None
        deviation = max(config["min_structural_deviation"],
                        config.get("k_sigma", 0) * (sp.get("spread_sigma_pct") or 0))
        hurdle = max(config["min_entry_spread"], max(0, reserve) + cost + deviation)
        delta = sp["spread"] - hurdle
        self.counters["l1/below" if delta < 0 else "l1/reached"] += 1
        pair = sp["pair"]
        if pair not in self.nearest or self.nearest[pair]["delta_pct"] < delta:
            self.nearest[pair] = dict(pair=pair, recorded_ms=row["recorded_ms"],
                                      gross_pct=sp["spread"], hurdle_pct=hurdle, delta_pct=delta)
        return delta, hurdle, short_a

    def economics(self, row, config, *, profile_reason=None):
        """Record depth diagnostics and return whether the ticker clears the hurdle."""
        estimate = self.estimate_l1(row, config)
        if profile_reason is not None:
            group = profile_l1_group(row, config, estimate[0] if estimate else None)
            self.counters[f"profile_l1/{group}/{profile_reason}"] += 1
        if estimate is None:
            return False
        delta, hurdle, short_a = estimate
        sp = row["spread"]
        pair = sp["pair"]
        example = self.depth_candidate(row, delta)
        if delta < 0 and not example:
            return False
        # Diagnose depth even if a fee refresh or schedule would block preflight.
        event, reason = replay.diagnose_nomination_sample(row, config)
        if example and reason == "priced" and event["initial_liquidation_net_pct"] is not None:
            sell, buy = ((row["book_a"], row["book_b"]) if short_a
                         else (row["book_b"], row["book_a"]))
            self.depth_examples[pair, sp["direction"]] = dict(
                pair=pair, direction=sp["direction"], recorded_ms=row["recorded_ms"],
                l1_pct=sp["spread"], hurdle_pct=hurdle, delta_pct=delta,
                sell_quantity=sell["bids"][0][1], buy_quantity=buy["asks"][0][1],
                paired_capacity=paired_depth_capacity(
                    sell["bids"], buy["asks"], config["min_entry_spread"], event["quantity"],
                ),
                sell_vwap=event["entry_a" if short_a else "entry_b"],
                buy_vwap=event["entry_b" if short_a else "entry_a"],
                quantity=event["quantity"], gross_pct=event["gross_pct"],
                required_pct=event["required_pct"], net_pct=event["initial_liquidation_net_pct"],
            )
            if len(self.depth_examples) > self.DEPTH_EXAMPLES:
                lowest = min(self.depth_examples, key=lambda k: self.depth_examples[k]["delta_pct"])
                del self.depth_examples[lowest]
        if delta < 0:
            return False
        if reason != "priced":
            self.counters["l2/" + reason] += 1
            return True
        if not event["budget_pass"]:
            reason = "entry_budget"
        elif not event["hard_stop_pass"]:
            reason = "hard_stop_compatibility"
            if profile_reason == reason:
                self.record_stop_rejection(event, config, row)
        else:
            reason = event["ioc_rejection"] or "priced"
        self.counters["l2/" + reason] += 1
        margin = event["gross_pct"] - event["required_pct"]
        if pair not in self.execution or self.execution[pair]["delta_pct"] < margin:
            self.execution[pair] = dict(
                pair=pair, recorded_ms=row["recorded_ms"], reason=reason,
                l1_pct=sp["spread"], gross_pct=event["gross_pct"], delta_pct=margin,
                required_pct=event["required_pct"], quantity=event["quantity"],
                stop_net_pct=event["initial_stop_net_pct"],
            )
        return True

    def minimum_lot(self, row, config, rejection):
        event, reason = replay.evaluate_minimum_lot(row, config, confirmation_stage=True)
        self.counters["min_lot/" + reason] += 1
        # Only a presently executable smaller lot belongs in the examples.
        # Earlier scanner observations can still advance its confirmation.
        if event is None or event.get("ioc_rejection"):
            return event
        sp = row["spread"]
        key = sp["pair"], sp["direction"]
        self.lot_trials[key] = dict(
            pair=sp["pair"], direction=sp["direction"], recorded_ms=row["recorded_ms"],
            reason=rejection, default_quantity=event["default_quantity"],
            quantity=event["quantity"], gross_pct=event["gross_pct"],
            required_pct=event["required_pct"], stop_net_pct=event["initial_stop_net_pct"],
        )
        self.lot_trials.move_to_end(key, last=False)
        if len(self.lot_trials) > 6:
            self.lot_trials.popitem()
        return event

    def sample(self, row, config):
        # A retained nomination and the current ticker share one pair of
        # books. Only no_persistence keeps the original nomination clock.
        original = row
        row = replay.discovery_view(original)
        now = row["recorded_ms"]
        sp = row["spread"]
        if self.last_profile != config or self.last_build != row.get("build_sha"):
            # Compare paper outcomes only within the same engine and settings.
            # Live ledger reconciliation always keeps its original baseline.
            self.forward = Forward()
            self.discovery_l1 = DiscoveryL1()
            self.pairs.clear()
            self.profile_routes.clear()
            self.funding_routes.clear()
            self.nearest.clear()
            self.execution.clear()
            self.stop_rejections.clear()
            self.depth_examples.clear()
            self.lot_trials.clear()
            self.counters.clear()
            self.started_ms = now
            self.last_profile = config
            self.last_build = row.get("build_sha")
            self.last_capture_ms = None
        if not self.last_capture_ms or now > self.last_capture_ms:
            self.counters["batches"] += 1
            if self.last_capture_ms:
                gap = now - self.last_capture_ms
                self.counters["max_batch_gap_ms"] = max(self.counters["max_batch_gap_ms"], gap)
                if gap > 250:
                    self.counters["batch_gaps_gt_250ms"] += 1
                if gap > 750:
                    self.counters["batch_gaps_gt_750ms"] += 1
            self.last_capture_ms = now
        self.counters["sampled"] += 1
        if row is not original:
            self.counters["live_nomination"] += 1
        if self.forward.open or self.forward.pending:
            self.forward.mark(row)
        self.forward.history.observe(row, config)
        if row.get("capture_reason") == "outcome_followup":
            self.counters["outcome_followup"] += 1
            return
        if not config["enabled"] or any(
            sp.get("exchange" + name) in config["disabled_exchanges"] for name in "AB"
        ):
            return
        name = sp["pair"]
        regular = row.get("capture_reason") == "discovery"
        if regular:
            self.research(row, config)
        funded = None
        if regular and row.get("funding_a") and row.get("funding_b"):
            audit = {}
            funded, why = replay.evaluate_funding(row, config, funding_audit=audit)
            self.counters["funding/" + why] += 1
            if "settlement_ms" in audit and row.get("nomination_ms") is None:
                self.record_funding_check(sp, why, now, audit)
        if regular and in_profile_window(sp, config):
            event, reason = (replay.evaluate_for_confirmation(row, config)
                             if funded is None else (None, "funding_priority"))
            clears_l1 = self.economics(row, config, profile_reason=reason)
            self.counters["profile/" + reason] += 1
            if reason == "book_freshness":
                # Separate unavailable retained books from failures on a route
                # where the engine currently requests both feeds.
                a, b = row.get("book_a") or {}, row.get("book_b") or {}
                if any(not isinstance(book, dict) or type(book.get("requested")) is not bool for book in (a, b)):
                    cause = "unknown"
                elif not (a["requested"] and b["requested"]):
                    cause = "not_requested"
                else:
                    invalid = [sp["exchange" + leg] for leg, book in (("A", a), ("B", b))
                               if not replay.valid_book(book, now)]
                    cause = ("both" if len(invalid) == 2 else invalid[0] if invalid else "clock")
                self.counters["invalid_book/" + cause] += 1
            self.pairs[(name, reason)] += 1
            if row.get("nomination_ms") is None:
                self.record_profile_check(sp, reason, now)
            self.forward.consider("profile", row, event, config)
            smaller = None
            if clears_l1 and reason in SIZE_REJECTIONS:
                smaller = self.minimum_lot(row, config, reason)
            if smaller is not None or self.forward.pending:
                self.forward.consider("min_lot", row, smaller, config)
        elif regular and self.forward.pending:
            self.forward.consider("profile", row, None, config)
            self.forward.consider("min_lot", row, None, config)

        # A live spread or turnover can cross either boundary independently
        # of the fixed values that qualified the original nomination.
        if not in_profile_window(original["spread"], config):
            if self.forward.pending:
                self.forward.consider("no_persistence", original, None, config)
            return
        event, reason = trial_event(original, config, confirmation_stage=True)
        self.counters["paper/" + reason] += 1
        if original.get("capture_reason") != "discovery":
            self.pairs[(name, "diagnostic_" + reason)] += 1
        self.forward.consider("no_persistence", original, event, config)

    def snapshot(self):
        # Keep the mixed ranking for existing readers. A busy diagnostic
        # nomination can otherwise crowd every ordinary pair out of the top 16.
        profile_pairs = Counter({key: n for key, n in self.pairs.items()
                                 if not key[1].startswith("diagnostic_")})
        routes = nlargest(16, self.profile_routes.items(), key=lambda item: item[1]["count"])
        return dict(build=self.last_build, counts=dict(self.counters),
                    discovery_l1=self.discovery_l1.snapshot(),
                    funding_routes=self.funding_examples(),
                    lot_trials=list(self.lot_trials.values()),
                    nearest=sorted(self.nearest.values(), key=lambda p: -p["delta_pct"])[:6],
                    depth_examples=sorted(self.depth_examples.values(), key=lambda p: -p["delta_pct"]),
                    execution=sorted(self.execution.values(), key=lambda p: -p["delta_pct"])[:6],
                    stop_rejections=[dict(stats, pair=pair, direction=direction)
                                     for (pair, direction), stats in self.stop_rejections.items()],
                    reasons=[dict(pair=pair, reason=why, count=n)
                             for (pair, why), n in self.pairs.most_common(16)],
                    profile_reasons=[dict(pair=pair, reason=why, count=n)
                                     for (pair, why), n in profile_pairs.most_common(16)],
                    profile_routes=[dict(pair=pair, direction=direction, reason=why, **stats)
                                    for (pair, direction, why), stats in routes],
                    history_checked=self.forward.history.checked,
                    history_passed=self.forward.history.passed,
                    paper_open=len(self.forward.open), paper_closed=self.forward.closed,
                    paper_totals=self.forward.totals)


READ_BATCH_SIZE = 640


def read_tail(db, cursor):
    latest = db.execute("SELECT max(id) FROM book_samples").fetchone()[0] or 0
    if cursor is None or latest < cursor:
        return latest, [], 0
    # Shed old research data instead of competing with the order supervisor.
    skip = max(0, latest - cursor - 2400)
    rows = db.execute("SELECT id,snapshot FROM book_samples WHERE id>? ORDER BY id LIMIT ?",
                      (cursor + skip, READ_BATCH_SIZE)).fetchall()
    return (rows[-1]["id"] if rows else cursor + skip), rows, skip


class TradeBooks:
    """Keep only public shadow JSONL around real trades, outside the rotating DB."""

    BUFFER_BYTES = 20 * 1024**2
    FILE_BYTES = 12 * 1024**2
    RETAIN = 8

    def __init__(self, out):
        self.directory = out / "trade-books"
        self.rows = deque()
        self.used = self.errors = 0
        self.ends = {}

    def observe(self, sample, raw):
        try:
            ms, pair = sample["recorded_ms"], sample["spread"]["pair"]
            if (type(ms) is not int or ms <= 0 or not isinstance(pair, str)
                    or not isinstance(raw, str) or len(raw) > 16_384 or "\n" in raw or "\r" in raw
                    or not isinstance(sample.get("book_a"), dict)
                    or not isinstance(sample.get("book_b"), dict)):
                return
            # At 220 full-depth rows/s the uncompressed window would be too
            # short for the next ledger poll. Preserve the exact SQLite text.
            packed = zlib.compress(raw.encode(), 1)
            size = sys.getsizeof(packed) + sys.getsizeof(pair) + 160
            self.rows.append((ms, pair, packed, size))
            self.used += size
            while self.rows and (self.used > self.BUFFER_BYTES or self.rows[0][0] < ms - 50_000):
                self.used -= self.rows.popleft()[3]
        except Exception:
            # Optional recording cannot invalidate a live verification or paper position.
            self.errors += 1

    def save(self, trades):
        try:
            recent = {t["id"]: t for t in trades if type(t.get("id")) is int and t["id"] > 0
                      and t.get("pair") and t.get("entry_time") and t.get("status") != "CANCELLED"}
            files = {int(name): p for p in self.directory.glob("*.jsonl.gz")
                     if (name := p.name.removesuffix(".jsonl.gz")).isdecimal()}
            keep = set(sorted(files.keys() | recent.keys(), reverse=True)[:self.RETAIN])
            for key in files.keys() - keep:
                files[key].unlink()
            for key in self.ends.keys() - keep:
                del self.ends[key]
        except Exception:
            self.errors += 1
            return
        for key in recent.keys() & keep:
            try:
                trade = recent[key]
                start = trade["entry_time"] - 10_000
                end = trade["exit_time"] + 30_000 if trade.get("exit_time") else math.inf
                if not self.rows or end < self.rows[0][0]:
                    continue
                samples = dict.fromkeys((ms, packed) for ms, pair, packed, _ in self.rows
                                        if start <= ms <= end and pair == trade["pair"])
                if samples:
                    self._append(key, sorted(samples, key=lambda x: x[0]))
            except Exception:
                self.errors += 1

    def _append(self, key, samples):
        import fcntl

        self.directory.mkdir(mode=0o700, exist_ok=True)
        path = self.directory / f"{key}.jsonl.gz"
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_APPEND | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "a+b", buffering=0) as f:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            os.fchmod(fd, 0o600)
            size = os.fstat(fd).st_size
            # Leave space for the primary status and ledger reports.
            disk = os.fstatvfs(fd)
            available = disk.f_bavail * disk.f_frsize - 4 * 1024**2
            cached, last, seen = self.ends.get(key, (0, 0, set()))
            if size != cached:
                # Restart or failed append. A scanner pass has at most 22 rows.
                # Keep both directions if the DB read split one timestamp.
                f.seek(0)
                with gzip.GzipFile(fileobj=f, mode="rb") as src:
                    tail = deque(src, maxlen=32)
                last = json.loads(tail[-1])["recorded_ms"] if tail else 0
                seen = {zlib.compress(line.rstrip(b"\n"), 1) for line in tail
                        if json.loads(line)["recorded_ms"] == last}
            new = [(ms, data) for ms, data in samples if ms > last or (ms == last and data not in seen)]
            for offset in range(0, len(new), 128):
                # Concatenated complete gzip members remain readable after every poll.
                batch = new[offset:offset + 128]
                lines = b"".join(zlib.decompress(data) + b"\n" for _, data in batch)
                chunk = gzip.compress(lines, 1, mtime=0)
                if size + len(chunk) > self.FILE_BYTES:
                    # Preserve a continuous prefix when the archive fills up.
                    self.ends[key] = size, math.inf, set()
                    self.errors += 1
                    return
                if len(chunk) > available:
                    raise OSError("insufficient space for book archive")
                try:
                    if f.write(chunk) != len(chunk):
                        raise OSError("short book archive write")
                except OSError:
                    f.truncate(size)
                    raise
                size += len(chunk)
                available -= len(chunk)
                if batch[-1][0] != last:
                    last, seen = batch[-1][0], set()
                seen.update(data for ms, data in batch if ms == last)
            self.ends[key] = size, last, seen


def render(state):
    book = state["ledger"]
    lines = ["# CEX arbitrage", "", "Updated " + stamp(state["as_of_ms"]),
             "Profile " + state["profile_id"] + " · after trade #" + str(state["after_id"]),
             "", "## Live, confirmed", "",
             f"Verified {book['verified_count']} · profitable hedges {book['wins']} · losses {book['losses']}",
             f"Net {book['net_usdt']:+.8f} USDT · unresolved {book['unresolved_count']}",
             "Goal met" if state["goal_met"] else "Watching for two profitable hedges and positive total net PnL.",
             "", "| ID | Pair | State | Exit | Net USDT |", "|---|---|---|---|---:|"]
    for row in book["trades"]:
        net = f"{row['net_usdt']:+.8f}" if row["verified"] else "pending"
        lines.append(f"| {row['id']} | {row['pair']} | {row.get('issue','verified')} | {row['close_reason']} | {net} |")
    lines += ["", "## Research only", "", "Ticks since " + stamp(state["started_ms"]),
              "Scanner observations repeat. Simulated profits never count towards the goal.",
              "The experimental model can use estimated fees and unconfirmed schedules.",
              "A gap over 750 ms invalidates the simulated exit.", ""]
    for lane, results in state["analysis"]["paper_totals"].items():
        lines.append(f"- {lane} · positive {results['wins']} · negative {results['losses']} · "
                     f"incomplete {results['incomplete']} · modeled {results['net_usdt']:+.8f} USDT")
    analysis = state["analysis"]
    mixed = analysis["reasons"]
    profile_rows = analysis.get("profile_reasons")
    if profile_rows is None:
        profile_rows = [r for r in mixed if not r["reason"].startswith("diagnostic_")]
        if sum(r["count"] for r in profile_rows) < sum(
                n for key, n in analysis["counts"].items() if key.startswith("profile/")):
            lines += ["", "This older snapshot combined profile and diagnostic results in one "
                      "list of up to 16 rows. Some profile observations have no pair breakdown."]
    diagnostics = [r for r in mixed if r["reason"].startswith("diagnostic_")]
    for title, rows in (("Profile checks", profile_rows), ("Diagnostic observations", diagnostics)):
        if rows:
            lines += ["", "### " + title, "", "| Pair | First failed check or eligibility | Observations |",
                      "|---|---|---:|"]
            for reason in rows:
                lines.append(f"| {reason['pair']} | {reason['reason']} | {reason['count']} |")
    return "\n".join(lines) + "\n"


def report(out, state):
    payload = json.dumps(state, allow_nan=False, ensure_ascii=False, indent=2) + "\n"
    atomic(out / "status.json", payload)
    atomic(out / "report.md", render(state))
    if state["goal_met"]:
        atomic(out / "verified-profit.json", payload)


def rolling_record(out, state):
    hour = state["as_of_ms"] // 3_600_000
    path = out / ("hour-%03d.json" % (hour % 168))
    atomic(path, json.dumps(state, allow_nan=False) + "\n")


def cycle(datadir, out, after_id, profile_id, once=False):
    analysis = Analysis()
    books = TradeBooks(out)
    started = now_ms()
    profile_since = started
    cursor = None
    last_report = last_history = last_row = 0
    failures = 0
    config = None
    while True:
        t = now_ms()
        if not last_report or t - last_report >= 30_000:
            with closing(readonly(datadir / "real-trader.db")) as db:
                ledger = arb_verified.summary(db, after_id, profile_id)
            books.save(ledger["trades"])
            try:
                with closing(readonly(datadir / "vps-api.db")) as db:
                    config = profile(db, profile_id)
            except (sqlite3.Error, ValueError, KeyError, TypeError):
                config = None
                analysis.forward.interrupt(t, "MISSING_CONFIG")
                failures += 1
            if config and config != analysis.last_profile:
                # The next batch may contain rows from before this profile was read.
                profile_since = t
                analysis.discovery_l1 = DiscoveryL1()
            state = dict(started_ms=getattr(analysis, "started_ms", started),
                         as_of_ms=t, after_id=after_id, profile_id=profile_id,
                         ledger=ledger, goal_met=target_met(ledger), profile=config,
                         book_capture_errors=books.errors,
                         analysis=analysis.snapshot(), shadow_last_ms=last_row, data_errors=failures)
            report(out, state)
            if t - last_history >= 600_000 or state["goal_met"]:
                rolling_record(out, state)
                last_history = t
            if state["goal_met"] or once:
                return
            last_report = t
        delay = 2
        try:
            with closing(readonly(datadir / "shadow-books.db")) as db:
                cursor, rows, lost = read_tail(db, cursor)
            if lost:
                analysis.counters["skipped_overload"] += lost
                analysis.forward.interrupt(last_row, "OVERLOAD")
            for item in rows:
                try:
                    row = json.loads(item["snapshot"])
                    last_row = row["recorded_ms"]
                    books.observe(row, item["snapshot"])
                    if config:
                        analysis.sample(row, config)
                except (ValueError, KeyError, TypeError, IndexError, ArithmeticError, AttributeError):
                    failures += 1
                    analysis.forward.interrupt(last_row, "INVALID_DATA")
            # A full read may split one timestamp or leave valid updates
            # queued. Do not invent a quote gap by jumping to wall time.
            # The next batch still uses the same cap and read-only handle.
            if len(rows) == READ_BATCH_SIZE:
                delay = 0.1
                analysis.counters["full_reads"] += 1
            else:
                if analysis.forward.open:
                    analysis.forward.advance(max(last_row, now_ms() - 5000))
                # Idle passes sleep for two seconds. Skip catch-up passes and
                # wait for a build boundary from shadow, absent in server_cache.
                if not lost and config and config["enabled"] and config == analysis.last_profile:
                    analysis.discovery_l1.poll(datadir / "vps-api.db", config,
                                               max(profile_since, analysis.started_ms))
        except sqlite3.Error:
            failures += 1
        time.sleep(delay)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--after-id", type=int, required=True)
    parser.add_argument("--profile", default="real-default")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.after_id < 0:
        parser.error("negative baseline")
    os.umask(0o077)
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    cycle(args.db_dir, args.output, args.after_id, args.profile, args.once)


if __name__ == "__main__":
    main()
