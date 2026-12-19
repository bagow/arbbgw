#!/usr/bin/env python3
"""Read-only ongoing trade verification and forward replay. No exchange client."""
import argparse
from collections import Counter, OrderedDict, deque
from contextlib import closing
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import sqlite3
import time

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


def trial_event(sample, config):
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
    if event["ioc_rejection"]:
        return None, event["ioc_rejection"]
    if not all(leg in sample and sample[leg].get("received_ms") for leg in ("book_a", "book_b")):
        return None, "missing_clock"
    event["estimated_metadata"] = None in times or any(
        not isinstance(sample.get("fee_" + leg + "_updated_ms"), int)
        or not 0 <= now - sample["fee_" + leg + "_updated_ms"] <= replay.FEE_TTL_MS
        for leg in "ab"
    )
    return event, "eligible"


def check_next_quote(entry, sample, config, first=None):
    """Keep the first new depth quote on each venue within the same 250 ms window."""
    books = replay.books_for_route(sample, entry["route"])
    now = sample["recorded_ms"]
    elapsed = now - entry["recorded_ms"]
    if not books or not 0 < elapsed <= 250:
        return "NO_ENTRY_QUOTE"
    if first is None:
        first = {}
    for leg, book, side in zip("ab", books, (not entry["is_a_higher"], entry["is_a_higher"])):
        if not isinstance(book, dict):
            return "NO_ENTRY_QUOTE"
        received, updated = book.get("received_ms"), book.get("updated_ms")
        if not isinstance(received, int) or not isinstance(updated, int):
            return "NO_ENTRY_QUOTE"
        if leg in first:
            # A rolled-back quote cannot price an exit on the confirming row.
            if received < first[leg][0] or updated < first[leg][1]:
                return "NO_ENTRY_QUOTE"
            continue
        if (received <= entry["recorded_ms"]
                or received <= entry.get("book_" + leg + "_received_ms", 0)
                or updated <= entry["book_" + leg + "_updated_ms"]):
            continue
        if received > entry["recorded_ms"] + 250 or not replay.valid_book(book, now):
            return "NO_ENTRY_QUOTE"
        cap = entry["entry_" + leg]
        quote = replay.quote(book["asks" if side else "bids"], entry["quantity"], side)
        hit = quote is not None and (quote["worst"] <= cap * (1 + 1e-12) if side
                                     else quote["worst"] >= cap * (1 - 1e-12))
        first[leg] = (received, updated, hit)
    if len(first) < 2:
        return "WAIT" if elapsed < 250 else "NO_ENTRY_QUOTE"
    if abs(first["a"][0] - first["b"][0]) > config["max_book_skew_ms"]:
        return "NO_ENTRY_QUOTE"
    return ("NO_FILL", "ONE_SIDED", "REACHABLE")[sum(hit for _, _, hit in first.values())]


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
        trade = dict(lane=lane, pair=pair, direction=entry["route"][3],
                     entry_ms=entry["recorded_ms"], end_ms=when, outcome=reason,
                     quantity=entry["quantity"], entry_gross_pct=entry["gross_pct"],
                     estimated_metadata=entry.get("estimated_metadata", False),
                     net_usdt=value)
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
                continue
            avg = valuation["average"]["net_pct"]
            worst = valuation["worst"]["net_pct"]
            if not all(map(math.isfinite, (avg, worst))):
                continue
            pos["last"] = now
            pos["peak"] = max(pos["peak"], avg)
            distance = config["trailing_distance_percent"]
            if now > pos["deadline"] + 250:
                self.close(key, now, "NO_DEADLINE_QUOTE")
                continue
            if config["hard_stop_percent"] > 0 and worst <= -config["hard_stop_percent"]:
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

    def consider(self, lane, sample, event, config, *, next_quote=False):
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
        seq.append(event)
        if len(seq) > 24:
            del seq[:-24]
        confirmed = replay.confirmed_entry(
            seq, 500, require_convergence=lane.endswith("_converging"),
        )
        if confirmed is None:
            return
        # Both opposing legs must fit the limits. Use the actual rounded caps,
        # not a mid-price or a hindsight-picked best entry.
        self.pending.pop(route, None)
        entry = dict(confirmed, entry_a=confirmed["ioc_limit_a"], entry_b=confirmed["ioc_limit_b"])
        if lane.endswith("_recent") and not self.history.supports(entry, config):
            return
        if next_quote:
            for leg in "ab":
                received = sample["book_" + leg].get("received_ms")
                if not received:
                    return
                entry["book_" + leg + "_received_ms"] = received
        deadline = now + (config["max_holding_time_ms"] or 3_600_000)
        if entry.get("funding_deadline_ms"):
            deadline = min(deadline, entry["funding_deadline_ms"])
        self.open[key] = dict(entry=entry, config=config, last=now, peak=0.0, deadline=deadline,
                              pending_fill=next_quote, first_quotes={})


class Analysis:
    def __init__(self):
        self.forward = Forward()
        self.counters = Counter()
        self.pairs = Counter()
        self.nearest = {}
        self.execution = {}
        self.last_build = None
        self.last_profile = None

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
                quote = dict(row, spread=dict(sp, spread=gross,
                             bidA=a["bids"][0][0], askA=a["asks"][0][0],
                             bidB=b["bids"][0][0], askB=b["asks"][0][0]))
        for name, cap in (("ema_next", 0.05), ("tight_next", 0.025)):
            event = None
            model = config
            if quote is not None:
                model = dict(config, min_entry_spread=0.50, min_structural_deviation=0.10,
                             slippage_percent=min(cap, config["slippage_percent"]))
                event, reason = trial_event(quote, model)
                self.counters[name + "/" + reason] += 1
            if event is not None or self.forward.pending:
                self.forward.consider(name, row, event, model, next_quote=True)
                self.forward.consider(name + "_converging", row, event, model, next_quote=True)
                self.forward.consider(name + "_recent", row, event, model, next_quote=True)

    def economics(self, row, config):
        """Check the price hurdle independently of fee refresh and L2 availability."""
        sp = row["spread"]
        if not replay.directional_structural_regime_is_stable(sp):
            self.counters["l1/unstable"] += 1
            return
        cost = replay.break_even_pct(*replay.sample_fees(row, config))
        if cost is None:
            self.counters["l1/no_estimate"] += 1
            return
        deviation = max(config["min_structural_deviation"],
                        config.get("k_sigma", 0) * (sp.get("spread_sigma_pct") or 0))
        hurdle = max(config["min_entry_spread"], max(0, sp["structural_spread"]) + cost + deviation)
        delta = sp["spread"] - hurdle
        self.counters["l1/below" if delta < 0 else "l1/reached"] += 1
        pair = sp["pair"]
        if pair not in self.nearest or self.nearest[pair]["delta_pct"] < delta:
            self.nearest[pair] = dict(pair=pair, recorded_ms=row["recorded_ms"],
                                      gross_pct=sp["spread"], hurdle_pct=hurdle, delta_pct=delta)
        if delta < 0:
            return
        # Diagnose depth even if a fee refresh or schedule would block preflight.
        event, reason = replay.diagnose_nomination_sample(row, config)
        if reason != "priced":
            self.counters["l2/" + reason] += 1
            return
        if not event["budget_pass"]:
            reason = "entry_budget"
        elif not event["hard_stop_pass"]:
            reason = "hard_stop_compatibility"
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

    def sample(self, row, config):
        now = row["recorded_ms"]
        sp = row["spread"]
        if self.last_profile != config or self.last_build != row.get("build_sha"):
            # Compare paper outcomes only within the same engine and settings.
            # Live ledger reconciliation always keeps its original baseline.
            self.forward = Forward()
            self.pairs.clear()
            self.nearest.clear()
            self.execution.clear()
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
            funded, why = replay.evaluate_funding(row, config)
            self.counters["funding/" + why] += 1
        if (not config["min_entry_spread"] <= sp["spread"] <= config["max_entry_spread"]
                or min(sp["volA"], sp["volB"]) < config["min_volume_usd"]):
            if self.forward.pending:
                if regular:
                    self.forward.consider("profile", row, None, config)
                self.forward.consider("no_persistence", row, None, config)
            return
        if regular:
            self.economics(row, config)
            event, reason = replay.evaluate(row, config) if funded is None else (None, "funding_priority")
            self.counters["profile/" + reason] += 1
            self.pairs[(name, reason)] += 1
            self.forward.consider("profile", row, event, config, next_quote=True)
        # Keep the alternate model separate even when both accept the same sample.
        event, reason = trial_event(row, config)
        self.counters["paper/" + reason] += 1
        if not regular:
            self.pairs[(name, "diagnostic_" + reason)] += 1
        self.forward.consider("no_persistence", row, event, config)

    def snapshot(self):
        return dict(build=self.last_build, counts=dict(self.counters),
                    nearest=sorted(self.nearest.values(), key=lambda p: -p["delta_pct"])[:6],
                    execution=sorted(self.execution.values(), key=lambda p: -p["delta_pct"])[:6],
                    reasons=[dict(pair=pair, reason=why, count=n)
                             for (pair, why), n in self.pairs.most_common(16)],
                    history_checked=self.forward.history.checked,
                    history_passed=self.forward.history.passed,
                    paper_open=len(self.forward.open), paper_closed=self.forward.closed,
                    paper_totals=self.forward.totals)


def read_tail(db, cursor):
    latest = db.execute("SELECT max(id) FROM book_samples").fetchone()[0] or 0
    if cursor is None or latest < cursor:
        return latest, [], 0
    # Shed old research data instead of competing with the order supervisor.
    skip = max(0, latest - cursor - 2400)
    rows = db.execute("SELECT id,snapshot FROM book_samples WHERE id>? ORDER BY id LIMIT 640",
                      (cursor + skip,)).fetchall()
    return (rows[-1]["id"] if rows else cursor + skip), rows, skip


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
    lines += ["", "| Pair | First failed check or eligibility | Observations |", "|---|---|---:|"]
    for reason in state["analysis"]["reasons"]:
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
    started = now_ms()
    cursor = None
    last_report = last_history = last_row = 0
    failures = 0
    config = None
    while True:
        t = now_ms()
        if not last_report or t - last_report >= 30_000:
            with closing(readonly(datadir / "real-trader.db")) as db:
                ledger = arb_verified.summary(db, after_id, profile_id)
            try:
                with closing(readonly(datadir / "vps-api.db")) as db:
                    config = profile(db, profile_id)
            except (sqlite3.Error, ValueError, KeyError, TypeError):
                config = None
                analysis.forward.interrupt(t, "MISSING_CONFIG")
                failures += 1
            state = dict(started_ms=getattr(analysis, "started_ms", started),
                         as_of_ms=t, after_id=after_id, profile_id=profile_id,
                         ledger=ledger, goal_met=target_met(ledger), profile=config,
                         analysis=analysis.snapshot(), shadow_last_ms=last_row, data_errors=failures)
            report(out, state)
            if t - last_history >= 600_000 or state["goal_met"]:
                rolling_record(out, state)
                last_history = t
            if state["goal_met"] or once:
                return
            last_report = t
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
                    if config:
                        analysis.sample(row, config)
                except (ValueError, KeyError, TypeError, IndexError, ArithmeticError, AttributeError):
                    failures += 1
                    analysis.forward.interrupt(last_row, "INVALID_DATA")
            if analysis.forward.open:
                analysis.forward.advance(max(last_row, now_ms() - 5000))
        except sqlite3.Error:
            failures += 1
        time.sleep(2)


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
