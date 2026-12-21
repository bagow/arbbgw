"""Reconcile the live bot's SQLite journal without connecting to any exchange."""


def summary(db, after_id, profile_id):
    """Audit one snapshot. Designed for inspect.getsource on a read-only host.

    All verified outcomes contribute to net_usdt. Only a balanced pair of
    opposing entries can win. Unresolved trades never contribute a provisional
    PnL. The journal cannot establish that an exchange has posted all charges.
    """
    import json
    import math
    import re
    import sqlite3
    from collections import deque

    class Incomplete(Exception):
        pass

    def require(ok, code):
        if not ok:
            raise Incomplete(code)

    def number(x):
        require(type(x) in (float, int) and math.isfinite(x), "missing_or_invalid_number")
        return x

    def matches(actual, expected, code):
        require(math.isclose(number(actual), number(expected), rel_tol=1e-10, abs_tol=1e-9), code)

    def duplicate_receipts():
        # An exchange order may belong to only one client order. Include earlier
        # and other-profile trades on the same symbols so copying a receipt into
        # the monitored range cannot turn a historical win into a new one.
        seen, duplicates = set(), set()
        rows = db.execute("""
            SELECT t.pair,o.exchange,o.observation FROM trades t
            JOIN execution_orders o ON o.trade_id=t.id
            WHERE t.pair IN (SELECT pair FROM trades WHERE id>? AND profile_id=?
                             AND status='CLOSED' AND accounting_status='VERIFIED')
        """, (after_id, profile_id))
        for row in rows:
            try:
                obs = json.loads(row["observation"])
                order_id = obs.get("order_id")
                if not isinstance(order_id, str) or not obs.get("filled_quantity", 0) > 0:
                    continue
            except (TypeError, ValueError, AttributeError, RecursionError):
                # The per-trade audit rejects malformed evidence in scope.
                continue
            key = row["exchange"], row["pair"], order_id.strip()
            if key in seen:
                duplicates.add(key)
            seen.add(key)
        return duplicates

    def capture_evidence(t, leg, fills, events, earliest, settlement):
        # Match Journal::funding_bounds and settlement::capture_window. A
        # fee-only update can arrive after the position was already flat.
        first_send, last_close, proven_open = math.inf, -math.inf, 0.0
        for client, submitted, qty, reduce in fills:
            history = db.execute("""
                SELECT observed_ms,observation FROM execution_observations
                WHERE client_id=? ORDER BY observed_ms
            """, (client,))
            confirmed = next((h["observed_ms"] for h in history
                              if json.loads(h["observation"])["filled_quantity"] == qty),
                             t["exit_time"])
            require(t["entry_time"] <= submitted <= confirmed <= t["exit_time"], "fill_time")
            if reduce:
                last_close = max(last_close, confirmed)
                if submitted <= settlement:
                    proven_open -= qty
            else:
                first_send = min(first_send, submitted)
                if confirmed < earliest:
                    proven_open += qty
        require(first_send <= last_close, "missing_fill_times")
        overlaps = first_send <= settlement and last_close >= earliest
        end = last_close
        if overlaps and proven_open > 1e-9:
            end = max(end, settlement + 90_000)
        require(all(first_send <= when <= end for when, _ in events), "funding_time")
        if overlaps:
            require(any(abs(when - settlement) <= 90_000 for when, _ in events),
                    "missing_settlement_" + leg)

    def funding(t, opened, fills):
        events = {"a": [], "b": []}
        for event in db.execute(
                "SELECT exchange,time_ms,cost FROM funding_events WHERE trade_id=?", (t["id"],)):
            leg = "a" if event["exchange"] == t["exchange_a"] else "b"
            require(event["exchange"] == t["exchange_" + leg] and opened[leg] > 0,
                    "funding_attribution")
            when = number(event["time_ms"])
            require(t["entry_time"] <= when <= t["exit_time"] + 90_000, "funding_time")
            events[leg].append((when, number(event["cost"])))

        # A capture needs an actual ledger entry on each exposed venue.
        # Zero is valid only when explicitly reported for that settlement.
        row = db.execute("SELECT plan FROM execution_plans WHERE trade_id=?", (t["id"],)).fetchone()
        require(row is not None, "missing_plan")
        plan = json.loads(row["plan"])
        if plan["signal"].get("funding_capture"):
            latest = number(plan["funding_settlement_ms"])
            times = plan.get("funding_settlements_ms")
            legacy = times is None
            if legacy:
                times = [latest, latest]
            require(len(times) == 2 and max(times) == latest and min(times) > 0
                    and latest - min(times) <= 60_000, "funding_schedule")
            for leg, settlement in zip("ab", times):
                if opened[leg]:
                    earliest = number(settlement) - (60_000 if legacy else 0)
                    require(earliest > 0, "funding_schedule")
                    capture_evidence(t, leg, fills[leg], events[leg], earliest, settlement)
        elif plan.get("funding_settlements_ms") is not None:
            times = plan["funding_settlements_ms"]
            require(isinstance(times, list) and len(times) == 2
                    and all(type(ts) is int and ts > t["entry_time"] for ts in times)
                    and plan.get("funding_settlement_ms") is None
                    and min(times) - 60_000 == plan.get("funding_deadline_ms"), "funding_schedule")
            for leg, settlement in zip("ab", times):
                if opened[leg]:
                    capture_evidence(t, leg, fills[leg], events[leg], settlement, settlement)
        elif plan.get("funding_deadline_ms") is not None and all(opened.values()):
            # Legacy EMA plans persist the earlier boundary minus EXIT_BUFFER_MS,
            # without identifying the venue. Detect at least an empty ledger
            # when a stalled two-sided close crosses that boundary.
            earliest = number(plan["funding_deadline_ms"]) + 60_000
            if t["entry_time"] <= earliest <= t["exit_time"]:
                require(any(abs(when - earliest) <= 90_000
                            for values in events.values() for when, _ in values),
                        "missing_boundary_funding")
        return {leg: math.fsum(cost for _, cost in values) for leg, values in events.items()}

    def audit(t):
        cancelled = t["status"] == "CANCELLED"
        require(cancelled or (t["status"] == "CLOSED" and t["accounting_status"] == "VERIFIED"),
                "pending")
        a, b = t["exchange_a"], t["exchange_b"]
        require(a and b and a != b, "venues")
        opened, closed = dict.fromkeys("ab", 0.0), dict.fromkeys("ab", 0.0)
        entry, exit_, fees = (dict.fromkeys("ab", 0.0) for _ in range(3))
        buys = {}
        fills = {"a": [], "b": []}
        for row in db.execute(
                "SELECT leg,exchange,client_id,created_ms,request,observation FROM execution_orders "
                "WHERE trade_id=?", (t["id"],)):
            req, obs = json.loads(row["request"]), json.loads(row["observation"])
            require(row["leg"] in ("A", "B"), "leg")
            leg = row["leg"].lower()
            require(row["exchange"] == t["exchange_" + leg] and req["pair"] == t["pair"]
                    and req["client_id"] == row["client_id"], "order_attribution")
            state = obs["state"]
            require(state in ("Filled", "Cancelled", "Rejected"), "nonterminal")
            qty, requested = number(obs["filled_quantity"]), number(req["quantity"])
            require(requested > 0 and 0 <= qty <= requested * (1 + 1e-8), "fill_quantity")
            if not qty:
                require(state != "Filled" and obs.get("fee") in (None, 0), "invalid_no_fill")
                continue
            require(not cancelled and state != "Rejected", "unexpected_fill")
            require(state != "Filled" or math.isclose(qty, requested, rel_tol=1e-8),
                    "incomplete_fill")
            order_id = obs.get("order_id")
            require(isinstance(order_id, str) and order_id.strip(), "missing_receipt")
            key = row["exchange"], t["pair"], order_id.strip()
            require(key not in duplicates, "duplicate_receipt")
            price = number(obs["average_price"])
            require(price > 0, "fill_price")
            fees[leg] += number(obs.get("fee"))
            reduce, buy = req["reduce_only"], req["is_buy"]
            require(type(reduce) is bool and type(buy) is bool, "side")
            fills[leg].append((row["client_id"], row["created_ms"], qty, reduce))
            entry_buy = buy != reduce
            require(buys.setdefault(leg, entry_buy) == entry_buy, "inconsistent_side")
            if reduce:
                closed[leg] += qty
                exit_[leg] += price * qty
            else:
                opened[leg] += qty
                entry[leg] += price * qty

        if cancelled:
            fields = ("pnl", "gross_pnl", "commission_cost", "funding_cost",
                      "opened_qty_a", "opened_qty_b", "closed_qty_a", "closed_qty_b")
            require(all(t[k] in (None, 0) for k in fields) and not db.execute(
                "SELECT 1 FROM funding_events WHERE trade_id=?", (t["id"],)).fetchone(),
                "cancelled_with_exposure")
            return None

        require(buys and len(set(buys.values())) == len(buys), "missing_or_same_side_entries")
        require(0 < number(t["entry_time"]) <= number(t["exit_time"]), "trade_time")
        costs = funding(t, opened, fills)
        gross = {}
        for leg in "ab":
            require(abs(opened[leg] - closed[leg]) <= 1e-9, "residual")
            require((opened[leg] > 0) == (closed[leg] > 0), "unpaired_fills")
            matches(t["opened_qty_" + leg], opened[leg], "opened_qty")
            matches(t["closed_qty_" + leg], closed[leg], "closed_qty")
            if opened[leg]:
                matches(t["entry_price_" + leg], entry[leg] / opened[leg], "entry_price")
                matches(t["exit_price_" + leg], exit_[leg] / closed[leg], "exit_price")
            gross[leg] = (exit_[leg] - entry[leg]) * (1 if buys.get(leg) else -1)
            matches(t["pnl_" + leg], gross[leg], "leg_gross")
            matches(t["fee_" + leg], fees[leg], "leg_fee")
            matches(t["net_pnl_" + leg], gross[leg] - fees[leg] - costs[leg], "leg_net")
        matches(t["gross_pnl"], sum(gross.values()), "gross")
        matches(t["commission_cost"], sum(fees.values()), "fees")
        matches(t["funding_cost"], sum(costs.values()), "funding")
        net = sum(gross.values()) - sum(fees.values()) - sum(costs.values())
        matches(t["pnl"], net, "net")
        balanced = len(buys) == 2 and math.isclose(opened["a"], opened["b"], rel_tol=1e-8)
        # The entry side comes from filled orders, even when the prices
        # crossed or the two venue spreads did not move at all.
        short_leg = ("B" if buys["a"] else "A") if balanced else None
        return net, balanced, short_leg

    def public_row(t):
        # Never pass free-form accounting errors, request JSON or IDs through.
        out = {"id": t["id"]}
        allowed = {
            "status": ("OPEN", "ENTRY", "CLOSING", "CLOSED", "RECONCILING", "CANCELLED"),
            "accounting_status": ("PENDING", "FUNDING_PENDING", "FEES_PENDING", "VERIFIED",
                                  "LEGACY_UNVERIFIED"),
            "close_reason": ("TP", "MANUAL_CLOSE", "HARD_STOP", "TRAILING_STOP", "TIME_STOP",
                             "FUNDING_CAPTURE_COMPLETE", "FUNDING_BOUNDARY", "PARTIAL_HEDGE",
                             "ENTRY_UNFILLED", "HEDGE_UNAVAILABLE", "DUAL_ENTRY_UNKNOWN",
                             "ORDER_OUTCOME_UNKNOWN", "INTERRUPTED_ENTRY"),
        }
        for name, codes in allowed.items():
            out[name] = t[name] if t[name] in codes else None
        for name in ("pair", "exchange_a", "exchange_b"):
            val = t[name]
            pattern = r"[a-zA-Z0-9_.-]{1,44}USDT" if name == "pair" else r"[a-z0-9]{1,16}"
            out[name] = val if isinstance(val, str) and re.fullmatch(pattern, val) else None
        for name in ("entry_time", "exit_time", "entry_price_a", "entry_price_b",
                     "exit_price_a", "exit_price_b", "opened_qty_a", "opened_qty_b",
                     "closed_qty_a", "closed_qty_b", "gross_pnl", "commission_cost",
                     "funding_cost", "pnl"):
            val = t[name]
            out[name] = val if type(val) in (float, int) and math.isfinite(val) else None
        return out

    def describe_timing(item):
        # Local journal clocks only. Neither an acknowledgement nor a later
        # fee correction is evidence of when the final quantity first appeared.
        if not item["verified"]:
            return
        timings = {}
        for order in db.execute("""
            SELECT leg,client_id,created_ms,request,observation
            FROM execution_orders WHERE trade_id=?
        """, (item["id"],)):
            try:
                obs = json.loads(order["observation"])
                qty = obs["filled_quantity"]
                if qty <= 0:
                    continue
                phase = "exit" if json.loads(order["request"])["reduce_only"] else "entry"
                key = phase + "_" + order["leg"].lower()
                created = order["created_ms"]
                for row in db.execute("""
                    SELECT observed_ms,observation FROM execution_observations
                    WHERE client_id=? AND observed_ms>=? AND observed_ms<=? ORDER BY observed_ms
                """, (order["client_id"], created, item["exit_time"])):
                    first = json.loads(row["observation"])
                    if (first.get("order_id") == obs["order_id"]
                            and first.get("filled_quantity") == qty):
                        elapsed = row["observed_ms"] - created
                        if type(elapsed) is int and 0 <= elapsed <= item["exit_time"] - item["entry_time"]:
                            timings[key] = max(timings.get(key, 0), elapsed)
                        break
            except (TypeError, ValueError, KeyError, AttributeError, RecursionError, OverflowError):
                continue
        if timings:
            item["observed_ms"] = timings

    def describe_entry(item):
        # One snapshot covers both legs. Keep unmatched or empty events in
        # the count so a second, malformed record cannot hide a duplicate.
        def unique_object(pairs):
            obj = dict(pairs)
            if len(obj) != len(pairs):
                raise ValueError
            return obj

        def exit_leg(leg):
            if leg is None:
                return None
            if not isinstance(leg, dict):
                raise ValueError
            clean_leg = {}
            for key in ("best_price", "best_qty", "worst_price", "after_best_price"):
                value = leg[key]
                if key != "after_best_price" or value is not None:
                    if number(value) <= 0:
                        raise ValueError
                clean_leg[key] = value
            return clean_leg

        def pair(values):
            if not isinstance(values, list) or len(values) != 2:
                raise ValueError
            return [number(v) for v in values]

        try:
            rows = db.execute("""
                SELECT e.at_ms,e.detail,o.request FROM execution_events e
                LEFT JOIN execution_orders o ON o.trade_id=e.trade_id
                    AND o.client_id=e.client_id AND o.leg='A'
                WHERE e.trade_id=? AND e.event='ENTRY_CHECKED' LIMIT 2
            """, (item["id"],)).fetchall()
            if len(rows) != 1:
                return
            when, detail, request = rows[0]
            if json.loads(request, object_pairs_hook=unique_object)["reduce_only"] is not False:
                return
            values = json.loads(detail, object_pairs_hook=unique_object)
            quote = values["quote_ms"]
            if (type(when) is not int or type(quote) is not int or quote != when
                    or not item["entry_time"] <= quote <= item["exit_time"]):
                return
            # Exchange updates may predate the local reservation. Check both
            # clocks against the quote with the same bounds as the live scanner.
            updated = pair(values["updated_ms"])
            fees = pair(values["fee_rates"])
            if (any(type(t) is not int or t <= 0 or not -1_000 <= quote - t <= 750 for t in updated)
                    or any(not 0 <= fee <= 0.01 for fee in fees)):
                return
            clean = dict(quote_ms=quote, updated_ms=updated, fee_rates=fees)
            if "structural_reserve_pct" in values:
                reserve = number(values["structural_reserve_pct"])
                if reserve < 0:
                    return
                clean["structural_reserve_pct"] = reserve
            for name in ("vwap", "ioc"):
                raw = values[name]
                prices = pair(raw["prices"])
                budget = number(raw["budget_pct"])
                if min(prices) <= 0 or budget <= 0:
                    return
                view = dict(prices=prices, spread_pct=number(raw["spread_pct"]), budget_pct=budget)
                for key in ("net_pct", "worst_pct", "credit_pct"):
                    view[key] = None if raw[key] is None else number(raw[key])
                # Legacy events only measured the worst exit against leg A.
                # Preserve the separate admission mark only when recorded.
                if "worst_stop_pct" in raw:
                    stop, worst = raw["worst_stop_pct"], view["worst_pct"]
                    if (stop is None) != (worst is None):
                        return
                    if stop is not None and number(stop) > worst:
                        return
                    view["worst_stop_pct"] = stop
                if view["credit_pct"] is not None and view["credit_pct"] < 0:
                    return
                clean[name] = view
            item["entry_check"] = clean
            # Publish depth only as a complete A/B pair. A bad diagnostic
            # cannot discard the already validated entry prices and fees.
            depth = values.get("exit_depth")
            if isinstance(depth, list) and len(depth) == 2:
                clean["exit_depth"] = [exit_leg(leg) for leg in depth]
        except (Incomplete, sqlite3.Error, TypeError, KeyError, ValueError, RecursionError, OverflowError):
            return

    def describe_exit(item):
        # Advisory only. Never count trigger estimates as exchange receipts.
        row = db.execute("""
            SELECT detail FROM execution_events WHERE trade_id=?
            AND event='SEND_STARTED' AND detail IS NOT NULL
            ORDER BY at_ms, id LIMIT 1
        """, (item["id"],)).fetchone()
        if not row:
            return
        try:
            values = json.loads(row[0])
            source = values.get("source")
            if source not in ("L2", "L1", "unavailable"):
                return
            details = {"source": source}
            for field in ("quote_ms", "net_pct", "worst_pct", "hard_stop_pct",
                          "price_a", "price_b", "worst_a", "worst_b"):
                val = values.get(field)
                if type(val) in (float, int) and math.isfinite(val):
                    details[field] = val
            marks = values.get("exit_marks")
            if isinstance(marks, dict):
                # Signed extrema describe a possible exit. Keep these out of
                # actual PnL and ignore unknown fields in the execution event.
                clean = {}
                if type(marks.get("partial")) is bool:
                    clean["partial"] = marks["partial"]
                for key in ("l2_polls", "l2_price_runs", "l1_polls", "missing_polls", "max_l2_gap_ms"):
                    v = marks.get(key)
                    if type(v) is int and v >= 0:
                        clean[key] = v
                # The first full-size valuation is the baseline. Each later
                # joint price run can change either or both closing limits.
                runs = clean.get("l2_price_runs", 0)
                changes = {name: marks.get(name) for name in
                           ("l2_worst_changes_a", "l2_worst_changes_b")}
                if (0 < runs <= clean.get("l2_polls", 0) < 2**64
                        and all(type(n) is int and 0 <= n < runs for n in changes.values())):
                    clean.update(changes)
                rejected = marks.get("l2_rejections")
                if isinstance(rejected, dict):
                    reasons = ("missing_a", "missing_b", "exchange_age_a", "exchange_age_b",
                               "receipt_age_a", "receipt_age_b", "invalid_a", "invalid_b",
                               "depth_a", "depth_b", "changed", "skew")
                    counts = {key: n for key in reasons
                              if type(n := rejected.get(key)) is int and 0 < n < 2**64}
                    # A failed L2 read falls back to L1 or leaves the poll
                    # unpriced. Each such poll records at most one reason.
                    if counts and ("l1_polls" not in clean or "missing_polls" not in clean
                                   or sum(counts.values()) <= clean["l1_polls"] + clean["missing_polls"]):
                        clean["l2_rejections"] = counts
                for key in ("first", "last", "first_l2", "last_l2", "best_vwap",
                            "worst_vwap", "best_limit", "worst_limit"):
                    when = marks.get(key + "_ms")
                    if type(when) is int and item["entry_time"] <= when <= item["exit_time"]:
                        clean[key + "_ms"] = when
                        v = marks.get(key + "_pct")
                        if (key.startswith(("best_", "worst_")) and clean.get("l2_polls")
                                and type(v) in (float, int) and math.isfinite(v)):
                            clean[key + "_pct"] = v
                if clean:
                    details["exit_marks"] = clean
            item["exit_signal"] = details
            # A malformed optional stop must not hide the rest of the signal.
            # Only the source-specific mark shares its prices and costs.
            if source == "unavailable":
                return
            reference = details.get("worst_pct" if source == "L2" else "net_pct")
            stop = values.get("stop_pct")
            if (reference is not None and type(stop) in (float, int)
                    and math.isfinite(stop) and stop <= reference
                    and (stop < 0) == (reference < 0)):
                details["stop_pct"] = stop
        except (ValueError, TypeError, AttributeError, RecursionError, OverflowError):
            return

    wins = losses = unresolved = 0
    first_win = None
    results = []
    recent = deque(maxlen=12)
    own_transaction = not db.in_transaction
    if own_transaction:
        db.execute("BEGIN")
    try:
        duplicates = duplicate_receipts()
        for t in db.execute("SELECT * FROM trades WHERE id>? AND profile_id=? ORDER BY id",
                            (after_id, profile_id)):
            item = public_row(t)
            try:
                result = audit(t)
            except Incomplete as exc:
                item["issue"] = str(exc)
            except (TypeError, ValueError, KeyError, AttributeError, OverflowError, RecursionError):
                item["issue"] = "invalid_evidence"
            else:
                if result is None:  # an empty cancellation
                    continue
                net, balanced, short_leg = result
                results.append(net)
                item.update(balanced=balanced, net_usdt=net)
                if balanced:
                    item["short_leg"] = short_leg
                if balanced and net > 1e-9 and t["pnl"] > 1e-9:
                    wins += 1
                    if first_win is None:
                        first_win = t["id"]
                if net < 0:
                    losses += 1
            item["verified"] = "issue" not in item
            unresolved += int(not item["verified"])
            recent.appendleft(item)
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='execution_observations'").fetchone():
            for item in recent:
                describe_timing(item)
        event_fields = {row[1] for row in db.execute("PRAGMA table_info(execution_events)")}
        if {"trade_id", "event", "at_ms", "detail"} <= event_fields:
            for item in recent:
                if "id" in event_fields:
                    describe_exit(item)
                if "client_id" in event_fields and item["verified"]:
                    describe_entry(item)
    finally:
        if own_transaction:
            db.rollback()

    return dict(verified_count=len(results), wins=wins, losses=losses,
                net_usdt=math.fsum(results), unresolved_count=unresolved,
                trades=list(recent), first_win_id=first_win, clean=unresolved == 0)
