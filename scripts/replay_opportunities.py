#!/usr/bin/env python3
"""Replay Binance/KuCoin EMA exits and screen funding-capture entries.

Use --diagnose-nominations-since-ms for retained nominations. Ordinary entry
checks exclude them. A gap over 750 ms in valid exit observations leaves a
cycle unresolved. Recorded snapshots cannot prove queue position, order
acceptance, or the price observed between samples.
"""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
from contextlib import closing
import sqlite3
import sys


SCALE = 100_000_000
EXPECTED_IOC_SLIPPAGE_PER_LEG_PCT = 0.02
FEE_TTL_MS = 3_600_000
MAX_EXECUTION_BOOK_SKEW_MS = 400
MAX_EXIT_GAP_MS = 750
NOMINATION_REASONS = ("unstable_l1_nomination", "low_volume_l1_nomination")
CONCURRENT_UPDATE_TOLERANCE_MS = 1_000
FUNDING_WATCH_EDGE_PCT = 0.10
FUNDING_HAIRCUT = 0.80
FUNDING_MAX_BASIS_PCT = 0.50
FUNDING_MIN_PROFIT_PCT = 0.05


def sample_fees(sample, profile):
    """Use the same explicit fee evidence in normal and diagnostic replay."""
    spread = sample.get("spread") or {}
    overrides = profile.get("fee_overrides") or {}
    return tuple(
        overrides.get(str(spread.get(exchange, "")), sample.get(fee))
        for exchange, fee in (("exchangeA", "fee_a"), ("exchangeB", "fee_b"))
    )


def fee_fresh_for_entry(stamp, now_ms, profile):
    """Reserve time for the planned hold and exit, capped at half the fee TTL."""
    holding_ms = profile.get("max_holding_time_ms", 0)
    reserve_ms = FEE_TTL_MS // 2
    if holding_ms > 0:
        reserve_ms = min(reserve_ms, holding_ms + 10_000)
    return type(stamp) is int and stamp > 0 and 0 <= now_ms - stamp <= FEE_TTL_MS - reserve_ms


def finite_positive(value):
    return isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def quote(levels, quantity, buy):
    if not finite_positive(quantity) or not isinstance(levels, list) or not levels:
        return None
    remaining = quantity
    cost = 0.0
    previous = None
    for level in levels:
        if not isinstance(level, list) or len(level) != 2:
            return None
        price, size = level
        if not finite_positive(price) or not isinstance(size, (int, float)):
            return None
        if not math.isfinite(size) or size < 0:
            return None
        if previous is not None and ((buy and price < previous) or (not buy and price > previous)):
            return None
        previous = price
        take = min(size, remaining)
        cost += price * take
        remaining -= take
        if remaining <= quantity * 1e-10:
            filled = quantity - remaining
            return {"vwap": cost / filled, "worst": price}
    return None


def valid_levels(levels, buy):
    if not isinstance(levels, list) or not levels:
        return False
    previous = None
    for level in levels:
        if not isinstance(level, list) or len(level) != 2:
            return False
        price, size = level
        if not finite_positive(price) or not isinstance(size, (int, float)):
            return False
        if not math.isfinite(size) or size < 0:
            return False
        if previous is not None and ((buy and price < previous) or (not buy and price > previous)):
            return False
        previous = price
    return True


def covers_reserve(levels, buy, entry_vwap, usd):
    """Match book::covers_reserve on this venue's opening side."""
    if not finite_positive(entry_vwap) or not finite_positive(usd) or not valid_levels(levels, buy):
        return False
    required_qty = usd / entry_vwap
    if not finite_positive(required_qty):
        return False
    quantity = notional = 0.0
    for price, size in levels:
        quantity += size
        notional += price * size
        if not math.isfinite(quantity) or not math.isfinite(notional):
            return False
        if (required_qty - quantity <= required_qty * 1e-10
                and usd - notional <= usd * (8.0 * sys.float_info.epsilon)):
            return True
    return False


def common_quantity_step(a, b):
    def units(value):
        if not finite_positive(value):
            return None
        scaled = value * SCALE
        if scaled < 1 or scaled > 9_000_000_000_000_000:
            return None
        rounded = round(scaled)
        return rounded if abs(scaled - rounded) <= 1e-5 else None

    left, right = units(a), units(b)
    if left is None or right is None:
        return None
    divisor = math.gcd(left, right)
    multiple = left // divisor * right
    if multiple > 9_000_000_000_000_000:
        return None
    return multiple / SCALE


def lot_size(notional, price, step_a, step_b, tolerance_pct, price_b=None, *, smallest=False):
    """Nearest or smallest common lot in both discovery notional ranges."""
    step = common_quantity_step(step_a, step_b)
    if price_b is None:
        price_b = price
    if step is None or not all(finite_positive(v) for v in (notional, price, price_b)):
        return None
    if not math.isfinite(tolerance_pct) or tolerance_pct < 0:
        return None
    lower = notional * max(0.0, 1 - tolerance_pct / 100)
    upper = notional * (1 + tolerance_pct / 100)
    low_steps = lower / min(price, price_b) / step
    high_steps = upper / max(price, price_b) / step
    if not math.isfinite(low_steps) or not math.isfinite(high_steps):
        return None
    minimum = max(1, math.ceil(low_steps - 1e-10))
    maximum = math.floor(high_steps + 1e-10)
    if maximum < minimum:
        return None
    # Rust f64::round rounds positive half-steps up, unlike Python round.
    # Anchor to the larger notional, independent of venue ordering.
    preferred = math.floor(notional / max(price, price_b) / step + 0.5)
    quantity = (minimum if smallest else min(max(preferred, minimum), maximum)) * step
    epsilon = notional * 1e-9
    if not all(lower - epsilon <= quantity * p <= upper + epsilon for p in (price, price_b)):
        return None
    return quantity


def bounded_ioc_price(worst, buy, movement_pct, tick):
    """Mirror the reachable rounded limit and the adapter's second rounding."""
    if not finite_positive(worst) or not finite_positive(tick):
        return None
    if not math.isfinite(movement_pct) or movement_pct < 0:
        return None
    raw = worst * (1 + (movement_pct if buy else -movement_pct) / 100)
    if not finite_positive(raw) or not math.isfinite(raw / tick):
        return None

    def bounded(price):
        ratio = price / tick
        nearest = round(ratio)
        # Match orders::bounded_price without expanding the movement cap.
        if abs(ratio - nearest) > 1e-10 and nearest >= 1 and tick < 100_000_000:
            units = round(tick * 100_000_000)
            total = nearest * units
            if (units >= 1 and total < 2**53 and units / 100_000_000 == tick
                    and total / 100_000_000 == price):
                return price
        steps = math.floor(ratio + 1e-10) if buy else math.ceil(ratio - 1e-10)
        return steps * tick

    limit = bounded(raw)
    low, high = (worst, raw) if buy else (raw, worst)
    epsilon = min(4 * sys.float_info.epsilon * worst, tick * 1e-6)
    scale = 1 if tick >= 1 else 100_000_000
    if (not finite_positive(limit) or not low - epsilon <= limit <= high + epsilon
            or not math.isfinite(limit / tick) or bounded(limit) != limit
            or not math.isfinite(limit * scale)
            or abs(round(limit * scale) / scale - limit) > epsilon):
        return None
    return limit


def break_even_pct(fee_a, fee_b):
    if not all(isinstance(value, (int, float)) and math.isfinite(value) and 0 <= value <= 0.01
               for value in (fee_a, fee_b)):
        return None
    return 2 * (fee_a + fee_b) * 100 + 4 * EXPECTED_IOC_SLIPPAGE_PER_LEG_PCT


def directional_ioc_break_even_pct(fee_a, fee_b, is_a_higher, spread_pct):
    """Reserve both short-side fees at its entry notional relative to the buy."""
    base = break_even_pct(fee_a, fee_b)
    if base is None or not isinstance(spread_pct, (int, float)) or not math.isfinite(spread_pct):
        return None
    short_fee = fee_a if is_a_higher else fee_b
    return base + 2.0 * short_fee * max(spread_pct, 0.0)


def directional_structural_regime_is_stable(spread):
    structural_min = spread.get("structural_min")
    structural_max = spread.get("structural_max")
    return (
        spread.get("structural_verified") is True
        and spread.get("has_structural_spread") is True
        and isinstance(structural_min, (int, float))
        and isinstance(structural_max, (int, float))
        and math.isfinite(structural_min)
        and math.isfinite(structural_max)
        and structural_max >= structural_min
    )


def extra_close_cross_cost_pct(spread, book_a, book_b):
    """Reserve only widening since discovery, using the two best quotes per book."""
    def cost(bid_a, ask_a, bid_b, ask_b):
        mid_a, mid_b = (bid_a + ask_a) / 2.0, (bid_b + ask_b) / 2.0
        return 50.0 * ((ask_a - bid_a) / mid_a + (ask_b - bid_b) / mid_b)

    l1 = tuple(spread.get(key) for key in ("bidA", "askA", "bidB", "askB"))
    if not all(map(finite_positive, l1)) or l1[0] >= l1[1] or l1[2] >= l1[3]:
        # Legacy captures may lack the opposite L1 prices. Keep the recorded reserve.
        return 0.0
    l2 = cost(book_a["bids"][0][0], book_a["asks"][0][0],
              book_b["bids"][0][0], book_b["asks"][0][0])
    return max(0.0, l2 - cost(*l1))


def crossing_cost_pct(is_a_higher, entry_a, entry_b, exit_a, exit_b):
    values = (entry_a, entry_b, exit_a, exit_b)
    if not all(finite_positive(value) for value in values):
        return None
    if is_a_higher:
        immediate_gross = entry_a - exit_a + exit_b - entry_b
    else:
        immediate_gross = exit_a - entry_a + entry_b - exit_b
    cost = -immediate_gross / entry_a * 100
    return max(0.0, cost) if math.isfinite(cost) else None


def _liquidation_net_usdt(
    is_a_higher, entry_a, entry_b, exit_a, exit_b, quantity, fee_a, fee_b
):
    values = (entry_a, entry_b, exit_a, exit_b, quantity)
    if not all(finite_positive(value) for value in values):
        return None
    if not all(
        isinstance(value, (int, float)) and math.isfinite(value) and value >= 0
        for value in (fee_a, fee_b)
    ):
        return None
    gross = (
        entry_a - exit_a + exit_b - entry_b
        if is_a_higher
        else exit_a - entry_a + entry_b - exit_b
    ) * quantity
    fees = quantity * (
        entry_a * fee_a
        + entry_b * fee_b
        + exit_a * fee_a
        + exit_b * fee_b
    )
    net = gross - fees
    return net if math.isfinite(net) else None


def initial_liquidation_net_pct(
    is_a_higher, entry_a, entry_b, exit_a, exit_b, quantity, fee_a, fee_b
):
    net = _liquidation_net_usdt(
        is_a_higher, entry_a, entry_b, exit_a, exit_b, quantity, fee_a, fee_b
    )
    if net is None or not finite_positive(entry_a * quantity):
        return None
    percent = net / (entry_a * quantity) * 100
    return percent if math.isfinite(percent) else None


def hard_stop_entry_is_compatible(
    initial_net_pct, hard_stop_percent, entry_slippage_limit_per_leg_pct
):
    values = (
        initial_net_pct,
        hard_stop_percent,
        entry_slippage_limit_per_leg_pct,
    )
    return (
        all(isinstance(value, (int, float)) and math.isfinite(value) for value in values)
        and entry_slippage_limit_per_leg_pct >= 0
        and (
            hard_stop_percent <= 0
            or initial_net_pct
            > -hard_stop_percent + 2 * entry_slippage_limit_per_leg_pct
        )
    )


def fresh_timestamp(stamp, now_ms, max_age_ms):
    return (
        isinstance(stamp, int) and stamp > 0 and now_ms > 0
        and -CONCURRENT_UPDATE_TOLERANCE_MS <= now_ms - stamp <= max_age_ms
    )


def valid_book(book, now_ms, freshness_ms=750):
    if not isinstance(book, dict):
        return False
    if not fresh_timestamp(book.get("updated_ms"), now_ms, freshness_ms):
        return False
    if "received_ms" in book and not fresh_timestamp(book["received_ms"], now_ms, freshness_ms):
        return False
    bids, asks = book.get("bids"), book.get("asks")
    return (
        valid_levels(bids, False)
        and valid_levels(asks, True)
        and bids[0][1] > 0 and asks[0][1] > 0
        and bids[0][0] < asks[0][0]
    )


def book_rejection(book_a, book_b, now_ms, max_skew_ms):
    if not valid_book(book_a, now_ms) or not valid_book(book_b, now_ms):
        return "book_freshness"
    if ("received_ms" in book_a) != ("received_ms" in book_b):
        return "book_freshness"
    # Legacy captures lack both receipt stamps. Never mix the two clocks.
    clock = "received_ms" if "received_ms" in book_a else "updated_ms"
    if abs(book_a[clock] - book_b[clock]) > max_skew_ms:
        return "book_skew"
    return None


def specification_permits(spec, now_ms, quantity, price, step):
    if not isinstance(spec, dict) or not fresh_timestamp(spec.get("fetched_ms"), now_ms, 600_000):
        return False
    minimum = spec.get("min_quantity")
    maximum = spec.get("max_quantity")
    min_notional = spec.get("min_notional")
    if not all(finite_positive(v) for v in (quantity, step, price, minimum, maximum)):
        return False
    if not isinstance(min_notional, (int, float)) or not math.isfinite(min_notional) or min_notional < 0:
        return False
    steps = quantity / step
    on_grid = abs(steps - round(steps)) <= max(1.0, abs(round(steps))) * 1e-12
    return (
        minimum <= quantity <= maximum
        and quantity * price >= min_notional
        and on_grid
    )


def evaluate(sample, profile):
    """Price a candidate EMA entry using the captured books on both venues."""
    return _price_candidate(sample, profile)


def evaluate_for_confirmation(sample, profile):
    """Keep an EMA scanner observation even if its immediate IOC would fail."""
    return _price_candidate(sample, profile, confirmation_stage=True)


def evaluate_minimum_lot(sample, profile, *, confirmation_stage=False):
    """Test a strictly smaller EMA lot with complete contemporaneous evidence."""
    return _price_candidate(sample, profile, minimum_lot=True, confirmation_stage=confirmation_stage)


def evaluate_funding(sample, profile, *, funding_audit=None):
    """Screen a capture and optionally record its qualified edge and VWAP budget."""
    info_a, info_b = sample.get("funding_a"), sample.get("funding_b")
    if not isinstance(info_a, dict) or not isinstance(info_b, dict):
        return None, "funding_unavailable"
    now = sample.get("recorded_ms")
    next_a, next_b = info_a.get("next_ts"), info_b.get("next_ts")
    if not all(isinstance(value, int) for value in (now, next_a, next_b)):
        return None, "funding_unavailable"
    settlement = max(next_a, next_b)
    holding_ms = profile["max_holding_time_ms"]
    if (
        min(next_a, next_b) <= now + 60_000
        or settlement > now + 300_000
        or abs(next_a - next_b) > 60_000
        or (holding_ms > 0 and settlement + 30_000 - now > holding_ms)
    ):
        return None, "funding_window"
    rate_a, rate_b = info_a.get("rate"), info_b.get("rate")
    if not all(isinstance(v, (int, float)) and abs(v) <= 0.1 for v in (rate_a, rate_b)):
        return None, "funding_unavailable"
    spread = sample.get("spread") or {}
    short_a = str(spread.get("direction", "")).partition(">")[0] == spread.get("exchangeA")
    edge = (rate_a - rate_b if short_a else rate_b - rate_a) * 100
    if edge < FUNDING_WATCH_EDGE_PCT:
        return None, "funding_edge"
    if funding_audit is not None:
        a, b = spread.get("exchangeA"), spread.get("exchangeB")
        if {a, b} == {"binance", "kucoin"} and spread.get("direction") in (f"{a}>{b}", f"{b}>{a}"):
            funding_audit.update(settlement_ms=settlement, edge_pct=edge)
    event, reason = _price_candidate(sample, profile, funding_rates=(rate_a, rate_b),
                                     funding_audit=funding_audit)
    if event is not None:
        event["settlement_ms"] = settlement
    return event, reason


def diagnose_nomination_sample(sample, profile, bypass_volume=False):
    """Price a rejected L1 nomination without structural and fee-age gates."""
    return _price_candidate(sample, profile, diagnostic=True, bypass_volume=bypass_volume)


def _price_candidate(sample, profile, *, diagnostic=False, bypass_volume=False, funding_rates=None,
                     minimum_lot=False, funding_audit=None, confirmation_stage=False):
    spread = sample.get("spread") or {}
    exchange_a, exchange_b = spread.get("exchangeA"), spread.get("exchangeB")
    if {exchange_a, exchange_b} != {"binance", "kucoin"}:
        return None, "venues"
    now_ms = sample.get("recorded_ms")
    if not isinstance(now_ms, int):
        return None, "timestamp"
    book_a, book_b = sample.get("book_a"), sample.get("book_b")
    if minimum_lot and any(not isinstance(book, dict) or "received_ms" not in book
                           for book in (book_a, book_b)):
        return None, "book_freshness"
    rejection = book_rejection(book_a, book_b, now_ms, profile["max_book_skew_ms"])
    if rejection:
        return None, rejection
    # New samples name the exact source that the scanner priced. Older
    # captures lack provenance. Keep them replayable without inferring Pro.
    kucoin = book_a if exchange_a == "kucoin" else book_b
    if ("kucoin_pro" in book_a or "kucoin_pro" in book_b) and kucoin.get("kucoin_pro") is not True:
        return None, "kucoin_pro"
    funding = funding_rates is not None
    if not funding and not diagnostic and not directional_structural_regime_is_stable(spread):
        return None, "structural_regime"
    gross_l1 = spread.get("spread")
    baseline = 0.0 if funding else spread.get("structural_spread")
    if not all(isinstance(value, (int, float)) and math.isfinite(value)
               for value in (gross_l1, baseline)):
        return None, "spread_values"
    basis_limit = min(FUNDING_MAX_BASIS_PCT, profile["max_entry_spread"])
    if funding:
        if abs(gross_l1) > basis_limit:
            return None, "funding_basis"
    elif not profile["min_entry_spread"] <= gross_l1 <= profile["max_entry_spread"]:
        return None, "entry_window"
    if (
        not bypass_volume
        and min(float(spread.get("volA", 0)), float(spread.get("volB", 0)))
        < profile["min_volume_usd"]
    ):
        return None, "volume"

    # A retained diagnostic row may describe an old nomination while its
    # execution books keep updating. Do not count the frozen ticker as live.
    for venue, book in (("A", book_a), ("B", book_b)):
        source = spread.get("sourceMs" + venue)
        if not diagnostic and (minimum_lot or source is not None) and (
            not isinstance(source, int)
            or not fresh_timestamp(source // 1_000 * 1_000, now_ms, 1_999)
        ):
            return None, "ticker_freshness"
        bid, ask = book["bids"][0][0], book["asks"][0][0]
        if not diagnostic:
            bid = spread.get("bid" + venue, bid)
            ask = spread.get("ask" + venue, ask)
        if not finite_positive(bid) or not finite_positive(ask) or bid >= ask:
            return None, "discovery_prices"
        # Compare the same inclusive ask ceiling as discovery and both
        # live rechecks. Subtraction first can reject an exact boundary.
        width = profile.get("max_intra_spread_pct")
        if type(width) not in (int, float) or not math.isfinite(width) or width < 0:
            return None, "intra_spread"
        ceiling = bid * (1.0 + width / 100.0)
        if not math.isfinite(ceiling) or ask > ceiling:
            return None, "intra_spread"

    spec_a, spec_b = sample.get("spec_a"), sample.get("spec_b")
    if not isinstance(spec_a, dict) or not isinstance(spec_b, dict):
        return None, "specification"
    direction = spread.get("direction")
    if direction not in (f"{exchange_a}>{exchange_b}", f"{exchange_b}>{exchange_a}"):
        return None, "direction"
    short_a = direction.partition(">")[0] == exchange_a
    discovery_a = spread.get("bidA" if short_a else "askA")
    discovery_b = spread.get("askB" if short_a else "bidB")
    if not finite_positive(discovery_a) or not finite_positive(discovery_b):
        return None, "discovery_prices"
    target, tolerance = profile["notional_usdt"], profile["volume_tolerance_pct"]
    step_a, step_b = spec_a.get("quantity_step"), spec_b.get("quantity_step")
    lot_args = (target, discovery_a, step_a, step_b, tolerance, discovery_b)
    default_quantity = lot_size(*lot_args)
    if default_quantity is None:
        return None, "lot_grid"
    quantity = default_quantity
    if minimum_lot:
        # Fix the quantity before inspecting deeper prices. Never search for
        # a passing size or scale down the reserve based on the smaller fill.
        quantity = lot_size(*lot_args, smallest=True)
        if quantity is None:
            return None, "lot_grid"
        if quantity >= default_quantity:
            return None, "no_smaller_lot"

    opening_a = book_a["bids" if short_a else "asks"]
    opening_b = book_b["asks" if short_a else "bids"]
    entry_a = quote(opening_a, quantity, not short_a)
    entry_b = quote(opening_b, quantity, short_a)
    if entry_a is None or entry_b is None:
        return None, "entry_depth"
    if profile["min_depth_percent"] > 0:
        reserve_usd = target * profile["min_depth_percent"] / 100
        if (not covers_reserve(opening_a, not short_a, entry_a["vwap"], reserve_usd)
                or not covers_reserve(opening_b, short_a, entry_b["vwap"], reserve_usd)):
            return None, "reserve_depth"
    unwind_a = quote(book_a["asks" if short_a else "bids"], quantity, short_a)
    unwind_b = quote(book_b["bids" if short_a else "asks"], quantity, not short_a)
    stop = profile["hard_stop_percent"]
    if (unwind_a is None or unwind_b is None) and (stop > 0 or funding or diagnostic):
        return None, "unwind_depth"

    def spread_pct(price_a, price_b):
        sell, buy = (price_a, price_b) if short_a else (price_b, price_a)
        return (sell - buy) / buy * 100

    pa, pb = entry_a["vwap"], entry_b["vwap"]
    gross = spread_pct(pa, pb)
    if funding:
        if abs(gross) > basis_limit:
            return None, "funding_basis"
    elif not diagnostic and not profile["min_entry_spread"] <= gross <= profile["max_entry_spread"]:
        return None, "l2_entry_window"

    fee_overrides = profile.get("fee_overrides") or {}
    funding_deadline = None
    if not diagnostic:
        for exchange, key in ((exchange_a, "fee_a_updated_ms"), (exchange_b, "fee_b_updated_ms")):
            stamp = sample.get(key)
            if (minimum_lot or exchange not in fee_overrides) and not fee_fresh_for_entry(
                stamp, now_ms, profile
            ):
                return None, "fee_freshness"
        # New captures record explicit nulls when the live cache is stale.
        # Pre-upgrade books lacked these keys and cannot prove the blackout.
        if not funding and (minimum_lot or "funding_a" in sample or "funding_b" in sample):
            schedules = [sample.get(key) for key in ("funding_a", "funding_b")]
            if not all(isinstance(info, dict) and isinstance(info.get("next_ts"), int)
                       for info in schedules):
                return None, "funding_unavailable"
            first = min(info["next_ts"] for info in schedules)
            runway = min(3_600_000, max(300_000, profile["max_holding_time_ms"]))
            if not now_ms + runway < first <= now_ms + 86_400_000:
                return None, "funding_blackout"
            funding_deadline = first - 60_000
    fee_a, fee_b = sample_fees(sample, profile)
    fixed_costs = directional_ioc_break_even_pct(fee_a, fee_b, short_a, gross)
    if fixed_costs is None:
        return None, "fees"

    l2_reserve = max(0.0, baseline)
    if not funding:
        l2_reserve += extra_close_cross_cost_pct(spread, book_a, book_b)

    def ema_required(cost):
        # VWAP and every rounded IOC pair share the same observed L2 widening.
        return max(profile["min_entry_spread"],
                   l2_reserve + cost + profile["min_structural_deviation"])

    def liquidation_net(price_a, price_b, *, for_stop=False):
        if unwind_a is None or unwind_b is None:
            return None
        level = "worst" if for_stop else "vwap"
        net_a = initial_liquidation_net_pct(
            short_a, price_a, price_b, unwind_a[level], unwind_b[level], quantity, fee_a, fee_b
        )
        if not for_stop:
            return net_a
        # Admission must clear the hard stop in either venue order. Keep
        # liquidation VWAP, funding and profit targets on leg A.
        net_b = initial_liquidation_net_pct(
            not short_a, price_b, price_a, unwind_b[level], unwind_a[level], quantity, fee_b, fee_a
        )
        return min(net_a, net_b) if net_a is not None and net_b is not None else None

    def capture_budget(price_a, price_b, net_a, *, audit=None):
        # Match FundingTerms::at for each VWAP and rounded IOC pair. Normalize
        # the two payments and liquidation to the larger entry notional.
        rate_a, rate_b = funding_rates
        short, long, sell, buy = ((rate_a, rate_b, price_a, price_b) if short_a
                                  else (rate_b, rate_a, price_b, price_a))
        larger = max(price_a, price_b)
        cap = (short - long) * 100 * (min(price_a, price_b) / larger)
        projected = (short * (sell / larger) - long * (buy / larger)) * 100
        credit = min(cap, projected) * FUNDING_HAIRCUT
        if not math.isfinite(credit) or credit <= 0 or net_a is None:
            return None
        unwind = net_a * (price_a / larger)
        remaining = unwind + credit - FUNDING_MIN_PROFIT_PCT
        if audit is not None and math.isfinite(remaining):
            audit.update(qty=quantity, unwind_pct=unwind, credit_pct=credit, budget_pct=remaining)
        return remaining

    initial_net = liquidation_net(pa, pb)
    initial_stop_net = liquidation_net(pa, pb, for_stop=True)
    if funding:
        # Only the initial VWAP belongs in the audit, even if later IOC limits fail.
        budget = capture_budget(pa, pb, initial_net, audit=funding_audit)
        if budget is None:
            return None, "funding_liquidation_budget"
        required = None
    else:
        required = ema_required(fixed_costs)
        l1_costs = directional_ioc_break_even_pct(fee_a, fee_b, short_a, gross_l1)
        if l1_costs is None:
            return None, "fees"
        sigma = spread.get("spread_sigma_pct") or 0.0
        deviation = gross_l1 - max(0.0, baseline) - l1_costs
        if not diagnostic and (deviation <= 0 or deviation < max(
            profile["min_structural_deviation"], profile.get("k_sigma", 0.0) * sigma
        )):
            return None, "l1_deviation"
        budget = gross - required
    budget_pass = budget > 0 and gross <= profile["max_entry_spread"]
    if not diagnostic and not budget_pass:
        return None, "funding_liquidation_budget" if funding else "entry_budget"
    stop_pass = stop <= 0 or hard_stop_entry_is_compatible(
        initial_stop_net, stop, profile["slippage_percent"]
    )
    if not diagnostic and not stop_pass:
        return None, "hard_stop_compatibility"

    lower = target * max(0.0, 1 - tolerance / 100)
    upper = target * (1 + tolerance / 100)
    epsilon = target * 1e-9

    def valid_volumes(price_a, price_b):
        return all(lower - epsilon <= price * quantity <= upper + epsilon for price in (price_a, price_b))

    volume_data = {
        "quantity": quantity,
        "actual_volume_a_usdt": quantity * pa,
        "actual_volume_b_usdt": quantity * pb,
        "allowed_volume_min_usdt": lower,
        "allowed_volume_max_usdt": upper,
    }
    if not valid_volumes(pa, pb):
        return (volume_data if diagnostic else None), "actual_volume"
    min_notional = profile.get("binance_min_notional", 5.05)
    if min(pa, pb) * quantity < min_notional:
        return None, "min_notional"
    if not specification_permits(spec_a, now_ms, quantity, pa, step_a):
        return None, "specification_a"
    if not specification_permits(spec_b, now_ms, quantity, pb, step_b):
        return None, "specification_b"

    # Apply the managed entry checks to the same snapshot. Actual fills may
    # differ from the displayed VWAP, but must respect both rounded limits.
    def check_limits(movement):
        limit_a = bounded_ioc_price(entry_a["worst"], not short_a, movement, spec_a.get("price_tick"))
        limit_b = bounded_ioc_price(entry_b["worst"], short_a, movement, spec_b.get("price_tick"))
        limit_gross = limit_stop_net = limit_rejection = None
        if limit_a is None or limit_b is None:
            limit_rejection = "ioc_price"
        elif not valid_volumes(limit_a, limit_b):
            limit_rejection = "ioc_volume"
        elif min(limit_a, limit_b) * quantity < min_notional:
            limit_rejection = "ioc_min_notional"
        elif not specification_permits(spec_a, now_ms, quantity, limit_a, step_a):
            limit_rejection = "ioc_specification_a"
        elif not specification_permits(spec_b, now_ms, quantity, limit_b, step_b):
            limit_rejection = "ioc_specification_b"
        else:
            limit_gross = spread_pct(limit_a, limit_b)
            limit_stop_net = liquidation_net(limit_a, limit_b, for_stop=True)
            if funding:
                limit_avg = liquidation_net(limit_a, limit_b)
                remaining = capture_budget(limit_a, limit_b, limit_avg)
                if abs(limit_gross) > basis_limit or remaining is None or remaining <= 0:
                    limit_rejection = "ioc_funding_budget"
            else:
                # Each tighter pair of rounded caps changes the short notional.
                limit_costs = directional_ioc_break_even_pct(fee_a, fee_b, short_a, limit_gross)
                if (limit_costs is None
                        or not ema_required(limit_costs) < limit_gross <= profile["max_entry_spread"]):
                    limit_rejection = "ioc_entry_budget"
            if stop > 0 and not hard_stop_entry_is_compatible(limit_stop_net, stop, 0.0):
                limit_rejection = "ioc_hard_stop"
        return limit_rejection, limit_a, limit_b, limit_gross, limit_stop_net, movement

    limit_a = limit_b = limit_gross = limit_stop_net = limit_movement = None
    limit_rejection = None
    if budget_pass:
        # Match managed::fit_entry_limits. Preserve the original prices and
        # reason for diagnostics when even the tightest pair of caps fails.
        half = min(budget / 2, profile["slippage_percent"])
        selected = check_limits(half)
        if selected[0] and half > 0:
            for scale in (0.5, 0.25, 0.0):
                tighter = check_limits(half * scale)
                if tighter[0] is None:
                    selected = tighter
                    break
        limit_rejection, limit_a, limit_b, limit_gross, limit_stop_net, limit_movement = selected
    if not diagnostic and limit_rejection and not confirmation_stage:
        return None, limit_rejection

    crossing = None
    if unwind_a is not None and unwind_b is not None:
        crossing = crossing_cost_pct(short_a, pa, pb, unwind_a["vwap"], unwind_b["vwap"])
    # Exit gap is in quote currency per base unit. A change in the long
    # quote alone must not change the unit in which improvement is measured.
    gap = None
    if unwind_a is not None and unwind_b is not None:
        gap = (unwind_a["vwap"] - unwind_b["vwap"]) * (1 if short_a else -1)
    ticks = (spec_a.get("price_tick"), spec_b.get("price_tick"))
    event = {
        "recorded_ms": now_ms,
        "exit_gap": gap,
        "min_tick": min(ticks) if all(map(finite_positive, ticks)) else None,
        "gross_pct": gross,
        "required_pct": required,
        "quantity": quantity,
        "fee_a": fee_a,
        "fee_b": fee_b,
        "crossing_cost_pct": crossing,
        "initial_liquidation_net_pct": initial_net,
        "initial_stop_net_pct": initial_stop_net,
        "ioc_limit_a": limit_a,
        "ioc_limit_b": limit_b,
        "ioc_movement_pct": limit_movement,
        "ioc_limit_spread_pct": limit_gross,
        "ioc_stop_net_pct": limit_stop_net,
    }
    event.update({
        "route": (spread["pair"], exchange_a, exchange_b, direction),
        "headroom_pct": budget,
        "entry_a": pa,
        "entry_b": pb,
        "fixed_cost_pct": fixed_costs,
        "is_a_higher": short_a,
        "book_a_updated_ms": book_a["updated_ms"],
        "book_b_updated_ms": book_b["updated_ms"],
        "sample_index": sample.get("_replay_index"),
        "funding_deadline_ms": funding_deadline,
    })
    if minimum_lot:
        event["default_quantity"] = default_quantity
    if diagnostic:
        return {
            **volume_data, **event,
            "budget_pass": budget_pass,
            "hard_stop_pass": stop_pass,
            "ioc_rejection": limit_rejection,
            "both_pass": budget_pass and stop_pass and limit_rejection is None,
        }, "priced"
    if limit_rejection:
        event["ioc_rejection"] = limit_rejection
        return event, limit_rejection
    return event, "eligible"


def nomination_paper_trade(entry, samples, profile, nomination_ms):
    """First confirmed paper entry per nomination, with no future price selection."""
    # Keep the legacy nomination filter. Modern records can mark the same
    # position after discovery resumes or the quoted direction flips.
    path = (sample for sample in samples if sample.get("capture_reason") is not None
            or sample.get("nomination_ms") == nomination_ms)
    result = simulate_exit(path, entry, {**profile, "time_stop_is_exit": False})
    return {
        "entry_ms": entry["recorded_ms"],
        "quantity": entry["quantity"],
        "entry_a": entry["entry_a"],
        "entry_b": entry["entry_b"],
        "entry_gross_pct": entry["gross_pct"],
        **result,
    }


def summarize_nomination_diagnostics(
    samples, profile, since_ms=0, *, exit_samples=None, confirmation_ms=500
):
    """Aggregate executable counterfactuals for rejected L1 nominations."""
    groups = {}
    for sample in samples:
        nomination_ms = sample.get("nomination_ms")
        capture_reason = sample.get("capture_reason")
        spread = sample.get("spread") or {}
        if (
            capture_reason not in NOMINATION_REASONS
            or not isinstance(nomination_ms, int)
            or nomination_ms < since_ms
        ):
            continue
        key = (nomination_ms, capture_reason, spread.get("pair"), spread.get("direction"))
        group = groups.setdefault(key, {
            "nomination_ms": nomination_ms,
            "capture_reason": capture_reason,
            "pair": spread.get("pair"),
            "direction": spread.get("direction"),
            "l1_spread_pct": spread.get("spread"),
            "structural_spread_pct": spread.get("structural_spread"),
            "has_structural_spread": spread.get("has_structural_spread"),
            "volume_a": spread.get("volA"),
            "volume_b": spread.get("volB"),
            "source_ms_a": spread.get("sourceMsA"),
            "source_ms_b": spread.get("sourceMsB"),
            "source_skew_ms": (
                abs(spread["sourceMsA"] - spread["sourceMsB"])
                if isinstance(spread.get("sourceMsA"), int)
                and isinstance(spread.get("sourceMsB"), int)
                and spread["sourceMsA"] > 0
                and spread["sourceMsB"] > 0
                else None
            ),
            "l1_sell_top_usdt": (
                spread.get("bidSizeAUsd")
                if str(spread.get("direction", "")).startswith(
                    str(spread.get("exchangeA", ""))
                )
                else spread.get("bidSizeBUsd")
            ),
            "l1_buy_top_usdt": (
                spread.get("askSizeBUsd")
                if str(spread.get("direction", "")).startswith(
                    str(spread.get("exchangeA", ""))
                )
                else spread.get("askSizeAUsd")
            ),
            "rows": 0,
            "first_recorded_ms": None,
            "last_recorded_ms": None,
            "reasons": Counter(),
            "events": [],
            "diagnostics": [],
            "reset_count": 0,
        })
        group["rows"] += 1
        recorded_ms = sample.get("recorded_ms")
        if isinstance(recorded_ms, int):
            first = group["first_recorded_ms"]
            last = group["last_recorded_ms"]
            group["first_recorded_ms"] = recorded_ms if first is None else min(first, recorded_ms)
            group["last_recorded_ms"] = recorded_ms if last is None else max(last, recorded_ms)
        event, reason = diagnose_nomination_sample(
            sample,
            profile,
            bypass_volume=capture_reason == "low_volume_l1_nomination",
        )
        group["reasons"][reason] += 1
        if reason == "priced" and event["budget_pass"] and event["hard_stop_pass"]:
            event["reset_at_ms"] = group["reset_count"]
        else:
            group["reset_count"] += 1
        if event is not None:
            group["diagnostics"].append(event)
            if reason == "priced":
                group["events"].append(event)

    def bounds(events, field):
        values = [event[field] for event in events if event.get(field) is not None]
        return (min(values), max(values)) if values else (None, None)

    report = []
    for key in sorted(groups):
        group = groups[key]
        events = group.pop("events")
        diagnostics = group.pop("diagnostics")
        group["reasons"] = dict(group["reasons"])
        group["priced_samples"] = len(events)
        for field in (
            "gross_pct",
            "required_pct",
            "initial_liquidation_net_pct",
            "initial_stop_net_pct",
            "ioc_limit_spread_pct",
            "ioc_stop_net_pct",
            "crossing_cost_pct",
            "quantity",
        ):
            minimum, maximum = bounds(events, field)
            group[f"{field}_min"] = minimum
            group[f"{field}_max"] = maximum
        for field in (
            "quantity",
            "actual_volume_a_usdt",
            "actual_volume_b_usdt",
            "allowed_volume_min_usdt",
            "allowed_volume_max_usdt",
        ):
            minimum, maximum = bounds(diagnostics, field)
            group[f"diagnostic_{field}_min"] = minimum
            group[f"diagnostic_{field}_max"] = maximum
        group["budget_pass_samples"] = sum(event["budget_pass"] for event in events)
        group["hard_stop_pass_samples"] = sum(event["hard_stop_pass"] for event in events)
        group["ioc_rejections"] = dict(Counter(
            event["ioc_rejection"] for event in events if event["ioc_rejection"]
        ))
        group["both_pass_samples"] = sum(event["both_pass"] for event in events)
        group.pop("reset_count")
        if exit_samples is not None:
            entry = confirmed_entry(
                (event for event in events if event["budget_pass"] and event["hard_stop_pass"]),
                confirmation_ms,
            )
            group["paper_trade"] = (
                nomination_paper_trade(entry, exit_samples(), profile, group["nomination_ms"])
                if entry is not None else None
            )
        report.append(group)
    return report


def group_windows(events, gap_ms):
    windows = []
    by_route = defaultdict(list)
    for event in events:
        by_route[event["route"]].append(event)
    for route, route_events in by_route.items():
        route_events.sort(key=lambda event: event["recorded_ms"])
        current = []
        for event in route_events:
            if current and event["recorded_ms"] - current[-1]["recorded_ms"] > gap_ms:
                windows.append((route, current))
                current = []
            current.append(event)
        if current:
            windows.append((route, current))
    return sorted(windows, key=lambda window: window[1][0]["recorded_ms"])


def confirmed_entry(rows, confirmation_ms, max_observation_gap_ms=250, *, require_convergence=False):
    """Return the first scanner confirmation with two admissible IOC limits."""
    signals = scanner_confirmations(
        rows, confirmation_ms, max_observation_gap_ms, require_convergence=require_convergence,
    )
    return next((event for event in signals if not event.get("ioc_rejection")), None)


def scanner_confirmations(rows, confirmation_ms, max_observation_gap_ms=250, *, require_convergence=False):
    """Model the non-blocking production confirmation state machine.

    Require one eligible quantity, unchanged fee rates, monotone clocks
    with updates from both venues and a non-widening spread at confirmation.
    Only the experimental variants additionally require a cheaper unwind.
    """
    def ordered(row, a, b):
        # Scanner keys are directional. A and B may swap across scans.
        return (a, b) if row.get("is_a_higher", True) else (b, a)

    def fees(row):
        return ordered(row, row.get("fee_a"), row.get("fee_b"))

    def clocks(row):
        return ordered(row, row["book_a_updated_ms"], row["book_b_updated_ms"])

    minimum_gap = None
    initial = None
    previous = None
    estimated = False
    for observed in rows:
        timestamps = (
            observed.get("recorded_ms"),
            observed.get("book_a_updated_ms"),
            observed.get("book_b_updated_ms"),
        )
        if (not finite_positive(observed.get("quantity"))
                or not all(isinstance(value, (int, float)) and math.isfinite(value) for value in timestamps)):
            initial = previous = None
            continue
        if require_convergence:
            gap, tick = observed.get("exit_gap"), observed.get("min_tick")
            if (not finite_positive(tick)
                    or not isinstance(gap, (int, float)) or not math.isfinite(gap)):
                initial = previous = None
                continue
            if initial is None or tick != initial["min_tick"]:
                initial = None
                minimum_gap = gap
            else:
                minimum_gap = min(minimum_gap, gap)
        discontinuous = (
            previous is not None
            and (
                not 0 <= observed["recorded_ms"] - previous["recorded_ms"] <= max_observation_gap_ms
                or observed["quantity"] != previous["quantity"]
                or fees(observed) != fees(previous)
                or observed.get("reset_at_ms") != previous.get("reset_at_ms")
                or any(cur < prev for cur, prev in zip(clocks(observed), clocks(previous)))
            )
        )
        confirmation_due = (
            initial is not None
            and observed["recorded_ms"] >= initial["recorded_ms"] + confirmation_ms
        )
        widened_at_confirmation = (
            confirmation_due
            and observed["gross_pct"] > initial["gross_pct"] + 0.000001
        )
        failed_reversal = False
        if require_convergence and confirmation_due:
            epsilon = tick * 1e-6
            failed_reversal = (initial["exit_gap"] - gap < tick - epsilon
                               or gap - minimum_gap > tick + epsilon)
        if initial is None or discontinuous or widened_at_confirmation or failed_reversal:
            initial = observed
            minimum_gap = observed.get("exit_gap")
            estimated = bool(observed.get("estimated_metadata"))
            previous = observed
            continue
        # Keep the provenance of every tick used in this confirmation.
        # Never modify a shared event when another lane has a different start.
        estimated = estimated or bool(observed.get("estimated_metadata"))
        if (
            confirmation_due
            and all(cur > start for cur, start in zip(clocks(observed), clocks(initial)))
        ):
            # Rust consumes the confirmation before managed entry checks
            # the rounded limits. A rejected signal also needs a new window.
            yield dict(observed, estimated_metadata=True) if estimated else observed
            initial = previous = None
            continue
        previous = observed


def books_for_route(sample, route):
    spread = sample.get("spread") or {}
    exchange_a, exchange_b = route[1], route[2]
    if spread.get("pair") != route[0]:
        return None
    if spread.get("exchangeA") == exchange_a and spread.get("exchangeB") == exchange_b:
        return sample.get("book_a"), sample.get("book_b")
    if spread.get("exchangeA") == exchange_b and spread.get("exchangeB") == exchange_a:
        return sample.get("book_b"), sample.get("book_a")
    return None


def _exit_mark(entry, price_a, price_b):
    """Keep PnL on leg A and check the same net loss against both entry notionals."""
    quantity = entry["quantity"]
    net = _liquidation_net_usdt(
        entry["is_a_higher"], entry["entry_a"], entry["entry_b"], price_a, price_b,
        quantity, entry["fee_a"], entry["fee_b"],
    )
    if net is None:
        return None
    basis_a, basis_b = quantity * entry["entry_a"], quantity * entry["entry_b"]
    if not finite_positive(basis_a) or not finite_positive(basis_b):
        return None
    pct_a, pct_b = net / basis_a * 100, net / basis_b * 100
    if not math.isfinite(pct_a) or not math.isfinite(pct_b):
        return None
    return {"net_usdt": net, "net_pct": pct_a, "stop_pct": min(pct_a, pct_b)}


def exit_valuation(entry, sample, max_book_skew_ms=MAX_EXECUTION_BOOK_SKEW_MS):
    books = books_for_route(sample, entry["route"])
    now_ms = sample.get("recorded_ms")
    if books is None or not isinstance(now_ms, int):
        return None
    book_a, book_b = books
    if book_rejection(book_a, book_b, now_ms, max_book_skew_ms):
        return None
    quantity = entry["quantity"]
    is_a_higher = entry["is_a_higher"]
    quote_a = quote(
        book_a["asks" if is_a_higher else "bids"], quantity, is_a_higher
    )
    quote_b = quote(
        book_b["bids" if is_a_higher else "asks"], quantity, not is_a_higher
    )
    if quote_a is None or quote_b is None:
        return None

    average = _exit_mark(entry, quote_a["vwap"], quote_b["vwap"])
    worst = _exit_mark(entry, quote_a["worst"], quote_b["worst"])
    if average is None or worst is None:
        return None
    return {"average": average, "worst": worst}


def l1_exit_guard(entry, sample, hard_stop, position):
    """After a missing full L2 quote, veto unverifiable exits or an L1 stop.

    The supervisor uses the ticker only for risk. A crossed stop tells us
    nothing about the price available for the full market close.
    """
    sample = discovery_view(sample)
    route = entry["route"]
    if hard_stop <= 0 or books_for_route(sample, route) is None:
        return None
    # Unlabelled legacy archives retain the original L2-only gap policy.
    if "capture_reason" not in sample and sample.get("nomination_ms") is None:
        return None
    unavailable = ("l1_unavailable", None)
    now = sample["recorded_ms"]
    if sample.get("capture_reason") != "discovery" or sample.get("nomination_ms") is not None:
        # A nomination stores its original ticker. A followup stores no ticker.
        # Diagnostics follow discovery in a batch. Do not lose a live check
        # already made for this exact position and timestamp.
        return None if position.get("l1_checked_ms") == now else unavailable
    sp = sample["spread"]
    # Map to the trade's original A and B even after the spread reverses.
    a, b = ("A", "B") if sp["exchangeA"] == route[1] else ("B", "A")
    sources = (sp.get("sourceMs" + a), sp.get("sourceMs" + b))
    if any(type(t) is not int or t < 1_000 or t > now for t in sources):
        return unavailable
    # managed::manage compares whole seconds and does not apply L2 skew to L1.
    if any(now // 1_000 - t // 1_000 > 2 for t in sources):
        return None
    short_a = entry["is_a_higher"]
    pa = sp.get(("ask" if short_a else "bid") + a)
    pb = sp.get(("bid" if short_a else "ask") + b)
    if not all(type(v) in (float, int) and finite_positive(v) for v in (pa, pb)):
        return unavailable
    mark = _exit_mark(entry, pa, pb)
    if mark is None:
        return unavailable
    if mark["stop_pct"] <= -hard_stop:
        position["stop_pct"] = mark["stop_pct"]
        return "l1_hard_stop", mark["net_pct"]
    position["l1_checked_ms"] = now
    return None


def simulate_exit(samples, entry, profile):
    first_ms = entry["recorded_ms"]
    holding_ms = profile["max_holding_time_ms"]
    deadline_ms = first_ms + holding_ms if holding_ms > 0 else None
    funding_deadline = entry.get("funding_deadline_ms")
    first_deadline = min(
        (value for value in (deadline_ms, funding_deadline) if value is not None),
        default=None,
    )
    hard_stop = profile["hard_stop_percent"]
    take_profit = max(0.05, profile["take_profit_percent"])
    # Optional experiment: cap TP at a fraction of the convergence the entry
    # budget actually implies. Off by default so the baseline is unchanged.
    if profile.get("tp_from_headroom"):
        headroom = entry.get("headroom_pct")
        if isinstance(headroom, (int, float)) and math.isfinite(headroom):
            take_profit = max(0.05, min(take_profit, 0.8 * max(0.0, headroom)))
    trailing_activation = profile.get("trailing_activation_percent") or 0.0
    trailing_distance = profile.get("trailing_distance_percent") or 0.0
    time_stop_is_exit = bool(profile.get("time_stop_is_exit"))
    best_pct = -math.inf
    worst_pct = math.inf
    peak_pct = 0.0
    last = None
    last_stamp = first_ms
    max_gap_ms = 0
    position = {}
    veto = None
    for sample in samples:
        stamp = sample.get("recorded_ms")
        if not isinstance(stamp, int) or stamp < last_stamp:
            continue
        # The archive clock advances on every row. Only a valid valuation of
        # this pair at the full size can renew coverage. A stop could have
        # fired during a gap, even if the first price after it suggests TP.
        max_gap_ms = max(max_gap_ms, stamp - last_stamp)
        if max_gap_ms > MAX_EXIT_GAP_MS:
            break
        # A late observation cannot establish an exit price at the deadline.
        if first_deadline is not None and stamp > first_deadline + 250:
            break
        valuation = exit_valuation(entry, sample, profile["max_book_skew_ms"])
        if valuation is None:
            if stamp > last_stamp:
                veto = l1_exit_guard(entry, sample, hard_stop, position)
                if veto:
                    break
            continue
        last = valuation
        last_stamp = stamp
        net_pct = valuation["average"]["net_pct"]
        best_pct = max(best_pct, net_pct)
        worst_pct = min(worst_pct, net_pct)
        peak_pct = max(peak_pct, net_pct)
        # A worst-level breach triggers the exit. Estimate realized proceeds
        # from the complete book at the decision time, not the last level.
        worst_exit_pct = valuation["worst"]["net_pct"]
        stop_pct = valuation["worst"]["stop_pct"]
        if hard_stop > 0 and stop_pct <= -hard_stop:
            outcome = "HARD_STOP"
        elif (
            trailing_distance > 0
            and peak_pct >= trailing_activation
            and net_pct <= max(peak_pct - trailing_distance, 0.0)
        ):
            outcome = "TRAILING_STOP"
        elif worst_exit_pct >= take_profit:
            outcome = "TP"
        elif funding_deadline is not None and stamp >= funding_deadline:
            outcome = "FUNDING_BOUNDARY"
        elif deadline_ms is not None and stamp > deadline_ms:
            outcome = "TIME_STOP"
        else:
            continue
        return {
            "outcome": outcome,
            "max_gap_ms": max_gap_ms,
            "exit_ms": stamp,
            "net_pct": net_pct,
            "net_usdt": valuation["average"]["net_usdt"],
            "worst_exit_net_pct": worst_exit_pct,
            "stop_pct": stop_pct,
            "best_pct": best_pct,
            "worst_pct": worst_pct,
        }
    gap = max_gap_ms > MAX_EXIT_GAP_MS
    if not veto and not gap and time_stop_is_exit and deadline_ms is not None and last is not None:
        return {
            "outcome": "TIME_STOP",
            "max_gap_ms": max_gap_ms,
            "exit_ms": last_stamp,
            "net_pct": last["average"]["net_pct"],
            "net_usdt": last["average"]["net_usdt"],
            "stop_pct": last["worst"]["stop_pct"],
            "best_pct": best_pct,
            "worst_pct": worst_pct,
        }
    unresolved = {
        "outcome": "UNRESOLVED",
        "unresolved_reason": "observation_gap" if gap else "no_exit",
        "max_gap_ms": max_gap_ms,
        "exit_ms": None,
        "net_pct": None,
        "net_usdt": None,
        "best_pct": None if not math.isfinite(best_pct) else best_pct,
        "worst_pct": None if not math.isfinite(worst_pct) else worst_pct,
    }
    if veto:
        unresolved["unresolved_reason"] = veto[0]
        if veto[1] is not None:
            unresolved.update(l1_stop_ms=stamp, l1_stop_net_pct=veto[1],
                              stop_pct=position["stop_pct"])
    return unresolved


def select_sequential_cycles(cycles, max_holding_ms):
    """Apply the production invariant of at most one live trade per pair."""
    available_at = defaultdict(int)
    selected = []
    for cycle in sorted(cycles, key=lambda item: item["entry_ms"]):
        pair = cycle["pair"]
        if cycle["entry_ms"] < available_at[pair]:
            continue
        selected.append(cycle)
        if cycle.get("l1_stop_ms") is not None:
            available_at[pair] = cycle["l1_stop_ms"] + 30 * 60_000
        elif cycle["exit_ms"] is None:
            available_at[pair] = cycle["entry_ms"] + max_holding_ms if max_holding_ms > 0 else math.inf
        else:
            cooldown = 60_000 if cycle["outcome"] in ("TP", "FUNDING_BOUNDARY") else 30 * 60_000
            available_at[pair] = cycle["exit_ms"] + cooldown
    return selected


def new_replay_state():
    return {
        "reasons": Counter(), "events": [], "reset_at_ms": {},
        "funding_reasons": Counter(), "funding_routes": set(),
    }


def discovery_view(sample):
    """Use a same-cycle ticker alongside a frozen nomination, never the nomination itself."""
    live = sample.get("live_spread")
    if not isinstance(live, dict) or sample.get("capture_reason") not in NOMINATION_REASONS:
        return sample
    original = sample.get("spread")
    stamp = sample.get("nomination_ms")
    now = sample.get("recorded_ms")
    if (not isinstance(original, dict) or type(stamp) is not int or type(now) is not int
            or not 0 < stamp <= now):
        return sample
    for field in ("pair", "exchangeA", "exchangeB", "direction"):
        value = original.get(field)
        if not isinstance(value, str) or not value or live.get(field) != value:
            return sample
    return dict(sample, spread=live, capture_reason="discovery", nomination_ms=None)


def observe_sample(sample, profile, state):
    sample = discovery_view(sample)
    capture = sample.get("capture_reason")
    legacy = capture is None and sample.get("nomination_ms") is None
    if capture != "discovery" and not legacy:
        # A retained L1 nomination must neither create a new EMA or funding
        # entry nor reset confirmation. Its L2 can still value an open trade.
        reason = capture if capture in NOMINATION_REASONS or capture == "outcome_followup" else "non_discovery"
        state["reasons"][reason] += 1
        return
    funding, funding_reason = evaluate_funding(sample, profile)
    state["funding_reasons"][funding_reason] += 1
    spread = sample.get("spread") or {}
    key = (spread.get("pair"), spread.get("direction"))
    if funding is not None:
        # A capture supersedes an EMA entry on the same row. The settlement
        # event and actual fills are absent, so never book a forecast as PnL.
        pair, _, _, direction = funding["route"]
        state["funding_routes"].add((pair, direction, funding["settlement_ms"]))
        event, reason = None, "funding_priority"
    else:
        event, reason = evaluate_for_confirmation(sample, profile)
    state["reasons"][reason] += 1
    if event is not None:
        event["reset_at_ms"] = state["reset_at_ms"].get(key)
        state["events"].append(event)
    else:
        # A recorded rejection invalidates the run even when the surrounding
        # eligible samples are less than 250 ms apart.
        state["reset_at_ms"][key] = sample.get("recorded_ms")


def summarize_evaluated(
    sample_count,
    state,
    profile,
    exit_samples,
    gap_ms=5_000,
    confirmation_ms=500,
    legacy_book_samples=0,
):
    """Finish a replay from compact eligibility events.

    ``exit_samples`` is a factory so database-backed callers can reopen a
    streaming cursor only when a confirmed entry actually needs an exit scan.
    Keeping full L2 books for every rejected sample previously exhausted the
    small production VPS during parameter grids.
    """
    events = state["events"]
    windows = group_windows(events, gap_ms)
    durable = []
    cycles = []
    for route, rows in windows:
        duration = rows[-1]["recorded_ms"] - rows[0]["recorded_ms"]
        entry = confirmed_entry(rows, confirmation_ms)
        if entry is not None:
            durable.append({
                "pair": route[0],
                "direction": route[3],
                "first_ms": rows[0]["recorded_ms"],
                "last_ms": rows[-1]["recorded_ms"],
                "duration_ms": duration,
                "samples": len(rows),
                "max_headroom_pct": max(row["headroom_pct"] for row in rows),
                "max_gross_pct": max(row["gross_pct"] for row in rows),
            })
            if (
                profile.get("require_tp_headroom")
                and entry["headroom_pct"] < profile["take_profit_percent"]
            ):
                # Experiment: the entry budget cannot reach the configured TP.
                continue
            exit_result = simulate_exit(exit_samples(), entry, profile)
            cycles.append({
                "pair": route[0],
                "direction": route[3],
                "entry_ms": entry["recorded_ms"],
                "entry_gross_pct": entry["gross_pct"],
                "entry_headroom_pct": entry["headroom_pct"],
                **exit_result,
            })
    outcome_counts = Counter(cycle["outcome"] for cycle in cycles)
    sequential = select_sequential_cycles(cycles, profile["max_holding_time_ms"])
    sequential_counts = Counter(cycle["outcome"] for cycle in sequential)
    return {
        "samples": sample_count,
        "entry_check_samples": sum(state["funding_reasons"].values()),
        "legacy_book_samples": legacy_book_samples,
        "reasons": dict(state["reasons"]),
        "funding_capture": {
            "reasons": dict(state["funding_reasons"]),
            "eligible_samples": state["funding_reasons"]["eligible"],
            "distinct_route_settlements": len(state["funding_routes"]),
        },
        "eligible_samples": state["reasons"]["eligible"],
        "scanner_samples": len(events),
        "independent_windows": len(windows),
        "durable_windows": durable,
        "confirmed_cycle_outcomes": dict(outcome_counts),
        "confirmed_cycles": cycles,
        "sequential_cycle_outcomes": dict(sequential_counts),
        "sequential_cycles": sequential,
        "effective_profile": profile,
        "fee_overrides": profile.get("fee_overrides") or {},
        "limitations": [
            "Entry checks cover discovery, matching live tickers attached to nominations, and unlabelled legacy rows without a nomination. A retained ticker alone cannot authorize an entry.",
            "Rejection counts include unrequested cached books. Use the demand-aware shadow audit for feed quality.",
            "Recorded snapshots cannot prove fills, queue position, or prices between samples.",
            "Older books without received_ms use exchange event times for skew. Their local freshness cannot be established.",
            "Funding counts cover instantaneous entry economics. They exclude confirmation, orders and realized payments. Only EMA entries have simulated exits.",
            "Snapshots omit account preflight, listing age and some settlement deadlines.",
            "Without a full exit quote, a discovery L1 stop or unverifiable ticker leaves PnL unresolved. Unlabelled legacy rows use L2 only.",
            "Windows are independent. UNRESOLVED has null PnL. Observation gaps over 750 ms end the exit scan.",
            "Confirmation uses scanner observations at most 250 ms apart. Rounded IOC limits must pass on the confirming observation. A rejected signal starts a new wait.",
        ],
    }


def summarize(samples, profile, gap_ms=5_000, confirmation_ms=500):
    return summarize_profiles(lambda: iter(samples), {"one": profile}, gap_ms, confirmation_ms)["one"]


def iter_samples(path, build=None):
    """Yield decoded snapshots without retaining raw JSON or rejected books."""
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True)
    try:
        db.execute("PRAGMA query_only=ON")
        rows = db.execute("SELECT snapshot FROM book_samples ORDER BY id")
        for index, (raw,) in enumerate(rows):
            sample = json.loads(raw)
            if build is None or sample.get("build_sha") == build:
                sample["_replay_index"] = index
                yield sample
    finally:
        db.close()


def load_samples(path, build=None):
    """Compatibility helper for callers that explicitly need an in-memory set."""
    return list(iter_samples(path, build))


def summarize_database_profiles(
    path,
    build,
    profiles,
    gap_ms=5_000,
    confirmation_ms=500,
):
    """Replay a parameter grid in one streaming eligibility pass."""
    return summarize_profiles(lambda: iter_samples(path, build), profiles, gap_ms, confirmation_ms)


def summarize_profiles(sample_source, profiles, gap_ms, confirmation_ms):
    states = {key: new_replay_state() for key in profiles}
    sample_count = 0
    legacy_count = 0
    for sample in sample_source():
        sample_count += 1
        if all(isinstance(sample.get(key), dict) and "received_ms" not in sample[key]
               for key in ("book_a", "book_b")):
            legacy_count += 1
        for key, profile in profiles.items():
            observe_sample(sample, profile, states[key])

    return {
        key: summarize_evaluated(
            sample_count,
            states[key],
            profile,
            sample_source,
            gap_ms,
            confirmation_ms,
            legacy_count,
        )
        for key, profile in profiles.items()
    }


def profile_from_args(args, deviation):
    fee_overrides = {
        exchange: fee
        for exchange, fee in (
            ("binance", args.binance_fee),
            ("kucoin", args.kucoin_fee),
        )
        if fee is not None
    }
    return {
        "notional_usdt": args.notional,
        "min_entry_spread": args.min_entry,
        "max_entry_spread": args.max_entry,
        "min_structural_deviation": deviation,
        "min_depth_percent": args.min_depth_percent,
        "min_volume_usd": args.min_volume_millions * 1_000_000,
        "max_intra_spread_pct": args.max_intra_spread,
        "volume_tolerance_pct": args.volume_tolerance,
        "k_sigma": args.k_sigma,
        "binance_min_notional": args.min_notional,
        "take_profit_percent": args.take_profit,
        "hard_stop_percent": args.hard_stop,
        "slippage_percent": args.slippage_percent,
        "max_holding_time_ms": args.max_holding_ms,
        "max_book_skew_ms": args.max_book_skew_ms,
        "trailing_activation_percent": args.trailing_activation,
        "trailing_distance_percent": args.trailing_distance,
        "tp_from_headroom": args.tp_from_headroom,
        "require_tp_headroom": args.require_tp_headroom,
        "time_stop_is_exit": args.time_stop_is_exit,
        "fee_overrides": fee_overrides,
    }


def profile_from_run_config(config, technical, fee_overrides=None):
    """Replay the actual run contract, not a second manually copied profile.

    Missing technical settings fail explicitly; guessing a lot tolerance or
    spread cap makes the claimed production replay a different experiment.
    """
    fields = (
        "notional_usdt", "min_entry_spread", "max_entry_spread",
        "min_structural_deviation", "min_depth_percent", "take_profit_percent",
        "hard_stop_percent", "slippage_percent", "max_holding_time_ms",
    )
    profile = {key: float(config[key]) for key in fields}
    profile.update({
        "min_volume_usd": float(config["min_volume_millions"]) * 1_000_000,
        "max_intra_spread_pct": float(technical["intra_spread_max_pct"]),
        "volume_tolerance_pct": float(technical["vol_tolerance_pct"]),
        "k_sigma": float(technical.get("k_sigma", 0.0)),
        "binance_min_notional": float(technical.get("binance_min_notional", 5.05)),
        "max_book_skew_ms": MAX_EXECUTION_BOOK_SKEW_MS,
        # Optional experiment knobs; absent means the production baseline.
        "trailing_activation_percent": float(config.get("trailing_activation_percent", 0.0)),
        "trailing_distance_percent": float(config.get("trailing_stop_percent", 0.0)),
        "tp_from_headroom": bool(config.get("tp_from_headroom", False)),
        "require_tp_headroom": bool(config.get("require_tp_headroom", False)),
        "time_stop_is_exit": bool(config.get("time_stop_is_exit", False)),
        "fee_overrides": fee_overrides or {},
        "profile_source": "run_config",
    })
    if any(not math.isfinite(value) or value < 0 for value in profile.values()
           if isinstance(value, (int, float))):
        raise ValueError("run profile values must be finite and non-negative")
    return profile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--build")
    parser.add_argument("--run-config", type=Path,
                        help="use an immutable canary config instead of CLI strategy thresholds")
    parser.add_argument("--settings-db", type=Path,
                        help="read technical settings for older configs without technical_settings")
    parser.add_argument("--notional", type=float, default=6.0)
    parser.add_argument("--min-entry", type=float, default=0.5)
    parser.add_argument("--max-entry", type=float, default=4.0)
    parser.add_argument("--deviations", type=float, nargs="+", default=[0.05, 0.1, 0.2, 0.3])
    parser.add_argument("--min-depth-percent", type=float, default=500.0)
    parser.add_argument("--min-volume-millions", type=float, default=0.5)
    parser.add_argument("--max-intra-spread", type=float, default=1.0)
    parser.add_argument("--volume-tolerance", type=float, default=15.0)
    parser.add_argument("--k-sigma", type=float, default=0.0)
    parser.add_argument("--min-notional", type=float, default=5.05)
    parser.add_argument("--window-gap-ms", type=int, default=5_000)
    parser.add_argument("--confirmation-ms", type=int, default=500)
    parser.add_argument("--take-profit", type=float, default=0.1)
    parser.add_argument("--hard-stop", type=float, default=1.0)
    parser.add_argument("--slippage-percent", type=float, default=0.05)
    parser.add_argument("--max-holding-ms", type=int, default=1_800_000)
    parser.add_argument("--max-book-skew-ms", type=int, default=MAX_EXECUTION_BOOK_SKEW_MS)
    parser.add_argument(
        "--trailing-activation",
        type=float,
        default=0.0,
        help="arm the trailing stop after this average net percent",
    )
    parser.add_argument(
        "--trailing-distance",
        type=float,
        default=0.0,
        help="exit when average net gives back this many points from the peak",
    )
    parser.add_argument(
        "--tp-from-headroom",
        action="store_true",
        help="cap TP at 80%% of the entry budget headroom instead of a fixed target",
    )
    parser.add_argument(
        "--require-tp-headroom",
        action="store_true",
        help="reject entries whose headroom cannot reach the configured TP",
    )
    parser.add_argument(
        "--time-stop-is-exit",
        action="store_true",
        help="estimate TIME_STOP from the last mark unless a gap over 750 ms was observed",
    )
    parser.add_argument(
        "--binance-fee",
        type=float,
        help="counterfactual Binance taker fee rate used instead of captured fee freshness",
    )
    parser.add_argument(
        "--kucoin-fee",
        type=float,
        help="counterfactual KuCoin taker fee rate used instead of captured fee freshness",
    )
    parser.add_argument(
        "--diagnose-nominations-since-ms",
        type=int,
        help="report executable L2 economics for diagnostic nominations at or after this timestamp",
    )
    args = parser.parse_args()
    if any(
        fee is not None and (not math.isfinite(fee) or fee < 0)
        for fee in (args.binance_fee, args.kucoin_fee)
    ):
        parser.error("fee overrides must be finite and non-negative")
    if args.run_config is not None:
        config = json.loads(args.run_config.read_text())
        technical = config.get("technical_settings")
        if technical is None and args.settings_db is not None:
            uri = args.settings_db.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True)) as db:
                technical = dict(db.execute(
                    "SELECT key,value FROM technical_settings WHERE key IN "
                    "('intra_spread_max_pct','vol_tolerance_pct','k_sigma','binance_min_notional')"
                ))
        try:
            profile = profile_from_run_config(
                config, technical or {}, profile_from_args(args, 0)["fee_overrides"],
            )
        except (KeyError, TypeError, ValueError) as exc:
            parser.error(f"incomplete or invalid run contract: {exc}")
        if args.build is not None and args.build != config["expected_build_sha"]:
            parser.error("--build must match the run contract")
        args.build = config["expected_build_sha"]
        profiles = {"run_config": profile}
    else:
        profiles = {
            str(deviation): profile_from_args(args, deviation)
            for deviation in args.deviations
        }
    if args.diagnose_nominations_since_ms is None:
        report = summarize_database_profiles(
            args.database,
            args.build,
            profiles,
            args.window_gap_ms,
            args.confirmation_ms,
        )
    else:
        report = {
            name: {
                "effective_profile": profile,
                "fee_overrides": profile.get("fee_overrides") or {},
                "nomination_diagnostics": summarize_nomination_diagnostics(
                    iter_samples(args.database, args.build),
                    profile,
                    args.diagnose_nominations_since_ms,
                    exit_samples=lambda: iter_samples(args.database, args.build),
                    confirmation_ms=args.confirmation_ms,
                ),
                "limitations": [
                    "The nominated structural/volume gate and fee-timestamp gate are intentionally bypassed for diagnosis.",
                    "Paper trades assume full VWAP fills at the first confirmed opportunity with the frozen nomination baseline.",
                    "Private readiness and funding blackout are unverified. Missing quotes can hide earlier exits.",
                    "A saved nomination needs its matching live ticker to verify an L1 stop. Followups have no ticker.",
                    "Observation gaps over 750 ms end the exit scan with UNRESOLVED and null PnL.",
                    "Each nomination is independent. These estimates are excluded from realized PnL.",
                ],
            }
            for name, profile in profiles.items()
        }
    print(json.dumps(report, indent=2, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
