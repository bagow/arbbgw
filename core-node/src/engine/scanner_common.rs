//! Common scanner helpers — shared between EMA scanner and HFT scanner.
//!
//! Common scanner helpers used by the EMA scanner.

/// Conservative expected execution cost used for profitability filtering.
///
/// `TradingSettings::slippage_percent` is an IOC price-limit ceiling, not an
/// estimate that every fill is expected to consume. The two controls must stay
/// independent: using that ceiling as a
/// guaranteed cost can make the configured entry window mathematically
/// unreachable (for example a 2% ceiling with a 2.5% maximum spread).
pub const EXPECTED_IOC_SLIPPAGE_PER_LEG_PCT: f64 = 0.02;
/// Funding routes below this projected one-payment edge are not worth spending
/// scarce executable-book and private-preflight capacity on. Final admission
/// is substantially stricter and uses immediate liquidation economics.
pub const FUNDING_CAPTURE_WATCH_EDGE_PCT: f64 = 0.10;
/// Minimum retained profit for a funding capture. It must not inherit the EMA
/// take-profit: a 2% EMA target would require a 2% funding edge, which does not
/// exist, and would silently disable the only defensible positive-EV path.
pub const FUNDING_CAPTURE_MIN_PROFIT_PCT: f64 = 0.05;
/// Projected rates can still change before settlement and the two leg
/// notionals are never perfectly identical. Spend only this fraction of the
/// displayed differential when authorizing an order.
pub const FUNDING_CAPTURE_CREDIT_HAIRCUT: f64 = 0.80;
/// Large venue dislocations are precisely where historical funding captures
/// lost more to basis movement than they received in funding. Do not enter
/// that regime even if the instantaneous liquidation snapshot still fits.
pub const FUNDING_CAPTURE_MAX_BASIS_PCT: f64 = 0.50;

/// Funding received by the short leg minus funding paid by the long leg, in
/// percentage points of notional. A negative value means the selected spread
/// direction would pay more funding than it receives.
pub fn directional_funding_edge_pct(
    exchange_a: &str,
    direction: &str,
    funding_a: f64,
    funding_b: f64,
) -> Option<f64> {
    if exchange_a.is_empty()
        || direction.is_empty()
        || !funding_a.is_finite()
        || !funding_b.is_finite()
        || funding_a.abs() > 0.1
        || funding_b.abs() > 0.1
    {
        return None;
    }
    let edge = if direction_starts_at(direction, exchange_a) {
        funding_a - funding_b
    } else {
        funding_b - funding_a
    } * 100.0;
    edge.is_finite().then_some(edge)
}

/// Exact first-venue test for `"A>B"` direction strings. `starts_with` would
/// misclassify if one venue name were ever a prefix of another.
pub fn direction_starts_at(direction: &str, exchange: &str) -> bool {
    direction
        .split('>')
        .next()
        .is_some_and(|first| first == exchange)
}

pub fn conservative_funding_credit_pct(edge_pct: f64) -> Option<f64> {
    (edge_pct.is_finite() && edge_pct > 0.0)
        .then_some(edge_pct * FUNDING_CAPTURE_CREDIT_HAIRCUT)
}

/// Value the two projected payments at their own entry notionals. Entry prices
/// are estimates of settlement marks, never evidence of a realized payment.
/// Use the larger leg for both the minimum profit and the net unwind. Cap the
/// credit in quote currency at the old rate differential on the smaller leg,
/// so switching venue order cannot create additional spending capacity.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FundingTerms {
    pub credit_pct: f64,
    liquidation_scale: f64,
}

impl FundingTerms {
    pub fn at(short_a: bool, rates: (f64, f64), a: f64, b: f64) -> Option<Self> {
        if ![a, b].iter().all(|v| v.is_finite() && *v > 0.0)
            || ![rates.0, rates.1].iter().all(|v| v.is_finite() && v.abs() <= 0.1)
        {
            return None;
        }
        let (short, long, sell, buy) = if short_a {
            (rates.0, rates.1, a, b)
        } else {
            (rates.1, rates.0, b, a)
        };
        let raw_pct = (short - long) * 100.0;
        if raw_pct < FUNDING_CAPTURE_WATCH_EDGE_PCT {
            return None;
        }
        let larger = a.max(b);
        let cap = raw_pct * (a.min(b) / larger);
        let projected = (short * (sell / larger) - long * (buy / larger)) * 100.0;
        Some(Self {
            credit_pct: conservative_funding_credit_pct(projected.min(cap))?,
            liquidation_scale: a / larger,
        })
    }

    /// Use identical notional scaling for public ranking. A deficit can
    /// rank a probe, while only budget() can authorize a positive margin.
    pub fn ranking_margin(self, liquidation_pct_a: f64) -> f64 {
        liquidation_pct_a * self.liquidation_scale + self.credit_pct - FUNDING_CAPTURE_MIN_PROFIT_PCT
    }

    pub fn budget(self, liquidation_pct_a: f64) -> Option<f64> {
        funding_capture_budget(
            liquidation_pct_a * self.liquidation_scale,
            self.credit_pct,
            FUNDING_CAPTURE_MIN_PROFIT_PCT,
        )
    }
}

/// Remaining IOC movement budget after a synchronized funding payment covers
/// the loss from immediately unwinding the newly opened position and the
/// configured minimum profit. This deliberately does not count the visible
/// cross-venue basis as profit: unchanged basis produces no trading PnL.
pub fn funding_capture_budget(
    immediate_liquidation_net_pct: f64,
    funding_edge_pct: f64,
    minimum_profit_pct: f64,
) -> Option<f64> {
    if ![
        immediate_liquidation_net_pct,
        funding_edge_pct,
        minimum_profit_pct,
    ]
    .iter()
    .all(|value| value.is_finite())
        || funding_edge_pct <= 0.0
        || minimum_profit_pct < 0.0
    {
        return None;
    }
    let budget = immediate_liquidation_net_pct + funding_edge_pct - minimum_profit_pct;
    (budget > 0.0).then_some(budget)
}

/// Equal-notional floor for four taker fees and four expected IOC slips.
/// Fee rates are fractional (0.0005 = 0.05%). The result is a percent.
pub fn ioc_break_even_pct(fee_a: f64, fee_b: f64) -> f64 {
    2.0 * (fee_a + fee_b) * 100.0 + 4.0 * EXPECTED_IOC_SLIPPAGE_PER_LEG_PCT
}

/// EMA spreads are measured against the purchase notional. Reserve both
/// commissions on each venue at its own entry price. The short notional is
/// (1 + spread_pct / 100) times the long one. Keep the floor for negative
/// spreads and the same expected slippage allowance for all four orders.
pub fn directional_ioc_break_even_pct(
    fee_a: f64,
    fee_b: f64,
    is_a_higher: bool,
    spread_pct: f64,
) -> f64 {
    // Validate before max() can turn a NaN spread into a zero adjustment.
    if !spread_pct.is_finite()
        || !(0.0..=0.01).contains(&fee_a)
        || !(0.0..=0.01).contains(&fee_b)
    {
        return f64::INFINITY;
    }
    let short_fee = if is_a_higher { fee_a } else { fee_b };
    ioc_break_even_pct(fee_a, fee_b) + 2.0 * short_fee * spread_pct.max(0.0)
}

/// Net PnL percent if both newly opened legs were immediately liquidated at
/// the current executable quotes. This uses the same leg-A entry-value
/// denominator as managed-trade mark-to-market accounting.
pub fn initial_liquidation_net_pct(
    is_a_higher: bool,
    entry_a: f64,
    entry_b: f64,
    exit_a: f64,
    exit_b: f64,
    quantity: f64,
    fee_a: f64,
    fee_b: f64,
) -> Option<f64> {
    if ![
        entry_a, entry_b, exit_a, exit_b, quantity, fee_a, fee_b,
    ]
    .iter()
    .all(|value| value.is_finite())
        || [entry_a, entry_b, exit_a, exit_b, quantity]
            .iter()
            .any(|value| *value <= 0.0)
        || fee_a < 0.0
        || fee_b < 0.0
    {
        return None;
    }
    let gross = if is_a_higher {
        entry_a - exit_a + exit_b - entry_b
    } else {
        exit_a - entry_a + entry_b - exit_b
    } * quantity;
    let fees = quantity
        * (entry_a * fee_a + entry_b * fee_b + exit_a * fee_a + exit_b * fee_b);
    let percent = (gross - fees) / (entry_a * quantity) * 100.0;
    percent.is_finite().then_some(percent)
}

/// Keep the original leg-A percentage for evidence. Before opening a new
/// pair, both possible orderings of the two venue records must pass the
/// same stop. Reuse the full calculation, including the original rounding
/// on each ordering, so no previously failing ordering can be admitted.
pub(crate) fn entry_liquidation_by_leg(
    short_a: bool,
    entry_a: f64,
    entry_b: f64,
    exit_a: f64,
    exit_b: f64,
    quantity: f64,
    fee_a: f64,
    fee_b: f64,
) -> Option<[f64; 2]> {
    let a = initial_liquidation_net_pct(
        short_a, entry_a, entry_b, exit_a, exit_b, quantity, fee_a, fee_b,
    )?;
    let b = initial_liquidation_net_pct(
        !short_a, entry_b, entry_a, exit_b, exit_a, quantity, fee_b, fee_a,
    )?;
    Some([a, b])
}

/// A trade must not start on, or within the configured maximum movement of its
/// two opening IOC legs from, its own hard-stop boundary. A disabled hard stop
/// remains compatible by definition.
pub fn hard_stop_entry_is_compatible(
    initial_net_pct: f64,
    hard_stop_percent: f64,
    entry_slippage_limit_per_leg_pct: f64,
) -> bool {
    initial_net_pct.is_finite()
        && hard_stop_percent.is_finite()
        && entry_slippage_limit_per_leg_pct.is_finite()
        && entry_slippage_limit_per_leg_pct >= 0.0
        && (hard_stop_percent <= 0.0
            || initial_net_pct
                > -hard_stop_percent + 2.0 * entry_slippage_limit_per_leg_pct)
}

/// Inclusive, bid-relative width limit used by discovery and both scanner
/// reads. Computing a percentage from rounded quotes can exceed the limit
/// even when the ask is exactly at the highest permitted price.
#[inline]
pub(crate) fn intra_spread_within_limit(bid: f64, ask: f64, limit_pct: f64) -> bool {
    if !bid.is_finite()
        || !ask.is_finite()
        || !limit_pct.is_finite()
        || bid <= 0.0
        || ask <= bid
        || limit_pct <= 0.0
    {
        return false;
    }
    let max_ask = bid * (1.0 + limit_pct / 100.0);
    max_ask.is_finite() && ask <= max_ask
}

/// Sum the two half-widths relative to each venue's midpoint. Use the
/// same arithmetic for discovery and both levels of execution checks.
pub(crate) fn close_cross_cost_pct(a: (f64, f64), b: (f64, f64)) -> f64 {
    let width = |(bid, ask): (f64, f64)| (ask - bid) / ((bid + ask) / 2.0);
    (width(a) + width(b)) * 50.0
}

/// Return the verified structural reserve used by every EMA entry.
///
/// `min_structural_deviation` controls the additional deviation required by
/// the profile. Zero disables only that extra margin; it must not turn a
/// persistent venue premium into presumed profit or bypass historical warmup.
pub fn configured_structural_reserve(
    min_structural_deviation: f64,
    structural_verified: bool,
    observed_structural_spread: f64,
) -> Option<f64> {
    if !min_structural_deviation.is_finite()
        || !observed_structural_spread.is_finite()
        || min_structural_deviation < 0.0
    {
        return None;
    }
    structural_verified.then_some(observed_structural_spread.max(0.0))
}

/// Require the selected venue premium to have remained on the same side of
/// zero for the complete structural observation window.
///
/// A verified EMA alone is not enough: after a basis direction flip its mean
/// can be close to zero while the live spread is several percent. Treating that
/// regime change as a mean-reverting excursion creates a fictitious entry
/// budget. `has_structural_spread` becomes true only after roughly 24 hours in
/// one direction.
pub fn directional_structural_regime_is_stable(
    structural_verified: bool,
    has_structural_spread: bool,
    structural_min: f64,
    structural_max: f64,
) -> bool {
    structural_verified
        && has_structural_spread
        && structural_min.is_finite()
        && structural_max.is_finite()
        && structural_max >= structural_min
}

/// Remaining two-leg price budget after preserving the configured entry rules.
///
/// `min_structural_deviation` is the required net excursion beyond both the
/// structural baseline and round-trip execution costs. Treating it as a
/// substitute for those costs (`max(deviation, break_even)`) overstates the
/// available edge and can admit a trade that cannot retain the configured
/// deviation after fees.
pub fn entry_execution_budget(
    gross_spread: f64,
    min_entry_spread: f64,
    max_entry_spread: f64,
    structural_reserve: f64,
    min_structural_deviation: f64,
    break_even_pct: f64,
) -> Option<f64> {
    if ![
        gross_spread,
        min_entry_spread,
        max_entry_spread,
        structural_reserve,
        min_structural_deviation,
        break_even_pct,
    ]
    .iter()
    .all(|value| value.is_finite())
        || min_entry_spread < 0.0
        || max_entry_spread < min_entry_spread
        || structural_reserve < 0.0
        || min_structural_deviation < 0.0
        || break_even_pct < 0.0
        || gross_spread < min_entry_spread
        || gross_spread > max_entry_spread
    {
        return None;
    }
    let structural_floor = structural_reserve + break_even_pct + min_structural_deviation;
    let required = min_entry_spread.max(structural_floor);
    let budget = gross_spread - required;
    (budget > 0.0).then_some(budget)
}

/// Budget used only to decide whether an executable L2 stream is worth warming.
///
/// Keep the verified structural baseline and round-trip costs fully reserved;
/// discount only user-configured entry/deviation margins. This creates useful
/// headroom before a real signal without subscribing to a persistent venue
/// premium which cannot become profitable at the configured entry rules.
pub fn prewarm_execution_budget(
    gross_spread: f64,
    min_entry_spread: f64,
    max_entry_spread: f64,
    structural_reserve: f64,
    min_structural_deviation: f64,
    break_even_pct: f64,
    prewarm_ratio: f64,
) -> Option<f64> {
    if !prewarm_ratio.is_finite() || !(0.0..=1.0).contains(&prewarm_ratio) {
        return None;
    }
    entry_execution_budget(
        gross_spread,
        min_entry_spread * prewarm_ratio,
        max_entry_spread,
        structural_reserve,
        min_structural_deviation * prewarm_ratio,
        break_even_pct,
    )
}

/// Return the exact user-configured cumulative L2 depth requirement. Zero disables it.
pub fn required_depth_usd(trade_volume: f64, min_depth_percent: f64) -> Option<f64> {
    if trade_volume.is_finite()
        && min_depth_percent.is_finite()
        && trade_volume > 0.0
        && min_depth_percent > 0.0
    {
        Some(trade_volume * min_depth_percent / 100.0)
    } else {
        None
    }
}

/// A venue minimum above this amount cannot be satisfied at any valid price.
/// Use the same floating-point allowance in discovery and at execution.
pub fn max_entry_notional(target: f64, tolerance_pct: f64) -> f64 {
    target * (1.0 + tolerance_pct / 100.0) + target * 1e-9
}

/// Check both legs against the configured lower and upper order-volume bounds.
pub fn volumes_within_tolerance(
    target: f64,
    tolerance_pct: f64,
    actual_a: f64,
    actual_b: f64,
) -> bool {
    if ![target, tolerance_pct, actual_a, actual_b]
        .iter()
        .all(|value| value.is_finite())
        || target <= 0.0
        || tolerance_pct < 0.0
        || actual_a <= 0.0
        || actual_b <= 0.0
    {
        return false;
    }
    let lower = target * (1.0 - tolerance_pct / 100.0).max(0.0);
    let upper = max_entry_notional(target, tolerance_pct);
    let epsilon = target * 1e-9;
    [actual_a, actual_b]
        .iter()
        .all(|actual| *actual >= lower - epsilon && *actual <= upper)
}

/// Choose the common lot nearest the target on the higher-priced leg,
/// constrained by both venues. Map traversal order must not affect quantity.
/// With the same bounds this is the smaller of the two leg-based choices.
pub fn compute_lot_size(
    trade_volume: f64,
    entry_a: f64,
    entry_b: f64,
    mult_a: f64,
    mult_b: f64,
    vol_tolerance_pct: f64,
) -> Option<LotSize> {
    if ![trade_volume, entry_a, entry_b].iter().all(|x| x.is_finite() && *x > 0.0)
        || !vol_tolerance_pct.is_finite()
        || vol_tolerance_pct < 0.0
    {
        return None;
    }
    let step = common_quantity_step(mult_a, mult_b)?;
    let tolerance = vol_tolerance_pct / 100.0;
    let min_qty = trade_volume * (1.0 - tolerance).max(0.0) / entry_a.min(entry_b);
    let max_qty = trade_volume * (1.0 + tolerance) / entry_a.max(entry_b);
    let lower = (min_qty / step - 1e-10).ceil().max(1.0);
    let upper = (max_qty / step + 1e-10).floor();
    if !lower.is_finite() || !upper.is_finite() || lower > upper {
        return None;
    }
    let preferred = (trade_volume / entry_a.max(entry_b) / step).round();
    let phys_qty = preferred.clamp(lower, upper) * step;
    if !volumes_within_tolerance(
        trade_volume, vol_tolerance_pct, phys_qty * entry_a, phys_qty * entry_b,
    ) {
        return None;
    }
    Some(LotSize {
        phys_qty,
        contracts_a: phys_qty / mult_a,
        contracts_b: phys_qty / mult_b,
    })
}

/// Exact common grid for decimal exchange quantity steps (up to 8 decimals).
/// Quantity step is not the size of a derivative contract.
pub fn common_quantity_step(a: f64, b: f64) -> Option<f64> {
    const SCALE: f64 = 100_000_000.0;
    fn units(x: f64) -> Option<u64> {
        let n = x * SCALE;
        if !x.is_finite()
            || x <= 0.0
            || n < 1.0
            || n > 9_000_000_000_000_000.0
            || (n - n.round()).abs() > 1e-5
        {
            return None;
        }
        Some(n.round() as u64)
    }
    let (a, b) = (units(a)?, units(b)?);
    let (mut x, mut y) = (a, b);
    while y != 0 {
        let r = x % y;
        x = y;
        y = r;
    }
    let lcm = (a / x).checked_mul(b)?;
    if lcm > 9_000_000_000_000_000 {
        return None;
    }
    Some(lcm as f64 / SCALE)
}

/// Result of lot size computation.
pub struct LotSize {
    /// Physical quantity (base asset) — identical for both legs.
    pub phys_qty: f64,
    /// Number of contracts for exchange A.
    pub contracts_a: f64,
    /// Number of contracts for exchange B.
    pub contracts_b: f64,
}

/// Check listing age across all exchanges. Returns the oldest elapsed seconds.
/// Returns `i64::MAX` if age data is missing for the spread legs (safe fallback).
///
/// # Arguments
/// * `exchange_a`, `exchange_b` — the two spread legs
/// * `pair` — the trading pair
/// * `e_ctx` — engine context with launch_times
/// * `now_s` — current time in seconds
pub fn check_listing_age(
    exchange_a: &str,
    exchange_b: &str,
    pair: &str,
    e_ctx: &crate::state::EngineContext,
    now_s: i64,
) -> i64 {
    let lmap = &e_ctx.launch_times;
    let mut oldest_elapsed = -1i64;
    let mut missing_date_for_legs = false;

    // 1. Check the active legs
    for ex in [exchange_a, exchange_b] {
        let age = lmap
            .get(&format!("{}:{}", ex, pair))
            .map(|r| *r)
            .unwrap_or(0);
        if age > 0 {
            let el = now_s - age;
            if el > oldest_elapsed {
                oldest_elapsed = el;
            }
        } else {
            missing_date_for_legs = true;
        }
    }

    // 2. Check all other potential exchanges for the absolute oldest listing
    for ex in [
        "binance", "bybit", "gate", "kucoin", "bitget", "bingx", "bitmex", "ascendex", "xt",
        "toobit",
    ] {
        if ex == exchange_a || ex == exchange_b {
            continue;
        }
        let age = lmap
            .get(&format!("{}:{}", ex, pair))
            .map(|r| *r)
            .unwrap_or(0);
        if age > 0 {
            let el = now_s - age;
            if el > oldest_elapsed {
                oldest_elapsed = el;
            }
        }
    }

    // If active spread legs failed to report a launch time, fallback to i64::MAX to prevent false rejections
    if missing_date_for_legs || oldest_elapsed == -1 {
        i64::MAX
    } else {
        oldest_elapsed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intra_spread_accepts_the_exact_init_limit_and_nothing_above() {
        // INITUSDT, KuCoin. The 62-tick width is exactly 0.20% of the bid.
        let accepted = |ask| intra_spread_within_limit(0.31000, ask, 0.2);
        assert!(accepted(0.31061));
        assert!(accepted(0.31062));
        assert!(!accepted(f64::from_bits(0.31062_f64.to_bits() + 1)));
        assert!(!accepted(0.31063));
    }

    #[test]
    fn intra_spread_rejects_invalid_quotes_limits_and_overflow() {
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -1.0] {
            assert!(!intra_spread_within_limit(invalid, 0.31062, 0.2));
            assert!(!intra_spread_within_limit(0.31000, invalid, 0.2));
            assert!(!intra_spread_within_limit(0.31000, 0.31062, invalid));
        }
        assert!(!intra_spread_within_limit(0.31000, 0.31000, 0.2));
        assert!(!intra_spread_within_limit(0.31000, 0.30999, 0.2));
        assert!(!intra_spread_within_limit(f64::MAX * 0.75, f64::MAX, 100.0));
    }

    #[test]
    fn ioc_break_even_uses_expected_cost_not_price_limit_ceiling() {
        // Four 0.05% taker fees + four expected 0.02% slips = 0.28%.
        assert!((ioc_break_even_pct(0.0005, 0.0005) - 0.28).abs() < 1e-12);
    }

    #[test]
    fn ema_costs_follow_the_short_venue_and_keep_the_equal_notional_floor() {
        let cost = |short_a, spread| directional_ioc_break_even_pct(0.0005, 0.0006, short_a, spread);
        assert!((cost(true, 2.0) - 0.302).abs() < 1e-12);
        assert!((cost(false, 2.0) - 0.3024).abs() < 1e-12);
        for spread in [0.0, -2.0] {
            assert_eq!(cost(true, spread), ioc_break_even_pct(0.0005, 0.0006));
            assert_eq!(cost(false, spread), cost(true, spread));
        }
    }

    #[test]
    fn trade_2052_limits_cannot_cover_fees_on_the_larger_short_leg() {
        let (sell, buy) = (0.6242, 0.6156);
        let spread = (sell - buy) / buy * 100.0;
        let budget = |cost| entry_execution_budget(spread, 1.0, 5.0, 0.7469, 0.35, cost);
        assert!(budget(ioc_break_even_pct(0.0005, 0.0006)).is_some());
        let expected = 2.0 * (sell * 0.0005 + buy * 0.0006) / buy * 100.0 + 0.08;
        for (fa, fb, short_a) in [(0.0005, 0.0006, true), (0.0006, 0.0005, false)] {
            let cost = directional_ioc_break_even_pct(fa, fb, short_a, spread);
            assert!((cost - expected).abs() < 1e-12);
            assert!(budget(cost).is_none());
        }
    }

    #[test]
    fn invalid_ema_cost_inputs_cannot_produce_a_budget() {
        let cost = |a, b, spread| directional_ioc_break_even_pct(a, b, false, spread);
        assert!(cost(0.0, 0.01, 1.0).is_finite());
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(!cost(0.0005, 0.0006, invalid).is_finite());
        }
        for fee in [f64::NAN, f64::INFINITY, -0.0001, 0.0101] {
            for value in [cost(fee, 0.0, 1.0), cost(0.0, fee, 1.0)] {
                assert!(!value.is_finite());
                assert!(entry_execution_budget(1.0, 0.5, 5.0, 0.1, 0.1, value).is_none());
            }
        }
    }

    #[test]
    fn funding_edge_follows_the_actual_short_and_long_legs() {
        assert_eq!(
            directional_funding_edge_pct("binance", "binance>kucoin", 0.003, 0.0005),
            Some(0.25),
        );
        assert_eq!(
            directional_funding_edge_pct("binance", "kucoin>binance", -0.004, -0.001),
            Some(0.3),
        );
        assert!((conservative_funding_credit_pct(0.3).unwrap() - 0.24).abs() < 1e-12);
        assert!(directional_funding_edge_pct(
            "binance",
            "binance>kucoin",
            f64::NAN,
            0.0,
        )
        .is_none());
    }

    #[test]
    fn asymmetric_settlement_cost_rejects_the_same_short_in_either_venue_order() {
        let a = FundingTerms::at(true, (-0.006, -0.00962), 100.4, 100.0).unwrap();
        let b = FundingTerms::at(false, (-0.00962, -0.006), 100.0, 100.4).unwrap();
        let loss = initial_liquidation_net_pct(
            true, 100.4, 100.0, 100.41, 99.99, 0.06, 0.0005, 0.0006,
        ).unwrap();
        assert!(funding_capture_budget(loss, 0.2896, 0.05).is_some());
        assert_eq!(a.credit_pct, b.credit_pct);
        assert!((a.credit_pct - 0.3596 * 0.8 / 1.004).abs() < 1e-12);
        assert!(a.budget(loss).is_none());
        assert!(b.budget(loss * 1.004).is_none());
        assert!((a.budget(-0.2).unwrap() - b.budget(-0.2 * 1.004).unwrap()).abs() < 1e-12);
    }

    #[test]
    fn funding_credit_is_capped_even_when_the_basis_increases_expected_income() {
        let at_par = FundingTerms::at(true, (0.005, 0.0), 100.0, 100.0).unwrap();
        let rich = FundingTerms::at(true, (0.005, 0.0), 100.4, 100.0).unwrap();
        let negative_basis = FundingTerms::at(false, (0.0, 0.005), 100.4, 100.0).unwrap();
        assert_eq!(at_par.credit_pct, 0.4);
        assert!((rich.credit_pct * 1.004 - 0.4).abs() < 1e-12);
        assert!((negative_basis.credit_pct - rich.credit_pct).abs() < 1e-12);
        assert!(FundingTerms::at(true, (0.005, 0.0), f64::NAN, 1.0).is_none());
        assert!(FundingTerms::at(true, (0.0, 0.005), 1.0, 1.0).is_none());
        assert!(FundingTerms::at(true, (0.005, 0.0), 1.0, 0.0).is_none());
        assert!(FundingTerms::at(true, (0.105, 0.0), 1.0, 1.0).is_none());
    }

    #[test]
    fn funding_capture_never_counts_visible_basis_as_realized_profit() {
        // A 0.31% funding credit does not pass when immediate liquidation is
        // -0.24% and the profile requires a retained 0.10% profit.
        assert!(funding_capture_budget(-0.24, 0.31, 0.10).is_none());
        let budget = funding_capture_budget(-0.20, 0.35, 0.10).unwrap();
        assert!((budget - 0.05).abs() < 1e-12);
    }

    #[test]
    fn entry_cannot_begin_inside_its_own_hard_stop() {
        let immediate = initial_liquidation_net_pct(
            true, 101.0, 100.0, 101.2, 99.8, 1.0, 0.0005, 0.0005,
        )
        .unwrap();
        assert!(immediate < -0.4);
        assert!(!hard_stop_entry_is_compatible(immediate, 0.4, 0.05));
        assert!(hard_stop_entry_is_compatible(immediate, 0.7, 0.05));
        assert!(hard_stop_entry_is_compatible(immediate, 0.0, 0.05));
        assert!(!hard_stop_entry_is_compatible(f64::NAN, 0.7, 0.05));
        assert!(!hard_stop_entry_is_compatible(immediate, 0.7, -0.01));
    }

    #[test]
    fn structural_baseline_is_mandatory_even_without_extra_deviation() {
        assert_eq!(configured_structural_reserve(0.0, false, 1.65), None);
        assert_eq!(configured_structural_reserve(0.0, true, 1.65), Some(1.65));
        assert_eq!(configured_structural_reserve(0.5, false, 1.65), None);
        assert_eq!(configured_structural_reserve(0.5, true, 1.65), Some(1.65));
    }

    #[test]
    fn direction_flip_cannot_be_treated_as_mean_reverting_edge() {
        assert!(!directional_structural_regime_is_stable(
            true, false, -5.1507, 4.5306
        ));
        assert!(directional_structural_regime_is_stable(
            true, true, 0.1409, 4.6924
        ));
        assert!(!directional_structural_regime_is_stable(
            false, true, 0.1409, 4.6924
        ));
        assert!(!directional_structural_regime_is_stable(
            true, true, f64::NAN, 4.6924
        ));
    }

    #[test]
    fn entry_budget_reserves_round_trip_costs_even_without_extra_deviation() {
        let budget = entry_execution_budget(0.5, 0.1, 2.5, 0.0, 0.0, 0.28)
            .expect("configured entry spread should pass");
        assert!((budget - 0.22).abs() < 1e-12);
        assert!(entry_execution_budget(2.6, 1.2, 2.5, 0.0, 0.0, 0.28).is_none());
    }

    #[test]
    fn entry_budget_adds_costs_to_enabled_structural_deviation() {
        let budget = entry_execution_budget(2.1, 1.2, 2.5, 1.0, 0.7, 0.28)
            .expect("raw and structural profile limits should pass");
        assert!((budget - 0.12).abs() < 1e-12);
        assert!(entry_execution_budget(1.98, 1.2, 2.5, 1.0, 0.7, 0.28).is_none());
    }

    #[test]
    fn one_canary_entry_is_rejected_after_costs_and_deviation_are_reserved() {
        // Corrected 24h baseline ~= 2.64%, actual fee/slippage reserve 0.30%,
        // configured extra deviation 0.50%; the 3.3217% fill had no such edge.
        assert!(entry_execution_budget(3.3217, 0.5, 4.0, 2.64, 0.5, 0.30).is_none());
    }

    #[test]
    fn prewarm_keeps_structural_baseline_and_costs_fully_reserved() {
        // Live ONEUSDT snapshot: raw 3.1652%, baseline 2.7613%. Even a 50%
        // prewarm margin cannot turn the persistent premium into usable edge.
        assert!(prewarm_execution_budget(3.1652, 0.5, 4.0, 2.7613, 0.5, 0.28, 0.5)
            .is_none());
        assert!(prewarm_execution_budget(3.45, 0.5, 4.0, 2.7613, 0.5, 0.28, 0.5)
            .is_some());

        // Prewarm still starts before the full 0.78% executable floor.
        assert!(entry_execution_budget(0.69, 0.5, 4.0, 0.0, 0.5, 0.28).is_none());
        assert!(prewarm_execution_budget(0.69, 0.5, 4.0, 0.0, 0.5, 0.28, 0.5)
            .is_some());
    }

    #[test]
    fn l2_depth_requirement_respects_profile_without_hidden_floor() {
        assert_eq!(required_depth_usd(6.0, 200.0), Some(12.0));
        assert_eq!(required_depth_usd(6.0, 0.0), None);
    }

    #[test]
    fn volume_tolerance_applies_lower_and_upper_bounds_to_both_legs() {
        assert!(volumes_within_tolerance(6.0, 15.0, 5.1, 6.9));
        assert!(!volumes_within_tolerance(6.0, 15.0, 5.09, 6.0));
        assert!(!volumes_within_tolerance(6.0, 15.0, 6.0, 6.91));
    }

    #[test]
    fn equal_multipliers_produce_exact_target_volume() {
        let lot = compute_lot_size(1000.0, 100.0, 100.0, 1.0, 1.0, 15.0).expect("лот должен найтись");
        assert!((lot.phys_qty - 10.0).abs() < 1e-9);
        assert!((lot.contracts_a - 10.0).abs() < 1e-9);
        assert!((lot.contracts_b - 10.0).abs() < 1e-9);
    }

    #[test]
    fn different_multipliers_keep_both_legs_identical() {
        // Главный инвариант: физический объем обеих ног обязан совпадать,
        // иначе связка не дельта-нейтральна.
        let lot = compute_lot_size(1000.0, 100.0, 100.0, 1.0, 0.1, 15.0).expect("лот должен найтись");
        assert!((lot.contracts_a * 1.0 - lot.phys_qty).abs() < 1e-8);
        assert!((lot.contracts_b * 0.1 - lot.phys_qty).abs() < 1e-8);
    }

    #[test]
    fn rejects_empty_intersection_including_a_lot_below_the_minimum() {
        // 8 coins are too small and 12 are too large.
        assert!(compute_lot_size(1000.0, 100.0, 100.0, 4.0, 4.0, 15.0).is_none());
        assert!(compute_lot_size(6.0, 0.10, 0.20, 1.0, 1.0, 15.0).is_none());
        assert!(compute_lot_size(6.0, 0.10, f64::NAN, 1.0, 1.0, 15.0).is_none());
    }

    #[test]
    fn common_lot_is_invariant_to_venue_order() {
        let ab = compute_lot_size(6.0, 0.008267, 0.008161, 1.0, 10.0, 15.0).unwrap();
        let ba = compute_lot_size(6.0, 0.008161, 0.008267, 10.0, 1.0, 15.0).unwrap();
        assert_eq!(ab.phys_qty, 730.0);
        assert_eq!(ab.phys_qty, ba.phys_qty);
        assert_eq!(ab.contracts_a, ba.contracts_b);
        assert_eq!(ab.contracts_b, ba.contracts_a);
    }

    #[test]
    fn both_prices_constrain_the_common_lot() {
        for (a, b) in [(0.171, 0.174), (0.174, 0.171)] {
            let lot = compute_lot_size(6.0, a, b, 10.0, 1.0, 15.0).unwrap();
            assert_eq!(lot.phys_qty, 30.0);
        }
        // The leg-B minimum can also force rounding up.
        let lot = compute_lot_size(6.0, 0.174, 0.165, 10.0, 1.0, 16.0).unwrap();
        assert_eq!(lot.phys_qty, 40.0);
    }

    #[test]
    fn non_divisible_steps_preserve_common_grid() {
        assert!(compute_lot_size(10.0, 1.0, 1.0, 3.0, 2.0, 0.0).is_none());
        let l = compute_lot_size(10.0, 1.0, 1.0, 3.0, 2.0, 20.0).unwrap();
        assert_eq!(l.phys_qty, 12.0);
        assert_eq!(l.contracts_a * 3.0, l.contracts_b * 2.0);
    }

    #[test]
    fn small_budget_is_rejected_instead_of_exceeded() {
        assert!(compute_lot_size(1.0, 100.0, 100.0, 1.0, 1.0, 15.0).is_none());
    }

    #[test]
    fn invalid_steps_fail_closed() {
        for x in [0.0, -1.0, f64::NAN, f64::INFINITY, 0.000000001] {
            assert!(common_quantity_step(x, 1.0).is_none());
        }
    }

    #[test]
    fn grid_invariants_across_decimal_steps() {
        for a in [0.001, 0.02, 0.03, 0.13, 2.0, 3.0] {
            for b in [0.001, 0.02, 0.03, 0.13, 2.0, 3.0] {
                for v in [1.0, 10.0, 23.0, 100.0] {
                    if let Some(l) = compute_lot_size(v, 1.0, 1.0, a, b, 0.0) {
                        assert!(l.phys_qty <= v + 1e-9);
                        assert!((l.contracts_a - l.contracts_a.round()).abs() < 1e-8);
                        assert!((l.contracts_b - l.contracts_b.round()).abs() < 1e-8);
                    }
                }
            }
        }
    }
}
