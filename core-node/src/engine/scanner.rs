use crate::engine::real::ExchangeKeys;
use crate::engine::scanner_common::intra_spread_within_limit;
use crate::engine::utils::{
    cooldown_active, get_exchange_fee, local_timestamp_is_fresh, now_ms, now_secs,
};
use crate::state::{EngineContext, PriceMap};
use dashmap::DashMap;
use shared::{SpreadRow, TechnicalSettings, TradeSignal, TradingSettings};
use std::collections::HashSet;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::OnceLock;

/// Throttle map for SIGNAL log messages: key = "pair:exa:exb" → last_log_ms
static SIGNAL_LOG_THROTTLE: OnceLock<DashMap<String, i64>> = OnceLock::new();
fn signal_throttle() -> &'static DashMap<String, i64> {
    SIGNAL_LOG_THROTTLE.get_or_init(|| DashMap::new())
}

/// A profile-window L1 excursion can disappear between the 100 ms shadow
/// samples.  Keep the first stale-L2 observation visible in the service log,
/// but bound repeated messages while the same route is waiting for depth.
static L2_PENDING_LOG_THROTTLE: OnceLock<DashMap<String, i64>> = OnceLock::new();
const L2_PENDING_LOG_THROTTLE_MS: i64 = 10_000;

fn should_log_l2_pending(route: &str, now_ms: i64) -> bool {
    let throttle = L2_PENDING_LOG_THROTTLE.get_or_init(DashMap::new);
    if let Some(mut last) = throttle.get_mut(route) {
        if now_ms.saturating_sub(*last) < L2_PENDING_LOG_THROTTLE_MS {
            return false;
        }
        *last = now_ms;
        true
    } else {
        throttle.insert(route.to_string(), now_ms);
        true
    }
}

static LAST_DIAG_LOG: AtomicI64 = AtomicI64::new(0);

/// An entry must remain executable while both venue books advance.  Keeping
/// this state in the event-driven scanner avoids sleeping on the hot path: the
/// confirming market event carries a fresh quote and can be dispatched
/// immediately.
const ENTRY_CONFIRMATION_MS: i64 = 500;
// Match replay_opportunities.confirmed_entry. A paused scanner cannot
// establish that the route remained executable through the gap.
pub(super) const MAX_CONFIRMATION_GAP_MS: i64 = 250;
const ENTRY_WIDENING_EPSILON_PCT: f64 = 0.000001;

#[derive(Clone, Copy, Debug, PartialEq)]
struct EntryConfirmation {
    first_seen_ms: i64,
    last_seen_ms: i64,
    quantity: f64,
    initial_spread: f64,
    initial_sell_book_ms: i64,
    initial_buy_book_ms: i64,
    last_sell_book_ms: i64,
    last_buy_book_ms: i64,
    // If the previous full window ended before private preparation finished,
    // keep the start and most recent spread for one bounded overlap.
    deferred_window: Option<(i64, f64)>,
}

// The same profile ID can acquire stricter admission rules during a live
// settings reload. Observations from the old rules cannot count toward it.
struct PendingConfirmation {
    state: EntryConfirmation,
    profile: TradingSettings,
    technical: TechnicalSettings,
    ema_fees: Option<[f64; 2]>,
}

impl PendingConfirmation {
    fn matching(
        &self, profile: &TradingSettings, technical: &TechnicalSettings, ema_fees: Option<[f64; 2]>,
    ) -> Option<EntryConfirmation> {
        (&self.profile == profile && &self.technical == technical && self.ema_fees == ema_fees)
            .then_some(self.state)
    }
}

static ENTRY_CONFIRMATIONS: OnceLock<DashMap<String, PendingConfirmation>> = OnceLock::new();

fn track_entry_confirmation(
    previous: Option<EntryConfirmation>,
    now_ms: i64,
    spread: f64,
    sell_book_ms: i64,
    buy_book_ms: i64,
    quantity: f64,
) -> (EntryConfirmation, bool, Option<&'static str>) {
    let reset = || EntryConfirmation {
        first_seen_ms: now_ms,
        last_seen_ms: now_ms,
        quantity,
        initial_spread: spread,
        initial_sell_book_ms: sell_book_ms,
        initial_buy_book_ms: buy_book_ms,
        last_sell_book_ms: sell_book_ms,
        last_buy_book_ms: buy_book_ms,
        deferred_window: None,
    };
    let Some(mut state) = previous else {
        return (reset(), false, None);
    };
    // Quantity is the exact common lot computed for both legs. A different
    // lot has its own depth, VWAP and unwind. Start its own observation even
    // when the new spread looks better. A rollback to a book newer than the
    // first sample still breaks continuity with the last priced sample.
    if quantity != state.quantity {
        return (reset(), false, Some("quantity"));
    }
    if now_ms < state.last_seen_ms {
        return (reset(), false, Some("clock_rollback"));
    }
    if now_ms.saturating_sub(state.last_seen_ms) > MAX_CONFIRMATION_GAP_MS {
        return (reset(), false, Some("gap"));
    }
    if sell_book_ms < state.last_sell_book_ms || buy_book_ms < state.last_buy_book_ms {
        return (reset(), false, Some("book_rollback"));
    }
    let elapsed = now_ms - state.first_seen_ms;
    if elapsed >= ENTRY_CONFIRMATION_MS
        && spread > state.initial_spread + ENTRY_WIDENING_EPSILON_PCT
    {
        return (reset(), false, Some("widening"));
    }
    let both_books_advanced = sell_book_ms > state.initial_sell_book_ms
        && buy_book_ms > state.initial_buy_book_ms;
    state.last_seen_ms = now_ms;
    state.last_sell_book_ms = sell_book_ms;
    state.last_buy_book_ms = buy_book_ms;
    (
        state,
        elapsed >= ENTRY_CONFIRMATION_MS && both_books_advanced,
        None,
    )
}

// Only the last qualified observation belongs to the window. A gap before
// the next scan cannot be credited as additional time at executable prices.
fn record_interruption(
    ctx: &EngineContext,
    route: &str,
    reason: &'static str,
    state: EntryConfirmation,
    ended_ms: i64,
) {
    ctx.scanner_status
        .entry(format!("confirmation_interrupted_{reason}_total"))
        .and_modify(|n| *n = n.saturating_add(1))
        .or_insert(1);
    // Keep detail logs bounded independently of L2 and signal messages.
    if should_log_l2_pending(&format!("confirmation:{route}:{reason}"), ended_ms) {
        tracing::info!(
            route, reason,
            started_ms = state.first_seen_ms,
            last_seen_ms = state.last_seen_ms,
            observed_ms = state.last_seen_ms.saturating_sub(state.first_seen_ms),
            gap_ms = ended_ms.saturating_sub(state.last_seen_ms),
            sell_advanced = state.last_sell_book_ms > state.initial_sell_book_ms,
            buy_advanced = state.last_buy_book_ms > state.initial_buy_book_ms,
            deferred = state.deferred_window.is_some(),
            quantity = state.quantity,
            "Entry confirmation interrupted"
        );
    }
}

fn discard_absent_confirmations(
    confirmations: &DashMap<String, PendingConfirmation>,
    observed: &HashSet<String>,
    ctx: &EngineContext,
    now: i64,
) {
    // A missing route may have failed any earlier filter or disappeared
    // altogether. Do not infer the cause from a sampled archive.
    let mut absent = Vec::new();
    confirmations.retain(|route, pending| {
        if observed.contains(route) {
            return true;
        }
        absent.push((route.clone(), pending.state));
        false
    });
    for (route, state) in absent {
        record_interruption(ctx, &route, "route_absent", state, now);
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ConfirmationAction {
    Wait,
    Deferred,
    Emit { started_ms: i64, after_preflight: bool },
}

/// The caller has just re-priced this route and checked continuity. Never
/// buffer a signal or submit it on a cache callback. A missed window starts
/// the next ordinary 500 ms observation immediately. For at most one gap,
/// the completed window can also qualify a new quote after BOTH venues
/// publish past the deferral, provided the spread never widened since.
fn confirmation_action(
    state: &mut EntryConfirmation,
    full_window: bool,
    spread: f64,
    oldest_book_ms: i64,
    prepared: impl FnOnce() -> bool,
) -> ConfirmationAction {
    if full_window {
        if prepared() {
            return ConfirmationAction::Emit {
                started_ms: state.first_seen_ms, after_preflight: false,
            };
        }
        state.deferred_window = Some((state.first_seen_ms, spread));
        state.first_seen_ms = state.last_seen_ms;
        state.initial_spread = spread;
        state.initial_sell_book_ms = state.last_sell_book_ms;
        state.initial_buy_book_ms = state.last_buy_book_ms;
        return ConfirmationAction::Deferred;
    }

    if let Some((started_ms, previous_spread)) = state.deferred_window {
        if state.last_seen_ms.saturating_sub(state.first_seen_ms) > MAX_CONFIRMATION_GAP_MS
            || spread > previous_spread
        {
            state.deferred_window = None;
            return ConfirmationAction::Wait;
        }
        state.deferred_window = Some((started_ms, spread));
        if oldest_book_ms > state.first_seen_ms
            && state.last_sell_book_ms <= state.last_seen_ms
            && state.last_buy_book_ms <= state.last_seen_ms
            && state.last_sell_book_ms > state.initial_sell_book_ms
            && state.last_buy_book_ms > state.initial_buy_book_ms
            && prepared()
        {
            return ConfirmationAction::Emit { started_ms, after_preflight: true };
        }
    }
    ConfirmationAction::Wait
}

// A/B may change order across scans. Compare fees in the same sell/buy
// order as the market timestamps for this direction.
fn ordered_fees(short_a: bool, a: f64, b: f64) -> [f64; 2] {
    if short_a { [a, b] } else { [b, a] }
}

/// Only the in-memory handoff needs the two rates that qualified the EMA window.
/// The journal separately records the fees used at reservation.
pub(crate) struct ConfirmedSignal {
    pub(super) signal: TradeSignal,
    ema_fees: Option<[f64; 2]>,
}

impl ConfirmedSignal {
    /// Read each rate once, after readiness, and return those exact values
    /// in A/B order for pricing. Funding keeps its own settlement checks.
    pub(super) fn entry_fees(&self, ctx: &EngineContext) -> Result<(f64, f64), &'static str> {
        let s = &self.signal;
        let now = now_ms();
        let fee = |exchange| {
            super::utils::cached_taker_fee(exchange, &s.pair, ctx, now).ok_or("rejected_fee_cache")
        };
        let (a, b) = (fee(&s.exchange_a)?, fee(&s.exchange_b)?);
        if !s.funding_capture && self.ema_fees != Some(ordered_fees(s.is_a_higher, a, b)) {
            return Err("rejected_confirmation_fee_change");
        }
        Ok((a, b))
    }
}

fn confirmation_key(profile: &str, pair: &str, direction: &str, funding: bool) -> String {
    format!("{profile}:{pair}:{direction}:{funding}")
}

fn confirmation_route(signal: &TradeSignal) -> String {
    confirmation_key(&signal.profile_id, &signal.pair, &signal.direction, signal.funding_capture)
}

/// Scheduling hint for a fresh pair of books only. The scanner still prices
/// the current generations and owns all changes to the confirmation clock.
pub(crate) fn confirming_ema_quantity(
    row: &SpreadRow, profile: &TradingSettings, ts: &TechnicalSettings,
    ctx: &EngineContext, now: i64,
) -> Option<f64> {
    confirming_quantity_in(ENTRY_CONFIRMATIONS.get()?, row, profile, ts, ctx, now)
}

fn confirming_quantity_in(
    confirmations: &DashMap<String, PendingConfirmation>,
    row: &SpreadRow, profile: &TradingSettings, ts: &TechnicalSettings,
    ctx: &EngineContext, now: i64,
) -> Option<f64> {
    let key = confirmation_key(&profile.id, &row.pair, &row.direction, false);
    let pending = confirmations.get(&key)?;
    if !(0..=MAX_CONFIRMATION_GAP_MS).contains(&now.saturating_sub(pending.state.last_seen_ms)) {
        return None;
    }
    let fee = |ex| get_exchange_fee(ex, &row.pair, ts.default_fee_rate, ctx);
    let fees = ordered_fees(
        super::scanner_common::direction_starts_at(&row.direction, &row.exchange_a),
        fee(&row.exchange_a), fee(&row.exchange_b),
    );
    Some(pending.matching(profile, ts, Some(fees))?.quantity)
}

/// The funding credit has to pay for the actual unwind, including both
/// intra-book spreads. Rank by the net value left after paying those costs.
fn net_edge(funding: bool, budget: f64, gross: f64, reserve: f64, break_even: f64) -> f64 {
    if funding {
        budget + super::scanner_common::FUNDING_CAPTURE_MIN_PROFIT_PCT
    } else {
        gross - reserve - break_even
    }
}

/// A pair of individually fresh books can still describe different market
/// moments. With 100 ms venue feeds, 400 ms leaves room for normal phase
/// offset and network jitter while rejecting a quote assembled from a moving
/// market and a lagging peer.
pub(crate) const MAX_EXECUTION_BOOK_SKEW_MS: i64 = 400;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BookRejection {
    Missing,
    ExchangeAge,
    ReceiptAge,
    Invalid,
    Depth,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExitRejection {
    A(BookRejection),
    B(BookRejection),
    Changed,
    Skew,
}

pub(super) type ExitQuoteResult =
    Result<(super::book::DepthQuote, super::book::DepthQuote), ExitRejection>;

pub(crate) fn execution_book_is_fresh(book: &crate::state::L2Snapshot, now: i64) -> bool {
    check_execution_book(book, now).is_ok()
}

fn check_execution_book(book: &crate::state::L2Snapshot, now: i64) -> Result<(), BookRejection> {
    // Check both clocks. A venue clock ahead of ours must not keep an old
    // local snapshot fresh, even within the clock-skew tolerance.
    if !local_timestamp_is_fresh(now, book.updated_ms, 750)
        || !local_timestamp_is_fresh(now, book.oldest_source_ms(), 750)
    {
        return Err(BookRejection::ExchangeAge);
    }
    if !local_timestamp_is_fresh(now, book.received_ms, 750) {
        return Err(BookRejection::ReceiptAge);
    }
    if !book.bids.first().zip(book.asks.first()).is_some_and(|(bid, ask)| {
        [bid.0, bid.1, ask.0, ask.1].iter().all(|v| v.is_finite() && *v > 0.0)
            && bid.0 < ask.0
    }) {
        return Err(BookRejection::Invalid);
    }
    Ok(())
}

pub(crate) fn execution_books_are_fresh(
    ctx: &EngineContext,
    key_a: &str,
    key_b: &str,
    now: i64,
) -> bool {
    execution_books_check(ctx, key_a, key_b, now).reason.is_none()
}

/// Last sample read on each leg by the freshness gate. Each tuple contains
/// exchange age, local receipt age and the validated KuCoin Pro flag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ExecutionBooksCheck {
    pub(crate) at_ms: i64,
    pub(crate) reason: Option<&'static str>,
    pub(crate) a: Option<(i64, i64, bool)>,
    pub(crate) b: Option<(i64, i64, bool)>,
    pub(crate) receipt_skew_ms: Option<u64>,
}

pub(crate) fn execution_books_check(
    ctx: &EngineContext,
    key_a: &str,
    key_b: &str,
    now: i64,
) -> ExecutionBooksCheck {
    execution_books_check_from(|key| ctx.l2_books.get(key), key_a, key_b, now)
}

fn execution_books_check_from<B: std::ops::Deref<Target = crate::state::L2Snapshot>>(
    mut read: impl FnMut(&str) -> Option<B>,
    key_a: &str,
    key_b: &str,
    now: i64,
) -> ExecutionBooksCheck {
    let (mut a, mut b) = (None, None);
    // Keep only scalar values, even on a failed or missing recheck. Drop
    // each book guard before reading the other venue.
    let mut fresh = |key: &str, first: bool| -> Result<_, &'static str> {
        let book = read(key);
        let sample = book.as_ref().map(|s| (s.oldest_source_ms(), s.received_ms, s.kucoin_pro));
        if first { a = sample; } else { b = sample; }
        let reason = |issue| match issue {
            BookRejection::Missing => if first { "missing_a" } else { "missing_b" },
            BookRejection::ExchangeAge => if first { "exchange_age_a" } else { "exchange_age_b" },
            BookRejection::ReceiptAge => if first { "receipt_age_a" } else { "receipt_age_b" },
            BookRejection::Invalid => if first { "invalid_a" } else { "invalid_b" },
            BookRejection::Depth => if first { "depth_a" } else { "depth_b" },
        };
        let book = book.ok_or_else(|| reason(BookRejection::Missing))?;
        check_execution_book(&book, now).map_err(reason)?;
        Ok((book.updated_ms, book.received_ms, book.kucoin_pro, book.kucoin_pro_sequence))
    };
    let mut check = || {
        // The original zip sampled both legs even when A failed.
        let (first, second) = (fresh(key_a, true), fresh(key_b, false));
        let (first, second) = (first?, second?);
        if first.1.abs_diff(second.1) <= MAX_EXECUTION_BOOK_SKEW_MS as u64 {
            return Ok(());
        }
        // Retry only if A changed, and require its replacement to stay
        // current across B. A second skew short-circuits the final read.
        let next_a = fresh(key_a, true)?;
        if next_a == first { return Err("skew"); }
        let next_b = fresh(key_b, false)?;
        if next_a.1.abs_diff(next_b.1) > MAX_EXECUTION_BOOK_SKEW_MS as u64 {
            return Err("skew");
        }
        if fresh(key_a, true)? != next_a { return Err("changed_a"); }
        Ok(())
    };
    let reason = check().err();
    let ages = |(updated, received, pro)| {
        (now.saturating_sub(updated), now.saturating_sub(received), pro)
    };
    ExecutionBooksCheck {
        at_ms: now,
        reason,
        a: a.map(ages),
        b: b.map(ages),
        receipt_skew_ms: a.zip(b).map(|(a, b)| a.1.abs_diff(b.1)),
    }
}

/// Sample both exit sides and the receipt timestamps together. A position
/// can have different residuals on the two venues after a partial close.
pub(super) fn exit_quotes(
    ctx: &EngineContext,
    key_a: &str,
    key_b: &str,
    buy_a: bool,
    remaining_a: f64,
    remaining_b: f64,
    now: i64,
) -> ExitQuoteResult {
    exit_quotes_from(
        |key| ctx.l2_books.get(key),
        key_a, key_b, buy_a, remaining_a, remaining_b, now,
    )
}

fn exit_quotes_from<B: std::ops::Deref<Target = crate::state::L2Snapshot>>(
    mut read: impl FnMut(&str) -> Option<B>,
    key_a: &str,
    key_b: &str,
    buy_a: bool,
    remaining_a: f64,
    remaining_b: f64,
    now: i64,
) -> ExitQuoteResult {
    // Each call releases its guard before reading the other venue. All fresh
    // sources, including Classic and REST, remain usable for reducing risk.
    let mut leg = |key: &str, buy, quantity| {
        let book = read(key).ok_or(BookRejection::Missing)?;
        check_execution_book(&book, now)?;
        // A valid top still needs a usable quote for the entire residual.
        let quote = super::book::quote(&book.bids, &book.asks, buy, quantity)
            .ok_or(BookRejection::Depth)?;
        let generation = (book.updated_ms, book.received_ms, book.kucoin_pro, book.kucoin_pro_sequence);
        Ok((quote, generation))
    };
    for _ in 0..2 {
        let (a, first) = leg(key_a, buy_a, remaining_a).map_err(ExitRejection::A)?;
        let (b, second) = leg(key_b, !buy_a, remaining_b).map_err(ExitRejection::B)?;
        // A stop can be triggered by the last level alone. Discard both
        // valuations if A changed while B was read, even at the same VWAP.
        let (check, current) = leg(key_a, buy_a, remaining_a).map_err(ExitRejection::A)?;
        if current != first || check.vwap != a.vwap || check.worst_price != a.worst_price {
            continue;
        }
        return (first.1.abs_diff(second.1) <= MAX_EXECUTION_BOOK_SKEW_MS as u64)
            .then_some((a, b))
            .ok_or(ExitRejection::Skew);
    }
    Err(ExitRejection::Changed)
}

/// Keep the entry and both liquidation valuations on the same book per venue.
#[derive(Clone, Copy)]
pub(crate) struct EntryBooks {
    pub entry_a: super::book::DepthQuote,
    pub entry_b: super::book::DepthQuote,
    pub exit_a: Option<super::book::DepthQuote>,
    pub exit_b: Option<super::book::DepthQuote>,
    pub is_a_higher: bool,
    pub quantity: f64,
    pub close_cross_cost_pct: f64,
}

#[derive(Clone, Copy)]
pub(crate) struct Liquidation {
    // VWAP and last consumed levels on the journal's leg-A basis.
    pub average: f64,
    pub worst: f64,
    // Last consumed levels on the more restrictive entry basis.
    pub worst_stop_pct: f64,
}

impl EntryBooks {
    // The previous reserve already paid for the quoted half-widths. Retain
    // the original floor and charge only the excess on these exact books.
    fn updated_reserve(&self, reserve: f64, included: f64) -> Option<f64> {
        let current = self.close_cross_cost_pct;
        if ![reserve, included, current].iter().all(|x| x.is_finite() && *x >= 0.0)
            || included > reserve
        {
            return None;
        }
        Some(reserve + (current - included).max(0.0))
    }

    pub(super) fn reserve_for(&self, signal: &TradeSignal) -> Option<f64> {
        if signal.funding_capture {
            return Some(0.0);
        }
        self.updated_reserve(signal.structural_spread, signal.close_cross_cost_pct)
    }

    pub fn liquidation_at(&self, a: f64, b: f64, fee_a: f64, fee_b: f64) -> Option<Liquidation> {
        let (exit_a, exit_b) = (self.exit_a?, self.exit_b?);
        let average = super::scanner_common::initial_liquidation_net_pct(
            self.is_a_higher, a, b, exit_a.vwap, exit_b.vwap, self.quantity, fee_a, fee_b,
        )?;
        let [worst, other] = super::scanner_common::entry_liquidation_by_leg(
            self.is_a_higher, a, b, exit_a.worst_price, exit_b.worst_price, self.quantity,
            fee_a, fee_b,
        )?;
        Some(Liquidation { average, worst, worst_stop_pct: worst.min(other) })
    }

    pub fn spread_at(&self, a: f64, b: f64) -> f64 {
        let (sell, buy) = if self.is_a_higher { (a, b) } else { (b, a) };
        (sell - buy) / buy * 100.0
    }
}

pub(crate) fn entry_books(
    ctx: &EngineContext,
    key_a: &str,
    key_b: &str,
    is_a_higher: bool,
    quantity: f64,
    now: i64,
) -> Option<EntryBooks> {
    priced_books(ctx, key_a, key_b, is_a_higher, quantity, now, None).map(|(books, _, _)| books)
}

// Confirmation must use the exact updates whose prices passed the budget.
pub(super) fn priced_books(
    ctx: &EngineContext,
    key_a: &str,
    key_b: &str,
    is_a_higher: bool,
    quantity: f64,
    now: i64,
    reserve_usd: Option<f64>,
) -> Option<(EntryBooks, i64, i64)> {
    priced_books_from(
        |key| ctx.l2_books.get(key),
        key_a, key_b, is_a_higher, quantity, now, reserve_usd,
    ).map(|(books, sell, buy, _)| (books, sell, buy))
}

// Both exchange and receipt clocks already passed the upper bound on
// future timestamps. At a later time only the oldest can expire first.
pub(super) fn observation_is_current(started: i64, observed: i64, oldest: i64) -> bool {
    observed >= started && local_timestamp_is_fresh(observed, oldest, 750)
}

fn priced_books_from<B: std::ops::Deref<Target = crate::state::L2Snapshot>>(
    read: impl FnMut(&str) -> Option<B>,
    key_a: &str,
    key_b: &str,
    is_a_higher: bool,
    quantity: f64,
    now: i64,
    reserve_usd: Option<f64>,
) -> Option<(EntryBooks, i64, i64, i64)> {
    priced_pair_from(
        read, [key_a, key_b], is_a_higher, quantity, now, reserve_usd, |_, _, _, _| (),
    ).map(|pair| pair.prices)
}

// Receipt times and exit depth are in venue order, independently of
// which exchange provides the short leg.
pub(super) struct PricedPair<D> {
    pub prices: (EntryBooks, i64, i64, i64),
    pub received_ms: [i64; 2],
    pub exit_depth: [D; 2],
}

// Only the commit path needs the extra depth calculation. Inspect the same
// guarded book as the unwind quote and discard both results on a retry.
pub(super) fn priced_pair_from<B: std::ops::Deref<Target = crate::state::L2Snapshot>, D>(
    mut read: impl FnMut(&str) -> Option<B>,
    [key_a, key_b]: [&str; 2],
    is_a_higher: bool,
    quantity: f64,
    now: i64,
    reserve_usd: Option<f64>,
    inspect_exit: impl Fn(&[(f64, f64)], bool, f64, Option<super::book::DepthQuote>) -> D,
) -> Option<PricedPair<D>> {
    let generation = |book: &crate::state::L2Snapshot| {
        (book.updated_ms, book.received_ms, book.kucoin_pro, book.kucoin_pro_sequence, book.oldest_source_ms())
    };
    // Each leg owns its guard and drops it before the next lookup.
    let leg = |key: &str, buy: bool, book: B| {
        // Check the source while the exact entry and unwind levels are locked.
        // Classic and REST remain useful for discovery and risk reduction.
        if !execution_book_is_fresh(&book, now)
            || (key.starts_with("kucoin:") && !book.kucoin_pro)
        {
            return None;
        }
        let quote = |side| super::book::quote(&book.bids, &book.asks, side, quantity);
        // The scanner and the final pre-commit check use this leg's own
        // entry VWAP and the same book for its reserve.
        let entry = quote(buy)?;
        if let Some(usd) = reserve_usd {
            let levels = if buy { &book.asks } else { &book.bids };
            if !super::book::covers_reserve(levels, buy, entry.vwap, usd) {
                return None;
            }
        }
        let top = (book.bids.first()?.0, book.asks.first()?.0);
        let exit = quote(!buy);
        let levels = if buy { &book.bids } else { &book.asks };
        let depth = inspect_exit(levels, !buy, quantity, exit);
        Some((entry, exit, generation(&book), top, depth))
    };
    for _ in 0..2 {
        let (entry_a, exit_a, first, top_a, depth_a) = leg(key_a, !is_a_higher, read(key_a)?)?;
        let (entry_b, exit_b, second, top_b, depth_b) = leg(key_b, is_a_higher, read(key_b)?)?;
        // A must still be the generation that existed when B was priced.
        // A change discards both valuations, including their timestamps.
        if read(key_a).map(|book| generation(&book))? != first {
            continue;
        }
        // Keep E in the generation identity. Bound the expiry and the
        // confirmation clocks by the earlier of E and transaction time.
        let (_, time_a, _, _, update_a) = first;
        let (_, time_b, _, _, update_b) = second;
        let (sell, buy) = if is_a_higher { (update_a, update_b) } else { (update_b, update_a) };
        let prices = (
            EntryBooks {
                entry_a, entry_b, exit_a, exit_b, is_a_higher, quantity,
                close_cross_cost_pct: super::scanner_common::close_cross_cost_pct(top_a, top_b),
            },
            sell, buy, update_a.min(update_b).min(time_a).min(time_b),
        );
        return (time_a.abs_diff(time_b) <= MAX_EXECUTION_BOOK_SKEW_MS as u64)
            .then_some(PricedPair {
                prices,
                received_ms: [time_a, time_b],
                exit_depth: [depth_a, depth_b],
            });
    }
    None
}

fn funding_capture_context(
    row: &SpreadRow,
    profile: &TradingSettings,
    e_ctx: &EngineContext,
    now_ms: i64,
) -> Option<((f64, f64), i64, i64)> {
    if profile.strategy_type != "ema"
        || !row.spread.is_finite()
        || row.spread.abs()
            > profile
                .max_entry_spread
                .min(crate::engine::scanner_common::FUNDING_CAPTURE_MAX_BASIS_PCT)
    {
        return None;
    }
    let info_a = crate::engine::funding_guard::cached_info(e_ctx, &row.exchange_a, &row.pair)?;
    let info_b = crate::engine::funding_guard::cached_info(e_ctx, &row.exchange_b, &row.pair)?;
    let raw_edge = crate::engine::scanner_common::directional_funding_edge_pct(
        &row.exchange_a,
        &row.direction,
        info_a.rate,
        info_b.rate,
    )?;
    if raw_edge < crate::engine::scanner_common::FUNDING_CAPTURE_WATCH_EDGE_PCT {
        return None;
    }
    let (settlement, exit) = crate::engine::funding_guard::capture_window(
        info_a.next_ts,
        info_b.next_ts,
        now_ms,
        profile.max_holding_time_ms,
    )?;
    Some(((info_a.rate, info_b.rate), settlement, exit))
}

struct ScanLeg {
    key: String,
    spec: super::specification::Specification,
    step: f64,
    tick: f64,
}

pub(crate) fn l1_entry_prices(row: &SpreadRow) -> [f64; 2] {
    if super::scanner_common::direction_starts_at(&row.direction, &row.exchange_a) {
        [row.bid_a, row.ask_b]
    } else {
        [row.ask_a, row.bid_b]
    }
}

/// Prewarm and scanning must agree on the physical lot. The exchange minimum
/// can only rule it out here if even the top of the allowed band falls short.
/// The real VWAP and IOC prices are checked independently downstream.
pub(crate) fn discovery_quantity(
    [a, b]: [f64; 2],
    profile: &TradingSettings,
    grids: [(&super::specification::Specification, f64, f64); 2],
    ts: &TechnicalSettings,
    now: i64,
) -> Option<f64> {
    let lot = super::scanner_common::compute_lot_size(
        profile.trade_volume, a, b, grids[0].1, grids[1].1, ts.vol_tolerance_pct,
    )?;
    let upper = super::scanner_common::max_entry_notional(profile.trade_volume, ts.vol_tolerance_pct);
    (upper >= ts.binance_min_notional && grids.iter().all(|(spec, step, tick)| {
        spec.permits_lot(now, lot.phys_qty, upper, *step, *tick)
    })).then_some(lot.phys_qty)
}

/// Filter known impossible instruments before spending the scanner's limited
/// per-cycle slots. Venue minima still have to pass at the actual VWAP and
/// again at the final IOC limits. Do not infer VWAP from a ticker price.
fn scan_grids(
    row: &SpreadRow,
    profiles: &[TradingSettings],
    ctx: &EngineContext,
    ts: &TechnicalSettings,
    now: i64,
) -> Option<[ScanLeg; 2]> {
    let leg = |venue: &str| {
        let key = format!("{venue}:{}", row.pair);
        let (spec, step, tick) = super::specification::current_grid(ctx, &key, now)?;
        Some(ScanLeg { key, spec, step, tick })
    };
    let a = leg(&row.exchange_a)?;
    let b = leg(&row.exchange_b)?;
    let floor = a.spec.min_notional.max(b.spec.min_notional).max(ts.binance_min_notional);
    profiles.iter().any(|p| {
        turnover_matches(row, p)
            && super::scanner_common::max_entry_notional(p.trade_volume, ts.vol_tolerance_pct) >= floor
    }).then_some([a, b])
}

fn turnover_matches(row: &SpreadRow, profile: &TradingSettings) -> bool {
    profile.is_active
        && !profile.disabled_exchanges.contains(&row.exchange_a)
        && !profile.disabled_exchanges.contains(&row.exchange_b)
        && row.vol_a >= profile.min_volume_millions * 1_000_000.0
        && row.vol_b >= profile.min_volume_millions * 1_000_000.0
}

fn price_matches(row: &SpreadRow, profile: &TradingSettings) -> bool {
    turnover_matches(row, profile)
        && row.spread >= profile.min_entry_spread
        && row.spread <= profile.max_entry_spread
}

fn stable_direction(row: &SpreadRow) -> bool {
    super::scanner_common::directional_structural_regime_is_stable(
        row.structural_verified,
        row.has_structural_spread,
        row.structural_min,
        row.structural_max,
    )
}

// Shared between the actual profile check and the diagnostic estimate
// while depth is missing. Never reuse a pending estimate on the entry path.
fn ema_entry_reserve(
    row: &SpreadRow,
    profile: &TradingSettings,
    ts: &TechnicalSettings,
    l1_break_even_pct: f64,
) -> Option<f64> {
    if !stable_direction(row) || !l1_break_even_pct.is_finite() {
        return None;
    }
    let reserve = super::scanner_common::configured_structural_reserve(
        profile.min_structural_deviation,
        row.structural_verified,
        row.structural_spread,
    )?;
    let deviation = row.spread - reserve - l1_break_even_pct;
    ((profile.min_structural_deviation <= 0.0 || deviation >= profile.min_structural_deviation)
        && deviation > 0.0
        && (ts.k_sigma <= 0.0
            || row.spread_sigma_pct <= 0.0
            || deviation >= ts.k_sigma * row.spread_sigma_pct))
        .then_some(reserve)
}

/// Split one group of price rows by the first unmet L1 requirement. Diagnostics
/// never provide a reserve to an order. Skip fee lookups on unverified rows.
#[derive(Default)]
struct EmaWindowCounts {
    history: u64,
    regime: u64,
    cost: u64,
    eligible: u64,
}

impl EmaWindowCounts {
    fn record(&mut self, row: &SpreadRow, eligible: impl FnOnce() -> bool) {
        if !row.structural_verified {
            self.history += 1;
        } else if !stable_direction(row) {
            self.regime += 1;
        } else if !eligible() {
            self.cost += 1;
        } else {
            self.eligible += 1;
        }
    }
}

#[derive(Default)]
struct GridSkips {
    turnover: u64,
    total: u64,
    price: u64,
    price_lot: u64,
}

fn scannable_routes<'a>(
    spreads: &'a [SpreadRow],
    profiles: &'a [TradingSettings],
    ctx: &'a EngineContext,
    ts: &'a TechnicalSettings,
    now: i64,
    skipped: &'a mut GridSkips,
) -> impl Iterator<Item = (&'a SpreadRow, [ScanLeg; 2])> + 'a {
    spreads.iter().filter_map(move |row| {
        // Discovery includes low-volume markets for public history. Neither
        // EMA nor funding can use a row below every enabled venue profile's
        // turnover floor. Do not spend a confirmation slot on that row.
        if !profiles.iter().any(|p| turnover_matches(row, p)) {
            skipped.turnover += 1;
            return None;
        }
        let Some(grids) = scan_grids(row, profiles, ctx, ts, now) else {
            skipped.total += 1;
            skipped.price += u64::from(profiles.iter().any(|p| price_matches(row, p)));
            return None;
        };
        // A price excursion without a common lot cannot generate a signal,
        // even with perfect L2. Check all enabled profiles on these venues:
        // a different profile may use the same row for a funding capture.
        if profiles.iter().any(|p| price_matches(row, p)) {
            let prices = l1_entry_prices(row);
            let legs = grids.each_ref().map(|g| (&g.spec, g.step, g.tick));
            let feasible = profiles.iter().any(|p| {
                turnover_matches(row, p)
                    && discovery_quantity(prices, p, legs, ts, now).is_some()
            });
            if !feasible {
                skipped.price_lot += 1;
                let route = format!("lot:{}:{}:{}", row.pair, row.exchange_a, row.exchange_b);
                if should_log_l2_pending(&route, now) {
                    tracing::info!(
                        "[scanner] PROFILE_LOT_SKIP pair={} direction={} l1={:.4}% entry_a={} entry_b={} step_a={} step_b={} at_ms={}",
                        row.pair, row.direction, row.spread, prices[0], prices[1],
                        grids[0].step, grids[1].step, now,
                    );
                }
                return None;
            }
        }
        Some((row, grids))
    }).take(ts.max_spreads_per_cycle.max(0) as usize)
}

/// Core logic of token analysis: translates bare `SpreadRow` into ready-to-execute `TradeSignal`.
pub(crate) fn generate_signals(
    spreads: &[SpreadRow],
    prices: &PriceMap,
    profiles: &[TradingSettings],
    keys: &ExchangeKeys,
    e_ctx: &EngineContext,
    ts: &TechnicalSettings,
) -> Vec<ConfirmedSignal> {
    let mut ranked = Vec::new();
    let mut emitted_pairs = HashSet::new();
    let mut l2_pending_rows = 0u64;
    let mut profile_l2_pending_rows = 0u64;
    let mut structural_rejections = 0u64;
    let mut lot_grid_rejections = 0u64;
    let mut depth_rejections = 0u64;
    let mut expired_during_scan = 0u64;
    let mut confirmation_rule_resets = 0u64;
    let mut confirmation_preflight_deferrals = 0u64;
    let mut signals_after_preflight = 0u64;
    let mut l2_budget_rejections = 0u64;
    let mut funding_basis_rejections = 0u64;
    let mut funding_unwind_rejections = 0u64;
    let mut ema_budget_rejections = 0u64;
    let mut hard_stop_compatibility_rejections = 0u64;
    let mut volume_rejections = 0u64;
    let now = now_ms();
    let now_s = now_secs();

    let ex_cd = &e_ctx.exchange_cooldown;
    let pair_cd = &e_ctx.pair_cooldown;

    // Log diagnostics throttled
    let last_diag = LAST_DIAG_LOG.load(Ordering::Relaxed);
    let log_diag = (now - last_diag) > (ts.diag_log_interval as i64);
    if log_diag {
        LAST_DIAG_LOG.store(now, Ordering::Relaxed);
    }

    let mut considered = 0usize;
    let mut skipped = GridSkips::default();
    let mut specification_rejections = 0u64;
    let mut profile_window_rows = 0u64;
    // Partition the price window once per row before multi-profile evaluation.
    // The existing pending counters also include funding-only watches.
    let mut window_access = 0u64;
    let mut window_cooldown = 0u64;
    let mut window_health = 0u64;
    let mut window_ticker = 0u64;
    let mut window_unrequested = 0u64;
    let mut pending = EmaWindowCounts::default();
    let mut unrequested = EmaWindowCounts::default();
    let mut evaluated = EmaWindowCounts::default();
    let mut window_listing = 0u64;
    let mut window_cost = 0u64;
    let mut window_evaluated = 0u64;
    let mut funding_watch_rows = 0u64;
    for (row, [
        ScanLeg { key: key_a, spec: spec_a, step: mult_a, tick: tick_a },
        ScanLeg { key: key_b, spec: spec_b, step: mult_b, tick: tick_b },
    ]) in scannable_routes(spreads, profiles, e_ctx, ts, now, &mut skipped) {
        considered += 1;
        // Funnel counters are accumulated in this single main pass instead of
        // re-scanning the whole spread list with duplicated predicates.
        let public_funding_edge = crate::engine::scanner_common::directional_funding_edge_pct(
            &row.exchange_a,
            &row.direction,
            row.funding_a,
            row.funding_b,
        );
        let funding_watch = public_funding_edge.is_some_and(|edge| {
            edge >= crate::engine::scanner_common::FUNDING_CAPTURE_WATCH_EDGE_PCT
        });
        if funding_watch {
            funding_watch_rows += 1;
        }
        let price_profile = profiles.iter().find(|p| price_matches(row, p));
        let price_row = u64::from(price_profile.is_some());
        profile_window_rows += price_row;
        if log_diag {
            tracing::debug!(
                "[scanner] TRACE {} ({} vs {}) spread={:.4}% verified={} dir={}",
                row.pair, row.exchange_a, row.exchange_b, row.spread,
                row.structural_verified, row.direction
            );
        }
        if [&row.exchange_a, &row.exchange_b].iter().any(|ex| {
            !crate::engine::exchanges::get_connector(ex)
                .is_some_and(|c| c.supports_managed_orders())
        }) {
            window_access += price_row;
            continue;
        }
        if !keys.supports(&row.exchange_a) || !keys.supports(&row.exchange_b) {
            window_access += price_row;
            if log_diag {
                tracing::debug!("[scanner] TRACE {} → SKIP: keys not supported ({} or {})", row.pair, row.exchange_a, row.exchange_b);
            }
            continue;
        }

        let cd_a = ex_cd.get(&row.exchange_a).map(|v| *v).unwrap_or(0);
        let cd_b = ex_cd.get(&row.exchange_b).map(|v| *v).unwrap_or(0);
        if cooldown_active(cd_a, now, ts.exchange_cooldown_ms)
            || cooldown_active(cd_b, now, ts.exchange_cooldown_ms)
        {
            window_cooldown += price_row;
            if log_diag {
                tracing::debug!("[scanner] TRACE {} → SKIP: exchange cooldown", row.pair);
            }
            continue;
        }

        // pair_cooldown stores absolute blocked-until deadlines (entry, close,
        // loss quarantine). Re-reading them with a duration would double the
        // quarantine once the deadline expires.
        let cd_pair = pair_cd.get(&row.pair).map(|v| *v).unwrap_or(0);
        if crate::engine::utils::blocked_until_active(cd_pair, now) {
            window_cooldown += price_row;
            if log_diag {
                tracing::debug!("[scanner] TRACE {} → SKIP: pair cooldown", row.pair);
            }
            continue;
        }

        // ── HEALTH & RISK GUARD ──
        if !crate::engine::risk_manager::verify_trade_health(&row.exchange_a, &row.exchange_b, e_ctx) {
            window_health += price_row;
            if log_diag {
                tracing::debug!("[scanner] TRACE {} → SKIP: health check failed ({} or {})", row.pair, row.exchange_a, row.exchange_b);
            }
            continue;
        }

        let is_a_higher =
            crate::engine::scanner_common::direction_starts_at(&row.direction, &row.exchange_a);
        let [entry_a, entry_b] = l1_entry_prices(row);

        // Check if this spread is worth diagnosing (ordinary EMA window or a
        // material funding route which needs executable books before payment).
        let in_profile_window = profiles.iter().any(|p| {
            p.is_active
                && ((row.spread >= p.min_entry_spread && row.spread <= p.max_entry_spread)
                    || (funding_watch && row.spread.abs() <= p.max_entry_spread))
        });
        let matching_profile = price_profile.or_else(|| {
            if !funding_watch {
                return None;
            }
            profiles.iter().find(|profile| {
                turnover_matches(row, profile)
                    && row.spread.abs() <= profile.max_entry_spread
            })
        });
        let worth_diag = log_diag && in_profile_window;

        // ── LIQUIDITY DEPTH FILTER ──
        // Copy the top-of-book numbers out of each venue map so the DashMap
        // guards never overlap: parking_lot read locks are fair, so a writer
        // queued between two held reads could deadlock the engine.
        let top_of_book = |exchange: &str| {
            prices
                .get(exchange)
                .and_then(|map| map.get(&row.pair).map(|data| (data.bid, data.ask)))
        };
        let widths_ok = || {
            let (Some((bid_a, ask_a)), Some((bid_b, ask_b))) =
                (top_of_book(&row.exchange_a), top_of_book(&row.exchange_b))
            else {
                if worth_diag {
                    tracing::debug!(
                        "[scanner] REJECT {} spread={:.4}% -> no price data for {}/{}",
                        row.pair,
                        row.spread,
                        row.exchange_a,
                        row.exchange_b
                    );
                }
                return false;
            };
            let valid = intra_spread_within_limit(bid_a, ask_a, ts.intra_spread_max_pct)
                && intra_spread_within_limit(bid_b, ask_b, ts.intra_spread_max_pct);
            if !valid && worth_diag {
                tracing::debug!(
                    "[scanner] REJECT {} spread={:.4}% -> intra_spread invalid or too wide (bid/ask {bid_a}/{ask_a} and {bid_b}/{ask_b}, max {}%)",
                    row.pair, row.spread, ts.intra_spread_max_pct,
                );
            }
            valid
        };
        if !widths_ok() {
            window_ticker += price_row;
            continue;
        }

        // Discovery quotes only nominate candidates. Do not create an order
        // signal until both venues have a fresh executable-depth snapshot. In
        // particular, this gives Binance's demand-driven L2 subscription one
        // update cycle to replace an internally stale all-market book ticker.
        let checked = execution_books_check(e_ctx, &key_a, &key_b, now);
        if let Some(reason) = checked.reason {
            if in_profile_window {
                l2_pending_rows += 1;
            }
            if let Some(profile) = matching_profile {
                let wanted_a = e_ctx.l2_wanted.contains(&key_a);
                let wanted_b = e_ctx.l2_wanted.contains(&key_b);
                if price_profile.is_some() {
                    let counts = if !wanted_a && !wanted_b {
                        window_unrequested += 1;
                        let route = format!("unrequested:{}:{}:{}", profile.id, row.pair, row.direction);
                        if should_log_l2_pending(&route, now) {
                            tracing::info!(
                                "[scanner] PROFILE_L2_UNREQUESTED pair={} direction={} l1={:.4}% structural={:.4}% verified={} stable={} reason={reason} at_ms={}",
                                row.pair, row.direction, row.spread, row.structural_spread,
                                row.structural_verified, stable_direction(row), checked.at_ms,
                            );
                        }
                        &mut unrequested
                    } else {
                        &mut pending
                    };
                    counts.record(row, || {
                        let fee = |exchange| {
                            get_exchange_fee(exchange, &row.pair, ts.default_fee_rate, e_ctx)
                        };
                        let cost = super::scanner_common::directional_ioc_break_even_pct(
                            fee(&row.exchange_a), fee(&row.exchange_b), is_a_higher, row.spread,
                        );
                        profiles.iter().any(|p| {
                            price_matches(row, p) && ema_entry_reserve(row, p, ts, cost).is_some()
                        })
                    });
                }
                // A funding-only wait must not suppress a brief price excursion.
                let source = if price_profile.is_some() { "price" } else { "funding" };
                if wanted_a || wanted_b {
                    profile_l2_pending_rows += 1;
                    let route = format!(
                        "{source}:{}:{}:{}:{}",
                        profile.id, row.pair, row.exchange_a, row.exchange_b,
                    );
                    if should_log_l2_pending(&route, now) {
                        tracing::info!(
                            "[scanner] PROFILE_L2_PENDING pair={} direction={} profile={} l1={:.4}% vol_a=${:.0} vol_b=${:.0} structural={:.4}% verified={} persistent={} age_a_ms={:?} age_b_ms={:?} wanted_a={} wanted_b={} source={source} reason={reason} at_ms={} receipt_age_a_ms={:?} receipt_age_b_ms={:?} receipt_skew_ms={:?} pro_a={:?} pro_b={:?}",
                            row.pair,
                            row.direction,
                            profile.id,
                            row.spread,
                            row.vol_a,
                            row.vol_b,
                            row.structural_spread,
                            row.structural_verified,
                            row.has_structural_spread,
                            checked.a.map(|a| a.0),
                            checked.b.map(|b| b.0),
                            wanted_a,
                            wanted_b,
                            checked.at_ms,
                            checked.a.map(|a| a.1),
                            checked.b.map(|b| b.1),
                            checked.receipt_skew_ms,
                            checked.a.map(|a| a.2),
                            checked.b.map(|b| b.2),
                        );
                    }
                }
            }
            if worth_diag {
                tracing::debug!(
                    "[scanner] REJECT {} spread={:.4}% -> executable L2 pending or stale",
                    row.pair,
                    row.spread,
                );
            }
            continue;
        }

        // Re-check the intra-book width against the freshest top of book: a
        // concurrent venue update may have widened it since the first check.
        if !widths_ok() {
            window_ticker += price_row;
            continue;
        }

        let min_age_secs = ts.min_listing_age_days * 24 * 3600;
        let final_oldest_elapsed = crate::engine::scanner_common::check_listing_age(
            &row.exchange_a, &row.exchange_b, &row.pair, e_ctx, now_s,
        );

        if final_oldest_elapsed < min_age_secs {
            window_listing += price_row;
            if worth_diag {
                tracing::debug!(
                    "[scanner] REJECT {} ({} vs {}) spread={:.4}% -> listing too young",
                    row.pair,
                    row.exchange_a,
                    row.exchange_b,
                    row.spread
                );
            }
            continue;
        }

        let fee_a = get_exchange_fee(&row.exchange_a, &row.pair, ts.default_fee_rate, e_ctx);
        let fee_b = get_exchange_fee(&row.exchange_b, &row.pair, ts.default_fee_rate, e_ctx);
        let costs_at = |spread| {
            super::scanner_common::directional_ioc_break_even_pct(fee_a, fee_b, is_a_higher, spread)
        };
        let l1_break_even_pct = costs_at(row.spread);
        if !l1_break_even_pct.is_finite() {
            window_cost += price_row;
            continue;
        }

        window_evaluated += price_row;
        let mut any_ema_reserve = false;

        // ── PROFILE EVALUATION ──
        for profile in profiles {
            if !turnover_matches(row, profile) {
                continue;
            }
            let ema_window = row.spread >= profile.min_entry_spread
                && row.spread <= profile.max_entry_spread;
            let capture_context = funding_capture_context(row, profile, e_ctx, now);
            if !ema_window && capture_context.is_none() {
                continue;
            }

            let diag_prefix = if log_diag && (ema_window || capture_context.is_some()) {
                Some(format!(
                    "[scanner] REJECT {} ({} vs {}) {}={:.4}%",
                    row.pair, row.exchange_a, row.exchange_b, profile.id, row.spread
                ))
            } else {
                None
            };

            let ema_structural_reserve = ema_window
                .then(|| ema_entry_reserve(row, profile, ts, l1_break_even_pct))
                .flatten();
            any_ema_reserve |= ema_structural_reserve.is_some();
            if capture_context.is_none() && ema_structural_reserve.is_none() {
                structural_rejections += 1;
                if let Some(p) = &diag_prefix {
                    tracing::debug!(
                        "{} -> neither verified EMA economics nor synchronized funding capture is admissible",
                        p,
                    );
                }
                continue;
            }

            // ENSURE PERFECT PHYSICAL BALANCE (0.0% COIN DUST)
            let lot = match crate::engine::scanner_common::compute_lot_size(
                profile.trade_volume, entry_a, entry_b, mult_a, mult_b, ts.vol_tolerance_pct,
            ) {
                Some(l) => l,
                None => {
                    lot_grid_rejections += 1;
                    if let Some(p) = &diag_prefix {
                        tracing::info!("{} -> physically impossible to balance lot sizes", p);
                    }
                    continue;
                }
            };

            let phys_qty = lot.phys_qty;
            let contracts_a = lot.contracts_a;
            let contracts_b = lot.contracts_b;

            let reserve_usd = crate::engine::scanner_common::required_depth_usd(
                profile.trade_volume,
                profile.min_depth_percent,
            );
            let Some((books, sell_ms, buy_ms, oldest_ms)) = priced_books_from(
                |key| e_ctx.l2_books.get(key),
                &key_a, &key_b, is_a_higher, phys_qty, now, reserve_usd,
            ) else {
                depth_rejections += 1;
                if let Some(p) = &diag_prefix {
                    tracing::info!("{} -> no executable L2 quote covering lot and reserve", p);
                }
                continue;
            };
            // Pricing later routes can straddle the 750 ms boundary. Check
            // the four timestamps from the exact generations just priced.
            let observed_ms = now_ms();
            if !observation_is_current(now, observed_ms, oldest_ms) {
                expired_during_scan += 1;
                continue;
            }
            let (entry_a, entry_b) = (books.entry_a.vwap, books.entry_b.vwap);
            let executable_spread = books.spread_at(entry_a, entry_b);
            let break_even_pct = costs_at(executable_spread);
            if !break_even_pct.is_finite() {
                continue;
            }
            let liquidation = books.liquidation_at(entry_a, entry_b, fee_a, fee_b);
            let initial_net_pct = liquidation.map(|value| value.average);
            let basis_ok = executable_spread.is_finite() && executable_spread.abs()
                <= profile.max_entry_spread.min(super::scanner_common::FUNDING_CAPTURE_MAX_BASIS_PCT);
            let funding_budget = capture_context.filter(|_| basis_ok).and_then(|(rates, _, _)| {
                let terms = super::scanner_common::FundingTerms::at(
                    is_a_higher, rates, entry_a, entry_b,
                )?;
                Some((terms.credit_pct, terms.budget(initial_net_pct?)?))
            });
            let l1_cross = super::scanner_common::close_cross_cost_pct(
                (row.bid_a, row.ask_a), (row.bid_b, row.ask_b),
            );
            let ema_budget = ema_structural_reserve.and_then(|reserve| {
                let reserve = books.updated_reserve(reserve, l1_cross)?;
                crate::engine::scanner_common::entry_execution_budget(
                    executable_spread,
                    profile.min_entry_spread,
                    profile.max_entry_spread,
                    reserve,
                    profile.min_structural_deviation,
                    break_even_pct,
                )
                .map(|budget| (reserve, budget))
            });
            let (funding_capture, expected_funding_pct, structural_reserve, execution_budget) =
                if let Some((edge, budget)) = funding_budget {
                    (true, edge, 0.0, budget)
                } else if let Some((reserve, budget)) = ema_budget {
                    (false, 0.0, reserve, budget)
                } else {
                l2_budget_rejections += 1;
                if capture_context.is_none() {
                    ema_budget_rejections += 1;
                } else if !basis_ok {
                    funding_basis_rejections += 1;
                } else {
                    funding_unwind_rejections += 1;
                }
                if let Some(p) = &diag_prefix {
                    tracing::info!(
                        "{} -> neither L2 EMA budget nor funding-covered immediate liquidation passed (L2 {:.4}%, initial_net={:?}%, funding_rates={:?})",
                        p,
                        executable_spread,
                        initial_net_pct.map(|value| (value * 10_000.0).round() / 10_000.0),
                        capture_context.map(|context| context.0),
                    );
                }
                continue;
            };

            if profile.hard_stop_percent > 0.0 {
                // The live supervisor tests the last consumed exit levels.
                if !liquidation.is_some_and(|value| {
                    crate::engine::scanner_common::hard_stop_entry_is_compatible(
                        value.worst_stop_pct,
                        profile.hard_stop_percent,
                        profile.slippage_percent,
                    )
                }) {
                    hard_stop_compatibility_rejections += 1;
                    if let Some(p) = &diag_prefix {
                        tracing::info!(
                            "{} -> worst liquidation net {:?}% conflicts with {:.4}% hard stop",
                            p,
                            liquidation.map(|value| (value.worst_stop_pct * 10_000.0).round() / 10_000.0),
                            profile.hard_stop_percent,
                        );
                    }
                    continue;
                }
            }

            let actual_vol_a = phys_qty * entry_a;
            let actual_vol_b = phys_qty * entry_b;
            if !crate::engine::scanner_common::volumes_within_tolerance(
                profile.trade_volume,
                ts.vol_tolerance_pct,
                actual_vol_a,
                actual_vol_b,
            ) {
                volume_rejections += 1;
                let min_v =
                    profile.trade_volume * (1.0 - ts.vol_tolerance_pct / 100.0).max(0.0);
                let max_v = profile.trade_volume * (1.0 + ts.vol_tolerance_pct / 100.0);
                if let Some(p) = &diag_prefix {
                    tracing::info!(
                        "{} -> actual volume outside configured range: A=${:.2} B=${:.2}, allowed=${:.2}..${:.2}",
                        p,
                        actual_vol_a,
                        actual_vol_b,
                        min_v,
                        max_v
                    );
                }
                continue;
            }

            // An untradable symbol must not displace a confirmed signal
            // in the managed execution queue, even if its spread is larger.
            if !spec_a.permits(observed_ms, phys_qty, entry_a, mult_a, tick_a)
                || !spec_b.permits(observed_ms, phys_qty, entry_b, mult_b, tick_b)
            {
                specification_rejections += 1;
                continue;
            }

            // Universal minimum notional check — all major CEXes reject orders below ~$5
            let min_notional = ts.binance_min_notional; // reuse setting as universal floor
            if actual_vol_a < min_notional || actual_vol_b < min_notional {
                volume_rejections += 1;
                if let Some(p) = &diag_prefix {
                    tracing::info!(
                        "{} -> below min_notional (A=${:.2} B=${:.2} < ${:.2})",
                        p,
                        actual_vol_a,
                        actual_vol_b,
                        min_notional
                    );
                }
                continue;
            }

            let use_ioc = ts.entry_order_type == "ioc";
            let (limit_price_a, limit_price_b) = if use_ioc {
                // Pass raw entry prices to the engine. Slippage and rounding are handled
                // by the exchange-specific connectors (place_order) using settings.slippage_percent.
                (entry_a, entry_b)
            } else {
                (0.0, 0.0)
            };

            // All exchanges now uniformly expect `phys_amount` for `place_order`.
            let target_qty_a = phys_qty;
            let target_qty_b = phys_qty;



            let edge = net_edge(
                funding_capture, execution_budget, executable_spread, structural_reserve, break_even_pct,
            );
            let ema_fees = (!funding_capture).then_some(ordered_fees(is_a_higher, fee_a, fee_b));
            ranked.push((edge, observed_ms, sell_ms, buy_ms, oldest_ms, profile, ema_fees, TradeSignal {
                profile_id: profile.id.clone(),
                pair: row.pair.clone(),
                exchange_a: row.exchange_a.clone(),
                exchange_b: row.exchange_b.clone(),
                direction: row.direction.clone(),

                contracts_a,
                contracts_b,
                target_qty_a,
                target_qty_b,
                limit_price_a,
                limit_price_b,

                entry_a,
                entry_b,
                actual_vol_a_usd: actual_vol_a,
                actual_vol_b_usd: actual_vol_b,

                break_even_pct,
                spread: executable_spread,
                structural_spread: structural_reserve,
                close_cross_cost_pct: if funding_capture {
                    0.0
                } else {
                    l1_cross.max(books.close_cross_cost_pct)
                },
                is_a_higher,
                funding_capture,
                expected_funding_pct,

                tick_a,
                tick_b,
                mult_a,
                mult_b,
            }));
        }
        // Reuse the real decisions across all matching profiles. A later
        // lot, L2, or risk rejection does not undo a successful L1 check.
        if price_profile.is_some() {
            evaluated.record(row, || any_ema_reserve);
        }
    }
    let signals_before_pair_dedupe = ranked.len() as u64;
    ranked.sort_by(|a, b| b.0.total_cmp(&a.0));
    let confirmations = ENTRY_CONFIRMATIONS.get_or_init(DashMap::new);
    let mut observed_confirmation_keys = HashSet::new();
    let mut signals_awaiting_confirmation = 0u64;
    // Confirm each admissible direction independently. Alternating ranks
    // must not continually reset both clocks on a multi-venue pair.
    let mut signals = Vec::new();
    for (_, observed_ms, sell_book_ms, buy_book_ms, oldest_ms, profile, ema_fees, signal) in ranked {
        let route_key = confirmation_route(&signal);
        if !observed_confirmation_keys.insert(route_key.clone()) {
            continue;
        }
        let mut rule_reset = None;
        let previous = confirmations.get(&route_key).and_then(|pending| {
            let state = pending.matching(profile, ts, ema_fees);
            if state.is_none() {
                confirmation_rule_resets += 1;
                rule_reset = Some(pending.state);
            }
            state
        });
        if let Some(state) = rule_reset {
            record_interruption(e_ctx, &route_key, "rules", state, observed_ms);
        }
        let confirmation_value = if signal.funding_capture {
            // Cross-venue basis is deliberately absent from funding-capture
            // economics. Require both books to advance for 500 ms; the final
            // managed preflight rechecks immediate-liquidation profitability.
            0.0
        } else {
            signal.spread
        };
        let (mut next, full_window, interruption) = track_entry_confirmation(
            previous,
            observed_ms,
            confirmation_value,
            sell_book_ms,
            buy_book_ms,
            signal.target_qty_a,
        );
        if let (Some(reason), Some(state)) = (interruption, previous) {
            record_interruption(e_ctx, &route_key, reason, state, observed_ms);
        }
        // Funding has a separate settlement clock. Keep its confirmation
        // and mandatory managed checks unchanged.
        let action = confirmation_action(&mut next, full_window, confirmation_value, oldest_ms, || {
            signal.funding_capture || super::managed::entry_prepared(e_ctx, &signal, profile)
        });
        if let ConfirmationAction::Emit { started_ms, after_preflight } = action {
            confirmations.remove(&route_key);
            // A refresh may have finished between pricing and readiness.
            // Start over if its actual rates differ from the priced rates.
            let confirmed = ConfirmedSignal { signal, ema_fees };
            let signal = &confirmed.signal;
            if !signal.funding_capture && confirmed.entry_fees(e_ctx).is_err() {
                confirmation_rule_resets += 1;
                continue;
            }
            if !emitted_pairs.insert((signal.profile_id.clone(), signal.pair.clone())) {
                continue;
            }
            let throttle = signal_throttle();
            let last = throttle.get(&route_key).map(|value| *value).unwrap_or(0);
            if now - last > 5_000 {
                throttle.insert(route_key, now);
                tracing::info!(
                    "[scanner] CONFIRMED SIGNAL {}: {} vs {} L2_VWAP={:.4}% BE={:.4}% after {}ms",
                    signal.pair,
                    signal.exchange_a,
                    signal.exchange_b,
                    signal.spread,
                    signal.break_even_pct,
                    observed_ms.saturating_sub(started_ms),
                );
            }
            signals_after_preflight += u64::from(after_preflight);
            signals.push(confirmed);
        } else {
            confirmation_preflight_deferrals += u64::from(action == ConfirmationAction::Deferred);
            confirmations.insert(route_key, PendingConfirmation {
                state: next,
                profile: profile.clone(),
                technical: ts.clone(),
                ema_fees,
            });
            signals_awaiting_confirmation += 1;
        }
    }
    discard_absent_confirmations(confirmations, &observed_confirmation_keys, e_ctx, now);
    let funding_capture_signals = signals
        .iter()
        .filter(|confirmed| confirmed.signal.funding_capture)
        .count();
    // Candidate-depth fetches finish asynchronously and publish their own
    // counts and last latency or age measurements. Preserve them until
    // another refresh replaces them, even between scanner cycles.
    e_ctx
        .scanner_status
        .retain(|key, _| {
            key.starts_with("kucoin_depth_prewarm_")
                || key.starts_with("binance_depth_")
                || key.ends_with("_observations_total")
                || key.ends_with("_total")
        });
    // filter_map(...).take(limit) consumes exactly these four groups. Look
    // only at the unvisited suffix, without touching any more venue state.
    let specification_skips = skipped.total;
    let visited = considered + skipped.turnover as usize
        + specification_skips as usize + skipped.price_lot as usize;
    let skipped_by_limit = spreads[visited..].iter()
        .filter(|row| profiles.iter().any(|p| price_matches(row, p)))
        .count() as u64;
    let cycle_metrics = [
        ("updated_ms", now.max(0) as u64),
        ("spreads_available", spreads.len() as u64),
        ("spreads_considered", considered as u64),
        (
            "active_profiles",
            profiles.iter().filter(|profile| profile.is_active).count() as u64,
        ),
        ("profile_window_rows", profile_window_rows as u64),
        ("funding_watch_rows", funding_watch_rows as u64),
        ("funding_capture_signals", funding_capture_signals as u64),
        ("signals_emitted", signals.len() as u64),
        ("signals_before_pair_dedupe", signals_before_pair_dedupe),
        ("signals_awaiting_confirmation", signals_awaiting_confirmation),
        ("l2_pending_rows", l2_pending_rows),
        ("profile_l2_pending_rows", profile_l2_pending_rows),
        ("structural_rejections", structural_rejections),
        ("lot_grid_rejections", lot_grid_rejections),
        ("depth_rejections", depth_rejections),
        ("expired_during_scan", expired_during_scan),
        ("confirmation_rule_resets", confirmation_rule_resets),
        ("confirmation_preflight_deferrals", confirmation_preflight_deferrals),
        ("signals_after_preflight", signals_after_preflight),
        ("l2_budget_rejections", l2_budget_rejections),
        ("ema_budget_rejections", ema_budget_rejections),
        ("funding_basis_rejections", funding_basis_rejections),
        ("funding_unwind_rejections", funding_unwind_rejections),
        (
            "hard_stop_compatibility_rejections",
            hard_stop_compatibility_rejections,
        ),
        ("volume_rejections", volume_rejections),
        ("specification_skips", specification_skips),
        ("specification_rejections", specification_rejections),
    ];
    for (key, value) in cycle_metrics {
        e_ctx.scanner_status.insert(key.to_string(), value);
    }
    for (key, value) in [
        ("profile_window_rows", profile_window_rows),
        ("scan_skipped_turnover", skipped.turnover),
        ("spread_skipped_grid", skipped.price),
        ("spread_skipped_lot", skipped.price_lot),
        ("spread_skipped_limit", skipped_by_limit),
        ("spread_window_access", window_access),
        ("spread_window_cooldown", window_cooldown),
        ("spread_window_health", window_health),
        ("spread_window_ticker", window_ticker),
        ("spread_window_unrequested", window_unrequested),
        ("spread_window_pending_history", pending.history),
        ("spread_window_pending_regime", pending.regime),
        ("spread_window_pending_cost", pending.cost),
        ("spread_window_pending_ema", pending.eligible),
        ("ema_unrequested_history", unrequested.history),
        ("ema_unrequested_regime", unrequested.regime),
        ("ema_unrequested_cost", unrequested.cost),
        ("ema_unrequested_eligible", unrequested.eligible),
        ("ema_evaluated_history", evaluated.history),
        ("ema_evaluated_regime", evaluated.regime),
        ("ema_evaluated_cost", evaluated.cost),
        ("ema_evaluated_eligible", evaluated.eligible),
        ("spread_window_listing", window_listing),
        ("spread_window_cost", window_cost),
        ("spread_window_evaluated", window_evaluated),
        ("funding_watch_rows", funding_watch_rows as u64),
        ("funding_capture_signals", funding_capture_signals as u64),
        ("profile_l2_pending_rows", profile_l2_pending_rows),
        ("signals_emitted", signals.len() as u64),
        ("structural_rejections", structural_rejections),
        ("lot_grid_rejections", lot_grid_rejections),
        ("depth_rejections", depth_rejections),
        ("expired_during_scan", expired_during_scan),
        ("confirmation_rule_resets", confirmation_rule_resets),
        ("confirmation_preflight_deferrals", confirmation_preflight_deferrals),
        ("signals_after_preflight", signals_after_preflight),
        ("l2_budget_rejections", l2_budget_rejections),
        ("ema_budget_rejections", ema_budget_rejections),
        ("funding_basis_rejections", funding_basis_rejections),
        ("funding_unwind_rejections", funding_unwind_rejections),
        (
            "hard_stop_compatibility_rejections",
            hard_stop_compatibility_rejections,
        ),
        ("volume_rejections", volume_rejections),
        ("specification_skips", specification_skips),
        ("specification_rejections", specification_rejections),
        ("l2_pending_rows", l2_pending_rows),
        ("signals_before_pair_dedupe", signals_before_pair_dedupe),
        ("signals_awaiting_confirmation", signals_awaiting_confirmation),
    ] {
        if value == 0 {
            continue;
        }
        let total_key = format!("{key}_observations_total");
        e_ctx
            .scanner_status
            .entry(total_key)
            .and_modify(|total| *total = total.saturating_add(value))
            .or_insert(value);
    }
    // Cycle denominators make every counter rateable without guessing the
    // process uptime or how often the scanner actually ran.
    for (key, value) in [
        ("scanner_cycles_total", 1u64),
        ("spreads_considered_total", considered as u64),
    ] {
        e_ctx
            .scanner_status
            .entry(key.to_string())
            .and_modify(|total| *total = total.saturating_add(value))
            .or_insert(value);
    }
    signals
}

#[cfg(test)]
mod l2_gate_tests {
    use super::*;
    use crate::state::{FundingInfo, L2Snapshot};

    fn book(updated_ms: i64) -> L2Snapshot {
        L2Snapshot {
            kucoin_pro: false,
            kucoin_pro_sequence: 0,
            bids: vec![(100.0, 1.0)],
            asks: vec![(101.0, 1.0)],
            updated_ms,
            received_ms: updated_ms,
            ..Default::default()
        }
    }

    #[test]
    fn binance_transaction_time_bounds_entry_confirmation_and_expiry() {
        let read = |key: &str| {
            let mut sample = book(9_900);
            if key == "binance:X" {
                sample.transaction_ms = 9_250;
                sample.binance_update_id = 123;
            }
            Some(Box::new(sample))
        };
        let price = |now| priced_books_from(read, "binance:X", "peer:X", true, 1.0, now, None);
        let (_, sale, buy, oldest) = price(10_000).unwrap();
        assert_eq!((sale, buy, oldest), (9_250, 9_900, 9_250));
        assert!(price(10_001).is_none());
        let expiry = execution_books_check_from(read, "binance:X", "peer:X", 10_001);
        assert_eq!(expiry.reason, Some("exchange_age_a"));
        assert_eq!(expiry.a, Some((751, 101, false)));
    }

    #[test]
    fn kucoin_delta_clock_bounds_both_entry_and_exit() {
        let read = |key: &str| {
            let mut sample = book(9_900);
            if key == "kucoin:X" {
                sample.kucoin_pro = true;
                sample.kucoin_pro_sequence = 11;
                sample.transaction_ms = 9_250;
            }
            Some(Box::new(sample))
        };
        let entry = |now| priced_books_from(read, "peer:X", "kucoin:X", true, 1.0, now, None);
        let (_, sale, buy, oldest) = entry(10_000).unwrap();
        assert_eq!((sale, buy, oldest), (9_900, 9_250, 9_250));
        assert!(entry(10_001).is_none());
        let exit = |now| exit_quotes_from(read, "kucoin:X", "peer:X", true, 1.0, 1.0, now);
        assert!(exit(10_000).is_ok());
        assert_eq!(exit(10_001).err(), Some(ExitRejection::A(BookRejection::ExchangeAge)));
    }

    #[test]
    fn exit_reports_the_first_failed_check_on_the_same_leg_read() {
        use BookRejection::*;
        for issue in [Missing, ExchangeAge, ReceiptAge, Invalid, Depth] {
            for failed in ["a", "b"] {
                let mut reads = String::new();
                let read = |key: &str| {
                    reads.push_str(key);
                    let mut sample = book(9_250);
                    if key == failed {
                        match issue {
                            Missing => return None,
                            // Both clocks fail. Exchange age is checked first.
                            ExchangeAge => sample = book(9_249),
                            ReceiptAge => sample.received_ms = 9_249,
                            Invalid => sample.asks[0].0 = sample.bids[0].0,
                            Depth => {
                                sample.asks[0].1 = 0.1;
                                sample.bids[0].1 = 0.1;
                            }
                        }
                    }
                    Some(Box::new(sample))
                };
                let result = exit_quotes_from(read, "a", "b", false, 1.0, 0.5, 10_000);
                assert!(result.ok().is_none());
                if failed == "a" {
                    assert_eq!(result.err(), Some(ExitRejection::A(issue)));
                    assert_eq!(reads, "a");
                } else {
                    assert_eq!(result.err(), Some(ExitRejection::B(issue)));
                    assert_eq!(reads, "ab");
                }
            }
        }
    }

    #[test]
    fn exit_recheck_reports_a_disappearing_book_without_a_diagnostic_read() {
        let mut reads = String::new();
        let read = |key: &str| {
            reads.push_str(key);
            (reads.len() != 3).then(|| Box::new(book(9_900)))
        };
        let result = exit_quotes_from(read, "a", "b", true, 1.0, 1.0, 10_000);
        assert_eq!(result.err(), Some(ExitRejection::A(BookRejection::Missing)));
        assert_eq!(reads, "aba");
    }

    #[test]
    fn exit_discards_a_false_hard_stop_when_both_books_move_between_reads() {
        let ctx = EngineContext::default();
        let books = &ctx.l2_books;
        let (a, b) = ("binance:TEST", "kucoin:TEST");
        let venue = |ms, bid, ask| L2Snapshot {
            bids: vec![(bid, 10.0)],
            asks: vec![(ask, 10.0)],
            ..book(ms)
        };
        books.insert(a.into(), venue(9_900, 1.0120, 1.0121));
        books.insert(b.into(), venue(9_901, 0.9999, 1.0000));
        let mut reads_b = 0;
        let read = |key: &str| {
            if key == b {
                reads_b += 1;
                if reads_b == 1 {
                    // A falls first. The old ask A and new bid B never coexisted.
                    assert!(crate::state::store_newer_book(books, a.into(), venue(9_998, 1.0100, 1.0101)));
                    assert!(crate::state::store_newer_book(books, b.into(), venue(9_999, 0.9979, 0.9980)));
                }
            }
            books.get(key)
        };
        let (qa, qb) = exit_quotes_from(read, a, b, true, 6.0, 6.0, 10_000).unwrap();
        assert_eq!(reads_b, 2);
        assert_eq!((qa.worst_price, qb.worst_price), (1.0101, 0.9979));
        let net = |ask, bid| crate::engine::scanner_common::initial_liquidation_net_pct(
            true, 1.012, 1.0, ask, bid, 6.0, 0.0005, 0.0006,
        ).unwrap();
        assert!(net(1.0121, 0.9979) <= -0.4);
        assert!(net(1.0121, 0.9999) > -0.4);
        assert!(net(1.0101, 0.9999) > -0.4);
        assert!(net(qa.worst_price, qb.worst_price) > -0.4);
    }

    #[test]
    fn exit_retry_checks_the_last_level_and_stops_after_a_second_change() {
        for pro in [false, true] {
            let mut reads_b = 0;
            let read = |key: &str| {
                if key == "b" {
                    reads_b += 1;
                    return Some(Box::new(book(9_950)));
                }
                let mut a = book(9_900);
                if pro {
                    // Even an unchanged quote can belong to a newer Pro frame.
                    a.kucoin_pro = true;
                    a.kucoin_pro_sequence = 1 + reads_b;
                } else if reads_b > 0 {
                    // Identical clocks and VWAP, different last consumed ask.
                    a.asks = vec![(100.5, 0.5), (101.5, 0.5)];
                }
                Some(Box::new(a))
            };
            let quotes = exit_quotes_from(read, "a", "b", true, 1.0, 0.5, 10_000);
            assert_eq!(reads_b, 2);
            if pro {
                assert_eq!(quotes.err(), Some(ExitRejection::Changed));
            } else {
                let (qa, _) = quotes.unwrap();
                assert_eq!((qa.vwap, qa.worst_price), (101.0, 101.5));
            }
        }
    }

    #[test]
    fn both_residuals_must_have_synchronized_executable_exit_depth() {
        let ctx = EngineContext::default();
        let mut a = book(1_000);
        a.asks.push((102.0, 1.0));
        ctx.l2_books.insert("a".into(), a);
        ctx.l2_books.insert("b".into(), book(1_400));
        let quote = |qty_b| exit_quotes(&ctx, "a", "b", true, 2.0, qty_b, 1_500);
        let (qa, qb) = quote(1.0).unwrap();
        assert_eq!((qa.vwap, qb.vwap), (101.5, 100.0));
        assert_eq!(quote(2.0).err(), Some(ExitRejection::B(BookRejection::Depth)));
        ctx.l2_books.get_mut("b").unwrap().received_ms += 1;
        assert_eq!(quote(1.0).err(), Some(ExitRejection::Skew));
        ctx.l2_books.get_mut("a").unwrap().received_ms = 749;
        assert_eq!(quote(1.0).err(), Some(ExitRejection::A(BookRejection::ReceiptAge)));
    }

    #[test]
    fn ranking_uses_actual_capture_unwind_and_preserves_ema_costs() {
        let budget = |credit, liquidation| {
            super::super::scanner_common::funding_capture_budget(liquidation, credit, 0.05).unwrap()
        };
        let wide = net_edge(true, budget(0.40, -0.29), 0.1, 0.0, 0.30);
        let tight = net_edge(true, budget(0.38, -0.23), -0.1, 0.0, 0.30);
        assert!(tight > wide);
        assert!((tight - 0.15).abs() < 1e-10);
        assert!((net_edge(false, 0.01, 1.21, 0.55, 0.30) - 0.36).abs() < 1e-10);
    }

    #[test]
    fn pending_profile_log_is_immediate_and_route_throttled() {
        let route = "test-profile:TESTUSDT:binance:kucoin";
        assert!(should_log_l2_pending(route, 10_000));
        assert!(!should_log_l2_pending(route, 19_999));
        assert!(should_log_l2_pending(route, 20_000));
    }

    fn test_route(now: i64) -> SpreadRow {
        SpreadRow {
            pair: "TESTUSDT".into(),
            exchange_a: "binance".into(),
            exchange_b: "kucoin".into(),
            price_a: 100.0,
            price_b: 99.9,
            bid_a: 100.0,
            ask_a: 100.01,
            bid_b: 99.89,
            ask_b: 99.9,
            bid_size_a_usd: 100.0,
            ask_size_a_usd: 100.0,
            bid_size_b_usd: 100.0,
            ask_size_b_usd: 100.0,
            source_ms_a: now,
            source_ms_b: now,
            vol_a: 1_000_000.0,
            vol_b: 1_000_000.0,
            funding_a: 0.005,
            funding_b: 0.0,
            structural_spread: 0.0,
            structural_max: 0.0,
            structural_min: 0.0,
            spread: 0.1,
            direction: "binance>kucoin".into(),
            has_structural_spread: false,
            structural_verified: false,
            spread_sigma_pct: 0.0,
        }
    }

    #[test]
    fn price_window_explains_waits_once_across_profiles_and_separates_funding() {
        use crate::engine::specification::Specification;
        let ctx = EngineContext::default();
        let prices = PriceMap::default();
        let keys = ExchangeKeys {
            binance_key: "test".into(),
            kucoin_key: "test".into(),
            ..Default::default()
        };
        let now = now_ms();
        let mut row = test_route(now);
        row.pair = "WINDOWUSDT".into();
        row.spread = 1.0819;
        row.structural_verified = true;
        row.has_structural_spread = true;
        row.structural_spread = 0.9394;
        let profile = TradingSettings {
            is_active: true,
            trade_volume: 6.0,
            min_entry_spread: 1.0,
            max_entry_spread: 5.0,
            min_volume_millions: 0.5,
            min_structural_deviation: 0.35,
            disabled_exchanges: vec![],
            ..Default::default()
        };
        let mut other = profile.clone();
        other.id = "other".into();
        let profiles = [profile, other];
        let ts = TechnicalSettings {
            default_fee_rate: 0.0005,
            max_spreads_per_cycle: 5,
            vol_tolerance_pct: 15.0,
            binance_min_notional: 5.05,
            ..Default::default()
        };
        for venue in ["binance", "kucoin"] {
            let key = format!("{venue}:{}", row.pair);
            ctx.multipliers.insert(key.clone(), 0.001);
            ctx.tick_sizes.insert(key.clone(), 0.01);
            ctx.specifications.insert(key.clone(), Specification {
                fetched_ms: now, quantity_step: 0.001, price_tick: 0.01,
                min_quantity: 0.001, max_quantity: 10.0, min_notional: 5.0,
            });
            ctx.balances_updated_ms.insert(venue.into(), now);
            ctx.positions_updated_ms.insert(venue.into(), now);
            ctx.l2_wanted.insert(key);
            prices.entry(venue.into()).or_default().insert(
                row.pair.clone(),
                crate::state::TickerData { bid: 100.0, ask: 100.01, ..Default::default() },
            );
        }
        let rows = [
            SpreadRow { pair: "MISSING".into(), ..row.clone() },
            // Same grid, but two steps cost under $5 and three exceed $6.90.
            SpreadRow { bid_a: 2371.0, ask_a: 2372.0, bid_b: 2346.0, ask_b: 2347.0, ..row.clone() },
            SpreadRow { vol_b: 1.0, ..row.clone() }, // must not spend a scan slot
            SpreadRow { spread: 0.1, ..row.clone() }, // funding watch only
            SpreadRow { structural_verified: false, ..row.clone() },
            SpreadRow { has_structural_spread: false, ..row.clone() },
            row.clone(), // cost floor
            SpreadRow { spread: 2.0, ..row.clone() },
            row,
        ];
        let count = |key: &str| ctx.scanner_status
            .get(&format!("{key}_observations_total")).map_or(0, |v| *v);
        for n in 1..=2 {
            assert!(generate_signals(&rows, &prices, &profiles, &keys, &ctx, &ts).is_empty());
            assert_eq!(count("profile_window_rows"), 4 * n);
            assert_eq!(count("profile_l2_pending_rows"), 5 * n);
            for name in [
                "scan_skipped_turnover",
                "spread_skipped_grid",
                "spread_skipped_lot",
                "spread_skipped_limit",
                "spread_window_pending_history",
                "spread_window_pending_regime",
                "spread_window_pending_cost",
                "spread_window_pending_ema",
            ] {
                assert_eq!(count(name), n, "{name}");
            }
            let sum: u64 = ctx.scanner_status.iter()
                .filter(|item| item.key().starts_with("spread_window_"))
                .map(|item| *item.value()).sum();
            assert_eq!(sum, 4 * n);
        }
        let off = TechnicalSettings { max_spreads_per_cycle: 0, ..ts.clone() };
        assert!(generate_signals(&rows, &prices, &profiles, &keys, &ctx, &off).is_empty());
        assert_eq!(count("spread_skipped_limit"), 9);
        assert_eq!(count("spread_skipped_lot"), 2);
        assert_eq!(count("spread_skipped_grid"), 2);
        assert_eq!(count("profile_window_rows"), 8);

        // The same four price rows, with neither book requested and then
        // both books present. The funding-only row must never be counted.
        ctx.l2_wanted.clear();
        let mut profiles = profiles;
        profiles[0].min_structural_deviation = 3.0;
        assert!(generate_signals(&rows, &prices, &profiles, &keys, &ctx, &ts).is_empty());
        assert_eq!(count("spread_window_unrequested"), 4);
        for venue in ["binance", "kucoin"] {
            let key = format!("{venue}:WINDOWUSDT");
            ctx.launch_times.insert(key.clone(), 1);
            ctx.l2_books.insert(key, L2Snapshot {
                kucoin_pro: venue == "kucoin", ..book(now_ms())
            });
        }
        assert!(generate_signals(&rows, &prices, &profiles, &keys, &ctx, &ts).is_empty());
        assert_eq!(count("spread_window_evaluated"), 4);
        for group in ["unrequested", "evaluated"] {
            for kind in ["history", "regime", "cost", "eligible"] {
                assert_eq!(count(&format!("ema_{group}_{kind}")), 1, "{group} {kind}");
            }
        }
        assert_eq!(count("profile_window_rows"), 16);
        assert_eq!(count("structural_rejections"), 7);
    }

    #[test]
    fn turnover_below_one_venue_floor_cannot_displace_the_only_confirmation_slot() {
        use crate::engine::specification::Specification;
        let ctx = EngineContext::default();
        let now = 900_000;
        let ts = TechnicalSettings {
            max_spreads_per_cycle: 1, vol_tolerance_pct: 15.0, binance_min_notional: 5.05,
            ..Default::default()
        };
        let p = TradingSettings {
            is_active: true, min_volume_millions: 0.5, trade_volume: 6.0,
            min_entry_spread: 1.0, max_entry_spread: 5.0, ..Default::default()
        };
        let mut lower = TradingSettings { min_volume_millions: 0.4, ..p.clone() };
        let rows = [
            SpreadRow { pair: "THIN".into(), spread: 2.0, vol_b: 499_999.0, ..test_route(now) },
            SpreadRow { pair: "VALID".into(), spread: 1.5, vol_a: 500_000.0, ..test_route(now) },
        ];
        for row in &rows {
            for venue in ["binance", "kucoin"] {
                let key = format!("{venue}:{}", row.pair);
                ctx.multipliers.insert(key.clone(), 0.001);
                ctx.tick_sizes.insert(key.clone(), 0.01);
                ctx.specifications.insert(key, Specification {
                    fetched_ms: now, quantity_step: 0.001, price_tick: 0.01,
                    min_quantity: 0.001, max_quantity: 1.0, min_notional: 5.0,
                });
            }
        }
        let selected = |profiles: &[TradingSettings]| {
            let mut skipped = GridSkips::default();
            let pair = scannable_routes(&rows, profiles, &ctx, &ts, now, &mut skipped)
                .next().unwrap().0.pair.clone();
            (pair, skipped.turnover)
        };
        assert_eq!(selected(std::slice::from_ref(&p)), ("VALID".into(), 1));
        assert_eq!(selected(&[p.clone(), lower.clone()]), ("THIN".into(), 0));
        lower.disabled_exchanges.push("kucoin".into());
        assert_eq!(selected(&[p, lower]), ("VALID".into(), 1));
    }

    #[test]
    fn impossible_lot_frees_the_last_scan_slot_unless_another_profile_can_use_it() {
        use crate::engine::specification::Specification;
        let ctx = EngineContext::default();
        let now = 900_000;
        let p = TradingSettings {
            is_active: true, trade_volume: 6.0, min_entry_spread: 1.0,
            max_entry_spread: 5.0, min_volume_millions: 0.5, ..Default::default()
        };
        let ts = TechnicalSettings {
            max_spreads_per_cycle: 1, vol_tolerance_pct: 15.0, binance_min_notional: 5.05,
            ..Default::default()
        };
        let first = SpreadRow {
            pair: "FOLKSUSDT".into(), bid_a: 2.371, ask_a: 2.372, bid_b: 2.346, ask_b: 2.347,
            spread: 1.02258, ..test_route(now)
        };
        let second = SpreadRow {
            pair: "NEXTUSDT".into(), bid_a: 1.995, ask_a: 1.996, bid_b: 2.017, ask_b: 2.018,
            direction: "kucoin>binance".into(), spread: 1.0521, ..test_route(now)
        };
        let rows = [first, second];
        for row in &rows {
            for (venue, step) in [("binance", 0.1), ("kucoin", 1.0)] {
                let key = format!("{venue}:{}", row.pair);
                ctx.multipliers.insert(key.clone(), step);
                ctx.tick_sizes.insert(key.clone(), 0.001);
                ctx.specifications.insert(key, Specification {
                    fetched_ms: now, quantity_step: step, price_tick: 0.001,
                    min_quantity: step, max_quantity: 10.0, min_notional: 5.0,
                });
            }
        }
        let selected = |profiles: &[TradingSettings]| {
            let mut skipped = GridSkips::default();
            let names = scannable_routes(&rows, profiles, &ctx, &ts, now, &mut skipped)
                .map(|(r, _)| r.pair.clone()).collect::<Vec<_>>();
            assert_eq!(skipped.total, 0);
            (names, skipped.price_lot)
        };
        assert_eq!(l1_entry_prices(&rows[1]), [1.996, 2.017]);
        assert_eq!(selected(std::slice::from_ref(&p)), (vec!["NEXTUSDT".to_owned()], 1));
        let mut other = TradingSettings { trade_volume: 7.0, min_entry_spread: 1.5, ..p.clone() };
        assert_eq!(selected(&[p.clone(), other.clone()]), (vec!["FOLKSUSDT".to_owned()], 0));
        other.min_volume_millions = 1.1;
        assert_eq!(selected(&[p.clone(), other.clone()]), (vec!["NEXTUSDT".to_owned()], 1));
        other.min_volume_millions = 0.5;
        other.disabled_exchanges = vec!["kucoin".into()];
        assert_eq!(selected(&[p, other]), (vec!["NEXTUSDT".to_owned()], 1));
    }

    #[test]
    fn pending_price_estimate_uses_the_same_ema_and_sigma_floor() {
        let mut row = test_route(10_000);
        row.structural_verified = true;
        row.has_structural_spread = true;
        row.structural_spread = 0.9394;
        row.spread = 1.0819;
        let p = TradingSettings { min_structural_deviation: 0.35, ..Default::default() };
        let mut ts = TechnicalSettings::default();
        let estimate = |row: &SpreadRow, ts: &TechnicalSettings| {
            let costs = super::super::scanner_common::directional_ioc_break_even_pct(
                0.0005, 0.0006, true, row.spread,
            );
            ema_entry_reserve(row, &p, ts, costs)
        };
        assert_eq!(estimate(&row, &ts), None);
        row.spread = 1.60;
        assert_eq!(estimate(&row, &ts), Some(0.9394));
        ts.k_sigma = 2.0;
        row.spread_sigma_pct = 0.2;
        assert_eq!(estimate(&row, &ts), None);
        row.spread_sigma_pct = 0.1;
        assert_eq!(estimate(&row, &ts), Some(0.9394));
        row.has_structural_spread = false;
        assert_eq!(estimate(&row, &ts), None);
    }

    #[test]
    fn missing_expired_or_unaffordable_instruments_do_not_consume_the_scan_limit() {
        use crate::engine::specification::Specification;
        let ctx = EngineContext::default();
        let now = 900_000;
        let profile = TradingSettings {
            is_active: true, trade_volume: 6.0, min_volume_millions: 0.5, ..Default::default()
        };
        let mut ts = TechnicalSettings {
            max_spreads_per_cycle: 1, vol_tolerance_pct: 15.0, ..Default::default()
        };
        let rows = ["MISSING", "STALE", "MIXED", "EXPENSIVE", "FIRST", "SECOND"]
            .map(|pair| SpreadRow { pair: pair.to_owned(), ..test_route(now) });
        for row in &rows {
            for venue in ["binance", "kucoin"] {
                let key = format!("{venue}:{}", row.pair);
                let first = venue == "binance";
                ctx.multipliers.insert(key.clone(), 0.001);
                ctx.tick_sizes.insert(key.clone(), 0.01);
                if first && row.pair == "MISSING" {
                    continue;
                }
                ctx.specifications.insert(key, Specification {
                    fetched_ms: if !first && row.pair == "STALE" { now - 600_001 } else { now },
                    quantity_step: 0.001,
                    price_tick: if first && row.pair == "MIXED" { 0.1 } else { 0.01 },
                    min_quantity: 0.001, max_quantity: 1.0,
                    min_notional: if first && row.pair == "EXPENSIVE" { 100.0 } else { 5.0 },
                });
            }
        }
        let profiles = [profile];
        let mut skipped = GridSkips::default();
        let names = scannable_routes(&rows, &profiles, &ctx, &ts, now, &mut skipped)
            .map(|(r, _)| r.pair.clone()).collect::<Vec<_>>();
        assert_eq!(names, vec!["FIRST"]);
        assert_eq!(skipped.total, 4);
        ts.max_spreads_per_cycle = 0;
        assert_eq!(scannable_routes(&rows, &profiles, &ctx, &ts, now, &mut skipped).count(), 0);
        assert_eq!(skipped.total, 4);
    }

    #[test]
    fn funding_capture_context_requires_fresh_rates_and_bounded_basis() {
        let ctx = EngineContext::default();
        let now = now_ms();
        for (exchange, rate) in [("binance", 0.005), ("kucoin", 0.0)] {
            ctx.funding_rates.insert(
                format!("{exchange}:TESTUSDT"),
                FundingInfo {
                    rate,
                    next_ts: now + 300_000,
                    fetched_at: now,
                },
            );
        }
        let mut profile = TradingSettings::default();
        profile.max_holding_time_ms = 600_000;
        profile.max_entry_spread = 5.0;
        let mut row = test_route(now);
        let (rates, settlement, exit) =
            funding_capture_context(&row, &profile, &ctx, now).unwrap();
        assert_eq!(rates, (0.005, 0.0));
        assert_eq!(settlement, now + 300_000);
        assert_eq!(exit, now + 330_000);

        row.spread = 0.51;
        assert!(funding_capture_context(&row, &profile, &ctx, now).is_none());
    }

    #[test]
    fn slow_pricing_rechecks_the_oldest_of_all_four_clocks() {
        let ctx = EngineContext::default();
        for expired in 0..4 {
            let mut clocks = [9_700; 4];
            clocks[expired] = 9_500;
            ctx.l2_books.insert("a".into(), L2Snapshot {
                received_ms: clocks[1],
                ..book(clocks[0])
            });
            ctx.l2_books.insert("b".into(), L2Snapshot {
                received_ms: clocks[3],
                ..book(clocks[2])
            });
            let (_, _, _, oldest) = priced_books_from(
                |key| ctx.l2_books.get(key), "a", "b", true, 1.0, 10_250, None,
            ).unwrap();
            assert!(observation_is_current(10_250, 10_250, oldest));
            assert!(!observation_is_current(10_250, 10_252, oldest));
            assert!(!observation_is_current(10_250, 10_249, oldest));
        }
    }

    fn advance_entry_confirmation(
        previous: Option<EntryConfirmation>, now: i64, spread: f64,
        sell: i64, buy: i64, quantity: f64,
    ) -> (EntryConfirmation, bool) {
        let (state, ready, _) = track_entry_confirmation(previous, now, spread, sell, buy, quantity);
        (state, ready)
    }

    #[test]
    fn a_confirmation_restart_has_one_reason_and_a_fresh_clock() {
        let (start, ready, reason) = track_entry_confirmation(None, 1_000, 2.0, 900, 950, 11.0);
        assert!(!ready && reason.is_none());
        let (mid, ready, reason) = track_entry_confirmation(Some(start), 1_250, 2.0, 1150, 1160, 11.0);
        assert!(!ready && reason.is_none());
        for (now, spread, sell, buy, qty, why) in [
            (1_500, 2.0, 1200, 1200, 10.0, "quantity"),
            (1_249, 2.0, 1200, 1200, 11.0, "clock_rollback"),
            (1_501, 2.0, 1200, 1200, 11.0, "gap"),
            (1_500, 2.0, 1149, 1200, 11.0, "book_rollback"),
            (1_500, 2.0, 1200, 1159, 11.0, "book_rollback"),
            (1_500, 2.1, 1200, 1200, 11.0, "widening"),
        ] {
            let (next, ready, reason) = track_entry_confirmation(Some(mid), now, spread, sell, buy, qty);
            assert_eq!(reason, Some(why));
            assert_eq!(next.first_seen_ms, now);
            assert!(!ready);
        }
        let (_, ready, reason) = track_entry_confirmation(Some(mid), 1_500, 2.0, 1200, 1200, 11.0);
        assert!(ready && reason.is_none());
    }

    #[test]
    fn absent_routes_are_counted_once_and_retained_peers_keep_their_window() {
        let ctx = EngineContext::default();
        let routes = DashMap::new();
        let keep = confirmation_key("profile", "PAIRA", "binance>kucoin", false);
        let gone = confirmation_key("profile", "PAIRA", "kucoin>binance", true);
        let state = advance_entry_confirmation(None, 1_000, 0.0, 916, 969, 819.0).0;
        for key in [&keep, &gone] {
            routes.insert(key.clone(), PendingConfirmation {
                state, profile: TradingSettings::default(), technical: TechnicalSettings::default(),
                ema_fees: None,
            });
        }
        let seen = HashSet::from([keep.clone()]);
        for now in [1_030, 1_050] {
            discard_absent_confirmations(&routes, &seen, &ctx, now);
        }
        assert!(!routes.contains_key(&gone));
        assert_eq!(routes.get(&keep).unwrap().state, state);
        assert_eq!(*ctx.scanner_status.get("confirmation_interrupted_route_absent_total").unwrap(), 1);
    }

    #[test]
    fn private_preflight_hint_only_tracks_a_continuous_matching_ema_window() {
        let ctx = EngineContext::default();
        let profile = TradingSettings::default();
        let ts = TechnicalSettings { default_fee_rate: 0.0005, ..Default::default() };
        let row = test_route(1_000);
        let confirmations = DashMap::new();
        let pending = || PendingConfirmation {
            state: advance_entry_confirmation(None, 1_000, 2.1, 990, 995, 11.0).0,
            profile: profile.clone(), technical: ts.clone(), ema_fees: Some([0.0005, 0.0006]),
        };
        let hint = |row: &SpreadRow, at| {
            confirming_quantity_in(&confirmations, row, &profile, &ts, &ctx, at)
        };
        let key = |funding| confirmation_key(&profile.id, &row.pair, &row.direction, funding);
        confirmations.insert(key(true), pending());
        assert_eq!(hint(&row, 1_010), None);
        confirmations.insert(key(false), pending());
        assert_eq!(hint(&row, 999), None);
        assert_eq!(hint(&row, 1_250), Some(11.0));
        assert_eq!(hint(&row, 1_251), None);
        let reverse = SpreadRow { direction: "kucoin>binance".into(), ..row.clone() };
        assert_eq!(hint(&reverse, 1_010), None);
        let changed = TechnicalSettings { default_fee_rate: 0.0007, ..ts.clone() };
        assert_eq!(confirming_quantity_in(&confirmations, &row, &profile, &changed, &ctx, 1_010), None);
        confirmations.insert(key(false), PendingConfirmation {
            ema_fees: Some([0.0004, 0.0006]), ..pending()
        });
        assert_eq!(hint(&row, 1_010), None);
    }

    #[test]
    fn reloading_equal_rules_keeps_the_window_but_stricter_depth_restarts_it() {
        let mut profile = TradingSettings::default();
        profile.trade_volume = 6.0;
        profile.min_depth_percent = 100.0;
        let mut technical = TechnicalSettings::default();
        let (initial, _) = advance_entry_confirmation(None, 1_000, 1.6, 990, 995, 120.0);
        let (state, _) =
            advance_entry_confirmation(Some(initial), 1_250, 1.6, 1_240, 1_245, 120.0);
        let prior = PendingConfirmation {
            state,
            profile: profile.clone(),
            technical: technical.clone(),
            ema_fees: Some([0.0005, 0.0006]),
        };
        let observed = prior.matching(&profile, &technical, prior.ema_fees);
        assert!(prior.matching(&profile, &technical, Some([0.0005, 0.0007])).is_none());
        assert!(prior.matching(&profile, &technical, None).is_none());
        assert!(advance_entry_confirmation(observed, 1_500, 1.6, 1_490, 1_495, 120.0).1);

        profile.min_depth_percent = 500.0;
        let observed = prior.matching(&profile, &technical, prior.ema_fees);
        let (reset, ready) =
            advance_entry_confirmation(observed, 1_500, 1.6, 1_490, 1_495, 120.0);
        assert!(!ready);
        assert_eq!(reset.first_seen_ms, 1_500);
        let (middle, _) =
            advance_entry_confirmation(Some(reset), 1_750, 1.6, 1_740, 1_745, 120.0);
        assert!(advance_entry_confirmation(Some(middle), 2_000, 1.6, 1_990, 1_995, 120.0).1);

        technical.vol_tolerance_pct += 1.0;
        assert!(prior.matching(&prior.profile, &technical, prior.ema_fees).is_none());
    }

    #[test]
    fn preflight_fees_survive_venue_reordering_but_not_a_mid_scan_change() {
        let ctx = EngineContext::default();
        let mut signal = crate::engine::journal::tests::plan().signal;
        signal.exchange_a = "kucoin".into();
        signal.exchange_b = "binance".into();
        signal.is_a_higher = false;
        let expected = ordered_fees(true, 0.0005, 0.0006);
        for (venue, fee) in [("kucoin", 0.0006), ("binance", 0.0005)] {
            ctx.seed_fee_quote(crate::engine::utils::exchange_pair_key(venue, &signal.pair), fee, now_ms());
        }
        let key = crate::engine::utils::exchange_pair_key("kucoin", &signal.pair);
        let confirmed = ConfirmedSignal { signal, ema_fees: Some(expected) };
        assert_eq!(confirmed.entry_fees(&ctx), Ok((0.0006, 0.0005)));
        ctx.seed_fee_quote(key.clone(), 0.0007, now_ms());
        assert_eq!(confirmed.entry_fees(&ctx), Err("rejected_confirmation_fee_change"));
        ctx.seed_fee_quote(key.clone(), 0.0006, now_ms() - super::super::utils::FEE_TTL_MS - 1);
        assert_eq!(confirmed.entry_fees(&ctx), Err("rejected_fee_cache"));
        ctx.fee_quotes.remove(&key);
        assert_eq!(confirmed.entry_fees(&ctx), Err("rejected_fee_cache"));
    }

    #[test]
    fn fee_renewal_after_emit_can_invalidate_the_middle_of_an_ema_window() {
        use crate::engine::scanner_common::{directional_ioc_break_even_pct, entry_execution_budget};
        let ctx = EngineContext::default();
        let mut signal = crate::engine::journal::tests::plan().signal;
        signal.exchange_a = "binance".into();
        signal.exchange_b = "kucoin".into();
        signal.is_a_higher = true;
        let a = crate::engine::utils::exchange_pair_key("binance", &signal.pair);
        let b = crate::engine::utils::exchange_pair_key("kucoin", &signal.pair);
        ctx.seed_fee_quote(a.clone(), 0.0004, now_ms());
        ctx.seed_fee_quote(b.clone(), 0.0006, now_ms());
        let clears = |spread, sell_fee| {
            let cost = directional_ioc_break_even_pct(sell_fee, 0.0006, true, spread);
            entry_execution_budget(spread, 1.0, 5.0, 0.86, 0.35, cost).is_some()
        };
        let mut previous = None;
        for (now, spread) in [(1_000, 1.52), (1_250, 1.50), (1_500, 1.52)] {
            assert!(clears(spread, 0.0004));
            let (state, full) = advance_entry_confirmation(previous, now, spread, now, now, 6.0);
            assert_eq!(full, now == 1_500);
            previous = Some(state);
        }
        let confirmed = ConfirmedSignal { signal, ema_fees: Some([0.0004, 0.0006]) };
        assert_eq!(confirmed.entry_fees(&ctx), Ok((0.0004, 0.0006)));
        ctx.seed_fee_quote(a.clone(), 0.0005, now_ms());
        assert!(clears(1.52, 0.0005));
        assert!(!clears(1.50, 0.0005));
        assert_eq!(confirmed.entry_fees(&ctx), Err("rejected_confirmation_fee_change"));
        // The same sum on different venues does not preserve the checked rates.
        ctx.seed_fee_quote(b, 0.0005, now_ms());
        assert_eq!(confirmed.entry_fees(&ctx), Err("rejected_confirmation_fee_change"));
    }

    #[test]
    fn only_a_funding_capture_can_enter_without_confirmed_ema_fees() {
        let ctx = EngineContext::default();
        let mut confirmed = ConfirmedSignal {
            signal: crate::engine::journal::tests::plan().signal,
            ema_fees: None,
        };
        let signal = &confirmed.signal;
        let a = crate::engine::utils::exchange_pair_key(&signal.exchange_a, &signal.pair);
        let b = crate::engine::utils::exchange_pair_key(&signal.exchange_b, &signal.pair);
        ctx.seed_fee_quote(a.clone(), 0.0005, now_ms());
        ctx.seed_fee_quote(b, 0.0006, now_ms());
        assert_eq!(confirmed.entry_fees(&ctx), Err("rejected_confirmation_fee_change"));
        confirmed.signal.funding_capture = true;
        assert_eq!(confirmed.entry_fees(&ctx), Ok((0.0005, 0.0006)));
        ctx.seed_fee_quote(a.clone(), 0.0004, now_ms());
        assert_eq!(confirmed.entry_fees(&ctx), Ok((0.0004, 0.0006)));
        ctx.fee_quotes.remove(&a);
        assert_eq!(confirmed.entry_fees(&ctx), Err("rejected_fee_cache"));
    }

    fn deferred_observation() -> EntryConfirmation {
        let (start, _) = advance_entry_confirmation(None, 1_000, 1.8, 990, 995, 120.0);
        let (mid, _) = advance_entry_confirmation(Some(start), 1_250, 1.7, 1_210, 1_230, 120.0);
        let (mut current, full) =
            advance_entry_confirmation(Some(mid), 1_500, 1.6, 1_490, 1_495, 120.0);
        assert!(full);
        assert_eq!(
            confirmation_action(&mut current, full, 1.6, 1_480, || false),
            ConfirmationAction::Deferred,
        );
        assert_eq!(current.first_seen_ms, 1_500);
        current
    }

    #[test]
    fn preflight_completion_requires_new_quotes_from_both_venues() {
        let mut state = deferred_observation();
        for (now, sell, buy, oldest, prepared) in [
            (1_550, 1_490, 1_495, 1_480, true), // cache alone
            (1_580, 1_570, 1_495, 1_495, true), // only sell advanced
            (1_600, 1_570, 1_500, 1_500, true), // at boundary
            (1_605, 1_570, 1_580, 1_565, false), // preflight not done
            (1_610, 1_590, 1_600, 1_490, true), // old receipt
            (1_620, 1_610, 1_630, 1_605, true), // future quote
        ] {
            let (mut next, full) =
                advance_entry_confirmation(Some(state), now, 1.6, sell, buy, 120.0);
            assert_eq!(
                confirmation_action(&mut next, full, 1.6, oldest, || prepared),
                ConfirmationAction::Wait,
            );
            state = next;
        }
        let (mut next, full) =
            advance_entry_confirmation(Some(state), 1_650, 1.55, 1_640, 1_645, 120.0);
        assert_eq!(
            confirmation_action(&mut next, full, 1.55, 1_630, || true),
            ConfirmationAction::Emit { started_ms: 1_000, after_preflight: true },
        );
    }

    #[test]
    fn preflight_overlap_ends_after_one_gap_and_keeps_the_next_full_window() {
        let mut state = deferred_observation();
        for now in [1_600, 1_750] {
            let (mut next, full) =
                advance_entry_confirmation(Some(state), now, 1.6, now - 10, now - 5, 120.0);
            assert_eq!(
                confirmation_action(&mut next, full, 1.6, now - 10, || false),
                ConfirmationAction::Wait,
            );
            state = next;
        }
        let mut boundary = state;
        assert_eq!(
            confirmation_action(&mut boundary, false, 1.6, 1_740, || true),
            ConfirmationAction::Emit { started_ms: 1_000, after_preflight: true },
        );
        let (mut late, full) =
            advance_entry_confirmation(Some(state), 1_751, 1.6, 1_746, 1_748, 120.0);
        assert_eq!(
            confirmation_action(&mut late, full, 1.6, 1_746, || true),
            ConfirmationAction::Wait,
        );
        let (mut normal, full) =
            advance_entry_confirmation(Some(late), 2_000, 1.6, 1_990, 1_995, 120.0);
        assert_eq!(
            confirmation_action(&mut normal, full, 1.6, 1_990, || true),
            ConfirmationAction::Emit { started_ms: 1_500, after_preflight: false },
        );
    }

    #[test]
    fn preflight_overlap_never_survives_widening_a_lot_change_or_broken_continuity() {
        for (now, spread, sell, buy, quantity) in [
            (1_600, 1.61, 1_550, 1_560, 120.0),
            (1_600, 1.60, 1_550, 1_560, 110.0),
            (1_600, 1.60, 1_489, 1_560, 120.0),
            (1_600, 1.60, 1_550, 1_494, 120.0),
            (1_499, 1.60, 1_490, 1_495, 120.0),
            (1_751, 1.60, 1_730, 1_740, 120.0),
        ] {
            let (mut next, full) = advance_entry_confirmation(
                Some(deferred_observation()), now, spread, sell, buy, quantity,
            );
            assert_eq!(
                confirmation_action(&mut next, full, spread, sell.min(buy), || true),
                ConfirmationAction::Wait,
            );
            assert!(next.deferred_window.is_none());
        }
    }

    #[test]
    fn rebound_below_the_deferred_spread_still_cancels_the_overlap() {
        let mut state = deferred_observation();
        for (now, spread, prepared) in [(1_550, 1.4, false), (1_600, 1.5, true), (1_650, 1.3, true)] {
            let (mut next, full) =
                advance_entry_confirmation(Some(state), now, spread, now - 10, now - 5, 120.0);
            assert_eq!(
                confirmation_action(&mut next, full, spread, now - 10, || prepared),
                ConfirmationAction::Wait,
            );
            state = next;
        }
        assert!(state.deferred_window.is_none());
    }

    #[test]
    fn entry_confirmation_is_non_blocking_and_requires_both_books_to_advance() {
        let (initial, ready) = advance_entry_confirmation(None, 1_000, 1.0, 990, 995, 1.0);
        assert!(!ready);

        let (middle, ready) = advance_entry_confirmation(Some(initial), 1_250, 0.9, 1_100, 995, 1.0);
        assert!(!ready);
        let (_, ready) = advance_entry_confirmation(Some(middle), 1_500, 0.9, 1_100, 995, 1.0);
        assert!(!ready, "one unchanged venue book cannot confirm entry");

        let (_, ready) = advance_entry_confirmation(Some(middle), 1_499, 0.9, 1_100, 1_105, 1.0);
        assert!(!ready, "fresh books cannot bypass the duration guard");

        let (confirmed, ready) =
            advance_entry_confirmation(Some(middle), 1_500, 0.9, 1_100, 1_105, 1.0);
        assert!(ready);
        assert_eq!(confirmed.first_seen_ms, initial.first_seen_ms);
        assert_eq!(confirmed.last_seen_ms, 1_500);
    }

    #[test]
    fn changing_the_common_lot_restarts_the_full_confirmation_period() {
        use super::super::scanner_common::compute_lot_size;
        let qty = |buy, sell| compute_lot_size(6.0, buy, sell, 10.0, 1.0, 15.0).unwrap().phys_qty;
        let small = qty(0.17150, 0.17360);
        let large = qty(0.16935, 0.17138);
        assert_eq!((small, large), (30.0, 40.0));

        for (old, new) in [(small, large), (large, small)] {
            let (start, _) = advance_entry_confirmation(None, 1_000, 1.22449, 990, 995, old);
            let (mid, _) = advance_entry_confirmation(Some(start), 1_250, 1.22449, 1_240, 1_245, old);
            let (reset, ready) = advance_entry_confirmation(Some(mid), 1_500, 1.2, 1_490, 1_495, new);
            assert!(!ready);
            assert_eq!(reset.first_seen_ms, 1_500);
            let (mid, ready) = advance_entry_confirmation(Some(reset), 1_750, 1.2, 1_740, 1_745, new);
            assert!(!ready);
            let (_, ready) = advance_entry_confirmation(Some(mid), 2_000, 1.2, 1_990, 1_995, new);
            assert!(ready);
        }
    }

    #[test]
    fn confirmation_rejects_a_rollback_even_above_the_initial_clocks() {
        let (start, _) = advance_entry_confirmation(None, 1_000, 0.0, 990, 995, 30.0);
        let (mid, _) = advance_entry_confirmation(Some(start), 1_250, 0.0, 1_240, 1_245, 30.0);
        for (now, sell, buy) in [
            (1_500, 1_230, 1_495),
            (1_500, 1_490, 1_235),
            (1_249, 1_240, 1_245),
        ] {
            let (state, ready) = advance_entry_confirmation(Some(mid), now, 0.0, sell, buy, 30.0);
            assert!(!ready);
            assert_eq!(state.first_seen_ms, now);
        }
    }

    #[test]
    fn observation_gap_restarts_confirmation_only_above_250_ms() {
        let (initial, _) = advance_entry_confirmation(None, 1_000, 1.0, 990, 995, 1.0);
        let (middle, _) = advance_entry_confirmation(Some(initial), 1_249, 1.0, 1_200, 1_205, 1.0);
        let (reset, ready) = advance_entry_confirmation(Some(middle), 1_500, 0.9, 1_490, 1_495, 1.0);
        assert!(!ready, "251 ms without a scan breaks continuous eligibility");
        assert_eq!(reset.first_seen_ms, 1_500);
        assert_eq!(reset.last_seen_ms, 1_500);
        assert_eq!(reset.initial_spread, 0.9);
        let (middle, ready) = advance_entry_confirmation(Some(reset), 1_750, 0.9, 1_740, 1_745, 1.0);
        assert!(!ready);
        let (_, ready) = advance_entry_confirmation(Some(middle), 2_000, 0.9, 1_990, 1_995, 1.0);
        assert!(ready, "two intervals of exactly 250 ms are continuous");
    }

    #[test]
    fn widening_at_the_confirmation_boundary_resets_the_window() {
        let (initial, _) = advance_entry_confirmation(None, 1_000, 1.0, 990, 995, 1.0);
        let (middle, _) = advance_entry_confirmation(Some(initial), 1_200, 1.0, 1_100, 1_105, 1.0);
        let (before_boundary, ready) =
            advance_entry_confirmation(Some(middle), 1_400, 1.1, 1_100, 1_105, 1.0);
        assert!(!ready);
        assert_eq!(before_boundary.first_seen_ms, initial.first_seen_ms);
        assert_eq!(before_boundary.initial_spread, initial.initial_spread);

        let (reset, ready) =
            advance_entry_confirmation(Some(before_boundary), 1_500, 1.1, 1_200, 1_205, 1.0);
        assert!(!ready);
        assert_eq!(reset.first_seen_ms, 1_500);
        assert_eq!(reset.initial_spread, 1.1);

        let (middle, _) = advance_entry_confirmation(Some(reset), 1_750, 1.0, 1_300, 1_305, 1.0);
        let (_, ready) = advance_entry_confirmation(Some(middle), 1_999, 1.0, 1_700, 1_705, 1.0);
        assert!(!ready);
        let (_, ready) = advance_entry_confirmation(Some(middle), 2_000, 1.0, 1_700, 1_705, 1.0);
        assert!(ready);
    }

    #[test]
    fn signals_wait_for_two_fresh_execution_books() {
        let ctx = EngineContext::default();
        let now = 10_000;
        assert!(!execution_books_are_fresh(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            now,
        ));

        ctx.l2_books
            .insert("binance:TESTUSDT".into(), book(now - 750));
        ctx.l2_books
            .insert("kucoin:TESTUSDT".into(), book(now + 1));
        assert!(!execution_books_are_fresh(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            now,
        ));

        ctx.l2_books
            .insert("binance:TESTUSDT".into(), book(now - 399));
        ctx.l2_books
            .insert("kucoin:TESTUSDT".into(), book(now));
        assert!(execution_books_are_fresh(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            now,
        ));

        ctx.l2_books
            .insert("binance:TESTUSDT".into(), book(now - 401));
        assert!(!execution_books_are_fresh(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            now,
        ));

        ctx.l2_books
            .insert("kucoin:TESTUSDT".into(), book(now + 1_001));
        assert!(!execution_books_are_fresh(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            now,
        ));

        ctx.l2_books
            .insert("binance:TESTUSDT".into(), book(now));
        ctx.l2_books
            .insert("kucoin:TESTUSDT".into(), book(now));
        assert!(execution_books_are_fresh(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            now,
        ));

        ctx.l2_books
            .insert("binance:TESTUSDT".into(), book(now - 751));
        assert!(!execution_books_are_fresh(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            now,
        ));
    }

    #[test]
    fn pending_reports_both_original_reads_and_the_first_rejection() {
        let valid = L2Snapshot { received_ms: 10_001, kucoin_pro: true, ..book(9_330) };
        let stale = book(9_249);
        let late = L2Snapshot { received_ms: 9_249, ..book(9_999) };
        let invalid = L2Snapshot { bids: vec![], ..book(9_800) };
        for (a, b, reason, expected_a, expected_b, skew) in [
            (None, Some(&late), "missing_a", None, Some((1, 751, false)), None),
            (Some(&valid), None, "missing_b", Some((670, -1, true)), None, None),
            (Some(&stale), Some(&late), "exchange_age_a",
             Some((751, 751, false)), Some((1, 751, false)), Some(0)),
            (Some(&valid), Some(&late), "receipt_age_b",
             Some((670, -1, true)), Some((1, 751, false)), Some(752)),
            (Some(&invalid), Some(&valid), "invalid_a",
             Some((200, 200, false)), Some((670, -1, true)), Some(201)),
        ] {
            let mut reads = String::new();
            let read = |key: &str| {
                reads.push_str(key);
                if key == "a" { a } else { b }
            };
            let check = execution_books_check_from(read, "a", "b", 10_000);
            assert_eq!(reads, "ab");
            assert_eq!(check, ExecutionBooksCheck {
                at_ms: 10_000, reason: Some(reason),
                a: expected_a, b: expected_b, receipt_skew_ms: skew,
            });
        }
    }

    #[test]
    fn pending_clears_the_sample_if_a_retry_read_is_missing() {
        for (missing_at, expected_reads, reason, a, b) in [
            (3, "aba", "missing_a", None, Some((99, 99, false))),
            (4, "abab", "missing_b", Some((100, 100, false)), None),
            (5, "ababa", "missing_a", None, Some((98, 98, false))),
        ] {
            let mut reads = String::new();
            let read = |key: &str| {
                reads.push_str(key);
                if reads.len() == missing_at { return None; }
                Some(Box::new(book([9_400, 9_901, 9_900, 9_902][reads.len() - 1])))
            };
            let checked = execution_books_check_from(read, "a", "b", 10_000);
            assert_eq!(reads, expected_reads);
            assert_eq!(checked, ExecutionBooksCheck {
                at_ms: 10_000, reason: Some(reason), a, b, receipt_skew_ms: None,
            });
        }
    }

    #[test]
    fn skew_check_reads_again_only_when_the_first_book_changed() {
        for (skew, expected, reads) in [(400, None, 2), (401, Some("skew"), 3)] {
            let mut calls = 0;
            let read = |key: &str| {
                calls += 1;
                let received_ms = if key == "a" { 10_000 - skew } else { 10_000 };
                Some(Box::new(L2Snapshot { received_ms, ..book(9_900) }))
            };
            let check = execution_books_check_from(read, "a", "b", 10_000);
            assert_eq!(check.reason, expected);
            assert_eq!(check.receipt_skew_ms, Some(skew as u64));
            assert_eq!(calls, reads);
        }
    }

    #[test]
    fn skew_retry_rechecks_both_books_and_rejects_a_second_change() {
        let pro = |ms, seq| L2Snapshot {
            kucoin_pro: true,
            kucoin_pro_sequence: seq,
            ..book(ms)
        };
        for (retry_ms, last_seq, expected) in [
            (9_900, 2, None),              // Both venues advanced after the first read.
            (9_900, 3, Some("changed_a")), // A changed again within the same millisecond.
            (9_501, 2, Some("skew")),      // Only the old B would pass the 400 ms limit.
        ] {
            let mut samples = [
                ("a", pro(9_400, 1)),
                ("b", book(9_901)),
                ("a", pro(retry_ms, 2)),
                ("b", book(9_902)),
                ("a", pro(retry_ms, last_seq)),
            ].into_iter();
            let read = |key: &str| {
                let (expected_key, snapshot) = samples.next().unwrap();
                assert_eq!(key, expected_key);
                Some(Box::new(snapshot))
            };
            let check = execution_books_check_from(read, "a", "b", 10_000);
            assert_eq!(check.reason, expected);
            assert_eq!(check.a, Some((10_000 - retry_ms, 10_000 - retry_ms, true)));
            assert_eq!(check.b, Some((98, 98, false)));
            assert_eq!(check.receipt_skew_ms, Some(retry_ms.abs_diff(9_902)));
            assert_eq!(samples.len(), usize::from(retry_ms == 9_501));
        }
    }

    #[test]
    fn only_a_current_pro_book_can_authorize_kucoin_entry_on_either_side() {
        let ctx = EngineContext::default();
        let now = 10_000;
        let (a, b) = ("binance:ORIGINUSDT", "kucoin:ORIGINUSDT");
        ctx.l2_books.insert(a.into(), book(now - 200));
        let mut pro = book(now - 200);
        pro.kucoin_pro = true;
        pro.kucoin_pro_sequence = 1;
        ctx.l2_books.insert(b.into(), pro);
        assert!(entry_books(&ctx, a, b, true, 1.0, now).is_some());
        assert!(entry_books(&ctx, b, a, false, 1.0, now).is_some());
        // A new REST snapshot can arrive after preflight but before pricing.
        crate::state::store_newer_book(&ctx.l2_books, b.into(), book(now - 100));
        assert!(execution_books_are_fresh(&ctx, a, b, now));
        assert!(priced_books(&ctx, a, b, true, 1.0, now, None).is_none());
        assert!(priced_books(&ctx, b, a, false, 1.0, now, None).is_none());
    }

    #[test]
    fn concurrent_repricing_discards_both_legs_and_their_confirmation_times() {
        let ctx = EngineContext::default();
        let books = &ctx.l2_books;
        let (a, b) = ("binance:TEST", "kucoin:TEST");
        let venue = |time, bid: f64, pro| L2Snapshot {
            kucoin_pro: pro,
            kucoin_pro_sequence: if pro { time } else { 0 },
            bids: vec![(bid, 1.0)],
            asks: vec![(bid + 1.0, 1.0)],
            ..book(time)
        };
        books.insert(a.into(), venue(9_900, 102.0, false));
        books.insert(b.into(), venue(9_900, 104.0, true));
        let mut reads_b = 0;
        let read = |key: &str| {
            if key == b {
                reads_b += 1;
                if reads_b == 1 {
                    // A falls before B. The tempting 102 / 101 never coexisted.
                    assert!(crate::state::store_newer_book(books, a.into(), venue(9_901, 99.0, false)));
                    assert!(crate::state::store_newer_book(books, b.into(), venue(9_902, 100.0, true)));
                } else {
                    assert!(crate::state::store_newer_book(books, b.into(), venue(9_903, 101.0, true)));
                }
            }
            books.get(key)
        };
        let PricedPair {
            prices: (quotes, sell, buy, oldest), received_ms, exit_depth: exits,
        } = priced_pair_from(
            read, [a, b], true, 1.0, 10_000, Some(30.0), super::super::book::exit_depth,
        ).unwrap();
        let levels = serde_json::to_value(exits).unwrap();
        assert_eq!(levels[0]["best_price"], 100.0);
        assert_eq!(levels[1]["best_price"], 101.0);
        assert_eq!(oldest, 9_901);
        assert_eq!(received_ms, [9_901, 9_903]);
        assert_eq!(reads_b, 2);
        assert_eq!((sell, buy), (9_901, 9_903));
        assert_eq!((quotes.entry_a.vwap, quotes.entry_b.vwap), (99.0, 102.0));
        assert_eq!((quotes.exit_a.unwrap().vwap, quotes.exit_b.unwrap().vwap), (100.0, 101.0));
    }

    #[test]
    fn same_millisecond_pro_updates_force_one_retry_then_reject() {
        let (a, b) = ("kucoin:TEST", "binance:TEST");
        let pro = |seq: i64| L2Snapshot {
            kucoin_pro: true,
            kucoin_pro_sequence: seq,
            asks: vec![(100.0 + seq as f64, 1.0)],
            ..book(9_900)
        };
        for changes in [1, 2] {
            let ctx = EngineContext::default();
            let books = &ctx.l2_books;
            books.insert(a.into(), pro(1));
            books.insert(b.into(), book(9_950));
            let mut reads_b = 0;
            let read = |key: &str| {
                if key == b {
                    reads_b += 1;
                    if reads_b <= changes {
                        assert!(crate::state::store_newer_book(books, a.into(), pro(1 + reads_b)));
                    }
                }
                books.get(key)
            };
            let result = priced_books_from(read, a, b, false, 1.0, 10_000, None);
            assert_eq!(reads_b, 2);
            if changes == 1 {
                let (quotes, sell, buy, _) = result.unwrap();
                assert_eq!((sell, buy), (9_950, 9_900));
                assert_eq!(quotes.entry_a.vwap, 102.0);
            } else {
                assert!(result.is_none());
            }
        }
    }

    #[test]
    fn repricing_rechecks_pro_source_and_reserve_even_for_a_fillable_lot() {
        let (a, b) = ("kucoin:TEST", "binance:TEST");
        for pro in [false, true] {
            let ctx = EngineContext::default();
            let books = &ctx.l2_books;
            books.insert(a.into(), L2Snapshot {
                kucoin_pro: true,
                kucoin_pro_sequence: 1,
                ..book(9_900)
            });
            books.insert(b.into(), book(9_900));
            let read = |key: &str| {
                if key == b {
                    let updated = L2Snapshot {
                        kucoin_pro: pro,
                        kucoin_pro_sequence: if pro { 2 } else { 0 },
                        asks: vec![(101.0, if pro { 0.2 } else { 1.0 })],
                        ..book(9_901)
                    };
                    assert!(crate::state::store_newer_book(books, a.into(), updated));
                }
                books.get(key)
            };
            assert!(priced_books_from(read, a, b, false, 0.1, 10_000, Some(30.0)).is_none());
        }
    }

    #[test]
    fn executable_spread_uses_full_depth_instead_of_top_quotes() {
        let ctx = EngineContext::default();
        let now = 10_000;
        ctx.l2_books.insert(
            "binance:TESTUSDT".into(),
            L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                bids: vec![(110.0, 0.02), (99.0, 1.0)],
                asks: vec![(111.0, 1.0)],
                updated_ms: now,
                received_ms: now,
                ..Default::default()
            },
        );
        ctx.l2_books.insert(
            "kucoin:TESTUSDT".into(),
            L2Snapshot {
                kucoin_pro: true,
                kucoin_pro_sequence: 1,
                bids: vec![(98.0, 1.0)],
                asks: vec![(100.0, 0.02), (101.0, 1.0)],
                updated_ms: now,
                received_ms: now,
                ..Default::default()
            },
        );

        let books = entry_books(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            true,
            1.0,
            now,
        )
        .unwrap();
        let (sell_a, buy_b) = (books.entry_a.vwap, books.entry_b.vwap);
        let spread = books.spread_at(sell_a, buy_b);
        assert!(sell_a < buy_b);
        assert!(spread < 0.0, "full-depth spread must reject fake L1 edge");
        assert!(entry_books(
            &ctx,
            "binance:TESTUSDT",
            "kucoin:TESTUSDT",
            true,
            2.0,
            now,
        )
        .is_none());
    }

    #[test]
    fn reserve_is_priced_separately_on_each_opening_side() {
        let ctx = EngineContext::default();
        for (key, bids, asks) in [
            ("low", vec![(0.008160, 730.0)], vec![(0.008161, 5000.0)]),
            ("high", vec![(0.008267, 3660.0)], vec![(0.008268, 730.0)]),
        ] {
            ctx.l2_books.insert(key.into(), L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                bids, asks, updated_ms: 10_000, received_ms: 10_000,
                ..Default::default()
            });
        }
        for (a, b, short_a) in [("low", "high", false), ("high", "low", true)] {
            // 3660 coins cover 30 USDT on the high venue, but not on the low one.
            let price = |usd| priced_books(&ctx, a, b, short_a, 730.0, 10_000, usd);
            assert!(price(Some(30.0)).is_some());
            ctx.l2_books.get_mut("high").unwrap().bids =
                vec![(0.008267, 730.0), (0.008266, 2899.0)];
            assert!(price(Some(30.0)).is_none());
            assert!(price(None).is_some());
            ctx.l2_books.get_mut("high").unwrap().bids = vec![(0.008267, 3660.0)];
            ctx.l2_books.get_mut("low").unwrap().asks =
                vec![(0.008161, 730.0), (0.010000, 2930.0)];
            assert!(price(Some(30.0)).is_none());
            ctx.l2_books.get_mut("low").unwrap().asks = vec![(0.008161, 5000.0)];
        }
    }

    #[test]
    fn thin_exit_tail_triggers_stop_even_when_average_is_safe() {
        let ctx = EngineContext::default();
        for (key, bids, asks) in [
            ("sell", vec![(101.20, 1.0)], vec![(101.21, 0.99), (102.20, 0.01)]),
            ("buy", vec![(99.99, 1.0)], vec![(100.0, 1.0)]),
        ] {
            ctx.l2_books.insert(key.into(), L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                bids, asks, updated_ms: 10_000, received_ms: 10_000,
                ..Default::default()
            });
        }
        let books = entry_books(&ctx, "sell", "buy", true, 1.0, 10_000).unwrap();
        let net = books.liquidation_at(101.20, 100.0, 0.0005, 0.0006).unwrap();
        assert!(net.average > -0.3);
        assert!(net.worst < -1.2);
        assert!(!super::super::scanner_common::hard_stop_entry_is_compatible(
            net.worst, 1.0, 0.05,
        ));
    }

    #[test]
    fn round_trip_l2_quote_exposes_immediate_hard_stop_conflict() {
        let ctx = EngineContext::default();
        let now = 10_000;
        ctx.l2_books.insert(
            "binance:TESTUSDT".into(),
            L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                bids: vec![(101.0, 2.0)],
                asks: vec![(101.2, 2.0)],
                updated_ms: now,
                received_ms: now,
                ..Default::default()
            },
        );
        ctx.l2_books.insert(
            "kucoin:TESTUSDT".into(),
            L2Snapshot {
                kucoin_pro: true,
                kucoin_pro_sequence: 1,
                bids: vec![(99.8, 2.0)],
                asks: vec![(100.0, 2.0)],
                updated_ms: now,
                received_ms: now,
                ..Default::default()
            },
        );
        let books = entry_books(
            &ctx, "binance:TESTUSDT", "kucoin:TESTUSDT", true, 1.0, now,
        ).unwrap();
        let immediate = books.liquidation_at(
            books.entry_a.vwap, books.entry_b.vwap, 0.0005, 0.0005,
        ).unwrap().worst;
        assert!(immediate < -0.4);
        assert!(!crate::engine::scanner_common::hard_stop_entry_is_compatible(
            immediate, 0.4, 0.05
        ));

        ctx.l2_books.insert(
            "binance:TESTUSDT".into(),
            L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                bids: vec![(101.0, 2.0)],
                asks: vec![(101.02, 2.0)],
                updated_ms: now,
                received_ms: now,
                ..Default::default()
            },
        );
        ctx.l2_books.insert(
            "kucoin:TESTUSDT".into(),
            L2Snapshot {
                kucoin_pro: true,
                kucoin_pro_sequence: 1,
                bids: vec![(99.98, 2.0)],
                asks: vec![(100.0, 2.0)],
                updated_ms: now,
                received_ms: now,
                ..Default::default()
            },
        );
        let books = entry_books(
            &ctx, "binance:TESTUSDT", "kucoin:TESTUSDT", true, 1.0, now,
        ).unwrap();
        let tight = books.liquidation_at(
            books.entry_a.vwap, books.entry_b.vwap, 0.0005, 0.0005,
        ).unwrap().worst;
        assert!(crate::engine::scanner_common::hard_stop_entry_is_compatible(
            tight, 0.4, 0.05
        ));
    }
}
