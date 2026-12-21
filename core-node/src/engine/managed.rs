//! Order ownership, bounded entries and independent position supervision.
mod commit_check;
mod exit_marks;
mod mark_fees;
mod status;

use super::{
    exchanges::{get_connector, traits::ExchangeConnector},
    journal::{aggregate, EntryReservation, Journal, JournalOrder, ManagedTrade, Plan},
    orders::{OrderObservation, OrderRequest, OrderState},
    real::ExchangeKeys,
    scanner::ConfirmedSignal,
    utils::{cached_taker_fee_for_window, fee_covers_window, now_ms},
};
use crate::state::{EngineContext, PriceMap};
use dashmap::{DashMap, DashSet};
use reqwest::Client;
use shared::{TechnicalSettings, TradeSignal, TradingSettings};
use std::sync::{
    atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    Arc, Mutex, OnceLock,
};

static ENTRY_BUSY: AtomicBool = AtomicBool::new(false);
static CANDIDATE_PREWARM: OnceLock<Mutex<CandidatePrewarm>> = OnceLock::new();
static BINANCE_DEPTH_PREWARM_INFLIGHT: OnceLock<DashSet<String>> = OnceLock::new();
static LAST_BINANCE_DEPTH_PREWARM: AtomicI64 = AtomicI64::new(0);
static BINANCE_DEPTH_REST_FALLBACK_SUCCESS: AtomicU64 = AtomicU64::new(0);
static BINANCE_DEPTH_REST_FALLBACK_FAILURE: AtomicU64 = AtomicU64::new(0);
static KUCOIN_DEPTH_PREWARM_INFLIGHT: OnceLock<DashSet<String>> = OnceLock::new();
static KUCOIN_DEPTH_PREWARM_RETRY_AFTER: OnceLock<DashMap<String, i64>> = OnceLock::new();
static LAST_KUCOIN_DEPTH_PREWARM: AtomicI64 = AtomicI64::new(0);
const FEE_TTL_MS: i64 = super::utils::FEE_TTL_MS;
const OPEN_ORDERS_CLEAR_TTL_MS: i64 = 5_000;
const CANDIDATE_PREWARM_INTERVAL_MS: i64 = 1_000;
// A single transient venue timeout should not make a short-lived pair
// untradeable for half a minute. Calls still share the one-per-second lane.
const CANDIDATE_PREWARM_RETRY_MS: i64 = 5_000;
// The Oracle route can leave Binance's multiplexed market stream seconds old.
// Keep the already-qualified candidate set executable through the independent
// REST lane while that stream recovers. At limit=5 each depth request costs two
// weight, so the five-per-second ceiling is 600 weight/minute; discovery and
// all other callers still share the central 2,200/minute hard stop. A 200 ms
// cadence can round-robin three stale candidates before the scanner's 750 ms
// freshness deadline instead of letting the first candidate monopolize a
// 500 ms lane.
const BINANCE_DEPTH_PREWARM_INTERVAL_MS: i64 = 200;
const KUCOIN_DEPTH_PREWARM_INTERVAL_MS: i64 = 1_000;
const KUCOIN_DEPTH_PREWARM_RETRY_MIN_MS: i64 = 5_000;
const KUCOIN_DEPTH_PREWARM_RETRY_MAX_MS: i64 = 30_000;
const NORMAL_EXIT_PAIR_COOLDOWN_MS: i64 = 60_000;
const RISK_EXIT_PAIR_COOLDOWN_MS: i64 = 30 * 60_000;
const ENTRY_WIDENING_EPSILON_PCT: f64 = 0.000001;
const ENTRY_POLL_WINDOW_MS: u64 = 2_000;
const ENTRY_POLL_INTERVAL_MS: u64 = 100;
const ENTRY_POLL_ROUNDS: u64 = ENTRY_POLL_WINDOW_MS / ENTRY_POLL_INTERVAL_MS;
/// The supervisor runs every 10 ms while a trade is active, but an exchange
/// order status does not change at that cadence. Without this bound every
/// non-terminal order issues a REST query 100 times per second, which can
/// exhaust venue rate limits (and the Binance weight budget) during a stuck
/// order.
const ORDER_RECONCILE_INTERVAL_MS: i64 = 250;
static LAST_ORDER_RECONCILE: OnceLock<DashMap<String, i64>> = OnceLock::new();
/// trade_id -> first ms at which a CLOSING trade could not be flattened.
/// A close order that the exchange rejects or cannot size keeps the ledger
/// exposure forever; surface it instead of looping silently.
static EXIT_STALL_SINCE: OnceLock<DashMap<i64, i64>> = OnceLock::new();
const EXIT_STALL_KILL_MS: i64 = 120_000;

pub fn binance_depth_rest_fallback_metrics() -> (u64, u64) {
    (
        BINANCE_DEPTH_REST_FALLBACK_SUCCESS.load(Ordering::Relaxed),
        BINANCE_DEPTH_REST_FALLBACK_FAILURE.load(Ordering::Relaxed),
    )
}

fn pair_cooldown_after_close(reason: &str) -> i64 {
    if matches!(
        reason,
        "TP" | "MANUAL_CLOSE" | "FUNDING_CAPTURE_COMPLETE" | "FUNDING_BOUNDARY"
    ) {
        NORMAL_EXIT_PAIR_COOLDOWN_MS
    } else {
        RISK_EXIT_PAIR_COOLDOWN_MS
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CloseEffect {
    Profit,
    Neutral,
    Failure,
}

// The trigger is a quote, not the result of the IOC and any residual market
// orders. Called only once the journal confirms both legs flat. Funding is
// settled independently and never credited in this risk estimate.
fn close_effect(reason: &str, net_after_fees: f64) -> CloseEffect {
    match reason {
        "TP" if net_after_fees.is_finite() && net_after_fees > 1e-8 => CloseEffect::Profit,
        "MANUAL_CLOSE" | "FUNDING_CAPTURE_COMPLETE" | "FUNDING_BOUNDARY" => CloseEffect::Neutral,
        "TP" | "HARD_STOP" | "TRAILING_STOP" | "PARTIAL_HEDGE" | "HEDGE_UNAVAILABLE" => {
            CloseEffect::Failure
        }
        _ if !net_after_fees.is_finite() || net_after_fees < 0.0 => CloseEffect::Failure,
        _ => CloseEffect::Neutral,
    }
}

fn flat_net_estimate(
    short_a: bool,
    orders: &[JournalOrder],
    fee_rate: impl Fn(&str) -> f64,
) -> f64 {
    let a = aggregate(orders, "A");
    let b = aggregate(orders, "B");
    let paid_or_reserved: f64 = orders
        .iter()
        .map(|o| o.observation.fee_with_reserve(fee_rate(&o.exchange)))
        .sum();
    let long_a = (a.exit_value - a.entry_value) + (b.entry_value - b.exit_value);
    (if short_a { -long_a } else { long_a }) - paid_or_reserved
}

fn reconciliation_reason(reason: Option<&str>) -> &str {
    reason.filter(|r| !r.is_empty()).unwrap_or("ORDER_OUTCOME_UNKNOWN")
}

fn close_delay(reason: &str, effect: CloseEffect) -> i64 {
    if effect == CloseEffect::Failure {
        RISK_EXIT_PAIR_COOLDOWN_MS
    } else {
        pair_cooldown_after_close(reason)
    }
}

/// A rollout must not make the just-stopped pair eligible again. Replay only
/// unexpired deadlines. Archived receipts count towards the same risk limits.
pub async fn restore_pair_cooldowns(j: &Journal, ctx: &EngineContext) -> anyhow::Result<()> {
    let now = now_ms();
    let since = now - RISK_EXIT_PAIR_COOLDOWN_MS;
    let closes = j.db.call(move |c| {
        let mut stmt = c.prepare(
            "SELECT pair, exit_time, COALESCE(close_reason,''),
                    CASE WHEN accounting_status='VERIFIED' THEN pnl END
             FROM trades WHERE status='CLOSED' AND exit_time>?",
        )?;
        let rows = stmt.query_map([since], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?, r.get::<_, Option<f64>>(3)?))
        })?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }).await?;
    for (pair, at, reason, pnl) in closes {
        let effect = close_effect(&reason, pnl.unwrap_or(f64::NAN));
        let until = at.saturating_add(close_delay(&reason, effect));
        if until > now {
            ctx.pair_cooldown
                .entry(pair)
                .and_modify(|v| *v = (*v).max(until))
                .or_insert(until);
        }
    }
    Ok(())
}

fn trailing_stop_reached(percent: f64, peak: f64, activation: f64, distance: f64) -> bool {
    distance > 0.0 && peak >= activation && percent <= (peak - distance).max(0.0)
}

struct ExitPercentages {
    net: f64,
    stop: f64,
}

fn exit_percentages(net_usdt: f64, entry_a: f64, entry_b: f64) -> ExitPercentages {
    // Keep TP, trailing, and marks on the original leg-A basis. A loss at
    // the configured limit on either opening notional must trigger the stop.
    let net = net_usdt / entry_a.max(1e-12) * 100.0;
    let other = net_usdt / entry_b.max(1e-12) * 100.0;
    ExitPercentages { net, stop: net.min(other) }
}

fn hard_stop_reached(stop_pct: Option<f64>, limit: f64) -> bool {
    limit > 0.0 && stop_pct.is_some_and(|pct| pct <= -limit)
}

fn entry_spread_is_widening(initial_pct: f64, confirmed_pct: f64) -> bool {
    confirmed_pct > initial_pct + ENTRY_WIDENING_EPSILON_PCT
}

fn entry_ioc_limit(quote: super::book::DepthQuote, buy: bool, movement_budget_pct: f64) -> f64 {
    quote.worst_price
        * (1.0
            + if buy {
                movement_budget_pct / 100.0
            } else {
                -movement_budget_pct / 100.0
            })
}

#[derive(Clone, Copy)]
struct EntrySizeRules {
    tolerance_pct: f64,
    min_notional: f64,
}

impl EntrySizeRules {
    // Keep the configured bounds across preparation and commit, but read
    // each venue's current filters once for all prices under consideration.
    fn permits(
        self,
        ctx: &EngineContext,
        s: &TradeSignal,
        profile: &TradingSettings,
        now: i64,
        prices: &[[f64; 2]],
    ) -> bool {
        let qty = s.target_qty_a;
        if qty != s.target_qty_b
            || prices.is_empty()
            || !prices.iter().all(|&[a, b]| {
                super::scanner_common::volumes_within_tolerance(
                    profile.trade_volume,
                    self.tolerance_pct,
                    qty * a,
                    qty * b,
                )
            })
        {
            return false;
        }
        [
            (&s.exchange_a, s.mult_a, s.tick_a),
            (&s.exchange_b, s.mult_b, s.tick_b),
        ]
        .into_iter()
        .enumerate()
        .all(|(leg, (exchange, step, tick))| {
            let key = super::utils::exchange_pair_key(exchange, &s.pair);
            ctx.specifications.get(&key).is_some_and(|spec| {
                prices.iter().all(|pair| {
                    qty * pair[leg] >= self.min_notional
                        && spec.permits(now, qty, pair[leg], step, tick)
                })
            })
        })
    }
}

/// Evaluate both the expected fill and the actual IOC price boundaries.
/// Funding pays for a VWAP unwind. The stop must also survive the last level.
fn entry_budget(
    profile: &TradingSettings,
    gross: f64,
    structural_spread: f64,
    break_even_pct: f64,
    funding: Option<super::scanner_common::FundingTerms>,
    liquidation: Option<super::scanner::Liquidation>,
    movement_per_leg: f64,
) -> Result<f64, &'static str> {
    use super::scanner_common as risk;
    if !break_even_pct.is_finite() || break_even_pct < 0.0 {
        return Err("rejected_fee_cache");
    }
    if profile.hard_stop_percent > 0.0 && !liquidation.is_some_and(|net| {
        risk::hard_stop_entry_is_compatible(
            net.worst_stop_pct, profile.hard_stop_percent, movement_per_leg,
        )
    }) {
        return Err("rejected_hard_stop_l2");
    }
    if let Some(terms) = funding {
        if !gross.is_finite()
            || gross.abs() > profile.max_entry_spread.min(risk::FUNDING_CAPTURE_MAX_BASIS_PCT)
        {
            return Err("rejected_funding_basis");
        }
        liquidation.and_then(|net| terms.budget(net.average))
            .ok_or("rejected_funding_liquidation_budget")
    } else {
        risk::entry_execution_budget(
            gross, profile.min_entry_spread, profile.max_entry_spread,
            structural_spread, profile.min_structural_deviation, break_even_pct,
        ).ok_or("rejected_entry_budget")
    }
}

struct BusyGuard;
impl Drop for BusyGuard {
    fn drop(&mut self) {
        ENTRY_BUSY.store(false, Ordering::Release);
    }
}
pub(super) struct TradeGuard {
    ctx: Arc<EngineContext>,
    id: i64,
}
impl TradeGuard {
    fn finish_entry(self) {
        let wake = Arc::clone(&self.ctx.supervisor_wake);
        drop(self);
        // The supervisor can now claim the trade. A permit survives the gap
        // between its last journal snapshot and the start of its wait.
        wake.notify_one();
    }
}
impl Drop for TradeGuard {
    fn drop(&mut self) {
        self.ctx.closing_in_flight.remove(&self.id);
    }
}
pub(super) fn claim(ctx: &Arc<EngineContext>, id: i64) -> Option<TradeGuard> {
    match ctx.closing_in_flight.entry(id) {
        dashmap::mapref::entry::Entry::Vacant(v) => {
            v.insert(true);
            Some(TradeGuard {
                ctx: ctx.clone(),
                id,
            })
        }
        _ => None,
    }
}

fn record_entry_decision(ctx: &EngineContext, decision: &'static str) {
    *ctx.entry_decisions.entry(decision.to_string()).or_insert(0) += 1;
}

pub async fn kill(ctx: &EngineContext, j: &Journal, reason: String) {
    ctx.is_killed.store(true, Ordering::Release);
    tracing::error!("[managed] NEW ENTRIES HALTED: {}", reason);
    let persisted_reason = reason.clone();
    let _ = j.alert("execution_integrity".into(), reason).await;
    if let Some(db) = &ctx.profiles_db {
        if let Err(e)=db.call(move |c|{
            c.execute("INSERT INTO server_cache(key,value,expires_at) VALUES('kill_switch_active','1',0) ON CONFLICT(key) DO UPDATE SET value='1'",[])?;
            // Keep the cause next to the flag: an operator resuming hours later
            // must not have to reconstruct it from the journal.
            c.execute("INSERT INTO server_cache(key,value,expires_at) VALUES('kill_switch_reason',?,0) ON CONFLICT(key) DO UPDATE SET value=excluded.value",[&persisted_reason])?;
            Ok(())
        }).await {tracing::error!("Cannot persist kill switch: {}",e);}
    }
}

#[derive(Debug, PartialEq, Eq)]
enum EntryTickerError {
    Stale,
    Volume,
    ExpiredVolume,
}

fn check_entry_tickers(
    prices: &PriceMap,
    signal: &TradeSignal,
    profile: &TradingSettings,
    now: i64,
) -> Result<(), EntryTickerError> {
    let minimum = profile.min_volume_millions * 1_000_000.0;
    if !minimum.is_finite() || minimum < 0.0 {
        return Err(EntryTickerError::Volume);
    }
    for exchange in [&signal.exchange_a, &signal.exchange_b] {
        // REST can replace turnover between discovery and commit. The WS
        // timestamp describes price only. Read both from the same ticker.
        let (updated, volume, volume_ms) = prices
            .get(exchange)
            .and_then(|venue| {
                venue.get(&signal.pair).map(|d| (d.last_updated, d.vol, d.volume_updated_ms))
            })
            .ok_or(EntryTickerError::Stale)?;
        if !super::utils::local_timestamp_is_fresh(
            now, (updated as i64).saturating_mul(1_000), 1_999,
        ) {
            return Err(EntryTickerError::Stale);
        }
        if !volume.is_finite() || volume <= 0.0 || volume < minimum {
            return Err(EntryTickerError::Volume);
        }
        if !crate::state::turnover_is_fresh(exchange, now, volume_ms) {
            return Err(EntryTickerError::ExpiredVolume);
        }
    }
    Ok(())
}

/// Refresh the rate before a new trade could outlive it. Leave ten seconds
/// beyond a normal hold for closing the pair. Long or unlimited holds cannot
/// be covered by an hourly cache, so start them in the first half of the TTL.
/// Never extend validity or substitute a stale fee for an open position.
fn entry_fee_coverage_ms(max_holding_ms: i64) -> i64 {
    if max_holding_ms > 0 {
        max_holding_ms.saturating_add(10_000).min(FEE_TTL_MS / 2)
    } else {
        FEE_TTL_MS / 2
    }
}

/// Only an account quote covering this profile's entry can rule out
/// a cheaper fee during private EMA discovery.
pub(crate) fn cached_entry_fee(
    venue: &str,
    pair: &str,
    ctx: &EngineContext,
    now: i64,
    holding: i64,
) -> Option<f64> {
    cached_taker_fee_for_window(venue, pair, ctx, now, entry_fee_coverage_ms(holding))
}

// Scheduling and fetching must cover the same retry deadline. Admission
// keeps using the original fee window, including during a refresh.
fn preflight_fee_coverage_ms(entry_ms: i64, now: i64, retry_at: i64) -> i64 {
    let wait = retry_at.saturating_sub(now).clamp(0, CANDIDATE_PREWARM_RETRY_MS);
    entry_ms.saturating_add(wait)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CandidateTask {
    Full,
    ProbeFees,
    ProbeEmaFees,
    RenewFees,
}

impl CandidateTask {
    fn fee_coverage(self, holding: i64, now: i64, retry_at: i64) -> i64 {
        match self {
            Self::ProbeFees => 0,
            Self::Full | Self::RenewFees | Self::ProbeEmaFees => {
                preflight_fee_coverage_ms(entry_fee_coverage_ms(holding), now, retry_at)
            }
        }
    }

    fn fee_metric(self) -> Option<&'static str> {
        match self {
            Self::Full => None,
            Self::ProbeFees => Some("funding_fee_probes_total"),
            Self::ProbeEmaFees => Some("ema_fee_probes_total"),
            Self::RenewFees => Some("candidate_fee_renewals_total"),
        }
    }

    fn fees_only(self) -> bool {
        self != Self::Full
    }
}

// A renewal needs one still-admissible rate near expiry. Missing or
// already expired rates require normal full preparation.
fn fee_renewal_due(ctx: &EngineContext, venues: [&str; 2], pair: &str, holding: i64, now: i64) -> bool {
    let coverage = entry_fee_coverage_ms(holding);
    let through_retry = CandidateTask::RenewFees.fee_coverage(
        holding, now, now.saturating_add(CANDIDATE_PREWARM_RETRY_MS),
    );
    venues.into_iter().any(|exchange| {
        let key = super::utils::exchange_pair_key(exchange, pair);
        ctx.fee_updated_ms.get(&key).is_some_and(|stamp| {
            fee_covers_window(*stamp, now, coverage) && !fee_covers_window(*stamp, now, through_retry)
        })
    })
}

async fn actual_taker_fee(
    connector: &dyn ExchangeConnector,
    exchange: &str,
    pair: &str,
    http: &Client,
    keys: &ExchangeKeys,
    ctx: &EngineContext,
    required_ms: i64,
) -> Result<f64, String> {
    let now = now_ms();
    if let Some(value) = cached_taker_fee_for_window(exchange, pair, ctx, now, required_ms) {
        return Ok(value);
    }
    let cache_key = super::utils::exchange_pair_key(exchange, pair);
    let value = connector.fetch_taker_fee(http, keys, pair).await?;
    if !value.is_finite() || !(0.0..=0.01).contains(&value) {
        return Err(format!("Invalid {exchange}:{pair} taker fee"));
    }
    ctx.fee_rates.insert(cache_key.clone(), value);
    // Transport time must not extend coverage past the requested window.
    ctx.fee_updated_ms.insert(cache_key, now);
    Ok(value)
}

fn leverage_cache_key(exchange: &str, pair: &str, leverage: f64) -> String {
    format!("{exchange}:{pair}:{leverage}")
}

async fn ensure_leverage_cached(
    connector: &dyn ExchangeConnector,
    exchange: &str,
    pair: &str,
    leverage: f64,
    http: &Client,
    keys: &ExchangeKeys,
    ctx: &EngineContext,
) -> Result<(), String> {
    let key = leverage_cache_key(exchange, pair, leverage);
    if ctx.leverage_set.get(&key).is_some_and(|value| *value) {
        return Ok(());
    }
    connector.ensure_leverage(http, keys, pair, leverage).await?;
    ctx.leverage_set.insert(key, true);
    Ok(())
}

fn open_orders_cache_key(exchange: &str, pair: &str) -> String {
    super::utils::exchange_pair_key(exchange, pair)
}

fn open_orders_are_clear(ctx: &EngineContext, exchange: &str, pair: &str, now: i64) -> bool {
    ctx.open_orders_clear_ms
        .get(&open_orders_cache_key(exchange, pair))
        .is_some_and(|stamp| open_order_check_current(*stamp, now))
}

fn open_order_check_current(requested: i64, now: i64) -> bool {
    requested > 0 && (0..=OPEN_ORDERS_CLEAR_TTL_MS).contains(&now.saturating_sub(requested))
}

async fn refresh_open_orders_clear(
    connector: &dyn ExchangeConnector,
    exchange: &str,
    pair: &str,
    http: &Client,
    keys: &ExchangeKeys,
    ctx: &EngineContext,
) -> Result<(), String> {
    let requested = now_ms();
    let result = connector.symbol_has_no_open_orders(http, keys, pair).await;
    record_open_order_check(ctx, exchange, pair, requested, now_ms(), result)
}

// One owner per pair. A slow reply cannot extend a clear verdict or leave
// an older verdict behind on error.
fn record_open_order_check(
    ctx: &EngineContext,
    exchange: &str,
    pair: &str,
    requested: i64,
    received: i64,
    result: Result<bool, String>,
) -> Result<(), String> {
    let key = open_orders_cache_key(exchange, pair);
    let error = match result {
        Ok(true) if open_order_check_current(requested, received) => {
            ctx.open_orders_clear_ms.insert(key, requested);
            return Ok(());
        }
        Ok(true) => format!("{exchange}:{pair} open order check expired"),
        Ok(false) => format!("{exchange}:{pair} has an open order"),
        Err(error) => error,
    };
    ctx.open_orders_clear_ms.remove(&key);
    Err(error)
}

fn candidate_is_prepared(
    exchange_a: &str,
    exchange_b: &str,
    pair: &str,
    leverage: f64,
    fee_coverage_ms: i64,
    ctx: &EngineContext,
) -> bool {
    let now = now_ms();
    [exchange_a, exchange_b].iter().all(|exchange| {
        cached_taker_fee_for_window(exchange, pair, ctx, now, fee_coverage_ms).is_some()
            && ctx
                .leverage_set
                .get(&leverage_cache_key(exchange, pair, leverage))
                .is_some_and(|value| *value)
            && super::funding_guard::is_cached(ctx, exchange, pair)
            && open_orders_are_clear(ctx, exchange, pair, now)
    })
}

/// The scanner reads the same local prerequisites as the order path.
/// A positive result is only current at this read. Recheck before reservation.
pub(super) fn entry_prepared(
    ctx: &EngineContext,
    signal: &TradeSignal,
    profile: &TradingSettings,
) -> bool {
    candidate_is_prepared(
        &signal.exchange_a,
        &signal.exchange_b,
        &signal.pair,
        profile.leverage as f64,
        entry_fee_coverage_ms(profile.max_holding_time_ms),
        ctx,
    )
}

fn cached_pair_is_flat(ctx: &EngineContext, exchange: &str, pair: &str) -> bool {
    let flat = |positions: &[super::exchanges::traits::PositionInfo]| {
        positions.iter().all(|position| {
            !super::utils::symbols_match(&position.symbol, pair) || position.size.abs() <= 1e-12
        })
    };
    let Some(requested) = ctx.positions_updated_ms.get(exchange).map(|t| *t) else {
        return false;
    };
    if !ctx.positions.get(exchange).is_some_and(|p| flat(&p)) {
        return false;
    }
    // A monitor response which overlaps or follows this account read can
    // veto an entry. Only a strictly later account request supersedes it.
    // The monitor can never replace a missing or non-flat account snapshot.
    !ctx.managed_positions.get(exchange).is_some_and(|p| {
        p.received_ms.max(p.requested_ms) >= requested && !flat(&p.positions)
    })
}

fn entry_margin(notional: f64, leverage: f64, multiplier: f64) -> f64 {
    notional / leverage * multiplier.max(1.0) + notional * 0.002
}

fn order_ws_ready(exchange: &str) -> bool {
    match exchange {
        "binance" => super::exchanges::ws_trader::order_lane_ready(),
        "kucoin" => super::exchanges::ws_kucoin_order::is_ready(),
        _ => false,
    }
}

/// Only the engine loop schedules depth work. A diagnostic fetch can use
/// the idle lane, but must leave room for a new trading candidate even
/// while a slow public request is still pending.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DepthPurpose {
    Candidate,
    // Discounted EMA preparation, before the full price budget is available.
    NearEntry,
    Diagnostic,
}

impl DepthPurpose {
    fn has_capacity(self, in_flight: usize) -> bool {
        match self {
            Self::Candidate | Self::NearEntry => in_flight < 2,
            Self::Diagnostic => in_flight == 0,
        }
    }
}

struct DepthReservation<'a> {
    last: &'a AtomicI64,
    previous: i64,
    scheduled: i64,
}

impl<'a> DepthReservation<'a> {
    fn reserve(
        last: &'a AtomicI64,
        previous: i64,
        scheduled: i64,
        inflight: &DashSet<String>,
        pair: &str,
    ) -> Option<Self> {
        // Claim the pair first. Losing to its current owner costs no interval.
        if !inflight.insert(pair.to_owned()) {
            return None;
        }
        if last.compare_exchange(previous, scheduled, Ordering::AcqRel, Ordering::Acquire).is_err() {
            inflight.remove(pair);
            return None;
        }
        Some(Self { last, previous, scheduled })
    }

    // Consume the reservation before I/O. Even a failed request costs its
    // interval. A late cancellation cannot roll back a newer reservation.
    fn start_if_needed(self, needed: bool) -> bool {
        if !needed {
            // The previous interval had already elapsed when we reserved it,
            // even if that earlier task has since cancelled too.
            let _ = self.last.compare_exchange(
                self.scheduled, self.previous, Ordering::AcqRel, Ordering::Acquire,
            );
        }
        needed
    }
}

// A liquid peer can keep waking discovery while Binance returns the
// same old book through both request transports. Only delay speculative
// repeats. Full EMA budgets and time-sensitive funding skip this delay.
const BINANCE_STALE_RETRY: std::time::Duration = std::time::Duration::from_millis(600);

struct StaleBinanceRefresh {
    pair: String,
    purpose: DepthPurpose,
    ticker_ms: Option<i64>,
    book_ms: Option<i64>,
    failed_at: std::time::Instant,
}

// Entries expire after three shared request intervals. No map guards,
// network work or awaits are held while accessing the short list.
static STALE_BINANCE_REFRESHES: Mutex<Vec<StaleBinanceRefresh>> = Mutex::new(Vec::new());

fn defer_same_binance_refresh(
    recent: &mut Vec<StaleBinanceRefresh>,
    pair: &str,
    purpose: DepthPurpose,
    ticker_ms: Option<i64>,
    book_ms: Option<i64>,
    now: std::time::Instant,
) -> bool {
    recent.retain(|r| {
        now.saturating_duration_since(r.failed_at) < BINANCE_STALE_RETRY
            && (r.pair != pair || (r.ticker_ms == ticker_ms && r.book_ms == book_ms))
    });
    // A diagnostic failure must never postpone a subsequent trading refresh.
    recent.iter().any(|r| r.pair == pair && match purpose {
        DepthPurpose::Candidate => false,
        DepthPurpose::NearEntry => r.purpose == DepthPurpose::NearEntry,
        DepthPurpose::Diagnostic => true,
    })
}

fn record_stale_binance_refresh(purpose: DepthPurpose, rest: &str, websocket: &str) -> bool {
    purpose != DepthPurpose::Candidate
        && [rest, websocket].iter().all(|cause| {
            binance_depth_failure_reason(cause).1.is_some_and(|ms| ms > 750)
        })
}

fn execution_depth_needs_prewarm(updated_ms: Option<i64>, now: i64) -> bool {
    !updated_ms.is_some_and(|updated| {
        super::utils::local_timestamp_is_fresh(now, updated, 500)
    })
}

fn kucoin_depth_needs_prewarm(ctx: &EngineContext, key: &str, now: i64) -> bool {
    let Some(book) = ctx.l2_books.get(key) else { return true; };
    // A withdrawn Pro book keeps its exchange clock to reject older replies.
    if book.received_ms == 0 {
        return true;
    }
    // REST is useful while waiting for the first Pro update, but it cannot
    // authorize entry. Do not race a usable Pro snapshot with a depth20 GET.
    if book.kucoin_pro
        && super::utils::local_timestamp_is_fresh(now, book.oldest_source_ms(), 750)
        && super::utils::local_timestamp_is_fresh(now, book.received_ms, 750)
    {
        return false;
    }
    execution_depth_needs_prewarm(Some(book.oldest_source_ms()), now)
}

// Fixed labels only. Never expose a network error or URL as a metric key.
fn binance_depth_failure_reason(error: &str) -> (&'static str, Option<u64>) {
    if let Some(age_ms) = error
        .strip_prefix("Stale Binance depth snapshot: ")
        .and_then(|s| s.strip_suffix("ms"))
        .and_then(|s| s.parse::<i64>().ok())
    {
        return if age_ms < 0 { ("future", None) } else { ("stale", Some(age_ms as u64)) };
    }
    let reason = if [
        "Binance IP banned", "Binance weight ", "Binance 429 ", "Binance 418 ",
        "Binance public WS depth returned status Some(429):",
        "Binance public WS depth returned status Some(418):",
    ]
        .iter().any(|prefix| error.starts_with(*prefix))
    {
        "limited"
    } else if error.starts_with("Binance public depth request failed")
        || error.starts_with("Binance public WS depth request failed")
    {
        "transport"
    } else if error.starts_with("Binance public depth returned HTTP")
        || error.starts_with("Binance public WS depth returned status")
    {
        "status"
    } else {
        "other"
    };
    (reason, None)
}

fn kucoin_stale_depth_age_ms(error: &str) -> Option<u64> {
    error
        .strip_prefix("Stale KuCoin public depth snapshot: ")?
        .strip_suffix("ms")?
        .parse()
        .ok()
}

fn kucoin_depth_prewarm_retry_ms(stale_age_ms: Option<u64>) -> i64 {
    stale_age_ms
        .and_then(|age_ms| i64::try_from(age_ms).ok())
        .unwrap_or(KUCOIN_DEPTH_PREWARM_RETRY_MIN_MS)
        .clamp(
            KUCOIN_DEPTH_PREWARM_RETRY_MIN_MS,
            KUCOIN_DEPTH_PREWARM_RETRY_MAX_MS,
        )
}

/// Fill a stale candidate book through Binance REST while the streaming route
/// is catching up. This is bounded globally and never authorizes an entry: the
/// scanner and final preflight still require a <=750 ms full-quantity quote.
pub fn prewarm_binance_execution_book(
    pair: &str,
    purpose: DepthPurpose,
    prices: PriceMap,
    signal: crate::state::UpdateSignal,
    http: Client,
    ctx: Arc<EngineContext>,
) -> bool {
    let key = format!("binance:{pair}");
    let now = now_ms();
    let updated_ms = ctx.l2_books.get(&key).map(|book| book.oldest_source_ms());
    if !execution_depth_needs_prewarm(updated_ms, now) {
        return false;
    }
    let inflight = BINANCE_DEPTH_PREWARM_INFLIGHT.get_or_init(DashSet::new);
    if inflight.contains(pair) || !purpose.has_capacity(inflight.len()) {
        return false;
    }
    let previous = LAST_BINANCE_DEPTH_PREWARM.load(Ordering::Acquire);
    if now - previous < BINANCE_DEPTH_PREWARM_INTERVAL_MS {
        return false;
    }
    if purpose != DepthPurpose::Candidate {
        let ticker_ms = crate::collector::binance::ticker_source_ms(pair);
        let deferred = STALE_BINANCE_REFRESHES.lock().is_ok_and(|mut recent| {
            defer_same_binance_refresh(
                &mut recent, pair, purpose, ticker_ms, updated_ms, std::time::Instant::now(),
            )
        });
        if deferred {
            // Count observations, not requests. Leave the global slot free
            // so the caller can immediately consider the next symbol.
            *ctx.scanner_status.entry("binance_depth_deferred_observations_total".into())
                .or_insert(0) += 1;
            return false;
        }
    }
    let Some(reservation) = DepthReservation::reserve(
        &LAST_BINANCE_DEPTH_PREWARM, previous, now, inflight, pair,
    ) else {
        return false;
    };
    let metric = match purpose {
        DepthPurpose::Candidate | DepthPurpose::NearEntry => "binance_depth_candidate_scheduled_total",
        DepthPurpose::Diagnostic => "binance_depth_diagnostic_scheduled_total",
    };
    *ctx.scanner_status.entry(metric.into()).or_insert(0) += 1;
    let pair = pair.to_string();
    tokio::spawn(async move {
        // WS may have caught up after scheduling. Drop the book guard
        // before any network operation or concurrent publication.
        let updated_ms = ctx.l2_books.get(&key).map(|book| book.oldest_source_ms());
        if !reservation.start_if_needed(execution_depth_needs_prewarm(updated_ms, now_ms())) {
            inflight.remove(&pair);
            *ctx.scanner_status.entry("binance_depth_skipped_fresh_total".into()).or_insert(0) += 1;
            return;
        }
        let ticker_ms = crate::collector::binance::ticker_source_ms(&pair);
        let started = std::time::Instant::now();
        let result = super::exchanges::binance::fetch_public_depth_snapshot_resilient(&http, &pair).await;
        ctx.scanner_status.insert(
            "binance_depth_last_latency_ms".into(),
            started.elapsed().as_millis() as u64,
        );
        match result {
            Ok((book, transport)) => {
                if transport
                    == super::exchanges::binance::PublicDepthTransport::RestFallback
                {
                    BINANCE_DEPTH_REST_FALLBACK_SUCCESS.fetch_add(1, Ordering::Relaxed);
                } else {
                    *ctx.scanner_status.entry("binance_depth_ws_recovered_total".into()).or_insert(0) += 1;
                }
                let key = if crate::collector::binance::publish_depth_book(&ctx.l2_books, &prices, &pair, book) {
                    signal.notify_one();
                    "binance_depth_published_total"
                } else {
                    "binance_depth_superseded_total"
                };
                *ctx.scanner_status.entry(key.into()).or_insert(0) += 1;
            }
            Err(error) => {
                BINANCE_DEPTH_REST_FALLBACK_FAILURE.fetch_add(1, Ordering::Relaxed);
                let key = match purpose {
                    DepthPurpose::Candidate | DepthPurpose::NearEntry => "binance_depth_candidate_failed_total",
                    DepthPurpose::Diagnostic => "binance_depth_diagnostic_failed_total",
                };
                *ctx.scanner_status.entry(key.into()).or_insert(0) += 1;
                if record_stale_binance_refresh(purpose, &error.rest, &error.websocket) {
                    let failed_at = std::time::Instant::now();
                    if let Ok(mut recent) = STALE_BINANCE_REFRESHES.lock() {
                        recent.retain(|r| r.pair != pair
                            && failed_at.saturating_duration_since(r.failed_at) < BINANCE_STALE_RETRY);
                        recent.push(StaleBinanceRefresh {
                            pair: pair.clone(), purpose, ticker_ms, book_ms: updated_ms, failed_at,
                        });
                    }
                    let key = if purpose == DepthPurpose::Diagnostic {
                        "binance_depth_diagnostic_double_stale_total"
                    } else {
                        "binance_depth_near_double_stale_total"
                    };
                    *ctx.scanner_status.entry(key.into()).or_insert(0) += 1;
                }
                for (lane, cause) in [("rest", &error.rest), ("ws", &error.websocket)] {
                    if lane == "ws" && cause.starts_with("WS depth fallback skipped:") {
                        *ctx.scanner_status.entry("binance_depth_ws_skipped_limit_total".into())
                            .or_insert(0) += 1;
                        continue;
                    }
                    let (reason, age) = binance_depth_failure_reason(cause);
                    let key = format!("binance_depth_{lane}_failure_{reason}_total");
                    *ctx.scanner_status.entry(key).or_insert(0) += 1;
                    if let Some(ms) = age {
                        ctx.scanner_status.insert(format!("binance_depth_{lane}_last_stale_ms"), ms);
                    }
                }
                tracing::debug!(
                    "[managed] Binance candidate depth prewarm failed for {}: {}",
                    pair,
                    error,
                );
            }
        }
        inflight.remove(&pair);
    });
    true
}

// KuCoin reports contracts. A refresh in flight must not publish
// quantities scaled with a superseded or unconfirmed multiplier.
fn kucoin_depth_grid_matches(ctx: &EngineContext, key: &str, multiplier: f64, now: i64) -> bool {
    super::specification::current_grid(ctx, key, now)
        .is_some_and(|(_, step, _)| step == multiplier)
}

/// Fill a stale KuCoin candidate book through the bounded public depth20
/// endpoint while the demand-driven 10 ms stream is receiving its first
/// snapshot. This never bypasses the scanner's 750 ms freshness gate.
pub fn prewarm_kucoin_execution_book(
    pair: &str,
    purpose: DepthPurpose,
    multiplier: f64,
    prices: PriceMap,
    signal: crate::state::UpdateSignal,
    http: Client,
    ctx: Arc<EngineContext>,
) -> bool {
    let key = format!("kucoin:{pair}");
    let now = now_ms();
    if !kucoin_depth_needs_prewarm(&ctx, &key, now)
        || !multiplier.is_finite()
        || multiplier <= 0.0
        || !kucoin_depth_grid_matches(&ctx, &key, multiplier, now)
    {
        return false;
    }
    // KuCoin stamps depth20 with the matching-engine update time. An idle
    // contract can therefore return the same correctly rejected stale book
    // on every request. Without a per-pair delay, the first retained route
    // monopolizes the global one-per-second lane and later routes never get a
    // chance to warm. A fresh Pro-stream update still reaches the scanner
    // immediately and remains mandatory in the final entry preflight.
    let retry_after = KUCOIN_DEPTH_PREWARM_RETRY_AFTER.get_or_init(DashMap::new);
    if let Some(deadline_ms) = retry_after.get(pair).map(|deadline| *deadline) {
        if now < deadline_ms {
            return false;
        }
        retry_after.remove(pair);
    }
    let inflight = KUCOIN_DEPTH_PREWARM_INFLIGHT.get_or_init(DashSet::new);
    if inflight.contains(pair) || !purpose.has_capacity(inflight.len()) {
        return false;
    }
    let previous = LAST_KUCOIN_DEPTH_PREWARM.load(Ordering::Acquire);
    if now - previous < KUCOIN_DEPTH_PREWARM_INTERVAL_MS {
        return false;
    }
    let Some(reservation) = DepthReservation::reserve(
        &LAST_KUCOIN_DEPTH_PREWARM, previous, now, inflight, pair,
    ) else {
        return false;
    };
    *ctx.scanner_status
        .entry("kucoin_depth_prewarm_scheduled".to_string())
        .or_insert(0) += 1;
    let pair = pair.to_string();
    tokio::spawn(async move {
        let started_ms = now_ms();
        if !reservation.start_if_needed(kucoin_depth_needs_prewarm(&ctx, &key, started_ms)) {
            inflight.remove(&pair);
            *ctx.scanner_status
                .entry("kucoin_depth_prewarm_skipped_fresh".to_string())
                .or_insert(0) += 1;
            return;
        }
        match super::exchanges::kucoin::fetch_public_depth_snapshot(&http, &pair, multiplier).await {
            Ok(book) => {
                *ctx.scanner_status
                    .entry("kucoin_depth_prewarm_success".to_string())
                    .or_insert(0) += 1;
                ctx.scanner_status.insert(
                    "kucoin_depth_prewarm_last_latency_ms".to_string(),
                    now_ms().saturating_sub(started_ms).max(0) as u64,
                );
                ctx.scanner_status.insert(
                    "kucoin_depth_prewarm_last_book_age_ms".to_string(),
                    now_ms().saturating_sub(book.oldest_source_ms()).max(0) as u64,
                );
                let confirmed = kucoin_depth_grid_matches(&ctx, &key, multiplier, now_ms());
                let published = confirmed && crate::collector::kucoin::publish_depth_book(
                    &ctx.l2_books, &prices, &pair, book,
                );
                if published {
                    signal.notify_one();
                }
                let outcome = if !confirmed {
                    "kucoin_depth_prewarm_grid_changed"
                } else if published {
                    "kucoin_depth_prewarm_published"
                } else {
                    "kucoin_depth_prewarm_superseded"
                };
                *ctx.scanner_status.entry(outcome.to_string()).or_insert(0) += 1;
            }
            Err(error) => {
                let stale_age_ms = kucoin_stale_depth_age_ms(&error);
                let retry_ms = kucoin_depth_prewarm_retry_ms(stale_age_ms);
                KUCOIN_DEPTH_PREWARM_RETRY_AFTER
                    .get_or_init(DashMap::new)
                    .insert(pair.clone(), now_ms().saturating_add(retry_ms));
                *ctx.scanner_status
                    .entry("kucoin_depth_prewarm_failure".to_string())
                    .or_insert(0) += 1;
                ctx.scanner_status.insert(
                    "kucoin_depth_prewarm_last_latency_ms".to_string(),
                    now_ms().saturating_sub(started_ms).max(0) as u64,
                );
                ctx.scanner_status.insert(
                    "kucoin_depth_prewarm_last_retry_ms".to_string(),
                    retry_ms as u64,
                );
                if let Some(age_ms) = stale_age_ms {
                    *ctx.scanner_status
                        .entry("kucoin_depth_prewarm_failure_stale".to_string())
                        .or_insert(0) += 1;
                    ctx.scanner_status.insert(
                        "kucoin_depth_prewarm_last_rejected_book_age_ms".to_string(),
                        age_ms,
                    );
                } else if error.contains("request failed")
                    || error.contains("returned HTTP")
                {
                    *ctx.scanner_status
                        .entry("kucoin_depth_prewarm_failure_transport".to_string())
                        .or_insert(0) += 1;
                } else {
                    *ctx.scanner_status
                        .entry("kucoin_depth_prewarm_failure_invalid".to_string())
                        .or_insert(0) += 1;
                }
                tracing::debug!(
                    "[managed] KuCoin candidate depth prewarm failed for {}: {}",
                    pair,
                    error,
                );
            }
        }
        inflight.remove(&pair);
    });
    true
}

#[derive(Default)]
struct CandidatePrewarm {
    last_start: Option<i64>,
    attempts: std::collections::HashMap<String, i64>,
    inflight: std::collections::HashSet<String>,
}

struct CandidateSlot<'a> {
    lane: &'a Mutex<CandidatePrewarm>,
    pair: String,
}

impl Drop for CandidateSlot<'_> {
    fn drop(&mut self) {
        let mut state = self.lane.lock().unwrap_or_else(|e| e.into_inner());
        state.inflight.remove(&self.pair);
    }
}

enum PrewarmDecision<'a> {
    Next,
    Busy,
    Start(CandidateSlot<'a>),
}

fn reserve_candidate<'a>(
    lane: &'a Mutex<CandidatePrewarm>,
    exchange_a: &str,
    exchange_b: &str,
    pair: &str,
    leverage: f64,
    fees_only: bool,
    now: i64,
) -> PrewarmDecision<'a> {
    // A fee probe and a full preflight share one pair lock. Keep their retry
    // clocks separate so a completed probe can be upgraded on a later tick.
    // Both calls cover both venues. Iteration order must not create
    // a second retry slot for the same checks.
    let (a, b) = if exchange_a <= exchange_b {
        (exchange_a, exchange_b)
    } else {
        (exchange_b, exchange_a)
    };
    let route = format!("{a}:{b}:{pair}:{leverage}:{fees_only}");
    let mut state = lane.lock().unwrap_or_else(|e| e.into_inner());
    if state.inflight.contains(pair)
        || state.attempts.get(&route)
            .is_some_and(|stamp| now.saturating_sub(*stamp) < CANDIDATE_PREWARM_RETRY_MS)
    {
        return PrewarmDecision::Next;
    }
    if state.inflight.len() >= 2
        || state.last_start.is_some_and(|t| now.saturating_sub(t) < CANDIDATE_PREWARM_INTERVAL_MS)
    {
        return PrewarmDecision::Busy;
    }
    state.attempts.retain(|_, t| now.saturating_sub(*t) < CANDIDATE_PREWARM_RETRY_MS);
    state.last_start = Some(now);
    state.attempts.insert(route, now);
    state.inflight.insert(pair.to_owned());
    PrewarmDecision::Start(CandidateSlot { lane, pair: pair.to_owned() })
}

/// Returns true when a job started or the global lane is full for this tick.
/// A pending job for one pair leaves other ranked candidates eligible.
pub(crate) fn prewarm_candidate(
    exchange_a: &str,
    exchange_b: &str,
    pair: &str,
    leverage: f64,
    max_holding_ms: i64,
    task: CandidateTask,
    http: Client,
    keys: Arc<ExchangeKeys>,
    ctx: Arc<EngineContext>,
) -> bool {
    let renewal = task == CandidateTask::RenewFees;
    if renewal && !fee_renewal_due(ctx.as_ref(), [exchange_a, exchange_b], pair, max_holding_ms, now_ms()) {
        return false;
    }
    let coverage = match task {
        CandidateTask::ProbeFees => 0,
        _ => entry_fee_coverage_ms(max_holding_ms),
    };
    // A fee-only job may have finished between ranking and this reservation.
    // A fresh pair of rates needs no request, even without leverage or orders.
    if task == CandidateTask::ProbeEmaFees {
        let now = now_ms();
        if [exchange_a, exchange_b].iter().all(|ex| {
            cached_taker_fee_for_window(ex, pair, &ctx, now, coverage).is_some()
        }) {
            return false;
        }
    }
    let ready = candidate_is_prepared(exchange_a, exchange_b, pair, leverage, coverage, &ctx);
    // Only use the idle renewal pass for a pair still ready for admission.
    // A regular job skips any pair that is already prepared.
    if ready != renewal {
        return false;
    }
    let fees_only = task.fees_only();
    let lane = CANDIDATE_PREWARM.get_or_init(Mutex::default);
    let reserved_at = now_ms();
    let slot = match reserve_candidate(
        lane, exchange_a, exchange_b, pair, leverage, fees_only, reserved_at,
    ) {
        PrewarmDecision::Next => return false,
        PrewarmDecision::Busy => return true,
        PrewarmDecision::Start(slot) => slot,
    };
    let exchange_a = exchange_a.to_string();
    let exchange_b = exchange_b.to_string();
    let pair = pair.to_string();
    tokio::spawn(async move {
        // Release the pair on success, error, panic or cancellation.
        let _slot = slot;
        let started_ms = now_ms();
        let retry_at = reserved_at.saturating_add(CANDIDATE_PREWARM_RETRY_MS);
        let coverage = task.fee_coverage(max_holding_ms, started_ms, retry_at);
        let result = match (get_connector(&exchange_a), get_connector(&exchange_b)) {
            (Some(ca), Some(cb)) if fees_only => {
                let (a, b) = tokio::join!(
                    actual_taker_fee(ca.as_ref(), &exchange_a, &pair, &http, &keys, &ctx, coverage),
                    actual_taker_fee(cb.as_ref(), &exchange_b, &pair, &http, &keys, &ctx, coverage),
                );
                a.and(b).map(|_| ())
            }
            (Some(ca), Some(cb)) => {
                let (
                    fee_a,
                    fee_b,
                    leverage_a,
                    leverage_b,
                    funding_a,
                    funding_b,
                    open_orders_a,
                    open_orders_b,
                ) = tokio::join!(
                    actual_taker_fee(ca.as_ref(), &exchange_a, &pair, &http, &keys, &ctx, coverage),
                    actual_taker_fee(cb.as_ref(), &exchange_b, &pair, &http, &keys, &ctx, coverage),
                    ensure_leverage_cached(
                        ca.as_ref(),
                        &exchange_a,
                        &pair,
                        leverage,
                        &http,
                        &keys,
                        &ctx,
                    ),
                    ensure_leverage_cached(
                        cb.as_ref(),
                        &exchange_b,
                        &pair,
                        leverage,
                        &http,
                        &keys,
                        &ctx,
                    ),
                    super::funding_guard::prewarm_next(&http, &exchange_a, &pair, &ctx, retry_at),
                    super::funding_guard::prewarm_next(&http, &exchange_b, &pair, &ctx, retry_at),
                    refresh_open_orders_clear(
                        ca.as_ref(),
                        &exchange_a,
                        &pair,
                        &http,
                        &keys,
                        &ctx,
                    ),
                    refresh_open_orders_clear(
                        cb.as_ref(),
                        &exchange_b,
                        &pair,
                        &http,
                        &keys,
                        &ctx,
                    ),
                );
                if fee_a.is_ok()
                    && fee_b.is_ok()
                    && leverage_a.is_ok()
                    && leverage_b.is_ok()
                    && funding_a.is_ok()
                    && funding_b.is_ok()
                    && open_orders_a.is_ok()
                    && open_orders_b.is_ok()
                {
                    Ok(())
                } else {
                    Err(format!(
                        "fees={:?}/{:?} leverage={:?}/{:?} funding={:?}/{:?} open_orders={:?}/{:?}",
                        fee_a.err(),
                        fee_b.err(),
                        leverage_a.err(),
                        leverage_b.err(),
                        funding_a.err(),
                        funding_b.err(),
                        open_orders_a.err(),
                        open_orders_b.err(),
                    ))
                }
            }
            _ => Err("connector unavailable".to_string()),
        };
        match (result, task.fee_metric()) {
            (Ok(()), Some(metric)) => {
                *ctx.scanner_status.entry(metric.into()).or_insert(0) += 1;
            }
            (Ok(()), None) => tracing::info!(
                "[managed] Candidate prewarm ready for {} {}-{} in {}ms",
                pair,
                exchange_a,
                exchange_b,
                now_ms().saturating_sub(started_ms),
            ),
            (Err(error), _) => tracing::warn!(
                "[managed] Candidate prewarm incomplete for {} {}-{}: {}",
                pair,
                exchange_a,
                exchange_b,
                error,
            ),
        }
    });
    true
}

fn request(t: &ManagedTrade, leg: &str, qty: f64, price: f64, reduce: bool) -> JournalOrder {
    let s = &t.plan.signal;
    let a = leg == "A";
    let entry_buy = if a { !s.is_a_higher } else { s.is_a_higher };
    JournalOrder {
        updated_ms: 0,
        trade_id: t.id,
        leg: leg.into(),
        exchange: if a {
            s.exchange_a.clone()
        } else {
            s.exchange_b.clone()
        },
        request: OrderRequest {
            client_id: format!("arb{}", &uuid::Uuid::new_v4().simple().to_string()[..24]),
            pair: s.pair.clone(),
            is_buy: if reduce { !entry_buy } else { entry_buy },
            quantity: qty,
            limit_price: price,
            reduce_only: reduce,
            multiplier: if a { s.mult_a } else { s.mult_b },
            tick_size: if a { s.tick_a } else { s.tick_b },
            leverage: t.plan.settings.leverage as f64,
        },
        observation: OrderObservation {
            order_id: None,
            state: OrderState::Unknown,
            filled_quantity: 0.0,
            average_price: None,
            fee: None,
        },
    }
}

#[async_trait::async_trait]
trait OrderTransport: Send + Sync {
    async fn submit(&self, r: &OrderRequest) -> Result<OrderObservation, String>;
}
struct ConnectorTransport<'a> {
    connector: &'a dyn super::exchanges::traits::ExchangeConnector,
    entry_since: Option<std::time::Instant>,
    http: &'a Client,
    keys: &'a ExchangeKeys,
}
#[async_trait::async_trait]
impl OrderTransport for ConnectorTransport<'_> {
    async fn submit(&self, r: &OrderRequest) -> Result<OrderObservation, String> {
        self.connector.submit_managed(self.http, self.keys, r, self.entry_since).await
    }
}
async fn dispatch_exit_batch<'a, F, Fut>(
    j: &Journal,
    orders: &'a [JournalOrder],
    detail: Option<String>,
    dispatch: F,
) -> anyhow::Result<()>
where
    F: Fn(&'a JournalOrder) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<OrderObservation>>,
{
    let Some((first, rest)) = orders.split_first() else {
        return Ok(()); // Already flat. The caller still projects the final state.
    };
    anyhow::ensure!(
        orders.iter().all(|o| o.request.reduce_only)
            && rest.len() <= 1
            && rest
                .iter()
                .all(|o| o.trade_id == first.trade_id && o.leg != first.leg),
        "Invalid exit batch"
    );
    // Both intents must be durable before either connector sees a request.
    // Cancellation after commit leaves Unknown records for reconciliation.
    j.prepare_batch_for_send(orders, detail).await?;
    if let Some(second) = rest.first() {
        // Even a local error on one leg must not cancel the other submission.
        let (a, b) = tokio::join!(dispatch(first), dispatch(second));
        a?;
        b?;
    } else {
        dispatch(first).await?;
    }
    Ok(())
}

async fn dispatch_prepared(
    j: &Journal,
    o: &JournalOrder,
    http: &Client,
    keys: &ExchangeKeys,
    entry_since: Option<std::time::Instant>,
) -> anyhow::Result<OrderObservation> {
    anyhow::ensure!(o.request.reduce_only == entry_since.is_none(), "Invalid entry clock");
    let conn = get_connector(&o.exchange).ok_or_else(|| anyhow::anyhow!("Unknown connector"))?;
    dispatch_using(
        j,
        o,
        &ConnectorTransport {
            connector: conn.as_ref(),
            entry_since,
            http,
            keys,
        },
    )
    .await
}
#[cfg(test)]
async fn submit_using(
    j: &Journal,
    o: &JournalOrder,
    transport: &dyn OrderTransport,
) -> anyhow::Result<OrderObservation> {
    j.prepare_batch_for_send(std::slice::from_ref(o), None).await?;
    dispatch_using(j, o, transport).await
}

async fn dispatch_using(
    j: &Journal,
    o: &JournalOrder,
    transport: &dyn OrderTransport,
) -> anyhow::Result<OrderObservation> {
    let submit_start = std::time::Instant::now();
    let result = transport.submit(&o.request).await;
    let submit_us = submit_start.elapsed().as_micros();
    match result {
        Ok(v) => {
            j.observe_submission(o, v.clone(), submit_us).await?;
            return Ok(v);
        }
        Err(e) => {
            j.execution_event(o.trade_id, &o.request.client_id, "SUBMIT_UNKNOWN", Some(e.clone())).await?;
            tracing::warn!(
                "[managed] submit outcome unknown client_id={} exchange={} detail={}",
                o.request.client_id,
                o.exchange,
                e
            );
        }
    }
    if !o.observation.state.terminal() {
        j.execution_event(
            o.trade_id,
            &o.request.client_id,
            "RECONCILIATION_DEFERRED",
            Some(super::journal::DEFERRED_DETAIL.into()),
        )
        .await?;
    }
    Ok(o.observation.clone())
}

fn can_query_entry_now(order: &JournalOrder, peer: &OrderObservation) -> bool {
    // An identified IOC has already been accepted. An unknown dispatch,
    // a partial observation or two pending legs keep the ordinary delay.
    let ack = &order.observation;
    peer.state.terminal()
        && !order.request.reduce_only
        && ack.state == OrderState::Submitted
        && ack.filled_quantity == 0.0
        && ack.order_id.as_deref().is_some_and(|id| match order.exchange.as_str() {
            "binance" => super::exchanges::binance::valid_order_id(id),
            "kucoin" => id.bytes().all(|c| c.is_ascii_digit()) && id.bytes().any(|c| c != b'0'),
            _ => false,
        })
}

fn entry_poll_delay(
    immediate: bool,
    round: u64,
    elapsed: std::time::Duration,
) -> Option<std::time::Duration> {
    use std::time::Duration;
    let window = Duration::from_millis(ENTRY_POLL_WINDOW_MS);
    let interval = Duration::from_millis(ENTRY_POLL_INTERVAL_MS);
    if elapsed >= window || round >= ENTRY_POLL_ROUNDS {
        return None;
    }
    // Move the first lookup forward without adding a lookup or handing
    // unresolved exposure to the supervisor before the original window.
    Some(if immediate && round == 0 {
        Duration::ZERO
    } else if immediate && round + 1 == ENTRY_POLL_ROUNDS {
        interval.max(window - elapsed)
    } else {
        interval
    })
}

pub(crate) fn propose(
    signals: Vec<ConfirmedSignal>,
    settings: Vec<TradingSettings>,
    prices: PriceMap,
    http: Client,
    keys: Arc<ExchangeKeys>,
    j: Journal,
    ctx: Arc<EngineContext>,
    ts: TechnicalSettings,
    scan_started: std::time::Instant,
) {
    if signals.is_empty()
        || ctx.entries_halted()
        || ENTRY_BUSY
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
    {
        return;
    }
    // The future owns this guard even if cancelled before its first poll.
    let busy = BusyGuard;
    tokio::spawn(async move {
        let _busy = busy;
        if let Err(e) = enter(signals, settings, &prices, &http, &keys, &j, &ctx, &ts, scan_started).await {
            kill(&ctx, &j, e.to_string()).await;
        }
    });
}
async fn enter(
    signals: Vec<ConfirmedSignal>,
    settings: Vec<TradingSettings>,
    prices: &PriceMap,
    http: &Client,
    keys: &ExchangeKeys,
    j: &Journal,
    ctx: &Arc<EngineContext>,
    ts: &TechnicalSettings,
    scan_started: std::time::Instant,
) -> anyhow::Result<()> {
    // Existing unowned positions must be reconciled, not silently absorbed by a new trade.
    for confirmed in signals.into_iter().take(3) {
        let s = &confirmed.signal;
        let entry_clock = std::time::Instant::now();
        record_entry_decision(ctx, "signal_received");
        if ctx.entries_halted() {
            record_entry_decision(ctx, "rejected_kill_switch");
            break;
        }
        let p = match settings
            .iter()
            .find(|p| p.id == s.profile_id && p.is_active)
        {
            Some(p) => p.clone(),
            None => {
                record_entry_decision(ctx, "rejected_profile_unavailable");
                continue;
            }
        };
        p.validate().map_err(anyhow::Error::msg)?;
        if ts.entry_order_type != "ioc" || p.strategy_type != "ema" {
            record_entry_decision(ctx, "rejected_execution_mode");
            continue;
        }
        let (ca, cb) = match (get_connector(&s.exchange_a), get_connector(&s.exchange_b)) {
            (Some(a), Some(b)) => (a, b),
            _ => {
                record_entry_decision(ctx, "rejected_connector_unavailable");
                continue;
            }
        };
        if !ca.supports_managed_orders() || !cb.supports_managed_orders() {
            record_entry_decision(ctx, "rejected_connector_capability");
            continue;
        }
        if !order_ws_ready(&s.exchange_a) || !order_ws_ready(&s.exchange_b) {
            record_entry_decision(ctx, "rejected_order_ws_not_ready");
            continue;
        }
        if [&s.exchange_a, &s.exchange_b]
            .iter()
            .any(|exchange| {
                exchange.as_str() == "kucoin"
                    && !crate::collector::kucoin::pro_depth_is_fresh(&ctx.l2_books, &s.pair, now_ms())
            })
        {
            record_entry_decision(ctx, "rejected_kucoin_pro_l2_not_ready");
            continue;
        }
        if !super::risk_manager::verify_trade_health(&s.exchange_a, &s.exchange_b, ctx) {
            record_entry_decision(ctx, "rejected_exchange_health");
            continue;
        }
        if !super::risk_manager::has_sufficient_margin(
            &s.exchange_a,
            s.actual_vol_a_usd,
            p.leverage as f64,
            ctx,
            ts.margin_check_multiplier,
        ) || !super::risk_manager::has_sufficient_margin(
            &s.exchange_b,
            s.actual_vol_b_usd,
            p.leverage as f64,
            ctx,
            ts.margin_check_multiplier,
        ) {
            record_entry_decision(ctx, "rejected_cached_margin");
            continue;
        }
        let cooldown = ctx.pair_cooldown.get(&s.pair).map(|v| *v).unwrap_or(0);
        if super::utils::blocked_until_active(cooldown, now_ms()) {
            record_entry_decision(ctx, "rejected_pair_cooldown");
            continue;
        }
        // The signal-to-order path performs no network preflight. Fees,
        // leverage and funding are prepared before the entry threshold, while
        // account snapshots are refreshed independently. Any missing or stale
        // prerequisite fails closed instead of turning a fleeting edge into a
        // seconds-long REST transaction.
        if !entry_prepared(ctx, s, &p) {
            record_entry_decision(ctx, "rejected_candidate_not_prepared");
            continue;
        }
        if !cached_pair_is_flat(ctx, &s.exchange_a, &s.pair)
            || !cached_pair_is_flat(ctx, &s.exchange_b, &s.pair)
        {
            record_entry_decision(ctx, "rejected_existing_position");
            continue;
        }
        // A fee renewal can finish while this task waits to run. Repricing
        // only the last quote cannot validate the previous EMA observations.
        let (fee_a, fee_b) = match confirmed.entry_fees(ctx) {
            Ok(rates) => rates,
            Err(reason) => {
                record_entry_decision(ctx, reason);
                continue;
            }
        };
        let mut s = confirmed.signal;
        let (available_a, available_b) = match (
            ctx.margin_balances.get(&s.exchange_a).map(|value| *value),
            ctx.margin_balances.get(&s.exchange_b).map(|value| *value),
        ) {
            (Some(a), Some(b)) if a.is_finite() && b.is_finite() => (a, b),
            _ => {
                record_entry_decision(ctx, "rejected_balance_cache");
                continue;
            }
        };
        let (
            funding_deadline_ms,
            funding_settlement_ms,
            funding_settlements_ms,
            funding_rate_a,
            funding_rate_b,
        ) = if s.funding_capture {
                let Some((info_a, info_b)) = super::funding_guard::cached_info(
                    ctx,
                    &s.exchange_a,
                    &s.pair,
                )
                .zip(super::funding_guard::cached_info(
                    ctx,
                    &s.exchange_b,
                    &s.pair,
                ))
                else {
                    record_entry_decision(ctx, "rejected_funding_cache");
                    continue;
                };
                if !super::scanner_common::directional_funding_edge_pct(
                    &s.exchange_a,
                    &s.direction,
                    info_a.rate,
                    info_b.rate,
                )
                .is_some_and(|edge| edge >= super::scanner_common::FUNDING_CAPTURE_WATCH_EDGE_PCT)
                {
                    record_entry_decision(ctx, "rejected_funding_edge");
                    continue;
                }
                let Some((settlement, exit)) = super::funding_guard::capture_window(
                    info_a.next_ts,
                    info_b.next_ts,
                    now_ms(),
                    p.max_holding_time_ms,
                ) else {
                    record_entry_decision(ctx, "rejected_funding_capture_window");
                    continue;
                };
                (
                    Some(exit),
                    Some(settlement),
                    Some([info_a.next_ts, info_b.next_ts]),
                    Some(info_a.rate),
                    Some(info_b.rate),
                )
            } else {
                let Some((a, b)) = super::funding_guard::cached_next(ctx, &s.exchange_a, &s.pair)
                    .zip(super::funding_guard::cached_next(ctx, &s.exchange_b, &s.pair))
                else {
                    record_entry_decision(ctx, "rejected_funding_cache");
                    continue;
                };
                let deadline = super::funding_guard::deadline(a, b, now_ms(), p.max_holding_time_ms);
                if deadline.is_none() {
                    record_entry_decision(ctx, "rejected_funding_cache");
                    continue;
                }
                (deadline, None, Some([a, b]), None, None)
            };
        let now = now_ms();
        if s.target_qty_a != s.target_qty_b {
            record_entry_decision(ctx, "rejected_executable_l2");
            continue;
        }
        if let Err(reason) = check_entry_tickers(prices, &s, &p, now) {
            let decision = match reason {
                EntryTickerError::Stale => "rejected_executable_l2",
                EntryTickerError::Volume => "rejected_ticker_volume",
                EntryTickerError::ExpiredVolume => "rejected_ticker_volume_age",
            };
            record_entry_decision(ctx, decision);
            continue;
        }
        let Some(books) = super::scanner::entry_books(
            ctx, &format!("{}:{}", s.exchange_a, s.pair),
            &format!("{}:{}", s.exchange_b, s.pair),
            s.is_a_higher, s.target_qty_a, now,
        ) else {
            record_entry_decision(ctx, "rejected_executable_l2");
            continue;
        };
        let (quote_a, quote_b) = (books.entry_a, books.entry_b);
        let (pa, pb) = (quote_a.vwap, quote_b.vwap);
        let size_rules = EntrySizeRules {
            tolerance_pct: ts.vol_tolerance_pct,
            min_notional: ts.binance_min_notional,
        };
        let specs_ok = |a, b| size_rules.permits(ctx, &s, &p, now, &[[a, b]]);
        if !specs_ok(pa, pb) {
            let spec_a = ctx
                .specifications
                .get(&format!("{}:{}", s.exchange_a, s.pair))
                .map(|spec| spec.value().clone());
            let spec_b = ctx
                .specifications
                .get(&format!("{}:{}", s.exchange_b, s.pair))
                .map(|spec| spec.value().clone());
            tracing::info!(
                "[managed] Contract specification rejected {}: {} qty={} price={} step={} tick={} spec={:?}; {} qty={} price={} step={} tick={} spec={:?}",
                s.pair,
                s.exchange_a,
                s.target_qty_a,
                pa,
                s.mult_a,
                s.tick_a,
                spec_a,
                s.exchange_b,
                s.target_qty_b,
                pb,
                s.mult_b,
                s.tick_b,
                spec_b,
            );
            record_entry_decision(ctx, "rejected_contract_specification");
            continue;
        }
        let gross = books.spread_at(pa, pb);
        let break_even = |spread| super::scanner_common::directional_ioc_break_even_pct(
            fee_a, fee_b, s.is_a_higher, spread,
        );
        let funding_at = |a, b| {
            if !s.funding_capture {
                return Ok(None);
            }
            funding_rate_a.zip(funding_rate_b)
                .and_then(|rates| super::scanner_common::FundingTerms::at(s.is_a_higher, rates, a, b))
                .map(Some)
                .ok_or("rejected_funding_edge")
        };
        let Some(structural_reserve) = books.reserve_for(&s) else {
            record_entry_decision(ctx, "rejected_entry_budget");
            continue;
        };
        let check_budget = |a, b, movement| {
            let spread = books.spread_at(a, b);
            entry_budget(
                &p, spread, structural_reserve, break_even(spread),
                funding_at(a, b)?,
                books.liquidation_at(a, b, fee_a, fee_b), movement,
            )
        };
        let budget = match check_budget(pa, pb, p.slippage_percent) {
            Ok(budget) => budget,
            Err(reason) => {
                record_entry_decision(ctx, reason);
                continue;
            }
        };
        // Compare the current executable books with the snapshot that emitted
        // the signal. There is deliberately no fixed sleep or network preflight.
        if !s.funding_capture && entry_spread_is_widening(s.spread, gross) {
            tracing::info!(
                "[managed] Direction confirmation rejected {} after {}ms: executable L2 widened {:.4}% -> {:.4}%",
                s.pair,
                entry_clock.elapsed().as_millis(),
                s.spread,
                gross,
            );
            record_entry_decision(ctx, "rejected_widening_l2");
            continue;
        }
        // The VWAP check above retains the full configured hard-stop buffer.
        // Only the extra price movement beyond the last level may be reduced.
        let half = (budget / 2.0).min(p.slippage_percent);
        let limits = fit_entry_limits(
            &books, s.tick_a, s.tick_b, half,
            |a, b| {
                if !specs_ok(a, b) {
                    return Err("rejected_ioc_specification");
                }
                check_budget(a, b, 0.0).map(|_| ())
            },
        );
        let (limit_a, limit_b, movement) = match limits {
            Ok(limits) => limits,
            Err(reason) => {
                tracing::info!("[managed] No valid rounded entry limits for {}: {}", s.pair, reason);
                let decision = match reason {
                    "rejected_ioc_specification" | "rejected_ioc_price" | "rejected_slippage_budget" => reason,
                    _ => "rejected_ioc_limits",
                };
                record_entry_decision(ctx, decision);
                continue;
            }
        };
        if movement < half {
            record_entry_decision(ctx, "tightened_ioc_limits");
        }
        // A book may have moved since discovery. Use the higher notional of
        // the refreshed quote and its limit for the final margin reservation.
        s.actual_vol_a_usd = pa.max(limit_a) * s.target_qty_a;
        s.actual_vol_b_usd = pb.max(limit_b) * s.target_qty_b;
        let required = |value| entry_margin(value, p.leverage as f64, ts.margin_check_multiplier);
        if available_a < required(s.actual_vol_a_usd) || available_b < required(s.actual_vol_b_usd) {
            record_entry_decision(ctx, "rejected_live_margin");
            continue;
        }
        // Both prices have passed the same terms check in fit_entry_limits.
        // Persist the funding estimate on those limits for subsequent audit.
        let Ok(terms) = funding_at(limit_a, limit_b) else {
            record_entry_decision(ctx, "rejected_funding_edge");
            continue;
        };
        s.expected_funding_pct = terms.map_or(0.0, |terms| terms.credit_pct);
        // Persist the cost estimate for the actual pair of approved IOC limits.
        s.break_even_pct = break_even(books.spread_at(limit_a, limit_b));
        s.limit_price_a = limit_a;
        s.limit_price_b = limit_b;
        // Re-read local authorization immediately before reserving exposure.
        let authorized = if let Some(db) = &ctx.profiles_db {
            let profile_id = s.profile_id.clone();
            db.call(move |c| {
                Ok(c.query_row("SELECT EXISTS(SELECT 1 FROM trading_profiles WHERE id=? AND is_active=1) AND NOT EXISTS(SELECT 1 FROM server_cache WHERE key='kill_switch_active' AND value='1')", [profile_id], |r|r.get::<_,bool>(0))?)
            }).await.unwrap_or(false)
        } else {
            false
        };
        if !authorized || ctx.entries_halted() {
            record_entry_decision(ctx, "rejected_authorization");
            continue;
        }
        let plan = Plan {
            entry_fees: mark_fees::snapshot(ctx, &s, [fee_a, fee_b]),
            funding_deadline_ms,
            funding_settlement_ms,
            funding_settlements_ms,
            funding_rate_a,
            funding_rate_b,
            signal: s.clone(),
            settings: p.clone(),
        };
        let mut t = ManagedTrade {
            id: 0,
            state: "ENTRY".into(),
            reason: None,
            created_ms: now_ms(),
            plan: plan.clone(),
        };
        // Persist the tick-rounded limits that passed both budget checks.
        // Persist both identities first, then poll both dedicated order sockets
        // in the same Tokio turn. The second leg no longer waits for the first
        // exchange's acknowledgement or fill report.
        let mut order_a = request(&t, "A", s.target_qty_a, limit_a, false);
        let mut order_b = request(&t, "B", s.target_qty_b, limit_b, false);
        let owner_ctx = Arc::clone(ctx);
        let check_ctx = Arc::clone(ctx);
        let check_prices = Arc::clone(prices);
        let prepared = commit_check::Prepared {
            margin_multiplier: ts.margin_check_multiplier,
            scan_started,
            size_rules,
            fees: (fee_a, fee_b),
            spread: gross,
            deadline: funding_deadline_ms,
            settlements: funding_settlements_ms,
            capture_rates: funding_rate_a.zip(funding_rate_b),
        };
        let check_started = std::time::Instant::now();
        let reservation = j.reserve_and_claim_entry(
            plan,
            &[order_a.clone(), order_b.clone()],
            move |signal, profile| commit_check::validate(
                &check_ctx, &check_prices, signal, profile, prepared,
            ),
            // The same monotonic clock covers the commit, scheduling and both
            // socket queues. It is never reconstructed for a recovered trade.
            move |id| claim(&owner_ctx, id).map(|owner| (owner, std::time::Instant::now())),
        ).await?;
        let reservation_us = check_started.elapsed().as_micros();
        let (guard, entry_since) = match reservation {
            EntryReservation::Reserved(guard) => guard,
            EntryReservation::MarketChanged(reason) => {
                record_entry_decision(ctx, reason);
                tracing::info!(
                    "[managed] {} entry rolled back before dispatch: {} reservation_us={}",
                    s.pair, reason, reservation_us,
                );
                continue;
            }
            EntryReservation::DailyLossLimit(daily) => {
                kill(ctx,j,format!("Daily VERIFIED loss limit reached for {}: {:.4} <= -{:.4} USDT",p.id,daily,p.daily_loss_limit_usdt)).await;
                return Ok(());
            }
            EntryReservation::PairLossQuarantine(losses) => {
                ctx.pair_cooldown
                    .insert(s.pair.clone(), now_ms() + ts.pair_cooldown_ms);
                tracing::info!("[managed] Pair loss quarantine rejected {}: {} VERIFIED losses in the last 7d",s.pair,losses);
                record_entry_decision(ctx, "rejected_pair_loss_quarantine");
                continue;
            }
            EntryReservation::UnsettledAccounting(count) => {
                tracing::info!(
                    "[managed] Reservation blocked for {} by {} pending settlements",
                    p.id, count,
                );
                record_entry_decision(ctx, "rejected_unsettled_accounting");
                continue;
            }
            EntryReservation::Rejected => {
                record_entry_decision(ctx, "rejected_reservation");
                continue;
            }
        };
        // Keep ownership through both submissions and the state projection.
        let id = guard.id;
        t.id=id; order_a.trade_id=id; order_b.trade_id=id;
        record_entry_decision(ctx, "trade_reserved_and_prepared");
        let (fill_a, fill_b) = tokio::join!(
            async {
                let offset_ns = entry_clock.elapsed().as_nanos();
                (offset_ns, dispatch_prepared(j, &order_a, http, keys, Some(entry_since)).await)
            },
            async {
                let offset_ns = entry_clock.elapsed().as_nanos();
                (offset_ns, dispatch_prepared(j, &order_b, http, keys, Some(entry_since)).await)
            },
        );
        let dispatch_gap_ns = fill_a.0.abs_diff(fill_b.0);
        tracing::info!(
            "[managed] Dual WS IOC trade={} pair={} reservation_us={} entry_to_start_a_us={} entry_to_start_b_us={} start_gap_ns={} entry_to_join_us={}",
            id, s.pair, reservation_us, fill_a.0 / 1_000, fill_b.0 / 1_000, dispatch_gap_ns,
            entry_clock.elapsed().as_micros(),
        );
        order_a.observation = fill_a.1?;
        order_b.observation = fill_b.1?;

        // Charge both read-only status requests to the same polling round.
        let pending = |order: &JournalOrder| !order.observation.state.terminal();
        if pending(&order_a) || pending(&order_b) {
            let poll_start = tokio::time::Instant::now();
            let immediate = can_query_entry_now(&order_a, &order_b.observation)
                || can_query_entry_now(&order_b, &order_a.observation);
            let mut round = 0;
            while pending(&order_a) || pending(&order_b) {
                let Some(delay) = entry_poll_delay(immediate, round, poll_start.elapsed()) else {
                    break;
                };
                round += 1;
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let [a, b] = status::refresh(j, &order_a, Some(&order_b), |order| {
                    status::lookup(http, keys, order)
                }).await?;
                if let Some(obs) = a {
                    order_a.observation = obs;
                }
                if let Some(obs) = b {
                    order_b.observation = obs;
                }
            }
        }

        let orders = j.orders(id).await?;
        let (fill_a, fill_b) = (&order_a.observation, &order_b.observation);
        if !fill_a.state.terminal() || !fill_b.state.terminal() {
            j.state(id, "RECONCILING", "DUAL_ENTRY_UNKNOWN").await?;
            guard.finish_entry();
            return Ok(());
        }
        let qty_a = fill_a.filled_quantity;
        let qty_b = fill_b.filled_quantity;
        if qty_a <= 1e-12 && qty_b <= 1e-12 {
            j.state(id, "CLOSING", "ENTRY_UNFILLED").await?;
        } else if (qty_a - qty_b).abs() > qty_a.max(qty_b) * 1e-8 {
            j.state(id, "CLOSING", "PARTIAL_HEDGE").await?;
        } else {
            j.project(&t, &orders, false).await?;
            // A hedged entry proves execution, not profit. Preserve the risk-exit
            // counter until the operator explicitly resets the kill switch.
        }
        ctx.pair_cooldown
            .insert(s.pair.clone(), now_ms() + ts.pair_cooldown_ms);
        guard.finish_entry();
        return Ok(());
    }
    Ok(())
}

/// The rounded order must still reach the last consumed level on its side.
/// The adapters apply bounded_price again and serialize at most eight decimals.
fn reachable_entry_price(
    quote: super::book::DepthQuote,
    tick: f64,
    buy: bool,
    movement: f64,
) -> Option<f64> {
    let worst = quote.worst_price;
    if !worst.is_finite() || worst <= 0.0 || !tick.is_finite() || tick <= 0.0 {
        return None;
    }
    let cap = entry_ioc_limit(quote, buy, movement);
    let limit = super::orders::bounded_price(cap, tick, buy);
    let (low, high) = if buy { (worst, cap) } else { (cap, worst) };
    // Allow only floating point noise, always much less than one tick.
    let epsilon = (4.0 * f64::EPSILON * worst).min(tick * 1e-6);
    let scale = if tick >= 1.0 { 1.0 } else { 100_000_000.0 };
    (cap.is_finite()
        && cap > 0.0
        && limit.is_finite()
        && limit > 0.0
        && limit >= low - epsilon
        && limit <= high + epsilon
        && super::orders::bounded_price(limit, tick, buy) == limit
        && ((limit * scale).round() / scale - limit).abs() <= epsilon)
        .then_some(limit)
}

/// Spending half the VWAP edge on each leg can breach the spread floor
/// because the buy leg also changes the denominator. Try tighter caps on the
/// same snapshot before reserving either order. Never retry a submission.
fn fit_entry_limits(
    books: &super::scanner::EntryBooks,
    tick_a: f64,
    tick_b: f64,
    per_leg: f64,
    check: impl Fn(f64, f64) -> Result<(), &'static str>,
) -> Result<(f64, f64, f64), &'static str> {
    if !per_leg.is_finite() || per_leg < 0.0 {
        return Err("rejected_slippage_budget");
    }
    let mut first_error = None;
    for scale in [1.0, 0.5, 0.25, 0.0] {
        let movement = per_leg * scale;
        let a = reachable_entry_price(books.entry_a, tick_a, !books.is_a_higher, movement);
        let b = reachable_entry_price(books.entry_b, tick_b, books.is_a_higher, movement);
        let reason = match a.zip(b) {
            Some((a, b)) => match check(a, b) {
                Ok(()) => return Ok((a, b, movement)),
                Err(reason) => reason,
            },
            None => "rejected_ioc_price",
        };
        first_error.get_or_insert(reason);
        if movement == 0.0 {
            break;
        }
    }
    Err(first_error.unwrap_or("rejected_ioc_limits"))
}

async fn wait_for_supervisor_tick(ctx: &EngineContext, delay: std::time::Duration) {
    let _ = tokio::time::timeout(delay, ctx.supervisor_wake.notified()).await;
}

pub fn supervise(
    j: Journal,
    http: Client,
    keys: Arc<ExchangeKeys>,
    prices: PriceMap,
    ctx: Arc<EngineContext>,
) {
    tokio::spawn(async move {
        let mut marks = exit_marks::Trackers::new(now_ms());
        loop {
            let cycle_started = std::time::Instant::now();
            ctx.supervisor_tick_ms.store(now_ms(), Ordering::Release);
            let mut has_active_trades = false;
            match j.active().await {
                Ok(trades) => {
                    has_active_trades = !trades.is_empty();
                    marks.retain_open(&trades);
                    *ctx.owned_l2_wanted.write().await = trades
                        .iter()
                        .flat_map(|t| {
                            let s = &t.plan.signal;
                            let book = |venue: &str, step, tick| crate::state::OwnedBook {
                                key: format!("{}:{}", venue, s.pair),
                                open_grid: (t.state == "OPEN").then_some((step, tick)),
                            };
                            [book(&s.exchange_a, s.mult_a, s.tick_a), book(&s.exchange_b, s.mult_b, s.tick_b)]
                        })
                        .collect();
                    for t in trades {
                        if let Some(guard) = claim(&ctx, t.id) {
                            let history = if t.state == "OPEN" {
                                marks.for_open_trade(t.id, t.created_ms)
                            } else {
                                None
                            };
                            let (j, h, k, p, c) = (
                                j.clone(),
                                http.clone(),
                                keys.clone(),
                                prices.clone(),
                                ctx.clone(),
                            );
                            tokio::spawn(async move {
                                let _guard = guard;
                                if let Err(e) = manage(t, &j, &h, &k, &p, &c, history).await {
                                    kill(&c, &j, e.to_string()).await;
                                }
                            });
                        }
                    }
                }
                Err(e) => kill(&ctx, &j, format!("Cannot load exposure: {}", e)).await,
            }
            // Idle polling stays cheap, while an owned position is evaluated at
            // the cadence of KuCoin's validated increment@10ms execution book.
            // The delay is measured from cycle start so DB/valuation work does
            // not accumulate on top of the intended reaction interval.
            if !has_active_trades {
                LAST_ORDER_RECONCILE
                    .get_or_init(DashMap::new)
                    .retain(|_, stamp| now_ms() - *stamp < 3_600_000);
            }
            let cadence = if has_active_trades {
                std::time::Duration::from_millis(10)
            } else {
                std::time::Duration::from_millis(100)
            };
            wait_for_supervisor_tick(&ctx, cadence.saturating_sub(cycle_started.elapsed())).await;
        }
    });
}

// Subtracting two large decimal fills as f64 can make a genuine last lot
// look off-grid. Prove each receipt independently before subtracting in wire
// units. Never round the difference or a smaller position from the account.
fn exact_exit_residual(orders: &[JournalOrder], leg: &str, step: f64) -> Option<f64> {
    const SCALE: f64 = 100_000_000.0;
    const MAX_UNITS: u64 = (1_u64 << 53) - 1;
    let grid = (step * SCALE).round() as u64;
    if grid == 0 || grid > MAX_UNITS || grid as f64 / SCALE != step {
        return None;
    }
    let (mut opened, mut closed) = (0_u64, 0_u64);
    for o in orders.iter().filter(|o| o.leg == leg) {
        let q = o.observation.filled_quantity;
        if !o.observation.state.terminal() || o.request.multiplier != step {
            return None;
        }
        let count = (q / step).round() as u64;
        let units = count.checked_mul(grid)?;
        // Binance reports decimal base quantities. Contract venues can
        // produce a different last bit by multiplying the count by step.
        let from_contracts =
            matches!(o.exchange.as_str(), "kucoin" | "gate") && count as f64 * step == q;
        if units > MAX_UNITS || (units as f64 / SCALE != q && !from_contracts) {
            return None;
        }
        if o.request.reduce_only {
            closed = closed.checked_add(units)?;
        } else {
            opened = opened.checked_add(units)?;
        }
    }
    let remaining = opened.checked_sub(closed)?;
    (closed > 0 && remaining > 0 && opened <= MAX_UNITS).then_some(remaining as f64 / SCALE)
}

fn exit_quantity(
    orders: &[JournalOrder],
    leg: &str,
    step: f64,
    owned: f64,
    observed: Option<f64>,
) -> f64 {
    let owned = if owned > 1e-9 && !super::orders::contract_count_is_integral(owned / step) {
        exact_exit_residual(orders, leg, step).unwrap_or(owned)
    } else {
        owned
    };
    observed.map(|actual| actual.min(owned)).unwrap_or(owned)
}

// Only an unambiguous, filled entry can make a delayed empty account
// response inconclusive. Keep every account cap on retries and residuals.
fn first_exit_entry_ms(t: &ManagedTrade, orders: &[JournalOrder], leg: &str) -> Option<i64> {
    let mut matching = orders.iter().filter(|o| o.leg == leg);
    let entry = matching.next()?;
    let s = &t.plan.signal;
    let (venue, buy) = match leg {
        "A" => (&s.exchange_a, !s.is_a_higher),
        "B" => (&s.exchange_b, s.is_a_higher),
        _ => return None,
    };
    (matching.next().is_none()
        && entry.trade_id == t.id
        && &entry.exchange == venue
        && entry.request.pair == s.pair
        && entry.request.is_buy == buy
        && !entry.request.reduce_only
        && entry.observation.state.terminal()
        && entry.observation.filled_quantity > 0.0
        && entry.observation.validate(&entry.request).is_ok()
        && entry.updated_ms >= t.created_ms)
        .then_some(entry.updated_ms)
}

// This guard only applies after all previous order outcomes are terminal.
// It must never delay the first attempt, a partial fill or the other leg.
fn last_rejected_exit(orders: &[JournalOrder], leg: &str) -> Option<i64> {
    let order = orders.iter().rev().find(|o| o.leg == leg && o.request.reduce_only)?;
    (order.observation.state == OrderState::Rejected).then_some(order.updated_ms)
}

fn wait_after_rejection(rejected_ms: Option<i64>, now: i64, ready: impl FnOnce() -> bool) -> bool {
    rejected_ms.is_some_and(|at| {
        // A wall-clock correction must not indefinitely suppress a close.
        (0..ORDER_RECONCILE_INTERVAL_MS).contains(&now.saturating_sub(at)) || !ready()
    })
}

fn exit_stall_requires_halt(stall_ms: i64, rejected_residual: bool) -> bool {
    stall_ms >= EXIT_STALL_KILL_MS || (rejected_residual && stall_ms >= 10_000)
}

fn exit_lane_ready(exchange: &str) -> bool {
    match exchange {
        "binance" => order_ws_ready(exchange)
            && !super::exchanges::binance::orders_locally_blocked(),
        "kucoin" => order_ws_ready(exchange),
        _ => true,
    }
}

/// Fresh risk marks only. Reading venues independently could pair an
/// old buy with a new sell and trigger a stop at a price that never existed.
fn stop_tickers(
    prices: &PriceMap,
    pair: &str,
    a: &str,
    b: &str,
    buy_a: bool,
    clock: impl FnOnce() -> i64,
) -> Option<(f64, f64)> {
    let (first, second) = crate::state::read_price_pair(
        prices,
        a,
        b,
        |_, venue| venue.get(pair).map(|d| (d.bid, d.ask, d.last_updated)),
        || {},
    )?;
    let now_s = clock() / 1000;
    let mark = |(bid, ask, updated): (f64, f64, u64), buy: bool| {
        let price = if buy { ask } else { bid };
        (updated > 0 && now_s - updated as i64 <= 2 && price.is_finite() && price > 0.0)
            .then_some(price)
    };
    Some((mark(first?, buy_a)?, mark(second?, !buy_a)?))
}

async fn manage(
    t: ManagedTrade,
    j: &Journal,
    http: &Client,
    keys: &ExchangeKeys,
    prices: &PriceMap,
    ctx: &Arc<EngineContext>,
    history: Option<exit_marks::Handle>,
) -> anyhow::Result<()> {
    // active() can precede the previous owner's final write and guard release.
    // Discard stale work before reconciliation or counting an exit a second time.
    let Some(mut orders) = j.supervisor_orders(&t).await? else {
        return Ok(());
    };
    let had_pending = orders.iter().any(|o| !o.observation.state.terminal());
    if had_pending {
        let mut pending = orders.iter().filter(|o| !o.observation.state.terminal());
        while let Some(first) = pending.next() {
            status::refresh(j, first, pending.next(), |o| async move {
                let throttle = LAST_ORDER_RECONCILE.get_or_init(DashMap::new);
                let now = now_ms();
                if throttle
                    .get(&o.request.client_id)
                    .is_some_and(|last| now - *last < ORDER_RECONCILE_INTERVAL_MS)
                {
                    return Ok(None);
                }
                throttle.insert(o.request.client_id.clone(), now);
                status::lookup(http, keys, o).await
            }).await?;
        }
        // Under the exclusive trade guard only reconciliation above can
        // have changed the order snapshot before exit evaluation.
        orders = j.orders(t.id).await?;
    }
    if orders.iter().any(|o| !o.observation.state.terminal()) {
        // A pending exit can survive several polls. Preserve the actual stop
        // or TP trigger for recovery and avoid rewriting it on every tick.
        if t.state != "RECONCILING" {
            j.state(t.id, "RECONCILING", reconciliation_reason(t.reason.as_deref()))
                .await?;
        }
        if now_ms() - t.created_ms > 10_000 && !ctx.is_killed.load(Ordering::Acquire) {
            kill(
                ctx,
                j,
                format!("Trade {} has an unresolved order; entries paused", t.id),
            )
            .await;
        }
        // Existing owned exposure remains tracked. Do not retry or invent a zero fill.
        return Ok(());
    }
    let s = &t.plan.signal;
    let a = aggregate(&orders, "A");
    let b = aggregate(&orders, "B");
    let manual = j.close_requested(t.id).await?;
    let closing = t.state != "OPEN" || manual;
    let elapsed = now_ms() - t.created_ms;
    // A missing deadline is a legacy/deserialization case, not evidence that a
    // funding boundary just passed. Treating it as due would market-close a
    // restored position on the first tick; the holding-time limit still bounds
    // the trade.
    let funding_due = t
        .plan
        .funding_deadline_ms
        .is_some_and(|d| now_ms() >= d);
    let timed =
        t.plan.settings.max_holding_time_ms > 0 && elapsed > t.plan.settings.max_holding_time_ms;
    let quote_clock = std::time::Instant::now();
    let quote_ms = now_ms();
    // The full-size exit quote validates both exchange and local receipt
    // clocks on both books. A separate, slower discovery ticker must not
    // suppress a fresh stop, TP or trailing evaluation on the owned position.
    let exit_quote = super::scanner::exit_quotes(
        ctx,
        &format!("{}:{}", s.exchange_a, s.pair),
        &format!("{}:{}", s.exchange_b, s.pair),
        s.is_a_higher,
        a.remaining(),
        b.remaining(),
        quote_ms,
    );
    let quotes = exit_quote.ok();
    let mut profit = false;
    let mut stop_pct = None;
    let mut trailing_stop = false;
    let mut exit_net_pct: Option<f64> = None;
    let mut worst_exit_net_pct = None;
    let mut exit_prices = quotes.map(|(qa, qb)| (qa.vwap, qb.vwap));
    // A percentage on dust or an absent leg cannot establish an exit signal.
    let balanced = a.entry_value > 1e-6 && b.entry_value > 1e-6;
    // Both valuations refer to one book sample. A journal await between
    // them must not switch the fee basis or the age of the cached rates.
    let mark_fee = |exchange: &str| super::utils::get_exchange_fee(exchange, &s.pair, 0.001, ctx);
    let [mark_a, mark_b] = mark_fees::rates(ctx, &t, quote_ms);
    let entry_fees: f64 = orders
        .iter()
        .map(|o| {
            let rate = if o.exchange == s.exchange_a {
                mark_a
            } else if o.exchange == s.exchange_b {
                mark_b
            } else {
                mark_fee(&o.exchange)
            };
            o.observation.fee_with_reserve(rate)
        })
        .sum();
    // Include realized fills and mark only the remaining quantity, then deduct
    // all paid fees and the reserve for closing the remainder.
    let net_at = |price_a: f64, price_b: f64| {
        let pnl = super::pnl::marked_gross_pnl(s.is_a_higher, &a, &b, price_a, price_b);
        let reserve = a.remaining() * price_a * mark_a + b.remaining() * price_b * mark_b;
        (
            pnl,
            exit_percentages(pnl - entry_fees - reserve, a.entry_value, b.entry_value),
        )
    };
    // Expected funding is deliberately excluded from the risk percentage:
    // it is not settled cash, it can flip sign, and adding it masked hard
    // stops and lifted the trailing peak. Actual funding is reconciled in
    // the journal after settlement.
    if let Some((qa, qb)) = quotes {
        let (pa, pb) = (qa.vwap, qb.vwap);
        if balanced {
            let (pnl, average) = net_at(pa, pb);
            exit_net_pct = Some(average.net);
            let peak = j.mark_to_market(t.id, pa, pb, pnl, average.net).await?;
            // TP must remain profitable at both hard IOC limits, not merely at
            // their average prices. Otherwise a multi-level book creates partial
            // closes followed by an avoidable emergency market exit.
            let (_, worst) = net_at(qa.worst_price, qb.worst_price);
            worst_exit_net_pct = Some(worst.net);
            stop_pct = Some(worst.stop);
            profit = worst.net >= t.plan.settings.take_profit_percent.max(0.05);
            trailing_stop = trailing_stop_reached(
                average.net,
                peak,
                t.plan.settings.trailing_activation_percent,
                t.plan.settings.trailing_stop_percent,
            );
        }
    } else if balanced {
        // Risk-only fallback from fresh top-of-book quotes when full depth is
        // unavailable: the hard stop must not be silently disabled by a thin
        // or stale L2 book. Never used for TP or trailing.
        if let Some((pa, pb)) = stop_tickers(
            prices, &s.pair, &s.exchange_a, &s.exchange_b, s.is_a_higher, now_ms,
        ) {
            let (_, fallback) = net_at(pa, pb);
            exit_prices = Some((pa, pb));
            exit_net_pct = Some(fallback.net);
            stop_pct = Some(fallback.stop);
        }
    }
    let hard_stop = hard_stop_reached(stop_pct, t.plan.settings.hard_stop_percent);
    // Include the triggering valuation. Reuse exactly the two net estimates
    // above, before any exit order can change the size or realised PnL.
    let history = history.filter(|_| {
        balanced && exit_marks::intact_pair(a.remaining(), b.remaining(), &orders)
    });
    if let Some(mut marks) = history.as_ref().and_then(|h| h.lock().ok()) {
        marks.observe(quote_ms, exit_quote, exit_net_pct, worst_exit_net_pct);
    }
    if !closing && !timed && !funding_due && !profit && !hard_stop && !trailing_stop {
        return Ok(());
    }
    // Attribute the exit to the most severe trigger: a hard stop that was
    // labelled a funding boundary got a short cooldown and no failure strike.
    let have_exit_quotes = quotes.is_some();
    let profitable_timeout = timed && exit_net_pct.is_some_and(|percent| percent > 0.0);
    let reason = if manual {
        "MANUAL_CLOSE"
    } else if closing {
        t.reason
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("INTERRUPTED_ENTRY")
    } else if hard_stop {
        "HARD_STOP"
    } else if trailing_stop {
        "TRAILING_STOP"
    } else if profit {
        "TP"
    } else if funding_due {
        if s.funding_capture {
            "FUNDING_CAPTURE_COMPLETE"
        } else {
            "FUNDING_BOUNDARY"
        }
    } else {
        "TIME_STOP"
    };
    let already_closing = t.state == "CLOSING" && t.reason.as_deref() == Some(reason);
    if !already_closing {
        j.state(t.id, "CLOSING", reason).await?;
    }
    // Exit starts only once. Partial closes remain journaled and only residuals are submitted.
    // A profitable timeout exits at bounded IOC prices instead of paying market
    // slippage; everything else is an emergency.
    let emergency = closing
        || hard_stop
        || trailing_stop
        || funding_due
        || (timed && !(profitable_timeout && have_exit_quotes));
    // Persist the triggering quote alongside the existing send intent.
    // Logs and the rolling shadow database may expire before later review.
    let source = if have_exit_quotes {
        "L2"
    } else if exit_prices.is_some() {
        "L1"
    } else {
        "unavailable"
    };
    let mut decision = serde_json::json!({
        "reason": reason, "source": source, "quote_ms": quote_ms,
        "net_pct": exit_net_pct, "worst_pct": worst_exit_net_pct, "stop_pct": stop_pct,
        "price_a": exit_prices.map(|(a, _)| a), "price_b": exit_prices.map(|(_, b)| b),
        "mark_fee_rates": [mark_a, mark_b],
        "worst_a": quotes.map(|(a, _)| a.worst_price),
        "worst_b": quotes.map(|(_, b)| b.worst_price),
        "hard_stop_pct": t.plan.settings.hard_stop_percent, "emergency": emergency,
    });
    exit_marks::attach_to_decision(history.as_ref(), &mut decision);
    let decision = decision.to_string();
    let mut legs = vec![
        ("A", a.remaining(), quotes.map(|(qa, _)| qa.worst_price)),
        ("B", b.remaining(), quotes.map(|(_, qb)| qb.worst_price)),
    ];
    legs.sort_by_key(|(leg, _, _)| {
        let exchange = if *leg == "A" { &s.exchange_a } else { &s.exchange_b };
        std::cmp::Reverse(super::utils::liquidity_rank(exchange))
    });
    let mut close_orders = Vec::with_capacity(2);
    let mut waiting = false;
    for (leg, qty, px) in legs {
        let a_leg = leg == "A";
        let step = if a_leg { s.mult_a } else { s.mult_b };
        let observed = if now_ms() - t.created_ms >= 10_000 {
            super::account_monitor::observed_remaining(
                ctx,
                if a_leg { &s.exchange_a } else { &s.exchange_b },
                &s.pair,
                step,
                if a_leg { !s.is_a_higher } else { s.is_a_higher },
                t.created_ms + 10_000,
                first_exit_entry_ms(&t, &orders, leg),
            )
        } else {
            None
        };
        let owned = qty;
        let qty = exit_quantity(&orders, leg, step, owned, observed);
        if qty <= 1e-9 {
            // A zero account snapshot cannot replace a missing ledger fill.
            waiting |= owned > 1e-9;
            continue;
        }
        let limit = if emergency { 0.0 } else { px.unwrap_or(0.0) };
        if !emergency && limit <= 0.0 {
            continue;
        }
        let exchange = if a_leg { &s.exchange_a } else { &s.exchange_b };
        if wait_after_rejection(last_rejected_exit(&orders, leg), now_ms(), || {
            exit_lane_ready(exchange)
        }) {
            waiting = true;
            continue;
        }
        close_orders.push(request(&t, leg, qty, limit, true));
    }
    // Keep the durable decision in both intents, but defer diagnostic
    // output until after both dispatches. A blocked logger must not hold
    // either order between the quote and the connector.
    let log_decision = (t.state == "OPEN").then(|| decision.clone());
    let starts = [AtomicU64::new(0), AtomicU64::new(0)];
    let offsets = &starts;
    let quote_to_prepare_us = quote_clock.elapsed().as_micros();
    let dispatched = dispatch_exit_batch(j, &close_orders, Some(decision), |order| async move {
        let leg = usize::from(order.leg == "B");
        offsets[leg].store(quote_clock.elapsed().as_nanos() as u64, Ordering::Relaxed);
        dispatch_prepared(j, order, http, keys, None).await
    })
    .await;
    if let Some(decision) = log_decision {
        let offset = |leg: usize| {
            let ns = starts[leg].load(Ordering::Relaxed);
            (ns != 0).then_some(ns / 1_000)
        };
        tracing::info!(
            id = t.id, quote_to_prepare_us = %quote_to_prepare_us,
            quote_to_start_a_us = ?offset(0), quote_to_start_b_us = ?offset(1),
            quote_to_join_us = %quote_clock.elapsed().as_micros(),
            decision = %decision, "[managed] exit_decision"
        );
    }
    dispatched?;
    // A disconnected lane must not generate a fresh intent and a FULL
    // transaction every 10 ms. Always project a newly flat position, even
    // when the final fill arrived by reconciliation and no send was needed.
    let updated = if waiting && close_orders.is_empty() && already_closing && !had_pending {
        orders
    } else {
        let updated = j.orders(t.id).await?;
        j.project(&t, &updated, true).await?;
        updated
    };
    let flat = aggregate(&updated, "A").remaining() <= 1e-9
        && aggregate(&updated, "B").remaining() <= 1e-9
        && updated.iter().all(|o| o.observation.state.terminal());
    if flat {
        EXIT_STALL_SINCE.get_or_init(DashMap::new).remove(&t.id);
        if a.opened + b.opened > 0.0 {
            let net = flat_net_estimate(s.is_a_higher, &updated, |exchange| {
                super::utils::get_exchange_fee(exchange, &s.pair, 0.001, ctx)
            });
            let effect = close_effect(reason, net);
            let delay = close_delay(reason, effect);
            ctx.pair_cooldown.insert(s.pair.clone(), now_ms() + delay);
            match effect {
                CloseEffect::Profit => ctx.consecutive_failures.store(0, Ordering::Release),
                CloseEffect::Neutral => {}
                CloseEffect::Failure => {
                    let n = ctx.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
                    if n >= 5 {
                        kill(
                            ctx,
                            j,
                            "Five failed/risk exits; inspect ledger before resuming".into(),
                        )
                        .await;
                    }
                }
            }
        }
    } else {
        // Not flat after a close attempt: if this persists, the exchange and
        // the ledger disagree (rejected reduce-only, residual below min size,
        // or a position closed externally). Halt entries so an operator
        // reconciles instead of looping silently forever.
        let since = *EXIT_STALL_SINCE
            .get_or_init(DashMap::new)
            .entry(t.id)
            .or_insert_with(now_ms);
        let rejected_residual = ["A", "B"].iter().any(|leg| {
            last_rejected_exit(&updated, leg).is_some()
                && aggregate(&updated, leg).remaining() > 1e-9
        });
        // CLOSING already vetoes new entries. For a terminal rejection,
        // measure persistence from the first stalled close, independently
        // of the age of the position. Unknown orders keep their own gate.
        let now = now_ms();
        if exit_stall_requires_halt(now.saturating_sub(since), rejected_residual)
            && !ctx.is_killed.load(Ordering::Acquire)
        {
            let alert = if rejected_residual {
                format!("Trade {} has a rejected close with remaining exposure, entries paused", t.id)
            } else {
                format!("Trade {} still has remaining exposure after {}s", t.id, (now - since) / 1000)
            };
            kill(ctx, j, alert).await;
        }
    }
    Ok(())
}

#[cfg(test)]
mod transport_tests {
    use super::*;

    #[tokio::test]
    async fn entry_finishing_between_snapshot_and_wait_wakes_the_supervisor_once() {
        use futures_util::FutureExt;
        let ctx = Arc::new(EngineContext::default());
        let guard = claim(&ctx, 42).unwrap();
        // The previous snapshot saw the entry while dispatch still owned it.
        assert!(claim(&ctx, 42).is_none());
        guard.finish_entry();
        let wait = || wait_for_supervisor_tick(&ctx, std::time::Duration::from_secs(60));
        assert!(wait().now_or_never().is_some());
        drop(claim(&ctx, 42).unwrap());
        assert!(wait().now_or_never().is_none());
    }

    #[tokio::test]
    async fn stale_closing_snapshot_cannot_count_a_finished_hard_stop_twice() {
        let j = journal().await;
        let id = j
            .reserve(crate::engine::journal::tests::plan())
            .await
            .unwrap()
            .unwrap();
        let ctx = Arc::new(EngineContext::default());
        ctx.consecutive_failures.store(3, Ordering::Release);
        let owner = claim(&ctx, id).unwrap();
        j.state(id, "CLOSING", "HARD_STOP").await.unwrap();
        let closing = j.active().await.unwrap().remove(0);
        for reduce in [false, true] {
            let pair = [
                request(&closing, "A", 10.0, 1.0, reduce),
                request(&closing, "B", 10.0, 1.1, reduce),
            ];
            j.prepare_batch_for_send(&pair, None).await.unwrap();
            for o in &pair {
                let fill = OrderObservation {
                    order_id: Some(o.request.client_id.clone()),
                    state: OrderState::Filled,
                    filled_quantity: o.request.quantity,
                    average_price: Some(o.request.limit_price),
                    fee: Some(0.01),
                };
                j.observe(o, fill).await.unwrap();
            }
        }
        // All receipts are already terminal. Neither pass needs a connector.
        let keys = ExchangeKeys {
            gate_key: String::new(),
            gate_secret: String::new(),
            kucoin_key: String::new(),
            kucoin_secret: String::new(),
            kucoin_passphrase: String::new(),
            binance_key: String::new(),
            binance_secret: String::new(),
            bybit_key: String::new(),
            bybit_secret: String::new(),
            bitget_key: String::new(),
            bitget_secret: String::new(),
            bitget_passphrase: String::new(),
            bingx_key: String::new(),
            bingx_secret: String::new(),
            bitmex_key: String::new(),
            bitmex_secret: String::new(),
            ascendex_key: String::new(),
            ascendex_secret: String::new(),
            xt_key: String::new(),
            xt_secret: String::new(),
            toobit_key: String::new(),
            toobit_secret: String::new(),
        };
        let prices = PriceMap::default();
        let http = Client::new();
        let stale = j.active().await.unwrap().remove(0);
        manage(closing, &j, &http, &keys, &prices, &ctx, None)
            .await
            .unwrap();
        assert!(j.active().await.unwrap().is_empty());
        assert_eq!(ctx.consecutive_failures.load(Ordering::Acquire), 4);
        let deadline = *ctx.pair_cooldown.get("TESTUSDT").unwrap();
        drop(owner);

        let _supervisor = claim(&ctx, id).unwrap();
        manage(stale, &j, &http, &keys, &prices, &ctx, None)
            .await
            .unwrap();
        assert_eq!(ctx.consecutive_failures.load(Ordering::Acquire), 4);
        assert!(!ctx.is_killed.load(Ordering::Acquire));
        assert_eq!(*ctx.pair_cooldown.get("TESTUSDT").unwrap(), deadline);
        assert_eq!(j.orders(id).await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn completed_entry_interrupts_an_active_wait_and_periodic_ticks_continue() {
        use std::time::Duration;
        let ctx = Arc::new(EngineContext::default());
        let wait = wait_for_supervisor_tick(&ctx, Duration::from_secs(60));
        tokio::pin!(wait);
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        claim(&ctx, 42).unwrap().finish_entry();
        assert!(futures_util::poll!(wait.as_mut()).is_ready());
        tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_supervisor_tick(&ctx, Duration::ZERO),
        )
        .await
        .unwrap();
    }

    #[test]
    fn entry_fees_must_cover_the_position_and_exit_window() {
        let now = 5_000_000;
        let coverage = entry_fee_coverage_ms(600_000);
        assert_eq!(coverage, 610_000);
        let boundary = now - FEE_TTL_MS + coverage;
        assert!(fee_covers_window(boundary, now, coverage));
        assert!(!fee_covers_window(boundary, now + 1, coverage));
        // A fee-only inquiry can reuse this rate. An entry cannot.
        assert!(fee_covers_window(now - FEE_TTL_MS, now, 0));
        assert!(!fee_covers_window(now - FEE_TTL_MS, now, coverage));
        for stamp in [0, -1, now + 1, now - FEE_TTL_MS - 1] {
            assert!(!fee_covers_window(stamp, now, 0));
        }
        for holding in [0, -1, FEE_TTL_MS, i64::MAX] {
            assert_eq!(entry_fee_coverage_ms(holding), FEE_TTL_MS / 2);
            assert!(fee_covers_window(now, now, entry_fee_coverage_ms(holding)));
        }
    }

    #[test]
    fn reserved_preflight_refreshes_fees_expiring_before_the_retry() {
        let now = 5_000_000;
        let retry_at = now + CANDIDATE_PREWARM_RETRY_MS;
        let entry = entry_fee_coverage_ms(600_000);
        let preflight = preflight_fee_coverage_ms(entry, now, retry_at);
        let stamp_a = now - FEE_TTL_MS + entry - 1;
        let stamp_b = stamp_a + 19;
        assert!(!fee_covers_window(stamp_a, now, entry));
        assert!(fee_covers_window(stamp_b, now, entry));
        assert!(!fee_covers_window(stamp_b, now + 19, entry));
        // Both are renewed in one slot. An entry still uses the original TTL.
        for stamp in [stamp_a, stamp_b] {
            assert!(!fee_covers_window(stamp, now, preflight));
        }
        let boundary = retry_at - FEE_TTL_MS + entry;
        for at in [now, now + 4_999, retry_at] {
            let required = preflight_fee_coverage_ms(entry, at, retry_at);
            assert!(fee_covers_window(boundary, at, required));
            assert!(!fee_covers_window(boundary - 1, at, required));
        }
        assert_eq!(preflight_fee_coverage_ms(entry, retry_at + 1, retry_at), entry);
        assert_eq!(preflight_fee_coverage_ms(entry, now - 1, retry_at), preflight);
    }

    #[test]
    fn schedule_renewal_before_a_valid_fee_expires_during_entry_confirmation() {
        let now = 5_000_000;
        let retry = now + CANDIDATE_PREWARM_RETRY_MS;
        let holding = 600_000;
        let entry = entry_fee_coverage_ms(holding);
        let stamp = now - FEE_TTL_MS + entry + 350;
        let required = |at| CandidateTask::RenewFees.fee_coverage(holding, at, retry);

        // Valid now, but the old rate will fail the 500 ms check.
        assert!(fee_covers_window(stamp, now + 350, entry));
        assert!(!fee_covers_window(stamp, now + 500, entry));
        assert!(!fee_covers_window(stamp, now, required(now)));
        assert!(!fee_covers_window(stamp, now + 100, required(now + 100)));
        assert!(fee_covers_window(now + 200, now + 500, entry));
        assert_eq!(CandidateTask::ProbeFees.fee_coverage(holding, now, retry), 0);
        assert_eq!(CandidateTask::ProbeEmaFees.fee_coverage(holding, now, retry), required(now));
        assert!(CandidateTask::ProbeEmaFees.fees_only());
        assert_eq!(CandidateTask::ProbeEmaFees.fee_metric(), Some("ema_fee_probes_total"));
        assert_eq!(CandidateTask::ProbeFees.fee_metric(), Some("funding_fee_probes_total"));
        assert_eq!(CandidateTask::Full.fee_metric(), None);
        assert_eq!(CandidateTask::Full.fee_coverage(holding, now, retry), required(now));
        assert!(CandidateTask::RenewFees.fees_only());
        assert!(!CandidateTask::Full.fees_only());

        // Queueing the fetch must not push its deadline forward a second time.
        let boundary = retry - FEE_TTL_MS + entry;
        for at in [now, now + 100, retry] {
            assert!(fee_covers_window(boundary, at, required(at)));
            assert!(!fee_covers_window(boundary - 1, at, required(at)));
        }
    }

    #[test]
    fn idle_fee_renewal_covers_either_venue_only_before_expiry() {
        let ctx = EngineContext::default();
        let now = 5_000_000;
        let holding = 600_000;
        let expiry = now - FEE_TTL_MS + entry_fee_coverage_ms(holding);
        let pair = "TESTUSDT";
        let venues = ["binance", "kucoin"];
        let due = || fee_renewal_due(&ctx, venues, pair, holding, now);
        assert!(!due());
        for ex in venues {
            let key = super::super::utils::exchange_pair_key(ex, pair);
            let boundary = expiry + CANDIDATE_PREWARM_RETRY_MS;
            for (stamp, expected) in [
                (expiry - 1, false), (expiry, true), (boundary - 1, true),
                (boundary, false), (now + 1, false), (now, false),
            ] {
                ctx.fee_updated_ms.insert(key.clone(), stamp);
                assert_eq!(due(), expected);
            }
        }
    }

    #[test]
    fn full_preflight_requires_both_fee_rates_to_survive_the_hold() {
        let ctx = EngineContext::default();
        let now = now_ms();
        let pair = "TESTUSDT";
        let ready = |coverage| candidate_is_prepared(
            "binance", "kucoin", pair, 2.0, coverage, &ctx,
        );
        let coverage = entry_fee_coverage_ms(600_000);
        for (ex, rate) in [("binance", 0.0005), ("kucoin", 0.0006)] {
            let key = super::super::utils::exchange_pair_key(ex, pair);
            ctx.fee_rates.insert(key.clone(), rate);
            ctx.fee_updated_ms.insert(key.clone(), now);
            ctx.funding_rates.insert(key, crate::state::FundingInfo {
                rate: 0.0, next_ts: now + 3_600_000, fetched_at: now,
            });
            ctx.leverage_set.insert(leverage_cache_key(ex, pair, 2.0), true);
            ctx.open_orders_clear_ms.insert(open_orders_cache_key(ex, pair), now);
        }
        assert!(ready(coverage));
        for ex in ["binance", "kucoin"] {
            let key = super::super::utils::exchange_pair_key(ex, pair);
            ctx.fee_updated_ms.insert(key.clone(), now - FEE_TTL_MS + 60_000);
            assert!(ready(0));
            assert!(!ready(coverage));
            ctx.fee_updated_ms.insert(key, now);
            assert!(ready(coverage));
        }
    }

    fn scanner_preflight_without_open_orders() -> (EngineContext, Plan) {
        let ctx = EngineContext::default();
        let mut plan = crate::engine::journal::tests::plan();
        plan.signal.exchange_a = "kucoin".into();
        plan.signal.direction = "binance>kucoin".into();
        plan.settings.leverage = 3;
        plan.settings.max_holding_time_ms = 600_000;
        let pair = &plan.signal.pair;
        let now = now_ms();
        for (ex, rate) in [("binance", 0.0005), ("kucoin", 0.0006)] {
            let key = super::super::utils::exchange_pair_key(ex, pair);
            ctx.fee_rates.insert(key.clone(), rate);
            ctx.fee_updated_ms.insert(key.clone(), now);
            ctx.funding_rates.insert(
                key,
                crate::state::FundingInfo {
                    rate: 0.0,
                    next_ts: now + 3_600_000,
                    fetched_at: now,
                },
            );
            ctx.leverage_set
                .insert(leverage_cache_key(ex, pair, 3.0), true);
        }
        (ctx, plan)
    }

    #[test]
    fn scanner_preflight_requires_two_current_open_order_verdicts() {
        let (ctx, plan) = scanner_preflight_without_open_orders();
        let ready = || entry_prepared(&ctx, &plan.signal, &plan.settings);
        let a = open_orders_cache_key(&plan.signal.exchange_a, &plan.signal.pair);
        let b = open_orders_cache_key(&plan.signal.exchange_b, &plan.signal.pair);
        assert!(!ready());
        ctx.open_orders_clear_ms.insert(a.clone(), now_ms());
        assert!(!ready());
        ctx.open_orders_clear_ms.insert(b.clone(), now_ms());
        assert!(ready());
        for key in [a, b] {
            ctx.open_orders_clear_ms
                .insert(key.clone(), now_ms() - OPEN_ORDERS_CLEAR_TTL_MS - 1);
            assert!(!ready());
            ctx.open_orders_clear_ms.insert(key, now_ms());
            assert!(ready());
        }
        let mut other = plan.settings.clone();
        other.leverage += 1;
        assert!(!entry_prepared(&ctx, &plan.signal, &other));
    }

    #[test]
    fn scanner_preflight_requires_valid_fees_covering_the_requested_hold_on_both_legs() {
        let (ctx, plan) = scanner_preflight_without_open_orders();
        let ready = || entry_prepared(&ctx, &plan.signal, &plan.settings);
        let mut shorter = plan.settings.clone();
        shorter.max_holding_time_ms = 60_000;
        for ex in ["binance", "kucoin"] {
            ctx.open_orders_clear_ms
                .insert(open_orders_cache_key(ex, &plan.signal.pair), now_ms());
        }
        assert!(ready());
        for ex in ["binance", "kucoin"] {
            let key = super::super::utils::exchange_pair_key(ex, &plan.signal.pair);
            let (_, fee) = ctx.fee_rates.remove(&key).unwrap();
            assert!(!ready());
            for invalid in [f64::NAN, -0.0001, 0.0101] {
                ctx.fee_rates.insert(key.clone(), invalid);
                assert!(!ready());
            }
            ctx.fee_rates.insert(key.clone(), fee);
            assert!(ready());
            ctx.fee_updated_ms.remove(&key);
            assert!(!ready());
            // Enough for the shorter hold, but not for a ten-minute hold plus exit.
            ctx.fee_updated_ms
                .insert(key.clone(), now_ms() - FEE_TTL_MS + 605_000);
            assert!(entry_prepared(&ctx, &plan.signal, &shorter));
            assert!(!ready());
            ctx.fee_updated_ms.insert(key, now_ms());
            assert!(ready());
        }
    }

    #[test]
    fn pending_top_candidate_leaves_the_next_tick_available_to_another_pair() {
        use super::PrewarmDecision::{Busy, Next, Start};
        let lane = Mutex::default();
        let reserve = |pair: &str, now| {
            reserve_candidate(&lane, "binance", "kucoin", pair, 2.0, false, now)
        };
        let Start(a) = reserve("AUSDT", 10_000) else { panic!("first slot") };
        assert!(matches!(reserve("BUSDT", 10_000), Busy));
        assert!(matches!(reserve("BUSDT", 10_999), Busy));

        // A remains first in the new tick's ranking while its HTTP calls run.
        assert!(matches!(reserve("AUSDT", 11_000), Next));
        let Start(b) = reserve("BUSDT", 11_000) else { panic!("second slot") };
        assert!(matches!(reserve("CUSDT", 12_000), Busy));
        drop(a);
        assert!(matches!(reserve("AUSDT", 12_001), Next));
        let Start(c) = reserve("CUSDT", 12_001) else { panic!("released slot") };
        drop((b, c));
        assert!(matches!(reserve("AUSDT", 14_999), Next));
        assert!(matches!(reserve("AUSDT", 15_000), Start(_)));
    }

    #[test]
    fn fee_probe_and_full_preflight_exclude_each_other_even_across_ticks() {
        use super::PrewarmDecision::{Next, Start};
        let lane = Mutex::default();
        let reserve = |fees_only, now| {
            reserve_candidate(&lane, "binance", "kucoin", "AUSDT", 2.0, fees_only, now)
        };
        let Start(probe) = reserve(true, 10_000) else { panic!("fee probe") };
        assert!(matches!(reserve(false, 11_000), Next));
        // Dropping an unpolled task releases the pair. A probe doesn't consume
        // the five-second retry window for a full preflight.
        drop(async move {
            let _slot = probe;
        });
        let Start(full) = reserve(false, 11_001) else { panic!("full preflight") };
        assert!(matches!(reserve(true, 16_000), Next));
        drop(full);
        assert!(matches!(reserve(true, 16_001), Start(_)));
    }

    #[test]
    fn reversed_venues_share_the_preflight_retry_clock() {
        use super::PrewarmDecision::{Next, Start};
        let lane = Mutex::default();
        let reserve = |a, b, now| reserve_candidate(&lane, a, b, "BTCUSDT", 2.0, false, now);
        assert!(matches!(reserve("kucoin", "binance", 10_000), Start(_)));
        assert!(matches!(reserve("binance", "kucoin", 14_999), Next));
        assert!(matches!(reserve("binance", "kucoin", 15_000), Start(_)));
    }

    #[test]
    fn open_order_verdict_ages_from_request_and_fails_closed() {
        let ctx = EngineContext::default();
        let record = |at, response| {
            record_open_order_check(&ctx, "binance", "BTCUSDT", 10_000, at, response)
        };
        let clear = |at| open_orders_are_clear(&ctx, "binance", "BTCUSDT", at);
        for (at, result) in [
            (9_999, Ok(true)),
            (15_001, Ok(true)),
            (10_400, Ok(false)),
            (10_400, Err("lookup failed".into())),
        ] {
            record(10_350, Ok(true)).unwrap();
            assert!(clear(15_000));
            assert!(!clear(15_001));
            assert!(record(at, result).is_err());
            assert!(!clear(10_400));
        }
    }

    #[test]
    fn hot_path_requires_a_fresh_open_order_clear_verdict() {
        let ctx = EngineContext::default();
        assert!(!open_orders_are_clear(&ctx, "binance", "BTCUSDT", 10_000));

        ctx.open_orders_clear_ms
            .insert("binance:BTCUSDT".into(), 5_000);
        assert!(open_orders_are_clear(&ctx, "binance", "BTCUSDT", 10_000));
        assert!(!open_orders_are_clear(&ctx, "binance", "BTCUSDT", 10_001));
        assert!(!open_orders_are_clear(&ctx, "binance", "BTCUSDT", 4_999));
    }

    #[test]
    fn risk_exits_quarantine_the_pair_longer_than_normal_exits() {
        assert_eq!(pair_cooldown_after_close("TP"), 60_000);
        assert_eq!(pair_cooldown_after_close("MANUAL_CLOSE"), 60_000);
        assert_eq!(pair_cooldown_after_close("FUNDING_CAPTURE_COMPLETE"), 60_000);
        assert_eq!(pair_cooldown_after_close("FUNDING_BOUNDARY"), 60_000);
        assert_eq!(pair_cooldown_after_close("HARD_STOP"), 1_800_000);
        assert_eq!(pair_cooldown_after_close("HEDGE_UNAVAILABLE"), 1_800_000);
    }

    #[test]
    fn hard_stop_checks_the_same_loss_against_both_opening_values() {
        // Same net loss and same pair, different order of venue records.
        // For 18 units the loss is 0.39528% of the short and 0.40009% of the long.
        let short = 18.0 * 0.33967;
        let long = 18.0 * 0.33559;
        let gross = 18.0 * (0.33967 - 0.34025 + 0.33557 - 0.33559);
        let entry_fees = short * 0.0005 + long * 0.0006;
        let reserve = 18.0 * (0.34025 * 0.0005 + 0.33557 * 0.0006);
        let net = gross - entry_fees - reserve;
        let a = exit_percentages(net, short, long);
        let b = exit_percentages(net, long, short);
        assert!(a.net > -0.40 && b.net < -0.40);
        assert_eq!(a.stop, b.net);
        assert_eq!(a.stop, b.stop);
        assert!(hard_stop_reached(Some(a.stop), 0.4));
        assert!(hard_stop_reached(Some(b.stop), 0.4));
        // One tick cheaper on the buyback must keep both orderings open.
        let improved = net + 18.0 * 0.00001 * 1.0005;
        for (first, second) in [(short, long), (long, short)] {
            let mark = exit_percentages(improved, first, second);
            assert!(!hard_stop_reached(Some(mark.stop), 0.4));
        }
    }

    #[test]
    fn stop_basis_never_weakens_a_trigger_or_changes_the_profit_mark() {
        for a in [5.1_f64, 6.0, 6.9] {
            for b in [5.1, 6.0, 6.9] {
                for net in [-0.028, -0.024, -0.022, 0.0, 0.006, 0.008] {
                    let mark = exit_percentages(net, a, b);
                    assert_eq!(mark.net, net / a * 100.0);
                    assert_eq!(mark.stop, exit_percentages(net, b, a).stop);
                    assert_eq!(
                        hard_stop_reached(Some(mark.stop), 0.4),
                        net / a * 100.0 <= -0.4 || net / b * 100.0 <= -0.4
                    );
                }
            }
        }
        let profit = exit_percentages(0.006, 5.1, 6.9);
        assert!(profit.net >= 0.1 && profit.stop < 0.1);
        assert!(hard_stop_reached(Some(-0.4), 0.4));
        assert!(!hard_stop_reached(Some(-1.0), 0.0));
        assert!(!hard_stop_reached(None, 0.4));
    }

    #[test]
    fn stop_tickers_keep_exit_sides_and_reject_stale_or_missing_marks() {
        let prices = PriceMap::default();
        let publish = |name: &str, bid, ask, last_updated| {
            let ticker = shared::TickerData { bid, ask, last_updated, ..Default::default() };
            prices.insert(name.into(), [("XYZ".into(), ticker)].into());
        };
        let marks = |buy_a| stop_tickers(&prices, "XYZ", "a", "b", buy_a, || 12_999);
        publish("a", 1.0119, 1.0121, 10);
        assert!(marks(true).is_none());
        publish("b", 0.9999, 1.0001, 12);
        assert_eq!(marks(true), Some((1.0121, 0.9999)));
        assert_eq!(marks(false), Some((1.0119, 1.0001)));
        publish("a", 1.0119, 1.0121, 9);
        assert!(marks(true).is_none());
        publish("a", 1.0119, 1.0121, 12);
        publish("b", 0.9999, 1.0001, 9);
        assert!(marks(false).is_none());
        publish("b", f64::NAN, 1.0001, 12);
        assert!(marks(true).is_none());
    }

    #[test]
    fn armed_trailing_stop_never_sets_a_negative_net_floor() {
        assert!(!trailing_stop_reached(0.05, 0.60, 0.10, 1.0));
        assert!(trailing_stop_reached(-0.01, 0.60, 0.10, 1.0));
        assert!(trailing_stop_reached(0.29, 0.60, 0.10, 0.30));
        assert!(!trailing_stop_reached(-0.50, 0.05, 0.10, 0.30));
    }

    #[test]
    fn tighter_ioc_pair_keeps_both_directions_above_the_required_spread() {
        let profile = TradingSettings {
            min_entry_spread: 1.0, max_entry_spread: 5.0,
            min_structural_deviation: 0.35, hard_stop_percent: 0.0,
            ..Default::default()
        };
        let sell = super::super::book::DepthQuote { vwap: 101.05, worst_price: 101.05 };
        let buy = super::super::book::DepthQuote { vwap: 100.0, worst_price: 100.0 };
        for short_a in [true, false] {
            let books = super::super::scanner::EntryBooks {
                close_cross_cost_pct: 0.0,
                entry_a: if short_a { sell } else { buy },
                entry_b: if short_a { buy } else { sell },
                exit_a: None, exit_b: None, is_a_higher: short_a, quantity: 1.0,
            };
            let check = |a, b| entry_budget(
                &profile, books.spread_at(a, b), 0.0, 0.30, None, None, 0.0,
            );
            let half = check(books.entry_a.vwap, books.entry_b.vwap).unwrap() / 2.0;
            let (a, b, movement) = fit_entry_limits(
                &books, 0.0001, 0.0001, half, |a, b| check(a, b).map(|_| ()),
            ).unwrap();
            assert!((movement - 0.0125).abs() < 1e-10);
            assert!((books.spread_at(a, b) - 1.0247719035).abs() < 1e-8);
            let (sell_limit, buy_limit) = if short_a { (a, b) } else { (b, a) };
            assert!(sell_limit <= sell.worst_price && buy_limit >= buy.worst_price);
        }
    }

    #[test]
    fn two_level_buy_tightens_caps_only_after_the_full_vwap_stop_check() {
        let profile = TradingSettings {
            min_entry_spread: 1.0, max_entry_spread: 5.0,
            min_structural_deviation: 0.35, hard_stop_percent: 0.4,
            ..Default::default()
        };
        let quote = |vwap, worst_price| super::super::book::DepthQuote { vwap, worst_price };
        let books = super::super::scanner::EntryBooks {
            close_cross_cost_pct: 0.0,
            entry_a: quote(0.04051, 0.04051),
            entry_b: quote(0.0400608, 0.04007),
            exit_a: Some(quote(0.04052, 0.04052)),
            exit_b: Some(quote(0.04004, 0.04004)),
            is_a_higher: true, quantity: 150.0,
        };
        let check = |a, b, movement| entry_budget(
            &profile, books.spread_at(a, b), 0.1012, 0.30, None,
            books.liquidation_at(a, b, 0.0006, 0.0005), movement,
        );
        assert!(check(books.entry_a.vwap, books.entry_b.vwap, 0.05).is_ok());
        assert_eq!(check(0.04049, 0.04009, 0.0), Err("rejected_hard_stop_l2"));
        let (a, b, movement) = fit_entry_limits(
            &books, 0.00001, 0.00001, 0.05, |a, b| check(a, b, 0.0).map(|_| ()),
        ).unwrap();
        assert_eq!(movement, 0.025);
        assert!((a - 0.04050).abs() < 1e-12 && (b - 0.04008).abs() < 1e-12);
    }

    #[test]
    fn rounded_prices_cannot_miss_depth_or_change_during_serialization() {
        let quote = |price| super::super::book::DepthQuote { vwap: price, worst_price: price };
        for buy in [true, false] {
            assert!(reachable_entry_price(quote(100.005), 0.01, buy, 0.0).is_none());
            assert!(reachable_entry_price(quote(100.005), 0.01, buy, 0.01).is_some());
            assert!(reachable_entry_price(quote(0.123456789), 1e-9, buy, 0.0).is_none());
            assert!(reachable_entry_price(quote(0.04006), 0.00001, buy, 0.0).is_some());
            assert!(reachable_entry_price(quote(100.0), 0.0, buy, 0.0).is_none());
            for (price, tick) in [(1.048577, 1e-6), (10.4858, 1e-5)] {
                assert_eq!(reachable_entry_price(quote(price), tick, buy, 0.0), Some(price));
                for offset in [-0.0001, 0.0001] {
                    let off_grid = price + offset * tick;
                    assert!(reachable_entry_price(quote(off_grid), tick, buy, 0.0).is_none());
                    let limit = super::super::orders::bounded_price(off_grid, tick, buy);
                    assert!(if buy { limit <= off_grid } else { limit >= off_grid });
                }
            }
        }
    }

    #[test]
    fn rounded_ioc_limits_can_consume_more_than_the_vwap_edge() {
        let profile = TradingSettings {
            min_entry_spread: 1.0, max_entry_spread: 5.0,
            min_structural_deviation: 0.35, hard_stop_percent: 0.0,
            ..Default::default()
        };
        let sell = super::super::book::DepthQuote { vwap: 101.193, worst_price: 100.50 };
        let buy = super::super::book::DepthQuote { vwap: 100.007, worst_price: 100.70 };
        let budget = |a: f64, b: f64| entry_budget(
            &profile, (a - b) / b * 100.0, 0.0, 0.30, None, None, 0.0,
        );
        assert!(budget(sell.vwap, buy.vwap).is_ok());
        let a = super::super::orders::bounded_price(entry_ioc_limit(sell, false, 0.05), 0.01, false);
        let b = super::super::orders::bounded_price(entry_ioc_limit(buy, true, 0.05), 0.01, true);
        assert!((a - 100.45).abs() < 1e-8 && (b - 100.75).abs() < 1e-8);
        assert_eq!(budget(a, b), Err("rejected_entry_budget"));
        let books = super::super::scanner::EntryBooks {
            close_cross_cost_pct: 0.0,
            entry_a: sell, entry_b: buy, exit_a: None, exit_b: None,
            is_a_higher: true, quantity: 1.0,
        };
        // Even zero extra movement cannot skip the last consumed levels.
        assert_eq!(
            fit_entry_limits(&books, 0.01, 0.01, 0.05, |a, b| budget(a, b).map(|_| ())),
            Err("rejected_entry_budget"),
        );
    }

    #[test]
    fn capture_must_survive_the_same_stop_even_when_funding_covers_average_costs() {
        let profile = TradingSettings {
            hard_stop_percent: 0.4, max_entry_spread: 5.0,
            ..Default::default()
        };
        let check = |worst, movement| entry_budget(
            &profile, 0.15, 0.0, 0.30,
            super::super::scanner_common::FundingTerms::at(true, (0.00471143, 0.0), 1.0, 1.0),
            Some(super::super::scanner::Liquidation { average: -0.25, worst, worst_stop_pct: worst }), movement,
        );
        assert!(check(-0.26, 0.05).is_ok());
        assert_eq!(check(-0.32, 0.05), Err("rejected_hard_stop_l2"));
        assert!(check(-0.32, 0.0).is_ok());
        assert_eq!(check(-0.40, 0.0), Err("rejected_hard_stop_l2"));
    }

    #[test]
    fn entry_direction_confirmation_rejects_an_expanding_l2_spread() {
        assert!(entry_spread_is_widening(0.693082, 0.736672));
        assert!(!entry_spread_is_widening(0.736672, 0.693082));
        assert!(!entry_spread_is_widening(0.693082, 0.693082));
    }

    #[test]
    fn kucoin_depth_rechecks_contract_units_after_a_request() {
        let ctx = EngineContext::default();
        let k = "kucoin:GRIDUSDT";
        let approve = |step| {
            ctx.tick_sizes.insert(k.into(), 0.01);
            ctx.multipliers.insert(k.into(), step);
            ctx.specifications.insert(k.into(), super::super::specification::Specification {
                fetched_ms: 1_000, quantity_step: step, price_tick: 0.01,
                min_quantity: step, max_quantity: 1_000_000.0, min_notional: 0.0,
            });
        };
        approve(10.0);
        assert!(kucoin_depth_grid_matches(&ctx, k, 10.0, 1_010));
        ctx.specifications.remove(k);
        assert!(!kucoin_depth_grid_matches(&ctx, k, 10.0, 1_050));
        approve(100.0);
        assert!(!kucoin_depth_grid_matches(&ctx, k, 10.0, 1_100));
        assert!(kucoin_depth_grid_matches(&ctx, k, 100.0, 1_100));
        assert!(!kucoin_depth_grid_matches(&ctx, k, 100.0, 601_001));
    }

    #[test]
    fn prewarm_skips_a_usable_pro_book_and_keeps_the_fallback_threshold() {
        let ctx = EngineContext::default();
        let k = "kucoin:SKIPUSDT";
        assert!(kucoin_depth_needs_prewarm(&ctx, k, 10_000));
        ctx.l2_books.insert(k.into(), crate::state::L2Snapshot {
            kucoin_pro: true,
            kucoin_pro_sequence: 1,
            bids: vec![(1.0, 100.0)],
            asks: vec![(1.1, 100.0)],
            updated_ms: 9_250, received_ms: 9_300,
            ..Default::default()
        });
        assert!(!kucoin_depth_needs_prewarm(&ctx, k, 10_000));
        assert!(kucoin_depth_needs_prewarm(&ctx, k, 10_001));
        ctx.l2_books.get_mut(k).unwrap().received_ms = 0;
        assert!(kucoin_depth_needs_prewarm(&ctx, k, 9_750));
        ctx.l2_books.get_mut(k).unwrap().received_ms = 9_300;
        {
            let mut fallback = ctx.l2_books.get_mut(k).unwrap();
            fallback.kucoin_pro = false;
            fallback.kucoin_pro_sequence = 0;
        }
        assert!(kucoin_depth_needs_prewarm(&ctx, k, 10_000));
        assert!(!kucoin_depth_needs_prewarm(&ctx, k, 9_750));
    }

    #[test]
    fn diagnostics_cannot_occupy_the_last_candidate_request_slot() {
        use DepthPurpose::*;
        assert!(Diagnostic.has_capacity(0) && Candidate.has_capacity(0));
        assert!(!Diagnostic.has_capacity(1));
        assert!(Candidate.has_capacity(1));
        assert!(!Diagnostic.has_capacity(2) && !Candidate.has_capacity(2));
    }

    #[test]
    fn only_depth_work_skipped_before_io_releases_the_interval() {
        for interval in [BINANCE_DEPTH_PREWARM_INTERVAL_MS, KUCOIN_DEPTH_PREWARM_INTERVAL_MS] {
            let now = 10_000;
            let last = AtomicI64::new(now - interval);
            let inflight = DashSet::new();
            let a = DepthReservation::reserve(&last, now - interval, now, &inflight, "A").unwrap();
            assert!(!a.start_if_needed(false)); // stream caught up before the fetch
            inflight.remove("A");
            let previous = last.load(Ordering::Acquire);
            assert_eq!(previous, now - interval);
            let sent = now + 5;
            let b = DepthReservation::reserve(&last, previous, sent, &inflight, "B").unwrap();
            assert!(b.start_if_needed(true));
            inflight.remove("B"); // success and failure both keep the interval
            assert_eq!(last.load(Ordering::Acquire), sent);
        }
    }

    #[test]
    fn depth_reservation_races_preserve_the_existing_pair_and_newer_request() {
        let last = AtomicI64::new(10_000);
        let inflight = DashSet::new();
        inflight.insert("A".to_owned());
        assert!(DepthReservation::reserve(&last, 10_000, 11_000, &inflight, "A").is_none());
        assert!(inflight.contains("A"));
        assert_eq!(last.load(Ordering::Acquire), 10_000);
        inflight.remove("A");
        let a = DepthReservation::reserve(&last, 10_000, 11_000, &inflight, "A").unwrap();
        assert!(DepthReservation::reserve(&last, 10_000, 12_000, &inflight, "B").is_none());
        assert!(!inflight.contains("B"));
        let b = DepthReservation::reserve(&last, 11_000, 12_000, &inflight, "B").unwrap();
        assert!(b.start_if_needed(true));
        assert!(!a.start_if_needed(false));
        assert_eq!(last.load(Ordering::Acquire), 12_000);
    }

    #[test]
    fn overlapping_unsent_depth_requests_leave_no_delay_in_either_order() {
        for oldest_first in [false, true] {
            let last = AtomicI64::new(10_000);
            let inflight = DashSet::new();
            let a = DepthReservation::reserve(&last, 10_000, 11_000, &inflight, "A").unwrap();
            let b = DepthReservation::reserve(&last, 11_000, 12_000, &inflight, "B").unwrap();
            let (first, second) = if oldest_first { (a, b) } else { (b, a) };
            assert!(!first.start_if_needed(false));
            assert!(!second.start_if_needed(false));
            assert!(12_000 - last.load(Ordering::Acquire) >= KUCOIN_DEPTH_PREWARM_INTERVAL_MS);
        }
    }

    #[test]
    fn only_two_stale_speculative_responses_defer_a_refresh() {
        use DepthPurpose::*;
        let stale = "Stale Binance depth snapshot: 978ms";
        let other = "Stale Binance depth snapshot: 1212ms";
        assert!(record_stale_binance_refresh(NearEntry, stale, other));
        assert!(record_stale_binance_refresh(Diagnostic, stale, other));
        assert!(!record_stale_binance_refresh(Candidate, stale, other));
        for error in [
            "Binance 429 rate limit hit",
            "Stale Binance depth snapshot: -1ms",
            "Stale Binance depth snapshot: 750ms",
            "Binance public depth request failed",
            "WS depth fallback skipped: Binance weight 2200/2400 too high",
        ] {
            for purpose in [NearEntry, Diagnostic] {
                assert!(!record_stale_binance_refresh(purpose, stale, error));
                assert!(!record_stale_binance_refresh(purpose, error, stale));
            }
        }
        assert!(NearEntry.has_capacity(1) && !NearEntry.has_capacity(2));
    }

    #[test]
    fn diagnostic_staleness_only_defers_an_unchanged_diagnostic_repeat() {
        use DepthPurpose::*;
        let start = std::time::Instant::now();
        for (new_tick, new_book, elapsed_ms) in [
            (Some(2), Some(1), 5), (Some(1), Some(2), 5), (Some(1), Some(1), 600),
        ] {
            let mut recent = vec![StaleBinanceRefresh {
                pair: "A".into(), purpose: Diagnostic, ticker_ms: Some(1),
                book_ms: Some(1), failed_at: start,
            }];
            let mut blocked = |pair: &str, purpose, t, b, ms| {
                defer_same_binance_refresh(
                    &mut recent, pair, purpose, t, b, start + std::time::Duration::from_millis(ms),
                )
            };
            assert!(blocked("A", Diagnostic, Some(1), Some(1), 1));
            assert!(!blocked("A", NearEntry, Some(1), Some(1), 2));
            assert!(!blocked("A", Candidate, Some(1), Some(1), 3));
            assert!(!blocked("B", Diagnostic, Some(1), Some(1), 4));
            assert!(blocked("A", Diagnostic, Some(1), Some(1), elapsed_ms - 1));
            assert!(!blocked("A", Diagnostic, new_tick, new_book, elapsed_ms));
            assert!(recent.is_empty());
        }
    }

    #[test]
    fn quiet_binance_pair_yields_to_others_and_retries_on_either_new_source() {
        use DepthPurpose::*;
        let start = std::time::Instant::now();
        let after = |ms| start + std::time::Duration::from_millis(ms);
        for (ticker, book) in [(Some(2), Some(1)), (Some(1), Some(2))] {
            let mut recent = vec![StaleBinanceRefresh {
                pair: "A".into(), purpose: NearEntry, ticker_ms: Some(1), book_ms: Some(1), failed_at: start,
            }];
            let mut blocked = |pair: &str, purpose, t, b, ms| {
                defer_same_binance_refresh(&mut recent, pair, purpose, t, b, after(ms))
            };
            assert!(blocked("A", NearEntry, Some(1), Some(1), 1));
            assert!(!blocked("B", NearEntry, Some(1), Some(1), 2));
            assert!(!blocked("A", Candidate, Some(1), Some(1), 3));
            assert!(blocked("A", Diagnostic, Some(1), Some(1), 4));
            assert!(!blocked("A", NearEntry, ticker, book, 5));
            assert!(recent.is_empty());
        }
        let mut recent = vec![StaleBinanceRefresh {
            pair: "A".into(), purpose: NearEntry, ticker_ms: None, book_ms: None, failed_at: start,
        }];
        assert!(defer_same_binance_refresh(&mut recent, "A", NearEntry, None, None, after(599)));
        assert!(!defer_same_binance_refresh(&mut recent, "A", NearEntry, None, None, after(600)));
        assert!(recent.is_empty());
        for purpose in [NearEntry, Diagnostic] {
            for (ticker, book) in [(Some(1), None), (None, Some(1))] {
                recent.push(StaleBinanceRefresh {
                    pair: "A".into(), purpose, ticker_ms: None, book_ms: None, failed_at: start,
                });
                assert!(!defer_same_binance_refresh(&mut recent, "A", purpose, ticker, book, after(1)));
                assert!(recent.is_empty());
            }
        }
    }

    #[test]
    fn binance_public_depth_errors_use_bounded_labels_and_signed_ages() {
        let classify = binance_depth_failure_reason;
        assert_eq!(classify("Stale Binance depth snapshot: 751ms"), ("stale", Some(751)));
        assert_eq!(classify("Stale Binance depth snapshot: -1ms"), ("future", None));
        assert_eq!(classify("Binance 429 rate limit hit"), ("limited", None));
        assert_eq!(classify("Binance public WS depth returned status Some(429): error"), ("limited", None));
        assert_eq!(classify("Binance public WS depth request failed: closed"), ("transport", None));
        assert_eq!(classify("Binance public depth returned HTTP 502"), ("status", None));
        assert_eq!(classify("unknown error: 801ms"), ("other", None));
    }

    #[test]
    fn candidate_depth_prewarm_starts_before_execution_freshness_expires() {
        assert!(!execution_depth_needs_prewarm(Some(9_500), 10_000));
        assert!(execution_depth_needs_prewarm(Some(9_499), 10_000));
        assert!(execution_depth_needs_prewarm(None, 10_000));
        assert!(execution_depth_needs_prewarm(Some(11_001), 10_000));
    }

    #[test]
    fn binance_candidate_depth_lane_is_fast_but_rate_bounded() {
        const DEPTH_LIMIT_FIVE_WEIGHT: i64 = 2;
        let requests_per_minute = 60_000 / BINANCE_DEPTH_PREWARM_INTERVAL_MS;
        assert!(
            requests_per_minute * DEPTH_LIMIT_FIVE_WEIGHT <= 600,
            "candidate recovery must preserve REST headroom"
        );
        assert!(
            BINANCE_DEPTH_PREWARM_INTERVAL_MS * 3 < 750,
            "three qualified candidates must fit inside the execution freshness window"
        );
    }

    #[test]
    fn kucoin_stale_depth_error_preserves_rejected_book_age() {
        assert_eq!(
            kucoin_stale_depth_age_ms("Stale KuCoin public depth snapshot: 2431ms"),
            Some(2_431),
        );
        assert_eq!(kucoin_stale_depth_age_ms("request failed"), None);
    }

    #[test]
    fn kucoin_depth_retry_uses_stale_age_without_starving_other_pairs() {
        assert_eq!(kucoin_depth_prewarm_retry_ms(None), 5_000);
        assert_eq!(kucoin_depth_prewarm_retry_ms(Some(2_431)), 5_000);
        assert_eq!(kucoin_depth_prewarm_retry_ms(Some(8_000)), 8_000);
        assert_eq!(kucoin_depth_prewarm_retry_ms(Some(90_000)), 30_000);
    }

    #[test]
    fn entry_ioc_limit_reaches_the_last_consumed_depth_level() {
        let buy = crate::engine::book::DepthQuote {
            vwap: 101.0,
            worst_price: 102.0,
        };
        let sell = crate::engine::book::DepthQuote {
            vwap: 99.0,
            worst_price: 98.0,
        };
        assert_eq!(entry_ioc_limit(buy, true, 0.0), 102.0);
        assert_eq!(entry_ioc_limit(sell, false, 0.0), 98.0);
        assert!(entry_ioc_limit(buy, true, 0.05) > buy.worst_price);
        assert!(entry_ioc_limit(sell, false, 0.05) < sell.worst_price);
    }

    struct LostAck {
        submits: std::sync::atomic::AtomicU32,
    }
    #[async_trait::async_trait]
    impl OrderTransport for LostAck {
        async fn submit(&self, _: &OrderRequest) -> Result<OrderObservation, String> {
            self.submits.fetch_add(1, Ordering::Relaxed);
            Err("Connection lost after exchange accepted order".into())
        }
    }
    async fn journal() -> Journal {
        let db = tokio_rusqlite::Connection::open_in_memory().await.unwrap();
        crate::engine::startup::init_trades_db(&db).await.unwrap();
        let j = Journal { db };
        j.init().await.unwrap();
        j
    }
    fn order() -> JournalOrder {
        JournalOrder {
            updated_ms: 0,
            trade_id: 42,
            leg: "A".into(),
            exchange: "binance".into(),
            request: OrderRequest {
                client_id: "persist-before-send".into(),
                pair: "TESTUSDT".into(),
                is_buy: true,
                quantity: 10.0,
                limit_price: 10.0,
                reduce_only: false,
                multiplier: 1.0,
                tick_size: 0.01,
                leverage: 1.0,
            },
            observation: OrderObservation {
                order_id: None,
                state: OrderState::Unknown,
                filled_quantity: 0.0,
                average_price: None,
                fee: None,
            },
        }
    }
    #[test]
    fn immediate_lookup_requires_an_identified_entry_and_terminal_peer() {
        let mut order = order();
        let ack = OrderObservation::pending(Some("8413195446".into()));
        let peer = OrderObservation {
            order_id: Some("peer".into()),
            state: OrderState::Filled,
            filled_quantity: 10.0,
            average_price: Some(10.0),
            fee: None,
        };
        order.exchange = "gate".into();
        order.observation = ack.clone();
        assert!(!can_query_entry_now(&order, &peer));
        for exchange in ["binance", "kucoin"] {
            order.exchange = exchange.into();
            order.observation = ack.clone();
            assert!(can_query_entry_now(&order, &peer));
            assert!(!can_query_entry_now(&order, &ack));
            order.request.reduce_only = true;
            assert!(!can_query_entry_now(&order, &peer));
            order.request.reduce_only = false;
            for state in [OrderState::Unknown, OrderState::PartiallyFilled, OrderState::Filled] {
                order.observation.state = state;
                assert!(!can_query_entry_now(&order, &peer));
            }
            order.observation.state = OrderState::Submitted;
            order.observation.filled_quantity = 1.0;
            assert!(!can_query_entry_now(&order, &peer));
            order.observation.filled_quantity = 0.0;
            for id in [None, Some(""), Some("0"), Some("000"), Some("not-an-id")] {
                order.observation.order_id = id.map(str::to_string);
                assert!(!can_query_entry_now(&order, &peer));
            }
        }
    }

    #[test]
    fn immediate_first_query_preserves_the_poll_budget_and_window() {
        use std::time::Duration;
        let interval = Duration::from_millis(100);
        let window = Duration::from_secs(2);
        for immediate in [false, true] {
            // Even instantaneous replies cannot add a 21st status request.
            let mut elapsed = Duration::ZERO;
            for round in 0..20 {
                let delay = entry_poll_delay(immediate, round, elapsed).unwrap();
                if round == 0 && immediate {
                    assert!(delay.is_zero());
                } else {
                    assert!(delay >= interval);
                }
                elapsed += delay;
            }
            assert_eq!(elapsed, window);
            assert_eq!(entry_poll_delay(immediate, 20, Duration::ZERO), None);
            assert_eq!(entry_poll_delay(immediate, 1, window), None);
            assert_eq!(entry_poll_delay(immediate, 1, interval), Some(interval));
        }
    }

    #[test]
    fn exit_history_excludes_unbalanced_and_already_closing_orders() {
        let mut orders = [order(), order()];
        orders[1].leg = "B".into();
        assert!(exit_marks::intact_pair(10.0, 10.0, &orders));
        assert!(!exit_marks::intact_pair(0.0, 0.0, &orders));
        assert!(!exit_marks::intact_pair(10.0, 9.0, &orders));
        // A prior exit intent is enough even if neither leg has filled yet.
        orders[1].request.reduce_only = true;
        assert!(!exit_marks::intact_pair(10.0, 10.0, &orders));
    }

    #[test]
    fn tp_with_a_losing_residual_close_cannot_reset_the_failure_streak() {
        let fill = |leg: &str, reduce: bool, price: f64, fee: Option<f64>| {
            let mut o = order();
            o.leg = leg.into();
            o.exchange = if leg == "A" { "binance" } else { "kucoin" }.into();
            o.request.reduce_only = reduce;
            o.request.quantity = 1.0;
            o.observation = OrderObservation {
                state: OrderState::Filled,
                filled_quantity: 1.0,
                average_price: Some(price),
                order_id: Some("example".into()),
                fee,
            };
            o
        };
        let mut orders = [
            fill("A", false, 100.0, None),
            fill("B", false, 101.0, Some(0.06)),
            fill("A", true, 100.5, None),
            fill("B", true, 102.0, Some(0.06)),
        ];
        let calc = |short_a, orders: &[JournalOrder]| {
            flat_net_estimate(short_a, orders, |ex| if ex == "binance" { 0.0005 } else { 0.0006 })
        };
        let net = calc(false, &orders);
        assert!((net + 0.72025).abs() < 1e-8);
        assert_eq!(close_effect("TP", net), CloseEffect::Failure);
        assert_eq!(close_effect("TP", calc(true, &orders)), CloseEffect::Profit);
        orders[3].observation.average_price = Some(101.3);
        assert_eq!(close_effect("TP", calc(false, &orders)), CloseEffect::Failure);
        orders[3].observation.average_price = Some(100.6);
        assert_eq!(close_effect("TP", calc(false, &orders)), CloseEffect::Profit);
    }

    #[test]
    fn reconciliation_preserves_exit_reason_and_risk_classification() {
        assert_eq!(reconciliation_reason(None), "ORDER_OUTCOME_UNKNOWN");
        assert_eq!(reconciliation_reason(Some("")), "ORDER_OUTCOME_UNKNOWN");
        for reason in ["HARD_STOP", "TRAILING_STOP", "PARTIAL_HEDGE", "HEDGE_UNAVAILABLE"] {
            assert_eq!(close_effect(reconciliation_reason(Some(reason)), 0.01), CloseEffect::Failure);
        }
        assert_eq!(close_effect("TP", f64::NAN), CloseEffect::Failure);
        assert_eq!(close_effect("TP", 0.0), CloseEffect::Failure);
        assert_eq!(close_effect("TIME_STOP", -0.01), CloseEffect::Failure);
        assert_eq!(close_effect("TIME_STOP", 0.01), CloseEffect::Neutral);
        assert_eq!(close_effect("FUNDING_CAPTURE_COMPLETE", -0.01), CloseEffect::Neutral);
    }

    #[tokio::test]
    async fn restore_unexpired_pair_deadlines_without_extending_them() {
        let j = journal().await;
        let ctx = EngineContext::default();
        let now = now_ms();
        j.db.call(move |c| {
            for (pair, reason, seconds, pnl) in [
                ("LOSS", "TP", 120, -0.01),
                ("LOSS", "TP", 20, 0.02),
                ("STOP", "HARD_STOP", 140, -0.01),
                ("WIN", "TP", 120, 0.01),
                ("OLD", "HARD_STOP", 1801, -0.01),
            ] {
                c.execute(
                    "INSERT INTO trades(pair,exchange_a,exchange_b,direction,volume,entry_price_a,
                     entry_price_b,entry_spread,entry_time,status,profile_id,structural_spread,
                     accounting_status,commission_cost,funding_cost,highest_spread_reached,
                     strategy_revision,pnl,exit_time,close_reason)
                     VALUES(?,'binance','kucoin','test',10,1,1,1,?,'CLOSED','real-default',
                            0,'VERIFIED',0,0,0,6,?,?,?)",
                    tokio_rusqlite::params![pair, now - 2_000_000, pnl, now - seconds * 1000, reason],
                )?;
            }
            Ok(())
        }).await.unwrap();
        restore_pair_cooldowns(&j, &ctx).await.unwrap();
        assert_eq!(*ctx.pair_cooldown.get("LOSS").unwrap(), now + 1_680_000);
        assert_eq!(*ctx.pair_cooldown.get("STOP").unwrap(), now + 1_660_000);
        assert_eq!(ctx.pair_cooldown.len(), 2);
    }

    fn exit_orders() -> [JournalOrder; 2] {
        let mut a = order();
        a.request.reduce_only = true;
        let mut b = a.clone();
        b.leg = "B".into();
        b.exchange = "kucoin".into();
        b.request.client_id = "other-exit".into();
        b.request.is_buy = false;
        [a, b]
    }

    #[tokio::test]
    async fn second_status_is_durable_while_first_is_still_outstanding() {
        let j = journal().await;
        let mut batch = exit_orders();
        for order in &mut batch {
            order.request.reduce_only = false;
        }
        let [a, b] = &batch;
        j.prepare_batch_for_send(&batch, None).await.unwrap();
        let poll = status::refresh(&j, a, Some(b), |o| {
            let j = &j;
            async move {
                if o.leg == "A" {
                    // Simulate a slow venue. Returning a transport error must
                    // leave this leg unknown even after the other side fills.
                    while j.orders(42).await?[1].observation.state == OrderState::Unknown {
                        tokio::task::yield_now().await;
                    }
                    return Ok(None);
                }
                Ok(Some(OrderObservation {
                    order_id: Some("55".into()),
                    state: OrderState::Cancelled,
                    filled_quantity: 3.0,
                    average_price: Some(10.0),
                    fee: None,
                }))
            }
        });
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), poll)
            .await
            .expect("second venue was blocked behind the first")
            .unwrap();
        let saved = j.orders(42).await.unwrap();
        assert_eq!(saved[0].observation, a.observation);
        assert_eq!(saved[1].observation.filled_quantity, 3.0);
        assert_eq!(result, [None, Some(saved[1].observation.clone())]);
        assert_eq!(dispatch_events(&j).await, ["SEND_STARTED", "SEND_STARTED"]);
    }

    #[tokio::test]
    async fn conflicting_status_cannot_cancel_its_peers_journal_write() {
        let j = journal().await;
        let mut batch = exit_orders();
        batch[0].observation = OrderObservation::pending(Some("123".into()));
        let [a, b] = &batch;
        j.prepare_batch_for_send(&batch, None).await.unwrap();
        let outcome = status::refresh(&j, a, Some(b), |o| async move {
            if o.leg == "A" {
                return Ok(Some(OrderObservation::pending(Some("456".into()))));
            }
            tokio::task::yield_now().await;
            Ok(Some(OrderObservation::rejected()))
        }).await;
        assert!(outcome.is_err());
        let saved = j.orders(42).await.unwrap();
        assert_eq!(saved[0].observation, a.observation);
        assert_eq!(saved[1].observation, OrderObservation::rejected());
        assert_eq!(dispatch_events(&j).await, ["SEND_STARTED", "SEND_STARTED"]);
    }

    #[tokio::test]
    async fn status_skips_terminal_legs_and_preserves_partial_fills() {
        let j = journal().await;
        let mut batch = exit_orders();
        batch[0].observation = OrderObservation::rejected();
        batch[1].observation = OrderObservation {
            order_id: Some("55".into()),
            state: OrderState::PartiallyFilled,
            filled_quantity: 2.0,
            average_price: Some(10.0),
            fee: None,
        };
        let [a, b] = &batch;
        j.prepare_batch_for_send(&batch, None).await.unwrap();
        let result = status::refresh(&j, a, Some(b), |o| async move {
            assert_eq!(o.leg, "B");
            Ok(Some(o.observation.clone()))
        }).await.unwrap();
        assert_eq!(result, [None, None]);
        let result = status::refresh(&j, b, None, |o| async move {
            let mut receipt = o.observation.clone();
            receipt.state = OrderState::Cancelled;
            receipt.filled_quantity = 1.0;
            Ok(Some(receipt))
        }).await;
        assert!(result.is_err());
        assert_eq!(j.orders(42).await.unwrap()[1].observation, b.observation);
        let mut cancelled = b.observation.clone();
        cancelled.state = OrderState::Cancelled;
        let result = status::refresh(&j, b, None, |_| {
            std::future::ready(Ok(Some(cancelled.clone())))
        }).await.unwrap();
        assert_eq!(j.orders(42).await.unwrap()[1].observation, cancelled);
        assert_eq!(result, [Some(cancelled), None]);
    }

    #[tokio::test]
    async fn pending_status_can_supply_an_order_id_before_any_fill() {
        let j = journal().await;
        let mut entry = order();
        entry.observation = OrderObservation::pending(None);
        j.prepare_batch_for_send(std::slice::from_ref(&entry), None).await.unwrap();
        let ack = OrderObservation::pending(Some("42".into()));
        let result = status::refresh(&j, &entry, None, |_| {
            std::future::ready(Ok(Some(ack.clone())))
        }).await.unwrap();
        assert_eq!(j.orders(42).await.unwrap()[0].observation, ack);
        assert_eq!(result, [Some(ack), None]);
        assert_eq!(dispatch_events(&j).await, ["SEND_STARTED"]);
    }

    #[tokio::test]
    async fn both_exit_intents_record_the_same_original_book_rejection() {
        let ctx = EngineContext::default();
        let history = exit_marks::Trackers::new(0).for_open_trade(42, 1).unwrap();
        let sample = crate::state::L2Snapshot {
            updated_ms: 900, received_ms: 900, kucoin_pro: false, kucoin_pro_sequence: 0,
            bids: vec![(99.0, 10.0)], asks: vec![(100.0, 10.0)],
            ..Default::default()
        };
        ctx.l2_books.insert("a".into(), sample.clone());
        let quote = || crate::engine::scanner::exit_quotes(&ctx, "a", "b", true, 10.0, 10.0, 1_000);
        let failed = quote();
        // A later valid snapshot must not erase the reason for the L1 stop.
        ctx.l2_books.insert("b".into(), sample);
        assert!(quote().is_ok());
        history.lock().unwrap().observe(1_000, failed, Some(-0.45), None);
        let mut decision = serde_json::json!({"source": "L1", "reason": "HARD_STOP"});
        exit_marks::attach_to_decision(Some(&history), &mut decision);
        let j = journal().await;
        dispatch_exit_batch(&j, &exit_orders(), Some(decision.to_string()), |_| async {
            Ok(OrderObservation::rejected())
        }).await.unwrap();
        let (count, distinct, detail): (i64, i64, String) = j.db.call(|c| {
            c.query_row(
                "SELECT COUNT(*), COUNT(DISTINCT detail), MIN(detail) FROM execution_events
                 WHERE trade_id=42 AND event='SEND_STARTED'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).map_err(Into::into)
        }).await.unwrap();
        assert_eq!((count, distinct), (2, 1));
        let saved: serde_json::Value = serde_json::from_str(&detail).unwrap();
        assert_eq!(saved["source"], "L1");
        assert_eq!(saved["exit_marks"]["l1_polls"], 1);
        assert_eq!(saved["exit_marks"]["l2_rejections"]["missing_b"], 1);
        assert_eq!(saved["exit_marks"]["l2_rejections"]["missing_a"], 0);
    }

    #[tokio::test]
    async fn both_exit_intents_precede_dispatch_and_lost_acks_are_not_replayed() {
        let j = journal().await;
        let orders = exit_orders();
        let fake = LostAck {
            submits: std::sync::atomic::AtomicU32::new(0),
        };
        dispatch_exit_batch(&j, &orders, None, |o| {
            let (j, fake) = (&j, &fake);
            async move {
                assert_eq!(j.orders(42).await.unwrap().len(), 2);
                let intents: i64 = j
                    .db
                    .call(|c| {
                        c.query_row(
                            "SELECT COUNT(*) FROM execution_events WHERE trade_id=42 AND event='SEND_STARTED'",
                            [],
                            |r| r.get(0),
                        )
                        .map_err(Into::into)
                    })
                    .await
                    .unwrap();
                assert_eq!(intents, 2);
                dispatch_using(j, o, fake).await
            }
        })
        .await
        .unwrap();
        assert_eq!(fake.submits.load(Ordering::Relaxed), 2);
        assert!(j.orders(42).await.unwrap().iter().all(|o| {
            o.request.reduce_only && o.observation.state == OrderState::Unknown
        }));
        assert!(dispatch_exit_batch(&j, &orders, None, |o| dispatch_using(&j, o, &fake))
            .await
            .is_err());
        assert_eq!(fake.submits.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_terminal_rejection_halts_on_persistent_exit_failure() {
        assert!(!exit_stall_requires_halt(0, true));
        assert!(!exit_stall_requires_halt(9_999, true));
        assert!(exit_stall_requires_halt(10_000, true));
        assert!(!exit_stall_requires_halt(10_000, false));
        assert!(exit_stall_requires_halt(EXIT_STALL_KILL_MS, false));
    }

    #[tokio::test]
    async fn exit_rejection_is_durable_and_throttles_only_its_own_leg() {
        let j = journal().await;
        let [a, b] = exit_orders();
        j.prepare_batch_for_send(&[a.clone(), b.clone()], None).await.unwrap();
        j.observe(&a, OrderObservation::rejected()).await.unwrap();
        let updated = j.orders(a.trade_id).await.unwrap();
        let last = last_rejected_exit(&updated, "A");
        let at = last.unwrap();
        assert!(at > 0);
        assert!(wait_after_rejection(last, at + 249, || true));
        assert!(wait_after_rejection(last, at + 250, || false));
        assert!(!wait_after_rejection(last, at + 250, || true));
        assert!(!wait_after_rejection(last, at - 1, || true));
        assert_eq!(last_rejected_exit(&updated, "B"), None);
        assert!(!wait_after_rejection(None, at, || false));
        assert!(updated.iter().any(|o| o.leg == "B" && !o.observation.state.terminal()));

        // The real supervisor waits for a terminal receipt on B first.
        j.observe(&b, OrderObservation {
            state: OrderState::Filled,
            order_id: Some("filled-b".into()),
            filled_quantity: b.request.quantity,
            average_price: Some(10.0),
            fee: Some(0.06),
        }).await.unwrap();
        // The rejected order predates the new attempt even after a clock step.
        j.db.call(|c| {
            c.execute("UPDATE execution_orders SET created_ms=created_ms+60000 WHERE leg='A'", [])?;
            Ok(())
        }).await.unwrap();
        let mut next = a;
        next.request.client_id = "fresh-exit".into();
        j.prepare_batch_for_send(&[next], None).await.unwrap();
        let updated = j.orders(b.trade_id).await.unwrap();
        assert_eq!(last_rejected_exit(&updated, "A"), None);
        assert_eq!(updated.len(), 3);
    }

    #[tokio::test]
    async fn local_dispatch_error_does_not_drop_the_other_exit() {
        let j = journal().await;
        let fake = LostAck {
            submits: std::sync::atomic::AtomicU32::new(0),
        };
        let orders = exit_orders();
        let result = dispatch_exit_batch(&j, &orders, None, |o| {
            let (j, fake) = (&j, &fake);
            async move {
                if o.leg == "A" {
                    anyhow::bail!("connector unavailable");
                }
                dispatch_using(j, o, fake).await
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(fake.submits.load(Ordering::Relaxed), 1);
        let pending = j.orders(42).await.unwrap();
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().all(|o| !o.observation.state.terminal()));
    }

    fn partial_exit_fills(step: f64, open: f64, close: f64) -> [JournalOrder; 2] {
        let mut a = order();
        a.request.multiplier = step;
        a.request.quantity = open;
        a.observation = OrderObservation {
            order_id: Some("first".into()),
            state: OrderState::Filled,
            filled_quantity: open,
            average_price: Some(1.0),
            fee: None,
        };
        let mut b = a.clone();
        b.request.client_id = "partial-exit".into();
        b.request.reduce_only = true;
        b.request.is_buy = false;
        b.observation.order_id = Some("second".into());
        b.observation.state = OrderState::Cancelled;
        b.observation.filled_quantity = close;
        [a, b]
    }

    #[test]
    fn delayed_empty_position_cannot_suppress_one_side_of_the_first_exit() {
        use crate::engine::{account_monitor::observed_remaining, exchanges::traits::PositionInfo};
        use crate::state::PositionSnapshot;

        let ctx = EngineContext::default();
        let created_ms = now_ms() - 10_369;
        for long in [true, false] {
            let mut plan = crate::engine::journal::tests::plan();
            plan.signal.exchange_a = "binance".into();
            plan.signal.exchange_b = "kucoin".into();
            plan.signal.is_a_higher = long;
            let t = ManagedTrade {
                id: 42, state: "OPEN".into(), reason: None, created_ms, plan,
            };
            let mut entry = request(&t, "B", 10.0, 1.1, false);
            entry.updated_ms = created_ms + 302;
            entry.observation = OrderObservation {
                order_id: Some("fill".into()), state: OrderState::Filled,
                filled_quantity: 10.0, average_price: Some(1.1), fee: None,
            };
            let close = |orders: &[JournalOrder], started: i64, size: Option<f64>| {
                ctx.managed_positions.insert("kucoin".into(), PositionSnapshot {
                    requested_ms: created_ms + started,
                    received_ms: created_ms + 10_020,
                    positions: size.into_iter().map(|size| PositionInfo {
                        symbol: "TESTUSDT".into(), size, entry_price: 1.1, unrealized_pnl: 0.0,
                        realized_pnl: 0.0, accumulated_fee: 0.0, accumulated_funding: 0.0,
                    }).collect(),
                });
                let observed = observed_remaining(
                    &ctx, "kucoin", "TESTUSDT", 1.0, long, created_ms + 10_000,
                    first_exit_entry_ms(&t, orders, "B"),
                );
                exit_quantity(orders, "B", 1.0, aggregate(orders, "B").remaining(), observed)
            };
            let initial = std::slice::from_ref(&entry);
            // A 9,970 ms positions request can straddle the fill and the
            // ten-second grace period. A later request still proves zero.
            let qty = close(initial, 50, None);
            assert_eq!(qty, 10.0);
            assert_eq!(close(initial, 302, None), 0.0);
            assert_eq!(close(initial, 10_001, None), 0.0);
            let sign = if long { 1.0 } else { -1.0 };
            assert_eq!(close(initial, 50, Some(7.0 * sign)), 7.0);
            assert_eq!(close(initial, 50, Some(12.0 * sign)), 10.0);
            assert_eq!(close(initial, 50, Some(-sign)), 0.0);
            let mut exit = request(&t, "B", qty, 1.0, true);
            assert!(exit.request.reduce_only && exit.request.is_buy != long);
            exit.observation = entry.observation.clone();
            exit.observation.state = OrderState::Cancelled;
            exit.observation.filled_quantity = 3.0;
            let mut orders = [entry, exit];
            assert_eq!(close(&orders, 50, None), 0.0);
            assert_eq!(close(&orders, 50, Some(10.0 * sign)), 7.0);
            orders[1].observation.filled_quantity = 10.0;
            assert_eq!(close(&orders, 50, Some(10.0 * sign)), 0.0);
        }
    }

    #[tokio::test]
    async fn partial_exit_does_not_block_the_last_lot_or_the_peer_exit() {
        for (step, opened, closed) in [(0.01, 138.40, 138.39), (0.001, 16.002, 16.001)] {
            let fills = partial_exit_fills(step, opened, closed);
            let owned = aggregate(&fills, "A").remaining();
            let mut batch = exit_orders();
            batch[0].request.is_buy = false;
            batch[0].request.multiplier = step;
            batch[0].request.quantity = owned;
            assert!(batch[0].request.validate().is_err());
            let qty = exit_quantity(&fills, "A", step, owned, None);
            assert_eq!(qty, step);
            batch[0].request.quantity = qty;
            let j = journal().await;
            let fake = LostAck {
                submits: std::sync::atomic::AtomicU32::new(0),
            };
            dispatch_exit_batch(&j, &batch, None, |o| dispatch_using(&j, o, &fake))
                .await
                .unwrap();
            assert_eq!(fake.submits.load(Ordering::Relaxed), 2);
            let stored = j.orders(42).await.unwrap();
            assert_eq!(stored.len(), 2);
            assert_eq!(stored[0].request.quantity, step);
            assert!(stored.iter().all(|o| o.request.reduce_only));
        }
    }

    #[test]
    fn exact_residual_preserves_account_caps_and_rejects_unproven_fills() {
        let mut fills = partial_exit_fills(0.01, 138.40, 138.39);
        let owned = aggregate(&fills, "A").remaining();
        for cap in [0.0, 0.009] {
            assert_eq!(exit_quantity(&fills, "A", 0.01, owned, Some(cap)), cap);
        }
        assert_eq!(exit_quantity(&fills, "A", 0.01, owned, Some(1.0)), 0.01);
        fills[1].request.multiplier = 0.1;
        assert_eq!(exact_exit_residual(&fills, "A", 0.01), None);
        fills[1].request.multiplier = 0.01;
        fills[1].observation.state = OrderState::PartiallyFilled;
        assert_eq!(exact_exit_residual(&fills, "A", 0.01), None);
        fills[1].observation.state = OrderState::Cancelled;
        for q in [138.389, 138.41, f64::NAN, f64::MAX] {
            fills[1].observation.filled_quantity = q;
            assert_eq!(exact_exit_residual(&fills, "A", 0.01), None);
        }
        let fills = partial_exit_fills(0.01, 138.40, 138.389);
        let owned = aggregate(&fills, "A").remaining();
        assert_eq!(exit_quantity(&fills, "A", 0.01, owned, None), owned);
        assert!(!crate::engine::orders::contract_count_is_integral(owned / 0.01));
    }

    #[test]
    fn smaller_account_balance_still_caps_an_exact_multi_fill_residual() {
        let [a, b] = partial_exit_fills(0.01, 137.80, 68.96);
        let mut c = b.clone();
        c.request.client_id = "another-exit".into();
        c.observation.order_id = Some("third".into());
        c.request.quantity = 68.84;
        c.observation.filled_quantity = 68.82;
        let fills = [a, b, c];
        let owned = aggregate(&fills, "A").remaining();
        assert!(!crate::engine::orders::contract_count_is_integral(owned / 0.01));
        let close = |cap| exit_quantity(&fills, "A", 0.01, owned, cap);
        assert_eq!(close(None), 0.02);
        assert_eq!(close(Some(0.01)), 0.01);
        assert_eq!(close(Some(0.0)), 0.0);
        let [mut req, _] = exit_orders();
        req.request.multiplier = 0.01;
        req.request.quantity = close(Some(0.015));
        assert!(req.request.validate().is_err());
    }

    #[test]
    fn exact_residual_accepts_contract_products_and_sums_several_exits() {
        let [mut a, mut b] = partial_exit_fills(0.1, 40962.0 * 0.1, 40958.0 * 0.1);
        a.exchange = "kucoin".into();
        b.exchange = "kucoin".into();
        let mut c = b.clone();
        c.request.client_id = "another-exit".into();
        c.observation.order_id = Some("third".into());
        c.observation.filled_quantity = 3.0 * 0.1;
        assert_ne!(c.observation.filled_quantity, 0.3);
        let [_, other] = exit_orders();
        assert_eq!(exact_exit_residual(&[a, b, c, other], "A", 0.1), Some(0.1));
    }

    #[tokio::test]
    async fn invalid_second_exit_prevents_both_submissions() {
        let j = journal().await;
        let fake = LostAck {
            submits: std::sync::atomic::AtomicU32::new(0),
        };
        let mut orders = exit_orders();
        orders[1].request.quantity = 0.0;
        assert!(dispatch_exit_batch(&j, &orders, None, |o| dispatch_using(&j, o, &fake))
            .await
            .is_err());
        orders[1].request.quantity = 10.0;
        orders[1].request.reduce_only = false;
        assert!(dispatch_exit_batch(&j, &orders, None, |o| dispatch_using(&j, o, &fake))
            .await
            .is_err());
        assert!(j.orders(42).await.unwrap().is_empty());
        assert_eq!(fake.submits.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn flat_exit_is_a_noop_and_manual_market_exit_can_close_one_residual() {
        let j = journal().await;
        let fake = LostAck {
            submits: std::sync::atomic::AtomicU32::new(0),
        };
        dispatch_exit_batch(&j, &[], None, |o| dispatch_using(&j, o, &fake))
            .await
            .unwrap();
        assert!(j.orders(42).await.unwrap().is_empty());
        let [_, mut b] = exit_orders();
        b.request.quantity = 3.0;
        b.request.limit_price = 0.0;
        dispatch_exit_batch(&j, &[b], None, |o| dispatch_using(&j, o, &fake))
            .await
            .unwrap();
        assert_eq!(fake.submits.load(Ordering::Relaxed), 1);
        let persisted = j.orders(42).await.unwrap();
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted[0].leg, "B");
        assert_eq!(persisted[0].request.quantity, 3.0);
        assert_eq!(persisted[0].request.limit_price, 0.0);
        assert!(persisted[0].request.reduce_only);
    }

    async fn dispatch_events(j: &Journal) -> Vec<String> {
        j.db.call(|c| {
            let mut stmt = c.prepare("SELECT event FROM execution_events ORDER BY id")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            Ok(rows.collect::<Result<Vec<_>, _>>()?)
        }).await.unwrap()
    }

    #[tokio::test]
    async fn submission_audit_error_preserves_the_ack_without_a_transport_retry() {
        struct Ack(std::sync::atomic::AtomicU32);
        #[async_trait::async_trait]
        impl OrderTransport for Ack {
            async fn submit(&self, _: &OrderRequest) -> Result<OrderObservation, String> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(OrderObservation::pending(Some("901".into())))
            }
        }

        let j = journal().await;
        let o = order();
        let fake = Ack(std::sync::atomic::AtomicU32::new(0));
        j.db.call(|c| {
            c.execute_batch(
                "CREATE TEMP TRIGGER fail_event BEFORE INSERT ON execution_events
                 WHEN NEW.event='RECONCILIATION_DEFERRED'
                 BEGIN SELECT RAISE(ABORT, 'audit unavailable'); END;",
            )?;
            Ok(())
        }).await.unwrap();
        assert!(submit_using(&j, &o, &fake).await.is_err());
        assert_eq!(dispatch_events(&j).await, ["SEND_STARTED"]);
        assert_eq!(
            j.orders(42).await.unwrap()[0].observation,
            OrderObservation::pending(Some("901".into()))
        );
        assert!(submit_using(&j, &o, &fake).await.is_err());
        assert_eq!(fake.0.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn lost_ack_is_deferred_without_replay_or_hot_path_query() {
        let j = journal().await;
        let o = order();
        let fake = LostAck {
            submits: std::sync::atomic::AtomicU32::new(0),
        };
        let observed = submit_using(&j, &o, &fake).await.unwrap();
        assert_eq!(observed.filled_quantity, 0.0);
        assert_eq!(observed.state, OrderState::Unknown);
        assert_eq!(fake.submits.load(Ordering::Relaxed), 1);
        assert_eq!(
            dispatch_events(&j).await,
            ["SEND_STARTED", "SUBMIT_UNKNOWN", "RECONCILIATION_DEFERRED"]
        );
        // Duplicate invocation after a restart fails at the durable identity BEFORE transport.
        assert!(submit_using(&j, &o, &fake).await.is_err());
        assert_eq!(fake.submits.load(Ordering::Relaxed), 1);
        assert_eq!(
            j.orders(42).await.unwrap()[0].observation.filled_quantity,
            0.0
        );
    }
    #[tokio::test]
    async fn timeout_is_persisted_as_unknown_never_zero_fill_success() {
        let j = journal().await;
        let fake = LostAck {
            submits: std::sync::atomic::AtomicU32::new(0),
        };
        let result = submit_using(&j, &order(), &fake).await.unwrap();
        assert_eq!(result.state, OrderState::Unknown);
        assert!(!result.state.terminal());
        assert_eq!(
            j.orders(42).await.unwrap()[0].observation.state,
            OrderState::Unknown
        );
        assert_eq!(fake.submits.load(Ordering::Relaxed), 1);
    }
}
