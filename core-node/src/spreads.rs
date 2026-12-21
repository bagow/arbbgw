//! Spread computation — ported from rust-collector, runs in-process.
//! No HTTP serialization overhead; reads PriceMap directly from memory.

pub(crate) mod crossings;

use crate::state::{EngineContext, PriceMap};
use dashmap::{DashMap, DashSet};
use shared::{SpreadRow, TechnicalSettings, TradingSettings};
use std::collections::HashMap;
use std::sync::OnceLock;

const STRUCTURAL_WINDOW_SECS: f64 = 86_000.0;
const MAX_LIVE_GAP_SECS: f64 = 5.0;
/// Apply the same coverage limit to candle history and a resumed live feed.
const MAX_HISTORY_GAP_SECS: f64 = 1_800.0;

// Decimal conversions, addition on each venue and division can put the
// ratio of two equal midpoints just above one. Only the sign used by
// the persistence clock needs an allowance for these rounding errors.
const MID_ROUNDOFF_PCT: f64 = 4.0 * f64::EPSILON * 100.0;

fn breaks_positive_premium(pct: f64) -> bool {
    !pct.is_finite() || pct <= MID_ROUNDOFF_PCT
}

/// One direction of the signed mid-price premium. A positive first sample
/// starts coverage, but provides no evidence of a zero crossing.
#[derive(Clone, Copy)]
struct Premium {
    ema: f64,
    first: f64,
    max: f64,
    min: f64,
    last_nonpositive: Option<f64>,
    last_x: f64,
    var_rate: f64,
    sigma_n: u32,
}

impl Premium {
    fn new(value: f64, stamp: f64) -> Self {
        Self {
            ema: value,
            first: value,
            max: value,
            min: value,
            last_nonpositive: breaks_positive_premium(value).then_some(stamp),
            last_x: value,
            var_rate: 0.0,
            sigma_n: 0,
        }
    }

    fn observe(&mut self, value: f64, stamp: f64, alpha: f64, sigma_dt: f64, tau: f64) {
        self.ema += alpha * (value - self.ema);
        self.max = self.max.max(value);
        self.min = self.min.min(value);
        if breaks_positive_premium(value) {
            self.last_nonpositive = Some(stamp);
        }
        update_variance_rate(
            &mut self.var_rate,
            &mut self.sigma_n,
            &mut self.last_x,
            value,
            sigma_dt,
            tau,
        );
    }

    fn merge_evidence(&mut self, live: Self) {
        self.max = self.max.max(live.max);
        self.min = self.min.min(live.min);
        if let Some(stamp) = live.last_nonpositive {
            self.last_nonpositive = Some(self.last_nonpositive.unwrap_or(stamp).max(stamp));
        }
        self.var_rate = self.var_rate.max(live.var_rate);
        self.sigma_n = self.sigma_n.max(live.sigma_n);
    }

    fn persistent(&self, observed_since: f64, now: f64) -> bool {
        let start = self
            .last_nonpositive
            .unwrap_or(observed_since)
            .max(observed_since);
        observed_since.is_finite() && observed_since > 0.0 && now - start > STRUCTURAL_WINDOW_SECS
    }

    // Diagnostic only. One record at the end of a positive run lasting
    // at least a candle, never a record for every tick on the blocked side.
    fn interrupted_run(&self, since: f64, previous: f64, now: f64, next: f64) -> Option<f64> {
        // last_x is sampled at the variance cadence, not on every tick.
        if self.last_nonpositive.is_some_and(|t| t >= previous) || !breaks_positive_premium(next) {
            return None;
        }
        let duration = now - self.last_nonpositive.unwrap_or(since).max(since);
        (duration >= crate::ema_warmup::CANDLE_SECS as f64).then_some(duration)
    }
}

/// When history arrives late, replay only ticks after its last matched
/// candle. Their EMA is a linear function of the value at the close.
/// Three 15-minute boundaries cover the inclusive 30-minute history limit.
#[derive(Clone, Copy, Default)]
struct LiveSuffix {
    close: f64,
    weight: f64,
    contribution: [f64; 2],
}

impl LiveSuffix {
    fn advance(&mut self, alpha: f64, prices: [f64; 2]) {
        self.weight *= 1.0 - alpha;
        for (value, tick) in self.contribution.iter_mut().zip(prices) {
            *value += alpha * (tick - *value);
        }
    }
}

#[derive(Clone, Copy)]
struct EmaEntry {
    premium_12: Premium,
    premium_21: Premium,
    // The price seed and the start of continuous direction evidence can
    // diverge after a live gap. Delayed candles still replace the same seed.
    seed_ts: f64,
    seed_weight: f64,
    pending: Option<[LiveSuffix; 3]>,
    observed_since: f64,
    last_ts: f64,
    // Last evidence on each venue, in canonical order. Zero until first observed.
    source_ms: [i64; 2],
    sigma_last_ts: f64,
}

impl EmaEntry {
    fn new(stamp: f64, p12: f64, p21: f64) -> Self {
        Self {
            premium_12: Premium::new(p12, stamp),
            premium_21: Premium::new(p21, stamp),
            seed_ts: stamp,
            seed_weight: 1.0,
            pending: Some([LiveSuffix::default(); 3]),
            observed_since: stamp,
            last_ts: stamp,
            source_ms: [0; 2],
            sigma_last_ts: stamp,
        }
    }

    // Re-reading a cached quote advances the EMA clock, but cannot bridge a
    // missing interval on either exchange. Keep the original wall-clock check.
    fn coverage_gap(&self, now: f64, sources: [i64; 2]) -> f64 {
        let mut gap = now - self.last_ts;
        for (previous, current) in self.source_ms.into_iter().zip(sources) {
            if previous > 0 {
                gap = gap.max(current.saturating_sub(previous) as f64 / 1_000.0);
            }
        }
        gap
    }

    fn record_sources(&mut self, sources: [i64; 2]) {
        for (previous, current) in self.source_ms.iter_mut().zip(sources) {
            *previous = (*previous).max(current);
        }
    }

    fn observe(&mut self, stamp: f64, p12: f64, p21: f64, tau: f64) {
        let stamp = stamp.max(self.last_ts);
        let dt = stamp - self.last_ts;
        let valid_tau = tau.is_finite() && tau > 0.0;
        let alpha = if dt > 0.0 && valid_tau {
            1.0 - (-dt / tau).exp()
        } else {
            0.0
        };
        let sigma_dt = stamp - self.sigma_last_ts;
        // Keep the actual decay even if tau changes during background warmup.
        self.seed_weight *= 1.0 - alpha;
        if let Some(suffixes) = &mut self.pending {
            let step = crate::ema_warmup::CANDLE_SECS as f64;
            let last_close = (stamp / step).floor() * step;
            let ticks = [p12, p21];
            for suffix in suffixes.iter_mut() {
                if suffix.close > 0.0 {
                    suffix.advance(alpha, ticks);
                }
            }
            if last_close > self.last_ts {
                for i in (0..suffixes.len()).rev() {
                    let close = last_close - i as f64 * step;
                    if close <= self.last_ts {
                        continue;
                    }
                    // Split the first tick's interval at the candle, even
                    // when a single update crosses two boundaries.
                    let part = if valid_tau { 1.0 - (-(stamp - close) / tau).exp() } else { 0.0 };
                    suffixes.rotate_right(1);
                    suffixes[0] = LiveSuffix { close, weight: 1.0, contribution: [0.0; 2] };
                    suffixes[0].advance(part, ticks);
                }
            }
        }
        self.premium_12.observe(p12, stamp, alpha, sigma_dt, tau);
        self.premium_21.observe(p21, stamp, alpha, sigma_dt, tau);
        if sigma_dt >= SIGMA_MIN_DT_SECS && valid_tau {
            self.sigma_last_ts = stamp;
        }
        self.last_ts = stamp;
    }

    fn merge_live(&mut self, live: Self, tau: f64) -> bool {
        let gap = live.seed_ts - self.last_ts;
        if gap >= 0.0 {
            // Replace the live seed, keeping each subsequent tick's weight.
            let decay = (-gap / tau).exp() * live.seed_weight;
            self.premium_12.ema = live.premium_12.ema
                + decay * (self.premium_12.ema - live.premium_12.first);
            self.premium_21.ema = live.premium_21.ema
                + decay * (self.premium_21.ema - live.premium_21.first);
        } else if live.last_ts > self.last_ts {
            let Some(suffix) = live.pending.as_ref().and_then(|items| {
                items.iter().find(|s| s.close > 0.0 && s.close == self.last_ts)
            }) else {
                // A partial or unmatched interval cannot verify a new baseline.
                return false;
            };
            self.premium_12.ema = suffix.weight * self.premium_12.ema + suffix.contribution[0];
            self.premium_21.ema = suffix.weight * self.premium_21.ema + suffix.contribution[1];
        }
        self.pending = None;
        // Crossings are vetoes, including those from before the last close.
        self.premium_12.merge_evidence(live.premium_12);
        self.premium_21.merge_evidence(live.premium_21);
        if live.sigma_last_ts > self.sigma_last_ts {
            self.premium_12.last_x = live.premium_12.last_x;
            self.premium_21.last_x = live.premium_21.last_x;
            self.sigma_last_ts = live.sigma_last_ts;
        }
        // Keep the start of validated history. Only an observed nonpositive
        // live premium can shorten its directional window.
        // Completing a REST request is not a new market observation.
        self.last_ts = self.last_ts.max(live.last_ts);
        self.record_sources(live.source_ms);
        true
    }
}

/// Reference horizon for the exported standard deviation (30 minutes).
const SIGMA_REF_HORIZON_SECS: f64 = 1800.0;
/// Squared changes over sub-second intervals are dominated by bid/ask bounce.
const SIGMA_MIN_DT_SECS: f64 = 5.0;
/// A sigma older than this is not current market evidence.
const SIGMA_STALE_SECS: f64 = 300.0;
const SIGMA_MIN_SAMPLES: u32 = 3;

/// Exponentially weighted quadratic variation of the premium.
/// For a diffusion E[dx²/dt] = σ², so `var_rate` estimates the variance rate
/// and `sqrt(var_rate * horizon)` is the premium's standard deviation over
/// that horizon. Skipped updates do not advance `last_x`, so the next sample
/// spans the whole interval.
fn update_variance_rate(var: &mut f64, n: &mut u32, last_x: &mut f64, x: f64, dt: f64, tau: f64) {
    if dt < SIGMA_MIN_DT_SECS
        || !dt.is_finite()
        || !tau.is_finite()
        || tau <= 0.0
        || !x.is_finite()
        || !last_x.is_finite()
    {
        return;
    }
    let dx = x - *last_x;
    let instant = dx * dx / dt;
    if !instant.is_finite() {
        return;
    }
    let alpha = 1.0 - (-dt / tau).exp();
    *var = if *n == 0 {
        instant
    } else {
        (1.0 - alpha) * *var + alpha * instant
    };
    *n = n.saturating_add(1);
    *last_x = x;
}

fn sigma_for_horizon(var_rate: f64, n: u32, age_secs: f64) -> f64 {
    if n >= SIGMA_MIN_SAMPLES
        && age_secs <= SIGMA_STALE_SECS
        && var_rate.is_finite()
        && var_rate > 0.0
    {
        (var_rate * SIGMA_REF_HORIZON_SECS).sqrt()
    } else {
        0.0
    }
}

static STRUCTURAL_EMA: OnceLock<DashMap<String, EmaEntry>> = OnceLock::new();

/// Baseline verified by historical candles or continuous live observations.
static VERIFIED_KEYS: OnceLock<DashSet<String>> = OnceLock::new();

/// Subset of VERIFIED_KEYS whose baseline was reconstructed from a complete
/// historical window. A transient live-feed gap must not revoke this evidence.
static HISTORICALLY_VERIFIED_KEYS: OnceLock<DashSet<String>> = OnceLock::new();

/// Tracks when each pair (ema_key) was FIRST observed with a valid spread.
/// Live verification requires distinct fresh observations over at least ten minutes.
/// Historical verification survives a transient gap in the live feed.
#[derive(Clone, Copy, Default)]
struct ObservationQuality {
    first: f64,
    last: f64,
    count: u64,
}
impl ObservationQuality {
    fn observe(&mut self, stamp: f64) -> bool {
        if stamp > self.last {
            if self.count == 0 || stamp - self.last > MAX_LIVE_GAP_SECS {
                self.first = stamp;
                self.count = 0;
            }
            self.last = stamp;
            self.count += 1;
        }
        self.count >= 300 && self.last - self.first >= 600.0
    }

    /// Only retain an already complete, uninterrupted live window. A short
    /// live prefix must not make a partial candle history look a day old.
    fn continuous_window_start(self, live: EmaEntry, now: f64) -> Option<f64> {
        let start = self.first.max(live.observed_since);
        (self.first > 0.0
            && self.count >= 300
            && (0.0..=MAX_LIVE_GAP_SECS).contains(&(now - self.last))
            && self.last.min(live.last_ts) - start > STRUCTURAL_WINDOW_SECS)
            .then_some(start)
    }
}
static FIRST_SEEN: OnceLock<DashMap<String, ObservationQuality>> = OnceLock::new();

/// Subscribe executable books before a raw spread reaches the trading window.
/// This is discovery-only: the scanner still enforces the profile's full entry
/// threshold and all structural, fee, freshness, and depth budgets.
pub const DISCOVERY_PREWARM_RATIO: f64 = 0.4;
const MAX_DISCOVERY_SOURCE_SKEW_MS: i64 = 3_000;
// Upper bound for observing one wide venue over public WS only. The normal
// width limit remains mandatory on both venues for every discovery row.
const WIDTH_WATCH_MAX_PCT: f64 = 1.2;

// WS discovery only. Recheck against the profile that actually supplies the
// common lot and tick budget, since discovery can see several profiles.
pub(crate) fn width_watch_spread(profile: &TradingSettings, spread: f64) -> bool {
    (profile.min_entry_spread * DISCOVERY_PREWARM_RATIO..=profile.max_entry_spread)
        .contains(&spread)
}

/// Choose the receive-funding side independently of the best executable
/// price. When they agree, one row can be evaluated by both strategies.
fn funding_direction(funding_a: f64, funding_b: f64) -> Option<bool> {
    (funding_a.is_finite()
        && funding_b.is_finite()
        && funding_a.abs() <= 0.1
        && funding_b.abs() <= 0.1
        && (funding_a - funding_b).abs() * 100.0
            >= crate::engine::scanner_common::FUNDING_CAPTURE_WATCH_EDGE_PCT)
        .then_some(funding_a >= funding_b)
}

fn exact_discovery_sources_are_fresh(
    source_ms_a: i64,
    source_ms_b: i64,
    now_ms: i64,
    max_age_ms: i64,
) -> bool {
    if source_ms_a <= 0 || source_ms_b <= 0 || max_age_ms < 0 {
        return false;
    }
    let age_a = now_ms - source_ms_a;
    let age_b = now_ms - source_ms_b;
    (0..=max_age_ms).contains(&age_a)
        && (0..=max_age_ms).contains(&age_b)
        && source_ms_a.abs_diff(source_ms_b) <= MAX_DISCOVERY_SOURCE_SKEW_MS as u64
}

pub fn discovery_spread_threshold(configured_threshold: f64, profiles: &[TradingSettings]) -> f64 {
    profiles
        .iter()
        .filter(|profile| profile.is_active && profile.strategy_type == "ema")
        .filter_map(|profile| {
            let threshold = profile.min_entry_spread * DISCOVERY_PREWARM_RATIO;
            (threshold.is_finite() && threshold >= 0.0).then_some(threshold)
        })
        .fold(configured_threshold, f64::min)
}

fn reset_live_verification_after_gap(
    key: &str,
    entry: &mut EmaEntry,
    now: f64,
    verified: &DashSet<String>,
    historically_verified: &DashSet<String>,
    observations: &DashMap<String, ObservationQuality>,
) {
    observations.remove(key);
    if !historically_verified.contains(key) {
        verified.remove(key);
        // Ten minutes of new ticks can re-verify the live estimate, but
        // cannot attest to the direction before an uncovered interruption.
        // Retain the EMA samples and both actual crossing timestamps.
        entry.observed_since = now.max(entry.observed_since);
    }
}

/// Estimate the EMA represented by a finite historical window without giving
/// the oldest observation an artificial pre-history. Seeding the ordinary EMA
/// recurrence with the first candle leaves it with `exp(-window / tau)` weight
/// (36.8% for a 24h window and 24h tau), which can dominate the baseline during
/// a regime change. Normalising the exponential weights conditions the estimate
/// on the history we actually observed.
fn normalized_finite_ema(rows: &[(f64, f64, f64)], tau_secs: f64) -> Option<(f64, f64)> {
    let last = rows.last()?.0;
    if !last.is_finite() || !tau_secs.is_finite() || tau_secs <= 0.0 {
        return None;
    }
    let mut weight_sum = 0.0;
    let mut weighted_12 = 0.0;
    let mut weighted_21 = 0.0;
    for (stamp, premium_12, premium_21) in rows {
        if ![stamp, premium_12, premium_21]
            .iter()
            .all(|value| value.is_finite())
            || *stamp > last
        {
            return None;
        }
        let weight = (-((last - stamp) / tau_secs)).exp();
        weight_sum += weight;
        weighted_12 += weight * premium_12;
        weighted_21 += weight * premium_21;
    }
    (weight_sum.is_finite() && weight_sum > 0.0)
        .then_some((weighted_12 / weight_sum, weighted_21 / weight_sum))
}

type VenueSnapshot = HashMap<String, (shared::TickerData, Option<i64>)>;

/// Both collectors publish the quote and its exact clock under the same
/// venue write guard. Seconds in TickerData cannot resolve successive ticks.
fn snapshot_venue(name: &str, tickers: &HashMap<String, shared::TickerData>) -> VenueSnapshot {
    let source: fn(&str) -> Option<i64> = match name {
        "binance" => crate::collector::binance::ticker_source_ms,
        "kucoin" => crate::collector::kucoin::ticker_source_ms,
        _ => |_| None,
    };
    let mut quotes = HashMap::with_capacity_and_hasher(tickers.len(), tickers.hasher().clone());
    for (symbol, ticker) in tickers {
        quotes.insert(symbol.clone(), (ticker.clone(), source(symbol)));
    }
    quotes
}

/// The running collector has two venues. An old A paired with a new B can
/// fabricate a zero crossing and veto the direction for an entire day.
/// Count a contended snapshot once, even if it needs the final try.
fn snapshot_pair(
    prices: &PriceMap,
    a: &str,
    b: &str,
    ctx: &EngineContext,
) -> Option<(VenueSnapshot, VenueSnapshot)> {
    let mut final_try = false;
    let pair = crate::state::read_price_pair_with_final_try(
        prices, a, b, snapshot_venue,
        || *ctx.scanner_status.entry("l1_snapshot_retries_total".into()).or_insert(0) += 1,
        || {
            final_try = true;
            true
        },
    );
    if final_try {
        *ctx.scanner_status.entry("l1_snapshot_final_tries_total".into()).or_insert(0) += 1;
    }
    pair
}

fn snapshot_prices(price_map: &PriceMap, ctx: &EngineContext) -> Vec<(String, VenueSnapshot)> {
    let names: Vec<_> = price_map.iter().map(|v| v.key().clone()).collect();
    if let [a, b] = names.as_slice() {
        if let Some((left, right)) = snapshot_pair(price_map, a, b, ctx) {
            return vec![(a.clone(), left), (b.clone(), right)];
        }
        *ctx.scanner_status.entry("l1_snapshot_skips_total".into()).or_insert(0) += 1;
        return Vec::new();
    }
    // Preserve non-paired collectors used in development.
    names.into_iter().filter_map(|name| {
        let venue = price_map.get(&name)?;
        let quotes = snapshot_venue(&name, &venue);
        Some((name, quotes))
    }).collect()
}

#[cfg(test)]
pub fn compute_spreads(
    price_map: &PriceMap,
    min_vol_m: f64,
    ts: &TechnicalSettings,
    ctx: &EngineContext,
) -> Vec<SpreadRow> {
    compute_spreads_with_rechecks(price_map, min_vol_m, ts, ctx, &[]).0
}

/// Only the public WS subscription selector may read a rejected width quote.
/// It never constitutes an observation, even if its direction was stable.
pub(crate) struct WidthWatch(pub SpreadRow);

/// Keep public-only clock rechecks and width watches separate from scanner, UI and shadow rows.
pub fn compute_spreads_with_rechecks(
    price_map: &PriceMap,
    min_vol_m: f64,
    ts: &TechnicalSettings,
    ctx: &EngineContext,
    profiles: &[TradingSettings],
) -> (Vec<SpreadRow>, Vec<(String, String, String)>, Vec<WidthWatch>) {
    use crate::engine::funding_guard;
    use crate::engine::scanner_common::{intra_spread_within_limit, FUNDING_CAPTURE_MAX_BASIS_PCT};
    use std::sync::atomic::{AtomicI64, Ordering};
    static LAST_DIAG: AtomicI64 = AtomicI64::new(0);

    // Measure freshness after reading the last venue so concurrent updates
    // included in this snapshot do not appear to come from the future.
    let snapshot = snapshot_prices(price_map, ctx);
    let now_f64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    let now_secs = now_f64 as u64;
    let now_ms = (now_f64 * 1000.0) as i64;

    let funding = crate::engine::funding_guard::FundingSnapshot::at(ctx, now_ms);
    let mut rechecks = Vec::new();
    let mut width_watches = Vec::new();

    // Diagnostic logging — throttled to once per 30s
    let last_d = LAST_DIAG.load(Ordering::Relaxed);
    let log_diag = (now_ms - last_d) > 30_000;
    if log_diag {
        LAST_DIAG.store(now_ms, Ordering::Relaxed);
    }

    // Filter-stage counters
    let mut cnt_total_pairs: u32 = 0;
    let mut cnt_blacklist: u32 = 0;
    let mut cnt_stale: u32 = 0;
    let mut cnt_invalid_price: u32 = 0;
    let mut cnt_intra_spread: u32 = 0;
    let mut cnt_volume: u32 = 0;
    let mut cnt_spread_range: u32 = 0;
    let mut cnt_passed: u32 = 0;

    let min_v = min_vol_m * 1_000_000.0;
    let ema_map = STRUCTURAL_EMA.get_or_init(|| DashMap::new());
    let verified = VERIFIED_KEYS.get_or_init(|| DashSet::new());
    let historically_verified = HISTORICALLY_VERIFIED_KEYS.get_or_init(|| DashSet::new());
    let first_seen_map = FIRST_SEEN.get_or_init(|| DashMap::new());
    let blacklist: std::collections::HashSet<String> = ts.blacklist_vec().into_iter().collect();
    // Case-insensitive membership without allocating per pair: symbols are
    // normally already upper-case, so the exact hash probe hits first.
    let is_blacklisted = |sym: &str| {
        blacklist.contains(sym) || blacklist.iter().any(|bl| sym.eq_ignore_ascii_case(bl))
    };
    let max_stale = ts.stale_secs.min(5);
    // A NaN or non-positive tau (a DB value can parse as NaN) would make every
    // EMA NaN; f64::max then launders it into a finite zero reserve. Treat it
    // as no structural evidence instead.
    let tau_valid = ts.ema_tau_secs.is_finite() && ts.ema_tau_secs > 0.0;
    let crossings_ready = crossings::ready();
    let mut rows = Vec::with_capacity(512);

    for i in 0..snapshot.len() {
        for j in (i + 1)..snapshot.len() {
            let (name_a, map_a) = &snapshot[i];
            let (name_b, map_b) = &snapshot[j];

            for (sym, (data_a, exact_source_ms_a)) in map_a.iter() {
                let (data_b, exact_source_ms_b) = match map_b.get(sym.as_str()) {
                    Some(d) => d,
                    None => continue,
                };

                cnt_total_pairs += 1;

                if is_blacklisted(sym) {
                    cnt_blacklist += 1;
                    continue;
                }

                if data_a.last_updated == 0
                    || data_b.last_updated == 0
                    || data_a.last_updated > now_secs
                    || data_b.last_updated > now_secs
                    || ![
                        data_a.bid, data_a.ask, data_b.bid, data_b.ask, data_a.vol, data_b.vol,
                    ]
                    .iter()
                    .all(|v| v.is_finite())
                    || data_a.bid <= 0.0
                    || data_b.bid <= 0.0
                    || data_a.bid >= data_a.ask
                    || data_b.bid >= data_b.ask
                {
                    continue;
                }
                if data_a.last_updated > 0
                    && now_secs.saturating_sub(data_a.last_updated) > max_stale
                {
                    cnt_stale += 1;
                    continue;
                }
                if data_b.last_updated > 0
                    && now_secs.saturating_sub(data_b.last_updated) > max_stale
                {
                    cnt_stale += 1;
                    continue;
                }

                if let (Some(source_ms_a), Some(source_ms_b)) =
                    (*exact_source_ms_a, *exact_source_ms_b)
                {
                    let max_age_ms = (max_stale as i64).saturating_mul(1_000);
                    if !exact_discovery_sources_are_fresh(
                        source_ms_a,
                        source_ms_b,
                        now_ms,
                        max_age_ms,
                    ) {
                        cnt_stale += 1;
                        continue;
                    }
                }

                // ── CROSS-EXCHANGE SYNCHRONIZATION GUARD ──
                // If ticker feeds differ by >3s in age, they represent different market moments
                // (e.g. one exchange lagged while price moved -> creates fake phantom spread).
                if data_a.last_updated > 0 && data_b.last_updated > 0 {
                    let desync = (data_a.last_updated as i64 - data_b.last_updated as i64).abs();
                    if desync > 3 {
                        cnt_stale += 1;
                        continue;
                    }
                }

                if data_a.bid <= 0.0 || data_a.ask <= 0.0 || data_b.bid <= 0.0 || data_b.ask <= 0.0
                {
                    cnt_invalid_price += 1;
                    continue;
                }
                let wide_a =
                    !intra_spread_within_limit(data_a.bid, data_a.ask, ts.intra_spread_max_pct);
                let wide_b =
                    !intra_spread_within_limit(data_b.bid, data_b.ask, ts.intra_spread_max_pct);
                let width_rejected = wide_a || wide_b;
                if width_rejected {
                    cnt_intra_spread += 1;
                    // A single venue can tighten before the first WS snapshot.
                    if profiles.is_empty() || !tau_valid || !crossings_ready || (wide_a && wide_b)
                        || !intra_spread_within_limit(data_a.bid, data_a.ask, WIDTH_WATCH_MAX_PCT)
                        || !intra_spread_within_limit(data_b.bid, data_b.ask, WIDTH_WATCH_MAX_PCT)
                        || data_a.vol <= 0.0 || data_b.vol <= 0.0
                        || data_a.vol < min_v || data_b.vol < min_v
                    {
                        continue;
                    }
                } else if data_a.vol <= 0.0
                    || data_a.vol < min_v
                    || data_b.vol <= 0.0
                    || data_b.vol < min_v
                {
                    cnt_volume += 1;
                    continue;
                }

                // Removed max_funding_diff check per user request

                // ── PRICE SANITY CHECK ──
                // Reject pairs where prices differ > 50% between exchanges.
                // This catches different tokens with identical tickers
                // (e.g. COAIUSDT: $0.32 on Bybit vs $0.03 on KuCoin = different tokens).
                let mid_a = (data_a.bid + data_a.ask) / 2.0;
                let mid_b = (data_b.bid + data_b.ask) / 2.0;
                let price_ratio = mid_a / mid_b.max(1e-15);
                if price_ratio > 1.5 || price_ratio < 0.667 {
                    if !width_rejected {
                        cnt_spread_range += 1;
                    }
                    continue;
                }

                // ── DIRECTIONAL ARBITRAGE SPREAD ──
                let a_over_b = (data_a.bid - data_b.ask) / data_b.ask * 100.0;
                let b_over_a = (data_b.bid - data_a.ask) / data_a.ask * 100.0;
                let price_a_first = a_over_b >= b_over_a;
                // Resolve the direction before dropping the reverse price row.
                // A later scanner check cannot recover a discarded funding route.
                let cached = if width_rejected { None } else { funding.pair(sym, name_a, name_b) };
                let (funding_a, funding_b) = cached.unwrap_or((data_a.funding_rate, data_b.funding_rate));
                let funding_a_first = funding_direction(funding_a, funding_b);

                // ── STRUCTURAL SPREAD (MID-PRICE PREMIUM EMA) ──
                let is_a_first = name_a < name_b;
                let (name1, name2) = if is_a_first {
                    (name_a.as_str(), name_b.as_str())
                } else {
                    (name_b.as_str(), name_a.as_str())
                };
                let (data1, data2) = if is_a_first {
                    (&data_a, &data_b)
                } else {
                    (&data_b, &data_a)
                };

                // Signed mid-price premiums in canonical order; executable entry is calculated separately.
                let exec_12 = ((data1.bid + data1.ask) / (data2.bid + data2.ask) - 1.0) * 100.0; // sell 1, buy 2
                let exec_21 = ((data2.bid + data2.ask) / (data1.bid + data1.ask) - 1.0) * 100.0; // sell 2, buy 1

                let ema_key = format!("{}|{}|{}", sym, name1, name2);
                let source_ms_a = exact_source_ms_a
                    .unwrap_or((data_a.last_updated as i64).saturating_mul(1_000));
                let source_ms_b = exact_source_ms_b
                    .unwrap_or((data_b.last_updated as i64).saturating_mul(1_000));
                let sources = if is_a_first {
                    [source_ms_a, source_ms_b]
                } else {
                    [source_ms_b, source_ms_a]
                };
                let close_cross_cost = crate::engine::scanner_common::close_cross_cost_pct(
                    (data1.bid, data1.ask), (data2.bid, data2.ask),
                );
                let make_row = |a_first: bool, spread: f64, premium: Premium, sigma_pct: f64,
                                has_structural_spread: bool, is_verified: bool| {
                    let structural_spread = premium.ema.max(0.0) + close_cross_cost;
                    SpreadRow {
                        pair: sym.clone(),
                        exchange_a: name_a.clone(),
                        exchange_b: name_b.clone(),
                        price_a: data_a.price,
                        price_b: data_b.price,
                        bid_a: data_a.bid,
                        ask_a: data_a.ask,
                        bid_b: data_b.bid,
                        ask_b: data_b.ask,
                        bid_size_a_usd: data_a.bid_size,
                        ask_size_a_usd: data_a.ask_size,
                        bid_size_b_usd: data_b.bid_size,
                        ask_size_b_usd: data_b.ask_size,
                        source_ms_a,
                        source_ms_b,
                        vol_a: data_a.vol,
                        vol_b: data_b.vol,
                        funding_a,
                        funding_b,
                        structural_spread,
                        spread_sigma_pct: sigma_pct,
                        structural_max: premium.max,
                        structural_min: premium.min,
                        spread,
                        direction: if a_first {
                            format!("{name_a}>{name_b}")
                        } else {
                            format!("{name_b}>{name_a}")
                        },
                        has_structural_spread,
                        structural_verified: is_verified,
                    }
                };

                if width_rejected {
                    // Read a previously verified direction without observing the wide quote.
                    // No EMA, crossing, verification, funding probe or scanner update below.
                    let spread = if price_a_first { a_over_b } else { b_over_a };
                    if !spread.is_finite() || spread <= 0.0 || spread > ts.spread_max
                        || !profiles.iter().any(|p| {
                            p.is_active && p.strategy_type == "ema"
                                && !p.disabled_exchanges.contains(name_a)
                                && !p.disabled_exchanges.contains(name_b)
                                && width_watch_spread(p, spread)
                                && data_a.vol.min(data_b.vol) >= p.min_volume_millions * 1_000_000.0
                        })
                        || !crate::state::turnover_is_fresh(name_a, now_ms, data_a.volume_updated_ms)
                        || !crate::state::turnover_is_fresh(name_b, now_ms, data_b.volume_updated_ms)
                        || !verified.contains(&ema_key)
                    {
                        continue;
                    }
                    let Some(history) = ema_map.get(&ema_key).map(|entry| *entry) else { continue };
                    let premium = if price_a_first == is_a_first { history.premium_12 } else { history.premium_21 };
                    let gap = history.coverage_gap(now_f64, sources);
                    if now_f64 >= history.last_ts && (0.0..=MAX_HISTORY_GAP_SECS).contains(&gap)
                        && (gap <= MAX_LIVE_GAP_SECS || historically_verified.contains(&ema_key))
                        && premium.ema.is_finite() && premium.persistent(history.observed_since, now_f64)
                    {
                        width_watches.push(WidthWatch(make_row(price_a_first, spread, premium, 0.0, false, false)));
                    }
                    continue;
                }
                // Both directions share a single observation and sampling clock.
                // Hold the entry while updating it so concurrent history cannot
                // overwrite a live crossing or be replaced by a cold start.
                let (indicator, interrupted) = {
                    let mut entry = ema_map.get_mut(&ema_key).unwrap_or_else(|| {
                        ema_map
                            .entry(ema_key.clone())
                            .or_insert_with(|| EmaEntry::new(now_f64, exec_12, exec_21).restart(&ema_key))
                    });
                    let gap = entry.coverage_gap(now_f64, sources);
                    if gap > MAX_LIVE_GAP_SECS {
                        if gap > MAX_HISTORY_GAP_SECS {
                            historically_verified.remove(&ema_key);
                            *entry = EmaEntry::new(now_f64, exec_12, exec_21).after_gap(*entry);
                        }
                        reset_live_verification_after_gap(
                            &ema_key,
                            &mut entry,
                            now_f64,
                            verified,
                            historically_verified,
                            first_seen_map,
                        );
                    }
                    let interrupted = if (0.0..=MAX_HISTORY_GAP_SECS).contains(&gap) {
                        [
                            entry.premium_12.interrupted_run(entry.observed_since, entry.last_ts, now_f64, exec_12),
                            entry.premium_21.interrupted_run(entry.observed_since, entry.last_ts, now_f64, exec_21),
                        ]
                    } else {
                        [None, None]
                    };
                    entry.observe(now_f64, exec_12, exec_21, ts.ema_tau_secs);
                    entry.record_sources(sources);
                    (*entry, interrupted)
                };
                for (i, run) in interrupted.into_iter().enumerate() {
                    if let Some(seconds) = run {
                        tracing::info!(
                            "[spreads] EMA_DIRECTION_BREAK key={} sell={} prior_secs={:.3} at_ms={} source1_ms={} source2_ms={} bid1={} ask1={} bid2={} ask2={} exact_times={}",
                            ema_key, if i == 0 { name1 } else { name2 }, seconds, now_ms,
                            sources[0], sources[1], data1.bid, data1.ask, data2.bid, data2.ask,
                            exact_source_ms_a.is_some() && exact_source_ms_b.is_some(),
                        );
                    }
                }

                let stamp = data_a.last_updated.min(data_b.last_updated) as f64;
                let observed_qualifies = match first_seen_map.get_mut(&ema_key) {
                    Some(mut quality) => quality.observe(stamp),
                    None => {
                        let mut quality = ObservationQuality::default();
                        let qualifies = quality.observe(stamp);
                        first_seen_map.insert(ema_key.clone(), quality);
                        qualifies
                    }
                };
                let already_verified = verified.contains(&ema_key);
                if observed_qualifies && !already_verified {
                    verified.insert(ema_key.clone());
                }
                let is_verified = tau_valid && (already_verified || observed_qualifies);

                // Keep the live price history across a turnover outage, but
                // do not nominate either direction or a funding probe.
                if !crate::state::turnover_is_fresh(name_a, now_ms, data_a.volume_updated_ms)
                    || !crate::state::turnover_is_fresh(name_b, now_ms, data_b.volume_updated_ms)
                {
                    cnt_volume += 1;
                    continue;
                }
                let before = rows.len();
                let mut ticker_basis = None;
                for a_first in [price_a_first, !price_a_first] {
                    let funding_watch = funding_a_first == Some(a_first);
                    if !funding_watch && a_first != price_a_first {
                        continue;
                    }
                    let spread = if a_first { a_over_b } else { b_over_a };
                    if !spread.is_finite()
                        || (spread < ts.spread_threshold && !funding_watch)
                        || spread.abs() > ts.spread_max
                    {
                        continue;
                    }
                    let premium = if a_first == is_a_first {
                        indicator.premium_12
                    } else {
                        indicator.premium_21
                    };
                    let has_structural_spread =
                        tau_valid && crossings_ready && premium.persistent(indicator.observed_since, now_f64);
                    let sigma_pct = sigma_for_horizon(
                        premium.var_rate,
                        premium.sigma_n,
                        now_f64 - indicator.sigma_last_ts,
                    );

                    // Keep full precision for entry budgets and funding limits.
                    if funding_watch {
                        ticker_basis = Some(spread.abs());
                    }
                    rows.push(make_row(a_first, spread, premium, sigma_pct, has_structural_spread, is_verified));
                }
                // Count pairs here, even when both directions are emitted.
                if rows.len() == before {
                    cnt_spread_range += 1;
                } else {
                    cnt_passed += 1;
                }

                // An opposing ticker may fail the raw spread_max filter or
                // the basis limit in funding_watch. The last matching
                // schedule can nominate a spare public slot only in that case
                // or when there is no material ticker differential.
                if cached.is_some() || profiles.is_empty() {
                    continue;
                }
                let Some((short_a, next_a, next_b)) = funding.expired_watch(sym, name_a, name_b)
                else { continue; };
                if funding_a_first == Some(short_a) {
                    continue;
                }
                let eligible = |p: &TradingSettings, basis: f64| {
                    p.is_active && p.strategy_type == "ema"
                        && !p.disabled_exchanges.contains(name_a)
                        && !p.disabled_exchanges.contains(name_b)
                        && basis <= p.max_entry_spread
                        && data_a.vol.min(data_b.vol) >= p.min_volume_millions * 1_000_000.0
                };
                let basis = (if short_a { a_over_b } else { b_over_a }).abs();
                let recheck = basis <= FUNDING_CAPTURE_MAX_BASIS_PCT
                    && basis <= ts.spread_max && profiles.iter().any(|p| {
                        eligible(p, basis) && funding_guard::capture_window(
                            next_a, next_b, now_ms, p.max_holding_time_ms,
                        ).is_some()
                    });
                if recheck && !ticker_basis.is_some_and(|basis| {
                    basis <= FUNDING_CAPTURE_MAX_BASIS_PCT && profiles.iter().any(|p| {
                        eligible(p, basis) && funding_guard::capture_watch(
                            ctx, name_a, name_b, sym, p.max_holding_time_ms, now_ms,
                        ) != funding_guard::CaptureWatch::Idle
                    })
                }) {
                    rechecks.push((sym.clone(), name_a.clone(), name_b.clone()));
                }
            }
        }
    }

    // ── PERIODIC DIAGNOSTICS ──
    if log_diag {
        // Per-exchange freshness: count non-stale tickers with valid bid/ask
        let mut ex_fresh: Vec<(&str, usize, usize)> = Vec::new();
        for (name, map) in &snapshot {
            let total = map.len();
            let fresh = map
                .values()
                .filter(|(d, _)| {
                    d.bid > 0.0
                        && d.ask > 0.0
                        && (d.last_updated == 0
                            || now_secs.saturating_sub(d.last_updated) <= max_stale as u64)
                })
                .count();
            ex_fresh.push((name.as_str(), fresh, total));
        }
        ex_fresh.sort_by(|a, b| b.1.cmp(&a.1));
        let ex_summary: String = ex_fresh
            .iter()
            .map(|(n, f, t)| format!("{}:{}/{}", n, f, t))
            .collect::<Vec<_>>()
            .join(" ");

        tracing::info!(
            "[spreads] DIAG: exchanges={} total_pairs={} → blacklist={} stale={} invalid_price={} intra_spread={} volume={} spread_range={} → PASSED={} | min_vol={:.1}M spread_thr={:.2} stale={}s",
            snapshot.len(),
            cnt_total_pairs,
            cnt_blacklist,
            cnt_stale,
            cnt_invalid_price,
            cnt_intra_spread,
            cnt_volume,
            cnt_spread_range,
            cnt_passed,
            min_vol_m,
            ts.spread_threshold,
            max_stale,
        );
        tracing::info!("[spreads] FRESH: {}", ex_summary);
    }

    // Partial sort: we only need top spreads, but full sort is fine for ~1-5k rows
    rows.sort_unstable_by(|a, b| {
        b.spread
            .partial_cmp(&a.spread)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    (rows, rechecks, width_watches)
}

/// First failed check per historical route, before testing the live regime.
#[derive(Debug, Default)]
pub(crate) struct HistoryRejections {
    pub conflicting_closes: usize,
    pub unmatched: usize,
    pub too_few: usize,
    pub short_window: usize,
    pub stale: usize,
    pub internal_gap: usize,
    pub live_gap: usize,
    pub already_loaded: usize,
    pub invalid: usize,
}

#[cfg(test)]
fn warmup_ema_from_premiums(
    history: &[(f64, f64, f64, String, String, String)],
    ts: &TechnicalSettings,
) -> usize {
    warmup_with_diagnostics(history, ts, &mut HistoryRejections::default())
}

/// A verified route can age out while wide or missing quotes keep the live
/// scanner from touching it. A retry must not invalidate an in-flight update.
pub(crate) fn history_is_current(key: &str, now: f64) -> bool {
    STRUCTURAL_EMA.get().and_then(|entries| entries.get(key)).is_some_and(|entry| {
        now - entry.last_ts <= MAX_HISTORY_GAP_SECS
            && HISTORICALLY_VERIFIED_KEYS.get().is_some_and(|keys| keys.contains(key))
    })
}

/// Pre-seed the STRUCTURAL_EMA from historical canonical premiums.
/// Tuple: (timestamp_secs, premium_12, premium_21, pair, ex1_canonical, ex2_canonical)
/// A verified baseline can remain too young to pass the directional time gate.
/// Returns the number of keys that passed validation and were newly seeded.
pub(crate) fn warmup_with_diagnostics(
    history: &[(f64, f64, f64, String, String, String)],
    ts: &TechnicalSettings,
    rejected: &mut HistoryRejections,
) -> usize {
    let ema_map = STRUCTURAL_EMA.get_or_init(DashMap::new);
    let verified = VERIFIED_KEYS.get_or_init(DashSet::new);
    let historically_verified = HISTORICALLY_VERIFIED_KEYS.get_or_init(DashSet::new);
    if !ts.ema_tau_secs.is_finite() || ts.ema_tau_secs <= 0.0 {
        rejected.invalid += 1;
        return 0;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    let mut grouped: HashMap<String, Vec<(f64, f64, f64)>> = HashMap::new();
    for (stamp, a, b, pair, ex1, ex2) in history {
        if [*stamp, *a, *b].iter().all(|n| n.is_finite()) && *stamp <= now {
            grouped
                .entry(format!("{pair}|{ex1}|{ex2}"))
                .or_default()
                .push((*stamp, *a, *b));
        }
    }
    let mut verified_count = 0usize;
    if grouped.is_empty() {
        rejected.unmatched += 1;
    }
    for (key, mut rows) in grouped {
        if history_is_current(&key, now) {
            rejected.already_loaded += 1;
            continue;
        }
        rows.sort_by(|a, b| a.0.total_cmp(&b.0));
        rows.dedup_by(|a, b| a.0 == b.0);
        if rows.len() < 80 {
            rejected.too_few += 1;
            continue;
        }
        let last = rows.last().unwrap().0;
        if last - rows[0].0 < 20.0 * 3600.0 {
            rejected.short_window += 1;
            continue;
        }
        if now - last > MAX_HISTORY_GAP_SECS {
            rejected.stale += 1;
            continue;
        }
        if rows.windows(2).any(|r| r[1].0 - r[0].0 > MAX_HISTORY_GAP_SECS) {
            rejected.internal_gap += 1;
            continue;
        }
        let Some((warm_12, warm_21)) = normalized_finite_ema(&rows, ts.ema_tau_secs) else {
            rejected.invalid += 1;
            continue;
        };
        let (first, a, b) = rows[0];
        let mut historical = EmaEntry::new(first, a, b);
        historical.pending = None;
        for (stamp, a, b) in rows.into_iter().skip(1) {
            historical.observe(stamp, a, b, ts.ema_tau_secs);
        }
        historical.premium_12.ema = warm_12;
        historical.premium_21.ema = warm_21;
        // A matched close covers both venues through this boundary. An
        // overlapping live tick may cover a later instant on just one side.
        historical.record_sources([(last * 1_000.0) as i64; 2]);

        let mut slot = ema_map.entry(key.clone()).or_insert_with(|| historical.restart(&key));
        // The live feed may have restarted while this history was processed.
        let expired = now - slot.last_ts > MAX_HISTORY_GAP_SECS;
        if !expired && historically_verified.contains(&key) {
            rejected.already_loaded += 1;
            continue;
        }
        if slot.seed_ts - historical.last_ts > MAX_HISTORY_GAP_SECS {
            rejected.live_gap += 1;
            continue;
        }
        // A late retry can supply just 20–23 hours after a full day of
        // verified ticks. Keep the longer coverage only when the live
        // observations independently span the entire required window.
        // merge_live retains the latest veto from either source per side.
        if !expired && slot.observed_since < historical.observed_since && verified.contains(&key) {
            if let Some(start) = FIRST_SEEN
                .get()
                .and_then(|seen| seen.get(&key))
                .and_then(|quality| quality.continuous_window_start(*slot, now))
            {
                historical.observed_since = historical.observed_since.min(start);
            }
        }
        if expired {
            // Same boundary as a live restart. Only directional vetoes
            // survive the gap. The replacement passed every candle check.
            historical = historical.after_gap(*slot);
            if let Some(seen) = FIRST_SEEN.get() {
                seen.remove(&key);
            }
        } else if !historical.merge_live(*slot, ts.ema_tau_secs) {
            rejected.live_gap += 1;
            continue;
        }
        *slot = historical;
        historically_verified.insert(key.clone());
        verified.insert(key);
        verified_count += 1;
    }
    verified_count
}

/// Retry incomplete history even if ten minutes of live ticks have already
/// verified the baseline. Directional stability still needs a full window.
pub fn unverified_ema_keys() -> Vec<String> {
    let ema_map = STRUCTURAL_EMA.get_or_init(DashMap::new);
    let verified = HISTORICALLY_VERIFIED_KEYS.get_or_init(DashSet::new);
    ema_map
        .iter()
        .filter_map(|e| {
            let key = e.key().clone();
            if verified.contains(&key) {
                None
            } else {
                Some(key)
            }
        })
        .collect()
}

#[cfg(test)]
mod quality_tests {
    use super::*;

    #[test]
    fn variance_rate_ignores_sub_five_second_updates() {
        let mut var = 0.0;
        let mut n = 0;
        let mut last = 0.0;
        for _ in 0..100 {
            update_variance_rate(&mut var, &mut n, &mut last, 0.01, 0.1, 900.0);
        }
        assert_eq!((var, n, last), (0.0, 0, 0.0));
    }

    #[test]
    fn variance_rate_seeds_from_first_sample_and_scales_with_horizon() {
        let mut var = 0.0;
        let mut n = 0;
        let mut last = 0.0;
        update_variance_rate(&mut var, &mut n, &mut last, 0.2, 900.0, 900.0);
        assert_eq!(n, 1);
        let expected = 0.2 * 0.2 / 900.0;
        assert!((var - expected).abs() < 1e-15);
        // Under-sampled estimates are refused, not guessed.
        assert_eq!(sigma_for_horizon(var, n, 0.0), 0.0);
        for _ in 0..2 {
            let x = last;
            update_variance_rate(&mut var, &mut n, &mut last, x, 900.0, 900.0);
        }
        assert_eq!(n, 3);
        let sigma = sigma_for_horizon(var, n, 0.0);
        assert!((sigma - (var * SIGMA_REF_HORIZON_SECS).sqrt()).abs() < 1e-12);
        // Stale estimates are refused too.
        assert_eq!(sigma_for_horizon(var, n, SIGMA_STALE_SECS + 1.0), 0.0);
    }

    #[test]
    fn variance_rate_decays_by_elapsed_time() {
        let mut var = 0.0;
        let mut n = 0;
        let mut last = 0.0;
        update_variance_rate(&mut var, &mut n, &mut last, 1.0, 900.0, 900.0);
        let seeded = var;
        update_variance_rate(&mut var, &mut n, &mut last, 1.0, 900.0, 900.0);
        let decay = (-900.0f64 / 900.0).exp();
        assert!((var - seeded * decay).abs() < 1e-15);
    }

    fn test_prices(pair: &str, funding_a: f64, funding_b: f64) -> PriceMap {
        let prices = PriceMap::default();
        for (venue, bid, ask, rate) in [
            ("binance", 101.0, 101.01, funding_a),
            ("kucoin", 99.99, 100.0, funding_b),
        ] {
            let quote = shared::TickerData {
                bid,
                ask,
                price: (bid + ask) / 2.0,
                vol: 2_000_000.0,
                volume_updated_ms: crate::engine::utils::now_ms(),
                funding_rate: rate,
                last_updated: crate::engine::utils::now_secs() as u64,
                ..Default::default()
            };
            prices.insert(venue.into(), HashMap::from([(pair.into(), quote)]));
        }
        prices
    }

    #[test]
    fn fresh_prices_cannot_renew_expired_turnover_on_either_venue() {
        let pair = "TESTTURNOVERCLOCKUSDT";
        let ts = TechnicalSettings { spread_threshold: 0.5, ..Default::default() };
        let prices = test_prices(pair, 0.0, 0.002);
        let ctx = EngineContext::default();
        for (venue, ttl) in [("binance", 630_000), ("kucoin", 150_000)] {
            let set_time = |stamp| {
                prices.get_mut(venue).unwrap().get_mut(pair).unwrap().volume_updated_ms = stamp;
            };
            let now = crate::engine::utils::now_ms();
            set_time(now - ttl - 1);
            assert!(compute_spreads(&prices, 0.0, &ts, &ctx).is_empty());
            set_time(now);
            assert_eq!(compute_spreads(&prices, 0.0, &ts, &ctx).len(), 2);
        }
    }

    #[test]
    fn paired_snapshot_does_not_retry_a_missing_venue_or_reuse_an_old_quote() {
        let pair = "TESTMISSINGVENUEUSDT";
        let prices = test_prices(pair, 0.0, 0.0);
        let ctx = EngineContext::default();
        assert!(snapshot_pair(&prices, "binance", "kucoin", &ctx).is_some());
        prices.remove("kucoin");
        assert!(snapshot_pair(&prices, "binance", "kucoin", &ctx).is_none());
        assert!(snapshot_pair(&prices, "kucoin", "binance", &ctx).is_none());
        assert!(!ctx.scanner_status.contains_key("l1_snapshot_retries_total"));
        assert!(!ctx.scanner_status.contains_key("l1_snapshot_final_tries_total"));
    }

    #[test]
    fn snapshot_keeps_each_price_and_its_clock_across_same_second_updates() {
        let pair = "TESTDISCOVERYCLOCKUSDT";
        let prices = test_prices(pair, 0.0, 0.0);
        let publish = |ms, bid: f64| {
            crate::collector::binance::publish_depth_ticker(
                &mut prices.get_mut("binance").unwrap(),
                pair,
                (bid, 1.0),
                (bid + 0.01, 1.0),
                ms,
            );
            assert!(crate::collector::kucoin::apply_depth_ticker(
                &mut prices.get_mut("kucoin").unwrap(),
                pair,
                &[(bid + 1.0, 1.0)],
                &[(bid + 1.01, 1.0)],
                ms + 10,
            ));
        };
        publish(1_000_100, 100.0);
        let ctx = EngineContext::default();
        let before = snapshot_prices(&prices, &ctx);
        publish(1_000_900, 102.0);
        let after = snapshot_prices(&prices, &ctx);
        for (snapshot, ms, bid) in [(&before, 1_000_100, 100.0), (&after, 1_000_900, 102.0)] {
            assert_eq!(snapshot.len(), 2);
            for (name, quotes) in snapshot {
                let (ticker, source) = &quotes[pair];
                assert_eq!(ticker.last_updated, 1_000);
                let kucoin = name == "kucoin";
                assert_eq!(ticker.bid, if kucoin { bid + 1.0 } else { bid });
                assert_eq!(*source, Some(if kucoin { ms + 10 } else { ms }));
            }
        }
    }

    #[test]
    fn direction_break_reports_only_the_first_tick_after_a_long_positive_run() {
        let mut premium = Premium::new(0.9, 1_000.0);
        assert_eq!(premium.interrupted_run(1_000.0, 1_899.0, 1_899.9, -0.01), None);
        assert_eq!(premium.interrupted_run(1_000.0, 1_899.0, 1_900.0, 0.01), None);
        assert_eq!(premium.interrupted_run(1_000.0, 1_899.0, 1_900.0, 0.0), Some(900.0));
        premium.observe(0.0, 1_900.0, 0.1, 900.0, 86_400.0);
        assert_eq!(premium.interrupted_run(1_000.0, 1_900.0, 3_000.0, -0.01), None);
        premium.observe(0.2, 1_901.0, 0.1, 1.0, 86_400.0);
        assert_eq!(premium.interrupted_run(1_000.0, 1_901.0, 2_500.0, -0.01), None);
        assert_eq!(premium.interrupted_run(1_000.0, 1_901.0, 2_801.0, -0.01), Some(901.0));
    }

    #[test]
    fn paired_snapshot_never_combines_an_old_first_quote_with_a_new_second_one() {
        let pair = "TESTSNAPSHOTPAIRUSDT";
        let prices = test_prices(pair, 0.0, 0.0);
        let ctx = EngineContext::default();
        let publish = |map: &PriceMap, name: &str, n: i32, premium: f64| {
            let mut venue = map.get_mut(name).unwrap();
            let ticker = venue.get_mut(pair).unwrap();
            ticker.bid = n as f64 + premium;
            ticker.ask = ticker.bid + 0.01;
            ticker.last_updated = n as u64;
        };
        publish(&prices, "binance", 1, 0.1);
        publish(&prices, "kucoin", 1, 0.0);
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|tasks| {
            tasks.spawn(|| {
                barrier.wait();
                for n in 2..=2_000 {
                    publish(&prices, "binance", n, 0.1);
                    publish(&prices, "kucoin", n, 0.0);
                }
            });
            barrier.wait();
            for _ in 0..2_000 {
                if let Some((left, right)) = snapshot_pair(&prices, "binance", "kucoin", &ctx) {
                    let (a, b) = (&left[pair].0, &right[pair].0);
                    assert!(a.bid > b.ask);
                    assert!((b.last_updated..=b.last_updated + 1).contains(&a.last_updated));
                }
            }
        });
        let (left, right) = snapshot_pair(&prices, "kucoin", "binance", &ctx).unwrap();
        assert_eq!(left[pair].0.bid, 2_000.0);
        assert_eq!(right[pair].0.bid, 2_000.1);
        assert!(snapshot_pair(&prices, "binance", "absent", &ctx).is_none());
    }

    fn positive_history(
        pair: &str,
        intervals: u32,
    ) -> Vec<(f64, f64, f64, String, String, String)> {
        let end = crate::engine::utils::now_secs() as f64 - 1.0;
        (0..=intervals)
            .map(|n| {
                (
                    end - f64::from(intervals - n) * 900.0,
                    0.1 + f64::from(n % 2) * 0.01,
                    -0.1,
                    pair.into(),
                    "binance".into(),
                    "kucoin".into(),
                )
            })
            .collect()
    }

    #[test]
    fn one_wide_venue_can_request_depth_without_observing_or_nominating_a_trade() {
        let pair = "TESTWIDTHWATCHUSDT";
        let key = format!("{pair}|binance|kucoin");
        let ctx = EngineContext::default();
        let ts = TechnicalSettings { intra_spread_max_pct: 0.2, ..Default::default() };
        let profile = TradingSettings {
            is_active: true, min_volume_millions: 0.5,
            min_entry_spread: 1.0, max_entry_spread: 5.0, ..Default::default()
        };
        let discover = |quotes: &PriceMap, profile: &TradingSettings| {
            let (rows, probes, watches) = compute_spreads_with_rechecks(
                quotes, 0.0, &ts, &ctx, std::slice::from_ref(profile),
            );
            assert!(rows.is_empty() && probes.is_empty());
            watches
        };
        let quotes = |a: (f64, f64), b: (f64, f64)| {
            let prices = test_prices(pair, 0.0, 0.002);
            for (venue, (bid, ask)) in [("binance", a), ("kucoin", b)] {
                let mut map = prices.get_mut(venue).unwrap();
                let quote = map.get_mut(pair).unwrap();
                quote.bid = bid;
                quote.ask = ask;
                quote.price = (bid + ask) / 2.0;
            }
            prices
        };
        let narrow = (101.0, 101.01);
        let wide = (99.5, 100.0);
        let prices = quotes(narrow, wide);
        assert!(discover(&prices, &profile).is_empty());
        let map = STRUCTURAL_EMA.get().unwrap();
        assert!(!map.contains_key(&key));
        assert_eq!(warmup_ema_from_premiums(&positive_history(pair, 96), &ts), 1);
        let before = *map.get(&key).unwrap();
        let watches = discover(&prices, &profile);
        assert_eq!(watches.len(), 1);
        let watch = &watches[0].0;
        assert_eq!(watch.direction, "binance>kucoin");
        assert_eq!(watch.spread, 1.0);
        assert!(!watch.has_structural_spread && !watch.structural_verified);
        assert_eq!(discover(&quotes((101.0, 101.5), (99.99, 100.0)), &profile).len(), 1);
        assert_eq!(discover(&quotes(narrow, (98.82, 100.0)), &profile).len(), 1);
        let early = quotes((100.8, 100.81), wide);
        let watches = discover(&early, &profile);
        assert_eq!(watches.len(), 1);
        assert!(!watches[0].0.has_structural_spread && !watches[0].0.structural_verified);
        assert!(width_watch_spread(&profile, 0.4));
        let higher = TradingSettings { min_entry_spread: 2.5, ..profile.clone() };
        assert!(discover(&early, &higher).is_empty());
        for rejected in [
            quotes((101.0, 101.5), wide), quotes(narrow, (98.8, 100.0)),
            quotes((100.39, 100.4), wide), quotes((106.0, 106.01), wide),
            quotes((99.99, 100.0), (101.0, 101.5)),
        ] {
            assert!(discover(&rejected, &profile).is_empty());
        }
        let disabled = TradingSettings { disabled_exchanges: vec!["binance".into()], ..profile.clone() };
        assert!(discover(&prices, &disabled).is_empty());
        let thin = TradingSettings { min_volume_millions: 2.1, ..profile.clone() };
        assert!(discover(&prices, &thin).is_empty());
        prices.get_mut("kucoin").unwrap().get_mut(pair).unwrap().volume_updated_ms = 0;
        assert!(discover(&prices, &profile).is_empty());
        let after = *map.get(&key).unwrap();
        assert_eq!(before.last_ts, after.last_ts);
        assert_eq!(before.premium_12.ema, after.premium_12.ema);
        assert_eq!(before.premium_12.last_nonpositive, after.premium_12.last_nonpositive);
        assert!(!FIRST_SEEN.get().unwrap().contains_key(&key));
        map.get_mut(&key).unwrap().last_ts -= MAX_HISTORY_GAP_SECS + 1.0;
        assert!(discover(&quotes(narrow, wide), &profile).is_empty());
    }

    #[test]
    fn warmup_preserves_both_directions_and_ignores_a_fictitious_startup_cross() {
        let pair = "TESTOPPOSITEUSDT";
        let ts = TechnicalSettings {
            spread_threshold: 0.5,
            ..Default::default()
        };
        let prices = test_prices(pair, 0.0, 0.002);
        let initial = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert_eq!(initial.len(), 2);
        assert!(initial
            .iter()
            .all(|row| !row.has_structural_spread && !row.structural_verified));
        assert_eq!(
            warmup_ema_from_premiums(&positive_history(pair, 96), &ts),
            1
        );

        let rows = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert_eq!(rows.len(), 2);
        let (price, funding) = (&rows[0], &rows[1]);
        assert_eq!(price.direction, "binance>kucoin");
        assert_eq!(price.spread, 1.0);
        assert!(price.structural_verified && price.has_structural_spread);
        assert!(price.structural_min > 0.0);
        assert_eq!(funding.direction, "kucoin>binance");
        assert_eq!(funding.spread, (99.99_f64 - 101.01) / 101.01 * 100.0);
        assert!(funding.structural_verified && !funding.has_structural_spread);
        assert!(funding.structural_max < 0.0);
        assert!(price.structural_spread > funding.structural_spread);
        assert!(price.spread_sigma_pct > funding.spread_sigma_pct);
    }

    #[test]
    fn precise_quotes_and_ema_preserve_a_positive_entry_budget() {
        use crate::engine::scanner_common::{directional_ioc_break_even_pct, entry_execution_budget};

        let pair = "TESTPRECISEENTRYUSDT";
        let ts = TechnicalSettings {
            // Give the fixture equal candle weights and eliminate wall-clock decay.
            ema_tau_secs: 1.0e30,
            spread_threshold: 0.5,
            ..Default::default()
        };
        let mut history = positive_history(pair, 96);
        for (i, candle) in history.iter_mut().enumerate() {
            candle.1 = 0.65868 + (i % 2) as f64 * 0.00001;
            candle.2 = -candle.1 / (1.0 + candle.1 / 100.0);
        }
        assert_eq!(warmup_ema_from_premiums(&history, &ts), 1);
        let prices = test_prices(pair, 0.0, 0.0);
        for (venue, bid, ask) in [("binance", 1.0055, 1.0056), ("kucoin", 0.9923, 0.9924)] {
            let mut map = prices.get_mut(venue).unwrap();
            let quote = map.get_mut(pair).unwrap();
            quote.bid = bid;
            quote.ask = ask;
            quote.price = (bid + ask) / 2.0;
        }
        let rows = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.direction, "binance>kucoin");
        assert!(row.structural_verified && row.has_structural_spread);
        assert_eq!(row.spread, (1.0055_f64 - 0.9924) / 0.9924 * 100.0);
        assert!((row.structural_spread - 0.6686958964842976).abs() < 1e-12);
        assert!((row.spread_sigma_pct - 0.00001 * 2.0_f64.sqrt()).abs() < 1e-12);

        let cost = |gross| directional_ioc_break_even_pct(0.0005, 0.0006, true, gross);
        let budget = |gross, base| entry_execution_budget(gross, 1.0, 5.0, base, 0.35, cost(gross));
        let required = row.structural_spread + cost(row.spread) + 0.35;
        assert!((required - 1.32001592872936).abs() < 1e-12);
        assert!(budget(row.spread, row.structural_spread).is_some());
        assert!(budget(1.3200, 0.6687).is_none());
    }

    #[test]
    fn delayed_warmup_matches_observing_each_live_tick_after_history() {
        let tau = 86_400.0;
        for gap in [0.0, 60.0, 890.0] {
            let mut merged = EmaEntry::new(1_000.0, 0.8, -0.79);
            let mut replayed = merged;
            let start = merged.last_ts + gap;
            let mut live = EmaEntry::new(start, 0.6, -0.59);
            replayed.observe(start, 0.6, -0.59, tau);
            for (elapsed, a, b, tick_tau) in [
                (15.0, 1.8, -1.77, tau),
                (180.0, 1.9, -1.86, 3_600.0),
                (900.0, 1.7, -1.67, tau),
            ] {
                live.observe(start + elapsed, a, b, tick_tau);
                replayed.observe(start + elapsed, a, b, tick_tau);
            }
            assert!(merged.merge_live(live, tau));
            assert!((merged.premium_12.ema - replayed.premium_12.ema).abs() < 1e-12);
            assert!((merged.premium_21.ema - replayed.premium_21.ema).abs() < 1e-12);
            assert_eq!(merged.last_ts, replayed.last_ts);
        }
    }

    #[test]
    fn overlapping_warmup_replays_only_ticks_after_the_matched_close() {
        let tau = 86_400.0;
        for close in [1_800.0, 2_700.0, 3_600.0] {
            let mut merged = EmaEntry::new(close, 0.65, -0.64);
            let mut replayed = merged;
            let mut live = EmaEntry::new(1_650.0, -0.1, 0.1);
            // One tick straddles two closes. Another lands exactly on
            // a close. The last 15-minute candle may be missing on one side.
            for (at, a, b, tick_tau) in [
                (1_725.0, 2.5, -2.4, tau),
                (2_715.0, 1.35, -1.33, 3_600.0),
                (2_716.0, 1.29, -1.28, tau),
                (3_600.0, 0.42, -0.41, 7_200.0),
            ] {
                live.observe(at, a, b, tick_tau);
                if at > close {
                    replayed.observe(at, a, b, tick_tau);
                }
            }
            assert!(merged.merge_live(live, tau));
            assert!((merged.premium_12.ema - replayed.premium_12.ema).abs() < 1e-12);
            assert!((merged.premium_21.ema - replayed.premium_21.ema).abs() < 1e-12);
            assert_eq!(merged.premium_12.last_nonpositive, Some(1_650.0));
            assert_eq!(merged.premium_21.last_nonpositive, Some(3_600.0));
            assert_eq!(merged.last_ts, 3_600.0);
            assert!(merged.pending.is_none());
        }
    }

    #[test]
    fn overlaps_ignore_pre_close_prices_but_keep_pre_and_post_close_vetoes() {
        let tau = 86_400.0;
        let close = 1_800.0;
        for first in [0.10, 2.50] {
            let mut merged = EmaEntry::new(close, 0.65, -0.64);
            let mut live = EmaEntry::new(close - 60.0, first, -first);
            live.observe(close, 0.0, 0.0, tau);
            for i in 1..=6_000 {
                live.observe(close + f64::from(i) / 10.0, 1.35, -1.33, tau);
            }
            let mut unmatched = EmaEntry::new(close + 1.0, 0.65, -0.64);
            assert!(!unmatched.merge_live(live, tau));
            assert_eq!(unmatched.premium_12.ema, 0.65);
            assert!(merged.merge_live(live, tau));
            let expected = 0.65 + (1.0 - (-600.0 / tau).exp()) * (1.35 - 0.65);
            assert!((merged.premium_12.ema - expected).abs() < 1e-11);
            assert_eq!(merged.premium_12.last_nonpositive, Some(close));
            assert_eq!(merged.premium_21.last_nonpositive, Some(close + 600.0));
        }
    }

    #[test]
    fn delayed_history_replaces_a_live_baseline_even_after_live_verification() {
        let pair = "TESTLATEOVERLAPUSDT";
        let key = format!("{pair}|binance|kucoin");
        let ts = TechnicalSettings { ema_tau_secs: 86_400.0, ..Default::default() };
        let step = crate::ema_warmup::CANDLE_SECS as i64;
        let close = ((crate::engine::utils::now_secs() - 120) / step * step) as f64;
        let mut history = positive_history(pair, 96);
        for (i, candle) in history.iter_mut().enumerate() {
            candle.0 = close - (96 - i) as f64 * step as f64;
            candle.1 = 0.65;
            candle.2 = -0.64;
        }
        let mut live = EmaEntry::new(close - 700.0, 2.5, -2.4);
        for i in 1..=175 {
            live.observe(close - 700.0 + f64::from(i) * 4.0, 2.5, -2.4, ts.ema_tau_secs);
        }
        for i in 1..=30 {
            live.observe(close + f64::from(i) * 4.0, 1.35, -1.33, ts.ema_tau_secs);
        }
        let map = STRUCTURAL_EMA.get_or_init(DashMap::new);
        map.insert(key.clone(), live);
        VERIFIED_KEYS.get_or_init(DashSet::new).insert(key.clone());
        assert_eq!(warmup_ema_from_premiums(&history, &ts), 1);
        let loaded = *map.get(&key).unwrap();
        let alpha = 1.0 - (-120.0 / ts.ema_tau_secs).exp();
        assert!((loaded.premium_12.ema - (0.65 + alpha * 0.70)).abs() < 1e-12);
        assert!((loaded.premium_21.ema - (-0.64 - alpha * 0.69)).abs() < 1e-12);
        assert_eq!(loaded.last_ts, close + 120.0);
        assert!(loaded.pending.is_none());
        assert_eq!(warmup_ema_from_premiums(&history, &ts), 0);
    }

    #[test]
    fn history_diagnostics_count_only_the_first_failure_per_route() {
        let history = positive_history("TESTGAPREASONUSDT", 96);
        let ts = TechnicalSettings::default();
        let mut failures = HistoryRejections::default();
        let mut stale = history.clone();
        for point in &mut stale {
            point.0 -= 3600.0;
        }
        let mut gap = history.clone();
        gap.drain(30..32);
        for rows in [&history[..0], &history[..79], &history[17..], &stale[..], &gap[..]] {
            assert_eq!(warmup_with_diagnostics(rows, &ts, &mut failures), 0);
        }
        assert_eq!(failures.unmatched, 1);
        assert_eq!(failures.too_few, 1);
        assert_eq!(failures.short_window, 1);
        assert_eq!(failures.stale, 1);
        assert_eq!(failures.internal_gap, 1);
    }

    #[test]
    fn warmup_cannot_verify_a_gap_inside_history_or_before_live() {
        let pair = "TESTMERGEGAPUSDT";
        let key = format!("{pair}|binance|kucoin");
        let ts = TechnicalSettings::default();
        let history = positive_history(pair, 96);
        let mut missing = history.clone();
        missing.drain(30..32);
        assert_eq!(warmup_ema_from_premiums(&missing, &ts), 0);

        // Simulate a live restart after the initial history-age check.
        let start = history.last().unwrap().0 + MAX_HISTORY_GAP_SECS + 1.0;
        let map = STRUCTURAL_EMA.get_or_init(DashMap::new);
        map.insert(key.clone(), EmaEntry::new(start, 1.0, -1.0));
        assert_eq!(warmup_ema_from_premiums(&history, &ts), 0);
        assert_eq!(map.get(&key).unwrap().observed_since, start);
        assert!(!VERIFIED_KEYS.get().unwrap().contains(&key));
        assert!(!HISTORICALLY_VERIFIED_KEYS.get().unwrap().contains(&key));
        map.remove(&key);
    }

    #[test]
    fn actual_live_cross_survives_history_merge_even_on_first_tick() {
        for first in [-0.1, 0.0, 0.1] {
            let mut historical = EmaEntry::new(1_000.0, 0.1, -0.1);
            let mut live = EmaEntry::new(90_000.0, first, -first);
            if first > 0.0 {
                live.observe(90_001.0, -0.1, 0.1, 86_400.0);
            }
            live.observe(90_002.0, 0.1, -0.1, 86_400.0);
            assert!(historical.merge_live(live, 86_400.0));
            assert!(!historical
                .premium_12
                .persistent(historical.observed_since, 90_003.0));
            assert!(historical
                .premium_12
                .persistent(historical.observed_since, 176_002.0));
        }
    }

    #[test]
    fn stale_history_expires_until_fresh_coverage_is_loaded() {
        let pair = "TESTSTALEUSDT";
        let key = format!("{pair}|binance|kucoin");
        let ts = TechnicalSettings::default();
        let prices = test_prices(pair, 0.0, 0.0);
        let history = positive_history(pair, 96);
        assert_eq!(warmup_ema_from_premiums(&history, &ts), 1);
        let map = STRUCTURAL_EMA.get().unwrap();
        assert_eq!(map.get(&key).unwrap().last_ts, history.last().unwrap().0);

        map.get_mut(&key).unwrap().last_ts -= 60.0;
        let rows = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert!(rows[0].structural_verified && rows[0].has_structural_spread);

        map.get_mut(&key).unwrap().last_ts -= MAX_HISTORY_GAP_SECS + 1.0;
        let rows = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert!(!rows[0].structural_verified && !rows[0].has_structural_spread);
        assert!(unverified_ema_keys().contains(&key));

        let mut stale = history.clone();
        for row in &mut stale {
            row.0 -= MAX_HISTORY_GAP_SECS + 1.0;
        }
        assert_eq!(warmup_ema_from_premiums(&stale, &ts), 0);
        assert_eq!(warmup_ema_from_premiums(&history, &ts), 1);
        let rows = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert!(rows[0].structural_verified && rows[0].has_structural_spread);
    }

    #[test]
    fn background_history_replaces_only_expired_evidence_and_keeps_vetoes() {
        let pair = "TESTEXPIREDRETRYUSDT";
        let key = format!("{pair}|binance|kucoin");
        let ts = TechnicalSettings::default();
        let history = positive_history(pair, 96);
        let end = history.last().unwrap().0;
        let stale = end - MAX_HISTORY_GAP_SECS - 1.0;
        assert_eq!(warmup_ema_from_premiums(&history, &ts), 1);
        let map = STRUCTURAL_EMA.get().unwrap();
        {
            let mut slot = map.get_mut(&key).unwrap();
            *slot = EmaEntry::new(stale, -0.5, 0.5);
            slot.pending = None;
        }
        let seen = FIRST_SEEN.get_or_init(DashMap::new);
        seen.insert(key.clone(), ObservationQuality { first: stale, last: stale, count: 1 });
        assert!(!history_is_current(&key, end));
        assert_eq!(warmup_ema_from_premiums(&history[..70], &ts), 0);
        assert_eq!(map.get(&key).unwrap().last_ts, stale);
        assert!(seen.contains_key(&key));

        assert_eq!(warmup_ema_from_premiums(&history, &ts), 1);
        let refreshed = *map.get(&key).unwrap();
        assert_eq!(refreshed.last_ts, end);
        assert!(refreshed.premium_12.ema > 0.0);
        assert_eq!(refreshed.premium_12.last_nonpositive, Some(stale));
        assert_eq!(refreshed.premium_21.last_nonpositive, Some(end));
        assert!(!refreshed.premium_12.persistent(refreshed.observed_since, end));
        assert!(!seen.contains_key(&key));
        // A second response queued while the entry was stale must not
        // overwrite the now-fresh history, even with conflicting prices.
        let mut delayed = history;
        delayed.last_mut().unwrap().1 = -1.0;
        assert_eq!(warmup_ema_from_premiums(&delayed, &ts), 0);
        assert_eq!(map.get(&key).unwrap().premium_12.last_nonpositive, Some(stale));
    }

    #[test]
    fn retry_does_not_shorten_a_verified_live_day_or_erase_a_crossing() {
        let ts = TechnicalSettings::default();
        for (pair, live_cross, candle_cross) in [
            ("TESTLIVEFULLUSDT", false, false),
            ("TESTLIVECROSSUSDT", true, false),
            ("TESTCANDLECROSSUSDT", false, true),
        ] {
            let key = format!("{pair}|binance|kucoin");
            let mut history = positive_history(pair, 84);
            if candle_cross {
                history[25].1 = -0.1;
                history[25].2 = 0.1;
            }
            let end = history.last().unwrap().0;
            let start = end - 90_000.0;
            let mut live = EmaEntry::new(start, 0.2, -0.2);
            let mut quality = ObservationQuality::default();
            for i in 0..=22_500 {
                let at = start + f64::from(i) * 4.0;
                let x = if live_cross && i == 22_000 { -0.1 } else { 0.2 };
                live.observe(at, x, -x, ts.ema_tau_secs);
                quality.observe(at);
            }
            let map = STRUCTURAL_EMA.get_or_init(DashMap::new);
            map.insert(key.clone(), live);
            FIRST_SEEN.get_or_init(DashMap::new).insert(key.clone(), quality);
            VERIFIED_KEYS.get_or_init(DashSet::new).insert(key.clone());
            assert_eq!(warmup_ema_from_premiums(&history, &ts), 1);
            let row = *map.get(&key).unwrap();
            assert_eq!(row.observed_since, start);
            assert_eq!(
                row.premium_12.persistent(row.observed_since, end),
                !live_cross && !candle_cross
            );
            assert!(!row.premium_21.persistent(row.observed_since, end));
        }
    }

    #[test]
    fn live_prefix_requires_a_full_recent_continuous_window() {
        let end = 100_000.0;
        let mut live = EmaEntry::new(1_000.0, 0.2, -0.2);
        live.last_ts = end;
        let mut q = ObservationQuality { count: 24_000, first: 900.0, last: end };
        assert_eq!(q.continuous_window_start(live, end), Some(1_000.0));
        assert_eq!(q.continuous_window_start(live, end + 6.0), None);
        q.first = end - STRUCTURAL_WINDOW_SECS;
        assert_eq!(q.continuous_window_start(live, end), None);
        q.first = 900.0;
        q.observe(end + 6.0);
        assert_eq!(q.continuous_window_start(live, end + 6.0), None);
    }

    #[test]
    fn equal_decimal_midpoints_reset_both_premium_clocks_without_rounding_prices() {
        // Both XLM midpoints are exactly 0.119265 in the public quote.
        let a = 0.11926_f64 + 0.11927;
        let b = 0.11921_f64 + 0.11932;
        let (ab, ba) = ((a / b - 1.0) * 100.0, (b / a - 1.0) * 100.0);
        assert!(ab > 0.0 && ba < 0.0);
        let at = 90_000.0;
        let seed = EmaEntry::new(at, ab, ba);
        assert_eq!(seed.premium_12.ema, ab);
        assert_eq!(seed.premium_21.ema, ba);
        assert_eq!(seed.premium_12.last_nonpositive, Some(at));
        assert_eq!(seed.premium_21.last_nonpositive, Some(at));

        for (forward, reverse) in [(ab, ba), (ba, ab)] {
            let mut live = EmaEntry::new(1_000.0, 0.8, -0.79);
            assert!(live.premium_12.persistent(live.observed_since, at));
            live.observe(at, forward, reverse, 86_400.0);
            live.observe(at + 1.0, 0.8, -0.79, 86_400.0);
            assert_eq!(live.premium_12.last_nonpositive, Some(at));
            let boundary = at + STRUCTURAL_WINDOW_SECS;
            assert!(!live.premium_12.persistent(live.observed_since, boundary));
            assert!(live.premium_12.persistent(live.observed_since, boundary + 1.0));
        }
    }

    #[test]
    fn a_resolvable_half_tick_preserves_the_positive_direction() {
        let premium = ((0.11926_f64 + 0.11927) / (0.11921 + 0.11931999) - 1.0) * 100.0;
        assert!(premium > MID_ROUNDOFF_PCT);
        let mut p = Premium::new(premium, 1_000.0);
        p.observe(premium, 2_000.0, 0.1, 1_000.0, 86_400.0);
        assert_eq!(p.last_nonpositive, None);
        assert_eq!(p.ema, premium);
        for value in [0.0, -premium, f64::NAN, f64::INFINITY] {
            assert!(breaks_positive_premium(value));
        }
    }

    #[test]
    fn short_history_does_not_grant_directional_persistence() {
        let pair = "TESTPARTIALUSDT";
        let prices = test_prices(pair, 0.0, 0.0);
        let ts = TechnicalSettings::default();
        assert_eq!(
            warmup_ema_from_premiums(&positive_history(pair, 80), &ts),
            1
        );
        let rows = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert_eq!(rows.len(), 1);
        assert!(rows[0].structural_verified);
        assert!(!rows[0].has_structural_spread);
        let p = Premium::new(0.5, 1_000.0);
        assert!(!p.persistent(1_000.0, 87_000.0));
        assert!(p.persistent(1_000.0, 87_001.0));
    }

    #[test]
    fn aligned_or_immaterial_funding_never_duplicates_the_price_row() {
        let ts = TechnicalSettings {
            spread_threshold: 0.5,
            ..Default::default()
        };
        for (a, b) in [(0.002, 0.0), (0.0, 0.0001), (f64::NAN, 0.002)] {
            let rows = compute_spreads(&test_prices("TESTALIGNEDUSDT", a, b), 0.0, &ts, &EngineContext::default());
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].direction, "binance>kucoin");
        }
    }

    #[test]
    fn per_contract_rates_can_add_or_remove_the_opposing_direction() {
        let pair = "TESTCONTRACTWATCHUSDT";
        let market = |a, b| {
            let quotes = test_prices(pair, a, b);
            {
                let mut venue = quotes.get_mut("binance").unwrap();
                let quote = venue.get_mut(pair).unwrap();
                quote.bid = 100.25;
                quote.ask = 100.26;
                quote.price = 100.255;
            }
            quotes
        };
        let prices = market(0.0008, 0.0);
        let ctx = EngineContext::default();
        let ts = TechnicalSettings { spread_threshold: 0.2, ..Default::default() };
        let now = crate::engine::utils::now_ms();
        let set = |exchange: &str, rate, fetched_at| {
            ctx.funding_rates.insert(format!("{exchange}:{pair}"), crate::state::FundingInfo {
                rate, next_ts: now + 120_000, fetched_at,
            });
        };
        set("kucoin", 0.005, now);
        assert_eq!(compute_spreads(&prices, 0.0, &ts, &ctx).len(), 1);
        set("binance", 0.0, now);
        let rows = compute_spreads(&prices, 0.0, &ts, &ctx);
        assert_eq!(rows.len(), 2);
        for row in &rows {
            assert!(row.spread.abs() <= crate::engine::scanner_common::FUNDING_CAPTURE_MAX_BASIS_PCT);
            let rates = if row.exchange_a == "binance" {
                (row.funding_a, row.funding_b)
            } else {
                (row.funding_b, row.funding_a)
            };
            assert_eq!(rates, (0.0, 0.005));
        }
        assert!(rows.iter().any(|r| r.direction == "kucoin>binance"));
        set("binance", 0.0, now - 30_001);
        assert_eq!(compute_spreads(&prices, 0.0, &ts, &ctx).len(), 1);
        // Re-run discovery with an expired leg: the UI sees only the
        // original ticker rates, the missed direction can only be probed.
        let profile = TradingSettings {
            is_active: true, min_volume_millions: 0.5, max_holding_time_ms: 600_000,
            ..Default::default()
        };
        let discover = |quotes: &PriceMap, profile: &TradingSettings| {
            compute_spreads_with_rechecks(quotes, 0.0, &ts, &ctx, std::slice::from_ref(profile))
        };
        let (rows, probes, _) = discover(&prices, &profile);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.direction, "binance>kucoin");
        assert_eq!(row.funding_a + row.funding_b, 0.0008);
        assert_eq!(probes, vec![(pair.to_string(), row.exchange_a.clone(), row.exchange_b.clone())]);
        let short = TradingSettings { max_holding_time_ms: 100_000, ..profile.clone() };
        let thin = TradingSettings { min_volume_millions: 3.0, ..profile.clone() };
        let blocked = TradingSettings { disabled_exchanges: vec!["kucoin".into()], ..profile.clone() };
        for excluded in [short, thin, blocked] {
            assert!(discover(&prices, &excluded).1.is_empty());
        }
        let hidden = TechnicalSettings { spread_threshold: 0.5, ..ts.clone() };
        let (rows, probes, _) = compute_spreads_with_rechecks(
            &prices, 0.0, &hidden, &ctx, std::slice::from_ref(&profile),
        );
        assert!(rows.is_empty());
        assert_eq!(probes.len(), 1);
        let outdated = market(0.0, 0.005);
        // A material ticker already has the ordinary public probe.
        assert!(discover(&outdated, &profile).1.is_empty());
        set("binance", 0.0049, now);
        assert!(discover(&prices, &profile).1.is_empty());
        let rows = compute_spreads(&outdated, 0.0, &ts, &ctx);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].direction, "binance>kucoin");
    }

    #[test]
    fn opposing_ticker_outside_funding_basis_keeps_only_a_public_recheck() {
        let pair = "TESTOPPOSINGTICKERUSDT";
        let ctx = EngineContext::default();
        let now = crate::engine::utils::now_ms();
        for (exchange, rate) in [("binance", 0.006), ("kucoin", 0.0)] {
            ctx.funding_rates.insert(format!("{exchange}:{pair}"), crate::state::FundingInfo {
                rate, next_ts: now + 180_000, fetched_at: now - 30_001,
            });
        }
        let profile = TradingSettings {
            is_active: true, min_volume_millions: 0.5, max_holding_time_ms: 600_000,
            ..Default::default()
        };
        let discover = |binance: (f64, f64), kucoin: (f64, f64), spread_max, profiles: &[TradingSettings]| {
            let prices = test_prices(pair, 0.0, 0.0015);
            for (venue, (bid, ask)) in [("binance", binance), ("kucoin", kucoin)] {
                let mut map = prices.get_mut(venue).unwrap();
                let quote = map.get_mut(pair).unwrap();
                quote.bid = bid;
                quote.ask = ask;
                quote.price = (bid + ask) / 2.0;
            }
            let ts = TechnicalSettings { spread_threshold: 2.0, spread_max, ..Default::default() };
            compute_spreads_with_rechecks(&prices, 0.0, &ts, &ctx, profiles)
        };
        let profiles = std::slice::from_ref(&profile);
        // The cached direction is inside the basis limit for either sign.
        // Neither its rates nor its direction may enter the discovery rows.
        for (binance, kucoin) in [
            ((100.49, 100.51), (99.99, 100.0)),
            ((100.100, 100.101), (100.602, 100.603)),
        ] {
            let (rows, probes, _) = discover(binance, kucoin, 1.0, profiles);
            assert_eq!(rows.len(), 1);
            let row = &rows[0];
            assert_eq!(row.direction, "kucoin>binance");
            assert_eq!(row.spread, (kucoin.0 - binance.1) / binance.1 * 100.0);
            assert_eq!(row.funding_a + row.funding_b, 0.0015);
            assert!(!crate::funding_watch(row, profiles, &ctx, 0.0005, now).probe);
            assert_eq!(probes, vec![(pair.to_string(), row.exchange_a.clone(), row.exchange_b.clone())]);
        }

        // Both tickers display as -0.5000%, but only the second is within the limit.
        let binance = (100.47, 99.99 / (1.0 - 0.0050004));
        let kucoin = (99.99, 100.0);
        let (rows, probes, _) = discover(binance, kucoin, 1.0, profiles);
        assert!((rows[0].spread + 0.50004).abs() < 1e-12);
        assert!(!crate::funding_watch(&rows[0], profiles, &ctx, 0.0005, now).probe);
        assert_eq!(probes.len(), 1);
        let (rows, probes, _) = discover(binance, kucoin, 0.5, profiles);
        assert!(rows.is_empty(), "the raw price cap applies");
        assert_eq!(probes.len(), 1);
        assert!(discover(binance, kucoin, 0.45, profiles).1.is_empty());

        let binance = (100.47, 99.99 / (1.0 - 0.0049996));
        let (rows, probes, _) = discover(binance, kucoin, 1.0, profiles);
        assert!((rows[0].spread + 0.49996).abs() < 1e-12);
        assert!(crate::funding_watch(&rows[0], profiles, &ctx, 0.0005, now).probe);
        assert!(probes.is_empty(), "the emitted ticker already triggers a probe");
        let narrow = TradingSettings { max_entry_spread: 0.49, ..profile.clone() };
        assert_eq!(discover(binance, kucoin, 1.0, std::slice::from_ref(&narrow)).1.len(), 1);
        // A second profile is still warming the schedule and can probe the ticker.
        let warming = TradingSettings { max_holding_time_ms: 200_000, ..profile };
        assert!(discover(binance, kucoin, 1.0, &[narrow, warming]).1.is_empty());
    }

    #[test]
    fn price_threshold_does_not_suppress_the_funding_watch_or_relax_the_maximum() {
        let prices = test_prices("TESTWATCHUSDT", 0.0, 0.002);
        let mut ts = TechnicalSettings {
            spread_threshold: 2.0,
            ..Default::default()
        };
        let rows = compute_spreads(&prices, 0.0, &ts, &EngineContext::default());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].direction, "kucoin>binance");
        ts.spread_max = 0.5;
        assert!(compute_spreads(&prices, 0.0, &ts, &EngineContext::default()).is_empty());
    }

    #[test]
    fn active_profile_prewarms_below_entry_without_lowering_entry_setting() {
        let mut profile = TradingSettings::default();
        profile.is_active = true;
        profile.min_entry_spread = 0.5;

        let threshold = discovery_spread_threshold(0.5, &[profile.clone()]);
        assert!((threshold - 0.20).abs() < 1e-12);
        assert_eq!(profile.min_entry_spread, 0.5);

        profile.is_active = false;
        assert_eq!(discovery_spread_threshold(0.5, &[profile]), 0.5);
    }

    #[test]
    fn more_permissive_diagnostic_threshold_is_preserved() {
        let mut profile = TradingSettings::default();
        profile.is_active = true;
        profile.min_entry_spread = 0.5;

        assert_eq!(discovery_spread_threshold(-1.0, &[profile]), -1.0);
    }

    #[test]
    fn exact_discovery_freshness_rejects_subsecond_rounding_loopholes() {
        let now = 10_000;
        assert!(exact_discovery_sources_are_fresh(5_000, 8_000, now, 5_000));
        assert!(!exact_discovery_sources_are_fresh(4_999, 8_000, now, 5_000));
        assert!(!exact_discovery_sources_are_fresh(5_000, 8_001, now, 5_000));
        assert!(!exact_discovery_sources_are_fresh(
            10_001, 10_000, now, 5_000
        ));
        assert!(!exact_discovery_sources_are_fresh(0, 10_000, now, 5_000));
    }

    #[test]
    fn repeated_cached_quote_cannot_warm_up_ema() {
        let mut q = ObservationQuality::default();
        for _ in 0..1000 {
            assert!(!q.observe(100.0));
        }
        assert_eq!(q.count, 1);
    }

    #[test]
    fn cached_rereads_do_not_bridge_a_gap_on_either_venue() {
        let ctx = EngineContext::default();
        let ts = TechnicalSettings { spread_threshold: 0.5, ..Default::default() };
        let entries = STRUCTURAL_EMA.get_or_init(DashMap::new);
        let verified = VERIFIED_KEYS.get_or_init(DashSet::new);
        let history = HISTORICALLY_VERIFIED_KEYS.get_or_init(DashSet::new);
        for (pair, historical, gap_ms, binance_first, expected) in [
            ("TESTLIVEBOUNDARYUSDT", false, 5_000, true, true),
            ("TESTBINANCEGAPUSDT", false, 5_001, true, false),
            ("TESTKUCOINGAPUSDT", false, 5_001, false, false),
            ("TESTSHORTGAPUSDT", true, 5_001, true, true),
            ("TESTHISTORYBOUNDARYUSDT", true, 1_800_000, false, true),
            ("TESTHISTORYGAPUSDT", true, 1_800_001, false, false),
        ] {
            let prices = test_prices(pair, 0.0, 0.0);
            let key = format!("{pair}|binance|kucoin");
            let at = crate::engine::utils::now_ms() - 10;
            let prior = at - gap_ms;
            let stamp = prior as f64 / 1_000.0;
            let mut entry = EmaEntry::new(stamp - 86_400.0, 1.0, -1.0);
            // Same two quotes sampled twice, two seconds apart. The wall
            // gap alone and the older of the current sources both pass.
            for wall in [stamp, stamp + 2.0] {
                entry.observe(wall, 1.0, -1.0, ts.ema_tau_secs);
                entry.record_sources([prior; 2]);
            }
            entries.insert(key.clone(), entry);
            verified.insert(key.clone());
            if historical {
                history.insert(key.clone());
            }
            let [b, k] = if binance_first { [at, at - 250] } else { [at - 250, at] };
            crate::collector::binance::publish_depth_ticker(
                &mut prices.get_mut("binance").unwrap(), pair, (101.0, 1.0), (101.01, 1.0), b,
            );
            assert!(crate::collector::kucoin::apply_depth_ticker(
                &mut prices.get_mut("kucoin").unwrap(), pair, &[(99.99, 1.0)], &[(100.0, 1.0)], k,
            ));
            for _ in 0..2 {
                let rows = compute_spreads(&prices, 0.0, &ts, &ctx);
                assert_eq!(rows[0].structural_verified, expected, "{pair}");
                assert_eq!(history.contains(&key), historical && expected, "{pair}");
                let entry = *entries.get(&key).unwrap();
                assert_eq!(entry.source_ms, [b, k], "{pair}");
                assert_eq!(
                    entry.premium_12.persistent(entry.observed_since, entry.last_ts + 600.0),
                    expected,
                    "{pair} after live re-verification"
                );
            }
        }
    }

    #[test]
    fn matched_close_bridges_only_the_covered_part_of_a_live_gap() {
        let mut history = EmaEntry::new(10_000.0, 1.0, -1.0);
        history.record_sources([10_000_000; 2]);
        let mut live = EmaEntry::new(10_001.0, -1.0, 1.0);
        live.record_sources([9_999_000, 10_000_500]);
        assert!(history.merge_live(live, 86_400.0));
        assert_eq!(history.source_ms, [10_000_000, 10_000_500]);
        assert_eq!(history.premium_12.last_nonpositive, Some(10_001.0));
        assert_eq!(history.coverage_gap(11_800.5, [11_800_000, 11_800_500]), 1_800.0);
        assert!(history.coverage_gap(11_800.5, [11_800_001, 11_800_500]) > 1_800.0);
    }

    #[test]
    fn observation_gap_requires_new_continuous_history() {
        let mut q = ObservationQuality::default();
        for t in 1..=601 {
            q.observe(t as f64);
        }
        assert!(q.observe(602.0));
        assert!(!q.observe(700.0));
        assert_eq!(q.count, 1);
    }

    #[test]
    fn feed_gap_preserves_historical_verification_only() {
        let verified = DashSet::new();
        let historical = DashSet::new();
        let observations = DashMap::new();
        verified.insert("history".to_string());
        verified.insert("live".to_string());
        historical.insert("history".to_string());
        observations.insert("history".to_string(), ObservationQuality::default());
        observations.insert("live".to_string(), ObservationQuality::default());

        let mut seeded = EmaEntry::new(1_000.0, 0.3, -0.3);
        let mut live = seeded;
        reset_live_verification_after_gap(
            "history", &mut seeded, 90_000.0, &verified, &historical, &observations,
        );
        reset_live_verification_after_gap(
            "live", &mut live, 90_000.0, &verified, &historical, &observations,
        );

        assert_eq!(seeded.observed_since, 1_000.0);
        assert_eq!(live.observed_since, 90_000.0);
        assert!(verified.contains("history"));
        assert!(!verified.contains("live"));
        assert!(!observations.contains_key("history"));
        assert!(!observations.contains_key("live"));
    }

    #[test]
    fn new_live_verification_does_not_restore_pre_gap_direction() {
        let mut live = EmaEntry::new(1_000.0, 0.5, -0.5);
        let tau = 86_400.0;
        for i in 1..=44_500 {
            live.observe(1_000.0 + 2.0 * f64::from(i), 0.6, -0.6, tau);
        }
        assert!(live.premium_12.persistent(live.observed_since, live.last_ts));
        let resumed = 90_006.0;
        assert!(live.coverage_gap(resumed, [0; 2]) > MAX_LIVE_GAP_SECS);
        let before = live.premium_21.last_nonpositive;
        reset_live_verification_after_gap(
            "live", &mut live, resumed, &DashSet::new(), &DashSet::new(), &DashMap::new(),
        );
        assert_eq!(live.premium_21.last_nonpositive, before);
        assert_eq!(live.premium_12.last_nonpositive, None);
        let mut q = ObservationQuality::default();
        let mut verified = false;
        for i in 0..=300 {
            let t = resumed + 2.0 * f64::from(i);
            verified = q.observe(t);
            live.observe(t, 0.7, -0.7, tau);
        }
        assert!(verified);
        assert!(!live.premium_12.persistent(live.observed_since, live.last_ts));
        assert_eq!(
            live.premium_12.interrupted_run(live.observed_since, live.last_ts, live.last_ts + 1.0, -0.1),
            None
        );
        let boundary = resumed + STRUCTURAL_WINDOW_SECS;
        assert!(!live.premium_12.persistent(live.observed_since, boundary));
        assert!(live.premium_12.persistent(live.observed_since, boundary + 0.001));
    }

    #[test]
    fn delayed_candles_keep_the_original_seed_time_across_live_gaps() {
        let tau = 3_600.0;
        for close in [900.0, 1_800.0] {
            let mut live = EmaEntry::new(1_500.0, 0.9, -0.8);
            live.observe(1_801.0, 0.6, -0.5, tau);
            let mut uninterrupted = live;
            reset_live_verification_after_gap(
                "live", &mut live, 1_810.0, &DashSet::new(), &DashSet::new(), &DashMap::new(),
            );
            live.observe(1_810.0, 0.7, -0.6, tau);
            uninterrupted.observe(1_810.0, 0.7, -0.6, tau);
            let mut merged = EmaEntry::new(close, 0.3, -0.2);
            let mut control = merged;
            assert!(merged.merge_live(live, tau));
            assert!(control.merge_live(uninterrupted, tau));
            assert_eq!(merged.premium_12.ema, control.premium_12.ema);
            assert_eq!(merged.premium_21.ema, control.premium_21.ema);
            assert_eq!(merged.observed_since, close);
        }
    }

    #[test]
    fn finite_ema_normalizes_away_the_oldest_sample_seed_bias() {
        let rows = vec![(0.0, -3.0, 3.0), (10.0, 3.0, -3.0)];
        let (a, b) = normalized_finite_ema(&rows, 10.0).unwrap();
        let expected = (-3.0 * (-1.0_f64).exp() + 3.0) / ((-1.0_f64).exp() + 1.0);
        assert!((a - expected).abs() < 1e-12);
        assert!((b + expected).abs() < 1e-12);
        // A first-sample-seeded recurrence would be about 0.79 instead of 1.39.
        assert!(a > 1.3);
    }

    #[test]
    fn finite_ema_preserves_a_constant_baseline() {
        let rows = vec![(0.0, 2.5, -2.5), (10.0, 2.5, -2.5), (20.0, 2.5, -2.5)];
        let (a, b) = normalized_finite_ema(&rows, 86_400.0).unwrap();
        assert!((a - 2.5).abs() < 1e-12);
        assert!((b + 2.5).abs() < 1e-12);
    }
}
