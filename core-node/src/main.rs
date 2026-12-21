//! core-node — single-process CEX arbitrage engine (Tokyo deploy)

mod ema_warmup;
mod settings;
mod spreads;
mod state;

use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::sync::RwLock;

use anyhow::{Context, Result};
use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use futures_util::FutureExt;
use reqwest::Client;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio_rusqlite::Connection;
use tower_http::cors::{Any, CorsLayer};
use tracing::info;

use settings::load_all_settings;
use spreads::{compute_spreads_with_rechecks, discovery_spread_threshold, DISCOVERY_PREWARM_RATIO};
use state::{PriceMap, UpdateSignal};

const CANDIDATE_PREFLIGHT_LIMIT: usize = 24;
const DIAGNOSTIC_L2_PAIR_LIMIT: usize = 2;
const DIAGNOSTIC_MIN_VOLUME_RATIO: f64 = 0.75;
// KuCoin's first Pro top-500 snapshot can take several seconds. Keep a very
// bounded public-only watchlist warm before a liquid route reaches the ordinary
// discounted prewarm gate, so a short executable excursion does not spend its
// lifetime waiting for the initial snapshot. This lane never starts private
// preflight and the scanner still enforces every entry/risk rule. KuCoin's Pro
// collector already supports sixteen retained symbols and Binance's dynamic
// lane supports forty, so use the full conservative KuCoin budget here instead
// of leaving half of it occupied by expired leases while live candidates wait.
const PUBLIC_L2_WARM_PAIR_LIMIT: usize = 16;
const WIDTH_WATCH_LIMIT: usize = 2;
const WIDTH_WATCH_REASON: &str = "public_width_watch";
const EARLY_WIDTH_WATCH_REASON: &str = "public_early_width_watch";
const PUBLIC_L2_WARM_RETENTION_MS: i64 = 60_000;
const PUBLIC_L2_REPLACEMENT_INTERVAL_MS: i64 = 10_000;
const PUBLIC_L2_REPLACEMENT_MARGIN_PCT: f64 = 0.05;

#[cfg(test)]
fn retain_public_warm_route(ctx: &state::EngineContext, row: &shared::SpreadRow, now: i64) -> bool {
    retain_ranked_public_route(ctx, row, WarmPriority::Ordinary, now)
}

fn retain_ranked_public_route(
    ctx: &state::EngineContext, row: &shared::SpreadRow, priority: WarmPriority, now: i64,
) -> bool {
    let key = format!("{}:{}:{}", row.exchange_a, row.exchange_b, row.pair);
    if ctx.public_l2_warm_rows.contains_key(&key) {
        return true;
    }
    let slot = ctx.public_l2_warm_rows.len();
    if slot >= PUBLIC_L2_WARM_PAIR_LIMIT {
        return false;
    }
    // Stagger expiry across the initial cohort.
    let expires_ms = now.saturating_add(PUBLIC_L2_WARM_RETENTION_MS + slot as i64 * 5_000);
    if priority.is_width_watch() {
        let early = priority == WarmPriority::EarlyWidthWatch;
        tracing::info!("[depth] Public width watch pair={} direction={} spread_pct={:.5} early={early} expires_ms={expires_ms}",
            row.pair, row.direction, row.spread);
        *ctx.scanner_status.entry("public_l2_width_nominations_total".into()).or_insert(0) += 1;
        if early {
            *ctx.scanner_status.entry("public_l2_early_width_nominations_total".into()).or_insert(0) += 1;
        }
    } else if priority == WarmPriority::ExpiringCrossing {
        tracing::info!("[depth] Public watch before crossing expiry pair={} spread_pct={:.5}",
            row.pair, row.spread);
        *ctx.scanner_status.entry("public_l2_expiring_crossing_nominations_total".into()).or_insert(0) += 1;
    }
    ctx.public_l2_warm_rows.insert(
        key,
        state::DiagnosticL2Nomination {
            row: row.clone(),
            capture_reason: match priority {
                WarmPriority::EarlyWidthWatch => EARLY_WIDTH_WATCH_REASON,
                WarmPriority::WidthWatch => WIDTH_WATCH_REASON,
                _ => "public_warm",
            },
            nominated_ms: now,
            expires_ms,
        },
    );
    true
}

fn diagnostic_retention_ms(profile: &settings::TradingSettings) -> i64 {
    profile.max_holding_time_ms.clamp(15_000, 1_800_000) + 10_000
}

fn l1_break_even_pct(row: &shared::SpreadRow, fee_a: f64, fee_b: f64) -> f64 {
    let short_a = engine::scanner_common::direction_starts_at(&row.direction, &row.exchange_a);
    engine::scanner_common::directional_ioc_break_even_pct(fee_a, fee_b, short_a, row.spread)
}

/// Reject discovery routes whose common contract grid cannot produce both
/// legs inside the profile's notional tolerance. This mirrors the scanner's
/// lot and volume checks before an impossible route consumes scarce L2 slots.
fn l1_profile_lot(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    multiplier_a: f64,
    multiplier_b: f64,
    volume_tolerance_pct: f64,
) -> Option<engine::scanner_common::LotSize> {
    let [entry_a, entry_b] = engine::scanner::l1_entry_prices(row);
    engine::scanner_common::compute_lot_size(
        profile.trade_volume,
        entry_a,
        entry_b,
        multiplier_a,
        multiplier_b,
        volume_tolerance_pct,
    )
}

type PrewarmGrids = [(engine::specification::Specification, f64, f64); 2];

fn prewarm_grids(
    row: &shared::SpreadRow,
    ctx: &state::EngineContext,
    now: i64,
) -> Option<PrewarmGrids> {
    let grid = |venue: &str| {
        engine::specification::current_grid(ctx, &format!("{venue}:{}", row.pair), now)
    };
    Some([grid(&row.exchange_a)?, grid(&row.exchange_b)?])
}

fn prewarm_lot_is_compatible(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    grids: &PrewarmGrids,
    ts: &settings::TechnicalSettings,
    now: i64,
) -> bool {
    prewarm_quantity(row, profile, grids, ts, now).is_some()
}

fn prewarm_quantity(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    grids: &PrewarmGrids,
    ts: &settings::TechnicalSettings,
    now: i64,
) -> Option<f64> {
    prewarm_quantity_at(engine::scanner::l1_entry_prices(row), profile, grids, ts, now)
}

fn prewarm_quantity_at(
    [a, b]: [f64; 2],
    profile: &settings::TradingSettings,
    grids: &PrewarmGrids,
    ts: &settings::TechnicalSettings,
    now: i64,
) -> Option<f64> {
    engine::scanner::discovery_quantity(
        [a, b], profile, grids.each_ref().map(|(spec, step, tick)| (spec, *step, *tick)), ts, now,
    )
}

/// A retained public lease can outlive its instrument specification. Mandatory
/// books for owned positions and diagnostics are tracked separately in wanted.
fn prune_invalid_public_grids(
    ctx: &state::EngineContext,
    profiles: &[settings::TradingSettings],
    ts: &settings::TechnicalSettings,
    now: i64,
) {
    ctx.public_l2_warm_rows.retain(|_, lease| {
        let row = &lease.row;
        let Some(grids) = prewarm_grids(row, ctx, now) else { return false };
        profiles.iter().any(|profile| {
            profile.is_active && profile.strategy_type == "ema"
                && !profile.disabled_exchanges.contains(&row.exchange_a)
                && !profile.disabled_exchanges.contains(&row.exchange_b)
                && prewarm_lot_is_compatible(row, profile, &grids, ts, now)
        })
    });
}

/// Never evict a nominated outcome path for a newer spike, or extend its
/// deadline forever. Missing the next nomination is explicit and preferable to
/// silently truncating the ten-minute outcome of the previous one.
fn retain_diagnostic(
    ctx: &state::EngineContext,
    key: String,
    nomination: state::DiagnosticL2Nomination,
) -> bool {
    if ctx.diagnostic_l2_rows.contains_key(&key) {
        return true;
    }
    if ctx.diagnostic_l2_rows.len() >= DIAGNOSTIC_L2_PAIR_LIMIT {
        return false;
    }
    ctx.diagnostic_l2_rows.insert(key, nomination);
    ctx.diagnostic_l2_nominations
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    true
}

/// An OPEN position can leave the entry ranking at any time. Use only a
/// spare diagnostic request for its missing or expired book. The supervisor
/// never waits for this fetch and keeps its existing stop fallback.
fn refresh_owned_book(
    owned: &[state::OwnedBook],
    venue: &str,
    cursor: &mut usize,
    ctx: &state::EngineContext,
    now: i64,
    mut schedule: impl FnMut(&str, f64) -> bool,
) -> bool {
    use engine::utils::local_timestamp_is_fresh;
    for offset in 0..owned.len() {
        let index = (*cursor + offset) % owned.len();
        let leg = &owned[index];
        let Some((exchange, pair)) = leg.key.split_once(':') else { continue };
        if exchange != venue || pair.is_empty() {
            continue;
        }
        let Some(grid) = leg.open_grid else { continue };
        if ctx.l2_books.get(&leg.key).is_some_and(|book| {
            local_timestamp_is_fresh(now, book.oldest_source_ms(), 750)
                && local_timestamp_is_fresh(now, book.received_ms, 750)
        }) {
            continue;
        }
        let Some((_, step, tick)) = engine::specification::current_grid(ctx, &leg.key, now)
            else { continue };
        if (step, tick) == grid && schedule(pair, step) {
            // Only a successful reservation advances this venue's queue.
            *cursor = (index + 1) % owned.len();
            return true;
        }
    }
    false
}

// Both spread directions use the same two public books. A live nomination
// also appears in the retained map and must consume only one refresh slot.
fn schedule_diagnostic_books<'a>(
    rows: &mut Vec<&'a shared::SpreadRow>,
    row: &'a shared::SpreadRow,
) {
    if rows.len() < DIAGNOSTIC_L2_PAIR_LIMIT && !rows.iter().any(|old| {
        old.pair == row.pair
            && ((old.exchange_a == row.exchange_a && old.exchange_b == row.exchange_b)
                || (old.exchange_a == row.exchange_b && old.exchange_b == row.exchange_a))
    }) {
        rows.push(row);
    }
}

/// Select an unstable route only for passive public-book recording.
///
/// This deliberately requires the full configured entry/deviation economics,
/// rather than the discounted discovery budget. A matching route is never a
/// trade candidate: the ordinary scanner still rejects its unstable structural
/// regime, and this lane does not run the private candidate preflight.
fn diagnostic_l2_profile_matches(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    break_even_pct: f64,
) -> bool {
    if !profile.is_active
        || profile.strategy_type != "ema"
        || profile.disabled_exchanges.contains(&row.exchange_a)
        || profile.disabled_exchanges.contains(&row.exchange_b)
        || row.vol_a < profile.min_volume_millions * 1_000_000.0
        || row.vol_b < profile.min_volume_millions * 1_000_000.0
        || engine::scanner_common::directional_structural_regime_is_stable(
            row.structural_verified,
            row.has_structural_spread,
            row.structural_min,
            row.structural_max,
        )
    {
        return false;
    }
    let Some(structural_reserve) = engine::scanner_common::configured_structural_reserve(
        profile.min_structural_deviation,
        row.structural_verified,
        row.structural_spread,
    ) else {
        return false;
    };
    engine::scanner_common::entry_execution_budget(
        row.spread,
        profile.min_entry_spread,
        profile.max_entry_spread,
        structural_reserve,
        profile.min_structural_deviation,
        break_even_pct,
    )
    .is_some()
}

/// Select a stable route which passes the full L1 economic budget but misses
/// only the configured 24h-volume gate by a bounded amount. This is passive
/// evidence collection: the normal scanner still enforces the complete volume
/// threshold and this lane never performs private preflight or places orders.
fn low_volume_diagnostic_l2_profile_matches(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    break_even_pct: f64,
) -> bool {
    let configured_volume = profile.min_volume_millions * 1_000_000.0;
    let observed_volume = row.vol_a.min(row.vol_b);
    if !profile.is_active
        || profile.strategy_type != "ema"
        || profile.disabled_exchanges.contains(&row.exchange_a)
        || profile.disabled_exchanges.contains(&row.exchange_b)
        || !configured_volume.is_finite()
        || configured_volume <= 0.0
        || !row.vol_a.is_finite()
        || !row.vol_b.is_finite()
        || !observed_volume.is_finite()
        || observed_volume < configured_volume * DIAGNOSTIC_MIN_VOLUME_RATIO
        || observed_volume >= configured_volume
        || !engine::scanner_common::directional_structural_regime_is_stable(
            row.structural_verified,
            row.has_structural_spread,
            row.structural_min,
            row.structural_max,
        )
    {
        return false;
    }
    let Some(structural_reserve) = engine::scanner_common::configured_structural_reserve(
        profile.min_structural_deviation,
        row.structural_verified,
        row.structural_spread,
    ) else {
        return false;
    };
    engine::scanner_common::entry_execution_budget(
        row.spread,
        profile.min_entry_spread,
        profile.max_entry_spread,
        structural_reserve,
        profile.min_structural_deviation,
        break_even_pct,
    )
    .is_some()
}

fn funding_l1_estimate(
    row: &shared::SpreadRow,
    rates: (f64, f64),
    fa: f64,
    fb: f64,
) -> Option<(engine::scanner_common::FundingTerms, [f64; 2])> {
    use engine::scanner_common as risk;
    let short_a = risk::direction_starts_at(&row.direction, &row.exchange_a);
    let (a, b, close_a, close_b) = if short_a {
        (row.bid_a, row.ask_b, row.ask_a, row.bid_b)
    } else {
        (row.ask_a, row.bid_b, row.bid_a, row.ask_b)
    };
    let terms = risk::FundingTerms::at(short_a, rates, a, b)?;
    let unwind = risk::entry_liquidation_by_leg(short_a, a, b, close_a, close_b, 1.0, fa, fb)?;
    Some((terms, unwind))
}

/// Use the existing public schedule probe to start the depth stream up to
/// one minute before the capture window. No requests or private preparation.
fn public_funding_warm_score(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    ctx: &state::EngineContext,
    now: i64,
    fa: f64,
    fb: f64,
) -> Option<f64> {
    use engine::{funding_guard, scanner_common as risk};
    let edge = |a, b| risk::directional_funding_edge_pct(&row.exchange_a, &row.direction, a, b);
    let discovery_edge = edge(row.funding_a, row.funding_b)?;
    if discovery_edge < risk::FUNDING_CAPTURE_WATCH_EDGE_PCT
        || row.spread.abs() > risk::FUNDING_CAPTURE_MAX_BASIS_PCT
    {
        return None;
    }
    // The schedule outlives the rate estimate. Never infer a payment from
    // the UTC hour or keep a slot for a known distant or mismatched cycle.
    let next = |exchange: &str| {
        let info = ctx.funding_rates.get(&format!("{exchange}:{}", row.pair))?;
        (0..300_000).contains(&now.saturating_sub(info.fetched_at)).then_some(info.next_ts)
    };
    let (a, b) = (next(&row.exchange_a)?, next(&row.exchange_b)?);
    if ![now, now + PUBLIC_L2_WARM_RETENTION_MS].into_iter().any(|at| {
        funding_guard::capture_window(a, b, at, profile.max_holding_time_ms).is_some()
    }) {
        return None;
    }
    let rates = funding_guard::cached_info(ctx, &row.exchange_a, &row.pair)
        .zip(funding_guard::cached_info(ctx, &row.exchange_b, &row.pair))
        .map_or((row.funding_a, row.funding_b), |(a, b)| (a.rate, b.rate));
    let (terms, [net, other]) = funding_l1_estimate(row, rates, fa, fb)?;
    if profile.hard_stop_percent > 0.0 && !risk::hard_stop_entry_is_compatible(
        net.min(other), profile.hard_stop_percent, profile.slippage_percent,
    ) {
        return None;
    }
    terms.budget(net)
}

/// Rank a fully liquid public route by its distance to the complete L1
/// entry budget. The smaller of the raw-spread and net-deviation margins is the
/// binding gate; a higher value is therefore closer to admission. Negative
/// scores are intentional because this watchlist exists to make L2 ready
/// *before* the normal prewarm threshold is crossed.
/// The direction-stability gate belongs to trading, not public observation.
fn public_l2_warm_score(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    break_even_pct: f64,
    funding: Option<f64>,
) -> Option<f64> {
    let configured_volume = profile.min_volume_millions * 1_000_000.0;
    if !profile.is_active
        || profile.strategy_type != "ema"
        || profile.disabled_exchanges.contains(&row.exchange_a)
        || profile.disabled_exchanges.contains(&row.exchange_b)
        || ![&row.exchange_a, &row.exchange_b].iter().all(|exchange| {
            engine::exchanges::get_connector(exchange)
                .is_some_and(|connector| connector.supports_managed_orders())
        })
        || !row.spread.is_finite()
        || !profile.min_entry_spread.is_finite()
        || !profile.max_entry_spread.is_finite()
        || profile.min_entry_spread < 0.0
        || profile.max_entry_spread < profile.min_entry_spread
        || row.spread.abs() > profile.max_entry_spread
        || !configured_volume.is_finite()
        || configured_volume < 0.0
        || !row.vol_a.is_finite()
        || !row.vol_b.is_finite()
        || row.vol_a < configured_volume
        || row.vol_b < configured_volume
        || !break_even_pct.is_finite()
        || break_even_pct < 0.0
    {
        return None;
    }
    // Only the funding margin can qualify a negative basis.
    let funding = funding.filter(|score| score.is_finite() && *score > 0.0);
    // Public observation must also start during historical EMA warmup. The
    // live estimate is a ranking hint only, never an authoritative entry reserve.
    if row.spread < 0.0 || !row.structural_spread.is_finite()
        || !profile.min_structural_deviation.is_finite()
        || profile.min_structural_deviation < 0.0
    {
        return funding;
    }
    let structural_reserve = row.structural_spread.max(0.0);
    let raw_margin = row.spread - profile.min_entry_spread;
    let deviation_margin =
        row.spread - structural_reserve - break_even_pct - profile.min_structural_deviation;
    let score = raw_margin.min(deviation_margin);
    if score.is_finite() {
        Some(funding.map_or(score, |value| score.max(value)))
    } else {
        funding
    }
}

/// Freeze funding metadata before sorting. Reading a mutable cache inside
/// sort_by can produce inconsistent comparisons while a REST refresh finishes.
#[derive(Clone, Copy, Default)]
struct FundingWatch {
    probe: bool,
    recheck: bool,
    near: bool,
    prepare: bool,
    check_fees_only: bool,
    score: f64,
}

impl FundingWatch {
    fn priority(&self, spread: f64, entry_threshold: f64) -> Option<u8> {
        // A positive capture after crossing both books is time sensitive.
        // EMA candidates take precedence over marginal funding watches.
        if self.near && self.prepare && self.score > 0.0 {
            Some(2)
        } else if spread >= entry_threshold {
            Some(1)
        } else {
            self.near.then_some(0)
        }
    }
}

fn funding_profile_matches(row: &shared::SpreadRow, p: &settings::TradingSettings) -> bool {
    p.is_active && p.strategy_type == "ema"
        && !p.disabled_exchanges.contains(&row.exchange_a)
        && !p.disabled_exchanges.contains(&row.exchange_b)
        && row.spread.abs() <= p.max_entry_spread
        && row.vol_a.min(row.vol_b) >= p.min_volume_millions * 1_000_000.0
}

/// The public scheduler has only one start per second. Prefer routes with a
/// usable lot within each priority class. A price move or spec refresh can
/// make the others viable, so they remain in the queue as fallbacks.
#[derive(Clone, Copy)]
struct FundingProbe<'a> {
    route: (&'a str, &'a str, &'a str),
    score: f64,
    recheck: bool,
    lot_ready: bool,
}

fn public_probe<'a>(
    row: &'a shared::SpreadRow,
    watch: FundingWatch,
    profiles: &[settings::TradingSettings],
    ctx: &state::EngineContext,
    ts: &settings::TechnicalSettings,
    now: i64,
) -> FundingProbe<'a> {
    use engine::funding_guard::{capture_watch, CaptureWatch};
    let kind = if watch.recheck { CaptureWatch::Recheck } else { CaptureWatch::Probe };
    let lot_ready = prewarm_grids(row, ctx, now).is_some_and(|grids| {
        profiles.iter().any(|p| {
            funding_profile_matches(row, p)
                && prewarm_lot_is_compatible(row, p, &grids, ts, now)
                && capture_watch(ctx, &row.exchange_a, &row.exchange_b, &row.pair,
                                 p.max_holding_time_ms, now) == kind
        })
    });
    FundingProbe {
        route: (&row.pair, &row.exchange_a, &row.exchange_b),
        score: watch.score,
        recheck: watch.recheck,
        lot_ready,
    }
}

fn rank_public_probes(probes: &mut [FundingProbe<'_>]) {
    probes.sort_by(|a, b| {
        a.recheck.cmp(&b.recheck)
            .then_with(|| b.lot_ready.cmp(&a.lot_ready))
            .then_with(|| b.score.total_cmp(&a.score))
    });
}

// Ordinary probes and expired-rate rechecks share one start per second.
// A temporarily missing grid remains eligible unless Binance explicitly
// identifies this symbol as a different contract type.
fn retain_supported_public_probes(
    probes: &mut Vec<FundingProbe<'_>>,
    ctx: &state::EngineContext,
    now: i64,
) {
    probes.retain(|probe| {
        let (pair, a, b) = probe.route;
        (a != "binance" && b != "binance") || !ctx.binance_tradifi(pair, now)
    });
}

fn funding_watch(
    row: &shared::SpreadRow,
    profiles: &[settings::TradingSettings],
    ctx: &state::EngineContext,
    default_fee: f64,
    now: i64,
) -> FundingWatch {
    use engine::funding_guard::{self, CaptureWatch};
    use engine::scanner_common as risk;

    let mut watch = FundingWatch::default();
    let edge = |a, b| risk::directional_funding_edge_pct(&row.exchange_a, &row.direction, a, b);
    // Both rates come from one discovery pass. Only material routes need
    // another cache read in case the funding schedule changed since then.
    let Some(discovery_edge) = edge(row.funding_a, row.funding_b)
        .filter(|v| *v >= risk::FUNDING_CAPTURE_WATCH_EDGE_PCT)
    else { return watch; };
    if !row.spread.is_finite() || row.spread.abs() > risk::FUNDING_CAPTURE_MAX_BASIS_PCT
        || !row.vol_a.is_finite() || !row.vol_b.is_finite()
    {
        return watch;
    }
    for p in profiles {
        if !funding_profile_matches(row, p) {
            continue;
        }
        match funding_guard::capture_watch(
            ctx, &row.exchange_a, &row.exchange_b, &row.pair, p.max_holding_time_ms, now,
        ) {
            CaptureWatch::Idle => {}
            CaptureWatch::Probe => watch.probe = true,
            CaptureWatch::Recheck => watch.recheck = true,
            CaptureWatch::Near => watch.near = true,
        }
    }
    // A public schedule recheck alone cannot authorize private preparation.
    watch.recheck &= !watch.probe && !watch.near;
    watch.probe |= watch.recheck;
    if !watch.probe && !watch.near {
        return watch;
    }
    let rates = funding_guard::cached_info(ctx, &row.exchange_a, &row.pair)
        .zip(funding_guard::cached_info(ctx, &row.exchange_b, &row.pair));
    let (raw, rates) = match rates {
        Some((a, b)) => {
            let Some(current) = edge(a.rate, b.rate)
                .filter(|v| *v >= risk::FUNDING_CAPTURE_WATCH_EDGE_PCT)
            else { return FundingWatch::default(); };
            (current, (a.rate, b.rate))
        }
        None => {
            // A leg can expire between capture_watch and cached_info. Keep
            // discovery data for a public refresh only.
            watch.near = false;
            watch.probe = true;
            (discovery_edge, (row.funding_a, row.funding_b))
        }
    };
    // Retain the optimistic fee floor for preparation; only rank by the
    // notional-adjusted economics used for executable funding captures.
    let credit = risk::conservative_funding_credit_pct(raw).unwrap_or_default();
    let fee = |exchange| engine::utils::exchange_fee_sample(exchange, &row.pair, default_fee, ctx, now);
    let ((fa, stamp_a), (fb, stamp_b)) = (fee(&row.exchange_a), fee(&row.exchange_b));
    watch.score = funding_l1_estimate(row, rates, fa, fb)
        .map_or(f64::NEG_INFINITY, |(terms, [net, _])| terms.ranking_margin(net));
    // Public probes only need a ranking score. Leave both private preparation flags disabled.
    if !watch.near {
        return watch;
    }
    // Even ideal zero-width books must pay four fees. Leave room for
    // different leg notionals and let unknown fees be verified once.
    let fees_known = stamp_a.is_some() && stamp_b.is_some();
    let above_floor = credit > 0.99 * 200.0 * (fa + fb) + risk::FUNDING_CAPTURE_MIN_PROFIT_PCT;
    watch.prepare = above_floor;
    watch.check_fees_only = !above_floor && !fees_known;
    watch
}

#[derive(Debug, PartialEq, Eq)]
enum Preparation {
    Full,
    FeesOnly,
    EmaFeesOnly,
    Skip,
}

/// A candidate can be close to the raw EMA threshold but still have no
/// eligible direction or cost budget. Only a complete EMA check can upgrade
/// a fee-only funding probe to a full preflight.
fn preparation_for_profile(
    row: &shared::SpreadRow,
    profile: &settings::TradingSettings,
    watch: FundingWatch,
    ctx: &state::EngineContext,
    default_fee: f64,
    now: i64,
) -> Preparation {
    use engine::scanner_common as risk;
    // A refresh between ranking and preparation can change the rates or
    // fees without moving either settlement. Revalidate only shortlisted
    // funding routes and never promote a fee-only probe on this path.
    let current = if watch.prepare || watch.check_fees_only {
        funding_watch(row, std::slice::from_ref(profile), ctx, default_fee, now)
    } else {
        FundingWatch::default()
    };
    if watch.prepare && current.prepare {
        return Preparation::Full;
    }
    let ema_range = row.spread >= profile.min_entry_spread * DISCOVERY_PREWARM_RATIO
        && row.spread <= profile.max_entry_spread
        && risk::directional_structural_regime_is_stable(
            row.structural_verified, row.has_structural_spread,
            row.structural_min, row.structural_max,
        );
    let fallback = if watch.check_fees_only && current.check_fees_only {
        Preparation::FeesOnly
    } else { Preparation::Skip };
    if !ema_range {
        return fallback;
    }
    let Some(reserve) = risk::configured_structural_reserve(
        profile.min_structural_deviation, row.structural_verified, row.structural_spread,
    ) else { return fallback; };
    let fits = |a, b| {
        risk::prewarm_execution_budget(
            row.spread, profile.min_entry_spread, profile.max_entry_spread,
            reserve, profile.min_structural_deviation, l1_break_even_pct(row, a, b),
            DISCOVERY_PREWARM_RATIO,
        ).is_some()
    };
    let fee = |exchange| engine::utils::get_exchange_fee(exchange, &row.pair, default_fee, ctx);
    if fits(fee(&row.exchange_a), fee(&row.exchange_b)) {
        return Preparation::Full;
    }
    // The caller already checked turnover, enabled venues and the exact lot.
    // Only spend idle capacity inside the profile's actual spread window.
    if row.spread < profile.min_entry_spread || row.spread <= risk::FUNDING_CAPTURE_MAX_BASIS_PCT
        || fallback != Preparation::Skip
    {
        return fallback;
    }
    // Test whether cheaper unknown fees could change *preparation*. Retain
    // any known leg, the entire baseline and expected IOC slippage. These
    // lower bounds never leave this function or price an order.
    let cached = |ex| engine::managed::cached_entry_fee(
        ex, &row.pair, ctx, now, profile.max_holding_time_ms,
    );
    let (a, b) = (cached(&row.exchange_a), cached(&row.exchange_b));
    if (a.is_none() || b.is_none()) && fits(a.unwrap_or(0.0), b.unwrap_or(0.0)) {
        Preparation::EmaFeesOnly
    } else { Preparation::Skip }
}

/// The book archive requires both sides, so it cannot explain a missing
/// first snapshot. Sample the attempted route before requesting more depth.
#[derive(Default)]
struct DepthWaitLog {
    recent: std::collections::HashMap<(String, String, u8), i64>,
}

impl DepthWaitLog {
    fn admit(&mut self, pair: &str, direction: &str, priority: u8, now: i64) -> bool {
        self.recent.retain(|_, at| (0..5_000).contains(&now.saturating_sub(*at)));
        if self.recent.len() >= 64 {
            return false;
        }
        let key = (pair.to_owned(), direction.to_owned(), priority);
        if self.recent.contains_key(&key) {
            return false;
        }
        self.recent.insert(key, now);
        true
    }
}

fn log_depth_wait(
    row: &shared::SpreadRow,
    priority: u8,
    check: engine::scanner::ExecutionBooksCheck,
    ctx: &state::EngineContext,
) {
    static LOG: std::sync::OnceLock<std::sync::Mutex<DepthWaitLog>> = std::sync::OnceLock::new();
    let Ok(mut log) = LOG.get_or_init(Default::default).try_lock() else { return; };
    if !log.admit(&row.pair, &row.direction, priority, check.at_ms) {
        return;
    }
    drop(log);
    let wanted = |venue: &str| ctx.l2_wanted.contains(&format!("{venue}:{}", row.pair));
    info!(
        pair = %row.pair, direction = %row.direction, spread_pct = row.spread,
        funding = priority == 3, waiting_pro = check.reason.is_none(), at_ms = check.at_ms,
        exchange_a = %row.exchange_a, exchange_b = %row.exchange_b,
        a = ?(wanted(&row.exchange_a), check.a), b = ?(wanted(&row.exchange_b), check.b),
        reason = check.reason.unwrap_or("pro_required"), receipt_skew_ms = ?check.receipt_skew_ms,
        "Full L1 budget waiting for depth"
    );
}

/// The selected profile is the first match for preparation. A different
/// active profile can already have a full budget. A marginal funding watch
/// can also share the preliminary EMA tier. Keep both cases out of backoff.
fn binance_candidate_depth_purpose(
    priority: u8,
    spread_pct: f64,
    active_profiles: usize,
) -> engine::managed::DepthPurpose {
    use engine::managed::DepthPurpose;
    if priority == 1
        && active_profiles == 1
        && spread_pct > engine::scanner_common::FUNDING_CAPTURE_MAX_BASIS_PCT
    {
        DepthPurpose::NearEntry
    } else {
        DepthPurpose::Candidate
    }
}

/// Select the same candidates and priority tiers for depth and private preflight.
/// Recurring refreshes must not starve a route with a complete L1 budget.
fn prioritize_candidate_preflight<'a>(
    candidates: &mut Vec<(&'a shared::SpreadRow, &settings::TradingSettings, u8)>,
    ctx: &state::EngineContext,
    ts: &settings::TechnicalSettings,
) -> Vec<(&'a shared::SpreadRow, f64)> {
    use engine::scanner_common as risk;
    // Rank once per row, including a one-element queue. The original
    // public ranking is separate. Only this local queue has four tiers.
    let now = engine::utils::now_ms();
    for (row, profile, priority) in candidates.iter_mut() {
        let ready = *priority == 1
            && row.spread > profile.min_entry_spread
            && risk::directional_structural_regime_is_stable(
                row.structural_verified, row.has_structural_spread,
                row.structural_min, row.structural_max,
            )
            && risk::configured_structural_reserve(
                profile.min_structural_deviation, row.structural_verified, row.structural_spread,
            ).is_some_and(|reserve| {
                let fee = |ex| engine::utils::get_exchange_fee(ex, &row.pair, ts.default_fee_rate, ctx);
                let costs = l1_break_even_pct(row, fee(&row.exchange_a), fee(&row.exchange_b));
                risk::entry_execution_budget(
                    row.spread, profile.min_entry_spread, profile.max_entry_spread,
                    reserve, profile.min_structural_deviation, costs,
                ).is_some()
                    && (ts.k_sigma <= 0.0 || row.spread_sigma_pct <= 0.0
                        || row.spread - reserve - costs >= ts.k_sigma * row.spread_sigma_pct)
            });
        *priority = match *priority {
            2 => 3, // time-sensitive funding
            1 if ready => 2,
            other => other,
        };
    }
    // A lower headline spread can be the only route with a complete budget.
    // Rank the entire queue before assigning any of the limited slots.
    candidates.sort_by_key(|(_, _, tier)| std::cmp::Reverse(*tier));
    if candidates.len() > CANDIDATE_PREFLIGHT_LIMIT {
        let excess = candidates.len() - CANDIDATE_PREFLIGHT_LIMIT;
        *ctx.scanner_status.entry("candidate_preflight_overflow_total".into()).or_insert(0)
            += excess as u64;
        candidates.truncate(CANDIDATE_PREFLIGHT_LIMIT);
    }
    let mut confirming = Vec::new();
    for &(row, profile, priority) in candidates.iter() {
        if priority >= 2 {
            // Count observations, not entries. These are the books available
            // before a prewarm request, independently of shadow retention.
            let check = engine::scanner::execution_books_check(
                ctx, &format!("{}:{}", row.exchange_a, row.pair),
                &format!("{}:{}", row.exchange_b, row.pair), now,
            );
            let metric = if check.reason.is_some() {
                log_depth_wait(row, priority, check, ctx);
                "candidate_full_l1_waiting_books_total"
            } else if (row.exchange_a == "kucoin" || row.exchange_b == "kucoin")
                && !collector::kucoin::pro_depth_is_fresh(&ctx.l2_books, &row.pair, now)
            {
                log_depth_wait(row, priority, check, ctx);
                "candidate_full_l1_waiting_pro_total"
            } else {
                // Reuse the same freshness and Pro checks. A pending observation
                // can influence private preparation only within a full EMA tie.
                if priority == 2 && candidates.len() > 1
                    && row.spread > risk::FUNDING_CAPTURE_MAX_BASIS_PCT
                {
                    if let Some(qty) = engine::scanner::confirming_ema_quantity(row, profile, ts, ctx, now) {
                        confirming.push((row, qty));
                    }
                }
                "candidate_full_l1_fresh_books_total"
            };
            *ctx.scanner_status.entry(metric.to_owned()).or_insert(0) += 1;
        }
    }
    confirming
}

fn both_books_requested(wanted: &std::collections::HashSet<String>, row: &shared::SpreadRow) -> bool {
    wanted.contains(&format!("{}:{}", row.exchange_a, row.pair))
        && wanted.contains(&format!("{}:{}", row.exchange_b, row.pair))
}

/// Open positions, retained diagnostics and preflights are already in wanted.
/// Leave room for NEW diagnostics after ranking the public subscriptions.
fn public_warm_slots(
    ctx: &state::EngineContext,
    wanted: &std::collections::HashSet<String>,
    now: i64,
) -> usize {
    let used = wanted.iter().filter(|key| key.starts_with("binance:")).count();
    let remaining = collector::binance::MAX_DYNAMIC_DEPTH_SYMBOLS.saturating_sub(used);
    if remaining >= PUBLIC_L2_WARM_PAIR_LIMIT + DIAGNOSTIC_L2_PAIR_LIMIT {
        return PUBLIC_L2_WARM_PAIR_LIMIT;
    }
    // Count nominations, not symbols. Opposite directions may share one
    // subscription, but each still occupies one of the two diagnostic slots.
    let accounted = ctx.diagnostic_l2_rows.iter()
        .filter(|entry| entry.expires_ms > now && both_books_requested(wanted, &entry.row))
        .count();
    remaining.saturating_sub(DIAGNOSTIC_L2_PAIR_LIMIT.saturating_sub(accounted))
        .min(PUBLIC_L2_WARM_PAIR_LIMIT)
}

fn publish_wanted(ctx: &state::EngineContext, wanted: std::collections::HashSet<String>) {
    // Collectors sample concurrently. Never briefly unsubscribe the whole
    // universe (including open positions) between successive engine ticks.
    for key in &wanted {
        if !ctx.l2_wanted.contains(key) {
            ctx.l2_wanted.insert(key.clone());
        }
    }
    ctx.l2_wanted.retain(|key| wanted.contains(key));
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum WarmPriority {
    TickCost,
    Crossed,
    EarlyWidthWatch,
    ExpiringCrossing,
    WidthWatch,
    Ordinary,
    Funding,
}

impl WarmPriority {
    fn is_width_watch(self) -> bool {
        matches!(self, Self::EarlyWidthWatch | Self::WidthWatch)
    }
}

type WarmRoute<'a> = (&'a shared::SpreadRow, f64, WarmPriority);

/// Ranking hint only. Fees can be estimates. Reconsider this on every
/// scan and leave the actual L2 and private checks independent.
fn ema_warm_priority(
    profile: &settings::TradingSettings,
    short_a: bool,
    quantity: f64,
    tolerance_pct: f64,
    ticks: [f64; 2],
    fees: [f64; 2],
) -> WarmPriority {
    let [ta, tb] = ticks;
    let [fa, fb] = fees;
    if profile.hard_stop_percent <= 0.0 || profile.min_entry_spread < 0.0
        || profile.max_entry_spread < profile.min_entry_spread
        || ![ta, tb, quantity].iter().all(|v| v.is_finite() && *v > 0.0)
        || !fees.iter().all(|f| (0.0..=0.01).contains(f))
    {
        return WarmPriority::Ordinary;
    }
    // Positive spread means the long has the smaller entry notional.
    // That denominator gives the stricter of the two stop checks. With
    // R = short / long, even the best one-tick exit loses at least
    // 2*f_long + 2*f_short*R + tick_cost / long_price. Minimize R and
    // maximize the short notional over the entire allowed price range.
    let (short_tick, long_tick, short_fee, long_fee) = if short_a {
        (ta, tb, fa, fb)
    } else {
        (tb, ta, fb, fa)
    };
    let ratio = 1.0 + profile.min_entry_spread / 100.0;
    let tick_cost = short_tick * (1.0 + short_fee) + long_tick * (1.0 - long_fee);
    let upper = engine::scanner_common::max_entry_notional(profile.trade_volume, tolerance_pct);
    let loss = 100.0
        * (2.0 * long_fee + 2.0 * short_fee * ratio + tick_cost * quantity * ratio / upper);
    let allowed = profile.hard_stop_percent - 2.0 * profile.slippage_percent;
    if loss.is_finite() && loss > allowed + 1e-9 {
        WarmPriority::TickCost
    } else {
        WarmPriority::Ordinary
    }
}

#[derive(Clone, Copy)]
enum PreflightQueue<'a> {
    PublicBooks,
    Full(&'a [(&'a shared::SpreadRow, f64)]),
}

/// Break ties after the subscription set is fixed. Full preparation shares
/// a one-second interval across all pairs, longer than the confirmation window.
fn rank_ema_preflight_ties(
    candidates: &mut [(&shared::SpreadRow, &settings::TradingSettings, u8)],
    queue: PreflightQueue<'_>,
    active_profiles: usize,
    ctx: &state::EngineContext,
    ts: &settings::TechnicalSettings,
    now: i64,
) {
    // Another profile may have a different lot or stop. Marginal funding
    // watches can also share an EMA tier and must retain their place.
    if active_profiles != 1 || candidates.len() < 2 {
        return;
    }
    let ema_only = |row: &shared::SpreadRow| {
        row.spread > engine::scanner_common::FUNDING_CAPTURE_MAX_BASIS_PCT
    };
    let first = candidates[0].0;
    let mut first_tick_cost = false;
    for peers in candidates.chunk_by_mut(|(a, _, left), (b, _, right)| {
        left == right && matches!(*left, 1 | 2) && ema_only(a) && ema_only(b)
    }) {
        if peers.len() < 2 {
            continue;
        }
        // Freeze each estimate once. Preserve tick-cost precedence and the
        // original order among peers with the same confirmation status.
        peers.sort_by_cached_key(|(row, profile, tier)| {
            let Some(grids) = prewarm_grids(row, ctx, now) else { return (false, true) };
            let Some(qty) = prewarm_quantity(row, profile, &grids, ts, now) else { return (false, true) };
            let fee = |venue: &str| match queue {
                PreflightQueue::PublicBooks => {
                    engine::utils::get_exchange_fee(venue, &row.pair, ts.default_fee_rate, ctx)
                }
                // Only delay a private check if the tick cost already exceeds
                // the buffer even with no charge on any unconfirmed venue.
                // These lower bounds are never used to qualify an entry.
                PreflightQueue::Full(_) => engine::managed::cached_entry_fee(
                    venue, &row.pair, ctx, now, profile.max_holding_time_ms,
                ).unwrap_or(0.0),
            };
            let tick_cost = ema_warm_priority(
                profile, engine::scanner_common::direction_starts_at(&row.direction, &row.exchange_a),
                qty, ts.vol_tolerance_pct, [grids[0].2, grids[1].2],
                [fee(&row.exchange_a), fee(&row.exchange_b)],
            ) == WarmPriority::TickCost;
            first_tick_cost |= tick_cost && std::ptr::eq(*row, first);
            let confirming = matches!(queue, PreflightQueue::Full(active)
                if !tick_cost && *tier == 2 && active.iter().any(|&(r, q)| std::ptr::eq(r, *row) && q == qty));
            (tick_cost, !confirming)
        });
    }
    if matches!(queue, PreflightQueue::Full(_)) && !std::ptr::eq(first, candidates[0].0) {
        let key = if first_tick_cost { "candidate_full_tick_reorders_total" }
            else { "candidate_full_confirmation_reorders_total" };
        *ctx.scanner_status.entry(key.into()).or_insert(0) += 1;
    }
}

fn stable_warm_route(row: &shared::SpreadRow) -> bool {
    engine::scanner_common::directional_structural_regime_is_stable(
        row.structural_verified, row.has_structural_spread, row.structural_min, row.structural_max,
    )
}

// Both directions share a subscription and a canonical history key.
fn public_crossing_key(row: &shared::SpreadRow) -> String {
    let (a, b) = if row.exchange_a < row.exchange_b {
        (&row.exchange_a, &row.exchange_b)
    } else {
        (&row.exchange_b, &row.exchange_a)
    };
    format!("{}|{a}|{b}", row.pair)
}

// Freeze the veto before sorting. No history is needed to keep an ordinary slot.
fn public_crossing_priority(
    row: &shared::SpreadRow,
    priority: WarmPriority,
    now: i64,
    blocked_through: impl FnOnce(&str, i64) -> Option<i64>,
) -> WarmPriority {
    if priority != WarmPriority::Ordinary || stable_warm_route(row) {
        return priority;
    }
    // Both vetoes still apply. Give a verified route a head start only
    // if one direction could recover within the minimum public lease.
    match blocked_through(&public_crossing_key(row), now) {
        Some(last) if row.structural_verified && last < now.saturating_add(PUBLIC_L2_WARM_RETENTION_MS)
            => WarmPriority::ExpiringCrossing,
        Some(_) => WarmPriority::Crossed,
        None => priority,
    }
}

/// Return true when the tail is a missing route with at least one
/// direction still possible. Its lease can survive a temporary L1 gap.
fn rank_held_public_warm_routes(
    held: &mut [(usize, String)],
    mut can_release: impl FnMut(&str) -> bool,
) -> bool {
    held.sort_unstable();
    let missing = held.partition_point(|(rank, _)| *rank != usize::MAX);
    let absent = &mut held[missing..];
    match absent.len() {
        0 => false,
        1 => !can_release(&absent[0].1),
        _ => {
            // Eviction takes the tail. Sample each decision once, preserving
            // the original key order among equal outcomes.
            let mut any_releasable = false;
            absent.sort_by_cached_key(|(_, key)| {
                let release = can_release(key);
                any_releasable |= release;
                release
            });
            !any_releasable
        }
    }
}

fn rank_public_warm_routes(rows: &mut Vec<WarmRoute<'_>>) {
    rows.sort_by(|(left, score, priority), (right, other, other_priority)| {
        other_priority.cmp(priority)
            .then_with(|| other.total_cmp(score))
            .then_with(|| left.pair.cmp(&right.pair))
    });
    // A public funding lead has a deadline. Place the stable EMA directly
    // behind those leads unless one of them already covers a stable route.
    let funding = rows.partition_point(|(_, _, priority)| *priority == WarmPriority::Funding);
    if let Some(index) = rows.iter().position(|(row, _, _)| stable_warm_route(row)) {
        if index > funding {
            let route = rows.remove(index);
            rows.insert(funding, route);
        }
    }
}

type LossDeadlines = std::collections::HashMap<String, i64>;

fn pair_quarantined(deadlines: &LossDeadlines, pair: &str, now: i64) -> bool {
    deadlines.get(pair).is_some_and(|&until| engine::utils::blocked_until_active(until, now))
}

fn pair_in_cooldown(ctx: &state::EngineContext, pair: &str, now: i64) -> bool {
    ctx.pair_cooldown.get(pair)
        .is_some_and(|until| engine::utils::blocked_until_active(*until, now))
}

enum PairBlock {
    Quarantine,
    Cooldown,
}

fn pair_block(
    ctx: &state::EngineContext,
    deadlines: &LossDeadlines,
    pair: &str,
    now: i64,
) -> Option<PairBlock> {
    // Attribute an overlap to the loss quarantine once. Both deadlines are absolute.
    if pair_quarantined(deadlines, pair, now) {
        Some(PairBlock::Quarantine)
    } else if pair_in_cooldown(ctx, pair, now) {
        Some(PairBlock::Cooldown)
    } else {
        None
    }
}

/// Keep the relative rank of eligible routes before the scanner takes its
/// bounded prefix. This runs after public snapshots and shadow recording.
fn filter_entry_routes(
    ranked: &mut Vec<(&shared::SpreadRow, FundingWatch, u8)>,
    ctx: &state::EngineContext,
    deadlines: &LossDeadlines,
    now: i64,
) -> (u64, u64) {
    let (mut quarantine, mut cooldown) = (0, 0);
    ranked.retain(|(row, _, _)| {
        match pair_block(ctx, deadlines, &row.pair, now) {
            Some(PairBlock::Quarantine) => quarantine += 1,
            Some(PairBlock::Cooldown) => cooldown += 1,
            None => return true,
        }
        false
    });
    (quarantine, cooldown)
}

/// A wide nomination can spend most of its lease awaiting a usable quote.
/// Remember the first verified narrow quote even if the original deadline
/// is later. Repeated quotes cannot turn this into a sliding lease.
fn handoff_width_watch(
    lease: &mut state::DiagnosticL2Nomination,
    ranked: &[WarmRoute<'_>],
    spare_capacity: bool,
    now: i64,
) -> bool {
    if !matches!(lease.capture_reason, EARLY_WIDTH_WATCH_REASON | WIDTH_WATCH_REASON)
        || stable_warm_route(&lease.row)
        || now < lease.nominated_ms
        || now >= lease.expires_ms
    {
        return false;
    }
    // Restrict the handoff to normally ranked EMA quotes. WidthWatch
    // deliberately emits an unverified observation even for a stable pair.
    let Some(&(row, _, _)) = ranked.iter().find(|(row, _, priority)| {
        *priority == WarmPriority::Ordinary
            && row.pair == lease.row.pair
            && row.exchange_a == lease.row.exchange_a
            && row.exchange_b == lease.row.exchange_b
            && row.direction == lease.row.direction
            && stable_warm_route(row)
    }) else {
        return false;
    };
    // Keep the original width allowance and cohort replacement clock.
    lease.row = row.clone();
    let until = now.saturating_add(PUBLIC_L2_WARM_RETENTION_MS);
    if !spare_capacity || until <= lease.expires_ms {
        return false;
    }
    tracing::info!(
        "[depth] Public width narrowed pair={} direction={} spread_pct={:.5} old_expires_ms={} expires_ms={until}",
        row.pair, row.direction, row.spread, lease.expires_ms,
    );
    lease.expires_ms = until;
    true
}

/// Only public leases compete here. Owned, preflight and diagnostic routes
/// already in `wanted` keep both books without consuming a second slot.
fn refresh_public_warm_routes(
    ctx: &state::EngineContext,
    deadlines: &LossDeadlines,
    wanted: &mut std::collections::HashSet<String>,
    profiles: &[settings::TradingSettings],
    observed: &[shared::SpreadRow],
    ranked: &[WarmRoute<'_>],
    in_range: &[&shared::SpreadRow],
    now: i64,
) {
    let leases = &ctx.public_l2_warm_rows;
    let covered = |row: &shared::SpreadRow| both_books_requested(wanted, row);
    let eligible = |row: &shared::SpreadRow| {
        !covered(row) && pair_block(ctx, deadlines, &row.pair, now).is_none()
    };
    // A short trip into preflight must not surrender the original lease.
    // Covered routes already have both subscriptions in the mandatory set.
    let slots = public_warm_slots(ctx, wanted, now);
    let spare_capacity = slots == PUBLIC_L2_WARM_PAIR_LIMIT && leases.len() < slots;
    let mut overlap = 0;
    let mut handoffs = 0;
    leases.retain(|_, lease| {
        let keep = lease.expires_ms > now && pair_block(ctx, deadlines, &lease.row.pair, now).is_none()
            && profiles.iter().any(|p| {
                p.is_active && p.strategy_type == "ema"
                    && !p.disabled_exchanges.contains(&lease.row.exchange_a)
                    && !p.disabled_exchanges.contains(&lease.row.exchange_b)
            });
        if keep && covered(&lease.row) {
            overlap += 1;
        } else if keep && handoff_width_watch(lease, ranked, spare_capacity, now) {
            handoffs += 1;
        }
        keep
    });
    if handoffs > 0 {
        *ctx.scanner_status.entry("public_l2_width_extensions_total".into()).or_insert(0) += handoffs;
    }
    let mut limit = (slots + overlap).min(PUBLIC_L2_WARM_PAIR_LIMIT);
    // Bound actual nominations, including leases retained through a transient
    // absence. Check before eviction so a rejected watch cannot empty a slot.
    let room_for = |priority: WarmPriority| {
        if !priority.is_width_watch() {
            return true;
        }
        let mut count = 0;
        for lease in leases.iter() {
            match lease.capture_reason {
                EARLY_WIDTH_WATCH_REASON if priority == WarmPriority::EarlyWidthWatch => return false,
                WIDTH_WATCH_REASON | EARLY_WIDTH_WATCH_REASON => count += 1,
                _ => {}
            }
        }
        count < WIDTH_WATCH_LIMIT
    };
    // An ordinary rotation starts a ten-second hold for the entire cohort.
    // While fallback routes would fill the tail, leave the last vacancy for
    // a verified spread in its profile range or a time-sensitive funding lead.
    // Test capacity before adding overlaps. A handoff keeps its lease but
    // disappears from ranked, so only the uncovered places need contenders.
    let uncovered = limit - overlap;
    // Opposing price and funding rows share one lease. Count that key once
    // without removing either direction from ranking or reserve eligibility.
    let reserve = slots == PUBLIC_L2_WARM_PAIR_LIMIT && leases.len() < limit
        && ranked.iter().enumerate().filter(|(index, (row, _, priority))| {
            *priority >= WarmPriority::Ordinary
                && !ranked[..*index].iter().any(|(other, _, previous)| {
                    *previous >= WarmPriority::Ordinary && other.pair == row.pair
                        && other.exchange_a == row.exchange_a && other.exchange_b == row.exchange_b
                })
        }).take(uncovered).count() < uncovered;
    let fill_reserve = || {
        for &(row, _, priority) in ranked {
            if (priority == WarmPriority::Funding || (priority == WarmPriority::Ordinary
                && in_range.iter().any(|r| std::ptr::eq(*r, row))))
                && eligible(row)
                && !leases.contains_key(&format!("{}:{}:{}", row.exchange_a, row.exchange_b, row.pair))
                && retain_ranked_public_route(ctx, row, priority, now)
            {
                tracing::info!("[depth] Public reserve filled pair={} direction={} spread_pct={:.5}",
                    row.pair, row.direction, row.spread);
                *ctx.scanner_status.entry("public_l2_reserve_fills_total".into()).or_insert(0) += 1;
                break;
            }
        }
    };
    let multiple_vacancies = leases.len() + 1 < limit;
    if reserve {
        if !multiple_vacancies {
            fill_reserve();
        }
        // Keep the existing replacement and hold rules active at fifteen.
        if leases.len() < limit {
            limit -= 1;
        }
    }
    // At capacity, compare current ranks, never the prices frozen at nomination.
    // A missing route ranks last. Give a new cohort time to receive snapshots
    // and require a material improvement before replacing one unexpired lease.
    let can_replace = limit > 0 && leases.len() == limit && leases.iter().all(|lease| {
        now.saturating_sub(lease.nominated_ms) >= PUBLIC_L2_REPLACEMENT_INTERVAL_MS
    });
    if leases.len() > limit || can_replace {
        let mut held: Vec<_> = leases.iter().filter(|lease| !covered(&lease.row)).map(|lease| {
            let rank = ranked.iter().position(|(row, _, _)| {
                row.pair == lease.row.pair && row.exchange_a == lease.row.exchange_a
                    && row.exchange_b == lease.row.exchange_b
            }).unwrap_or(usize::MAX);
            (rank, lease.key().clone())
        }).collect();
        let keep_missing = rank_held_public_warm_routes(&mut held, |key| {
            let Some(lease) = leases.get(key) else { return true };
            let route = &lease.row;
            // A visible row that failed the current volume, lot or spread
            // checks is ineligible, not a transient gap in the feed.
            observed.iter().any(|row| row.pair == route.pair
                && row.exchange_a == route.exchange_a && row.exchange_b == route.exchange_b)
                || spreads::crossings::both_directions_blocked(&public_crossing_key(route), now)
        });
        for (_, key) in held.iter().skip(limit - overlap) {
            leases.remove(key);
        }
        if let Some((worst, key)) = held.last().filter(|_| can_replace) {
            // Use current observations: a lease can have lost its stable
            // direction since nomination. Preserve the usual debounce.
            let stable_count = held.iter().filter(|(rank, _)| {
                ranked.get(*rank).is_some_and(|(row, _, _)| stable_warm_route(row))
            }).count();
            let mut deferred = false;
            let challenger = ranked.iter().take(*worst).find(|(row, score, priority)| {
                if leases.contains_key(&format!("{}:{}:{}", row.exchange_a, row.exchange_b, row.pair))
                    || !eligible(row) || !room_for(*priority)
                {
                    return false;
                }
                // A stale ticker alone is no reason to replace an unblocked
                // route with a fallback. Still admit the first stable route
                // and all ordinary or time-sensitive challengers. Expiry,
                // forced reductions and mandatory depth remain independent.
                if keep_missing && *priority < WarmPriority::Ordinary
                    && !(stable_count == 0 && stable_warm_route(row))
                {
                    deferred = true;
                    return false;
                }
                ranked.get(*worst).is_none_or(|(current, old, previous)| {
                    let funding = *priority == WarmPriority::Funding;
                    let funded = *previous == WarmPriority::Funding;
                    if !funding && stable_count == 1 && stable_warm_route(current)
                        && !stable_warm_route(row)
                    {
                        return false;
                    }
                    // Keep the same priority order as initial nomination.
                    // A larger raw margin cannot overcome a tick-cost floor.
                    *priority > *previous
                        || (stable_count == 0 && !funded && stable_warm_route(row))
                        || *score > *old + PUBLIC_L2_REPLACEMENT_MARGIN_PCT
                })
            });
            if let Some((row, _, priority)) = challenger {
                leases.remove(key);
                retain_ranked_public_route(ctx, row, *priority, now);
            } else if deferred {
                *ctx.scanner_status.entry("public_l2_gap_preserved_total".into()).or_insert(0) += 1;
            }
        }
    }
    for (row, _, priority) in ranked {
        if leases.len() >= limit {
            break;
        }
        if eligible(row) && room_for(*priority) {
            retain_ranked_public_route(ctx, row, *priority, now);
        }
    }
    // Two qualifying leads can arrive together when several leases expire.
    // Let the second use the last place in this scan, before its quote changes.
    if reserve && multiple_vacancies && leases.len() == limit {
        fill_reserve();
    }
    for lease in leases.iter() {
        wanted.insert(format!("{}:{}", lease.row.exchange_a, lease.row.pair));
        wanted.insert(format!("{}:{}", lease.row.exchange_b, lease.row.pair));
    }
}

mod collector {
    pub mod binance;
    pub mod kucoin;
}

mod engine;

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    info!("core-node starting");

    let profiles_db_path =
        std::env::var("PROFILES_DB_PATH").unwrap_or_else(|_| "vps-api.db".to_string());
    let real_db_path =
        std::env::var("REAL_DB_PATH").unwrap_or_else(|_| "real-trader.db".to_string());
    let port: u16 = std::env::var("PORT")
        .unwrap_or_else(|_| "3003".to_string())
        .parse()
        .unwrap_or(3003);

    // ── HTTP client ──────────────────────────────────────────────────────────
    let http = Client::builder()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36")
        .timeout(Duration::from_secs(15))
        .http1_only()  // Force HTTP/1.1: avoids H2 "locally-reset streams reached limit (1024)"
        .pool_max_idle_per_host(10)
        .pool_idle_timeout(Duration::from_secs(60))
        .tcp_keepalive(Duration::from_secs(30))
        .tcp_nodelay(true)
        .build()?;

    // engine_ctx is created after profiles_db init below (needs profiles_db for kill-switch persistence)

    // ── Profiles DB (settings) — open and ensure schema is current ───────────
    let profiles_db = Connection::open(&profiles_db_path)
        .await
        .context(format!("Cannot open profiles DB: {}", profiles_db_path))?;
    // Enable WAL so vps-api (writer) and core-node (reader) don't block each other.
    // Migrate older DBs: add columns that may be missing (errors ignored).
    let _ = profiles_db
        .call(|conn| {
            let _ = conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;");
            let _ = conn.execute(
                "ALTER TABLE trading_profiles ADD COLUMN disabled_exchanges TEXT DEFAULT '[]'",
                [],
            );
            let _ = conn.execute("ALTER TABLE trading_profiles ADD COLUMN hard_stop_percent REAL DEFAULT 1.0", []);
            let _ = conn.execute("ALTER TABLE trading_profiles ADD COLUMN trailing_activation_percent REAL DEFAULT 0.1", []);
            let _ = conn.execute("ALTER TABLE trading_profiles ADD COLUMN daily_loss_limit_usdt REAL DEFAULT 5.0", []);
            let _ = conn.execute("ALTER TABLE trading_profiles ADD COLUMN max_total_exposure_usdt REAL DEFAULT 300.0", []);
            let _ = conn.execute_batch("CREATE TABLE IF NOT EXISTS server_cache (key TEXT PRIMARY KEY, value TEXT, expires_at INTEGER);");
            Ok(())
        })
        .await;

    // ── Engine context (created after profiles_db so kill-switch can persist state) ──
    let mut ctx_default = crate::state::EngineContext::default();
    ctx_default.profiles_db = Some(profiles_db.clone());
    let persisted_kill: bool = profiles_db
        .call(|c| {
            let active: i64 = c.query_row(
                "SELECT COUNT(*) FROM server_cache WHERE key='kill_switch_active' AND value='1'",
                [],
                |r| r.get(0),
            )?;
            Ok(active != 0)
        })
        .await
        .context("Cannot read persisted kill switch")?;
    ctx_default
        .is_killed
        .store(persisted_kill, std::sync::atomic::Ordering::Release);
    let engine_ctx = Arc::new(ctx_default);

    // ── Price map and signal ─────────────────────────────────────────────────
    let prices: PriceMap = Arc::new(dashmap::DashMap::new());
    let signal: UpdateSignal = Arc::new(tokio::sync::Notify::new());

    // Note: collectors are spawned later, after settings cache is initialized

    // ── Trade DBs ────────────────────────────────────────────────────────────
    let real_db = Connection::open(&real_db_path)
        .await
        .context(format!("Cannot open real-trader DB: {}", real_db_path))?;
    engine::startup::init_trades_db(&real_db).await?;
    let journal = engine::journal::Journal {
        db: real_db.clone(),
    };
    journal.init().await?;
    engine::managed::restore_pair_cooldowns(&journal, &engine_ctx).await?;
    let direction_history = spreads::crossings::start(profiles_db.clone());
    let shadow_tx = engine::shadow::start(
        std::path::Path::new(&real_db_path).with_file_name("shadow-books.db"),
    )
    .await?;
    let legacy_active = real_db.call(|c| {
        c.query_row("SELECT COUNT(*) FROM trades t LEFT JOIN execution_plans p ON p.trade_id=t.id WHERE t.status NOT IN ('CLOSED','CANCELLED') AND p.trade_id IS NULL", [], |r| r.get::<_,i64>(0)).map_err(Into::into)
    }).await?;
    if legacy_active > 0 {
        engine::managed::kill(
            &engine_ctx,
            &journal,
            format!("{legacy_active} legacy positions require exchange reconciliation"),
        )
        .await;
    }

    info!("Profiles DB path: {}", profiles_db_path);
    info!("Real DB path:     {}", real_db_path);

    // ── STARTUP DIAGNOSTIC: log and persist profile settings ─────────────────
    {
        let startup_profiles = load_all_settings(&profiles_db, "real").await;
        let active_count = startup_profiles.iter().filter(|p| p.is_active).count();
        info!(
            "STARTUP: {} active real profiles found in DB='{}' (total {})",
            active_count,
            profiles_db_path,
            startup_profiles.len()
        );
        let mut lines = format!(
            "db_path={}\nactive_real_count={}\n",
            profiles_db_path, active_count
        );
        for p in &startup_profiles {
            let line = format!(
                "id={} vol={} active={} min_spread={} max_spread={}\n",
                p.id, p.trade_volume, p.is_active, p.min_entry_spread, p.max_entry_spread
            );
            info!("STARTUP-PROFILE: {}", line.trim());
            lines.push_str(&line);
        }
        let diagnostic_path = std::env::var("CORE_DIAGNOSTIC_PATH")
            .unwrap_or_else(|_| "/tmp/core-node-profiles.txt".into());
        let _ = std::fs::write(diagnostic_path, &lines);
    }

    // ── Cached settings (refreshed every 2s from DB, not per-tick) ────────────
    let real_settings_cache: Arc<RwLock<Vec<settings::TradingSettings>>> =
        Arc::new(RwLock::new(Vec::new()));

    // Initial load
    *real_settings_cache.write().await = load_all_settings(&profiles_db, "real").await;

    // Background refresher — every 2 seconds
    settings::spawn_all_settings_refresher(
        profiles_db.clone(),
        "real",
        real_settings_cache.clone(),
        2,
        Some(engine_ctx.clone()),
    );

    // ── Global technical settings (refreshed every 10s) ──────────────────────
    let tech_settings_cache: Arc<RwLock<settings::TechnicalSettings>> = Arc::new(RwLock::new(
        settings::load_technical_settings(&profiles_db).await,
    ));
    settings::spawn_technical_settings_refresher(
        profiles_db.clone(),
        tech_settings_cache.clone(),
        10,
    );
    info!(
        "Technical settings loaded: tau={}s",
        tech_settings_cache.read().await.ema_tau_secs
    );

    // ── EMA Warmup: pre-seed structural spread norms from 24h candle history ──
    // Must be after tech_settings_cache init so we can pass real tau/settings.
    {
        let http_w = http.clone();
        let prices_w = prices.clone();
        let ctx_w = engine_ctx.clone();
        let profiles_w = real_settings_cache.clone();
        let ts_warmup = Arc::clone(&tech_settings_cache);
        tokio::spawn(ema_warmup::run(http_w, prices_w, ctx_w, ts_warmup, profiles_w));
    }

    // ── Exchange keys — loaded once at startup ───────────────────────────────
    let exchange_keys = Arc::new(engine::real::ExchangeKeys::from_env());
    info!(
        "Active-route exchange keys loaded: kucoin={} binance={}",
        exchange_keys.supports("kucoin"),
        exchange_keys.supports("binance"),
    );

    // ── Pre-warm and fetch loops ──────────────────────────────────────────────
    engine::workers::market_data::start_multiplier_fetcher(
        http.clone(),
        engine_ctx.clone(),
        real_settings_cache.clone(),
    );
    engine::fetcher::start_balance_fetcher(
        http.clone(),
        exchange_keys.clone(),
        engine_ctx.clone(),
        real_settings_cache.clone(),
    );

    // Open both Binance lanes during KuCoin authentication. A recovered
    // position can need a reduce-only order as soon as supervision starts.
    if exchange_keys.supports("binance") {
        info!("[startup] Pre-initializing Binance query and order WS APIs...");
        engine::exchanges::ws_trader::prewarm_ws_connections();
    }

    // ── Pre-init KuCoin Private WS so execution reports arrive for the first trade ──
    // Without this, first IOC order's fill is missed because WS connects AFTER the order.
    if exchange_keys.supports("kucoin") {
        info!("[startup] Pre-initializing KuCoin execution and order-report WS channels...");
        engine::exchanges::ws_kucoin_order::prewarm(
            &exchange_keys.kucoin_key,
            &exchange_keys.kucoin_secret,
            &exchange_keys.kucoin_passphrase,
        );
        engine::exchanges::ws_kucoin_private::ensure_private_ws(
            &exchange_keys.kucoin_key,
            &exchange_keys.kucoin_secret,
            &exchange_keys.kucoin_passphrase,
        )
        .await;
        match engine::exchanges::ws_kucoin_order::wait_ready(
            &exchange_keys.kucoin_key,
            &exchange_keys.kucoin_secret,
            &exchange_keys.kucoin_passphrase,
            std::time::Duration::from_secs(12),
        )
        .await
        {
            Ok(()) => info!("[startup] KuCoin Pro order WS authenticated."),
            Err(error) => tracing::error!("[startup] {error}; order entry remains fail-closed"),
        }
        // The Classic report stream has no readiness acknowledgement exposed
        // yet; give its subscription a short head start without delaying the
        // already-authenticated Pro order lane.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }

    // ── Spawn collectors ─────────────────────────────────────────────────────
    engine::startup::spawn_collectors(&prices, &signal, &engine_ctx, &real_settings_cache);

    // Independent of market ticks and entry eligibility, including while entries are halted.
    engine::managed::supervise(
        journal.clone(),
        http.clone(),
        exchange_keys.clone(),
        prices.clone(),
        engine_ctx.clone(),
    );

    engine::account_monitor::start(
        journal.clone(),
        http.clone(),
        exchange_keys.clone(),
        engine_ctx.clone(),
    );
    let loss_deadlines =
        engine::settlement::start(journal.clone(), http.clone(), exchange_keys.clone()).await;

    // ── Pre-warm HTTP connections to exchange APIs ─────────────────────────
    engine::startup::prewarm_http(http.clone());

    // ── Engine loop (wakes on every WS tick) ─────────────────────────────────
    let (stop_scanning, mut stopping) = tokio::sync::oneshot::channel::<()>();
    let mut scanner = {
        let prices = prices.clone();
        let signal = signal.clone();
        let http = http.clone();
        let journal = journal.clone();
        let real_cache = real_settings_cache.clone();
        let keys = exchange_keys.clone();
        let ts_cache = tech_settings_cache.clone();
        let e_ctx = engine_ctx.clone();
        let profiles_db_engine = profiles_db.clone();

        tokio::spawn(async move {
            // KuCoin publishes every 10 ms; the old 20 ms floor discarded that
            // edge. This remains event-driven, so an idle market does no scans.
            const MIN_ENGINE_CYCLE: Duration = Duration::from_millis(5);
            let mut last_run = std::time::Instant::now();
            let mut probes = engine::funding_guard::ScheduleProbes::default();
            let mut shadow_recorder = engine::shadow::Recorder::default();
            let mut owned_cursors = [0usize; 2];
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopping => break,
                    _ = signal.notified() => {}
                }
                let elapsed = last_run.elapsed();
                if elapsed < MIN_ENGINE_CYCLE {
                    tokio::time::sleep(MIN_ENGINE_CYCLE - elapsed).await;
                }
                last_run = std::time::Instant::now();

                // Preserve panic isolation without scheduling a fresh Tokio task
                // for every market event.
                let t_prices = prices.clone();
                let t_real_cache = real_cache.clone();
                let t_ts_cache = ts_cache.clone();
                let t_http = http.clone();
                let t_signal = signal.clone();
                let t_journal = journal.clone();
                let t_keys = keys.clone();
                let t_e_ctx = e_ctx.clone();
                let t_profiles_db = profiles_db_engine.clone();
                let t_shadow_tx = shadow_tx.clone();
                let deadlines = Arc::clone(&*loss_deadlines.borrow());
                let t_probes = &mut probes;
                let t_shadow_recorder = &mut shadow_recorder;
                let [binance_cursor, kucoin_cursor] = &mut owned_cursors;

                let tick_result = std::panic::AssertUnwindSafe(async move {
                    let cycle_started = std::time::Instant::now();
                    // Read cached settings (no SQL, just RwLock read)
                    let real_profiles = t_real_cache.read().await.clone();
                    let ts = t_ts_cache.read().await.clone();
                    if t_e_ctx.stopping.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }

                    // Candidate discovery must start before the actual entry threshold so
                    // demand-driven L2 has time to subscribe and receive a fresh book.
                    // The original settings and profile thresholds are still passed to
                    // the scanner below, so this cannot authorize an early trade.
                    let mut discovery_ts = ts.clone();
                    discovery_ts.spread_threshold =
                        discovery_spread_threshold(ts.spread_threshold, &real_profiles);
                    let entry_discovery_threshold = discovery_ts.spread_threshold;
                    // Observe liquid routes before they meet discovery economics.
                    // Compute EMA only once; scanner/API keep their existing gate.
                    if real_profiles.iter().any(|profile| profile.is_active) {
                        discovery_ts.spread_threshold = 0.0;
                    }
                    let (observation_spreads, expired_probes, width_watches) = compute_spreads_with_rechecks(
                        &t_prices, 0.0, &discovery_ts, &t_e_ctx, &real_profiles,
                    );
                    let watch_ms = engine::utils::now_ms();
                    let mut ranked = Vec::new();
                    let mut probes = Vec::new();
                    let mut fee_filtered = 0u64;
                    for row in &observation_spreads {
                        let watch = funding_watch(
                            row, &real_profiles, &t_e_ctx, ts.default_fee_rate, watch_ms,
                        );
                        if watch.probe && pair_block(&t_e_ctx, &deadlines, &row.pair, watch_ms).is_none() {
                            probes.push(public_probe(row, watch, &real_profiles, &t_e_ctx, &ts, watch_ms));
                        }
                        if watch.near && !watch.prepare && !watch.check_fees_only {
                            fee_filtered += 1;
                        }
                        if let Some(priority) = watch.priority(row.spread, entry_discovery_threshold) {
                            ranked.push((row, watch, priority));
                        }
                    }
                    // Give ordinary probes first use of the shared request limit.
                    rank_public_probes(&mut probes);
                    // Expired signals use only spare public recheck capacity.
                    for (pair, a, b) in &expired_probes {
                        if pair_block(&t_e_ctx, &deadlines, pair, watch_ms).is_none() {
                            probes.push(FundingProbe {
                                route: (pair, a, b), score: f64::NEG_INFINITY, recheck: true, lot_ready: false,
                            });
                        }
                    }
                    retain_supported_public_probes(&mut probes, &t_e_ctx, watch_ms);
                    for probe in &probes {
                        if t_probes.schedule(probe.route, &t_http, &t_e_ctx, watch_ms, probe.recheck) {
                            // Count actual ordinary starts separately from speculative
                            // rechecks and repeated nominations on intervening ticks.
                            if !probe.recheck {
                                let metric = if probe.lot_ready {
                                    "funding_probe_lot_ready_starts_total"
                                } else {
                                    "funding_probe_lot_fallback_starts_total"
                                };
                                *t_e_ctx.scanner_status.entry(metric.into()).or_insert(0) += 1;
                            }
                            break;
                        }
                    }
                    ranked.sort_by(|a, b| {
                        b.2.cmp(&a.2).then_with(|| {
                            if a.2 == 1 {
                                b.0.spread.total_cmp(&a.0.spread)
                            } else {
                                b.1.score.total_cmp(&a.1.score)
                            }
                        })
                    });

                    // Writes to profiles_db since vps-api reads from it
                    // Replay must resolve the scanner's non-blocking 500 ms confirmation rule.
                    // Keep the public API snapshot at one hertz, but retain candidate
                    // books at 100 ms while they exist. Reserve a writer slot
                    // before reading books or encoding a batch.
                    static LAST_SHADOW: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(0);
                    static LAST_SNAP: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(0);
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64;
                    if now_ms.saturating_sub(
                        LAST_SHADOW.load(std::sync::atomic::Ordering::Relaxed),
                    ) > 100
                    {
                        LAST_SHADOW.store(now_ms, std::sync::atomic::Ordering::Relaxed);
                        let expired_diagnostics: Vec<_> = t_e_ctx
                            .diagnostic_l2_rows
                            .iter()
                            .filter(|entry| entry.expires_ms <= now_ms as i64)
                            .map(|entry| entry.key().clone())
                            .collect();
                        for key in expired_diagnostics {
                            t_e_ctx.diagnostic_l2_rows.remove(&key);
                        }
                        engine::shadow::enqueue(&t_shadow_tx, || {
                            let nominations: Vec<_> = t_e_ctx.diagnostic_l2_rows.iter()
                                .map(|entry| entry.value().clone()).collect();
                            let mut rows = t_shadow_recorder.capture(
                                &observation_spreads,
                                &nominations,
                                &t_e_ctx,
                                now_ms as i64,
                                ts.default_fee_rate,
                            );
                            rows.extend(engine::shadow::capture_diagnostics(
                                &nominations,
                                &observation_spreads,
                                &t_e_ctx,
                                now_ms as i64,
                                ts.default_fee_rate,
                            ));
                            rows
                        });
                    }
                    if now_ms.saturating_sub(LAST_SNAP.load(std::sync::atomic::Ordering::Relaxed))
                        > 1000
                    {
                        LAST_SNAP.store(now_ms, std::sync::atomic::Ordering::Relaxed);
                        let snapshot_spreads: Vec<_> = ranked.iter().take(500)
                            .map(|(row, _, _)| (*row).clone()).collect();
                        let snapshot_val =
                            serde_json::json!({ "ts": now_ms as i64, "data": snapshot_spreads })
                                .to_string();
                        let cache_db = t_profiles_db.clone();
                        tokio::spawn(async move {
                            let _ = cache_db.call(move |conn| {
                                if let Err(e) = conn.execute(
                                    "INSERT INTO server_cache(key,value,expires_at) VALUES('snapshot',?,?) \
                                     ON CONFLICT(key) DO UPDATE SET value=excluded.value, expires_at=excluded.expires_at",
                                    rusqlite::params![snapshot_val, now_ms as i64 + 10_000],
                                ) {
                                    tracing::error!("Failed to save snapshot to db: {}", e);
                                }
                                Ok(())
                            }).await;
                        });
                    }


                    let (quarantine_rows, cooldown_rows) = filter_entry_routes(
                        &mut ranked, &t_e_ctx, &deadlines, now_ms as i64,
                    );
                    let spreads: Vec<_> = ranked.iter().map(|(row, _, _)| (*row).clone()).collect();

                    // ── UPDATE L2 WANTED SET (demand-driven subscriptions) ──
                    let (diagnostic_l2_pairs, public_l2_warm_pairs, ranked_rows, tick_cost_rows, crossed_rows, width_pairs) = {
                        let owned = t_e_ctx.owned_l2_wanted.read().await.clone();
                        let mut wanted: std::collections::HashSet<String> =
                            owned.iter().map(|leg| leg.key.clone()).collect();
                        // Outcome capture owns these public subscriptions until
                        // its fixed deadline, independently of later L1 rank.
                        for nomination in t_e_ctx.diagnostic_l2_rows.iter() {
                            if nomination.expires_ms > now_ms as i64 && real_profiles.iter().any(|p| {
                                p.is_active && !p.disabled_exchanges.contains(&nomination.row.exchange_a)
                                    && !p.disabled_exchanges.contains(&nomination.row.exchange_b)
                            }) {
                                wanted.insert(format!("{}:{}", nomination.row.exchange_a, nomination.row.pair));
                                wanted.insert(format!("{}:{}", nomination.row.exchange_b, nomination.row.pair));
                            }
                        }
                        // L2 is expensive on Binance. Follow only routes which are close
                        // to an active profile's entry window; open trades above remain
                        // mandatory regardless of rank. The collector retains candidates
                        // briefly, so a single L1 wobble cannot churn subscriptions.
                        let mut preflights = Vec::new();
                        let mut unavailable_grids = 0u64;
                        let mut tradifi_grids = 0u64;
                        let mut fee_probes = Vec::new();
                        let mut ema_fee_probes = Vec::new();
                        let mut binance_depth_prewarm_scheduled = false;
                        let mut kucoin_depth_prewarm_scheduled = false;
                        for &(row, watch, priority) in &ranked {
                            let Some(grids) = prewarm_grids(row, &t_e_ctx, now_ms as i64) else {
                                unavailable_grids += 1;
                                // This happens before the profile's volume and
                                // lot checks. Unsupported symbols in this count
                                // do not indicate lost trading opportunities.
                                if (row.exchange_a == "binance" || row.exchange_b == "binance")
                                    && t_e_ctx.binance_tradifi(&row.pair, now_ms as i64)
                                {
                                    tradifi_grids += 1;
                                }
                                continue;
                            };
                            if pair_in_cooldown(&t_e_ctx, &row.pair, now_ms as i64) {
                                continue;
                            }
                            let mut fee_profile = None;
                            let mut ema_fee_profile = None;
                            let wanted_profile = real_profiles.iter().find(|profile| {
                                if !profile.is_active || profile.strategy_type != "ema"
                                    || profile.disabled_exchanges.contains(&row.exchange_a)
                                    || profile.disabled_exchanges.contains(&row.exchange_b)
                                    || !(row.vol_a >= profile.min_volume_millions * 1_000_000.0
                                        && row.vol_b >= profile.min_volume_millions * 1_000_000.0)
                                    || !prewarm_lot_is_compatible(row, profile, &grids, &ts, now_ms as i64)
                                {
                                    return false;
                                }
                                match preparation_for_profile(
                                    row, profile, watch, &t_e_ctx, ts.default_fee_rate, now_ms as i64,
                                ) {
                                    Preparation::Full => true,
                                    Preparation::FeesOnly => {
                                        fee_profile = Some(profile.leverage);
                                        false
                                    }
                                    Preparation::EmaFeesOnly => {
                                        ema_fee_profile = Some(*profile);
                                        false
                                    }
                                    Preparation::Skip => false,
                                }
                            });
                            let Some(wanted_profile) = wanted_profile else {
                                if let Some(leverage) = fee_profile {
                                    fee_probes.push((row, leverage));
                                } else if let Some(profile) = ema_fee_profile {
                                    ema_fee_probes.push((row, profile));
                                }
                                continue;
                            };
                            preflights.push((row, wanted_profile, priority));
                        }
                        if unavailable_grids > 0 {
                            *t_e_ctx.scanner_status.entry("candidate_preflight_grid_unavailable_total".into())
                                .or_insert(0) += unavailable_grids;
                        }
                        if tradifi_grids > 0 {
                            *t_e_ctx.scanner_status.entry("candidate_preflight_grid_tradifi_total".into())
                                .or_insert(0) += tradifi_grids;
                        }
                        let confirming = prioritize_candidate_preflight(&mut preflights, &t_e_ctx, &ts);
                        for &(row, _, _) in &preflights {
                            wanted.insert(format!("{}:{}", row.exchange_a, row.pair));
                            wanted.insert(format!("{}:{}", row.exchange_b, row.pair));
                        }
                        let active_profiles = real_profiles.iter().filter(|p| p.is_active).take(2).count();
                        // Keep the original queue for fee renewal. Public depth
                        // and full preparation use separate cost assumptions.
                        let mut books = std::borrow::Cow::Borrowed(preflights.as_slice());
                        let mut full = std::borrow::Cow::Borrowed(preflights.as_slice());
                        if active_profiles == 1 && preflights.len() > 1 {
                            rank_ema_preflight_ties(
                                books.to_mut(), PreflightQueue::PublicBooks, active_profiles,
                                &t_e_ctx, &ts, now_ms as i64,
                            );
                            if !std::ptr::eq(books[0].0, preflights[0].0) {
                                *t_e_ctx.scanner_status.entry("candidate_preflight_tick_reorders_total".into())
                                    .or_insert(0) += 1;
                            }
                            rank_ema_preflight_ties(
                                full.to_mut(), PreflightQueue::Full(&confirming), active_profiles,
                                &t_e_ctx, &ts, now_ms as i64,
                            );
                        }
                        for &(row, _, priority) in books.iter() {
                            if !binance_depth_prewarm_scheduled
                                && (row.exchange_a == "binance" || row.exchange_b == "binance")
                            {
                                binance_depth_prewarm_scheduled =
                                    engine::managed::prewarm_binance_execution_book(
                                        &row.pair,
                                        binance_candidate_depth_purpose(priority, row.spread, active_profiles),
                                        t_prices.clone(),
                                        t_signal.clone(),
                                        t_http.clone(),
                                        t_e_ctx.clone(),
                                    );
                            }
                            if !kucoin_depth_prewarm_scheduled
                                && (row.exchange_a == "kucoin" || row.exchange_b == "kucoin")
                            {
                                let kucoin_key = format!("kucoin:{}", row.pair);
                                if let Some(multiplier) =
                                    t_e_ctx.multipliers.get(&kucoin_key).map(|value| *value)
                                {
                                    kucoin_depth_prewarm_scheduled =
                                        engine::managed::prewarm_kucoin_execution_book(
                                            &row.pair,
                                            engine::managed::DepthPurpose::Candidate,
                                            multiplier,
                                            t_prices.clone(),
                                            t_signal.clone(),
                                            t_http.clone(),
                                            t_e_ctx.clone(),
                                        );
                                }
                            }
                            if binance_depth_prewarm_scheduled && kucoin_depth_prewarm_scheduled {
                                break;
                            }
                        }
                        use engine::managed::CandidateTask;
                        let schedule = |task| {
                            let queue = if task == CandidateTask::Full {
                                full.as_ref()
                            } else {
                                preflights.as_slice()
                            };
                            queue.iter().any(|&(row, profile, _)| {
                                engine::managed::prewarm_candidate(
                                    &row.exchange_a, &row.exchange_b, &row.pair,
                                    profile.leverage as f64, profile.max_holding_time_ms,
                                    task, t_http.clone(), t_keys.clone(), t_e_ctx.clone(),
                                )
                            })
                        };

                        // New candidates and outstanding probes always precede
                        // preventive renewal for a currently prepared route.
                        if !schedule(CandidateTask::Full) && !fee_probes.into_iter().any(|(row, leverage)| {
                            engine::managed::prewarm_candidate(
                                &row.exchange_a, &row.exchange_b, &row.pair,
                                leverage as f64, 0, CandidateTask::ProbeFees,
                                t_http.clone(), t_keys.clone(), t_e_ctx.clone(),
                            )
                        }) && !schedule(CandidateTask::RenewFees) {
                            // Fee discovery must yield to all existing checks.
                            for (row, profile) in ema_fee_probes {
                                if engine::managed::prewarm_candidate(
                                    &row.exchange_a, &row.exchange_b, &row.pair,
                                    profile.leverage as f64, profile.max_holding_time_ms,
                                    CandidateTask::ProbeEmaFees,
                                    t_http.clone(), t_keys.clone(), t_e_ctx.clone(),
                                ) {
                                    break;
                                }
                            }
                        }

                        // Keep a bounded public L2 head start for the best
                        // liquid routes, including unstable directions. KuCoin's initial Pro snapshot is
                        // too slow to request only after a fleeting excursion
                        // has already crossed the entry threshold. No REST
                        // prewarm or private-account preflight is performed in
                        // this lane, and generate_signals below remains the sole
                        // authority for admission.
                        // Width rejects join only here, after scanner, API, shadow and
                        // preparation inputs have been fixed. Their only output is WS demand.
                        let mut in_range = Vec::new();
                        let mut public_warm_rows: Vec<WarmRoute<'_>> = observation_spreads
                            .iter().map(|row| (row, false))
                            .chain(width_watches.iter().map(|watch| (&watch.0, true)))
                            .filter_map(|(row, wide)| {
                                let key_a = format!("{}:{}", row.exchange_a, row.pair);
                                let key_b = format!("{}:{}", row.exchange_b, row.pair);
                                if (wanted.contains(&key_a) && wanted.contains(&key_b))
                                    || pair_block(&t_e_ctx, &deadlines, &row.pair, now_ms as i64).is_some()
                                {
                                    return None;
                                }
                                let grids = prewarm_grids(row, &t_e_ctx, now_ms as i64)?;
                                let fee_a = engine::utils::get_exchange_fee(
                                    &row.exchange_a,
                                    &row.pair,
                                    ts.default_fee_rate,
                                    &t_e_ctx,
                                );
                                let fee_b = engine::utils::get_exchange_fee(
                                    &row.exchange_b,
                                    &row.pair,
                                    ts.default_fee_rate,
                                    &t_e_ctx,
                                );
                                let break_even_pct = l1_break_even_pct(row, fee_a, fee_b);
                                let short_a = engine::scanner_common::direction_starts_at(
                                    &row.direction, &row.exchange_a,
                                );
                                let mut priority = WarmPriority::TickCost;
                                let mut range_match = false;
                                let score = real_profiles
                                    .iter()
                                    .filter_map(|profile| {
                                        let qty = prewarm_quantity(row, profile, &grids, &ts, now_ms as i64)?;
                                        if wide && !spreads::width_watch_spread(profile, row.spread) {
                                            return None;
                                        }
                                        let funding = if wide { None } else {
                                            public_funding_warm_score(
                                                row, profile, &t_e_ctx, now_ms as i64, fee_a, fee_b,
                                            )
                                        };
                                        let score = public_l2_warm_score(row, profile, break_even_pct, funding)?;
                                        let lane = if funding.is_some() {
                                            WarmPriority::Funding
                                        } else {
                                            ema_warm_priority(
                                                profile, short_a, qty, ts.vol_tolerance_pct,
                                                [grids[0].2, grids[1].2], [fee_a, fee_b],
                                            )
                                        };
                                        // Lot, volume, price range and tick cost must
                                        // belong to the same eligible profile.
                                        if lane == WarmPriority::Ordinary
                                            && row.spread >= profile.min_entry_spread
                                            && (wide || stable_warm_route(row))
                                        {
                                            range_match = true;
                                        }
                                        priority = priority.max(lane);
                                        Some(score)
                                    })
                                    .max_by(f64::total_cmp)?;
                                let priority = public_crossing_priority(
                                    row, priority, now_ms as i64, spreads::crossings::public_blocked_through,
                                );
                                if wide {
                                    // Never take a fallback slot for a crossed or tick-infeasible watch.
                                    // A width reject never reaches the in-range reserve below.
                                    let watch = if range_match { WarmPriority::WidthWatch }
                                        else { WarmPriority::EarlyWidthWatch };
                                    return (priority == WarmPriority::Ordinary)
                                        .then_some((row, score, watch));
                                }
                                if range_match {
                                    in_range.push(row);
                                }
                                Some((row, score, priority))
                            })
                            .collect();
                        let ranked_rows = public_warm_rows.len() as u64;
                        let tick_cost_rows = public_warm_rows.iter()
                            .filter(|(_, _, priority)| *priority == WarmPriority::TickCost)
                            .count() as u64;
                        let crossed_rows = public_warm_rows.iter()
                            .filter(|(_, _, priority)| matches!(
                                *priority, WarmPriority::Crossed | WarmPriority::ExpiringCrossing
                            ))
                            .count() as u64;
                        rank_public_warm_routes(&mut public_warm_rows);
                        prune_invalid_public_grids(&t_e_ctx, &real_profiles, &ts, now_ms as i64);
                        refresh_public_warm_routes(
                            &t_e_ctx, &deadlines, &mut wanted, &real_profiles,
                            &observation_spreads, &public_warm_rows, &in_range, now_ms as i64,
                        );
                        let public_l2_warm_pairs = t_e_ctx.public_l2_warm_rows.len();
                        let width_pairs = public_warm_rows.iter().filter(|(row, _, priority)| {
                            priority.is_width_watch()
                                && wanted.contains(&format!("{}:{}", row.exchange_a, row.pair))
                                && wanted.contains(&format!("{}:{}", row.exchange_b, row.pair))
                        }).count() as u64;

                        // A route can have attractive headline economics while a
                        // safety gate still forbids trading it. Retain at most two
                        // such public L2 routes so replay can test executable depth:
                        // either the 24h direction is unstable or volume is narrowly
                        // below the configured minimum. This lane intentionally does
                        // not call `prewarm_candidate`.
                        let mut diagnostic_books = Vec::new();
                        for row in &spreads {
                            if diagnostic_books.len() >= DIAGNOSTIC_L2_PAIR_LIMIT {
                                break;
                            }
                            let key_a = format!("{}:{}", row.exchange_a, row.pair);
                            let key_b = format!("{}:{}", row.exchange_b, row.pair);
                            if [&key_a, &key_b].iter().any(|key| {
                                    !t_e_ctx.specifications.contains_key(*key)
                                        || !t_e_ctx.multipliers.contains_key(*key)
                                        || !t_e_ctx.tick_sizes.contains_key(*key)
                                })
                            {
                                continue;
                            }
                            let Some((multiplier_a, multiplier_b)) = t_e_ctx
                                .multipliers
                                .get(&key_a)
                                .map(|value| *value)
                                .zip(t_e_ctx.multipliers.get(&key_b).map(|value| *value))
                            else {
                                continue;
                            };
                            if pair_in_cooldown(&t_e_ctx, &row.pair, now_ms as i64) {
                                continue;
                            }
                            let fee_a = engine::utils::get_exchange_fee(
                                &row.exchange_a,
                                &row.pair,
                                ts.default_fee_rate,
                                &t_e_ctx,
                            );
                            let fee_b = engine::utils::get_exchange_fee(
                                &row.exchange_b,
                                &row.pair,
                                ts.default_fee_rate,
                                &t_e_ctx,
                            );
                            let break_even_pct = l1_break_even_pct(row, fee_a, fee_b);
                            let capture_reason = real_profiles.iter().find_map(|profile| {
                                if l1_profile_lot(
                                    row,
                                    profile,
                                    multiplier_a,
                                    multiplier_b,
                                    ts.vol_tolerance_pct,
                                ).is_none() {
                                    None
                                } else if diagnostic_l2_profile_matches(
                                    row,
                                    profile,
                                    break_even_pct,
                                ) {
                                    Some(("unstable_l1_nomination", diagnostic_retention_ms(profile)))
                                } else if low_volume_diagnostic_l2_profile_matches(
                                    row,
                                    profile,
                                    break_even_pct,
                                ) {
                                    Some(("low_volume_l1_nomination", diagnostic_retention_ms(profile)))
                                } else {
                                    None
                                }
                            });
                            let Some((capture_reason, retention_ms)) = capture_reason else {
                                continue;
                            };
                            let diagnostic_key = format!(
                                "{}:{}:{}:{}:{}",
                                capture_reason, row.exchange_a, row.exchange_b, row.pair, row.direction,
                            );
                            if !retain_diagnostic(
                                &t_e_ctx,
                                diagnostic_key,
                                crate::state::DiagnosticL2Nomination {
                                    row: row.clone(),
                                    capture_reason,
                                    nominated_ms: now_ms as i64,
                                    expires_ms: now_ms as i64 + retention_ms,
                                },
                            ) {
                                continue;
                            }
                            schedule_diagnostic_books(&mut diagnostic_books, row);
                        }

                        // Keep subscriptions for a one-tick nomination after it
                        // leaves discovery. Fill only the remaining public slots.
                        let mut retained_diagnostics = Vec::new();
                        if diagnostic_books.len() < DIAGNOSTIC_L2_PAIR_LIMIT {
                            retained_diagnostics.extend(t_e_ctx.diagnostic_l2_rows
                                .iter()
                                .filter(|nomination| nomination.expires_ms > now_ms as i64)
                                .map(|nomination| nomination.value().clone()));
                            retained_diagnostics.sort_by(|left, right| {
                                right.nominated_ms.cmp(&left.nominated_ms)
                            });
                            for nomination in &retained_diagnostics {
                                let row = &nomination.row;
                                if real_profiles.iter().any(|profile| profile.is_active
                                    && !profile.disabled_exchanges.contains(&row.exchange_a)
                                    && !profile.disabled_exchanges.contains(&row.exchange_b)) {
                                    schedule_diagnostic_books(&mut diagnostic_books, row);
                                }
                            }
                        }
                        // Use the ordinary rate limiter, retry delay and
                        // in-flight limits. Never reserve a second request.
                        if !owned.is_empty() {
                            use engine::managed::DepthPurpose::Diagnostic;
                            let now = engine::utils::now_ms();
                            if !binance_depth_prewarm_scheduled && refresh_owned_book(
                                &owned, "binance", binance_cursor, &t_e_ctx, now,
                                |pair, _| engine::managed::prewarm_binance_execution_book(
                                    pair, Diagnostic, t_prices.clone(), t_signal.clone(),
                                    t_http.clone(), t_e_ctx.clone(),
                                ),
                            ) {
                                binance_depth_prewarm_scheduled = true;
                                *t_e_ctx.scanner_status.entry("binance_depth_owned_scheduled_total".into())
                                    .or_insert(0) += 1;
                            }
                            if !kucoin_depth_prewarm_scheduled && refresh_owned_book(
                                &owned, "kucoin", kucoin_cursor, &t_e_ctx, now,
                                |pair, multiplier| engine::managed::prewarm_kucoin_execution_book(
                                    pair, Diagnostic, multiplier, t_prices.clone(), t_signal.clone(),
                                    t_http.clone(), t_e_ctx.clone(),
                                ),
                            ) {
                                kucoin_depth_prewarm_scheduled = true;
                                *t_e_ctx.scanner_status.entry("kucoin_depth_owned_scheduled_total".into())
                                    .or_insert(0) += 1;
                            }
                        }
                        for row in diagnostic_books {
                            wanted.insert(format!("{}:{}", row.exchange_a, row.pair));
                            wanted.insert(format!("{}:{}", row.exchange_b, row.pair));
                            if !binance_depth_prewarm_scheduled
                                && (row.exchange_a == "binance" || row.exchange_b == "binance")
                            {
                                binance_depth_prewarm_scheduled =
                                    engine::managed::prewarm_binance_execution_book(
                                        &row.pair,
                                        engine::managed::DepthPurpose::Diagnostic,
                                        t_prices.clone(),
                                        t_signal.clone(),
                                        t_http.clone(),
                                        t_e_ctx.clone(),
                                    );
                            }
                            if !kucoin_depth_prewarm_scheduled
                                && (row.exchange_a == "kucoin" || row.exchange_b == "kucoin")
                            {
                                let kucoin_key = format!("kucoin:{}", row.pair);
                                if let Some(multiplier) =
                                    t_e_ctx.multipliers.get(&kucoin_key).map(|value| *value)
                                {
                                    kucoin_depth_prewarm_scheduled =
                                        engine::managed::prewarm_kucoin_execution_book(
                                            &row.pair,
                                            engine::managed::DepthPurpose::Diagnostic,
                                            multiplier,
                                            t_prices.clone(),
                                            t_signal.clone(),
                                            t_http.clone(),
                                            t_e_ctx.clone(),
                                        );
                                }
                            }
                        }
                        publish_wanted(&t_e_ctx, wanted);
                        (t_e_ctx.diagnostic_l2_rows.len(), public_l2_warm_pairs, ranked_rows, tick_cost_rows, crossed_rows, width_pairs)
                    };

                    // ── EVALUATE SMART SIGNALS & RUN ENGINE ──
                    let scan_started = std::time::Instant::now();
                    let signals = crate::engine::scanner::generate_signals(
                        &spreads,
                        &t_prices,
                        &real_profiles,
                        &t_keys,
                        &t_e_ctx,
                        &ts,
                    );
                    // generate_signals clears per-cycle metrics before publishing its own.
                    for (metric, total, count) in [
                        ("pair_quarantine_rows", "pair_quarantine_rows_total", quarantine_rows),
                        ("pair_cooldown_rows", "pair_cooldown_rows_total", cooldown_rows),
                        ("public_l2_ranked_rows", "public_l2_ranked_rows_total", ranked_rows),
                        ("public_l2_tick_cost_rows", "public_l2_tick_cost_rows_total", tick_cost_rows),
                        ("public_l2_crossed_rows", "public_l2_crossed_rows_total", crossed_rows),
                        ("public_l2_width_pairs", "public_l2_width_pairs_total", width_pairs),
                    ] {
                        t_e_ctx.scanner_status.insert(metric.into(), count);
                        if count > 0 {
                            *t_e_ctx.scanner_status.entry(total.into()).or_insert(0) += count;
                        }
                    }
                    t_e_ctx.scanner_status.insert("funding_public_probe_rows".into(), probes.len() as u64);
                    t_e_ctx.scanner_status.insert("funding_below_fee_floor_rows".into(), fee_filtered);
                    if fee_filtered > 0 {
                        *t_e_ctx.scanner_status.entry("funding_below_fee_floor_total".into())
                            .or_insert(0) += fee_filtered;
                    }
                    t_e_ctx.scanner_status.insert(
                        "diagnostic_l2_pairs".to_string(),
                        diagnostic_l2_pairs as u64,
                    );
                    t_e_ctx.scanner_status.insert(
                        "diagnostic_l2_retained_rows".to_string(),
                        t_e_ctx.diagnostic_l2_rows.len() as u64,
                    );
                    t_e_ctx.scanner_status.insert(
                        "public_l2_warm_pairs".to_string(),
                        public_l2_warm_pairs as u64,
                    );
                    t_e_ctx.scanner_status.insert(
                        "diagnostic_l2_nominations".to_string(),
                        t_e_ctx
                            .diagnostic_l2_nominations
                            .load(std::sync::atomic::Ordering::Relaxed),
                    );
                    let (
                        pro_snapshots,
                        pro_idle_snapshots,
                        pro_last_snapshot_latency_ms,
                        pro_max_snapshot_latency_ms,
                        pro_warm_reuses,
                        pro_subscribed,
                    ) = crate::collector::kucoin::pro_depth_snapshot_metrics();
                    let (waiting_bases, resubscriptions, withdrawals, ticker_withdrawals) =
                        crate::collector::kucoin::pro_depth_recovery_metrics();
                    for (key, value) in [
                        ("kucoin_pro_l2_snapshots", pro_snapshots),
                        ("kucoin_pro_l2_idle_snapshots", pro_idle_snapshots),
                        (
                            "kucoin_pro_l2_last_snapshot_latency_ms",
                            pro_last_snapshot_latency_ms,
                        ),
                        (
                            "kucoin_pro_l2_max_snapshot_latency_ms",
                            pro_max_snapshot_latency_ms,
                        ),
                        ("kucoin_pro_l2_warm_reuses", pro_warm_reuses),
                        ("kucoin_pro_l2_subscribed", pro_subscribed),
                        ("kucoin_pro_l2_waiting_bases", waiting_bases),
                        ("kucoin_pro_l2_resubscriptions_total", resubscriptions),
                        ("kucoin_pro_l2_withdrawals_total", withdrawals),
                        ("kucoin_pro_l1_withdrawals_total", ticker_withdrawals),
                    ] {
                        t_e_ctx.scanner_status.insert(key.to_string(), value);
                    }
                    let (health_rest_success, health_rest_failure) =
                        crate::collector::binance::health_rest_fallback_metrics();
                    let (prewarm_rest_success, prewarm_rest_failure) =
                        engine::managed::binance_depth_rest_fallback_metrics();
                    for (key, value) in [
                        ("binance_l1_handoff_rejections_total", crate::collector::binance::discovery_handoff_rejections()),
                        ("binance_health_rest_fallback_success", health_rest_success),
                        ("binance_health_rest_fallback_failure", health_rest_failure),
                        ("binance_prewarm_rest_fallback_success", prewarm_rest_success),
                        ("binance_prewarm_rest_fallback_failure", prewarm_rest_failure),
                    ] {
                        t_e_ctx.scanner_status.insert(key.to_string(), value);
                    }

                    engine::managed::propose(signals, real_profiles, t_prices, t_http, t_keys, t_journal, t_e_ctx.clone(), ts, scan_started);
                    t_e_ctx.scanner_status.insert(
                        "engine_cycle_us".to_string(),
                        cycle_started.elapsed().as_micros().min(u64::MAX as u128) as u64,
                    );
                }).catch_unwind().await;

                if let Err(panic) = tick_result {
                    let msg = match panic.downcast::<String>() {
                        Ok(s) => *s,
                        Err(panic) => match panic.downcast::<&str>() {
                            Ok(s) => s.to_string(),
                            Err(_) => "unknown panic".to_string(),
                        },
                    };
                    tracing::error!("🔥 ENGINE LOOP PANIC (recovered, continuing): {}", msg);
                    e_ctx
                        .scanner_status
                        .entry("engine_panics_total".to_string())
                        .and_modify(|total| *total = total.saturating_add(1))
                        .or_insert(1);
                    // Small delay to avoid tight panic-loop
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        })
    };

    engine::startup::spawn_exchange_maps_publisher(
        prices.clone(),
        profiles_db.clone(),
        engine_ctx.clone(),
    );

    // ── HTTP API ─────────────────────────────────────────────────────────────
    let cors = CorsLayer::new()
        .allow_origin(
            "http://127.0.0.1:4000"
                .parse::<axum::http::HeaderValue>()
                .unwrap(),
        )
        .allow_methods(Any)
        .allow_headers(Any);
    let app_state = (journal.clone(), engine_ctx.clone());
    let app = Router::new()
        .route("/health", get(handle_health).layer(axum::Extension(prices.clone())))
        .route("/api/positions/close", post(handle_close_position))
        .with_state(app_state)
        .layer(cors);

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = TcpListener::bind(addr).await.context("HTTP bind failed")?;
    info!("core-node listening on {}", addr);
    let result = tokio::select! {
        result = async { axum::serve(listener, app).await } => result.context("HTTP server failed"),
        () = termination_signal() => Ok(()),
    };
    // Close admission in memory only. Leave exit supervision running while
    // the scanner finishes its last observation and the existing writer drains.
    // The service manager allows five seconds for the entire shutdown.
    engine_ctx.stopping.store(true, std::sync::atomic::Ordering::Release);
    let _ = stop_scanning.send(());
    let drained = match tokio::time::timeout(Duration::from_millis(500), &mut scanner).await {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            tracing::warn!("Scanner stopped with an error: {error}");
            false
        }
        Err(_) => {
            // Only the discovery loop, never an order or exit task. Await
            // cancellation so it cannot change the map after our last read.
            scanner.abort();
            if tokio::time::timeout(Duration::from_millis(500), scanner).await.is_err() {
                tracing::error!("Scanner still running at final direction checkpoint");
            }
            false
        }
    };
    match tokio::time::timeout(Duration::from_secs(1), direction_history.finish()).await {
        Ok(Ok(n)) if drained => info!("Final EMA direction checkpoint saved for {n} routes"),
        Ok(Ok(n)) => tracing::warn!("Saved {n} EMA directions after interrupted scan, last tick may be incomplete"),
        Ok(Err(error)) => tracing::error!("Final EMA direction checkpoint failed: {error}"),
        Err(_) => tracing::error!("Timed out saving final EMA direction checkpoint"),
    }
    result
}

async fn termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                if term.recv().await.is_some() {
                    return;
                }
            }
            Err(error) => tracing::warn!("SIGTERM listener unavailable: {error}"),
        }
    }
    std::future::pending::<()>().await
}

#[derive(Deserialize)]
pub struct CloseReq {
    pub exchange: String,
    pub symbol: String,
    pub size: f64,
}

async fn handle_close_position(
    State((journal, _ctx)): State<(engine::journal::Journal, Arc<state::EngineContext>)>,
    Json(req): Json<CloseReq>,
) -> Result<(axum::http::StatusCode, &'static str), (axum::http::StatusCode, String)> {
    let trades = journal
        .active()
        .await
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let trade = trades
        .iter()
        .find(|t| {
            let s = &t.plan.signal;
            engine::utils::symbols_match(&s.pair, &req.symbol)
                && (s.exchange_a == req.exchange || s.exchange_b == req.exchange)
        })
        .ok_or((
            axum::http::StatusCode::CONFLICT,
            "Position ownership is not established; exchange reconciliation required".into(),
        ))?;
    // Never trust a browser's cached position size. The supervisor closes both owned residuals.
    journal
        .request_close(trade.id)
        .await
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok((
        axum::http::StatusCode::ACCEPTED,
        "Close requested; execution is being reconciled",
    ))
}

fn accounting_ready(
    active_profiles: &[String],
    blocks: Option<&[serde_json::Value]>,
) -> bool {
    blocks.is_some_and(|blocks| active_profiles.iter().any(|id| {
        !blocks.iter().any(|row| row["profile_id"].as_str() == Some(id.as_str()))
    }))
}

#[derive(Debug, Default, PartialEq, Eq)]
struct BookCoverage {
    books: usize,
    fresh: usize,
    wanted: usize,
    fresh_wanted: usize,
}

fn book_coverage(ctx: &state::EngineContext, prefix: &str, now: i64) -> BookCoverage {
    // Retained books can outnumber current subscriptions. Copy demand first
    // so both counts use the same set and we never nest two DashMap guards.
    let wanted: std::collections::HashSet<String> = ctx.l2_wanted.iter()
        .filter(|key| key.starts_with(prefix))
        .map(|key| key.as_str().to_owned())
        .collect();
    let mut coverage = BookCoverage { wanted: wanted.len(), ..Default::default() };
    for book in ctx.l2_books.iter().filter(|book| book.key().starts_with(prefix)) {
        coverage.books += 1;
        if engine::scanner::execution_book_is_fresh(&book, now) {
            coverage.fresh += 1;
            coverage.fresh_wanted += usize::from(wanted.contains(book.key()));
        }
    }
    coverage
}

async fn handle_health(
    axum::Extension(prices): axum::Extension<PriceMap>,
    State((journal, ctx)): State<(engine::journal::Journal, Arc<state::EngineContext>)>,
) -> (axum::http::StatusCode, Json<serde_json::Value>) {
    let now = engine::utils::now_ms();
    // The kill cause lives next to the persisted flag; surfacing it in /health
    // means an operator does not have to query the DB or dig through logs.
    let kill_reason = match &ctx.profiles_db {
        Some(db) => db
            .call(|c| {
                let value: Result<String, _> = c.query_row(
                    "SELECT value FROM server_cache WHERE key='kill_switch_reason'",
                    [],
                    |r| r.get(0),
                );
                Ok(value.ok())
            })
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let supervisor_tick_ms = ctx
        .supervisor_tick_ms
        .load(std::sync::atomic::Ordering::Acquire);
    let age = now - supervisor_tick_ms;
    let active = journal.active().await;
    let active_profiles: Vec<String> = match &ctx.profiles_db {
        Some(db) => db.call(|conn| {
            let mut query = conn.prepare(
                "SELECT id FROM trading_profiles WHERE mode='real' AND is_active=1 ORDER BY id"
            )?;
            let rows = query.query_map([], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        }).await.unwrap_or_default(),
        None => Vec::new(),
    };
    let accounting_blocks = journal.accounting_blocks().await.ok();
    let accounting_ready = accounting_ready(&active_profiles, accounting_blocks.as_deref());
    let process_healthy =
        active.is_ok() && engine::utils::local_timestamp_is_fresh(now, supervisor_tick_ms, 4_999);
    let mut market_ready_venues = 0usize;
    let mut volume_ready_venues = 0usize;
    let venues: Vec<_> = ["binance", "kucoin"]
        .iter()
        .map(|ex| {
            let prefix = format!("{ex}:");
            let coverage = book_coverage(&ctx, &prefix, now);
            let specs = ctx
                .specifications
                .iter()
                .filter(|s| {
                    s.key().starts_with(&prefix)
                        && engine::utils::local_timestamp_is_fresh(now, s.fetched_ms, 600_000)
                })
                .count();
            if coverage.fresh > 0 && specs > 0 {
                market_ready_venues += 1;
            }
            let mut fresh_volumes = 0usize;
            let mut expired_volumes = 0usize;
            let mut newest_volume_ms = 0i64;
            if let Some(venue) = prices.get(*ex) {
                let volume_clock = engine::utils::now_ms();
                for quote in venue.values().filter(|d| d.vol.is_finite() && d.vol > 0.0) {
                    newest_volume_ms = newest_volume_ms.max(quote.volume_updated_ms);
                    if state::turnover_is_fresh(ex, volume_clock, quote.volume_updated_ms) {
                        fresh_volumes += 1;
                    } else {
                        expired_volumes += 1;
                    }
                }
            }
            if fresh_volumes > 0 {
                volume_ready_venues += 1;
            }
            let volume_age_ms = (newest_volume_ms > 0)
                .then(|| engine::utils::now_ms().saturating_sub(newest_volume_ms));
            let balance_age_ms = ctx.balances_updated_ms.get(*ex).map(|stamp| now - *stamp);
            let positions_age_ms = ctx
                .positions_updated_ms
                .get(*ex)
                .map(|stamp| now - *stamp);
            serde_json::json!({
                "exchange": ex, "books": coverage.books, "fresh_books": coverage.fresh,
                "wanted_books": coverage.wanted, "fresh_wanted_books": coverage.fresh_wanted,
                "current_specs": specs, "balance_age_ms": balance_age_ms, "positions_age_ms": positions_age_ms,
                "fresh_volumes": fresh_volumes, "expired_volumes": expired_volumes,
                "volume_age_ms": volume_age_ms,
            })
        })
        .collect();
    let market_ready = market_ready_venues >= 2;
    let private_ready_venues = ["binance", "kucoin"]
        .iter()
        .filter(|ex| {
            let balance_fresh = ctx
                .balances_updated_ms
                .get(**ex)
                .map(|stamp| {
                    engine::utils::local_timestamp_is_fresh(
                        now,
                        *stamp,
                        engine::risk_manager::PRIVATE_SNAPSHOT_MAX_AGE_MS,
                    )
                })
                .unwrap_or(false);
            let positions_fresh = ctx
                .positions_updated_ms
                .get(**ex)
                .map(|stamp| {
                    engine::utils::local_timestamp_is_fresh(
                        now,
                        *stamp,
                        engine::risk_manager::PRIVATE_SNAPSHOT_MAX_AGE_MS,
                    )
                })
                .unwrap_or(false);
            balance_fresh && positions_fresh
        })
        .count();
    let private_ready = private_ready_venues >= 2;
    let order_ws_ready = engine::exchanges::ws_trader::order_lane_ready()
        && engine::exchanges::ws_kucoin_order::is_ready();
    let healthy = process_healthy && market_ready;
    let volume_ready = volume_ready_venues >= 2;
    let trading_ready = healthy
        && volume_ready
        && accounting_ready
        && private_ready
        && order_ws_ready
        && !ctx.entries_halted();
    let entry_decisions: std::collections::BTreeMap<String, u64> = ctx
        .entry_decisions
        .iter()
        .map(|entry| (entry.key().clone(), *entry.value()))
        .collect();
    let scanner_status: std::collections::BTreeMap<String, u64> = ctx
        .scanner_status
        .iter()
        .map(|entry| (entry.key().clone(), *entry.value()))
        .chain(std::iter::once((
            "kucoin_pro_same_ms_updates_total".to_string(),
            state::kucoin_pro_same_ms_updates(),
        )))
        .chain(engine::shadow::metrics().into_iter().map(|(k, v)| (k.to_string(), v)))
        .collect();
    (
        if healthy {
            axum::http::StatusCode::OK
        } else {
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        },
        Json(
            serde_json::json!({
                "venues": venues,
                "healthy": healthy,
                "process_healthy": process_healthy,
                "market_ready": market_ready,
                "volume_ready": volume_ready,
                "private_ready": private_ready,
                "order_ws_ready": order_ws_ready,
                "trading_ready": trading_ready,
                "active_profile_ids": active_profiles,
                "accounting_ready": accounting_ready,
                "accounting_blocks": accounting_blocks,
                "build_sha": option_env!("BUILD_SHA").unwrap_or("unknown"),
                "entries_halted": ctx.entries_halted(),
                "kill_switch_reason": kill_reason,
                "supervisor_age_ms": age,
                "active_trades": active.ok().map(|v| v.len()),
                "scanner_status": scanner_status,
                "entry_decisions": entry_decisions,
            }),
        ),
    )
}

#[cfg(test)]
mod diagnostic_l2_tests {
    use super::*;

    #[test]
    fn health_distinguishes_fresh_requested_books_from_other_cached_quotes() {
        let ctx = state::EngineContext::default();
        for key in ["binance:LIVE", "binance:OLD", "binance:ABSENT", "kucoin:LIVE"] {
            ctx.l2_wanted.insert(key.into());
        }
        let live = state::L2Snapshot {
            bids: vec![(1.0, 100.0)],
            asks: vec![(1.01, 100.0)],
            updated_ms: 2_000,
            received_ms: 2_000,
            ..Default::default()
        };
        for key in ["binance:LIVE", "binance:CACHED", "binance:RETAINED", "kucoin:LIVE"] {
            ctx.l2_books.insert(key.into(), live.clone());
        }
        ctx.l2_books.insert("binance:OLD".into(), state::L2Snapshot {
            received_ms: 1_249, ..live
        });
        assert_eq!(
            book_coverage(&ctx, "binance:", 2_000),
            BookCoverage { books: 4, fresh: 3, wanted: 3, fresh_wanted: 1 }
        );
        assert_eq!(
            book_coverage(&ctx, "kucoin:", 2_751),
            BookCoverage { books: 1, fresh: 0, wanted: 1, fresh_wanted: 0 }
        );
        ctx.l2_wanted.clear();
        assert_eq!(
            book_coverage(&ctx, "binance:", 2_000),
            BookCoverage { books: 4, fresh: 3, wanted: 0, fresh_wanted: 0 }
        );
    }

    #[test]
    fn readiness_requires_an_active_profile_without_pending_accounting() {
        let active = vec!["real-default".into()];
        let blocks = vec![serde_json::json!({"profile_id":"real-default","trade_id":2049})];
        assert!(!accounting_ready(&[], Some(&[])));
        assert!(!accounting_ready(&active, None));
        assert!(!accounting_ready(&active, Some(&blocks)));
        assert!(accounting_ready(&active, Some(&[])));
        assert!(accounting_ready(&["other".into(), "real-default".into()], Some(&blocks)));
    }

    fn profile() -> settings::TradingSettings {
        settings::TradingSettings {
            is_active: true,
            min_entry_spread: 0.5,
            max_entry_spread: 5.0,
            min_volume_millions: 0.5,
            min_structural_deviation: 0.45,
            ..Default::default()
        }
    }

    fn unstable_row() -> shared::SpreadRow {
        shared::SpreadRow {
            pair: "MOVRUSDT".to_string(),
            exchange_a: "kucoin".to_string(),
            exchange_b: "binance".to_string(),
            price_a: 10.0,
            price_b: 9.9,
            bid_a: 10.0,
            ask_a: 10.01,
            bid_b: 9.89,
            ask_b: 9.9,
            bid_size_a_usd: 50.0,
            ask_size_a_usd: 50.0,
            bid_size_b_usd: 50.0,
            ask_size_b_usd: 50.0,
            source_ms_a: 1_000,
            source_ms_b: 1_010,
            vol_a: 2_000_000.0,
            vol_b: 3_000_000.0,
            funding_a: 0.0,
            funding_b: 0.0,
            structural_spread: 0.05,
            structural_max: 0.3,
            structural_min: -0.1,
            spread: 0.79,
            direction: "kucoin>binance".to_string(),
            has_structural_spread: false,
            structural_verified: true,
            spread_sigma_pct: 0.0,
        }
    }

    #[test]
    fn public_probe_ranks_usable_lots_ahead_of_larger_incompatible_rates() {
        let ctx = state::EngineContext::default();
        let now = 2_000_000;
        let ts = settings::TechnicalSettings { vol_tolerance_pct: 15.0, ..Default::default() };
        let p = settings::TradingSettings { trade_volume: 6.0, ..profile() };
        let set_market = |pair: &str, kucoin_step: f64| {
            for (ex, step) in [("kucoin", kucoin_step), ("binance", 1.0)] {
                let key = format!("{ex}:{pair}");
                ctx.specifications.insert(key.clone(), engine::specification::Specification {
                    fetched_ms: now, quantity_step: step, price_tick: 0.00001,
                    min_quantity: step, max_quantity: 1_000_000.0, min_notional: 0.0,
                });
                ctx.multipliers.insert(key.clone(), step);
                ctx.tick_sizes.insert(key, 0.00001);
            }
        };
        // The minimum KuCoin contract costs over 36 USDT for a 6 USDT profile.
        let large = shared::SpreadRow {
            pair: "PIEVERSEUSDT".into(), bid_a: 3.62986, ask_a: 3.62987,
            bid_b: 3.6234, ask_b: 3.6235, spread: 0.1755,
            funding_a: 0.002677, funding_b: 0.00005, ..unstable_row()
        };
        let small = shared::SpreadRow {
            pair: "HANAUSDT".into(), bid_a: 0.01573, ask_a: 0.01576,
            bid_b: 0.01580, ask_b: 0.01582, spread: 0.2538,
            funding_a: 0.000002, funding_b: 0.00135721,
            direction: "binance>kucoin".into(), ..unstable_row()
        };
        set_market(&large.pair, 10.0);
        set_market(&small.pair, 10.0);
        let profiles = [p.clone()];
        let a = funding_watch(&large, &profiles, &ctx, 0.0005, now);
        let b = funding_watch(&small, &profiles, &ctx, 0.0005, now);
        assert!(a.probe && b.probe && a.score > b.score);
        let big = public_probe(&large, a, &profiles, &ctx, &ts, now);
        let viable = public_probe(&small, b, &profiles, &ctx, &ts, now);
        assert!(!big.lot_ready && viable.lot_ready);
        let mut probes = [big, viable];
        rank_public_probes(&mut probes);
        assert_eq!(probes[0].route.0, small.pair.as_str());
        assert_eq!(probes[1].route.0, large.pair.as_str());

        // A disabled or out-of-scope profile must not lend its size to another.
        let mut larger = settings::TradingSettings { trade_volume: 36.0, ..p.clone() };
        assert!(public_probe(&large, a, &[p.clone(), larger.clone()], &ctx, &ts, now).lot_ready);
        larger.disabled_exchanges.push("binance".into());
        assert!(!public_probe(&large, a, &[p.clone(), larger.clone()], &ctx, &ts, now).lot_ready);
        larger.disabled_exchanges.clear();
        larger.max_holding_time_ms = 60_000;
        assert!(!public_probe(&large, a, &[p.clone(), larger.clone()], &ctx, &ts, now).lot_ready);
        larger.max_holding_time_ms = 600_000;
        larger.min_volume_millions = 4.0;
        assert!(!public_probe(&large, a, &[p, larger], &ctx, &ts, now).lot_ready);
        assert!(!public_probe(&small, b, &profiles, &ctx, &ts, now + 600_001).lot_ready);
        ctx.tick_sizes.remove("binance:HANAUSDT");
        assert!(!public_probe(&small, b, &profiles, &ctx, &ts, now).lot_ready);
    }

    #[test]
    fn tradifi_fallback_does_not_consume_the_slot_before_a_viable_recheck() {
        let ctx = state::EngineContext::default();
        let now = 2_000_000;
        let ts = settings::TechnicalSettings {
            vol_tolerance_pct: 15.0, binance_min_notional: 5.05, ..Default::default()
        };
        let profiles = [settings::TradingSettings {
            trade_volume: 6.0, max_holding_time_ms: 600_000, ..profile()
        }];
        let live = shared::SpreadRow {
            ask_b: 9.99, bid_b: 9.98, spread: 0.1001, funding_a: 0.0024, ..unstable_row()
        };
        let unsupported = shared::SpreadRow { pair: "BBXUSDT".into(), ..live.clone() };
        ctx.binance_tradifi_ms.insert(unsupported.pair.clone(), now);
        for (venue, next) in [("kucoin", 120_000), ("binance", 480_000)] {
            let key = format!("{venue}:{}", live.pair);
            ctx.specifications.insert(key.clone(), engine::specification::Specification {
                fetched_ms: now, quantity_step: 0.1, price_tick: 0.01,
                min_quantity: 0.1, max_quantity: 1_000.0, min_notional: 5.0,
            });
            ctx.multipliers.insert(key.clone(), 0.1);
            ctx.tick_sizes.insert(key.clone(), 0.01);
            ctx.funding_rates.insert(key, state::FundingInfo {
                rate: 0.0, next_ts: now + next, fetched_at: now - 30_001,
            });
        }
        let mut probes: Vec<_> = [&live, &unsupported].into_iter().map(|row| {
            let watch = funding_watch(row, &profiles, &ctx, 0.0005, now);
            assert!(watch.probe);
            public_probe(row, watch, &profiles, &ctx, &ts, now)
        }).collect();
        rank_public_probes(&mut probes);
        // Before filtering, the ordinary fallback outranks even a usable recheck.
        assert_eq!(probes[0].route.0, unsupported.pair.as_str());
        assert!(!probes[0].lot_ready && !probes[0].recheck);
        assert!(probes[1].lot_ready && probes[1].recheck);
        retain_supported_public_probes(&mut probes, &ctx, now);
        assert_eq!(probes.len(), 1);
        assert_eq!(probes[0].route.0, live.pair.as_str());
        assert!(probes[0].lot_ready && probes[0].recheck);
    }

    #[test]
    fn public_probe_exclusion_requires_a_current_unambiguous_binance_marker() {
        let ctx = state::EngineContext::default();
        let now = 2_000_000;
        let pair = "BBXUSDT";
        let ordinary = FundingProbe {
            route: (pair, "kucoin", "binance"), score: 0.1, recheck: false, lot_ready: false,
        };
        let expired = FundingProbe {
            route: (pair, "binance", "kucoin"), score: f64::NEG_INFINITY, recheck: true, ..ordinary
        };
        let other_pair = FundingProbe { route: ("MOVRUSDT", "binance", "kucoin"), ..expired };
        let other_venues = FundingProbe { route: (pair, "kucoin", "gate"), ..ordinary };
        let kept = |at| {
            let mut queue = vec![ordinary, expired, other_pair, other_venues];
            retain_supported_public_probes(&mut queue, &ctx, at);
            queue.into_iter().map(|p| p.route).collect::<Vec<_>>()
        };
        let all = vec![ordinary.route, expired.route, other_pair.route, other_venues.route];
        assert_eq!(kept(now), all); // Missing specification alone.
        ctx.binance_tradifi_ms.insert(pair.into(), now);
        assert_eq!(kept(now + 600_000), vec![other_pair.route, other_venues.route]);
        assert_eq!(kept(now + 600_001), all);
        // A newly published crypto specification takes precedence during a type change.
        ctx.specifications.insert("binance:BBXUSDT".into(), engine::specification::Specification {
            fetched_ms: now, quantity_step: 1.0, price_tick: 0.01,
            min_quantity: 1.0, max_quantity: 1_000.0, min_notional: 5.0,
        });
        assert_eq!(kept(now), all);
        ctx.binance_tradifi_ms.remove(pair);
        assert_eq!(kept(now + 600_001), all); // Stale grid without a marker.
    }

    #[test]
    fn funding_ranking_accounts_for_both_notionals_in_either_venue_order() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let p = settings::TradingSettings {
            max_holding_time_ms: 600_000, hard_stop_percent: 0.4,
            slippage_percent: 0.05, ..profile()
        };
        for (venue, rate) in [("binance", 0.0034), ("kucoin", 0.0)] {
            ctx.funding_rates.insert(format!("{venue}:MOVRUSDT"), state::FundingInfo {
                rate, next_ts: now + 200_000, fetched_at: now - 10,
            });
        }
        for first in [true, false] {
            let mut row = shared::SpreadRow {
                bid_a: 99.999, ask_a: 100.0, bid_b: 100.45, ask_b: 100.451,
                direction: "binance>kucoin".into(), spread: 0.45,
                funding_a: 0.0, funding_b: 0.0034, ..unstable_row()
            };
            if first {
                std::mem::swap(&mut row.exchange_a, &mut row.exchange_b);
                std::mem::swap(&mut row.bid_a, &mut row.bid_b);
                std::mem::swap(&mut row.ask_a, &mut row.ask_b);
                std::mem::swap(&mut row.funding_a, &mut row.funding_b);
            }
            let (fa, fb) = if first { (0.0005, 0.0006) } else { (0.0006, 0.0005) };
            let watch = funding_watch(&row, std::slice::from_ref(&p), &ctx, 0.0005, now);
            assert!(watch.near && watch.prepare);
            assert!((watch.score + 0.00067188).abs() < 1e-8);
            assert_ne!(watch.priority(row.spread, 0.4), Some(2));
            assert_eq!(public_funding_warm_score(&row, &p, &ctx, now, fa, fb), None);
        }
    }

    #[test]
    fn public_probe_preserves_polling_priority_and_fallback_order() {
        let probe = FundingProbe {
            route: ("AUSDT", "binance", "kucoin"), score: -0.2, recheck: false, lot_ready: false,
        };
        let mut probes = [
            FundingProbe { score: 0.9, recheck: true, lot_ready: true, ..probe },
            probe,
            FundingProbe { score: -0.1, ..probe },
            FundingProbe { score: -0.4, lot_ready: true, ..probe },
            FundingProbe { score: 0.3, lot_ready: true, ..probe },
        ];
        rank_public_probes(&mut probes);
        assert_eq!(probes.map(|p| p.score), [0.3, -0.4, -0.1, -0.2, 0.9]);
    }

    #[test]
    fn refresh_public_schedule_before_requesting_private_checks() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let mut row = unstable_row();
        row.spread = 0.1;
        row.funding_a = 0.0024;
        let profiles = [settings::TradingSettings {
            max_holding_time_ms: 600_000, ..profile()
        }];
        let watch = |row: &shared::SpreadRow| funding_watch(row, &profiles, &ctx, 0.0005, now);
        let pending = watch(&row);
        assert!(pending.probe && !pending.prepare && !pending.near);
        for (exchange, rate, fee) in [("kucoin", 0.0024, 0.0006), ("binance", 0.0, 0.0005)] {
            let key = format!("{exchange}:{}", row.pair);
            ctx.funding_rates.insert(key.clone(), state::FundingInfo {
                rate, next_ts: now + 240_000, fetched_at: now - 1,
            });
            ctx.seed_fee_quote(key, fee, now - 1);
        }
        ctx.fee_quotes.remove("kucoin:MOVRUSDT");
        assert!(watch(&row).check_fees_only);
        ctx.seed_fee_quote("kucoin:MOVRUSDT".into(), 0.0006, now - 1);
        let weak = watch(&row);
        assert!(weak.near && !weak.prepare && !weak.probe);
        ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().rate = 0.008;
        assert!(watch(&row).prepare);
        row.spread = -0.51;
        let outside = watch(&row);
        assert!(!outside.near && !outside.prepare && !outside.probe);
        row.spread = -0.3;
        ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().next_ts += 120_000;
        assert!(!watch(&row).near);
    }

    #[test]
    fn both_capture_directions_recheck_rates_after_ranking() {
        let p = settings::TradingSettings {
            max_holding_time_ms: 600_000, hard_stop_percent: 0.4,
            slippage_percent: 0.05, ..profile()
        };
        for (direction, rate_a) in [("kucoin>binance", 0.006), ("binance>kucoin", -0.006)] {
            let ctx = state::EngineContext::default();
            let now = engine::utils::now_ms();
            let mut row = unstable_row();
            row.direction = direction.into();
            row.ask_a = 10.001;
            row.bid_b = 10.019;
            row.ask_b = 10.02;
            row.spread = if rate_a > 0.0 {
                (row.bid_a / row.ask_b - 1.0) * 100.0
            } else {
                (row.bid_b / row.ask_a - 1.0) * 100.0
            };
            row.funding_a = rate_a;
            for (ex, rate) in [("kucoin", rate_a), ("binance", 0.0)] {
                ctx.funding_rates.insert(format!("{ex}:{}", row.pair), state::FundingInfo {
                    rate, next_ts: now + 240_000, fetched_at: now - 1,
                });
            }
            let watch = || funding_watch(&row, std::slice::from_ref(&p), &ctx, 0.0005, now);
            let prepare = |w| preparation_for_profile(&row, &p, w, &ctx, 0.0005, now);
            let warm = || public_funding_warm_score(&row, &p, &ctx, now, 0.0006, 0.0005);
            let threshold = p.min_entry_spread * DISCOVERY_PREWARM_RATIO;
            let ranked = watch();
            assert_eq!(ranked.priority(row.spread, threshold), Some(2));
            assert_eq!(prepare(ranked), Preparation::Full);
            assert!(warm().unwrap() > 0.0);

            // A confirmed fee increase can also invalidate the old budget.
            for ex in ["kucoin", "binance"] {
                let key = format!("{ex}:{}", row.pair);
                ctx.seed_fee_quote(key, 0.002, now - 1);
            }
            assert_eq!(prepare(ranked), Preparation::Skip);
            ctx.fee_quotes.clear();

            // Same schedule, but the latest rate no longer covers the fees.
            ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().rate = rate_a / 3.0;
            let fee_only = watch();
            assert_eq!(prepare(fee_only), Preparation::FeesOnly);
            assert_eq!(prepare(ranked), Preparation::Skip);
            for weak in [0.0, -rate_a, f64::NAN] {
                ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().rate = weak;
                let latest = watch();
                assert_eq!(latest.priority(row.spread, threshold), None);
                assert!(!latest.probe && !latest.prepare && !latest.check_fees_only);
                assert_eq!(warm(), None);
                assert_eq!(prepare(ranked), Preparation::Skip);
                assert_eq!(prepare(fee_only), Preparation::Skip);
            }

            // A stale or missing rate leaves only the public schedule probe.
            ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().rate = rate_a;
            ctx.funding_rates.get_mut("binance:MOVRUSDT").unwrap().fetched_at = now - 31_000;
            let stale = watch();
            assert!(stale.probe && !stale.near && !stale.prepare);
            assert_eq!(prepare(ranked), Preparation::Skip);
            ctx.funding_rates.remove("kucoin:MOVRUSDT");
            let missing = watch();
            assert!(missing.probe && !missing.near && !missing.prepare);
            assert_eq!(prepare(ranked), Preparation::Skip);
        }
    }

    #[test]
    fn weaker_funding_keeps_eligible_ema_priority_and_preparation() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let p = settings::TradingSettings {
            min_entry_spread: 0.4, min_structural_deviation: 0.05,
            max_holding_time_ms: 600_000, ..profile()
        };
        let mut row = unstable_row();
        row.has_structural_spread = true;
        row.structural_min = 0.01;
        row.bid_a = 10.045;
        row.ask_a = 10.046;
        row.bid_b = 9.999;
        row.ask_b = 10.0;
        row.spread = 0.45;
        row.funding_a = 0.006;
        for (ex, rate) in [("kucoin", row.funding_a), ("binance", 0.0)] {
            ctx.funding_rates.insert(format!("{ex}:{}", row.pair), state::FundingInfo {
                rate, next_ts: now + 240_000, fetched_at: now - 1,
            });
        }
        let watch = || funding_watch(&row, std::slice::from_ref(&p), &ctx, 0.0005, now);
        let ranked = watch();
        assert!(ranked.prepare);
        ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().rate = 0.0001;
        let weak = watch();
        assert!(!weak.near && !weak.prepare && !weak.check_fees_only);
        assert_eq!(weak.priority(row.spread, p.min_entry_spread * DISCOVERY_PREWARM_RATIO), Some(1));
        for w in [ranked, weak] {
            assert_eq!(preparation_for_profile(&row, &p, w, &ctx, 0.0005, now), Preparation::Full);
        }
    }

    #[test]
    fn ema_preparation_prices_the_short_venue_in_each_direction() {
        let ctx = state::EngineContext::default();
        let mut row = unstable_row();
        row.has_structural_spread = true;
        row.structural_min = 0.01;
        let p = profile();
        let prepare = |row: &shared::SpreadRow| {
            preparation_for_profile(row, &p, FundingWatch::default(), &ctx, 0.0005, 1_000)
        };
        // 0.05% EMA + 0.18% prewarm deviation + 0.30% equal-notional floor.
        // The remaining 0.0006 percentage points cover only the cheaper short.
        row.spread = 0.5306;
        // The known price still fails full preparation. Unknown fees can
        // only qualify for the last, rate-only slot.
        assert_eq!(prepare(&row), Preparation::EmaFeesOnly);
        row.direction = "binance>kucoin".into();
        assert_eq!(prepare(&row), Preparation::Full);
    }

    #[test]
    fn ema_fee_lookup_only_when_an_unknown_leg_can_change_preparation() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let p = settings::TradingSettings {
            min_entry_spread: 1.0, min_structural_deviation: 0.35, ..profile()
        };
        let row = shared::SpreadRow {
            pair: "DOSUSDT".into(), direction: "binance>kucoin".into(),
            has_structural_spread: true, structural_spread: 1.003,
            structural_min: 0.01, structural_max: 2.0, spread: 1.38719, ..unstable_row()
        };
        let prepare = |r: &shared::SpreadRow| {
            preparation_for_profile(r, &p, FundingWatch::default(), &ctx, 0.0005, now)
        };
        assert_eq!(prepare(&row), Preparation::EmaFeesOnly);
        for rejected in [
            shared::SpreadRow { structural_verified: false, ..row.clone() },
            shared::SpreadRow { has_structural_spread: false, ..row.clone() },
            shared::SpreadRow { spread: 0.99, structural_spread: 0.65, ..row.clone() },
            shared::SpreadRow { spread: 5.01, ..row.clone() },
            // No room after the baseline, 40% deviation and 4x slippage.
            shared::SpreadRow { spread: 1.22, ..row.clone() },
        ] {
            assert_eq!(prepare(&rejected), Preparation::Skip);
        }
        let put = |venue: &str, rate, at| {
            let key = engine::utils::exchange_pair_key(venue, &row.pair);
            ctx.seed_fee_quote(key, rate, at);
        };
        // A known expensive leg alone rules out even a free peer.
        put("binance", 0.001, now);
        assert_eq!(prepare(&row), Preparation::Skip);
        put("binance", 0.0005, now);
        assert_eq!(prepare(&row), Preparation::EmaFeesOnly);
        put("kucoin", 0.0006, now);
        assert_eq!(prepare(&row), Preparation::Skip);
        put("kucoin", 0.0002, now - engine::utils::FEE_TTL_MS - 1);
        assert_eq!(prepare(&row), Preparation::EmaFeesOnly);
        put("kucoin", 0.0002, now);
        assert_eq!(prepare(&row), Preparation::Full);
    }

    #[test]
    fn ema_probe_rechecks_fees_when_the_selected_hold_outlives_the_cache() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let row = shared::SpreadRow {
            pair: "DOSUSDT".into(), direction: "binance>kucoin".into(),
            has_structural_spread: true, structural_spread: 1.003,
            structural_min: 0.01, structural_max: 2.0, spread: 1.38719, ..unstable_row()
        };
        let prepare = |holding| {
            let p = settings::TradingSettings {
                min_entry_spread: 1.0, min_structural_deviation: 0.35,
                max_holding_time_ms: holding, ..profile()
            };
            preparation_for_profile(&row, &p, FundingWatch::default(), &ctx, 0.0005, now)
        };
        let boundary = now - engine::utils::FEE_TTL_MS + 610_000;
        ctx.seed_fee_quote("binance:DOSUSDT".into(), 0.0005, now);
        ctx.seed_fee_quote("kucoin:DOSUSDT".into(), 0.0006, boundary);
        assert_eq!(prepare(600_000), Preparation::Skip);
        ctx.seed_fee_quote("kucoin:DOSUSDT".into(), 0.0006, boundary - 1);
        assert_eq!(prepare(600_000), Preparation::EmaFeesOnly);
        assert_eq!(prepare(300_000), Preparation::Skip);
        // Keep the hourly quote for other readers. One fresh expensive
        // venue can still veto a probe, even assuming a free peer.
        assert_eq!(engine::utils::cached_taker_fee("kucoin", &row.pair, &ctx, now), Some(0.0006));
        ctx.seed_fee_quote("binance:DOSUSDT".into(), 0.001, now);
        assert_eq!(prepare(600_000), Preparation::Skip);
        ctx.seed_fee_quote("binance:DOSUSDT".into(), 0.001, boundary - 1);
        assert_eq!(prepare(600_000), Preparation::EmaFeesOnly);
        ctx.seed_fee_quote("kucoin:DOSUSDT".into(), 0.0006, now);
        ctx.seed_fee_quote("binance:DOSUSDT".into(), 0.001, now);
        assert_eq!(prepare(600_000), Preparation::Skip);
    }

    #[test]
    fn depth_wait_log_is_bounded_and_keeps_distinct_routes() {
        let mut log = DepthWaitLog::default();
        assert!(log.admit("AAA", "a>b", 2, 1_000));
        assert!(log.admit("AAA", "a>b", 3, 1_000));
        assert!(log.admit("AAA", "b>a", 2, 1_000));
        assert!(!log.admit("AAA", "a>b", 2, 5_999));
        assert!(log.admit("AAA", "a>b", 2, 6_000));
        for i in 0..63 {
            assert!(log.admit(&i.to_string(), "a>b", 2, 6_000));
        }
        assert!(!log.admit("BBB", "a>b", 2, 6_000));
        assert!(log.admit("BBB", "a>b", 2, 11_000));
        assert!(log.admit("BBB", "a>b", 2, 10_000));
    }

    #[test]
    fn only_unambiguous_ema_preparation_can_wait_after_stale_requests() {
        use engine::managed::DepthPurpose::{Candidate, NearEntry};
        let classify = super::binance_candidate_depth_purpose;
        assert!(classify(1, 1.20, 1) == NearEntry);
        // A second profile can clear a 1% floor while the first warms for 1.5%.
        assert!(classify(1, 1.20, 2) == Candidate);
        for basis in [-0.5, 0.45, 0.5] {
            assert!(classify(1, basis, 1) == Candidate);
        }
        for priority in [0, 2, 3] {
            assert!(classify(priority, 1.20, 1) == Candidate);
        }
    }

    #[test]
    fn seventh_ema_with_full_budget_precedes_six_prewarm_checks_for_depth_and_private_work() {
        let ctx = state::EngineContext::default();
        let ts = settings::TechnicalSettings::default();
        let p = settings::TradingSettings {
            trade_volume: 6.0, min_entry_spread: 1.0, min_structural_deviation: 0.35,
            ..profile()
        };
        // All seven qualify for prewarm. The first six clear 1.4415% but
        // miss 1.6515%. Only the seventh clears its full 1.1913% floor.
        let rows: Vec<_> = (0..7).map(|i| shared::SpreadRow {
            pair: format!("P{i}USDT"),
            direction: "binance>kucoin".into(),
            bid_a: 0.008160, ask_a: 0.008161,
            bid_b: if i == 6 { 0.008267 } else { 0.008283 },
            ask_b: if i == 6 { 0.008268 } else { 0.008284 },
            has_structural_spread: true, structural_min: 0.01, structural_max: 1.6,
            structural_spread: if i == 6 { 0.54 } else { 1.0 },
            spread: if i == 6 { 1.2989 } else { 1.4949 },
            spread_sigma_pct: 0.5,
            ..unstable_row()
        }).collect();
        let mut queue: Vec<_> = rows.iter().map(|row| {
            assert_eq!(preparation_for_profile(
                row, &p, FundingWatch::default(), &ctx, ts.default_fee_rate, 1_000,
            ), Preparation::Full);
            (row, &p, 1)
        }).collect();
        let original = queue.clone();
        prioritize_candidate_preflight(&mut queue, &ctx, &ts);
        assert_eq!(queue[0].0.pair, "P6USDT");
        let count = |key: &str| ctx.scanner_status.get(key).map(|v| *v).unwrap_or(0);
        // Six prewarm-only candidates must not inflate full-budget counters.
        assert_eq!(count("candidate_full_l1_waiting_books_total"), 1);
        for (next, prior) in queue[1..].iter().zip(&original) {
            assert_eq!(next.0.pair, prior.0.pair);
        }

        let mut queue = original.clone();
        let strict = settings::TechnicalSettings { k_sigma: 1.0, ..ts.clone() };
        prioritize_candidate_preflight(&mut queue, &ctx, &strict);
        assert_eq!(queue[0].0.pair, "P0USDT");
        assert_eq!(count("candidate_full_l1_waiting_books_total"), 1);
        let now = engine::utils::now_ms();
        for ex in ["kucoin", "binance"] {
            ctx.l2_books.insert(format!("{ex}:P6USDT"), state::L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                bids: vec![(1.0, 100.0)],
                asks: vec![(1.01, 100.0)],
                updated_ms: now, received_ms: now,
                ..Default::default()
            });
        }
        let mut single = vec![original[6]];
        prioritize_candidate_preflight(&mut single, &ctx, &ts);
        assert_eq!(count("candidate_full_l1_waiting_pro_total"), 1);
        assert_eq!(count("candidate_full_l1_fresh_books_total"), 0);
        {
            let mut book = ctx.l2_books.get_mut("kucoin:P6USDT").unwrap();
            book.kucoin_pro = true;
            book.kucoin_pro_sequence = 1;
        }
        let mut single = vec![original[6]];
        prioritize_candidate_preflight(&mut single, &ctx, &ts);
        assert_eq!(count("candidate_full_l1_fresh_books_total"), 1);
        let mut queue = original;
        let funding = unstable_row();
        queue.insert(0, (&funding, &p, 2));
        prioritize_candidate_preflight(&mut queue, &ctx, &ts);
        assert_eq!(queue[0].0.pair, funding.pair);
        assert_eq!(queue[1].0.pair, "P6USDT");
    }

    #[test]
    fn twenty_fifth_ema_wins_a_slot_before_the_prewarm_limit() {
        let ctx = state::EngineContext::default();
        let ts = settings::TechnicalSettings::default();
        let profile = settings::TradingSettings {
            min_entry_spread: 1.0, min_structural_deviation: 0.35, ..profile()
        };
        let rows: Vec<_> = (0..25).map(|i| shared::SpreadRow {
            pair: format!("P{i}USDT"),
            has_structural_spread: true, structural_min: 0.01, structural_max: 1.6,
            spread: if i == 24 { 1.3 } else { 1.5 },
            structural_spread: if i == 24 { 0.54 } else { 1.0 },
            ..unstable_row()
        }).collect();
        let mut queue: Vec<_> = rows.iter().map(|row| {
            assert_eq!(preparation_for_profile(
                row, &profile, FundingWatch::default(), &ctx, ts.default_fee_rate, 1_000,
            ), Preparation::Full);
            (row, &profile, 1)
        }).collect();
        prioritize_candidate_preflight(&mut queue, &ctx, &ts);
        assert_eq!(queue.len(), 24);
        assert_eq!(queue[0].0.pair, "P24USDT");
        assert_eq!(queue[23].0.pair, "P22USDT");
        assert!(!queue.iter().any(|(row, _, _)| row.pair == "P23USDT"));
        assert_eq!(*ctx.scanner_status.get("candidate_preflight_overflow_total").unwrap(), 1);
    }

    #[test]
    fn fee_probe_cannot_start_private_preflight_on_raw_spread_alone() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let mut row = unstable_row();
        row.spread = 0.45;
        row.funding_a = 0.002;
        let p = settings::TradingSettings {
            min_entry_spread: 1.0, min_structural_deviation: 0.35,
            max_holding_time_ms: 600_000, ..profile()
        };
        for (ex, rate) in [("kucoin", 0.002), ("binance", 0.0)] {
            ctx.funding_rates.insert(format!("{ex}:{}", row.pair), state::FundingInfo {
                rate, next_ts: now + 240_000, fetched_at: now - 1,
            });
        }
        let action = |r: &shared::SpreadRow| {
            let watch = funding_watch(r, std::slice::from_ref(&p), &ctx, 0.0005, now);
            preparation_for_profile(r, &p, watch, &ctx, 0.0005, now)
        };
        assert_eq!(action(&row), Preparation::FeesOnly);
        row.has_structural_spread = true;
        row.structural_min = 0.01;
        assert_eq!(action(&row), Preparation::FeesOnly);
        row.spread = 0.5;
        assert_eq!(action(&row), Preparation::Full);
        row.spread = -0.5;
        assert_eq!(action(&row), Preparation::FeesOnly);
    }

    #[test]
    fn cooldown_frees_the_scanner_prefix_without_reordering_or_double_counting() {
        let ctx = state::EngineContext::default();
        let route = |name: &str| shared::SpreadRow { pair: name.into(), ..unstable_row() };
        let (both, cooling, next, tail) = (route("A"), route("B"), route("C"), route("D"));
        let deadlines = LossDeadlines::from([(both.pair.clone(), 2_500)]);
        ctx.pair_cooldown.insert(both.pair.clone(), 3_000);
        ctx.pair_cooldown.insert(cooling.pair.clone(), 2_000);
        let watch = FundingWatch::default();
        let observed = vec![
            (&both, watch, 2), (&cooling, watch, 2), (&next, watch, 1), (&tail, watch, 0),
        ];
        let select = |now, expected_counts| {
            let mut ranked = observed.clone();
            assert_eq!(filter_entry_routes(&mut ranked, &ctx, &deadlines, now), expected_counts);
            ranked.into_iter().map(|(row, _, _)| row.pair.as_str()).collect::<Vec<_>>()
        };
        // A scanner limited to one row can still examine C on this tick.
        assert_eq!(select(1_999, (1, 1)), ["C", "D"]);
        assert_eq!(select(2_000, (1, 0)), ["B", "C", "D"]);
        assert_eq!(select(2_500, (0, 1)), ["B", "C", "D"]);
        assert_eq!(select(3_000, (0, 0)), ["A", "B", "C", "D"]);
        assert_eq!(observed.len(), 4);
    }

    #[test]
    fn cooldown_evicts_a_public_lease_but_keeps_mandatory_books() {
        let ctx = state::EngineContext::default();
        let held = unstable_row();
        let next = shared::SpreadRow { pair: "NEXTUSDT".into(), ..unstable_row() };
        let deadlines = LossDeadlines::new();
        assert!(retain_public_warm_route(&ctx, &held, 1_000));
        ctx.pair_cooldown.insert(held.pair.clone(), 2_000);
        let mut wanted = std::collections::HashSet::new();
        // A cooling pair may still be in a ranking computed before the close.
        refresh_public_warm_routes(
            &ctx, &deadlines, &mut wanted, &[profile()], &[], &[(&held, 2.0, WarmPriority::Ordinary), (&next, 1.0, WarmPriority::Ordinary)], &[], 1_999,
        );
        assert_eq!(ctx.public_l2_warm_rows.len(), 1);
        assert!(wanted.contains("binance:NEXTUSDT") && wanted.contains("kucoin:NEXTUSDT"));
        assert!(!wanted.contains("binance:MOVRUSDT") && !wanted.contains("kucoin:MOVRUSDT"));

        let mut mandatory = std::collections::HashSet::from([
            "binance:MOVRUSDT".to_string(), "kucoin:MOVRUSDT".to_string(),
        ]);
        refresh_public_warm_routes(&ctx, &deadlines, &mut mandatory, &[profile()], &[], &[], &[], 1_999);
        assert!(mandatory.contains("binance:MOVRUSDT") && mandatory.contains("kucoin:MOVRUSDT"));
        let mut released = std::collections::HashSet::new();
        refresh_public_warm_routes(
            &ctx, &deadlines, &mut released, &[profile()], &[], &[(&held, 2.0, WarmPriority::Ordinary)], &[], 2_000,
        );
        assert!(released.contains("binance:MOVRUSDT") && released.contains("kucoin:MOVRUSDT"));
    }

    #[test]
    fn a_quarantine_frees_public_capacity_without_removing_owned_books() {
        let ctx = state::EngineContext::default();
        let held = unstable_row();
        let mut next = held.clone();
        next.pair = "NEXTUSDT".into();
        assert!(retain_public_warm_route(&ctx, &held, 1000));
        let deadlines = LossDeadlines::from([(held.pair.clone(), 2000)]);
        assert!(pair_quarantined(&deadlines, &held.pair, 1999));
        assert!(!pair_quarantined(&deadlines, &held.pair, 2000));
        assert!(!pair_quarantined(&deadlines, &next.pair, 1999));
        let mut wanted = std::collections::HashSet::new();
        refresh_public_warm_routes(&ctx, &deadlines, &mut wanted, &[profile()], &[], &[(&next, 1.0, WarmPriority::Ordinary)], &[], 1999);
        assert!(wanted.contains("binance:NEXTUSDT"));
        assert!(!wanted.contains("binance:MOVRUSDT"));
        // Already-owned books are supplied separately by the supervisor.
        wanted.insert("binance:MOVRUSDT".into());
        wanted.insert("kucoin:MOVRUSDT".into());
        refresh_public_warm_routes(&ctx, &deadlines, &mut wanted, &[profile()], &[], &[], &[], 1999);
        assert!(wanted.contains("binance:MOVRUSDT") && wanted.contains("kucoin:MOVRUSDT"));
    }

    #[test]
    fn owned_refresh_rotates_expired_open_books_with_matching_units_only() {
        let ctx = state::EngineContext::default();
        let open = |key: &str| {
            ctx.tick_sizes.insert(key.into(), 0.0001);
            ctx.multipliers.insert(key.into(), 10.0);
            ctx.specifications.insert(key.into(), engine::specification::Specification {
                fetched_ms: 1_000, quantity_step: 10.0, price_tick: 0.0001,
                min_quantity: 10.0, max_quantity: 1_000_000.0, min_notional: 0.0,
            });
            state::OwnedBook { key: key.into(), open_grid: Some((10.0, 0.0001)) }
        };
        let mut owned = [
            open("binance:A"), open("kucoin:B"), open("kucoin:C"),
            open("kucoin:D"), open("kucoin:E"), open("kucoin:F"),
        ];
        owned[1].open_grid = None; // Opening or closing: mandatory stream only.
        owned[2].open_grid = Some((1.0, 0.0001));
        owned[3].open_grid = Some((10.0, 0.001));
        let mut cursor = 0;
        let mut next = |legs: &[state::OwnedBook], now, busy: &str| {
            let mut chosen = None;
            let reserved = refresh_owned_book(legs, "kucoin", &mut cursor, &ctx, now, |pair, step| {
                assert_eq!(step, 10.0);
                if pair == busy { return false; }
                assert!(chosen.replace(pair.to_string()).is_none());
                true
            });
            assert_eq!(reserved, chosen.is_some());
            chosen
        };
        assert_eq!(next(&owned, 10_000, "").as_deref(), Some("E"));
        assert_eq!(next(&owned, 10_001, "").as_deref(), Some("F"));
        assert_eq!(next(&owned, 10_002, "E").as_deref(), Some("F"));
        ctx.l2_books.insert("kucoin:E".into(), state::L2Snapshot {
            updated_ms: 9_750, received_ms: 9_820, kucoin_pro: true, ..Default::default()
        });
        assert_eq!(next(&owned[..5], 10_500, ""), None);
        assert_eq!(next(&owned[..5], 10_501, "").as_deref(), Some("E"));
        assert_eq!(next(&[], 10_501, ""), None);
        assert_eq!(next(&owned, 601_001, ""), None);
    }

    #[test]
    fn public_warm_tail_leaves_capacity_for_owned_and_diagnostic_books() {
        let ctx = state::EngineContext::default();
        let now = 1_000;
        let mut wanted = std::collections::HashSet::new();
        assert_eq!(public_warm_slots(&ctx, &wanted, now), 16);
        for n in 0..25 {
            wanted.insert(format!("binance:{n}"));
            wanted.insert(format!("kucoin:{n}"));
        }
        assert_eq!(public_warm_slots(&ctx, &wanted, now), 13);
        wanted.extend((25..41).map(|n| format!("binance:{n}")));
        assert_eq!(public_warm_slots(&ctx, &wanted, now), 0);
    }

    #[test]
    fn retained_diagnostics_do_not_consume_a_second_public_slot_under_pressure() {
        let ctx = state::EngineContext::default();
        let mut wanted = std::collections::HashSet::new();
        for n in 0..24 {
            for venue in ["binance", "kucoin"] {
                wanted.insert(format!("{venue}:P{n}"));
            }
        }
        let add = |pair: &str, expires_ms| {
            assert!(retain_diagnostic(&ctx, pair.to_string(), state::DiagnosticL2Nomination {
                row: shared::SpreadRow { pair: pair.into(), ..unstable_row() },
                capture_reason: "unstable_l1_nomination",
                nominated_ms: 900,
                expires_ms,
            }));
        };
        assert_eq!(public_warm_slots(&ctx, &wanted, 1_000), 14);
        add("P22", 1_500);
        assert_eq!(public_warm_slots(&ctx, &wanted, 1_000), 15);
        add("P23", 2_000);
        assert_eq!(public_warm_slots(&ctx, &wanted, 1_000), 16);
        // Missing the other leg cannot release a slot. Nor can an expired
        // nomination still in the map between two shadow sampling passes.
        wanted.remove("kucoin:P22");
        assert_eq!(public_warm_slots(&ctx, &wanted, 1_000), 15);
        wanted.insert("kucoin:P22".to_string());
        assert_eq!(public_warm_slots(&ctx, &wanted, 1_500), 15);
        assert_eq!(public_warm_slots(&ctx, &wanted, 2_000), 14);

        let rows: Vec<_> = (0..16).map(|i| shared::SpreadRow {
            pair: format!("W{i}"), ..unstable_row()
        }).collect();
        let ranked: Vec<_> = rows.iter().map(|row| (row, 1.0, WarmPriority::Ordinary)).collect();
        let base = wanted.clone();
        for (now, slots) in [(1_000, 16), (1_500, 15), (2_000, 14)] {
            let mut selected = base.clone();
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut selected, &[profile()], &[], &ranked, &[], now,
            );
            assert!(base.is_subset(&selected));
            assert_eq!(selected.len(), base.len() + 2 * slots);
            assert_eq!(ctx.public_l2_warm_rows.len(), slots);
        }
    }

    #[test]
    fn refresh_wanted_keeps_owned_and_drops_expired_pairs() {
        let ctx = state::EngineContext::default();
        ctx.l2_wanted.insert("owned".into());
        ctx.l2_wanted.insert("old".into());
        publish_wanted(&ctx, ["owned".into(), "new".into()].into_iter().collect());
        assert!(ctx.l2_wanted.contains("owned"));
        assert!(ctx.l2_wanted.contains("new"));
        assert!(!ctx.l2_wanted.contains("old"));
    }

    #[test]
    fn diagnostic_lane_accepts_only_full_economic_unstable_routes() {
        let profile = profile();
        let row = unstable_row();
        assert!(diagnostic_l2_profile_matches(&row, &profile, 0.28));

        let mut below_full_budget = row.clone();
        below_full_budget.spread = 0.779;
        assert!(!diagnostic_l2_profile_matches(
            &below_full_budget,
            &profile,
            0.28,
        ));
    }

    #[test]
    fn diagnostic_lane_never_duplicates_stable_or_ineligible_routes() {
        let profile = profile();
        let mut row = unstable_row();
        row.has_structural_spread = true;
        assert!(!diagnostic_l2_profile_matches(&row, &profile, 0.28));

        row.has_structural_spread = false;
        row.structural_verified = false;
        assert!(!diagnostic_l2_profile_matches(&row, &profile, 0.28));

        row.structural_verified = true;
        let mut disabled = profile.clone();
        disabled.disabled_exchanges.push("binance".to_string());
        assert!(!diagnostic_l2_profile_matches(&row, &disabled, 0.28));
    }

    #[test]
    fn low_volume_diagnostic_lane_is_bounded_and_never_matches_live_volume() {
        let profile = profile();
        let mut row = unstable_row();
        row.has_structural_spread = true;
        row.vol_a = 430_000.0;
        row.vol_b = 3_000_000.0;
        assert!(low_volume_diagnostic_l2_profile_matches(
            &row, &profile, 0.28,
        ));

        row.vol_a = 500_000.0;
        assert!(!low_volume_diagnostic_l2_profile_matches(
            &row, &profile, 0.28,
        ));

        row.vol_a = 374_999.0;
        assert!(!low_volume_diagnostic_l2_profile_matches(
            &row, &profile, 0.28,
        ));

        row.vol_a = 430_000.0;
        row.has_structural_spread = false;
        assert!(!low_volume_diagnostic_l2_profile_matches(
            &row, &profile, 0.28,
        ));

        row.has_structural_spread = true;
        row.vol_b = f64::NAN;
        assert!(!low_volume_diagnostic_l2_profile_matches(
            &row, &profile, 0.28,
        ));
    }

    #[test]
    fn l1_lot_filter_rejects_routes_outside_the_profile_notional_tolerance() {
        let mut profile = profile();
        profile.trade_volume = 6.0;
        let mut row = unstable_row();
        row.exchange_a = "binance".into();
        row.exchange_b = "kucoin".into();
        row.direction = "kucoin>binance".into();
        row.bid_a = 0.3873;
        row.ask_a = 0.3874;
        row.bid_b = 0.39061;
        row.ask_b = 0.39086;

        assert!(l1_profile_lot(&row, &profile, 1.0, 10.0, 15.0).is_none());
        assert!(l1_profile_lot(&row, &profile, 1.0, 1.0, 15.0).is_some());
    }

    #[test]
    fn prewarm_needs_both_current_grids_and_an_attainable_profile_notional() {
        let ctx = state::EngineContext::default();
        let ts = settings::TechnicalSettings::default();
        let row = unstable_row();
        let profile = settings::TradingSettings { trade_volume: 6.0, ..profile() };
        let now = 1_000_000;
        let a = "kucoin:MOVRUSDT";
        let b = "binance:MOVRUSDT";
        let install = |key: &str| {
            ctx.specifications.insert(key.into(), engine::specification::Specification {
                fetched_ms: now, quantity_step: 0.1, price_tick: 0.01,
                min_quantity: 0.1, max_quantity: 100.0, min_notional: 0.0,
            });
            ctx.multipliers.insert(key.into(), 0.1);
            ctx.tick_sizes.insert(key.into(), 0.01);
        };
        let eligible = |at| prewarm_grids(&row, &ctx, at)
            .is_some_and(|grids| prewarm_lot_is_compatible(&row, &profile, &grids, &ts, at));
        install(a);
        assert!(!eligible(now));
        install(b);
        assert!(eligible(now));
        assert!(!eligible(now + 600_001));
        ctx.tick_sizes.insert(b.into(), 0.1);
        assert!(!eligible(now));
        install(b);
        // The fixed lot is 0.6. Binance L1 is only $5.94, but a higher
        // realized notional is possible and the upper bound is inclusive.
        ctx.specifications.get_mut(b).unwrap().min_notional = 6.90;
        assert!(eligible(now));
        ctx.specifications.get_mut(b).unwrap().min_notional = 100.0;
        assert!(!eligible(now));
        install(b);
        ctx.specifications.get_mut(a).unwrap().min_quantity = 0.7;
        assert!(!eligible(now));
        install(a);
        ctx.specifications.get_mut(b).unwrap().max_quantity = 0.5;
        assert!(!eligible(now));

        install(b);
        assert!(retain_public_warm_route(&ctx, &row, now));
        let profiles = std::slice::from_ref(&profile);
        prune_invalid_public_grids(&ctx, profiles, &ts, now);
        assert_eq!(ctx.public_l2_warm_rows.len(), 1);
        ctx.specifications.remove(a);
        prune_invalid_public_grids(&ctx, profiles, &ts, now);
        assert!(ctx.public_l2_warm_rows.is_empty());
    }

    #[test]
    fn public_warm_uses_net_funding_before_entry_even_with_negative_basis() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let p = settings::TradingSettings {
            max_holding_time_ms: 600_000, hard_stop_percent: 0.4,
            slippage_percent: 0.05, ..profile()
        };
        let mut row = unstable_row();
        row.ask_a = 10.001;
        row.bid_b = 10.019;
        row.ask_b = 10.02;
        row.spread = (row.bid_a / row.ask_b - 1.0) * 100.0;
        row.funding_a = 0.006;
        let score = |r: &shared::SpreadRow| {
            let funding = public_funding_warm_score(r, &p, &ctx, now, 0.0006, 0.0005);
            public_l2_warm_score(r, &p, 0.30, funding)
        };
        assert_eq!(score(&row), None);
        for (ex, rate) in [("kucoin", row.funding_a), ("binance", 0.0)] {
            ctx.funding_rates.insert(format!("{ex}:{}", row.pair), state::FundingInfo {
                rate, next_ts: now + 350_000, fetched_at: now - 1,
            });
        }
        assert!(score(&row).unwrap() > 0.0);
        let watch = funding_watch(&row, std::slice::from_ref(&p), &ctx, 0.0005, now);
        assert!(!watch.near && !watch.prepare);
        assert_eq!(preparation_for_profile(&row, &p, watch, &ctx, 0.0005, now), Preparation::Skip);
        ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().rate = 0.002;
        assert_eq!(score(&row), None, "fresh rate cannot cover the round trip");
        ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().rate = 0.006;
        ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().next_ts += 70_000;
        assert_eq!(score(&row), None);
        ctx.funding_rates.get_mut("kucoin:MOVRUSDT").unwrap().next_ts -= 70_000;
        row.spread = -0.501;
        assert_eq!(score(&row), None);
        row.spread = -0.2;
        row.direction = "binance>kucoin".into();
        assert_eq!(score(&row), None);
        row.direction = "kucoin>binance".into();
        row.vol_a = 499_999.0;
        assert_eq!(score(&row), None);
    }

    #[test]
    fn public_warm_replaces_one_weaker_lease_without_rotating_on_noise() {
        let ctx = state::EngineContext::default();
        let mut base = std::collections::HashSet::new();
        for i in 0..36 {
            base.insert(format!("binance:OWNED{i}"));
            base.insert(format!("kucoin:OWNED{i}"));
        }
        assert_eq!(public_warm_slots(&ctx, &base, 1_000), 2);
        let route = |name: &str| shared::SpreadRow { pair: name.into(), ..unstable_row() };
        let (first, second, better, best) = (route("A"), route("B"), route("C"), route("D"));
        let select = |now, rows: &[WarmRoute<'_>]| {
            let mut wanted = base.clone();
            refresh_public_warm_routes(&ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], rows, &[], now);
            assert!(base.is_subset(&wanted));
            assert_eq!(wanted.len(), base.len() + 4);
            wanted
        };
        select(1_000, &[(&first, 0.2, WarmPriority::Ordinary), (&second, 0.1, WarmPriority::Ordinary)]);
        let noise = [(&first, 0.2, WarmPriority::Ordinary), (&better, 0.11, WarmPriority::Ordinary), (&second, 0.1, WarmPriority::Ordinary)];
        assert!(select(11_000, &noise).contains("kucoin:B"));
        let strong = [(&best, 0.5, WarmPriority::Ordinary), (&better, 0.4, WarmPriority::Ordinary), (&first, 0.2, WarmPriority::Ordinary), (&second, 0.1, WarmPriority::Ordinary)];
        let next = select(11_001, &strong);
        assert!(next.contains("kucoin:D") && next.contains("binance:A"));
        assert!(!select(11_002, &strong).contains("binance:C"));
        assert!(select(21_001, &strong).contains("binance:C"));
        // A live request for D takes ownership. Its old public lease must
        // not displace C when the remaining budget shrinks to one slot.
        let mut wanted = base.clone();
        wanted.extend(["binance:D".to_string(), "kucoin:D".to_string()]);
        refresh_public_warm_routes(&ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &strong[1..], &[], 21_002);
        assert_eq!(ctx.public_l2_warm_rows.len(), 2);
        assert_eq!(wanted.len(), base.len() + 4);
        assert!(wanted.contains("binance:D") && wanted.contains("kucoin:C"));
        assert!(base.is_subset(&wanted));
    }

    #[test]
    fn public_lease_survives_mandatory_handoff_without_moving_its_deadline() {
        let ctx = state::EngineContext::default();
        let rows: Vec<_> = (0..=PUBLIC_L2_WARM_PAIR_LIMIT).map(|i| shared::SpreadRow {
            pair: format!("P{i}USDT"), ..unstable_row()
        }).collect();
        let ranked: Vec<_> = rows.iter().enumerate()
            .map(|(i, row)| (row, -(i as f64), WarmPriority::Ordinary)).collect();
        let select = |now, mandatory| {
            let mut wanted = std::collections::HashSet::new();
            if mandatory {
                wanted.extend(["binance:P0USDT".to_string(), "kucoin:P0USDT".to_string()]);
            }
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[],
                if mandatory { &ranked[1..] } else { &ranked }, &[], now,
            );
            wanted
        };
        let before = select(1_000, false);
        assert_eq!(before.len(), 2 * PUBLIC_L2_WARM_PAIR_LIMIT);
        assert_eq!(select(12_000, true), before);
        assert_eq!(select(12_100, false), before);
        let key = "kucoin:binance:P0USDT";
        assert_eq!(ctx.public_l2_warm_rows.get(key).unwrap().expires_ms, 61_000);
        let expired = select(61_000, true);
        assert!(expired.contains("kucoin:P0USDT") && !ctx.public_l2_warm_rows.contains_key(key));
        assert!(expired.contains("kucoin:P16USDT"));
    }

    #[test]
    fn public_crossing_priority_uses_both_venues_and_keeps_unknown_history() {
        use WarmPriority::*;
        let mut row = unstable_row();
        row.structural_verified = false;
        for _ in 0..2 {
            assert_eq!(public_crossing_priority(&row, Ordinary, 123, |key, now| {
                assert_eq!(key, "MOVRUSDT|binance|kucoin");
                assert_eq!(now, 123);
                Some(123)
            }), Crossed);
            assert_eq!(public_crossing_priority(&row, Ordinary, 124, |_, _| None), Ordinary);
            std::mem::swap(&mut row.exchange_a, &mut row.exchange_b);
        }
        for tier in [Funding, TickCost] {
            assert_eq!(public_crossing_priority(&row, tier, 123, |_, _| unreachable!()), tier);
        }
        row.structural_verified = true;
        let edge = 123 + PUBLIC_L2_WARM_RETENTION_MS;
        assert_eq!(public_crossing_priority(&row, Ordinary, 123, |_, _| Some(edge)), Crossed);
        assert_eq!(public_crossing_priority(&row, Ordinary, 123, |_, _| Some(edge - 1)), ExpiringCrossing);
        assert_eq!(public_crossing_priority(&row, Ordinary, 123, |_, _| Some(123)), ExpiringCrossing);
        row.has_structural_spread = true;
        assert_eq!(public_crossing_priority(&row, Ordinary, 123, |_, _| unreachable!()), Ordinary);
    }

    #[test]
    fn expiring_crossing_can_replace_a_higher_margin_fallback_but_cannot_claim_the_spare() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let next = unstable_row();
        let fallback: Vec<_> = (0..16).map(|i| shared::SpreadRow {
            pair: format!("F{i}USDT"), ..unstable_row()
        }).collect();
        let select = |now, priority| {
            let mut rows: Vec<_> = fallback.iter().map(|r| (r, 1.0, Crossed)).collect();
            rows.push((&next, -0.8, priority));
            rank_public_warm_routes(&mut rows);
            let mut wanted = std::collections::HashSet::new();
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &rows, &[], now,
            );
            wanted
        };
        assert!(Crossed < ExpiringCrossing && ExpiringCrossing < WidthWatch);
        let first = select(1_000, Crossed);
        assert_eq!(first.len(), 30);
        assert!(!first.contains("binance:MOVRUSDT"));
        assert_eq!(select(10_999, ExpiringCrossing), first);
        let rotated = select(11_000, ExpiringCrossing);
        assert_eq!(rotated.len(), 30);
        assert!(rotated.contains("binance:MOVRUSDT") && rotated.contains("kucoin:MOVRUSDT"));
        assert_eq!(select(11_001, ExpiringCrossing), rotated);
        assert_eq!(*ctx.scanner_status.get("public_l2_expiring_crossing_nominations_total").unwrap(), 1);
        assert!(!ctx.scanner_status.contains_key("public_l2_reserve_fills_total"));
    }

    #[test]
    fn missing_public_leases_release_both_vetoed_routes_first() {
        let mut held: Vec<_> = ["ZEREBRO", "GRAM", "TRUST", "ALLO"]
            .into_iter()
            .map(|key| (usize::MAX, key.to_string()))
            .collect();
        held.push((3, "LIVE".into()));
        let mut checked = std::collections::HashSet::new();
        assert!(!rank_held_public_warm_routes(&mut held, |key| {
            assert_ne!(key, "LIVE");
            assert!(checked.insert(key.to_owned()));
            matches!(key, "GRAM" | "ALLO")
        }));
        assert_eq!(checked.len(), 4);
        // Removal starts at the end. Equal vetoes retain the usual key order.
        assert_eq!(
            held.iter().map(|(_, key)| key.as_str()).collect::<Vec<_>>(),
            ["LIVE", "TRUST", "ZEREBRO", "ALLO", "GRAM"]
        );
    }

    #[test]
    fn held_public_leases_preserve_live_ranks_and_single_missing_route() {
        let mut held = [(usize::MAX, "A".into()), (5, "B".into()), (2, "Z".into())];
        assert!(rank_held_public_warm_routes(&mut held, |key| {
            assert_eq!(key, "A");
            false
        }));
        assert!(!rank_held_public_warm_routes(&mut held, |_| true));
        assert!(!rank_held_public_warm_routes(&mut held[..2], |_| unreachable!()));
        assert_eq!(held.map(|(rank, _)| rank), [2, 5, usize::MAX]);
        let mut tied = [(usize::MAX, "Z".into()), (usize::MAX, "A".into())];
        assert!(rank_held_public_warm_routes(&mut tied, |_| false));
        assert_eq!(tied.last().unwrap().1, "Z");
    }

    #[test]
    fn temporary_l1_gap_preserves_unblocked_depth_only_against_fallbacks() {
        use WarmPriority::*;
        let held = shared::SpreadRow { pair: "GAPTESTUSDT".into(), ..unstable_row() };
        let other = shared::SpreadRow { pair: "FALLBACKTESTUSDT".into(), ..unstable_row() };
        let stable = shared::SpreadRow { has_structural_spread: true, ..other.clone() };
        let thin = shared::SpreadRow { vol_a: 0.0, ..held.clone() };
        for (next, priority, visible, replace) in [
            (&other, Crossed, false, false), (&other, TickCost, false, false),
            (&other, WidthWatch, false, false),
            (&other, Ordinary, false, true), (&other, Funding, false, true),
            (&stable, TickCost, false, true), (&other, Crossed, true, true),
        ] {
            let quotes = if visible { std::slice::from_ref(&thin) } else { &[] };
            let ctx = state::EngineContext::default();
            let select = |now, rows: &[WarmRoute<'_>]| {
                let mut wanted = (0..37).map(|i| format!("binance:OWNED{i}")).collect();
                refresh_public_warm_routes(
                    &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], quotes, rows, &[], now,
                );
                assert_eq!(wanted.len(), 39);
                wanted
            };
            let first = select(1_000, &[(&held, 0.1, Ordinary)]);
            let challenger = [(next, 1.0, priority)];
            assert_eq!(select(10_999, &challenger), first);
            let after_gap = select(11_000, &challenger);
            assert_eq!(after_gap.contains("kucoin:FALLBACKTESTUSDT"), replace);
            assert_eq!(after_gap.contains("binance:GAPTESTUSDT"), !replace);
            assert_eq!(ctx.scanner_status.contains_key("public_l2_gap_preserved_total"), !replace);
            // No extension of the original lease when the gap persists.
            assert!(select(61_000, &challenger).contains("kucoin:FALLBACKTESTUSDT"));
        }
    }

    #[test]
    fn short_spread_burst_can_fill_a_vacancy_between_ordinary_rotations() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let fallback: Vec<_> = (0..16).map(|i| shared::SpreadRow {
            pair: format!("F{i}USDT"), ..unstable_row()
        }).collect();
        let ready = |name: &str, spread| shared::SpreadRow {
            pair: name.into(), spread, has_structural_spread: true, ..unstable_row()
        };
        let re = ready("REUSDT", 0.334);
        let ctr = ready("CTRUSDT", 1.22);
        let next = ready("NEXTUSDT", 1.4);
        let select = |now, leads: &[WarmRoute<'_>], in_range: &[&shared::SpreadRow]| {
            let mut rows = leads.to_vec();
            rows.extend(fallback.iter().map(|r| (r, 1.0, Crossed)));
            rank_public_warm_routes(&mut rows);
            let mut wanted = std::collections::HashSet::new();
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &rows, in_range, now,
            );
            wanted
        };
        let first = select(1_000, &[], &[]);
        assert_eq!(first.len(), 30);
        let low = (&re, -0.85, Ordinary);
        assert_eq!(select(10_999, &[low], &[]), first);
        let rotated = select(11_000, &[low], &[]);
        assert_eq!(rotated.len(), 30);
        assert!(rotated.contains("binance:REUSDT"));
        let spike = (&ctr, -0.8, Ordinary);
        // Unverified, tick-cost or out-of-range observations cannot claim the spare.
        assert_eq!(select(15_000, &[spike, low], &[]), rotated);
        assert_eq!(select(15_001, &[(&ctr, 0.2, TickCost), low], &[&ctr]), rotated);
        ctx.pair_cooldown.insert(ctr.pair.clone(), 15_300);
        assert_eq!(select(15_299, &[spike, low], &[&ctr]), rotated);
        // An existing leader may itself have moved into range. Do not
        // count a repeated nomination or block the next eligible route.
        assert_eq!(select(15_299, &[low], &[&re]), rotated);
        assert!(!ctx.scanner_status.contains_key("public_l2_reserve_fills_total"));
        let filled = select(15_300, &[(&re, -0.5, Ordinary), spike], &[&re, &ctr]);
        assert_eq!(filled.len(), 32);
        assert!(rotated.is_subset(&filled) && filled.contains("kucoin:CTRUSDT"));
        // Expiration of the burst does not evict its lease. Filling a vacancy
        // still starts the normal hold before any further replacement.
        assert_eq!(select(15_301, &[low], &[]), filled);
        let leads = [(&next, 0.8, Ordinary), spike, low];
        assert_eq!(select(25_299, &leads, &[&next, &ctr]), filled);
        assert!(select(25_300, &leads, &[&next, &ctr]).contains("kucoin:NEXTUSDT"));
        assert_eq!(*ctx.scanner_status.get("public_l2_reserve_fills_total").unwrap(), 1);
    }

    fn public_spread_burst() -> shared::SpreadRow {
        let mut row = shared::SpreadRow {
            pair: "SPIKEUSDT".into(), has_structural_spread: true, structural_spread: 0.8,
            structural_min: 0.01, structural_max: 1.6, ..unstable_row()
        };
        row.spread = (row.bid_a - row.ask_b) / row.ask_b * 100.0;
        assert!(stable_warm_route(&row));
        assert!((profile().min_entry_spread..=profile().max_entry_spread).contains(&row.spread));
        row
    }

    #[test]
    fn opposite_funding_and_price_rows_share_one_public_slot_before_a_burst() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let p = settings::TradingSettings {
            trade_volume: 6.0, min_entry_spread: 1.0, min_structural_deviation: 0.35,
            max_holding_time_ms: 600_000, hard_stop_percent: 0.4,
            slippage_percent: 0.05, ..profile()
        };
        // Just before the private preparation window, the public funding
        // lead and the positive spread use the same two books.
        let mut funding = unstable_row();
        funding.ask_a = 10.001;
        funding.bid_b = 10.019;
        funding.ask_b = 10.02;
        funding.spread = (funding.bid_a / funding.ask_b - 1.0) * 100.0;
        funding.funding_a = 0.006;
        for (ex, rate) in [("kucoin", funding.funding_a), ("binance", 0.0)] {
            ctx.funding_rates.insert(format!("{ex}:{}", funding.pair), state::FundingInfo {
                rate, next_ts: now + 350_000, fetched_at: now - 1,
            });
        }
        let mut price = funding.clone();
        price.direction = "binance>kucoin".into();
        price.spread = (price.bid_b / price.ask_a - 1.0) * 100.0;
        let profiles = std::slice::from_ref(&p);
        for row in [&price, &funding] {
            assert!(l1_profile_lot(row, &p, 0.1, 0.1, 15.0).is_some());
            let watch = funding_watch(row, profiles, &ctx, 0.0005, now);
            assert_eq!(preparation_for_profile(row, &p, watch, &ctx, 0.0005, now), Preparation::Skip);
        }
        let lead = public_funding_warm_score(&funding, &p, &ctx, now, 0.0006, 0.0005).unwrap();
        assert!(public_funding_warm_score(&price, &p, &ctx, now, 0.0006, 0.0005).is_none());
        assert_eq!(ema_warm_priority(&p, false, 0.6, 15.0, [0.001; 2], [0.0006, 0.0005]), Ordinary);
        let score = public_l2_warm_score(&price, &p, 0.30, None).unwrap();
        let others: Vec<_> = (0..14).map(|i| shared::SpreadRow {
            pair: format!("P{i}USDT"), ..unstable_row()
        }).collect();
        let fallback = shared::SpreadRow { pair: "FALLBACKUSDT".into(), ..unstable_row() };
        let spike = public_spread_burst();
        let mut rows: Vec<_> = others.iter().map(|row| (row, score, Ordinary)).collect();
        rows.extend([(&funding, lead, Funding), (&price, score, Ordinary), (&fallback, 0.1, Crossed)]);
        let select = |at, rows: &mut Vec<WarmRoute<'_>>, in_range: &[&shared::SpreadRow]| {
            rank_public_warm_routes(rows);
            let mut wanted = std::collections::HashSet::new();
            refresh_public_warm_routes(&ctx, &LossDeadlines::new(), &mut wanted, profiles,
                                       &[], rows, in_range, at);
            wanted
        };
        let initial = select(now, &mut rows, &[]);
        assert_eq!(initial.len(), 30);
        assert!(initial.contains("kucoin:MOVRUSDT") && !initial.contains("binance:FALLBACKUSDT"));
        rows.push((&spike, -0.5, Ordinary));
        let filled = select(now + 1, &mut rows, &[&spike]);
        assert_eq!(filled.len(), 32);
        assert!(initial.is_subset(&filled) && filled.contains("binance:SPIKEUSDT"));
    }

    #[test]
    fn public_reserve_survives_a_brief_mandatory_handoff() {
        use WarmPriority::*;
        let rows: Vec<_> = (0..16).map(|i| shared::SpreadRow {
            pair: format!("F{i:02}USDT"), ..unstable_row()
        }).collect();
        let spike = public_spread_burst();
        for during_handoff in [false, true] {
            let ctx = state::EngineContext::default();
            let select = |now, mandatory: bool, burst: bool| {
                let mut wanted = std::collections::HashSet::new();
                if mandatory {
                    wanted.extend(["binance:F00USDT".to_owned(), "kucoin:F00USDT".to_owned()]);
                }
                let mut ranked: Vec<_> = rows.iter().skip(usize::from(mandatory))
                    .map(|r| (r, 0.1, Crossed)).collect();
                let mut in_range = Vec::new();
                if burst {
                    ranked.push((&spike, -0.3, Ordinary));
                    in_range.push(&spike);
                }
                rank_public_warm_routes(&mut ranked);
                refresh_public_warm_routes(
                    &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &ranked, &in_range, now,
                );
                wanted
            };
            let before = select(1_000, false, false);
            assert_eq!(before.len(), 30);
            assert_eq!(select(1_001, true, false), before);
            let filled = select(1_002, during_handoff, true);
            assert!(before.is_subset(&filled) && both_books_requested(&filled, &spike));
            assert_eq!(filled.len(), 32);
            assert_eq!(select(1_003, false, false), filled);
            assert_eq!(ctx.public_l2_warm_rows.get("kucoin:binance:F00USDT").unwrap().expires_ms, 61_000);
            assert_eq!(*ctx.scanner_status.get("public_l2_reserve_fills_total").unwrap(), 1);
        }
    }

    #[test]
    fn public_handoff_counts_only_uncovered_places_and_preserves_reduced_capacity() {
        use WarmPriority::*;
        let rows: Vec<_> = (0..16).map(|i| shared::SpreadRow {
            pair: format!("P{i}USDT"), ..unstable_row()
        }).collect();
        for (extra, priority) in [(0, Ordinary), (22, Crossed)] {
            let ctx = state::EngineContext::default();
            assert!(retain_public_warm_route(&ctx, &rows[0], 1_000));
            let ranked: Vec<_> = rows[1..].iter().enumerate()
                .map(|(i, r)| (r, -(i as f64), priority)).collect();
            let select = |now, n| {
                let mut wanted = std::collections::HashSet::from([
                    "binance:P0USDT".to_owned(), "kucoin:P0USDT".to_owned(),
                ]);
                wanted.extend((0..n).map(|i| format!("binance:OWNED{i}")));
                refresh_public_warm_routes(
                    &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &ranked, &[], now,
                );
                wanted
            };
            // Either 15 ordinary routes need all 15 places, or the real
            // capacity is already 15 before counting the retained handoff.
            let full = select(1_001, extra);
            assert!(rows.iter().all(|row| both_books_requested(&full, row)));
            assert!(!ctx.scanner_status.contains_key("public_l2_reserve_fills_total"));
            let reduced = select(1_002, 23);
            assert!(reduced.contains("binance:OWNED22"));
            assert!(rows[..15].iter().all(|row| both_books_requested(&reduced, row)));
            assert!(!reduced.contains("kucoin:P15USDT"));
            assert!(ctx.public_l2_warm_rows.contains_key("kucoin:binance:P0USDT"));
        }
    }

    #[test]
    fn public_handoff_can_admit_two_qualifying_leads_in_one_scan() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        for i in 0..14 {
            let row = shared::SpreadRow { pair: format!("P{i}USDT"), ..unstable_row() };
            assert!(retain_public_warm_route(&ctx, &row, 1_000));
        }
        let mut wanted = std::collections::HashSet::from([
            "binance:P0USDT".to_owned(), "kucoin:P0USDT".to_owned(),
        ]);
        let urgent = shared::SpreadRow { pair: "URGENTUSDT".into(), ..unstable_row() };
        let spike = public_spread_burst();
        let ranked = [(&urgent, 0.1, Funding), (&spike, -0.1, Ordinary)];
        refresh_public_warm_routes(
            &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &ranked, &[&spike], 1_001,
        );
        assert_eq!(wanted.len(), 32);
        assert!(both_books_requested(&wanted, &urgent) && both_books_requested(&wanted, &spike));
        assert_eq!(*ctx.scanner_status.get("public_l2_reserve_fills_total").unwrap(), 1);
    }

    #[test]
    fn reserved_public_capacity_keeps_funding_and_mandatory_books() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let rows: Vec<_> = (0..16).map(|i| shared::SpreadRow {
            pair: format!("T{i}USDT"), ..unstable_row()
        }).collect();
        let mut ranked: Vec<_> = rows.iter().map(|r| (r, 0.5, TickCost)).collect();
        let select = |now, mandatory: i32, choices: &[WarmRoute<'_>]| {
            let mut wanted = (0..mandatory).map(|i| format!("binance:OWNED{i}")).collect();
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], choices, &[], now,
            );
            wanted
        };
        assert_eq!(select(1_000, 0, &ranked).len(), 30);
        let lead = shared::SpreadRow { pair: "FUNDUSDT".into(), ..unstable_row() };
        ranked.insert(0, (&lead, 0.01, Funding));
        let full = select(1_010, 0, &ranked);
        assert!(full.contains("binance:FUNDUSDT") && full.len() == 32);
        // A reduced cap of 15 already leaves no spare capacity to reserve.
        let reduced = select(1_020, 23, &ranked);
        assert_eq!(reduced.len(), 23 + 30);
        assert!(reduced.contains("binance:OWNED22") && reduced.contains("kucoin:FUNDUSDT"));
    }

    #[test]
    fn width_watch_cannot_displace_a_normal_route_or_consume_owned_capacity() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let route = |name: &str| shared::SpreadRow { pair: name.into(), ..unstable_row() };
        let (ordinary, crossed, wide) = (route("A"), route("B"), route("W"));
        let watch = (&wide, 3.0, WidthWatch);
        let mut rows = vec![watch, (&crossed, 4.0, Crossed), (&ordinary, -0.5, Ordinary)];
        rank_public_warm_routes(&mut rows);
        assert_eq!(rows.iter().map(|r| r.2).collect::<Vec<_>>(), [Ordinary, WidthWatch, Crossed]);
        let select = |now, n, routes: &[WarmRoute<'_>]| {
            let mut wanted = (0..n).map(|i| format!("binance:OWNED{i}")).collect();
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], routes, &[], now,
            );
            wanted
        };
        assert!(select(1_000, 37, &rows[2..]).contains("kucoin:B"));
        assert!(select(11_000, 37, &rows[1..]).contains("kucoin:W"));
        assert!(select(21_000, 37, &rows).contains("kucoin:A"));
        assert!(select(31_000, 37, &rows).contains("kucoin:A"));
        assert_eq!(select(32_000, 38, &rows).len(), 38);
        // Missing quotes retain their leases and still count against the two-watch limit.
        let (second, third) = (route("W2"), route("W3"));
        let other = (&second, 2.0, WidthWatch);
        let last = (&third, 1.0, WidthWatch);
        let initial = select(33_000, 0, &[watch, other, last]);
        assert_eq!(initial.len(), 4);
        assert_eq!(select(44_000, 0, &[last]), initial);
        assert!(select(44_001, 0, &[last, (&crossed, 0.1, Crossed)]).contains("kucoin:B"));
    }

    #[test]
    fn early_width_watch_shares_the_cap_and_leaves_the_reserve_for_a_narrow_spread() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let route = |name: &str| shared::SpreadRow { pair: name.into(), ..unstable_row() };
        let (a, b, full, other) = (route("A"), route("B"), route("W"), route("X"));
        let spike = public_spread_burst();
        let fallback: Vec<_> = (0..16).map(|i| route(&format!("F{i}"))).collect();
        let select = |now, leads: &[WarmRoute<'_>]| {
            let mut rows = leads.to_vec();
            rows.extend(fallback.iter().map(|r| (r, 1.0, Crossed)));
            rank_public_warm_routes(&mut rows);
            let mut wanted = std::collections::HashSet::new();
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &rows, &[&spike], now,
            );
            wanted
        };
        let early = (&a, -0.5, EarlyWidthWatch);
        let second = (&b, -0.6, EarlyWidthWatch);
        let watch = (&full, -0.7, WidthWatch);
        let third = (&other, -0.8, WidthWatch);
        assert!(Crossed < EarlyWidthWatch && EarlyWidthWatch < ExpiringCrossing);
        let first = select(1_000, &[second, early]);
        assert!(first.contains("kucoin:A") && !first.contains("kucoin:B"));
        assert_eq!(first.len(), 30);
        assert_eq!(select(10_999, &[second, watch]), first);
        let held = select(11_000, &[second, watch, early]);
        assert!(held.contains("kucoin:A") && held.contains("kucoin:W"));
        assert_eq!(held.len(), 30);
        assert_eq!(select(21_000, &[early, watch, third, second]), held);
        let filled = select(21_001, &[early, watch, (&spike, -0.9, Ordinary)]);
        assert!(held.is_subset(&filled) && filled.contains("kucoin:SPIKEUSDT"));
        assert_eq!(filled.len(), 32);
        assert_eq!(*ctx.scanner_status.get("public_l2_early_width_nominations_total").unwrap(), 1);
        assert_eq!(*ctx.scanner_status.get("public_l2_width_nominations_total").unwrap(), 2);
        assert_eq!(*ctx.scanner_status.get("public_l2_reserve_fills_total").unwrap(), 1);
    }

    #[test]
    fn width_handoff_is_one_shot_and_requires_a_live_matching_ema_quote() {
        use WarmPriority::*;
        let current = public_spread_burst();
        let wide = shared::SpreadRow {
            structural_verified: false, has_structural_spread: false, ..current.clone()
        };
        let reverse = shared::SpreadRow { direction: "binance>kucoin".into(), ..current.clone() };
        let other = shared::SpreadRow { exchange_a: "gate".into(), ..current.clone() };
        for reason in [EARLY_WIDTH_WATCH_REASON, WIDTH_WATCH_REASON] {
            let original = state::DiagnosticL2Nomination {
                row: wide.clone(), capture_reason: reason, nominated_ms: 1_000, expires_ms: 131_000,
            };
            let mut lease = original.clone();
            for (row, priority) in [
                (&wide, Ordinary), (&current, EarlyWidthWatch), (&current, WidthWatch),
                (&current, Crossed), (&current, ExpiringCrossing), (&current, TickCost),
                (&current, Funding), (&other, Ordinary), (&reverse, Ordinary),
            ] {
                assert!(!handoff_width_watch(&mut lease, &[(row, 0.1, priority)], true, 109_000));
                assert!(!stable_warm_route(&lease.row));
                assert_eq!(lease.expires_ms, 131_000);
            }
            let rows = [(&current, 0.1, Ordinary)];
            for now in [999, 131_000] {
                assert!(!handoff_width_watch(&mut lease, &rows, true, now));
            }
            assert!(handoff_width_watch(&mut lease, &rows, true, 109_000));
            assert!(!handoff_width_watch(&mut lease, &rows, true, 168_999));
            assert_eq!(lease.expires_ms, 169_000);
            assert_eq!(lease.nominated_ms, 1_000);
            assert_eq!(lease.capture_reason, reason);
            // A first quote with a long remaining lease or no spare slot
            // cannot be saved up and used to renew on a later scan.
            for (spare, first) in [(true, 20_000), (false, 109_000)] {
                let mut held = original.clone();
                assert!(!handoff_width_watch(&mut held, &rows, spare, first));
                assert!(!handoff_width_watch(&mut held, &rows, true, 130_999));
                assert_eq!(held.expires_ms, 131_000);
            }
        }
    }

    #[test]
    fn narrow_return_spans_the_old_expiry_without_using_the_reserve_or_a_new_width_slot() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let current = public_spread_burst();
        let wide = shared::SpreadRow {
            structural_verified: false, has_structural_spread: false, ..current.clone()
        };
        let second = shared::SpreadRow { pair: "OTHERUSDT".into(), ..wide.clone() };
        let lead = shared::SpreadRow { pair: "LEADUSDT".into(), ..current.clone() };
        let key = "kucoin:binance:SPIKEUSDT";
        assert!(retain_ranked_public_route(&ctx, &wide, EarlyWidthWatch, 1_000));
        let select = |now, rows: &[WarmRoute<'_>], mandatory, extra| {
            let mut wanted: std::collections::HashSet<_> = (0..extra)
                .map(|n| format!("binance:OWNED{n}")).collect();
            if mandatory {
                wanted.extend(["binance:SPIKEUSDT".to_owned(), "kucoin:SPIKEUSDT".to_owned()]);
            }
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], rows, &[&lead], now,
            );
            wanted
        };
        let narrow = [(&current, -0.3, Ordinary)];
        select(45_000, &narrow, true, 0);
        assert_eq!(ctx.public_l2_warm_rows.get(key).unwrap().expires_ms, 61_000);
        select(49_000, &narrow, false, 0);
        assert_eq!(ctx.public_l2_warm_rows.get(key).unwrap().expires_ms, 109_000);
        let watch = [(&second, 0.1, EarlyWidthWatch)];
        let gap = select(66_000, &watch, false, 0);
        assert!(both_books_requested(&gap, &current));
        assert!(!both_books_requested(&gap, &second));
        for i in 0..14 {
            let r = shared::SpreadRow { pair: format!("F{i}USDT"), ..wide.clone() };
            assert!(retain_public_warm_route(&ctx, &r, 66_001));
        }
        let filled = select(66_002, &[(&lead, -0.2, Ordinary)], false, 0);
        assert_eq!(filled.len(), 32);
        assert!(both_books_requested(&filled, &lead) && both_books_requested(&filled, &current));
        assert_eq!(*ctx.scanner_status.get("public_l2_width_extensions_total").unwrap(), 1);
        assert_eq!(*ctx.scanner_status.get("public_l2_reserve_fills_total").unwrap(), 1);
        assert!(!both_books_requested(&select(109_000, &[], false, 0), &current));

        // Reduced capacity leaves the original expiry in force and
        // mandatory demand can always evict the public subscription.
        ctx.public_l2_warm_rows.clear();
        assert!(retain_ranked_public_route(&ctx, &wide, EarlyWidthWatch, 110_000));
        select(150_000, &narrow, false, 37);
        assert_eq!(ctx.public_l2_warm_rows.get(key).unwrap().expires_ms, 170_000);
        assert_eq!(select(150_001, &[], false, 38).len(), 38);
        assert!(ctx.public_l2_warm_rows.is_empty());
    }

    #[test]
    fn crossed_depth_remains_a_fallback_until_a_slot_can_rotate() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let route = |name: &str| shared::SpreadRow { pair: name.into(), ..unstable_row() };
        let (a, b, tick, lead) = (route("A"), route("B"), route("T"), route("F"));
        let crossed = (&a, 0.7, Crossed);
        let other = (&b, -0.8, Ordinary);
        let mut rows = vec![crossed, other, (&tick, 0.9, TickCost), (&lead, 0.01, Funding)];
        rank_public_warm_routes(&mut rows);
        assert_eq!(
            rows.iter().map(|row| row.0.pair.as_str()).collect::<Vec<_>>(),
            ["F", "B", "A", "T"]
        );
        let select = |now, rows: &[WarmRoute<'_>]| {
            let mut wanted = (0..37).map(|i| format!("binance:OWNED{i}")).collect();
            assert_eq!(public_warm_slots(&ctx, &wanted, now), 1);
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], rows, &[], now,
            );
            wanted
        };
        let first = select(1_000, &[crossed]);
        assert!(first.contains("binance:A"));
        assert_eq!(select(10_999, &[other, crossed]), first);
        let next = select(11_000, &[other, crossed]);
        assert!(next.contains("binance:B") && !next.contains("binance:A"));
        assert_eq!(select(21_000, &[other, crossed]), next);
        // A new scan can clear the veto. A can then compete on price again.
        assert_eq!(select(21_001, &[(&a, 0.7, Ordinary), other]), first);
    }

    #[test]
    fn warm_replacement_respects_tick_cost_after_the_debounce() {
        use WarmPriority::*;
        let ctx = state::EngineContext::default();
        let route = |name: &str, stable| shared::SpreadRow {
            pair: name.into(), has_structural_spread: stable, ..unstable_row()
        };
        let held = route("A", true);
        let candidate = route("B", true);
        let unstable = route("C", false);
        let select = |now, mut rows: Vec<WarmRoute<'_>>| {
            let mut wanted = std::collections::HashSet::new();
            for i in 0..37 {
                wanted.insert(format!("binance:OWNED{i}"));
                wanted.insert(format!("kucoin:OWNED{i}"));
            }
            assert_eq!(public_warm_slots(&ctx, &wanted, now), 1);
            rank_public_warm_routes(&mut rows);
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &rows, &[], now,
            );
            assert_eq!(wanted.len(), 76);
            wanted
        };
        let high_cost = (&held, -0.66, TickCost);
        let lower_cost = (&candidate, -0.70, Ordinary);
        let initial = select(1_000, vec![high_cost]);
        assert!(initial.contains("kucoin:A"));
        assert_eq!(select(10_999, vec![high_cost, lower_cost]), initial);
        // Keep the only stable fallback over an unstable ordinary route.
        assert_eq!(select(11_000, vec![high_cost, (&unstable, -0.40, Ordinary)]), initial);
        let next = select(11_001, vec![high_cost, lower_cost]);
        assert!(next.contains("kucoin:B") && !next.contains("binance:A"));
        assert_eq!(select(21_001, vec![high_cost, lower_cost]), next);
    }

    #[test]
    fn public_replacement_uses_live_stability_and_protects_funding() {
        let ctx = state::EngineContext::default();
        let route = |name: &str, stable| shared::SpreadRow {
            pair: name.into(), has_structural_spread: stable, ..unstable_row()
        };
        let (fund, noise) = (route("F", false), route("N", false));
        let (first, next, flipped) = (route("A", true), route("B", true), route("A", false));
        let select = |now, mut rows: Vec<WarmRoute<'_>>| {
            let mut wanted = std::collections::HashSet::new();
            for i in 0..36 {
                wanted.insert(format!("binance:OWNED{i}"));
                wanted.insert(format!("kucoin:OWNED{i}"));
            }
            rank_public_warm_routes(&mut rows);
            refresh_public_warm_routes(
                &ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &rows, &[], now,
            );
            assert!(wanted.contains("kucoin:F"));
            assert_eq!(wanted.len(), 76);
            wanted
        };
        let lead = (&fund, 0.01, WarmPriority::Funding);
        let higher = (&noise, 0.5, WarmPriority::Ordinary);
        let stable = (&first, -0.8, WarmPriority::Ordinary);
        let initial = select(1_000, vec![lead, higher]);
        assert_eq!(select(10_999, vec![lead, higher, stable]), initial);
        let held = select(11_000, vec![lead, higher, stable]);
        assert!(held.contains("kucoin:A"));
        // A marginal improvement cannot trade the only stable book for noise.
        let better = (&next, -0.79, WarmPriority::Ordinary);
        assert_eq!(select(21_000, vec![lead, higher, stable, better]), held);
        let changed = select(21_001, vec![lead, higher, (&flipped, 0.4, WarmPriority::Ordinary), better]);
        assert!(changed.contains("kucoin:B") && !changed.contains("kucoin:A"));
        // A new time-sensitive funding route has priority even when a
        // competing EMA observation has a larger nominal spread margin.
        let imminent = route("G", false);
        let changed = select(31_001, vec![lead, (&imminent, 0.02, WarmPriority::Funding), (&next, 0.4, WarmPriority::Ordinary)]);
        assert!(changed.contains("kucoin:G") && !changed.contains("kucoin:B"));
    }

    #[test]
    fn public_warm_lane_ranks_before_entry_without_requiring_stable_direction() {
        let profile = profile();
        let mut row = unstable_row();
        row.has_structural_spread = true;
        row.structural_min = 0.01;
        row.structural_spread = 0.20;
        row.spread = 0.70;

        // Raw spread is already 0.20% above its gate, but structural reserve,
        // fees and configured deviation leave the binding margin at -0.23%.
        let score = public_l2_warm_score(&row, &profile, 0.28, None).unwrap();
        assert!((score - -0.23).abs() < 1e-12);

        row.spread = 0.95;
        let score = public_l2_warm_score(&row, &profile, 0.28, None).unwrap();
        assert!((score - 0.02).abs() < 1e-12);

        row.has_structural_spread = false;
        assert!(public_l2_warm_score(&row, &profile, 0.28, None).is_some());
        assert!(
            !engine::scanner_common::directional_structural_regime_is_stable(
                row.structural_verified,
                row.has_structural_spread,
                row.structural_min,
                row.structural_max,
            )
        );
        row.spread = 0.1;
        assert!(public_l2_warm_score(&row, &profile, 0.28, None).unwrap() < 0.0);
        row.structural_verified = false;
        assert!(public_l2_warm_score(&row, &profile, 0.28, None).is_some());
        assert!(engine::scanner_common::configured_structural_reserve(
            profile.min_structural_deviation,
            row.structural_verified,
            row.structural_spread,
        )
        .is_none());
        row.structural_spread = f64::NAN;
        assert_eq!(public_l2_warm_score(&row, &profile, 0.28, None), None);
    }

    #[test]
    fn public_warm_lane_never_bypasses_profile_scope_or_liquidity() {
        let profile = profile();
        let mut row = unstable_row();
        row.has_structural_spread = true;
        row.structural_min = 0.01;

        row.vol_a = 499_999.0;
        assert_eq!(public_l2_warm_score(&row, &profile, 0.28, None), None);

        row.vol_a = 500_000.0;
        let mut disabled = profile.clone();
        disabled.disabled_exchanges.push("kucoin".to_string());
        assert_eq!(public_l2_warm_score(&row, &disabled, 0.28, None), None);

        let mut inactive = profile.clone();
        inactive.is_active = false;
        assert_eq!(public_l2_warm_score(&row, &inactive, 0.28, None), None);
    }

    #[test]
    fn public_tick_priority_uses_the_lot_and_most_favorable_allowed_prices() {
        use WarmPriority::*;
        let p = settings::TradingSettings {
            trade_volume: 6.0, min_entry_spread: 1.0, max_entry_spread: 2.5,
            hard_stop_percent: 0.4, slippage_percent: 0.05, ..profile()
        };
        let no_stop = settings::TradingSettings { hard_stop_percent: 0.0, ..p.clone() };
        // HANA: even a single tick on each book and the best feasible
        // A/B ratio leave too little room before the stop. Cheaper fees matter.
        for short_a in [true, false] {
            for rates in [[0.0005, 0.0006], [0.0006, 0.0005]] {
                let rank = |profile, qty, fees| {
                    ema_warm_priority(profile, short_a, qty, 15.0, [0.00001; 2], fees)
                };
                assert_eq!(rank(&p, 390.0, rates), TickCost);
                assert_eq!(rank(&p, 390.0, [0.0004, 0.0005]), Ordinary);
                assert_eq!(rank(&no_stop, 390.0, rates), Ordinary);
                // At 250 a later book can cross back over the stop boundary.
                assert_eq!(rank(&p, 250.0, rates), Ordinary);
                assert_eq!(rank(&p, 390.0, [f64::NAN, 0.0]), Ordinary);
            }
        }
    }

    #[test]
    fn public_tick_priority_tracks_the_stricter_stop_in_either_venue_order() {
        use WarmPriority::*;
        let profile = settings::TradingSettings {
            trade_volume: 6.0, min_entry_spread: 1.0, max_entry_spread: 5.0,
            hard_stop_percent: 0.4, slippage_percent: 0.05, ..profile()
        };
        let priority = |short_a, qty, ticks, fees| {
            ema_warm_priority(&profile, short_a, qty, 15.0, ticks, fees)
        };
        // The old bound used a spread of 5% on the short basis and
        // 1% on the long basis. The same lot could change tiers.
        for (qty, tick, fs, fl) in [
            (29.0, 0.0001, 0.0005, 0.0006),
            (270.0, 0.00001, 0.0006, 0.0005),
        ] {
            let short = 6.9 / qty;
            let losses = |ratio: f64| {
                let long = short / ratio;
                engine::scanner_common::entry_liquidation_by_leg(
                    true, short, long, short + tick, long - tick, qty, fs, fl,
                ).unwrap()
            };
            assert!(losses(1.05)[0] > -0.30 && losses(1.01)[1] < -0.30);
            assert_eq!(priority(true, qty, [tick; 2], [fs, fl]), TickCost);
            assert_eq!(priority(false, qty, [tick; 2], [fl, fs]), TickCost);
            assert_eq!(priority(true, qty, [tick, tick / 2.0], [fs, fl]), Ordinary);
            assert_eq!(priority(false, qty, [tick / 2.0, tick], [fl, fs]), Ordinary);
        }
    }

    #[test]
    fn full_preflight_favors_the_observed_lot_only_among_equal_ema_candidates() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let ts = settings::TechnicalSettings {
            vol_tolerance_pct: 15.0, default_fee_rate: 0.0005, binance_min_notional: 5.05,
            ..Default::default()
        };
        let p = settings::TradingSettings {
            trade_volume: 6.0, min_entry_spread: 1.0, min_structural_deviation: 0.35,
            min_depth_percent: 500.0, hard_stop_percent: 0.4, slippage_percent: 0.05, ..profile()
        };
        let market = |pair: &str, bid: f64, size: f64, reserve: f64| {
            for venue in ["kucoin", "binance"] {
                let key = format!("{venue}:{pair}");
                ctx.specifications.insert(key.clone(), engine::specification::Specification {
                    fetched_ms: now, quantity_step: 1.0, price_tick: 0.0001,
                    min_quantity: 1.0, max_quantity: 500.0, min_notional: 5.0,
                });
                ctx.multipliers.insert(key.clone(), 1.0);
                ctx.tick_sizes.insert(key, 0.0001);
            }
            shared::SpreadRow {
                pair: pair.into(), direction: "binance>kucoin".into(),
                bid_a: 0.5219, ask_a: 0.522, bid_b: bid, ask_b: bid + 0.0001,
                price_a: 0.522, price_b: bid, ask_size_a_usd: 0.522 * 100.0,
                bid_size_b_usd: bid * size, source_ms_a: now, source_ms_b: now,
                spread: (bid - 0.522) / 0.522 * 100.0,
                structural_spread: reserve, structural_min: 0.15, structural_max: 3.0,
                structural_verified: true, has_structural_spread: true, ..unstable_row()
            }
        };
        // Both pass L1. Only READY was priced successfully in the preceding
        // scan. THIN can win on first price while losing its edge at 11 units.
        let thin = market("THINUSDT", 0.535, 2.0, 1.83);
        let ready = market("READYUSDT", 0.533, 100.0, 0.90);
        for row in [&thin, &ready] {
            let grids = prewarm_grids(row, &ctx, now).unwrap();
            assert_eq!(prewarm_quantity(row, &p, &grids, &ts, now), Some(11.0));
        }
        let mut initial = vec![(&thin, &p, 1), (&ready, &p, 1)];
        assert!(prioritize_candidate_preflight(&mut initial, &ctx, &ts).is_empty());
        assert_eq!((initial[0].2, initial[1].2), (2, 2));
        let active = [(&ready, 11.0)];
        let full = PreflightQueue::Full(&active);
        let promoted = |task: PreflightQueue<'_>, profiles, tiers: [u8; 2]| {
            let mut queue = [(&thin, &p, tiers[0]), (&ready, &p, tiers[1])];
            rank_ema_preflight_ties(&mut queue, task, profiles, &ctx, &ts, now);
            std::ptr::eq(queue[0].0, &ready)
        };
        assert!(!promoted(PreflightQueue::PublicBooks, 1, [2, 2]));
        assert!(!promoted(PreflightQueue::Full(&[]), 1, [2, 2]));
        assert!(!promoted(PreflightQueue::Full(&[(&ready, 12.0)]), 1, [2, 2]));
        assert!(!promoted(PreflightQueue::Full(&[(&ready, 11.0), (&thin, 11.0)]), 1, [2, 2]));
        assert!(!promoted(full, 2, [2, 2]));
        for tiers in [[1, 1], [3, 3], [3, 2], [2, 1]] {
            assert!(!promoted(full, 1, tiers));
        }
        assert!(promoted(full, 1, [2, 2]));
        assert_eq!(*ctx.scanner_status.get("candidate_full_confirmation_reorders_total").unwrap(), 1);
        assert!(!ctx.scanner_status.contains_key("candidate_full_tick_reorders_total"));
    }

    #[test]
    fn preflight_tick_cost_only_breaks_ties_between_pure_ema_routes() {
        let ctx = state::EngineContext::default();
        let now = engine::utils::now_ms();
        let ts = settings::TechnicalSettings {
            vol_tolerance_pct: 15.0, default_fee_rate: 0.0005, binance_min_notional: 5.05,
            ..Default::default()
        };
        let p = settings::TradingSettings {
            trade_volume: 6.0, min_entry_spread: 1.0, max_entry_spread: 5.0,
            hard_stop_percent: 0.4, slippage_percent: 0.05, max_holding_time_ms: 600_000, ..profile()
        };
        let market = |pair: &str, step: f64, tick: f64| {
            for (ex, step, tick) in [("kucoin", step, 0.00001), ("binance", 1.0, tick)] {
                let key = format!("{ex}:{pair}");
                ctx.specifications.insert(key.clone(), engine::specification::Specification {
                    fetched_ms: now, quantity_step: step, price_tick: tick,
                    min_quantity: step, max_quantity: 1_000_000.0, min_notional: 0.0,
                });
                ctx.multipliers.insert(key.clone(), step);
                ctx.tick_sizes.insert(key, tick);
            }
        };
        // A 270-coin lot needs more than the stop buffer even at one
        // tick per exit. The smaller Binance tick keeps 400 CTR viable.
        let slx = shared::SpreadRow {
            pair: "SLXUSDT".into(), bid_a: 0.02214, ask_a: 0.02216,
            bid_b: 0.02165, ask_b: 0.02167, spread: 2.1689, ..unstable_row()
        };
        let ctr = shared::SpreadRow {
            pair: "CTRUSDT".into(), bid_a: 0.01681, ask_a: 0.01682,
            bid_b: 0.01717, ask_b: 0.01718, spread: 2.0809,
            direction: "binance>kucoin".into(), ..unstable_row()
        };
        market(&slx.pair, 10.0, 0.00001);
        market(&ctr.pair, 100.0, 0.000001);
        let rank = |tiers: [u8; 2], profiles| {
            let mut queue = [(&slx, &p, tiers[0]), (&ctr, &p, tiers[1])];
            rank_ema_preflight_ties(&mut queue, PreflightQueue::PublicBooks, profiles, &ctx, &ts, now);
            queue.map(|(row, _, tier)| (row.pair.as_str(), tier))
        };
        for tier in [1, 2] {
            assert_eq!(rank([tier; 2], 1), [("CTRUSDT", tier), ("SLXUSDT", tier)]);
            assert_eq!(rank([tier; 2], 2), [("SLXUSDT", tier), ("CTRUSDT", tier)]);
        }
        for [first, second] in [[3, 3], [3, 2], [2, 1], [1, 0], [0, 0]] {
            assert_eq!(rank([first, second], 1), [("SLXUSDT", first), ("CTRUSDT", second)]);
        }
        let watch = shared::SpreadRow { spread: 0.50, ..ctr.clone() };
        let mut mixed = [(&slx, &p, 1), (&watch, &p, 1)];
        rank_ema_preflight_ties(&mut mixed, PreflightQueue::PublicBooks, 1, &ctx, &ts, now);
        assert_eq!(mixed[0].0.pair, slx.pair);
        let full = |other: &shared::SpreadRow, tiers: [u8; 2], profiles| {
            let mut queue = [(&slx, &p, tiers[0]), (other, &p, tiers[1])];
            rank_ema_preflight_ties(&mut queue, PreflightQueue::Full(&[]), profiles, &ctx, &ts, now);
            std::ptr::eq(queue[0].0, other)
        };
        // The public fallback would put SLX last. It is not evidence that
        // the account pays either rate. Expired rates are also unknown.
        assert!(!full(&ctr, [2; 2], 1));
        ctx.seed_fee_quote("binance:SLXUSDT".into(), 0.0005, now);
        ctx.seed_fee_quote("kucoin:SLXUSDT".into(), 0.0006, now - engine::utils::FEE_TTL_MS - 1);
        assert!(!full(&ctr, [2; 2], 1));
        let cutoff = now - engine::utils::FEE_TTL_MS + 610_000;
        ctx.seed_fee_quote("kucoin:SLXUSDT".into(), 0.0006, cutoff - 1);
        assert!(!full(&ctr, [2; 2], 1));
        assert_eq!(rank([2; 2], 1), [("CTRUSDT", 2), ("SLXUSDT", 2)]);
        ctx.seed_fee_quote("kucoin:SLXUSDT".into(), 0.0006, cutoff);
        for tier in [1, 2] {
            assert!(full(&ctr, [tier; 2], 1));
            assert!(!full(&ctr, [tier; 2], 2));
            assert!(!full(&watch, [tier; 2], 1));
        }
        assert!(!full(&ctr, [2, 1], 1));
        assert!(!full(&ctr, [3, 3], 1));
        // A new commission can remove the cost disadvantage immediately.
        ctx.seed_fee_quote("kucoin:SLXUSDT".into(), 0.0005, now);
        assert_eq!(rank([2; 2], 1), [("SLXUSDT", 2), ("CTRUSDT", 2)]);
        assert!(!full(&ctr, [2; 2], 1));
    }

    #[test]
    fn public_tick_ranking_retains_funding_stable_coverage_and_fallback() {
        use WarmPriority::*;
        let route = |pair: &str, stable| shared::SpreadRow {
            pair: pair.into(), has_structural_spread: stable, ..unstable_row()
        };
        let (f, a, b, c) = (route("F", false), route("A", true), route("B", false), route("C", true));
        let mut rows = vec![
            (&a, 0.3, TickCost), (&b, -0.2, Ordinary), (&f, 0.01, Funding), (&c, -0.8, Ordinary),
        ];
        rank_public_warm_routes(&mut rows);
        let names = |r: &[WarmRoute<'_>]| r.iter().map(|v| v.0.pair.clone()).collect::<Vec<_>>();
        assert_eq!(names(&rows), ["F", "C", "B", "A"]);
        // A stable fallback remains protected when it is the only stable route.
        rows.retain(|r| r.0.pair != "C");
        rank_public_warm_routes(&mut rows);
        assert_eq!(names(&rows), ["F", "A", "B"]);
        let ctx = state::EngineContext::default();
        let mut wanted = std::collections::HashSet::new();
        refresh_public_warm_routes(&ctx, &LossDeadlines::new(), &mut wanted, &[profile()], &[], &rows, &[], 1_000);
        assert_eq!(wanted.len(), 6);
        assert!(wanted.contains("kucoin:A"));
    }

    #[test]
    fn observation_does_not_evict_the_only_stable_warm_route() {
        let unstable = unstable_row();
        let mut stable = unstable.clone();
        stable.has_structural_spread = true;
        let mut rows = vec![(&unstable, 0.1, WarmPriority::Ordinary), (&stable, -1.0, WarmPriority::Ordinary)];
        rank_public_warm_routes(&mut rows);
        assert!(rows[0].0.has_structural_spread);
        assert!(!rows[1].0.has_structural_spread);
    }

    #[test]
    fn a_live_route_cannot_displace_the_other_retained_diagnostic_book() {
        let first = unstable_row();
        let mut reverse = first.clone();
        std::mem::swap(&mut reverse.exchange_a, &mut reverse.exchange_b);
        reverse.direction = "binance>kucoin".into();
        let mut second = first.clone();
        second.pair = "SECONDUSDT".into();
        let mut third = first.clone();
        third.exchange_a = "gate".into();
        let mut books = Vec::new();
        for row in [&first, &first, &reverse, &second, &third] {
            schedule_diagnostic_books(&mut books, row);
        }
        assert_eq!(books.len(), 2);
        assert_eq!(books[0].pair, first.pair);
        assert_eq!(books[1].pair, second.pair);
        books.clear();
        schedule_diagnostic_books(&mut books, &first);
        schedule_diagnostic_books(&mut books, &third);
        assert_eq!(books.len(), 2);
    }

    #[test]
    fn diagnostic_outcome_cannot_be_evicted_or_extended_by_new_spikes() {
        let ctx = state::EngineContext::default();
        let mut profile = profile();
        profile.max_holding_time_ms = 600_000;
        assert_eq!(diagnostic_retention_ms(&profile), 610_000);
        let nomination = state::DiagnosticL2Nomination {
            row: unstable_row(),
            capture_reason: "unstable_l1_nomination",
            nominated_ms: 1_000,
            expires_ms: 611_000,
        };
        assert!(retain_diagnostic(&ctx, "first".into(), nomination.clone()));
        let later = state::DiagnosticL2Nomination {
            nominated_ms: 2_000,
            expires_ms: 612_000,
            ..nomination.clone()
        };
        assert!(retain_diagnostic(&ctx, "first".into(), later));
        assert_eq!(
            ctx.diagnostic_l2_rows.get("first").unwrap().expires_ms,
            611_000
        );
        assert_eq!(
            ctx.diagnostic_l2_rows.get("first").unwrap().nominated_ms,
            1_000
        );
        assert!(retain_diagnostic(&ctx, "second".into(), nomination.clone()));
        assert!(!retain_diagnostic(&ctx, "third".into(), nomination));
        assert_eq!(ctx.diagnostic_l2_rows.len(), 2);
        assert_eq!(
            ctx.diagnostic_l2_nominations
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );
    }

    #[test]
    fn public_warm_leases_bound_churn_and_do_not_slide_with_each_tick() {
        let ctx = state::EngineContext::default();
        let mut row = unstable_row();
        for index in 0..PUBLIC_L2_WARM_PAIR_LIMIT {
            row.pair = format!("WARM{index}USDT");
            assert!(retain_public_warm_route(&ctx, &row, 1_000));
        }
        row.pair = "SPIKEUSDT".into();
        assert!(!retain_public_warm_route(&ctx, &row, 2_000));
        row.pair = "WARM0USDT".into();
        assert!(retain_public_warm_route(&ctx, &row, 2_000));
        assert_eq!(
            ctx.public_l2_warm_rows
                .get("kucoin:binance:WARM0USDT")
                .unwrap()
                .expires_ms,
            61_000
        );
        ctx.public_l2_warm_rows
            .retain(|_, route| route.expires_ms > 61_000);
        assert_eq!(
            ctx.public_l2_warm_rows.len(),
            PUBLIC_L2_WARM_PAIR_LIMIT - 1
        );
        row.pair = "SPIKEUSDT".into();
        assert!(retain_public_warm_route(&ctx, &row, 61_000));
        assert_eq!(ctx.public_l2_warm_rows.len(), PUBLIC_L2_WARM_PAIR_LIMIT);
    }
}
