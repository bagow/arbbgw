//! EMA Warmup — fetches 24h of historical 15-min candles from exchanges
//! on startup, reconstructs historical spreads for every tradeable pair combination,
//! and pre-initialises the STRUCTURAL_EMA cache so the engine can trade immediately
//! without waiting for a cold-start accumulation period.
//!
//! Uses bounded parallel fetching so history cannot starve live sockets.

use reqwest::{Client, StatusCode};
use serde_json::Value;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tokio::sync::{RwLock, Semaphore};
use tracing::info;

use crate::spreads::{history_is_current, unverified_ema_keys, warmup_with_diagnostics, HistoryRejections};
use crate::state::{EngineContext, L2OrderbookMap, PriceMap};

const LOOKBACK_SECS: u64 = 86_400; // 24 hours
pub(crate) const CANDLE_SECS: u64 = 900;
const MAX_CONCURRENT: usize = 2;

// 97 consecutive closes span 24 hours. Anchor both requests to closed
// 15-minute buckets so two partial candles cannot invent a direction flip.
fn history_start(now: u64) -> u64 {
    (now - now % CANDLE_SECS).saturating_sub(LOOKBACK_SECS + CANDLE_SECS)
}

fn closed_window_ms(anchor: u64) -> (u64, u64) {
    // Both APIs index candles by their opening time. An inclusive upper
    // bound must exclude the first millisecond of the current candle.
    let end = anchor - anchor % CANDLE_SECS;
    (history_start(anchor) * 1_000, (end * 1_000).saturating_sub(1))
}

// All adapters return epoch seconds. BitMEX timestamps its five-minute
// buckets at the close. Keep only the last close of each 15-minute interval.
fn normalize_candles(exchange: &str, candles: &mut Vec<(f64, f64)>, requested_at: u64) {
    let step = CANDLE_SECS as f64;
    let earliest = history_start(requested_at) as f64 + step;
    candles.retain_mut(|(stamp, _)| {
        if exchange != "bitmex" {
            *stamp += step;
        }
        *stamp >= earliest
            && *stamp <= requested_at as f64
            && *stamp % step == 0.0
    });
    // Do not discard a bad price if that would conceal a contradictory
    // second close. The normal all-valid path is indexed just once at merge.
    if candles.iter().any(|(_, p)| !p.is_finite() || *p <= 0.0) {
        if unique_closes(candles).is_none() {
            candles.clear();
            return;
        }
        candles.retain(|(_, p)| p.is_finite() && *p > 0.0);
    }
}

fn market_headroom(books: &L2OrderbookMap, now: i64) -> bool {
    // Keep the strict upper clock bound for starting background work.
    // A withdrawn book keeps its exchange time only for ordering replies.
    let usable = |book: &crate::state::L2Snapshot| {
        book.updated_ms <= now && book.received_ms <= now
            && crate::engine::scanner::execution_book_is_fresh(book, now)
    };
    let binance_fresh = books.get("binance:BTCUSDT").is_some_and(|book| usable(&book));
    binance_fresh && books.iter().any(|book| book.key().starts_with("kucoin:") && usable(&book))
}

async fn wait_for_market_headroom(books: &L2OrderbookMap) {
    // Bounded: on startup the BTC baseline or a KuCoin book may never become
    // fresh (subscription failure, disabled venue, quiet market). Waiting
    // forever would hold the warmup task and its fetch permits indefinitely.
    let started = std::time::Instant::now();
    let max_wait = std::time::Duration::from_secs(60);
    loop {
        let now = crate::engine::utils::now_ms();
        if market_headroom(books, now) || started.elapsed() >= max_wait {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

// ─── Gate.io: fetch 15-min candles for a USDT perp ────────────────────────────

async fn fetch_gate_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    // Gate contract name: BTCUSDT → BTC_USDT
    let contract = pair.replace("USDT", "_USDT");
    let from = history_start(now_secs());
    let url = format!(
        "https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={}&interval=15m&from={}&limit=100",
        contract, from
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v.as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            // Gate candles: [{"t":ts,"o":open,"c":close,...}]
            let ts = c["t"].as_f64()?;
            let close = c["c"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .or_else(|| c["c"].as_f64())?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

#[derive(Clone, Copy)]
enum KlineSource {
    Binance,
    KuCoin,
}

static KUCOIN_HISTORY_RESUME_MS: AtomicI64 = AtomicI64::new(0);

fn kucoin_history_pause_ms(
    status: StatusCode, headers: &reqwest::header::HeaderMap, throttled_body: bool,
) -> i64 {
    let retry = i64::from(crate::collector::kucoin::retry_after_secs(headers)) * 1_000;
    let minimum = match status.as_u16() {
        403 => 300_000,
        418 => 600_000,
        429 => 1_000,
        _ if throttled_body => 1_000,
        _ => return retry,
    };
    // KuCoin reports milliseconds until reset on normal responses too.
    // Only consult this field when the exchange refuses the request.
    let reset = headers.get("gw-ratelimit-reset")
        .and_then(|v| v.to_str().ok()?.parse::<u32>().ok())
        .map(i64::from).unwrap_or_default();
    let wait = retry.max(reset);
    minimum.max(if wait > 0 { wait } else { 30_000 })
}

fn defer_kucoin_history(ms: i64) {
    if ms > 0 {
        let resume = crate::engine::utils::now_ms().saturating_add(ms);
        KUCOIN_HISTORY_RESUME_MS.fetch_max(resume, Ordering::Relaxed);
    }
}

// A concurrent refusal can extend the pause. Recheck before sending
// without keeping both workers asleep through repeated throttles.
async fn kucoin_history_ready() -> bool {
    let remaining = || KUCOIN_HISTORY_RESUME_MS.load(Ordering::Relaxed)
        .saturating_sub(crate::engine::utils::now_ms());
    let wait = remaining();
    if wait <= 0 { return true; }
    if wait > 30_000 { return false; }
    tokio::time::sleep(std::time::Duration::from_millis(wait as u64)).await;
    remaining() <= 0
}

// Only an explicit empty array in a successful response means no candles.
// Malformed rows could otherwise conceal a conflicting duplicate close.
fn parse_klines(source: KlineSource, status: StatusCode, v: &Value) -> Option<Vec<(f64, f64)>> {
    if status != StatusCode::OK { return None; }
    let rows = match source {
        KlineSource::Binance => v.as_array()?,
        KlineSource::KuCoin => {
            if v["code"].as_str() != Some("200000") { return None; }
            v["data"].as_array()?
        }
    };
    rows.iter().map(|row| {
        let ms = row[0].as_u64()?;
        let close = match source {
            KlineSource::Binance => row[4].as_str().and_then(|s| s.parse().ok()).or_else(|| row[4].as_f64())?,
            KlineSource::KuCoin => row[4].as_f64()?,
        };
        (ms > 0 && ms % (CANDLE_SECS * 1_000) == 0 && close.is_finite() && close > 0.0)
            .then_some((ms as f64 / 1000.0, close))
    }).collect()
}

async fn decode_klines(source: KlineSource, response: reqwest::Response) -> Option<Vec<(f64, f64)>> {
    let status = response.status();
    // Apply HTTP throttles before awaiting a potentially broken response body.
    let backoff = if matches!(source, KlineSource::KuCoin) {
        defer_kucoin_history(kucoin_history_pause_ms(status, response.headers(), false));
        kucoin_history_pause_ms(status, response.headers(), true)
    } else { 0 };
    if status != StatusCode::OK { return None; }
    let v: Value = response.json().await.ok()?;
    if matches!(source, KlineSource::KuCoin) && (v["code"] == "429000" || v["code"] == 429000) {
        defer_kucoin_history(backoff);
    }
    parse_klines(source, status, &v)
}

// ─── KuCoin Futures: fetch 15-min klines ──────────────────────────────────────

async fn fetch_kucoin_candles(http: &Client, pair: &str, anchor: u64) -> Option<Vec<(f64, f64)>> {
    let sym = crate::engine::exchanges::kucoin::managed_kucoin_symbol(pair);
    let (start, end) = closed_window_ms(anchor);
    let url = format!(
        "https://api-futures.kucoin.com/api/v1/kline/query?symbol={sym}&granularity=15&from={start}&to={end}"
    );
    let response = http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await.ok()?;
    decode_klines(KlineSource::KuCoin, response).await
}

// ─── HTX: fetch 15-min klines ─────────────────────────────────────────────────

async fn fetch_htx_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    // HTX linear-swap symbol: BTCUSDT → BTC-USDT
    let sym = format!("{}-{}", &pair[..pair.len() - 4], &pair[pair.len() - 4..]);
    let url = format!(
        "https://api.hbdm.com/linear-swap-ex/market/history/kline?contract_code={}&period=15min&size=100",
        sym
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v["data"].as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            let ts = c["id"].as_f64()?;
            let close = c["close"].as_f64()?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

// ─── BingX: fetch 15-min klines ───────────────────────────────────────────────

async fn fetch_bingx_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    let sym = pair.replace("USDT", "-USDT");
    let url = format!(
        "https://open-api.bingx.com/openApi/swap/v3/quote/klines?symbol={}&interval=15m&limit=100",
        sym
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v["data"].as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            let ts = c["time"].as_f64()? / 1000.0;
            let close = c["close"].as_f64()?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

// ─── Bitget: fetch 15-min klines ──────────────────────────────────────────────

async fn fetch_bitget_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    let url = format!(
        "https://api.bitget.com/api/v2/mix/market/candles?symbol={}&productType=USDT-FUTURES&granularity=15m&limit=100",
        pair
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v["data"].as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            let ts = c[0].as_str().and_then(|s| s.parse::<f64>().ok())? / 1000.0;
            let close = c[4].as_str().and_then(|s| s.parse::<f64>().ok())?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

// ─── XT.COM: fetch 15-min klines ──────────────────────────────────────────────

async fn fetch_xt_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    let sym = pair.to_lowercase().replace("usdt", "_usdt");
    let url = format!(
        "https://fapi.xt.com/fapi/v1/kline?symbol={}&interval=15m&limit=100",
        sym
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v["result"].as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            let ts = c["t"].as_f64()? / 1000.0;
            let close = c["c"].as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| c["c"].as_f64())?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

// ─── Binance: fetch 15-min klines ─────────────────────────────────────────────

async fn fetch_binance_candles(http: &Client, pair: &str, anchor: u64) -> Option<Vec<(f64, f64)>> {
    // Check ban + weight before REST request (each kline = weight 5)
    if crate::engine::exchanges::binance::check_before_binance_rest().is_err() {
        return None;
    }
    // Throttle if weight > 75% — sleep to let window reset
    if crate::engine::exchanges::binance::binance_remaining_weight() < 600 {
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        if crate::engine::exchanges::binance::check_before_binance_rest().is_err() {
            return None;
        }
    }

    let (start, end) = closed_window_ms(anchor);
    let url = format!(
        "https://fapi.binance.com/fapi/v1/klines?symbol={pair}&interval=15m&startTime={start}&endTime={end}&limit=100"
    );
    let r = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => return None,
    };

    // Record response for weight tracking
    crate::engine::exchanges::binance::record_binance_response(
        r.status().as_u16(), r.headers(),
    );

    decode_klines(KlineSource::Binance, r).await
}

// ─── Bybit: fetch 15-min klines ───────────────────────────────────────────────

async fn fetch_bybit_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    let from = history_start(now_secs());
    let url = format!(
        "https://api.bybit.com/v5/market/kline?category=linear&symbol={}&interval=15&start={}&limit=100",
        pair, from * 1000
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v["result"]["list"].as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            // Bybit klines: [startTime, open, high, low, close, vol, turnover]
            let ts = c[0].as_str().and_then(|s| s.parse::<f64>().ok())? / 1000.0;
            let close = c[4].as_str().and_then(|s| s.parse().ok())?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum HistoryPriority {
    Other,
    Liquid,
    LotReady,
}

/// Rank whole symbols once, before any candle window is anchored. Turnover
/// can arrive before a usable quote or grid. Keep those symbols in the queue.
fn history_jobs(
    prices: &PriceMap,
    ctx: &EngineContext,
    ts: &shared::TechnicalSettings,
    profiles: &[shared::TradingSettings],
    now: i64,
    both_blocked: impl Fn(&str, i64) -> bool,
    early_only: bool,
) -> (Vec<(String, String)>, [usize; 3], Vec<String>) {
    if prices.len() < 2 {
        return (Vec::new(), [0; 3], Vec::new());
    }
    let mut symbols = std::collections::HashMap::<String, Vec<(String, shared::TickerData)>>::new();
    for venue in prices.iter() {
        for (pair, tick) in venue.value() {
            symbols.entry(pair.clone()).or_default()
                .push((venue.key().clone(), tick.clone()));
        }
    }
    let blacklist = ts.blacklist_vec();
    let mut groups = Vec::new();
    let mut counts = [0; 3];
    let mut viable = Vec::new();
    for (pair, mut venues) in symbols {
        // A Binance ticker collision does not exclude other venue combinations.
        if ctx.binance_tradifi(&pair, now) {
            venues.retain(|(venue, _)| venue != "binance");
        }
        if venues.len() < 2 {
            continue;
        }
        let blocked = blacklist.iter().any(|name| name.eq_ignore_ascii_case(&pair));
        let grid = |venue: &str| {
            crate::engine::specification::current_grid(ctx, &format!("{venue}:{pair}"), now)
        };
        let mut priority = HistoryPriority::Other;
        let mut possible = false;
        let mut score = f64::NEG_INFINITY;
        for (ex_a, a) in &venues {
            for (ex_b, b) in &venues {
                if ex_a == ex_b {
                    continue;
                }
                // The veto key uses canonical venue order. A symbol may
                // have more than two venues and needs only one open route.
                if ex_a < ex_b && !possible {
                    possible = !both_blocked(&format!("{pair}|{ex_a}|{ex_b}"), now);
                }
                let spread = (a.bid / b.ask - 1.0) * 100.0;
                let quoted = [a.bid, a.ask, b.bid, b.ask].into_iter()
                    .all(|v| v.is_finite() && v > 0.0)
                    && a.bid <= a.ask && b.bid <= b.ask
                    && spread.is_finite() && spread.abs() <= ts.spread_max;
                if quoted {
                    score = score.max(spread);
                }
                if blocked || (priority == HistoryPriority::LotReady && venues.len() == 2)
                    || ![(ex_a, a), (ex_b, b)].into_iter().all(|(ex, tick)| {
                        tick.vol.is_finite() && tick.vol > 0.0
                            && crate::state::turnover_is_fresh(ex, now, tick.volume_updated_ms)
                    })
                {
                    continue;
                }
                for p in profiles.iter().filter(|p| {
                    p.is_active && p.strategy_type == "ema"
                        && !p.disabled_exchanges.contains(ex_a) && !p.disabled_exchanges.contains(ex_b)
                        && a.vol.min(b.vol) >= p.min_volume_millions * 1_000_000.0
                }) {
                    priority = priority.max(HistoryPriority::Liquid);
                    if quoted && a.bid < a.ask && b.bid < b.ask
                        && spread >= 0.0 && spread <= p.max_entry_spread
                        && grid(ex_a).zip(grid(ex_b)).is_some_and(|(ga, gb)| {
                            crate::prewarm_quantity_at([a.bid, b.ask], p, &[ga, gb], ts, now).is_some()
                        })
                    {
                        priority = HistoryPriority::LotReady;
                        // Width may still exclude this route from the live EMA.
                        // Require a viable lot on these exact venues before
                        // considering any additional background downloads.
                        let at = (now / 1_000).max(0) as u64;
                        if a.last_updated.abs_diff(b.last_updated) <= 3
                            && [a, b].iter().all(|tick| tick.last_updated > 0
                                && tick.last_updated <= at && at - tick.last_updated <= ts.stale_secs.min(5))
                        {
                            let (left, right) = if ex_a < ex_b { (ex_a, ex_b) } else { (ex_b, ex_a) };
                            let key = format!("{pair}|{left}|{right}");
                            if !both_blocked(&key, now) {
                                viable.push(key);
                            }
                        }
                        break;
                    }
                }
            }
        }
        // Only advance work for viable lots. Never freeze the rest of the
        // queue on incomplete startup quotes from the first connected shards.
        if early_only && (priority != HistoryPriority::LotReady || !possible) {
            continue;
        }
        venues.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        counts[priority as usize] += 1;
        groups.push(((priority, possible), score, pair, venues));
    }
    groups.sort_unstable_by(|a, b| b.0.cmp(&a.0)
        .then_with(|| b.1.total_cmp(&a.1)).then_with(|| a.2.cmp(&b.2)));
    let jobs = groups.into_iter()
        .flat_map(|(_, _, pair, venues)| venues.into_iter().map(move |(venue, _)| (venue, pair.clone())))
        .collect();
    (jobs, counts, viable)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HistoryPass {
    Early,
    Initial,
    Retry,
}

async fn ordered_history_jobs(
    prices: &PriceMap,
    ctx: &EngineContext,
    settings: &RwLock<shared::TechnicalSettings>,
    profiles: &RwLock<Vec<shared::TradingSettings>>,
    pass: HistoryPass,
) -> (Vec<(String, String)>, Vec<String>) {
    loop {
        let early = pass == HistoryPass::Early;
        if early && !market_headroom(&ctx.l2_books, crate::engine::utils::now_ms()) {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            continue;
        }
        let ts = settings.read().await.clone();
        let active = profiles.read().await.clone();
        let (jobs, counts, viable) = history_jobs(
            prices, ctx, &ts, &active, crate::engine::utils::now_ms(),
            crate::spreads::crossings::both_directions_blocked, early,
        );
        if pass == HistoryPass::Retry {
            return (jobs, viable);
        }
        if early {
            if !jobs.is_empty() && market_headroom(&ctx.l2_books, crate::engine::utils::now_ms()) {
                return (jobs, viable);
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            continue;
        }
        if !jobs.is_empty() {
            info!(
                "[ema_warmup] Starting EMA warmup: fetching candles for {} unique (exchange, pair) combos (tau={}s), symbols LotReady={} Liquid={} Other={}",
                jobs.len(), ts.ema_tau_secs, counts[HistoryPriority::LotReady as usize],
                counts[HistoryPriority::Liquid as usize], counts[HistoryPriority::Other as usize]
            );
            return (jobs, viable);
        }
        // No requests have started. A late collector should not have to
        // wait for the ten-minute retry round. Poll only local state.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

// A failed first download or late listing may have no live EMA entry.
// Keep existing retries and add only actionable missing or expired routes.
fn history_retry_keys(viable: Vec<String>, now: f64) -> Vec<String> {
    let mut keys = unverified_ema_keys();
    keys.extend(viable.into_iter().filter(|key| !history_is_current(key, now)));
    keys
}

// Jobs for each symbol are adjacent and its venues sorted canonically.
// Retain each requested combination still present on both venues once.
fn retry_routes(
    jobs: &[(String, String)],
    unverified: Vec<String>,
) -> Vec<(String, String, String)> {
    let keys: std::collections::HashSet<_> = unverified.into_iter().collect();
    let mut routes = Vec::new();
    for group in jobs.chunk_by(|a, b| a.1 == b.1) {
        for (i, (a, pair)) in group.iter().enumerate() {
            for (b, _) in &group[i + 1..] {
                if keys.contains(&format!("{pair}|{a}|{b}")) {
                    routes.push((pair.clone(), a.clone(), b.clone()));
                }
            }
        }
    }
    routes
}

// A second snapshot can add symbols or venues. Never repeat a venue
// download, even after an error, or move its peer across a candle boundary.
#[derive(Default)]
struct HistoryQueue {
    scheduled: std::collections::HashSet<(String, String)>,
    anchors: std::collections::HashMap<String, u64>,
}

impl HistoryQueue {
    fn anchored_jobs<'a>(
        &'a mut self,
        jobs: Vec<(String, String)>,
        mut clock: impl FnMut() -> u64 + 'a,
    ) -> impl Iterator<Item = (String, String, u64)> + 'a {
        jobs.into_iter().filter_map(move |job| {
            if !self.scheduled.insert(job.clone()) {
                return None;
            }
            let (venue, pair) = job;
            let anchor = *self.anchors.entry(pair.clone()).or_insert_with(&mut clock);
            Some((venue, pair, anchor))
        })
    }
}

async fn seed_route(
    pair: &str,
    a: &str,
    candles_a: &[(f64, f64)],
    b: &str,
    candles_b: &[(f64, f64)],
    settings: &RwLock<shared::TechnicalSettings>,
    rejected: &mut HistoryRejections,
) -> usize {
    if a == b || candles_a.is_empty() || candles_b.is_empty() {
        return 0;
    }
    let (first, left, second, right) = if a < b {
        (a, candles_a, b, candles_b)
    } else {
        (b, candles_b, a, candles_a)
    };
    let Some(merged) = merge_candles(left, right) else {
        rejected.conflicting_closes += 1;
        return 0;
    };
    let history: Vec<_> = merged.into_iter()
        .filter(|&(_, x, y)| x > 0.0 && y > 0.0)
        .map(|(at, x, y)| (
            at, (x - y) / y * 100.0, (y - x) / x * 100.0,
            pair.to_owned(), first.to_owned(), second.to_owned(),
        )).collect();
    // Both venue downloads can outlive a settings refresh. Snapshot only at
    // the seed point and release the guard before touching the live EMA.
    let ts = settings.read().await.clone();
    warmup_with_diagnostics(&history, &ts, rejected)
}

#[derive(Default)]
struct SymbolHistory {
    venues: std::collections::HashMap<String, Vec<(f64, f64)>>,
}

impl SymbolHistory {
    async fn insert(
        &mut self,
        pair: &str,
        venue: String,
        candles: Vec<(f64, f64)>,
        settings: &RwLock<shared::TechnicalSettings>,
        rejected: &mut HistoryRejections,
    ) -> usize {
        if candles.is_empty() || self.venues.contains_key(&venue) {
            return 0;
        }
        let mut count = 0;
        for (other, rows) in &self.venues {
            count += seed_route(pair, &venue, &candles, other, rows, settings, rejected).await;
        }
        self.venues.insert(venue, candles);
        count
    }
}

pub async fn run(
    http: Client,
    prices: PriceMap,
    ctx: Arc<EngineContext>,
    settings: Arc<RwLock<shared::TechnicalSettings>>,
    profiles: Arc<RwLock<Vec<shared::TradingSettings>>>,
) {
    use futures_util::{stream, StreamExt};

    let started = std::time::Instant::now();
    let initial_at = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    let mut queue = HistoryQueue::default();
    let mut histories = std::collections::HashMap::<String, SymbolHistory>::new();
    let mut rejected = HistoryRejections::default();
    let (mut warmed, mut completed, mut empty, mut failed) = (0usize, 0usize, 0usize, 0usize);
    // Use the otherwise idle startup interval only for symbols already
    // ranked lot-ready on live metadata. The full pass still ranks from
    // fresh quotes at 15 s or later and shares the same two request slots.
    for pass in [HistoryPass::Early, HistoryPass::Initial] {
        let jobs = if pass == HistoryPass::Early {
            let Ok((jobs, _)) = tokio::time::timeout_at(
                initial_at, ordered_history_jobs(&prices, &ctx, &settings, &profiles, pass),
            ).await else {
                continue;
            };
            info!("[ema_warmup] Advancing {} venue jobs after {}ms",
                jobs.len(), started.elapsed().as_millis());
            jobs
        } else {
            tokio::time::sleep_until(initial_at).await;
            // One bounded wait even if a public stream stays offline.
            wait_for_market_headroom(&ctx.l2_books).await;
            ordered_history_jobs(&prices, &ctx, &settings, &profiles, pass).await.0
        };
        // Spawn lazily. Each slot covers one venue request including retries
        // and pacing. A stalled request cannot hold the other completed symbols.
        let mut pending = stream::iter(queue.anchored_jobs(jobs, now_secs))
            .map(|(venue, pair, anchor)| {
                let client = http.clone();
                tokio::spawn(async move {
                    let candles = fetch_candles_for_with_retry(&client, &venue, &pair, anchor).await;
                    (venue, pair, candles)
                })
            })
            .buffer_unordered(MAX_CONCURRENT);
        while let Some(result) = pending.next().await {
            completed += 1;
            let Ok((venue, pair, Some(candles))) = result else {
                failed += 1;
                continue;
            };
            if candles.is_empty() {
                empty += 1;
                continue;
            }
            let added = histories.entry(pair.clone()).or_default()
                .insert(&pair, venue, candles, &settings, &mut rejected).await;
            if added > 0 && warmed == 0 {
                info!("[ema_warmup] First verified history after {}ms and {} venue jobs",
                      started.elapsed().as_millis(), completed);
            }
            warmed += added;
        }
    }
    let paired: usize = histories.values().map(|h| {
        let n = h.venues.len();
        n * n.saturating_sub(1) / 2
    }).sum();
    drop(histories);
    info!("[ema_warmup] Coverage rejections {:?}", rejected);
    info!(
        "[ema_warmup] Warmed EMA for {} pair combinations from 24h history. Paired={} empty={} failed={} elapsed_ms={}",
        warmed, paired, empty, failed, started.elapsed().as_millis()
    );

    // Retry missing historical windows even after live EMA verification.
    // Ten minutes of ticks alone cannot establish directional persistence.
    let http2 = http.clone();
    let prices2 = prices.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(600)).await; // 10 min
            let verified = run_retry_unverified(&http2, &prices2, &ctx, &settings, &profiles).await;
            if verified > 0 {
                info!("[ema_warmup] 🔄 Background re-warmup verified {} new pair(s)", verified);
            }
        }
    });
}

/// Retry pairs in STRUCTURAL_EMA without validated candle history.
/// Called every 10 minutes so new listings get verified as candle data accumulates.
async fn run_retry_unverified(
    http: &Client,
    prices: &PriceMap,
    ctx: &EngineContext,
    settings: &Arc<RwLock<shared::TechnicalSettings>>,
    profiles: &RwLock<Vec<shared::TradingSettings>>,
) -> usize {
    // Share the bounded startup wait across this entire retry round.
    wait_for_market_headroom(&ctx.l2_books).await;
    let (jobs, viable) = ordered_history_jobs(prices, ctx, settings, profiles, HistoryPass::Retry).await;
    let now = crate::engine::utils::now_ms() as f64 / 1_000.0;
    let unverified = history_retry_keys(viable, now);
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT));
    let mut handles = Vec::new();

    for (pair, ex_a, ex_b) in retry_routes(&jobs, unverified) {
        // Acquire in queue order. Each spawned task runs independently and
        // releases its slot on completion, before we await the handles.
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let http = http.clone();
        let settings = Arc::clone(settings);
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let anchor = now_secs();
            let Some(candles_a) = fetch_candles_for_with_retry(&http, &ex_a, &pair, anchor).await
            else { return 0 };
            if candles_a.is_empty() { return 0; }
            let Some(candles_b) = fetch_candles_for_with_retry(&http, &ex_b, &pair, anchor).await
            else { return 0 };
            seed_route(
                &pair, &ex_a, &candles_a, &ex_b, &candles_b, &settings,
                &mut HistoryRejections::default(),
            ).await
        }));
    }

    let mut count = 0usize;
    for h in handles {
        if let Ok(n) = h.await { count += n; }
    }
    count
}

// ─── Toobit: fetch 15-min klines (Binance-compatible format) ──────────────────

async fn fetch_toobit_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    let from = history_start(now_secs());
    let url = format!(
        "https://api.toobit.com/quote/v1/klines?symbol={}&interval=15m&startTime={}&limit=100",
        pair,
        from * 1000
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v.as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    // Toobit klines = Binance format: [openTime, open, high, low, close, vol, ...]
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            let ts = c[0].as_f64()? / 1000.0;
            let close = c[4]
                .as_str()
                .and_then(|s| s.parse().ok())
                .or_else(|| c[4].as_f64())?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

// ─── AscendEX: fetch 15-min klines ───────────────────────────────────────────

async fn fetch_ascendex_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    // AscendEX symbol: BTCUSDT → BTC-PERP
    let sym = pair.replace("USDT", "-PERP");
    let from = history_start(now_secs()) * 1000;
    let to = now_secs() * 1000;
    let url = format!(
        "https://ascendex.com/api/pro/v1/barhist?symbol={}&interval=15&from={}&to={}",
        sym, from, to
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    // AscendEX response: { "code": 0, "data": [{ "m":"bar", "s":"BTC-PERP", "data": { "ts":..., "c":"...", ... } }, ...] }
    let arr = match v["data"].as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            let d = &c["data"];
            let ts = d["ts"].as_i64()? as f64 / 1000.0;
            let close = d["c"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .or_else(|| d["c"].as_f64())?;
            Some((ts, close))
        })
        .collect();
    Some(res)
}

// ─── BitMEX: fetch 5-min klines (no 15m available) ───────────────────────────

async fn fetch_bitmex_candles(http: &Client, pair: &str) -> Option<Vec<(f64, f64)>> {
    // BitMEX symbol: BTCUSDT → XBTUSDT (only for BTC)
    let sym = if pair.starts_with("BTC") {
        pair.replacen("BTC", "XBT", 1)
    } else {
        pair.to_string()
    };
    let start_time = chrono_format_secs(history_start(now_secs()));
    let url = format!(
        "https://www.bitmex.com/api/v1/trade/bucketed?binSize=5m&symbol={}&count=300&startTime={}&reverse=false",
        sym, start_time
    );
    let v: Value = match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return None,
        },
        _ => return None,
    };
    let arr = match v.as_array() {
        Some(a) => a,
        None => return Some(vec![]),
    };
    // BitMEX response: [{ "timestamp": "2026-...", "close": 65600.1, ... }]
    let res: Vec<(f64, f64)> = arr
        .iter()
        .filter_map(|c| {
            let ts_str = c["timestamp"].as_str()?;
            let ts = parse_iso_timestamp(ts_str)?;
            let close = c["close"].as_f64()?;
            if close <= 0.0 { return None; }
            Some((ts, close))
        })
        .collect();
    Some(res)
}

/// Format epoch secs as ISO 8601 string for BitMEX API
fn chrono_format_secs(secs: u64) -> String {
    // Simple ISO 8601 without chrono dependency
    let s = secs;
    let days = s / 86400;
    let rem = s % 86400;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let sec = rem % 60;
    // Epoch = 1970-01-01. Simple conversion for recent dates.
    let mut y = 1970i64;
    let mut d = days as i64;
    loop {
        let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
        let yd = if leap { 366 } else { 365 };
        if d < yd { break; }
        d -= yd;
        y += 1;
    }
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let mdays = [31, if leap {29} else {28}, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let mut mo = 0usize;
    for i in 0..12 {
        if d < mdays[i] { mo = i; break; }
        d -= mdays[i];
    }
    format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.000Z", y, mo + 1, d + 1, h, m, sec)
}

/// Parse ISO 8601 timestamp string to epoch seconds
fn parse_iso_timestamp(s: &str) -> Option<f64> {
    // Expected: "2026-06-17T07:00:00.000Z"
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let mo: i64 = s.get(5..7)?.parse().ok()?;
    let d: i64 = s.get(8..10)?.parse().ok()?;
    let h: i64 = s.get(11..13)?.parse().ok()?;
    let mi: i64 = s.get(14..16)?.parse().ok()?;
    let sec: i64 = s.get(17..19)?.parse().ok()?;

    // Days from epoch to year start
    let mut days: i64 = 0;
    for yr in 1970..y {
        let leap = yr % 4 == 0 && (yr % 100 != 0 || yr % 400 == 0);
        days += if leap { 366 } else { 365 };
    }
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let mdays = [31, if leap {29} else {28}, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    for i in 0..(mo - 1) as usize {
        days += mdays[i];
    }
    days += d - 1;

    Some((days * 86400 + h * 3600 + mi * 60 + sec) as f64)
}

// ─── Dispatch to the right exchange API ──────────────────────────────────────

async fn fetch_candles_for(
    http: &Client,
    exchange: &str,
    pair: &str,
    anchor: u64,
) -> Option<Vec<(f64, f64)>> {
    let requested_at = if matches!(exchange, "binance" | "kucoin") { anchor } else { now_secs() };
    let mut candles = match exchange {
        "gate" => fetch_gate_candles(http, pair).await,
        "kucoin" => fetch_kucoin_candles(http, pair, requested_at).await,
        "htx" => fetch_htx_candles(http, pair).await,
        "binance" => fetch_binance_candles(http, pair, requested_at).await,
        "bybit" => fetch_bybit_candles(http, pair).await,
        "bingx" => fetch_bingx_candles(http, pair).await,
        "bitget" => fetch_bitget_candles(http, pair).await,
        "xt" => fetch_xt_candles(http, pair).await,
        "toobit" => fetch_toobit_candles(http, pair).await,
        "ascendex" => fetch_ascendex_candles(http, pair).await,
        "bitmex" => fetch_bitmex_candles(http, pair).await,
        _ => Some(vec![]),
    }?;
    normalize_candles(exchange, &mut candles, requested_at);
    Some(candles)
}

async fn fetch_candles_for_with_retry(
    http: &Client,
    exchange: &str,
    pair: &str,
    anchor: u64,
) -> Option<Vec<(f64, f64)>> {
    // Limited retries to avoid semaphore deadlocks during API rate limits or IP bans.
    for attempt in 1..=3 {
        if exchange == "kucoin" && !kucoin_history_ready().await {
            return None;
        }
        if let Some(res) = fetch_candles_for(http, exchange, pair, anchor).await {
            // Apply the same per-venue pacing on startup and retries, even
            // between exchanges under one permit. Errors back off longer.
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            return Some(res);
        }
        // Back off on transport, throttling and payload failures.
        tokio::time::sleep(std::time::Duration::from_millis(500 * attempt)).await;
    }
    None
}

// ─── Merge at identical 15-minute close times ──────────────────

fn unique_closes(candles: &[(f64, f64)]) -> Option<std::collections::BTreeMap<i64, f64>> {
    let mut closes = std::collections::BTreeMap::new();
    for &(stamp, price) in candles {
        let seconds = stamp as i64;
        if stamp != seconds as f64
            || closes.insert(seconds, price).is_some_and(|previous| previous != price)
        {
            return None;
        }
    }
    Some(closes)
}

fn merge_candles(a: &[(f64, f64)], b: &[(f64, f64)]) -> Option<Vec<(f64, f64, f64)>> {
    // Validate each venue before taking the intersection. A conflicting
    // duplicate must invalidate the route even if its peer missed that close.
    let left = unique_closes(a)?;
    let right = unique_closes(b)?;
    Some(left.into_iter()
        .filter_map(|(stamp, pa)| right.get(&stamp).map(|pb| (stamp as f64, pa, *pb)))
        .collect())
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_history_respects_kucoin_reset_only_when_throttled() {
        let mut h = reqwest::header::HeaderMap::new();
        let limited = StatusCode::TOO_MANY_REQUESTS;
        assert_eq!(kucoin_history_pause_ms(limited, &h, false), 30_000);
        assert_eq!(kucoin_history_pause_ms(StatusCode::OK, &h, true), 30_000);
        h.insert("gw-ratelimit-reset", "1723".parse().unwrap());
        assert_eq!(kucoin_history_pause_ms(StatusCode::OK, &h, false), 0);
        assert_eq!(kucoin_history_pause_ms(limited, &h, false), 1723);
        assert_eq!(kucoin_history_pause_ms(StatusCode::OK, &h, true), 1723);
        h.insert(reqwest::header::RETRY_AFTER, "45".parse().unwrap());
        assert_eq!(kucoin_history_pause_ms(limited, &h, false), 45_000);
        assert_eq!(kucoin_history_pause_ms(StatusCode::FORBIDDEN, &h, false), 300_000);
    }

    #[test]
    fn kline_failures_are_retryable_even_with_plausible_prices() {
        use serde_json::json;
        use KlineSource::*;
        let rows: Vec<_> = (1..=97).map(|i| json!([i * 900_000, 1, 1, 1, 1, 0])).collect();
        let valid = json!({"code": "200000", "data": rows});
        let ok = StatusCode::OK;
        for (venue, body) in [(KuCoin, &valid), (Binance, &valid["data"])] {
            assert_eq!(parse_klines(venue, ok, body).unwrap().len(), 97);
            assert!(parse_klines(venue, StatusCode::PARTIAL_CONTENT, body).is_none());
            assert!(parse_klines(venue, StatusCode::TOO_MANY_REQUESTS, body).is_none());
            assert!(parse_klines(venue, ok, &json!({"code":"500000"})).is_none());
        }
        for bad in [
            json!({"code": "500000", "data": rows}), json!({"data": rows}),
            json!({"code": 200000, "data": rows}), json!({"code":"200000", "data":null}),
        ] {
            assert!(parse_klines(KuCoin, ok, &bad).is_none());
        }
        assert_eq!(parse_klines(Binance, ok, &json!([])), Some(vec![]));
        assert_eq!(parse_klines(KuCoin, ok, &json!({"code":"200000", "data":[]})), Some(vec![]));
    }

    #[test]
    fn malformed_kline_cannot_be_dropped_next_to_a_valid_close() {
        use serde_json::json;
        use KlineSource::*;
        let good = json!([900000, 1, 1, 1, 1.25, 0]);
        let text = json!([900000, 1, 1, 1, "1.25", 0]);
        let ok = StatusCode::OK;
        assert_eq!(parse_klines(Binance, ok, &json!([text])), Some(vec![(900.0, 1.25)]));
        assert!(parse_klines(KuCoin, ok, &json!({"code":"200000","data":[text]})).is_none());
        for bad in [
            json!([900000]), json!([900001, 1, 1, 1, 1.25]), json!([0, 1, 1, 1, 1]),
            json!([900000, 1, 1, 1, "NaN"]), json!([900000, 1, 1, 1, 0]),
            json!([900000, 1, 1, 1, null]), json!(null),
        ] {
            let rows = json!([good, bad]);
            assert!(parse_klines(Binance, ok, &rows).is_none());
            assert!(parse_klines(KuCoin, ok, &json!({"code":"200000", "data":rows})).is_none());
        }
    }

    #[test]
    fn early_history_needs_fresh_headroom_on_both_venues() {
        let books = L2OrderbookMap::default();
        let put = |key: &str, updated_ms| {
            books.insert(key.into(), crate::state::L2Snapshot {
                bids: vec![(99.0, 1.0)], asks: vec![(100.0, 2.0)],
                updated_ms, received_ms: updated_ms, ..Default::default()
            });
        };
        put("binance:BTCUSDT", 10_000);
        assert!(!market_headroom(&books, 10_000));
        put("kucoin:BTCUSDT", 9_249);
        assert!(!market_headroom(&books, 10_000));
        put("kucoin:BTCUSDT", 9_250);
        assert!(market_headroom(&books, 10_000));
        let key = "kucoin:BTCUSDT";
        for received in [0, 9_249, 10_001] {
            books.get_mut(key).unwrap().received_ms = received;
            assert!(!market_headroom(&books, 10_000));
        }
        put(key, 10_000);
        books.get_mut(key).unwrap().bids.clear();
        assert!(!market_headroom(&books, 10_000));
        put(key, 10_000);
        assert!(market_headroom(&books, 10_000));
        put("binance:BTCUSDT", 10_001);
        assert!(!market_headroom(&books, 10_000));
        put("binance:BTCUSDT", 9_249);
        assert!(!market_headroom(&books, 10_000));
    }

    #[tokio::test]
    async fn an_empty_start_waits_locally_for_the_first_shared_symbol() {
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let settings = RwLock::new(shared::TechnicalSettings::default());
        let profiles = RwLock::new(Vec::new());
        let add = |venue: &str| {
            prices.entry(venue.to_owned()).or_default()
                .insert("LATE".into(), shared::TickerData::default());
        };
        add("binance");
        assert!(ordered_history_jobs(&prices, &ctx, &settings, &profiles, HistoryPass::Retry).await.0.is_empty());
        let initial = ordered_history_jobs(&prices, &ctx, &settings, &profiles, HistoryPass::Initial);
        tokio::pin!(initial);
        assert!(futures_util::poll!(initial.as_mut()).is_pending());
        add("kucoin");
        let (jobs, _) = tokio::time::timeout(std::time::Duration::from_secs(5), initial).await.unwrap();
        assert_eq!(jobs, [
            ("binance".to_owned(), "LATE".to_owned()),
            ("kucoin".to_owned(), "LATE".to_owned()),
        ]);
    }

    #[test]
    fn history_excludes_only_fresh_binance_tradifi_legs_including_on_retry() {
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let ts = shared::TechnicalSettings::default();
        for pair in ["ONLYUSDT", "MOREUSDT", "COLDUSDT"] {
            for venue in ["binance", "kucoin"] {
                prices.entry(venue.into()).or_default()
                    .insert(pair.into(), shared::TickerData::default());
            }
        }
        prices.entry("gate".into()).or_default()
            .insert("MOREUSDT".into(), shared::TickerData::default());
        for pair in ["ONLYUSDT", "MOREUSDT"] {
            ctx.binance_tradifi_ms.insert(pair.into(), 1_000);
        }
        let schedule = |now| history_jobs(&prices, &ctx, &ts, &[], now, |_, _| false, false);
        let (jobs, counts, _) = schedule(601_000);
        assert_eq!(counts, [2, 0, 0]);
        let labels: Vec<_> = jobs.iter().map(|(ex, pair)| format!("{ex}:{pair}")).collect();
        assert_eq!(labels, [
            "binance:COLDUSDT", "kucoin:COLDUSDT", "gate:MOREUSDT", "kucoin:MOREUSDT",
        ]);
        let retry = retry_routes(&jobs, vec![
            "ONLYUSDT|binance|kucoin".into(), "MOREUSDT|binance|gate".into(),
            "MOREUSDT|gate|kucoin".into(),
        ]);
        assert_eq!(retry, [("MOREUSDT".to_owned(), "gate".to_owned(), "kucoin".to_owned())]);
        let (jobs, counts, _) = schedule(601_001);
        assert_eq!(counts, [3, 0, 0]);
        assert_eq!(jobs.len(), 7);
    }

    #[test]
    fn history_priority_groups_all_shared_venues_and_keeps_unpriced_symbols() {
        let prices = PriceMap::default();
        for (ex, pair, bid, ask) in [
            ("kucoin", "NEAR", 102.0, 102.02),
            ("binance", "NEAR", 100.0, 100.02),
            ("gate", "NEAR", 100.0, 100.02),
            ("binance", "SMALL", 101.0, 101.1),
            ("kucoin", "SMALL", 100.0, 100.1),
            ("kucoin", "OUTLIER", 1000.0, 1001.0),
            ("binance", "OUTLIER", 1.0, 1.01),
            ("binance", "COLD", f64::NAN, 1.0),
            ("kucoin", "COLD", 1.0, 1.01),
            ("binance", "ALONE", 100.0, 101.0),
        ] {
            prices.entry(ex.to_owned()).or_default().insert(pair.to_owned(), shared::TickerData {
                bid, ask, ..Default::default()
            });
        }
        let ts = shared::TechnicalSettings { spread_max: 5.0, ..Default::default() };
        let (jobs, counts, _) = history_jobs(&prices, &EngineContext::default(), &ts, &[], 1_000, |_, _| false, false);
        assert_eq!(counts, [4, 0, 0]); // Four shared symbols across nine venue jobs.
        let labels: Vec<_> = jobs.iter().map(|(ex, pair)| format!("{ex}:{pair}")).collect();
        assert_eq!(labels, [
            "binance:NEAR", "gate:NEAR", "kucoin:NEAR", "binance:SMALL", "kucoin:SMALL",
            "binance:COLD", "kucoin:COLD", "binance:OUTLIER", "kucoin:OUTLIER",
        ]);
        let routes = retry_routes(&jobs, vec![
            "SMALL|binance|kucoin".into(), "ALONE|binance|kucoin".into(),
            "NEAR|gate|kucoin".into(), "NEAR|binance|kucoin".into(),
        ]);
        let labels: Vec<_> = routes.iter().map(|(pair, a, b)| format!("{pair}|{a}|{b}")).collect();
        assert_eq!(labels, ["NEAR|binance|kucoin", "NEAR|gate|kucoin", "SMALL|binance|kucoin"]);
    }

    #[test]
    fn history_order_prefers_active_liquid_lots_without_dropping_other_symbols() {
        let now = 1_000_000;
        let ctx = EngineContext::default();
        let prices = PriceMap::default();
        let ts = shared::TechnicalSettings { blacklist: "blocked".into(), ..Default::default() };
        let profile = shared::TradingSettings {
            is_active: true, trade_volume: 6.0, min_volume_millions: 0.5, ..Default::default()
        };
        for (pair, bid) in [
            ("BLOCKED", 1.06), ("STALE", 1.05), ("THIN", 1.04), ("LARGE", 1.03),
            ("READY", 1.02), ("SMALL", 1.01), ("COLD", 0.0),
        ] {
            for ex in ["binance", "kucoin"] {
                let (bid, ask) = if ex == "kucoin" { (bid, bid + 0.001) } else { (0.999, 1.0) };
                let tick = shared::TickerData {
                    bid, ask,
                    last_updated: (now / 1_000) as u64,
                    vol: if pair == "THIN" && ex == "binance" { 499_999.0 } else { 500_000.0 },
                    volume_updated_ms: now - if ex == "binance" { 630_000 }
                        else if pair == "STALE" { 150_001 } else { 150_000 },
                    ..Default::default()
                };
                prices.entry(ex.into()).or_default().insert(pair.into(), tick);
                let key = format!("{ex}:{pair}");
                let step = if pair == "LARGE" && ex == "kucoin" { 10.0 } else { 1.0 };
                ctx.specifications.insert(key.clone(), crate::engine::specification::Specification {
                    fetched_ms: now, quantity_step: step, price_tick: 0.001,
                    min_quantity: step, max_quantity: 100.0, min_notional: 0.0,
                });
                ctx.multipliers.insert(key.clone(), step);
                ctx.tick_sizes.insert(key, 0.001);
            }
        }
        let order = |profiles: &[shared::TradingSettings]| {
            let (jobs, counts, _) = history_jobs(&prices, &ctx, &ts, profiles, now, |_, _| false, false);
            let pairs = jobs.chunks(2).map(|jobs| {
                assert_eq!(jobs[0].0, "binance");
                assert_eq!(jobs[1].0, "kucoin");
                assert_eq!(jobs[0].1, jobs[1].1);
                jobs[0].1.clone()
            }).collect::<Vec<_>>();
            (pairs, counts)
        };
        let disabled = shared::TradingSettings {
            trade_volume: 10.0, disabled_exchanges: vec!["kucoin".into()], ..profile.clone()
        };
        let inactive = shared::TradingSettings { trade_volume: 10.0, is_active: false, ..profile.clone() };
        assert_eq!(order(&[inactive.clone(), disabled.clone()]), order(&[]));
        let larger = shared::TradingSettings { is_active: true, ..inactive.clone() };
        let (pairs, counts) = order(&[inactive, disabled, profile.clone()]);
        assert_eq!(pairs, ["READY", "SMALL", "LARGE", "COLD", "BLOCKED", "STALE", "THIN"]);
        assert_eq!(counts, [3, 2, 2]);
        // Defer only within the same group, even when a lower group has
        // an open direction and a much larger spread.
        let (ordered, after, viable) = history_jobs(
            &prices, &ctx, &ts, std::slice::from_ref(&profile), now, |key, at| {
                assert_eq!(at, now);
                matches!(key, "READY|binance|kucoin" | "LARGE|binance|kucoin" | "BLOCKED|binance|kucoin")
            }, false,
        );
        assert_eq!(after, counts);
        assert_eq!(viable, ["SMALL|binance|kucoin"]);
        let (early, early_counts, _) = history_jobs(
            &prices, &ctx, &ts, std::slice::from_ref(&profile), now,
            |key, _| key == "READY|binance|kucoin", true,
        );
        assert_eq!(early_counts, [0, 0, 1]);
        assert_eq!(early, [
            ("binance".to_owned(), "SMALL".to_owned()),
            ("kucoin".to_owned(), "SMALL".to_owned()),
        ]);
        let symbols: Vec<_> = ordered.chunks(2).map(|pair| pair[0].1.as_str()).collect();
        assert_eq!(symbols, ["SMALL", "READY", "COLD", "LARGE", "STALE", "THIN", "BLOCKED"]);
        let retry = retry_routes(&ordered, vec![
            "LARGE|binance|kucoin".into(), "READY|binance|kucoin".into(),
            "SMALL|binance|kucoin".into(),
        ]);
        assert_eq!(retry.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(), ["SMALL", "READY", "LARGE"]);
        assert_eq!(order(&[profile.clone(), larger]).0[0], "LARGE");
        ctx.specifications.remove("binance:READY");
        prices.get_mut("kucoin").unwrap().get_mut("SMALL").unwrap().last_updated -= 6;
        let (_, _, viable) = history_jobs(
            &prices, &ctx, &ts, std::slice::from_ref(&profile), now, |_, _| false, false,
        );
        assert!(viable.is_empty());
        assert_eq!(order(&[profile]).0[0], "SMALL");
    }

    #[tokio::test]
    async fn retry_recovers_a_missing_route_and_skips_it_until_history_expires() {
        let pair = "TESTLATECANDLEPAIRUSDT";
        let key = format!("{pair}|binance|kucoin");
        let jobs = vec![("binance".into(), pair.into()), ("kucoin".into(), pair.into())];
        let pending = |at| retry_routes(&jobs, history_retry_keys(vec![key.clone(), key.clone()], at));
        let end = now_secs() / CANDLE_SECS * CANDLE_SECS;
        let candles = |price| (0..97).rev()
            .map(|i| ((end - i * CANDLE_SECS) as f64, price)).collect::<Vec<_>>();
        let settings = RwLock::new(shared::TechnicalSettings::default());
        let mut rejected = HistoryRejections::default();
        let left = candles(101.0);
        assert_eq!(seed_route(pair, "binance", &left, "kucoin", &[], &settings, &mut rejected).await, 0);
        assert!(!unverified_ema_keys().contains(&key));
        assert_eq!(pending(end as f64).len(), 1);
        assert!(!history_is_current(&key, end as f64));
        assert_eq!(seed_route(pair, "binance", &left, "kucoin", &candles(100.0), &settings, &mut rejected).await, 1);
        assert!(pending(end as f64 + 1_800.0).is_empty());
        assert_eq!(pending(end as f64 + 1_801.0).len(), 1);
        assert!(pending(end as f64).is_empty());
    }

    #[tokio::test]
    async fn a_completed_route_seeds_before_a_third_venue_finishes() {
        let pair = "TESTEARLYHISTORYUSDT";
        let ts = shared::TechnicalSettings { ema_tau_secs: 1200.0, ..Default::default() };
        let settings = RwLock::new(ts.clone());
        let end = now_secs() / CANDLE_SECS * CANDLE_SECS;
        let candles = |price| (0..97).rev()
            .map(|i| ((end - i * CANDLE_SECS) as f64, price)).collect::<Vec<_>>();
        let mut ready = SymbolHistory::default();
        let mut rejected = HistoryRejections::default();
        assert_eq!(ready.insert(pair, "kucoin".into(), candles(100.0), &settings, &mut rejected).await, 0);
        assert_eq!(ready.insert(pair, "binance".into(), candles(102.0), &settings, &mut rejected).await, 1);
        assert_eq!(ready.insert(pair, "binance".into(), candles(99.0), &settings, &mut rejected).await, 0);
        assert_eq!(ready.insert(pair, "gate".into(), vec![], &settings, &mut rejected).await, 0);
        assert_eq!(ready.insert(pair, "gate".into(), candles(101.0), &settings, &mut rejected).await, 2);
        let prices = PriceMap::default();
        for (venue, bid, ask) in [("binance", 101.9, 102.0), ("kucoin", 99.9, 100.0)] {
            prices.entry(venue.to_owned()).or_default().insert(pair.to_owned(), shared::TickerData {
                bid, ask, price: (bid + ask) / 2.0, vol: 2_000_000.0, last_updated: now_secs(),
                volume_updated_ms: crate::engine::utils::now_ms(),
                ..Default::default()
            });
        }
        let rows = crate::spreads::compute_spreads(
            &prices, 0.0, &ts, &crate::state::EngineContext::default(),
        );
        assert_eq!(rows.len(), 1);
        assert!(rows[0].structural_verified);
        assert_eq!(rows[0].direction, "binance>kucoin");
        assert!(rows[0].structural_min > 0.0);
        // Reversing the fetch order must target the already verified key.
        assert_eq!(seed_route(pair, "kucoin", &candles(100.0), "binance", &candles(102.0), &settings, &mut rejected).await, 0);
        let mut gap = candles(103.0);
        gap.drain(30..46);
        assert_eq!(ready.insert(pair, "other".into(), gap, &settings, &mut rejected).await, 0);
        assert_eq!(rejected.already_loaded, 1);
        assert_eq!(rejected.short_window, 0);
        assert_eq!(rejected.internal_gap, 3);
        let mut bad = candles(100.0);
        bad.push((bad[0].0, 99.0));
        assert_eq!(ready.insert(pair, "bad".into(), bad, &settings, &mut rejected).await, 0);
        assert_eq!(rejected.conflicting_closes, 4);
    }

    #[tokio::test]
    async fn a_settings_refresh_between_venues_controls_the_seed() {
        let pair = "TESTREFRESHEDTAUUSDT";
        let settings = Arc::new(RwLock::new(shared::TechnicalSettings {
            ema_tau_secs: 86_400.0,
            ..Default::default()
        }));
        let worker = Arc::clone(&settings);
        let end = now_secs() / CANDLE_SECS * CANDLE_SECS;
        let left: Vec<_> = (0..97).rev()
            .map(|i| ((end - i * CANDLE_SECS) as f64, if i == 0 { 102.0 } else { 100.5 }))
            .collect();
        let right = left.iter().map(|&(stamp, _)| (stamp, 100.0)).collect();
        let mut ready = SymbolHistory::default();
        let mut rejected = HistoryRejections::default();
        assert_eq!(ready.insert(pair, "binance".into(), left, &worker, &mut rejected).await, 0);
        settings.write().await.ema_tau_secs = 120.0;
        assert_eq!(ready.insert(pair, "kucoin".into(), right, &worker, &mut rejected).await, 1);
        let ts = settings.try_read().unwrap().clone();
        let prices = PriceMap::default();
        for (venue, bid) in [("binance", 102.0), ("kucoin", 100.0)] {
            prices.entry(venue.into()).or_default().insert(pair.into(), shared::TickerData {
                bid, ask: bid + 0.001, price: bid, vol: 2_000_000.0, last_updated: now_secs(),
                volume_updated_ms: crate::engine::utils::now_ms(),
                ..Default::default()
            });
        }
        let rows = crate::spreads::compute_spreads(
            &prices, 0.0, &ts, &crate::state::EngineContext::default(),
        );
        assert_eq!(rows.len(), 1);
        // The last close changed from 0.5% to 2%. A 24h tau would stay below 0.6%.
        assert!(rows[0].structural_spread > 1.99);
    }

    #[test]
    fn duplicate_closes_are_checked_before_intersecting_venues() {
        let a = [(900.0, 10.0), (1800.0, 11.0), (900.0, 10.0)];
        let b = [(1800.0, 20.0), (1800.0, 20.0), (900.0, 19.0)];
        assert_eq!(merge_candles(&a, &b), Some(vec![(900.0, 10.0, 19.0), (1800.0, 11.0, 20.0)]));
        for reversed in [false, true] {
            let mut bad = [(900.0, 10.0), (1800.0, 11.0), (900.0, 12.0)];
            if reversed {
                bad.reverse();
            }
            for other in [&b[..], &b[..1]] {
                assert!(merge_candles(&bad, other).is_none());
                assert!(merge_candles(other, &bad).is_none());
            }
        }
    }

    #[test]
    fn invalid_price_cannot_hide_a_conflicting_close() {
        let mut rows = vec![(0.0, 10.0), (900.0, 11.0), (0.0, 0.0)];
        normalize_candles("kucoin", &mut rows, 1800);
        assert!(rows.is_empty());
        let mut rows = vec![(0.0, 10.0), (900.0, 0.0)];
        normalize_candles("kucoin", &mut rows, 1800);
        assert_eq!(rows, [(900.0, 10.0)]);
    }

    #[test]
    fn first_fetch_slot_fixes_the_closed_window_for_each_symbol() {
        let boundary = 1_800_000_000u64;
        let now = std::cell::Cell::new(boundary - 2);
        let mut queue = HistoryQueue::default();
        let mut jobs = queue.anchored_jobs(vec![
            ("binance".into(), "A".into()),
            ("kucoin".into(), "A".into()),
            ("binance".into(), "B".into()),
            ("kucoin".into(), "B".into()),
        ], || now.get());
        now.set(boundary - 1);
        let (_, _, first) = jobs.next().unwrap();
        assert_eq!(first, boundary - 1);
        now.set(boundary);
        assert_eq!(jobs.next().unwrap().2, first);
        let (_, _, second) = jobs.next().unwrap();
        assert_eq!(second, boundary);
        now.set(boundary + 30);
        assert_eq!(jobs.next().unwrap().2, second);
        drop(jobs);
        // The full snapshot reorders A, adds a late venue and a new pair.
        let later = queue.anchored_jobs(vec![
            ("kucoin".into(), "A".into()),
            ("binance".into(), "A".into()),
            ("gate".into(), "A".into()),
            ("kucoin".into(), "C".into()),
        ], || now.get()).collect::<Vec<_>>();
        assert_eq!(later, [
            ("gate".to_owned(), "A".to_owned(), first),
            ("kucoin".to_owned(), "C".to_owned(), boundary + 30),
        ]);
        for (anchor, close) in [(first, boundary - CANDLE_SECS), (second, boundary)] {
            let (start_ms, end_ms) = closed_window_ms(anchor);
            assert_eq!(start_ms, (close - LOOKBACK_SECS - CANDLE_SECS) * 1_000);
            assert_eq!(end_ms, close * 1_000 - 1);
        }
    }

    #[test]
    fn shared_window_preserves_the_eightieth_close_across_a_quarter_hour() {
        let boundary = 1_800_000_000u64;
        let anchor = boundary - 1;
        let opens = |at| {
            let (start, end) = closed_window_ms(at);
            (start..=end).step_by((CANDLE_SECS * 1_000) as usize)
        };
        // Seventeen isolated missing candles still meet the 30-minute gap limit.
        let mut left: Vec<_> = opens(anchor).enumerate()
            .filter(|(i, _)| !(2..=34).contains(i) || *i % 2 != 0)
            .map(|(_, ms)| (ms as f64 / 1_000.0, 102.0))
            .collect();
        normalize_candles("binance", &mut left, anchor);
        let merged = |at| {
            let mut right: Vec<_> = opens(at).map(|ms| (ms as f64 / 1_000.0, 100.0)).collect();
            normalize_candles("kucoin", &mut right, at);
            merge_candles(&left, &right).unwrap()
        };
        assert_eq!(merged(boundary).len(), 79);
        let matched = merged(anchor);
        assert_eq!(matched.len(), 80);
        assert_eq!(matched[79].0 - matched[0].0, LOOKBACK_SECS as f64);
        assert!(matched.windows(2).all(|rows| rows[1].0 - rows[0].0 <= 1_800.0));
    }

    #[test]
    fn history_uses_closed_candles_for_a_full_day() {
        let now = 1_800_000_123;
        let start = history_start(now);
        let mut candles: Vec<_> = (start..=now)
            .step_by(CANDLE_SECS as usize)
            .map(|open| (open as f64, 1.0))
            .collect();
        candles.push((f64::NAN, 1.0));
        normalize_candles("kucoin", &mut candles, now);
        assert_eq!(candles.len(), 97);
        assert_eq!(candles[96].0 - candles[0].0, LOOKBACK_SECS as f64);
        assert_eq!(candles[96].0, (now - now % CANDLE_SECS) as f64);
    }

    #[test]
    fn only_equal_closes_are_joined_across_venues() {
        let now = 1_800_000_123;
        let end = (now - now % CANDLE_SECS) as f64;
        let mut bitmex = vec![(end - 300.0, 9.0), (end, 10.0), (end + 300.0, 11.0)];
        normalize_candles("bitmex", &mut bitmex, now);
        assert_eq!(bitmex, vec![(end, 10.0)]);
        for venue in [
            "gate", "kucoin", "htx", "binance", "bybit", "bingx", "bitget", "xt", "toobit",
            "ascendex",
        ] {
            let mut rows = vec![(end - 900.0, 10.1), (end - 600.0, 9.9), (end, 10.2)];
            normalize_candles(venue, &mut rows, now);
            assert_eq!(rows, vec![(end, 10.1)]);
            assert_eq!(merge_candles(&rows, &bitmex), Some(vec![(end, 10.1, 10.0)]));
        }
    }

    #[test]
    fn warmup_and_execution_use_the_same_kucoin_contract() {
        use crate::engine::exchanges::kucoin::managed_kucoin_symbol;
        assert_eq!(managed_kucoin_symbol("BTCUSDT"), "XBTUSDTM");
        assert_eq!(managed_kucoin_symbol("ETHUSDT"), "ETHUSDTM");
    }
}
