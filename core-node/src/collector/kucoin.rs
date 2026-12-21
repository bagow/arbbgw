//! KuCoin Futures WebSocket collector
use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{
    atomic::{AtomicU64, Ordering as AtomicOrdering},
    OnceLock,
};
use std::time::{Duration, Instant};
use tokio_tungstenite::{
    client_async_tls, connect_async_tls_with_config, tungstenite::Message,
};
use tracing::{info, warn};

use crate::engine::utils::kucoin_usdt_pair;
use crate::state::{EngineContext, L2OrderbookMap, L2Snapshot, PriceMap, TickerData, UpdateSignal};

// Shared by Classic L1/depth, Pro depth and REST prewarm. A per-connection
// timestamp cannot order updates from the other publishers or survive reconnects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TickerSource {
    L1(i64),
    Depth,
    Pro(i64),
}

static TICKER_SOURCES: OnceLock<dashmap::DashMap<String, (i64, TickerSource)>> = OnceLock::new();
static PRO_DEPTH_SNAPSHOTS_ACCEPTED: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_SNAPSHOTS_WITH_OLD_MATCHING_TIME: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_LAST_SNAPSHOT_LATENCY_MS: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_MAX_SNAPSHOT_LATENCY_MS: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_WARM_REUSES: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_SUBSCRIBED: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_WAITING_BASES: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_RESUBSCRIPTIONS: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_WITHDRAWALS: AtomicU64 = AtomicU64::new(0);
static PRO_DEPTH_TICKER_WITHDRAWALS: AtomicU64 = AtomicU64::new(0);
const PRO_DEPTH_BASE_TIMEOUT: Duration = Duration::from_secs(10);
const PRO_DEPTH_RETRY_PER_SYMBOL: Duration = Duration::from_secs(30);
const PRO_DEPTH_RETRY_PER_SESSION: Duration = Duration::from_secs(5);
const PRO_DEPTH_RETRY_ID_PREFIX: &str = "retry-";
const CLASSIC_SYMBOLS_PER_SHARD: usize = 150;
const CLASSIC_DEPTH_BASELINE_SYMBOL: &str = "XBTUSDTM";
// Candidate bursts frequently recur within a few minutes. Keeping a small,
// bounded set of recent Pro books avoids paying the 0.8-1.4 second initial
// snapshot latency again without allowing 10 ms depth traffic to grow without
// bound on the small VPS.
const PRO_DEPTH_WARM_RETENTION: Duration = Duration::from_secs(300);
const MAX_PRO_DEPTH_RETAINED_SYMBOLS: usize = 16;
// The scanner may briefly remove an active route during a handoff. Neither
// evict it nor count a reuse until it has actually been idle for a second.
const PRO_DEPTH_WARM_REUSE_MIN_IDLE: Duration = Duration::from_secs(1);
// The active-contract response also carries the current funding fee rate.
// Refresh it once per minute for passive funding/basis research. Contract
// identity changes still cause the same full collector rebuild.
const INSTRUMENT_UNIVERSE_REFRESH: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq)]
struct ContractUniverse {
    symbols: Vec<String>,
    symbol_map: HashMap<String, (String, f64)>,
}

impl ContractUniverse {
    /// A partial response must not tear down live pricing for open positions.
    /// Rebuild for a pure removal only when every symbol missing now was
    /// also absent from the previous valid list. Missing symbols already
    /// have zero turnover. New symbols and changed units take effect at once.
    fn needs_rebuild(&self, next: &Self, pending: &mut HashSet<String>) -> bool {
        if self == next {
            pending.clear();
            return false;
        }
        let removed_only = next.symbol_map.len() < self.symbol_map.len()
            && next.symbol_map.iter().all(|(key, value)| self.symbol_map.get(key) == Some(value));
        if !removed_only {
            return true;
        }
        let missing: HashSet<_> = self.symbol_map.keys()
            .filter(|key| !next.symbol_map.contains_key(*key))
            .cloned()
            .collect();
        let confirmed = missing.is_subset(pending);
        *pending = missing;
        confirmed
    }
}

fn is_classic_depth_baseline(symbol: &str) -> bool {
    symbol == CLASSIC_DEPTH_BASELINE_SYMBOL
}

fn ticker_source_map() -> &'static dashmap::DashMap<String, (i64, TickerSource)> {
    TICKER_SOURCES.get_or_init(dashmap::DashMap::new)
}

pub(crate) fn ticker_source_ms(pair: &str) -> Option<i64> {
    ticker_source_map().get(pair).map(|stamp| stamp.0)
}

/// A newer REST or Classic book cannot inherit a previous Pro update's eligibility.
pub fn pro_depth_is_fresh(books: &L2OrderbookMap, pair: &str, now_ms: i64) -> bool {
    use crate::engine::utils::local_timestamp_is_fresh;
    books.get(&format!("kucoin:{pair}")).is_some_and(|book| {
        book.kucoin_pro
            && local_timestamp_is_fresh(now_ms, book.updated_ms, 750)
            && local_timestamp_is_fresh(now_ms, book.oldest_source_ms(), 750)
            && local_timestamp_is_fresh(now_ms, book.received_ms, 750)
    })
}

pub fn pro_depth_snapshot_metrics() -> (u64, u64, u64, u64, u64, u64) {
    (
        PRO_DEPTH_SNAPSHOTS_ACCEPTED.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_SNAPSHOTS_WITH_OLD_MATCHING_TIME.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_LAST_SNAPSHOT_LATENCY_MS.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_MAX_SNAPSHOT_LATENCY_MS.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_WARM_REUSES.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_SUBSCRIBED.load(AtomicOrdering::Relaxed),
    )
}

pub fn pro_depth_recovery_metrics() -> (u64, u64, u64, u64) {
    (
        PRO_DEPTH_WAITING_BASES.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_RESUBSCRIPTIONS.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_WITHDRAWALS.load(AtomicOrdering::Relaxed),
        PRO_DEPTH_TICKER_WITHDRAWALS.load(AtomicOrdering::Relaxed),
    )
}

struct ProDepthSessionGauges;

impl Drop for ProDepthSessionGauges {
    fn drop(&mut self) {
        // Reset on disconnect as well as cancellation on disable or rebuild.
        PRO_DEPTH_SUBSCRIBED.store(0, AtomicOrdering::Relaxed);
        PRO_DEPTH_WAITING_BASES.store(0, AtomicOrdering::Relaxed);
    }
}

pub async fn run(
    prices: PriceMap,
    signal: UpdateSignal,
    ctx: std::sync::Arc<EngineContext>,
    settings: std::sync::Arc<tokio::sync::RwLock<Vec<crate::settings::TradingSettings>>>,
) {
    let mut backoff = Duration::from_secs(1);
    let mut next_universe = None;
    let mut contracts_due = Instant::now();
    loop {
        let is_disabled = {
            let p = settings.read().await;
            !p.is_empty()
                && p.iter()
                    .all(|x| x.disabled_exchanges.contains(&"kucoin".to_string()))
        };
        if is_disabled {
            // Always discover contracts again when the venue is re-enabled.
            next_universe = None;
            if backoff == Duration::from_secs(1) {
                info!("[kucoin] Disabled globally in profiles. Sleeping...");
            }
            backoff = Duration::from_secs(5);
            tokio::time::sleep(backoff).await;
            continue;
        }

        info!("[kucoin] Connecting...");

        let disable_watcher = async {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"kucoin".to_string()))
                };
                if is_disabled {
                    break;
                }
            }
        };

        tokio::select! {
            res = handler(&prices, &signal, &ctx, next_universe.take(), &mut contracts_due) => {
                match res {
                    Ok(refreshed) => {
                        // The request that detected the change already supplied
                        // the new multipliers and refreshed the ticker metadata.
                        next_universe = Some(refreshed);
                        info!("[kucoin] Instrument universe changed; reconnecting immediately...");
                        backoff = Duration::from_secs(1);
                        continue;
                    }
                    Err(e) => {
                        warn!("[kucoin] WS disconnected: {}. Reconnecting in {:?}", e, backoff);
                    }
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
            _ = disable_watcher => {
                info!("[kucoin] Exchange was disabled dynamically. Dropping connection.");
                backoff = Duration::from_secs(1);
            }
        }
    }
}

fn contract_pause(status: reqwest::StatusCode, headers: &reqwest::header::HeaderMap) -> Duration {
    let minimum = match status.as_u16() {
        403 | 429 => 300,
        418 => 600,
        _ => 0,
    };
    Duration::from_secs(u64::from(retry_after_secs(headers).max(minimum)))
}

pub(crate) fn retry_after_secs(headers: &reqwest::header::HeaderMap) -> u32 {
    headers.get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u32>().ok().or_else(|| {
            let until = chrono::DateTime::parse_from_rfc2822(value).ok()?.timestamp();
            u32::try_from(until.saturating_sub(crate::engine::utils::now_secs())).ok()
        }))
        .unwrap_or(0)
}

async fn fetch_contract_universe(
    http: &Client,
    price_map: &PriceMap,
    ctx: &EngineContext,
    contracts_due: &mut Instant,
) -> Result<ContractUniverse> {
    let requested_ms = crate::engine::utils::now_ms();
    let response = http
        .get("https://api-futures.kucoin.com/api/v1/contracts/active")
        .timeout(Duration::from_secs(10))
        .send()
        .await?;
    let status = response.status();
    *contracts_due = Instant::now() + contract_pause(status, response.headers());
    let contracts: Value = response.json().await
        .with_context(|| format!("Invalid KuCoin contract response (HTTP {status})"))?;
    parse_contract_universe(status, &contracts, price_map, ctx, requested_ms)
}

fn parse_contract_universe(
    status: reqwest::StatusCode,
    contracts: &Value,
    price_map: &PriceMap,
    ctx: &EngineContext,
    requested_ms: i64,
) -> Result<ContractUniverse> {
    if status != reqwest::StatusCode::OK {
        anyhow::bail!("KuCoin contracts returned HTTP {status}");
    }
    if contracts["code"].as_str() != Some("200000") {
        anyhow::bail!("KuCoin contracts rejected: {}", contracts["code"]);
    }
    let contracts = contracts["data"]
        .as_array()
        .ok_or_else(|| anyhow!("KuCoin contract response has no data array"))?;
    let mut symbols = Vec::new();
    let mut symbol_map = HashMap::new();
    let mut metadata = HashMap::with_capacity(contracts.len());
    let mut seen = HashSet::with_capacity(contracts.len());
    let mut ambiguous = false;

    for contract in contracts {
        let Some(symbol) = contract["symbol"].as_str() else {
            continue;
        };
        let Some(normalized) = kucoin_usdt_pair(symbol) else {
            continue;
        };
        // A malformed duplicate must not authorize entry through the other
        // row. Preserve prices, units and all clocks on a failed snapshot.
        if !seen.insert(symbol) {
            ctx.specifications.remove(&format!("kucoin:{normalized}"));
            ambiguous = true;
            continue;
        }
        // Depth reports contracts. Keep pricing owned positions even if the
        // contract temporarily fails entry rules such as supportCross.
        let multiplier = number(&contract["multiplier"]).filter(|m| {
            *m > 0.0 && contract["isInverse"].as_bool() != Some(true)
                && contract["settleCurrency"].as_str().is_none_or(|s| s == "USDT")
        });
        let Some(multiplier) = multiplier else {
            // Even if no usable instruments remain, this explicit invalidation
            // cannot leave the previous entry grant in place.
            ctx.specifications.remove(&format!("kucoin:{normalized}"));
            continue;
        };
        symbols.push(symbol.to_string());
        symbol_map.insert(symbol.to_string(), (normalized.clone(), multiplier));

        let volume = number(&contract["turnoverOf24h"]).filter(|v| *v > 0.0).unwrap_or(0.0);
        let rate = crate::engine::funding_guard::kucoin_current_cycle_rate(contract)
            .unwrap_or(0.0);
        metadata.insert(normalized, (volume, rate));
    }
    if ambiguous {
        anyhow::bail!("Duplicate KuCoin contract");
    }
    if symbols.is_empty() {
        anyhow::bail!("KuCoin contract response has no usable USDT-M contracts");
    }
    symbols.sort_unstable();
    crate::engine::workers::market_data::apply_kucoin_contracts(ctx, contracts, requested_ms);
    // Publish only a validated snapshot. A slow response or a subsequent
    // stream rebuild must not extend the lifetime of the turnover.
    let mut venue = price_map.entry("kucoin".to_string()).or_default();
    for (pair, ticker) in venue.iter_mut() {
        if !metadata.contains_key(pair) {
            ticker.vol = 0.0;
            ticker.volume_updated_ms = 0;
            ticker.funding_rate = 0.0;
        }
    }
    for (pair, (volume, rate)) in metadata {
        let ticker = venue.entry(pair).or_default();
        ticker.vol = volume;
        ticker.volume_updated_ms = requested_ms;
        ticker.funding_rate = rate;
    }
    Ok(ContractUniverse {
        symbols,
        symbol_map,
    })
}

async fn handler(
    price_map: &PriceMap,
    signal: &UpdateSignal,
    ctx: &EngineContext,
    next_universe: Option<ContractUniverse>,
    contracts_due: &mut Instant,
) -> Result<ContractUniverse> {
    let http = Client::builder().user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36").build().unwrap();
    let l2_books = &ctx.l2_books;
    let l2_wanted = &ctx.l2_wanted;
    let universe = match next_universe {
        Some(refreshed) => refreshed,
        None => {
            // A reconnect must not bypass a pause from the previous response.
            if *contracts_due > Instant::now() {
                tokio::time::sleep_until((*contracts_due).into()).await;
            }
            fetch_contract_universe(&http, price_map, ctx, contracts_due).await?
        }
    };
    let symbols = universe.symbols.clone();
    let sym_map = universe.symbol_map.clone();
    info!(
        "[kucoin] Found {} USDT-M contracts (volumes seeded)",
        symbols.len()
    );

    // Discovery needs only top-of-book ticker data. Keep the full universe on a
    // small number of sockets and reserve depth bandwidth for one health
    // baseline plus demand-driven Pro subscriptions below.

    let sym_map = std::sync::Arc::new(sym_map);
    let normalized_map = std::sync::Arc::new(
        sym_map
            .iter()
            .map(|(raw, (normalized, multiplier))| {
                (normalized.clone(), (raw.clone(), *multiplier))
            })
            .collect::<HashMap<_, _>>(),
    );
    let mut children = tokio::task::JoinSet::new();

    for (idx, chunk) in symbols.chunks(CLASSIC_SYMBOLS_PER_SHARD).enumerate() {
        let chunk_symbols = chunk.to_vec();
        let p_map = price_map.clone();
        let sig = signal.clone();
        let l2 = l2_books.clone();
        let s_map = sym_map.clone();

        children.spawn(async move {
            let mut backoff = tokio::time::Duration::from_secs(1);
            loop {
                if let Err(e) = run_ws(idx, &chunk_symbols, &p_map, &sig, &l2, &*s_map).await {
                    tracing::warn!(
                        "[kucoin] Shard {} WS error: {}. Reconnecting in {:?}...",
                        idx,
                        e,
                        backoff
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(tokio::time::Duration::from_secs(5));
                } else {
                    backoff = tokio::time::Duration::from_secs(1);
                }
            }
        });
    }

    // KuCoin's Classic depth-5 stream above is a 100 ms discovery baseline.
    // Near-entry and owned pairs additionally use the Pro top-500 incremental
    // stream (snapshot followed by absolute deltas every 10 ms), with no REST
    // snapshot in the execution path.
    let fast_prices = price_map.clone();
    let fast_signal = signal.clone();
    let fast_l2 = l2_books.clone();
    let fast_wanted = l2_wanted.clone();
    let fast_raw_symbols = sym_map.clone();
    children.spawn(async move {
        let mut backoff = Duration::from_millis(250);
        let mut publications = ProPublications::new(&fast_prices, &fast_signal, &fast_l2);
        loop {
            let result = run_pro_depth(
                &mut publications,
                &fast_wanted,
                &normalized_map,
                &fast_raw_symbols,
            )
            .await;
            match result {
                Ok(()) => backoff = Duration::from_millis(250),
                Err(error) => {
                    warn!(
                        "[kucoin_pro_l2] disconnected: {}; reconnecting in {:?}",
                        error, backoff
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
    });

    let mut pending_removals = HashSet::new();
    loop {
        tokio::select! {
            child = children.join_next() => {
                match child {
                    Some(Ok(())) => anyhow::bail!("KuCoin collector child exited unexpectedly"),
                    Some(Err(error)) => anyhow::bail!("KuCoin collector child failed: {error}"),
                    None => anyhow::bail!("KuCoin collector has no live children"),
                }
            },
            _ = tokio::time::sleep(INSTRUMENT_UNIVERSE_REFRESH.max(
                contracts_due.saturating_duration_since(Instant::now()),
            )) => {
                match fetch_contract_universe(&http, price_map, ctx, contracts_due).await {
                    Ok(refreshed) => {
                        if !universe.needs_rebuild(&refreshed, &mut pending_removals) {
                            if !pending_removals.is_empty() {
                                warn!("[kucoin] Awaiting confirmation of removed contracts");
                            }
                            continue;
                        }
                        info!(
                            "[kucoin] Instrument universe changed from {} to {} contracts",
                            universe.symbols.len(),
                            refreshed.symbols.len(),
                        );
                        return Ok(refreshed);
                    }
                    Err(error) => {
                        warn!(
                            "[kucoin] Instrument refresh failed while streams remain live: {error}"
                        );
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct OrderedPrice(f64);

impl PartialEq for OrderedPrice {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0) == Ordering::Equal
    }
}

impl Eq for OrderedPrice {}

impl PartialOrd for OrderedPrice {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedPrice {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Default)]
struct ProBook {
    sequence: i64,
    delta_transaction_ms: i64,
    bids: BTreeMap<OrderedPrice, f64>,
    asks: BTreeMap<OrderedPrice, f64>,
}

fn apply_pro_side(
    side: &mut BTreeMap<OrderedPrice, f64>,
    raw: Option<&Vec<Value>>,
) -> Result<()> {
    let raw = raw.ok_or_else(|| anyhow!("KuCoin Pro depth side is missing"))?;
    for level in raw {
        let values = level
            .as_array()
            .ok_or_else(|| anyhow!("KuCoin Pro depth level is not an array"))?;
        let price = values
            .first()
            .and_then(number)
            .filter(|value| *value > 0.0)
            .ok_or_else(|| anyhow!("KuCoin Pro depth price is invalid"))?;
        let contracts = values
            .get(1)
            .and_then(number)
            .filter(|value| *value >= 0.0)
            .ok_or_else(|| anyhow!("KuCoin Pro depth size is invalid"))?;
        let key = OrderedPrice(price);
        if contracts == 0.0 {
            side.remove(&key);
        } else {
            side.insert(key, contracts);
        }
    }
    Ok(())
}

fn apply_pro_book_message(book: &mut ProBook, message: &Value) -> Result<bool> {
    let kind = message["t"]
        .as_str()
        .ok_or_else(|| anyhow!("KuCoin Pro depth message has no type"))?;
    let data = &message["d"];
    let start = data["O"]
        .as_i64()
        .ok_or_else(|| anyhow!("KuCoin Pro depth message has no start sequence"))?;
    let end = data["C"]
        .as_i64()
        .ok_or_else(|| anyhow!("KuCoin Pro depth message has no end sequence"))?;
    if start <= 0 || end < start {
        anyhow::bail!("KuCoin Pro depth sequence is invalid");
    }
    match kind {
        "snapshot" => {
            if start != end {
                anyhow::bail!("KuCoin Pro snapshot spans multiple sequences");
            }
            if end < book.sequence {
                return Ok(false);
            }
            book.bids.clear();
            book.asks.clear();
        }
        "delta" if end <= book.sequence => return Ok(false),
        "delta" if book.sequence == 0 => return Ok(false),
        "delta" if start > book.sequence.saturating_add(1) => {
            anyhow::bail!(
                "KuCoin Pro depth sequence gap {}..{} after {}",
                start,
                end,
                book.sequence
            );
        }
        "delta" => {}
        other => anyhow::bail!("unsupported KuCoin Pro depth message type {other}"),
    }
    apply_pro_side(&mut book.bids, data["b"].as_array())?;
    apply_pro_side(&mut book.asks, data["a"].as_array())?;
    book.sequence = end;
    Ok(true)
}

fn pro_book_snapshot(
    book: &ProBook,
    multiplier: f64,
    updated_ms: i64,
    received_ms: i64,
) -> Option<L2Snapshot> {
    if !multiplier.is_finite() || multiplier <= 0.0 {
        return None;
    }
    let bids: Vec<_> = book
        .bids
        .iter()
        .rev()
        .take(50)
        .map(|(price, contracts)| (price.0, contracts * multiplier))
        .collect();
    let asks: Vec<_> = book
        .asks
        .iter()
        .take(50)
        .map(|(price, contracts)| (price.0, contracts * multiplier))
        .collect();
    if bids.is_empty()
        || asks.is_empty()
        || bids[0].0 >= asks[0].0
        || bids
            .iter()
            .chain(&asks)
            .any(|(price, quantity)| !price.is_finite() || !quantity.is_finite() || *quantity <= 0.0)
    {
        return None;
    }
    Some(L2Snapshot {
        bids,
        asks,
        updated_ms,
        received_ms,
        kucoin_pro: true,
        kucoin_pro_sequence: book.sequence,
        binance_update_id: 0,
        transaction_ms: book.delta_transaction_ms,
    })
}

fn pro_depth_subscription(raw_symbol: &str, subscribe: bool) -> Value {
    pro_depth_request(raw_symbol, subscribe, "")
}

fn pro_depth_request(raw_symbol: &str, subscribe: bool, prefix: &str) -> Value {
    json!({
        "id": format!("{prefix}{}", uuid::Uuid::new_v4().simple()),
        "action": if subscribe { "SUBSCRIBE" } else { "UNSUBSCRIBE" },
        "channel": "obu",
        "tradeType": "FUTURES",
        "symbol": raw_symbol,
        "depth": "increment@10ms",
        "rpiFilter": 0,
        "response": true,
    })
}

fn pro_depth_retry_commands(raw: &str) -> [Value; 2] {
    // The public endpoint echoes this request ID (maximum 40 characters).
    [false, true].map(|subscribe| pro_depth_request(raw, subscribe, PRO_DEPTH_RETRY_ID_PREFIX))
}

#[derive(Default)]
struct ProDepthRecovery {
    // Kept across wanted-set changes. At most six attempts per 30 s window.
    recent: HashMap<String, Instant>,
    // Track only the latest SUBSCRIBE ID per retained symbol, even if a
    // snapshot arrived between the retry and its acknowledgement.
    pending: HashMap<String, String>,
}

impl ProDepthRecovery {
    fn plan<'a>(
        &self,
        wanted: &'a HashSet<String>,
        started: &HashMap<String, Instant>,
        books: &HashMap<String, ProBook>,
        now: Instant,
    ) -> (u64, Option<&'a str>) {
        let throttled = self.recent.values().any(|last| {
            now.saturating_duration_since(*last) < PRO_DEPTH_RETRY_PER_SESSION
        });
        let mut waiting = 0;
        let mut oldest: Option<(Instant, &str)> = None;
        for raw in wanted {
            // A late snapshot may already be a valid base even if it could
            // not be published. Never reset such a book or idle warm symbols.
            if books.get(raw).is_some_and(|book| book.sequence != 0) {
                continue;
            }
            let Some(&since) = started.get(raw) else { continue; };
            waiting += 1;
            if throttled
                || now.saturating_duration_since(since) < PRO_DEPTH_BASE_TIMEOUT
                || self.recent.get(raw).is_some_and(|last| {
                    now.saturating_duration_since(*last) < PRO_DEPTH_RETRY_PER_SYMBOL
                })
            {
                continue;
            }
            let candidate = (since, raw.as_str());
            oldest = Some(oldest.map_or(candidate, |previous| previous.min(candidate)));
        }
        (waiting, oldest.map(|(_, raw)| raw))
    }

    fn sent(&mut self, raw: &str, id: &str, started: &mut HashMap<String, Instant>, now: Instant) {
        self.recent.retain(|_, last| {
            now.saturating_duration_since(*last) < PRO_DEPTH_RETRY_PER_SYMBOL
        });
        self.recent.insert(raw.to_owned(), now);
        self.pending.insert(raw.to_owned(), id.to_owned());
        started.insert(raw.to_owned(), now);
    }

    fn retry_rejected(
        &mut self,
        value: &Value,
        started: &mut HashMap<String, Instant>,
        books: &mut HashMap<String, ProBook>,
        now: Instant,
    ) -> Result<bool> {
        let failed = value["code"].as_i64().is_some() || value["result"].as_bool() == Some(false);
        let Some(id) = value["id"].as_str().filter(|id| id.starts_with(PRO_DEPTH_RETRY_ID_PREFIX)) else {
            if failed {
                anyhow::bail!("KuCoin Pro L2 server error: {value}");
            }
            return Ok(false);
        };
        let rejected = failed || value["result"] == "false" || value["code"].is_string();
        if rejected || value["result"] == "true" || value["result"].as_bool() == Some(true) {
            self.pending.retain(|raw, current| {
                if current.as_str() != id {
                    return true;
                }
                if rejected {
                    // The previous subscription could still have supplied a
                    // snapshot in flight. It cannot prove this stream is live.
                    books.remove(raw);
                    started.insert(raw.clone(), now);
                }
                false
            });
        }
        Ok(rejected)
    }
}

fn refresh_pro_depth_retention(
    retained: &mut HashMap<String, Instant>,
    currently_wanted: &HashSet<String>,
    now: Instant,
) {
    for raw in currently_wanted {
        retained.insert(raw.clone(), now);
    }
    retained.retain(|raw, seen| {
        currently_wanted.contains(raw)
            || now.saturating_duration_since(*seen) < PRO_DEPTH_WARM_RETENTION
    });

    // Never evict a symbol that is currently required by a candidate or an
    // owned position. Only the inactive warm tail is bounded.
    let target = MAX_PRO_DEPTH_RETAINED_SYMBOLS.max(currently_wanted.len());
    if retained.len() <= target {
        return;
    }
    let mut inactive: Vec<_> = retained
        .iter()
        .filter(|(raw, seen)| {
            !currently_wanted.contains(*raw)
                && now.saturating_duration_since(**seen) >= PRO_DEPTH_WARM_REUSE_MIN_IDLE
        })
        .map(|(raw, seen)| (raw.clone(), *seen))
        .collect();
    inactive.sort_by_key(|(_, seen)| *seen);
    for (raw, _) in inactive
        .into_iter()
        .take(retained.len().saturating_sub(target))
    {
        retained.remove(&raw);
    }
}

fn pro_depth_warm_reuse_count(
    currently_wanted: &HashSet<String>,
    actively_wanted: &HashSet<String>,
    subscribed: &HashSet<String>,
    retained: &HashMap<String, Instant>,
    now: Instant,
) -> u64 {
    currently_wanted
        .iter()
        .filter(|raw| {
            !actively_wanted.contains(*raw)
                && subscribed.contains(*raw)
                && retained.get(*raw).is_some_and(|last_wanted| {
                    now.saturating_duration_since(*last_wanted) >= PRO_DEPTH_WARM_REUSE_MIN_IDLE
                })
        })
        .count() as u64
}

fn pro_nanosecond_timestamp_ms(value: &Value) -> Option<i64> {
    let nanos = value
        .as_i64()
        .or_else(|| value.as_str().and_then(|raw| raw.parse().ok()))?;
    (nanos >= 1_000_000).then_some(nanos / 1_000_000)
}

/// A Pro order-book snapshot is the complete book at one sequence point. `P`
/// is when KuCoin pushed that snapshot, while `d.M` is the matching-engine time
/// of the last book mutation and can legitimately be old on an idle contract.
/// Deltas represent a mutation, so both their push and matching times must be
/// fresh. This distinction avoids waiting for an unrelated future mutation
/// without ever treating a delayed delta as current market data.
fn pro_book_update_ms(message: &Value, received_ms: i64) -> Option<(i64, i64, bool)> {
    let push_ms = pro_nanosecond_timestamp_ms(&message["P"])?;
    // Both wire timestamps precede this read. The tolerance for a concurrent
    // local cache writer would let a future push supersede valid later frames.
    if !(0..=750).contains(&received_ms.saturating_sub(push_ms)) {
        return None;
    }
    let matching_ms = pro_nanosecond_timestamp_ms(&message["d"]["M"])?;
    let matching_age = received_ms.saturating_sub(matching_ms);
    if matching_age < 0 {
        return None;
    }
    match message["t"].as_str()? {
        "snapshot" => Some((push_ms, 0, matching_age > 750)),
        "delta" if matching_age <= 750 => Some((push_ms, matching_ms, false)),
        _ => None,
    }
}

/// Sequence continuity and executability are separate checks. A late initial
/// snapshot is still the base for all subsequent absolute deltas. Skipping a
/// late delta would also cause a false sequence gap and reconnect every symbol
/// on this socket. Keep delayed frames private until a fresh, contiguous
/// update arrives. Invalid timestamps and actual sequence gaps fail closed.
fn advance_pro_book(
    book: &mut ProBook,
    message: &Value,
    received_ms: i64,
) -> Result<Option<(i64, bool)>> {
    let publication = pro_book_update_ms(message, received_ms);
    if publication.is_none()
        && [&message["P"], &message["d"]["M"]].iter().any(|stamp| {
            !pro_nanosecond_timestamp_ms(stamp).is_some_and(|ms| ms <= received_ms)
        })
    {
        return Ok(None);
    }
    if !apply_pro_book_message(book, message)? {
        return Ok(None);
    }
    // Keep P for publication order. A delta can still expire by d.M
    // between receipt and the next entry or exit check. A new complete
    // snapshot must never inherit the previous delta's matching clock.
    book.delta_transaction_ms = publication.map_or(0, |(_, matched, _)| matched);
    Ok(publication.map(|(push, _, idle)| (push, idle)))
}

// Keep the last applied sequence across socket and subscription restarts.
// Only a generation published by this worker can be revoked by a later delta.
#[derive(Clone, Copy)]
struct ProProgress {
    sequence: i64,
    seen: Instant,
    published: Option<(i64, i64)>,
}

struct ProPublications<'a> {
    prices: &'a PriceMap,
    signal: &'a UpdateSignal,
    books: &'a L2OrderbookMap,
    progress: HashMap<String, ProProgress>,
}

impl<'a> ProPublications<'a> {
    fn new(prices: &'a PriceMap, signal: &'a UpdateSignal, books: &'a L2OrderbookMap) -> Self {
        Self { prices, signal, books, progress: HashMap::new() }
    }

    fn advance(
        &mut self,
        pair: &str,
        multiplier: f64,
        book: &mut ProBook,
        message: &Value,
        received_ms: i64,
        seen: Instant,
    ) -> Result<Option<bool>> {
        let before = book.sequence;
        let publication = advance_pro_book(book, message, received_ms).inspect_err(|_| {
            // A confirmed gap proves this base incomplete before the socket
            // restarts. A malformed range or an ignored frame proves nothing.
            if before > 0 && message["t"] == "delta" {
                if let (Some(start), Some(end)) = (message["d"]["O"].as_i64(), message["d"]["C"].as_i64()) {
                    if start > before.saturating_add(1) && end >= start {
                        self.withdraw(pair, end, seen);
                    }
                }
            }
        })?;
        if publication.is_none() && book.sequence == before {
            return Ok(None); // duplicate, unusable timestamp or no base yet
        }
        let previous = self.progress.get(pair).copied();
        if previous.is_some_and(|last| {
            book.sequence < last.sequence
                && seen.saturating_duration_since(last.seen) <= Duration::from_millis(750)
        }) {
            // A reconnect may repeat an older snapshot with a newer push time.
            // Leave no base for deltas. Rejected frames never extend the guard
            // if the venue actually reset its sequence.
            *book = ProBook::default();
            return Ok(None);
        }
        if let Some((source_ms, idle)) = publication {
            let Some(snapshot) = pro_book_snapshot(book, multiplier, source_ms, received_ms) else {
                self.withdraw(pair, book.sequence, seen);
                anyhow::bail!("KuCoin Pro L2 produced an invalid/crossed book for {pair}");
            };
            if publish_depth_book(self.books, self.prices, pair, snapshot) {
                self.record(pair, ProProgress {
                    sequence: book.sequence, seen, published: Some((source_ms, received_ms)),
                });
                self.signal.notify_one();
                return Ok(Some(idle));
            }
        }
        self.withdraw(pair, book.sequence, seen);
        Ok(None)
    }

    fn withdraw(&mut self, pair: &str, sequence: i64, seen: Instant) {
        let previous = self.progress.get(pair).copied();
        // A replayed base must preserve the identity of a still-cached
        // generation with that same sequence.
        if previous.is_some_and(|last| last.sequence == sequence) {
            return;
        }
        // A late but contiguous mutation may already have removed the cached
        // best price. Keep the private base and the public ordering watermark,
        // but withdraw the exact old generation from entry and exit pricing.
        if let Some(last) = previous.filter(|last| last.sequence < sequence) {
            if let Some(mut current) = self.books.get_mut(&format!("kucoin:{pair}")) {
                if current.kucoin_pro && current.kucoin_pro_sequence == last.sequence
                    && Some((current.updated_ms, current.received_ms)) == last.published
                {
                    let source_ms = current.updated_ms;
                    current.received_ms = 0;
                    current.bids.clear();
                    current.asks.clear();
                    drop(current);
                    PRO_DEPTH_WITHDRAWALS.fetch_add(1, AtomicOrdering::Relaxed);
                    if withdraw_pro_ticker(self.prices, pair, source_ms, last.sequence) {
                        PRO_DEPTH_TICKER_WITHDRAWALS.fetch_add(1, AtomicOrdering::Relaxed);
                    }
                    self.signal.notify_one();
                }
            }
        }
        self.record(pair, ProProgress { sequence, seen, published: None });
    }

    fn record(&mut self, pair: &str, progress: ProProgress) {
        if let Some(last) = self.progress.get_mut(pair) {
            *last = progress;
        } else {
            self.progress.insert(pair.to_owned(), progress);
        }
    }
}

async fn connect_kucoin_pro_public() -> Result<
    tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
> {
    const HOST: &str = "x-push-futures.kucoin.com";
    const URL: &str = "wss://x-push-futures.kucoin.com";
    let addresses = tokio::net::lookup_host((HOST, 443)).await?;
    let mut attempts = futures_util::stream::FuturesUnordered::new();
    for address in addresses {
        attempts.push(async move {
            let socket = tokio::time::timeout(
                Duration::from_secs(4),
                tokio::net::TcpStream::connect(address),
            )
            .await
            .map_err(|_| anyhow!("KuCoin Pro L2 TCP timeout via {address}"))??;
            socket.set_nodelay(true)?;
            tokio::time::timeout(Duration::from_secs(6), client_async_tls(URL, socket))
                .await
                .map_err(|_| anyhow!("KuCoin Pro L2 TLS timeout via {address}"))?
                .map(|(socket, _)| socket)
                .map_err(anyhow::Error::from)
        });
    }
    let mut failures = Vec::new();
    while let Some(result) = attempts.next().await {
        match result {
            Ok(socket) => return Ok(socket),
            Err(error) => failures.push(error.to_string()),
        }
    }
    anyhow::bail!("all KuCoin Pro L2 addresses failed: {}", failures.join("; "))
}

async fn run_pro_depth(
    publications: &mut ProPublications<'_>,
    l2_wanted: &std::sync::Arc<dashmap::DashSet<String>>,
    normalized_symbols: &HashMap<String, (String, f64)>,
    raw_symbols: &HashMap<String, (String, f64)>,
) -> Result<()> {
    let mut ws = connect_kucoin_pro_public().await?;
    let welcome_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let welcome: Value = loop {
        let message = tokio::time::timeout_at(welcome_deadline, ws.next())
            .await
            .map_err(|_| anyhow!("KuCoin Pro L2 welcome timeout"))?
            .ok_or_else(|| anyhow!("KuCoin Pro L2 closed before welcome"))??;
        match message {
            Message::Text(text) => break serde_json::from_str(&text)?,
            Message::Binary(bytes) => break serde_json::from_slice(&bytes)?,
            Message::Ping(payload) => ws.send(Message::Pong(payload)).await?,
            Message::Pong(_) => {}
            Message::Close(frame) => {
                anyhow::bail!("KuCoin Pro L2 closed before welcome: {frame:?}")
            }
            _ => {}
        }
    };
    if welcome["message"].as_str() != Some("welcome") {
        anyhow::bail!("KuCoin Pro L2 rejected connection: {welcome}");
    }
    info!("[kucoin_pro_l2] connected to 10 ms incremental futures depth");
    // Keep the reader independently polled while subscription maintenance and
    // pings use the sink. Repeatedly cancelling a combined stream read on every
    // 20 ms maintenance tick can otherwise delay a fragmented snapshot frame.
    let (mut writer, mut reader) = ws.split();

    let _gauges = ProDepthSessionGauges;
    let mut recovery = ProDepthRecovery::default();
    let mut subscribed = HashSet::<String>::new();
    let mut actively_wanted = HashSet::<String>::new();
    let mut subscription_started = HashMap::<String, Instant>::new();
    let mut retained = HashMap::<String, Instant>::new();
    let mut books = HashMap::<String, ProBook>::new();
    let mut refresh = tokio::time::interval(Duration::from_millis(20));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut ping = tokio::time::interval(Duration::from_secs(15));
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_received = Instant::now();
    loop {
        tokio::select! {
            _ = refresh.tick() => {
                let now = Instant::now();
                let mut currently_wanted = HashSet::new();
                for key in l2_wanted.iter() {
                    if let Some(normalized) = key.key().strip_prefix("kucoin:") {
                        if let Some((raw, _)) = normalized_symbols.get(normalized) {
                            currently_wanted.insert(raw.clone());
                        }
                    }
                }
                let warm_reuses = pro_depth_warm_reuse_count(
                    &currently_wanted,
                    &actively_wanted,
                    &subscribed,
                    &retained,
                    now,
                );
                if warm_reuses > 0 {
                    PRO_DEPTH_WARM_REUSES.fetch_add(warm_reuses, AtomicOrdering::Relaxed);
                }
                actively_wanted = currently_wanted.clone();
                refresh_pro_depth_retention(&mut retained, &currently_wanted, now);
                let desired: HashSet<String> = retained.keys().cloned().collect();
                for raw in desired.difference(&subscribed) {
                    tracing::debug!("[kucoin_pro_l2] subscribing {raw}");
                    writer.send(Message::Text(
                        pro_depth_subscription(raw, true).to_string().into(),
                    )).await?;
                    subscription_started.insert(raw.clone(), Instant::now());
                }
                for raw in subscribed.difference(&desired) {
                    writer.send(Message::Text(
                        pro_depth_subscription(raw, false).to_string().into(),
                    )).await?;
                    books.remove(raw);
                    subscription_started.remove(raw);
                    recovery.pending.remove(raw);
                }
                subscribed = desired;
                PRO_DEPTH_SUBSCRIBED.store(subscribed.len() as u64, AtomicOrdering::Relaxed);
                let (waiting, retry) = recovery.plan(
                    &currently_wanted, &subscription_started, &books, now,
                );
                PRO_DEPTH_WAITING_BASES.store(waiting, AtomicOrdering::Relaxed);
                if let Some(raw) = retry {
                    warn!("[kucoin_pro_l2] no initial snapshot for {raw}, resubscribing");
                    let [unsubscribe, subscribe] = pro_depth_retry_commands(raw);
                    let id = subscribe["id"].as_str().context("missing KuCoin Pro retry ID")?;
                    for command in [&unsubscribe, &subscribe] {
                        writer.send(Message::Text(command.to_string().into())).await?;
                    }
                    recovery.sent(raw, id, &mut subscription_started, Instant::now());
                    PRO_DEPTH_RESUBSCRIPTIONS.fetch_add(1, AtomicOrdering::Relaxed);
                }
            }
            message = reader.next() => match message {
                Some(Ok(message @ (Message::Text(_) | Message::Binary(_)))) => {
                    last_received = Instant::now();
                    let value: Value = match message {
                        Message::Text(text) => serde_json::from_str(&text)?,
                        Message::Binary(bytes) => serde_json::from_slice(&bytes)?,
                        _ => unreachable!("match arm only accepts text or binary messages"),
                    };
                    if recovery.retry_rejected(&value, &mut subscription_started, &mut books, last_received)? {
                        // Allow the next bounded retry without resetting peers.
                        warn!("[kucoin_pro_l2] recovery request rejected: {value}");
                        continue;
                    }
                    if value["T"].as_str() != Some("obu.FUTURES")
                        || value["dp"].as_str() != Some("increment@10ms")
                    {
                        tracing::debug!("[kucoin_pro_l2] control message: {value}");
                        continue;
                    }
                    let raw = value["d"]["s"]
                        .as_str()
                        .ok_or_else(|| anyhow!("KuCoin Pro L2 update has no symbol"))?;
                    if !subscribed.contains(raw) {
                        continue;
                    }
                    let (normalized, multiplier) = raw_symbols
                        .get(raw)
                        .map(|(normalized, multiplier)| (normalized.as_str(), *multiplier))
                        .ok_or_else(|| anyhow!("unknown KuCoin Pro L2 symbol {raw}"))?;
                    let now_ms = crate::engine::utils::now_ms();
                    let book = books.entry(raw.to_string()).or_default();
                    let Some(snapshot_had_old_matching_time) =
                        publications.advance(normalized, multiplier, book, &value, now_ms, last_received)?
                    else {
                        continue;
                    };
                    let is_snapshot = value["t"].as_str() == Some("snapshot");
                    if is_snapshot {
                        PRO_DEPTH_SNAPSHOTS_ACCEPTED.fetch_add(1, AtomicOrdering::Relaxed);
                        if snapshot_had_old_matching_time {
                            PRO_DEPTH_SNAPSHOTS_WITH_OLD_MATCHING_TIME
                                .fetch_add(1, AtomicOrdering::Relaxed);
                        }
                        if let Some(started) = subscription_started.remove(raw) {
                            let latency_ms =
                                started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                            PRO_DEPTH_LAST_SNAPSHOT_LATENCY_MS
                                .store(latency_ms, AtomicOrdering::Relaxed);
                            PRO_DEPTH_MAX_SNAPSHOT_LATENCY_MS
                                .fetch_max(latency_ms, AtomicOrdering::Relaxed);
                        }
                    }
                }
                Some(Ok(Message::Ping(payload))) => writer.send(Message::Pong(payload)).await?,
                Some(Ok(Message::Close(frame))) => anyhow::bail!("KuCoin Pro L2 closed: {frame:?}"),
                Some(Err(error)) => return Err(error.into()),
                None => anyhow::bail!("KuCoin Pro L2 stream ended"),
                _ => {}
            },
            _ = ping.tick() => {
                if last_received.elapsed() > Duration::from_secs(25) {
                    anyhow::bail!("KuCoin Pro L2 pong/data timeout");
                }
                writer.send(Message::Text(json!({
                    "id": uuid::Uuid::new_v4().simple().to_string(),
                    "op": "ping",
                    "timestamp": crate::engine::utils::now_ms(),
                }).to_string().into())).await?;
            }
        }
    }
}

fn number(value: &serde_json::Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|raw| raw.parse::<f64>().ok()))
        .filter(|value| value.is_finite())
}

fn parse_depth_side(
    raw: &[Vec<serde_json::Value>],
    multiplier: f64,
) -> Option<Vec<(f64, f64)>> {
    if !multiplier.is_finite() || multiplier <= 0.0 {
        return None;
    }
    raw.iter()
        .map(|level| {
            let price = number(level.first()?)?;
            let contracts = number(level.get(1)?)?;
            let quantity = contracts * multiplier;
            (price > 0.0 && quantity.is_finite() && quantity > 0.0)
                .then_some((price, quantity))
        })
        .collect()
}

fn validated_depth_snapshot(
    raw_bids: Option<&[Vec<serde_json::Value>]>,
    raw_asks: Option<&[Vec<serde_json::Value>]>,
    multiplier: f64,
) -> Option<(Vec<(f64, f64)>, Vec<(f64, f64)>)> {
    let bids = parse_depth_side(raw_bids?, multiplier)?;
    let asks = parse_depth_side(raw_asks?, multiplier)?;
    if bids.is_empty()
        || asks.is_empty()
        || bids[0].0 >= asks[0].0
        || bids.windows(2).any(|levels| levels[1].0 >= levels[0].0)
        || asks.windows(2).any(|levels| levels[1].0 <= levels[0].0)
    {
        return None;
    }
    Some((bids, asks))
}

fn price_update_is_newer(
    last: Option<(i64, TickerSource)>,
    source_ms: i64,
    source: TickerSource,
) -> bool {
    let Some((last_ms, previous)) = last else { return true; };
    if source_ms != last_ms {
        return source_ms > last_ms;
    }
    match (previous, source) {
        (TickerSource::L1(_), TickerSource::Depth | TickerSource::Pro(_)) => true,
        // tickerV2 timestamps are truncated from ns. Break ms ties only
        // within the same feed, never between Classic and Pro sequences.
        (TickerSource::L1(old), TickerSource::L1(new))
        | (TickerSource::Pro(old), TickerSource::Pro(new)) => old > 0 && new > old,
        _ => false,
    }
}

/// A removed Pro level must not survive as a discovery quote or a fallback
/// stop price. Read the source under the same venue guard as all writers,
/// after releasing the book. Keep the watermark to reject delayed updates.
fn withdraw_pro_ticker(prices: &PriceMap, pair: &str, source_ms: i64, sequence: i64) -> bool {
    let Some(mut venue) = prices.get_mut("kucoin") else { return false; };
    let Some(tick) = venue.get_mut(pair) else { return false; };
    if tick.last_updated == 0
        || ticker_source_map().get(pair).map(|value| *value)
            != Some((source_ms, TickerSource::Pro(sequence)))
    {
        return false;
    }
    tick.last_updated = 0;
    tick.bid = 0.0;
    tick.ask = 0.0;
    tick.price = 0.0;
    tick.bid_size = 0.0;
    tick.ask_size = 0.0;
    true
}

/// All publishers call this while holding the KuCoin venue price lock. Check
/// the shared source and update prices + source together; never attach a newer
/// timestamp to prices from an older message. Preserve volume/funding metadata.
fn apply_price_update(
    venue: &mut std::collections::HashMap<String, TickerData>,
    symbol: &str,
    update: TickerData,
    source_ms: i64,
    source: TickerSource,
) -> bool {
    if source_ms <= 0
        || ![update.bid, update.ask, update.price, update.bid_size, update.ask_size]
            .iter()
            .all(|value| value.is_finite())
        || update.bid <= 0.0
        || update.ask <= update.bid
        || update.price <= 0.0
        || update.bid_size < 0.0
        || update.ask_size < 0.0
        || (!matches!(source, TickerSource::L1(_)) && (update.bid_size == 0.0 || update.ask_size == 0.0))
        || !price_update_is_newer(
            ticker_source_map().get(symbol).map(|source| *source),
            source_ms,
            source,
        )
    {
        return false;
    }
    let entry = venue.entry(symbol.to_string()).or_default();
    entry.bid = update.bid;
    entry.ask = update.ask;
    entry.price = update.price;
    entry.bid_size = update.bid_size;
    entry.ask_size = update.ask_size;
    entry.last_updated = (source_ms / 1000) as u64;
    ticker_source_map().insert(symbol.to_string(), (source_ms, source));
    true
}

#[cfg(test)]
pub(crate) fn apply_depth_ticker(
    venue: &mut std::collections::HashMap<String, TickerData>,
    symbol: &str,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    source_ms: i64,
) -> bool {
    apply_depth_ticker_from(venue, symbol, bids, asks, source_ms, TickerSource::Depth)
}

fn apply_depth_ticker_from(
    venue: &mut std::collections::HashMap<String, TickerData>,
    symbol: &str,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    source_ms: i64,
    source: TickerSource,
) -> bool {
    let (Some(&(bid, bid_quantity)), Some(&(ask, ask_quantity))) = (bids.first(), asks.first())
    else {
        return false;
    };
    if source_ms <= 0
        || ![bid, ask, bid_quantity, ask_quantity]
            .iter()
            .all(|value| value.is_finite())
        || bid <= 0.0
        || ask <= bid
        || bid_quantity <= 0.0
        || ask_quantity <= 0.0
    {
        return false;
    }
    apply_price_update(
        venue,
        symbol,
        TickerData {
            bid,
            ask,
            price: (bid + ask) / 2.0,
            bid_size: bid * bid_quantity,
            ask_size: ask * ask_quantity,
            ..Default::default()
        },
        source_ms,
        source,
    )
}

/// Keep Classic, Pro, and REST publications monotonic across reconnects.
/// The book carries its own source through the same monotonic replacement.
pub(crate) fn publish_depth_book(
    books: &L2OrderbookMap,
    prices: &PriceMap,
    pair: &str,
    book: L2Snapshot,
) -> bool {
    let (Some(&bid), Some(&ask)) = (book.bids.first(), book.asks.first()) else {
        return false;
    };
    let source_ms = book.updated_ms;
    let source = if book.kucoin_pro && book.kucoin_pro_sequence > 0 {
        TickerSource::Pro(book.kucoin_pro_sequence)
    } else {
        TickerSource::Depth
    };
    if !crate::state::store_newer_book(books, format!("kucoin:{pair}"), book) {
        return false;
    }
    if let Some(mut venue) = prices.get_mut("kucoin") {
        // The book lock has already been released. A later Pro delta may
        // have published its ticker first, even when the timestamps match.
        apply_depth_ticker_from(&mut venue, pair, &[bid], &[ask], source_ms, source);
    }
    true
}

fn classic_ticker(
    (bid, bid_contracts): (f64, f64),
    (ask, ask_contracts): (f64, f64),
    price: f64,
    multiplier: f64,
) -> TickerData {
    TickerData {
        bid,
        ask,
        price,
        bid_size: bid_contracts * multiplier * bid,
        ask_size: ask_contracts * multiplier * ask,
        ..Default::default()
    }
}

async fn run_ws(
    shard_idx: usize,
    symbols: &[String],
    price_map: &PriceMap,
    signal: &UpdateSignal,
    l2_books: &L2OrderbookMap,
    sym_map: &std::collections::HashMap<String, (String, f64)>,
) -> Result<()> {
    let http = Client::new();
    let resp: Value = http
        .post("https://api-futures.kucoin.com/api/v1/bullet-public")
        .send()
        .await?
        .json()
        .await?;
    let token = resp["data"]["token"]
        .as_str()
        .ok_or_else(|| anyhow!("No KuCoin WS token"))?;
    let endpoint = resp["data"]["instanceServers"][0]["endpoint"]
        .as_str()
        .unwrap_or("wss://ws-api-futures.kucoin.com");
    let connect_id = format!("cn_{}_{}", shard_idx, uuid::Uuid::new_v4());
    let (mut ws, _) = connect_async_tls_with_config(
        &format!("{}?token={}&connectId={}", endpoint, token, connect_id),
        None,
        false,
        None,
    )
    .await
    .context("KuCoin WS connect failed")?;

    // Subscribe to L1 ticker stream for this shard's symbols
    for chunk in symbols.chunks(50) {
        let topic = format!("/contractMarket/tickerV2:{}", chunk.join(","));
        let sub_id = format!("sub_{}_{}", shard_idx, uuid::Uuid::new_v4());
        ws.send(Message::Text(json!({"id": sub_id, "type": "subscribe", "topic": topic, "privateChannel": false, "response": true}).to_string().into())).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // A permanent BTC depth stream supplies venue health and warmup headroom.
    // Executable candidate/position books use the demand-driven Pro 10 ms feed;
    // subscribing all ~680 contracts here floods small VPS receive queues and
    // starves the independent Binance feed.
    for symbol in symbols
        .iter()
        .filter(|symbol| is_classic_depth_baseline(symbol))
    {
        let topic = format!("/contractMarket/level2Depth5:{symbol}");
        ws.send(Message::Text(json!({"id":uuid::Uuid::new_v4().to_string(),"type":"subscribe","topic":topic,"privateChannel":false,"response":true}).to_string().into())).await?;
        tokio::time::sleep(Duration::from_millis(110)).await;
    }

    #[derive(Deserialize)]
    struct KucoinMsg<'a> {
        topic: Option<String>,
        #[serde(rename = "type")]
        msg_type: &'a str,
        #[serde(borrow)]
        data: Option<KucoinData<'a>>,
    }

    #[derive(Deserialize)]
    struct KucoinData<'a> {
        timestamp: Option<i64>,
        ts: Option<i64>,
        sequence: Option<i64>,
        bids: Option<Vec<Vec<serde_json::Value>>>,
        asks: Option<Vec<Vec<serde_json::Value>>>,
        symbol: Option<&'a str>,
        #[serde(
            deserialize_with = "de_opt_f64_or_str",
            rename = "bestBidPrice",
            default
        )]
        bid: Option<f64>,
        #[serde(
            deserialize_with = "de_opt_f64_or_str",
            rename = "bestAskPrice",
            default
        )]
        ask: Option<f64>,
        #[serde(
            deserialize_with = "de_opt_f64_or_str",
            rename = "bestBidSize",
            default
        )]
        bid_qty: Option<f64>,
        #[serde(
            deserialize_with = "de_opt_f64_or_str",
            rename = "bestAskSize",
            default
        )]
        ask_qty: Option<f64>,
        #[serde(deserialize_with = "de_opt_f64_or_str", default)]
        price: Option<f64>,
    }

    fn de_opt_f64_or_str<'de, D>(deserializer: D) -> std::result::Result<Option<f64>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Any<'a> {
            Float(f64),
            Str(&'a str),
        }
        Ok(match Option::<Any>::deserialize(deserializer)? {
            Some(Any::Float(f)) => Some(f),
            Some(Any::Str(s)) => s.parse().ok(),
            None => None,
        })
    }

    // Ensure kucoin map exists for mutably getting later
    price_map.entry("kucoin".to_string()).or_default();

    let mut ping = tokio::time::interval(Duration::from_secs(12));
    let mut sequences: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    loop {
        tokio::select! {
            msg = ws.next() => match msg {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(v) = serde_json::from_str::<KucoinMsg>(&text) {
                        if v.msg_type == "error" { anyhow::bail!("KuCoin subscription rejected"); }
                        if v.msg_type != "message" { continue; }
                        let topic = v.topic.as_deref().unwrap_or("");
                        let raw_sym_from_topic = topic.split(':').nth(1);

                        if let Some(d) = v.data {
                            let raw_sym = d.symbol.or(raw_sym_from_topic);
                            if let Some(raw_sym) = raw_sym {
                                if let Some((sym, mult)) = sym_map.get(raw_sym) {
                                    let now_ms = crate::engine::utils::now_ms();
                                    let depth = topic.starts_with("/contractMarket/level2Depth5:");
                                    let source_ms = if depth {
                                        d.timestamp.or_else(|| d.ts.map(|n| n / 1_000_000))
                                    } else {
                                        d.ts.map(|n| n / 1_000_000)
                                    };
                                    let Some(source_ms) = source_ms.filter(|t|(0..=750).contains(&(now_ms-*t))) else {continue;};
                                    let Some(seq) = d.sequence else { continue; };
                                    // A tickerV2 topic spans a chunk of symbols. Its
                                    // sequence is only comparable within a symbol.
                                    let seq_key = format!("{topic}:{raw_sym}");
                                    if sequences.get(&seq_key).is_some_and(|old| seq <= *old) {
                                        continue;
                                    }
                                    sequences.insert(seq_key, seq);
                                    if depth {
                                        let Some((bids, asks)) = validated_depth_snapshot(
                                            d.bids.as_deref(),
                                            d.asks.as_deref(),
                                            *mult,
                                        ) else { continue; };
                                        if publish_depth_book(
                                            l2_books, price_map, sym,
                                            L2Snapshot {
                                                bids,
                                                asks,
                                                updated_ms: source_ms,
                                                received_ms: now_ms,
                                                kucoin_pro: false,
                                                kucoin_pro_sequence: 0,
                                                binance_update_id: 0,
                                                transaction_ms: 0,
                                            },
                                        ) {
                                            signal.notify_one();
                                        }
                                        continue;
                                    }
                                    if l2_books
                                        .get(&format!("kucoin:{}", sym))
                                        .map(|book| book.updated_ms >= source_ms)
                                        .unwrap_or(false)
                                    {
                                        continue;
                                    }
                                    let bid: f64 = match d.bid { Some(v) if v.is_finite() && v > 0.0 => v, _ => continue };
                                    let ask: f64 = match d.ask { Some(v) if v.is_finite() && v > 0.0 => v, _ => continue };
                                    if bid >= ask { continue; }
                                    let bid_qty = d.bid_qty.unwrap_or(0.0);
                                    let ask_qty = d.ask_qty.unwrap_or(0.0);
                                    let price = d.price.unwrap_or((bid+ask)/2.0);
                                    if !bid_qty.is_finite()
                                        || !ask_qty.is_finite()
                                        || bid_qty < 0.0
                                        || ask_qty < 0.0
                                        || !price.is_finite()
                                        || price <= 0.0
                                    {
                                        continue;
                                    }

                                    if let Some(mut ex_map) = price_map.get_mut("kucoin") {
                                        if !apply_price_update(
                                            &mut ex_map,
                                            sym,
                                            classic_ticker((bid, bid_qty), (ask, ask_qty), price, *mult),
                                            source_ms,
                                            TickerSource::L1(seq),
                                        ) {
                                            continue;
                                        }
                                    }
                                    signal.notify_one();
                                }
                            }
                        }
                    }
                }
                Some(Ok(Message::Close(_))) | None => break,
                Some(Err(e)) => return Err(e.into()),
                _ => {}
            },
            _ = ping.tick() => {
                let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as i64;
                ws.send(Message::Text(json!({"id": format!("{}", ts), "type": "ping"}).to_string().into())).await?;
            }

        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;

    fn levels(value: serde_json::Value) -> Vec<Vec<serde_json::Value>> {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn classic_ticker_uses_bid_and_ask_for_notional() {
        let ticker = classic_ticker((99.0, 4.0), (103.0, 6.0), 100.0, 0.5);
        assert_eq!(ticker.bid_size, 198.0);
        assert_eq!(ticker.ask_size, 309.0);
        assert_eq!(ticker.price, 100.0);
    }

    #[test]
    fn classic_discovery_keeps_one_depth_baseline_and_five_universe_sockets() {
        assert!(is_classic_depth_baseline("XBTUSDTM"));
        assert!(!is_classic_depth_baseline("ETHUSDTM"));
        assert_eq!(681usize.div_ceil(CLASSIC_SYMBOLS_PER_SHARD), 5);
    }

    #[test]
    fn discovery_keeps_aixbt_separate_from_xbt_and_inverse_contracts() {
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let payload = json!({"code":"200000","data":[
            {"symbol":"AIXBTUSDTM","multiplier":"10","turnoverOf24h":1805390.5318,"supportCross":false},
            {"symbol":"XBTUSDTM","multiplier":0.001},
            {"symbol":"XBTUSDM","multiplier":1},
            {"symbol":"OTHERUSDTM","multiplier":1,"isInverse":true}
        ]});
        let universe = parse_contract_universe(StatusCode::OK, &payload, &prices, &ctx, 1_000).unwrap();
        assert_eq!(universe.symbols, vec!["AIXBTUSDTM", "XBTUSDTM"]);
        assert_eq!(universe.symbol_map["AIXBTUSDTM"], ("AIXBTUSDT".to_string(), 10.0));
        assert_eq!(prices.get("kucoin").unwrap()["AIXBTUSDT"].vol, 1805390.5318);
    }

    #[test]
    fn rejected_contract_snapshots_preserve_prices_turnover_and_funding() {
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let mut original = test_price(100.0);
        original.last_updated = 8;
        original.vol = 600_000.0;
        original.volume_updated_ms = 7_000;
        original.funding_rate = 0.001;
        prices.insert("kucoin".into(), HashMap::from([("AUSDT".into(), original)]));
        let data = json!([
            {"symbol":"AUSDTM","multiplier":1,"turnoverOf24h":10},
            {"symbol":"BUSDTM","multiplier":1,"turnoverOf24h":20}
        ]);
        let valid = json!({"code":"200000","data":data});
        for (status, payload) in [
            (StatusCode::PARTIAL_CONTENT, valid.clone()),
            (StatusCode::TOO_MANY_REQUESTS, valid),
            (StatusCode::OK, json!({"code":"400100","data":data})),
            (StatusCode::OK, json!({"data":data})),
            (StatusCode::OK, json!({"code":"200000","data":null})),
            (StatusCode::OK, json!({"code":"200000","data":[]})),
            (StatusCode::OK, json!({"code":"200000","data":[
                {"symbol":"AUSDTM","multiplier":1,"turnoverOf24h":0},
                {"symbol":"AUSDTM","multiplier":1,"turnoverOf24h":600000}
            ]})),
            (StatusCode::OK, json!({"code":"200000","data":[
                {"symbol":"XBTUSDM","multiplier":1},
                {"symbol":"AUSDTM","multiplier":0},
                {"symbol":"BUSDTM","multiplier":1,"isInverse":true}
            ]})),
        ] {
            assert!(parse_contract_universe(status, &payload, &prices, &ctx, 9_000).is_err());
            let venue = prices.get("kucoin").unwrap();
            assert_eq!(venue.len(), 1);
            let ticker = &venue["AUSDT"];
            assert_eq!((ticker.bid, ticker.ask, ticker.last_updated), (100.0, 101.0, 8));
            assert_eq!((ticker.vol, ticker.volume_updated_ms), (600_000.0, 7_000));
            assert_eq!(ticker.funding_rate, 0.001);
        }
    }

    #[test]
    fn contract_requests_respect_retry_after_without_shortening_rate_limits() {
        let mut headers = reqwest::header::HeaderMap::new();
        let pause = |status, headers: &reqwest::header::HeaderMap| {
            contract_pause(status, headers).as_secs()
        };
        assert_eq!(pause(StatusCode::OK, &headers), 0);
        assert_eq!(pause(StatusCode::TOO_MANY_REQUESTS, &headers), 300);
        headers.insert(reqwest::header::RETRY_AFTER, "5".parse().unwrap());
        assert_eq!(pause(StatusCode::IM_A_TEAPOT, &headers), 600);
        headers.insert(reqwest::header::RETRY_AFTER, "910".parse().unwrap());
        assert_eq!(pause(StatusCode::TOO_MANY_REQUESTS, &headers), 910);
        assert_eq!(pause(StatusCode::SERVICE_UNAVAILABLE, &headers), 910);
    }

    fn linear_contract(symbol: &str) -> Value {
        json!({
            "symbol":symbol, "status":"Open", "isInverse":false, "settleCurrency":"USDT",
            "supportCross":true, "lotSize":1, "multiplier":"0.001", "tickSize":"0.1",
            "maxOrderQty":1000000, "turnoverOf24h":600000
        })
    }

    #[test]
    fn only_a_changed_multiplier_waits_for_confirmation_after_stream_rebuild() {
        use crate::engine::specification::current_grid;
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let parse = |multiplier, now| {
            let mut a = linear_contract("XBTUSDTM");
            a["multiplier"] = json!(multiplier);
            let rows = json!({"code":"200000", "data":[a,linear_contract("ETHUSDTM")]});
            parse_contract_universe(StatusCode::OK, &rows, &prices, &ctx, now).unwrap()
        };
        let key = "kucoin:BTCUSDT";
        let active = parse(0.001, 1_000);
        assert_eq!(current_grid(&ctx, key, 1_000).unwrap().1, 0.001);
        let changed = parse(0.01, 61_000);
        let mut pending = HashSet::new();
        assert!(active.needs_rebuild(&changed, &mut pending));
        assert!(current_grid(&ctx, key, 61_000).is_none());
        assert_eq!(*ctx.multipliers.get(key).unwrap(), 0.01);
        assert_eq!(*ctx.tick_sizes.get(key).unwrap(), 0.1);
        let other = current_grid(&ctx, "kucoin:ETHUSDT", 61_000).unwrap();
        assert_eq!((other.0.fetched_ms, other.1), (61_000, 0.001));
        assert_eq!(changed, parse(0.01, 121_000));
        let restored = current_grid(&ctx, key, 121_000).unwrap();
        assert_eq!((restored.0.fetched_ms, restored.1), (121_000, 0.01));
    }

    #[test]
    fn one_snapshot_controls_both_turnover_and_entry_units() {
        use crate::engine::specification::current_grid;
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let key = "kucoin:BTCUSDT";
        let a = linear_contract("XBTUSDTM");
        let b = linear_contract("ETHUSDTM");
        let rows = json!({"code":"200000","data":[a,b]});
        let parse = |status, data: &Value, now| {
            parse_contract_universe(status, data, &prices, &ctx, now)
        };
        let active = parse(StatusCode::OK, &rows, 1_000).unwrap();
        let stamp = || prices.get("kucoin").unwrap()["BTCUSDT"].volume_updated_ms;
        assert_eq!(stamp(), 1_000);
        assert_eq!(current_grid(&ctx, key, 1_000).unwrap().0.fetched_ms, stamp());
        for (status, bad) in [
            (StatusCode::TOO_MANY_REQUESTS, rows.clone()),
            (StatusCode::PARTIAL_CONTENT, rows.clone()),
            (StatusCode::OK, json!({"code":"400100","data":[b]})),
            (StatusCode::OK, json!({"code":"200000","data":[]})),
        ] {
            assert!(parse(status, &bad, 300_000).is_err());
            assert_eq!(stamp(), 1_000);
            assert_eq!(current_grid(&ctx, key, 601_000).unwrap().0.fetched_ms, 1_000);
            assert!(current_grid(&ctx, key, 601_001).is_none());
        }

        let missing = json!({"code":"200000","data":[b]});
        let partial = parse(StatusCode::OK, &missing, 310_000).unwrap();
        let mut pending = HashSet::new();
        assert!(!active.needs_rebuild(&partial, &mut pending));
        assert_eq!(stamp(), 0);
        assert!(current_grid(&ctx, key, 310_000).is_none());
        assert_eq!(*ctx.multipliers.get(key).unwrap(), 0.001);
        assert_eq!(*ctx.tick_sizes.get(key).unwrap(), 0.1);

        let mut invalid = a.clone();
        invalid["supportCross"] = json!(false);
        parse(StatusCode::OK, &rows, 320_000).unwrap();
        let blocked = json!({"code":"200000","data":[invalid,b]});
        let fresh = parse(StatusCode::OK, &blocked, 330_000).unwrap();
        assert_eq!(fresh, active);
        assert_eq!(stamp(), 330_000);
        assert!(current_grid(&ctx, key, 330_000).is_none());

        invalid["multiplier"] = json!(0);
        for rejected in [json!([invalid]), json!([a,invalid,b]), json!([invalid,a,b]), json!([a,a,b])] {
            parse(StatusCode::OK, &rows, 340_000).unwrap();
            assert!(current_grid(&ctx, key, 340_000).is_some());
            let malformed = json!({"code":"200000","data":rejected});
            assert!(parse(StatusCode::OK, &malformed, 350_000).is_err());
            assert_eq!(stamp(), 340_000);
            assert!(current_grid(&ctx, key, 350_000).is_none());
            assert_eq!(ctx.specifications.get("kucoin:ETHUSDT").unwrap().fetched_ms, 340_000);
            assert_eq!(*ctx.multipliers.get(key).unwrap(), 0.001);
            assert_eq!(*ctx.tick_sizes.get(key).unwrap(), 0.1);
        }
    }

    #[test]
    fn missing_contract_revokes_turnover_before_dropping_price_streams() {
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let parse = |rows: Value, now| {
            let payload = json!({"code":"200000", "data":rows});
            parse_contract_universe(StatusCode::OK, &payload, &prices, &ctx, now).unwrap()
        };
        let a = json!({"symbol":"AUSDTM","multiplier":1,"turnoverOf24h":600000});
        let b = json!({"symbol":"BUSDTM","multiplier":1,"turnoverOf24h":700000});
        let active = parse(json!([a, b]), 1_000);
        prices.get_mut("kucoin").unwrap().get_mut("AUSDT").unwrap().bid = 22.0;
        let partial = parse(json!([b]), 2_000);
        let mut pending = HashSet::new();
        assert!(!active.needs_rebuild(&partial, &mut pending));
        {
            let venue = prices.get("kucoin").unwrap();
            let missing = &venue["AUSDT"];
            assert_eq!((missing.bid, missing.vol, missing.volume_updated_ms), (22.0, 0.0, 0));
            assert_eq!(venue["BUSDT"].volume_updated_ms, 2_000);
        }
        let restored = parse(json!([b, a]), 3_000);
        assert!(!active.needs_rebuild(&restored, &mut pending));
        assert_eq!(prices.get("kucoin").unwrap()["AUSDT"].vol, 600_000.0);
        assert!(!active.needs_rebuild(&partial, &mut pending));
        assert!(active.needs_rebuild(&partial, &mut pending));
        let changed = parse(json!([{"symbol":"BUSDTM","multiplier":2}]), 4_000);
        pending.clear();
        assert!(active.needs_rebuild(&changed, &mut pending));
    }

    #[test]
    fn removing_different_contracts_never_confirms_an_unrelated_omission() {
        use crate::engine::specification::current_grid;
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let parse = |symbols: &[&str], now| {
            let contracts: Vec<_> = symbols.iter().map(|symbol| linear_contract(symbol)).collect();
            let payload = json!({"code":"200000", "data":contracts});
            parse_contract_universe(StatusCode::OK, &payload, &prices, &ctx, now).unwrap()
        };
        let (a, b, c) = ("AUSDTM", "BUSDTM", "CUSDTM");
        let active = parse(&[a, b, c], 1_000);
        let mut pending = HashSet::new();
        assert!(!active.needs_rebuild(&parse(&[b, c], 61_000), &mut pending));
        assert!(!active.needs_rebuild(&parse(&[a, c], 121_000), &mut pending));
        assert!(current_grid(&ctx, "kucoin:AUSDT", 121_000).is_some());
        assert!(current_grid(&ctx, "kucoin:BUSDT", 121_000).is_none());
        assert_eq!(prices.get("kucoin").unwrap()["BUSDT"].volume_updated_ms, 0);
        // B is now confirmed but A only just disappeared again. Do not
        // tear down the stream for A until its absence is confirmed too.
        assert!(!active.needs_rebuild(&parse(&[c], 181_000), &mut pending));
        // A returns. The remaining omission B is confirmed on its own.
        assert!(active.needs_rebuild(&parse(&[c, a], 241_000), &mut pending));

        let mut pending = HashSet::new();
        assert!(!active.needs_rebuild(&parse(&[a, c], 301_000), &mut pending));
        assert!(active.needs_rebuild(&parse(&[a, c, "DUSDTM"], 361_000), &mut pending));
    }

    #[test]
    fn discovery_uses_the_preflight_rate_and_clears_stale_contract_metadata() {
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let payload = json!({"code":"200000","data":[
            {"symbol":"AUSDTM","multiplier":"0.001","turnoverOf24h":"600000",
             "period":1,"predictedFundingFeeRate":"-0.003","fundingFeeRate":0.001},
            {"symbol":"BUSDTM","multiplier":1,"period":1,"fundingFeeRate":"0.002"},
            {"symbol":"CUSDTM","multiplier":1,"period":0,"predictedFundingFeeRate":"-0.02"},
            {"symbol":"DUSDTM","turnoverOf24h":600000}
        ]});
        let universe = parse_contract_universe(StatusCode::OK, &payload, &prices, &ctx, 1_000).unwrap();
        assert_eq!(universe.symbol_map["AUSDTM"].1, 0.001);
        assert!(!universe.symbol_map.contains_key("DUSDTM"));
        {
            let venue = prices.get("kucoin").unwrap();
            assert_eq!(venue["AUSDT"].vol, 600_000.0);
            assert_eq!(venue["AUSDT"].volume_updated_ms, 1_000);
            assert_eq!(venue["AUSDT"].funding_rate, -0.003);
            assert_eq!(venue["BUSDT"].funding_rate, 0.002);
            assert_eq!(venue["CUSDT"].funding_rate, 0.0);
        }
        let missing = json!({"code":"200000","data":[{"symbol":"AUSDTM","multiplier":0.001}]});
        parse_contract_universe(StatusCode::OK, &missing, &prices, &ctx, 2_000).unwrap();
        let venue = prices.get("kucoin").unwrap();
        assert_eq!(venue["AUSDT"].vol, 0.0);
        assert_eq!(venue["AUSDT"].volume_updated_ms, 2_000);
        assert_eq!(venue["AUSDT"].funding_rate, 0.0);
    }

    #[test]
    fn turnover_refresh_keeps_streams_but_identity_changes_require_rebuild() {
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let payload = serde_json::json!({"code":"200000","data":[
            {"symbol":"XBTUSDTM","multiplier":0.001,"turnoverOf24h":400000.0,"period":1,"fundingFeeRate":0.0002},
            {"symbol":"ETHUSDTM","multiplier":0.01,"turnoverOf24h":900000.0,"period":0,"fundingFeeRate":-0.0001},
            {"symbol":"ETHUSDM","multiplier":0.01,"turnoverOf24h":1.0}
        ]});
        let initial = parse_contract_universe(StatusCode::OK, &payload, &prices, &ctx, 1_000).unwrap();
        assert_eq!(initial.symbols, vec!["ETHUSDTM", "XBTUSDTM"]);
        assert_eq!(
            initial.symbol_map["XBTUSDTM"],
            ("BTCUSDT".to_string(), 0.001),
        );
        assert_eq!(
            prices.get("kucoin").unwrap().get("BTCUSDT").unwrap().vol,
            400_000.0,
        );
        assert_eq!(
            prices
                .get("kucoin")
                .unwrap()
                .get("BTCUSDT")
                .unwrap()
                .funding_rate,
            0.0002,
        );
        assert_eq!(
            prices
                .get("kucoin")
                .unwrap()
                .get("ETHUSDT")
                .unwrap()
                .funding_rate,
            0.0,
        );

        let volume_only = serde_json::json!({"code":"200000","data":[
            {"symbol":"ETHUSDTM","multiplier":0.01,"turnoverOf24h":950000.0},
            {"symbol":"XBTUSDTM","multiplier":0.001,"turnoverOf24h":430000.0}
        ]});
        let refreshed = parse_contract_universe(StatusCode::OK, &volume_only, &prices, &ctx, 2_000).unwrap();
        assert_eq!(initial, refreshed);
        assert_eq!(prices.get("kucoin").unwrap()["BTCUSDT"].volume_updated_ms, 2_000);
        assert_eq!(
            prices.get("kucoin").unwrap().get("BTCUSDT").unwrap().vol,
            430_000.0,
        );
        assert_eq!(
            prices
                .get("kucoin")
                .unwrap()
                .get("BTCUSDT")
                .unwrap()
                .funding_rate,
            0.0,
        );

        let multiplier_change = serde_json::json!({"code":"200000","data":[
            {"symbol":"ETHUSDTM","multiplier":0.02,"turnoverOf24h":950000.0},
            {"symbol":"XBTUSDTM","multiplier":0.001,"turnoverOf24h":430000.0}
        ]});
        assert_ne!(
            initial,
            parse_contract_universe(StatusCode::OK, &multiplier_change, &prices, &ctx, 3_000).unwrap(),
        );

        let new_symbol = serde_json::json!({"code":"200000","data":[
            {"symbol":"ETHUSDTM","multiplier":0.01,"turnoverOf24h":950000.0},
            {"symbol":"XBTUSDTM","multiplier":0.001,"turnoverOf24h":430000.0},
            {"symbol":"NEWUSDTM","multiplier":1.0,"turnoverOf24h":100000.0}
        ]});
        assert_ne!(
            initial,
            parse_contract_universe(StatusCode::OK, &new_symbol, &prices, &ctx, 4_000).unwrap(),
        );
    }

    #[test]
    fn depth_snapshot_is_strict_sorted_and_converts_contracts_to_base_units() {
        let bids = levels(serde_json::json!([["100", 2], ["99", "3"]]));
        let asks = levels(serde_json::json!([["101", 4], ["102", "5"]]));
        let (parsed_bids, parsed_asks) =
            validated_depth_snapshot(Some(&bids), Some(&asks), 10.0).unwrap();
        assert_eq!(parsed_bids, vec![(100.0, 20.0), (99.0, 30.0)]);
        assert_eq!(parsed_asks, vec![(101.0, 40.0), (102.0, 50.0)]);

        let repeated_bid = levels(serde_json::json!([["100", 2], [100.0, 3]]));
        let repeated_ask = levels(serde_json::json!([["101", 4], [101.0, 5]]));
        assert!(validated_depth_snapshot(Some(&repeated_bid), Some(&asks), 10.0).is_none());
        assert!(validated_depth_snapshot(Some(&bids), Some(&repeated_ask), 10.0).is_none());
        let malformed = levels(serde_json::json!([["100", 2], ["bad", 3]]));
        assert!(validated_depth_snapshot(Some(&malformed), Some(&asks), 10.0).is_none());
        let unsorted = levels(serde_json::json!([["99", 2], ["100", 3]]));
        assert!(validated_depth_snapshot(Some(&unsorted), Some(&asks), 10.0).is_none());
        let crossed = levels(serde_json::json!([["101", 2]]));
        assert!(validated_depth_snapshot(Some(&crossed), Some(&asks), 10.0).is_none());
    }

    #[test]
    fn depth_top_updates_discovery_price_without_losing_volume() {
        let mut venue = std::collections::HashMap::from([(
            "TAKEUSDT".to_string(),
            TickerData {
                vol: 42.0,
                volume_updated_ms: 900_000,
                funding_rate: 0.001,
                ..Default::default()
            },
        )]);
        assert!(apply_depth_ticker(
            &mut venue,
            "TAKEUSDT",
            &[(100.0, 2.0), (99.0, 3.0)],
            &[(101.0, 4.0), (102.0, 5.0)],
            1_000_100,
        ));
        let ticker = &venue["TAKEUSDT"];
        assert_eq!(ticker.bid, 100.0);
        assert_eq!(ticker.ask, 101.0);
        assert_eq!(ticker.bid_size, 200.0);
        assert_eq!(ticker.ask_size, 404.0);
        assert_eq!(ticker.vol, 42.0);
        assert_eq!(ticker.volume_updated_ms, 900_000);
        assert_eq!(ticker.funding_rate, 0.001);
        assert_eq!(ticker.last_updated, 1_000);
    }

    #[test]
    fn newest_topic_wins_and_depth_wins_equal_timestamp() {
        use TickerSource::{Depth, L1, Pro};
        assert!(price_update_is_newer(None, 100, L1(1)));
        assert!(price_update_is_newer(Some((100, L1(1))), 100, Depth));
        assert!(!price_update_is_newer(Some((100, Depth)), 100, L1(1)));
        assert!(!price_update_is_newer(Some((101, Depth)), 100, Depth));
        assert!(price_update_is_newer(Some((100, Depth)), 101, L1(1)));
        assert!(price_update_is_newer(Some((100, L1(1))), 100, Pro(1)));
        assert!(!price_update_is_newer(Some((100, Pro(1))), 100, L1(1)));
        assert!(!price_update_is_newer(Some((100, Pro(1))), 100, Depth));
        assert!(!price_update_is_newer(Some((100, Depth)), 100, Pro(1)));
        assert!(!price_update_is_newer(Some((100, Pro(1))), 99, Pro(2)));
    }

    fn test_price(bid: f64) -> TickerData {
        TickerData {
            bid,
            ask: bid + 1.0,
            price: bid + 0.5,
            bid_size: 200.0,
            ask_size: 400.0,
            ..Default::default()
        }
    }

    #[test]
    fn ticker_v2_sequence_breaks_same_ms_ties_without_overriding_depth() {
        use TickerSource::L1;
        let symbol = "KUCOIN_TICKER_V2_TIE_TEST";
        let ms = 1_797_715_125_815;
        let seq = 1_708_519_185_294;
        let mut venue = HashMap::new();
        let quote = |ask| classic_ticker((0.2550, 2.0), (ask, 3.0), 0.2552, 1.0);
        assert!(apply_price_update(&mut venue, symbol, quote(0.2554), ms, L1(seq)));
        assert!(apply_price_update(&mut venue, symbol, quote(0.2555), ms, L1(seq + 1)));
        for (time, update) in [(ms, seq), (ms, seq + 1), (ms - 1, seq + 2)] {
            assert!(!apply_price_update(&mut venue, symbol, quote(0.2554), time, L1(update)));
        }
        assert!(!price_update_is_newer(Some((ms, L1(0))), ms, L1(seq)));
        assert_eq!(venue[symbol].ask, 0.2555);
        assert_eq!(ticker_source_ms(symbol), Some(ms));
        assert!(apply_depth_ticker(
            &mut venue, symbol, &[(0.2551, 2.0)], &[(0.2556, 4.0)], ms,
        ));
        assert!(!apply_price_update(&mut venue, symbol, quote(0.2557), ms, L1(seq + 2)));
        assert_eq!(venue[symbol].ask, 0.2556);
        assert_eq!(ticker_source_ms(symbol), Some(ms));
    }

    #[test]
    fn same_ms_ticker_correction_can_reset_the_directional_premium() {
        let pair = "SAMECLOCKCROSSUSDT";
        let key = format!("{pair}|binance|kucoin");
        let ms = crate::engine::utils::now_ms();
        let prices = PriceMap::default();
        let ctx = EngineContext::default();
        let ts = shared::TechnicalSettings {
            spread_threshold: -1.0,
            intra_spread_max_pct: 0.2,
            ..Default::default()
        };
        for exchange in ["binance", "kucoin"] {
            let quote = TickerData {
                vol: 2_000_000.0,
                volume_updated_ms: ms,
                last_updated: (ms / 1000) as u64,
                ..classic_ticker((0.2552, 2.0), (0.2553, 3.0), 0.25525, 1.0)
            };
            prices.insert(exchange.into(), HashMap::from([(pair.to_string(), quote)]));
        }
        crate::collector::binance::record_ticker_source_ms(pair, ms);
        for (seq, ask, crossed) in [(10, 0.2554, false), (11, 0.2555, true), (12, 0.2554, true)] {
            let quote = classic_ticker((0.2550, 2.0), (ask, 3.0), 0.2552, 1.0);
            assert!(apply_price_update(
                &mut prices.get_mut("kucoin").unwrap(), pair, quote, ms, TickerSource::L1(seq),
            ));
            let _ = crate::spreads::compute_spreads(&prices, 0.0, &ts, &ctx);
            assert_eq!(crate::spreads::crossings::both_directions_blocked(&key, ms), crossed);
            assert_eq!(ticker_source_ms(pair), Some(ms));
        }
    }

    #[test]
    fn delayed_depth_cannot_rewind_a_newer_l1_price_or_its_source() {
        let symbol = "KUCOIN_DEPTH_HANDOFF_TEST";
        let mut venue = HashMap::new();
        assert!(apply_price_update(&mut venue, symbol, test_price(110.0), 1_000_900, TickerSource::L1(1)));
        assert!(!apply_depth_ticker(
            &mut venue, symbol, &[(100.0, 2.0)], &[(101.0, 4.0)], 1_000_800,
        ));
        assert_eq!(venue[symbol].bid, 110.0);
        assert_eq!(venue[symbol].ask, 111.0);
        assert_eq!(venue[symbol].price, 110.5);
        assert_eq!(venue[symbol].last_updated, 1_000);
        assert_eq!(ticker_source_ms(symbol), Some(1_000_900));

        assert!(apply_depth_ticker(
            &mut venue, symbol, &[(112.0, 2.0)], &[(113.0, 4.0)], 1_000_950,
        ));
        assert_eq!(venue[symbol].bid, 112.0);
        assert_eq!(ticker_source_ms(symbol), Some(1_000_950));
    }

    #[test]
    fn shared_price_order_survives_publishers_and_connection_local_state() {
        let symbol = "KUCOIN_L1_HANDOFF_TEST";
        let mut venue = HashMap::new();
        assert!(apply_depth_ticker(
            &mut venue, symbol, &[(110.0, 2.0)], &[(111.0, 4.0)], 2_000_900,
        ));
        // A fresh Classic connection has no local watermark. The shared price
        // source still rejects its delayed/equal-time L1 after a Pro/REST top.
        for source_ms in [2_000_800, 2_000_900] {
            assert!(!apply_price_update(&mut venue, symbol, test_price(100.0), source_ms, TickerSource::L1(1)));
            assert_eq!(venue[symbol].bid, 110.0);
            assert_eq!(ticker_source_ms(symbol), Some(2_000_900));
        }
        assert!(apply_price_update(&mut venue, symbol, test_price(112.0), 2_000_950, TickerSource::L1(1)));
        assert_eq!(venue[symbol].bid, 112.0);
        assert_eq!(ticker_source_ms(symbol), Some(2_000_950));
    }

    #[test]
    fn depth_wins_equal_time_in_either_publisher_order() {
        for (index, depth_first) in [true, false].into_iter().enumerate() {
            let symbol = format!("KUCOIN_EQUAL_TIME_TEST_{index}");
            let mut venue = HashMap::new();
            if !depth_first {
                assert!(apply_price_update(&mut venue, &symbol, test_price(100.0), 3_000_100, TickerSource::L1(1)));
            }
            assert!(apply_depth_ticker(
                &mut venue, &symbol, &[(110.0, 2.0)], &[(111.0, 4.0)], 3_000_100,
            ));
            assert!(!apply_price_update(&mut venue, &symbol, test_price(100.0), 3_000_100, TickerSource::L1(1)));
            assert_eq!(venue[&symbol].bid, 110.0);
            assert_eq!(ticker_source_ms(&symbol), Some(3_000_100));
        }
    }

    #[test]
    fn rejected_price_does_not_poison_the_shared_source() {
        let symbol = "KUCOIN_INVALID_HANDOFF_TEST";
        let mut venue = HashMap::new();
        assert!(!apply_price_update(&mut venue, symbol, test_price(f64::NAN), 4_000_900, TickerSource::L1(1)));
        assert!(!apply_depth_ticker(
            &mut venue, symbol, &[(100.0, f64::MAX)], &[(101.0, 4.0)], 4_000_900,
        ));
        assert!(ticker_source_ms(symbol).is_none());
        assert!(!venue.contains_key(symbol));
        assert!(apply_price_update(&mut venue, symbol, test_price(100.0), 4_000_800, TickerSource::L1(1)));
        assert_eq!(ticker_source_ms(symbol), Some(4_000_800));
    }

    #[test]
    fn late_kucoin_publications_cannot_rewind_the_book_or_claim_pro_freshness() {
        let pair = "PUBLISHUSDT";
        let prices = PriceMap::default();
        prices.insert("kucoin".into(), HashMap::new());
        let books = L2OrderbookMap::default();
        let publish = |source_ms, bid| publish_depth_book(&books, &prices, pair, L2Snapshot {
            bids: vec![(bid, 2.0)], asks: vec![(bid + 1.0, 3.0)],
            updated_ms: source_ms, received_ms: 10_000,
            kucoin_pro: false,
            kucoin_pro_sequence: 0,
            ..Default::default()
        });
        assert!(publish(9_900, 100.0));
        assert!(!publish(9_800, 95.0));
        assert!(!publish(9_900, 96.0));
        assert_eq!(books.get("kucoin:PUBLISHUSDT").unwrap().updated_ms, 9_900);
        assert_eq!(prices.get("kucoin").unwrap()[pair].bid, 100.0);
        assert_eq!(ticker_source_ms(pair), Some(9_900));
        assert!(!pro_depth_is_fresh(&books, pair, 10_000));
    }

    #[test]
    fn same_ms_pro_deltas_publish_the_last_sequence_to_book_and_ticker() {
        let pair = "PROSEQUENCEUSDT";
        let prices = PriceMap::default();
        prices.insert("kucoin".into(), HashMap::new());
        let books = L2OrderbookMap::default();
        let mut book = ProBook::default();
        // Observed XANUSDTM push times and end sequences, synthetic levels.
        let ms = 1_797_697_046_073i64;
        let seq = 1_760_914_833_204i64;
        let initial = json!({
            "t": "snapshot", "d": {"O": seq - 1, "C": seq - 1,
            "b": [[99, 1]], "a": [[102, 3]]}
        });
        assert!(apply_pro_book_message(&mut book, &initial).unwrap());
        for (push, end, bid) in [
            (1_797_697_046_073_681_379i64, seq, 100),
            (1_797_697_046_073_865_440i64, seq + 1, 101),
        ] {
            let delta = json!({
                "t": "delta", "P": push,
                "d": {"O": end, "C": end, "M": (ms - 6) * 1_000_000, "b": [[bid, 2]], "a": []}
            });
            let received = ms + 136;
            let (updated, _) = advance_pro_book(&mut book, &delta, received).unwrap().unwrap();
            let snapshot = pro_book_snapshot(&book, 1.0, updated, received).unwrap();
            assert!(publish_depth_book(&books, &prices, pair, snapshot));
        }
        {
            let stored = books.get("kucoin:PROSEQUENCEUSDT").unwrap();
            assert_eq!(stored.kucoin_pro_sequence, seq + 1);
            assert_eq!((stored.updated_ms, stored.received_ms), (ms, ms + 136));
            assert_eq!(stored.bids[0], (101.0, 2.0));
        }
        assert!(pro_depth_is_fresh(&books, pair, ms + 744));
        assert!(!pro_depth_is_fresh(&books, pair, ms + 745));
        let mut venue = prices.get_mut("kucoin").unwrap();
        // Simulate a delayed ticker write after the book lock was released.
        for late in [TickerSource::Pro(seq), TickerSource::Pro(seq + 1), TickerSource::Depth] {
            assert!(!apply_depth_ticker_from(
                &mut venue, pair, &[(100.0, 4.0)], &[(102.0, 1.0)], ms, late,
            ));
        }
        assert_eq!(venue[pair].bid, 101.0);
        assert_eq!(venue[pair].bid_size, 202.0);
        assert_eq!(venue[pair].ask, 102.0);
        assert_eq!(ticker_source_ms(pair), Some(ms));
        assert!(apply_price_update(&mut venue, pair, test_price(105.0), ms + 1, TickerSource::L1(1)));
        assert!(!apply_depth_ticker_from(
            &mut venue, pair, &[(101.0, 2.0)], &[(102.0, 3.0)], ms, TickerSource::Pro(seq + 2),
        ));
        assert_eq!(venue[pair].bid, 105.0);
        assert_eq!(ticker_source_ms(pair), Some(ms + 1));
    }

    #[test]
    fn pro_incremental_book_applies_absolute_updates_and_removals() {
        let mut book = ProBook::default();
        let snapshot = json!({
            "t": "snapshot",
            "d": {
                "O": 10,
                "C": 10,
                "b": [["100", "2"], ["99", "3"]],
                "a": [["101", "4"], ["102", "5"]]
            }
        });
        assert!(apply_pro_book_message(&mut book, &snapshot).unwrap());
        let delta = json!({
            "t": "delta",
            "d": {
                "O": 11,
                "C": 12,
                "b": [["100", "0"], ["100.5", "7"]],
                "a": [["101", "6"]]
            }
        });
        assert!(apply_pro_book_message(&mut book, &delta).unwrap());
        let L2Snapshot { bids, asks, .. } = pro_book_snapshot(&book, 0.1, 10_000, 10_100).unwrap();
        assert_eq!(book.sequence, 12);
        assert_eq!(bids.iter().map(|level| level.0).collect::<Vec<_>>(), vec![100.5, 99.0]);
        assert_eq!(asks.iter().map(|level| level.0).collect::<Vec<_>>(), vec![101.0, 102.0]);
        assert!((bids[0].1 - 0.7).abs() < 1e-12);
        assert!((bids[1].1 - 0.3).abs() < 1e-12);
        assert!((asks[0].1 - 0.6).abs() < 1e-12);
        assert!((asks[1].1 - 0.5).abs() < 1e-12);
    }

    #[test]
    fn late_pro_frames_build_contiguous_state_without_publishing_stale_depth() {
        let mut book = ProBook::default();
        let event = |kind: &str, seq: i64, push: i64, matched: i64, bids: Value, asks: Value| {
            json!({"t":kind, "P":push * 1_000_000, "d":{
                "O":seq,"C":seq, "M":matched * 1_000_000, "b":bids,"a":asks
            }})
        };
        let delayed_snapshot = event("snapshot", 10, 8000, 8000,
            json!([["100","1"],["99","2"]]), json!([["101","4"]]));
        assert_eq!(advance_pro_book(&mut book, &delayed_snapshot, 10000).unwrap(), None);
        assert_eq!(book.sequence, 10);
        let delayed_delta = event("delta", 11, 9990, 9010, json!([["100","0"]]), json!([]));
        assert_eq!(advance_pro_book(&mut book, &delayed_delta, 10000).unwrap(), None);
        assert_eq!(book.sequence, 11);
        let fresh = event("delta", 12, 10001, 10000, json!([]), json!([["101","7"]]));
        assert_eq!(advance_pro_book(&mut book, &fresh, 10010).unwrap(), Some((10001, false)));
        let snapshot = pro_book_snapshot(&book, 1.0, 10001, 10010).unwrap();
        assert_eq!(snapshot.bids, vec![(99.0, 2.0)]);
        assert_eq!(snapshot.asks, vec![(101.0, 7.0)]);
        assert_eq!(advance_pro_book(&mut book, &delayed_snapshot, 10010).unwrap(), None);
        assert_eq!(book.sequence, 12);
        let invalid = event("delta", 13, 0, 10010, json!([["99","0"]]), json!([]));
        assert_eq!(advance_pro_book(&mut book, &invalid, 10010).unwrap(), None);
        assert_eq!(book.sequence, 12);
        let gap = event("delta", 14, 10012, 10011, json!([]), json!([]));
        assert!(advance_pro_book(&mut book, &gap, 10015).is_err());
    }

    #[test]
    fn late_applied_delta_withdraws_the_old_quote_until_a_fresh_update() {
        let pair = "WITHDRAWUSDT";
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let ctx = EngineContext::default();
        let mut publications = ProPublications::new(&prices, &signal, &ctx.l2_books);
        let mut book = ProBook::default();
        let now = Instant::now();
        let snapshot = base_frame(10, 9_900);
        assert_eq!(publications.advance(pair, 1.0, &mut book, &snapshot, 9_950, now).unwrap(), Some(true));
        publications.advance("PEERUSDT", 1.0, &mut ProBook::default(), &snapshot, 9_950, now).unwrap();
        let key = "kucoin:WITHDRAWUSDT";
        let peer = "binance:WITHDRAWUSDT";
        ctx.l2_books.insert(peer.into(), L2Snapshot {
            bids: vec![(99.0, 5.0)], asks: vec![(100.0, 5.0)],
            updated_ms: 9_900, received_ms: 9_950, ..Default::default()
        });
        let can_price = || crate::engine::scanner::entry_books(&ctx, key, peer, true, 1.0, 10_010).is_some();
        for ignored in [
            remove_bid(10, 9_990, 9_010), // duplicate
            remove_bid(11, 10_001, 10_000), // future push
            remove_bid(11, 9_990, 10_001), // future matching time
        ] {
            assert_eq!(publications.advance(pair, 1.0, &mut book, &ignored, 10_000, now).unwrap(), None);
            assert_eq!(book.sequence, 10);
            assert!(can_price());
        }

        let late = remove_bid(11, 9_990, 9_010);
        assert_eq!(publications.advance(pair, 1.0, &mut book, &late, 10_000, now).unwrap(), None);
        assert_eq!(book.sequence, 11);
        assert!(!can_price());
        assert!(!pro_depth_is_fresh(&ctx.l2_books, pair, 10_000));
        assert!(pro_depth_is_fresh(&ctx.l2_books, "PEERUSDT", 10_000));
        {
            let withdrawn = ctx.l2_books.get(key).unwrap();
            assert!(withdrawn.bids.is_empty() && withdrawn.asks.is_empty());
            assert_eq!((withdrawn.updated_ms, withdrawn.received_ms), (9_900, 0));
        }
        let old_reply = pro_book_snapshot(&book, 1.0, 9_899, 10_000).unwrap();
        assert!(!publish_depth_book(&ctx.l2_books, &prices, pair, L2Snapshot {
            kucoin_pro: false, kucoin_pro_sequence: 0, ..old_reply
        }));
        let mut fresh = remove_bid(12, 10_001, 10_000);
        fresh["d"]["b"] = json!([]);
        fresh["d"]["a"] = json!([["101", "5"]]);
        assert_eq!(publications.advance(pair, 1.0, &mut book, &fresh, 10_010, now).unwrap(), Some(false));
        assert!(can_price());
        assert_eq!(ctx.l2_books.get(key).unwrap().bids, vec![(99.0, 2.0)]);
    }

    fn base_frame(sequence: i64, push_ms: i64) -> Value {
        json!({"t":"snapshot", "P":push_ms * 1_000_000, "d":{
            "O":sequence, "C":sequence, "M":9_000_000_000i64,
            "b":[["100","1"],["99","2"]], "a":[["101","4"]]
        }})
    }

    fn remove_bid(sequence: i64, push_ms: i64, matched_ms: i64) -> Value {
        json!({"t":"delta", "P":push_ms * 1_000_000, "d":{
            "O":sequence, "C":sequence, "M":matched_ms * 1_000_000,
            "b":[["100","0"]], "a":[]
        }})
    }

    #[test]
    fn withdrawn_pro_ticker_cannot_seed_ema_or_replay_the_same_quote() {
        let pair = "WITHDRAWEMAUSDT";
        let key = format!("{pair}|binance|kucoin");
        let ms = crate::engine::utils::now_ms() - 50;
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let ctx = EngineContext::default();
        let ts = shared::TechnicalSettings {
            spread_threshold: -2.0, intra_spread_max_pct: 2.0, ..Default::default()
        };
        for exchange in ["binance", "kucoin"] {
            let tick = TickerData {
                last_updated: (ms / 1000) as u64,
                vol: 2_000_000.0, volume_updated_ms: ms, funding_rate: 0.0007,
                ..test_price(100.0)
            };
            prices.insert(exchange.into(), HashMap::from([(pair.to_owned(), tick)]));
        }
        crate::collector::binance::record_ticker_source_ms(pair, ms);
        let mut publications = ProPublications::new(&prices, &signal, &ctx.l2_books);
        let mut book = ProBook::default();
        let seen = Instant::now();
        let before = pro_depth_recovery_metrics().3;
        publications.advance(pair, 1.0, &mut book, &base_frame(10, ms - 5), ms, seen).unwrap();
        let late = remove_bid(11, ms - 1, ms - 1_000);
        assert_eq!(publications.advance(pair, 1.0, &mut book, &late, ms, seen).unwrap(), None);
        assert!(pro_depth_recovery_metrics().3 > before);
        assert!(!withdraw_pro_ticker(&prices, pair, ms - 5, 10));
        assert_eq!(ticker_source_ms(pair), Some(ms - 5));
        {
            let mut venue = prices.get_mut("kucoin").unwrap();
            let tick = &venue[pair];
            assert_eq!(tick.last_updated, 0);
            assert_eq!((tick.bid, tick.ask, tick.price, tick.bid_size, tick.ask_size), (0.0, 0.0, 0.0, 0.0, 0.0));
            assert_eq!((tick.vol, tick.volume_updated_ms, tick.funding_rate), (2_000_000.0, ms, 0.0007));
            for (stamp, source) in [
                (ms - 6, TickerSource::Pro(12)), (ms - 5, TickerSource::Pro(10)),
                (ms - 5, TickerSource::Depth), (ms - 5, TickerSource::L1(100)),
            ] {
                assert!(!apply_price_update(&mut venue, pair, test_price(100.0), stamp, source));
            }
        }
        // The stale quote would match Binance's midpoint and veto both directions.
        assert!(crate::spreads::compute_spreads(&prices, 0.0, &ts, &ctx).is_empty());
        assert!(!crate::spreads::unverified_ema_keys().contains(&key));
        assert!(!crate::spreads::crossings::both_directions_blocked(&key, ms));
        publications.advance(pair, 1.0, &mut book, &base_frame(12, ms), ms, seen).unwrap();
        assert_eq!(prices.get("kucoin").unwrap()[pair].bid, 100.0);
        let _ = crate::spreads::compute_spreads(&prices, 0.0, &ts, &ctx);
        assert!(crate::spreads::crossings::both_directions_blocked(&key, ms));
    }

    #[test]
    fn pro_withdrawal_preserves_independent_and_newer_tickers() {
        use TickerSource::{Depth, L1, Pro};
        for (index, (stamp, source)) in [
            (9_901, L1(77)), (9_901, Depth), (9_901, Pro(10)), (9_900, Pro(11)),
        ].into_iter().enumerate() {
            let pair = format!("WITHDRAWL1{index}USDT");
            let prices = PriceMap::default();
            prices.insert("kucoin".into(), HashMap::new());
            let signal = UpdateSignal::default();
            let books = L2OrderbookMap::default();
            let mut publications = ProPublications::new(&prices, &signal, &books);
            let mut book = ProBook::default();
            let now = Instant::now();
            publications.advance(&pair, 1.0, &mut book, &base_frame(10, 9_900), 9_950, now).unwrap();
            assert!(apply_price_update(
                &mut prices.get_mut("kucoin").unwrap(), &pair, test_price(105.0), stamp, source,
            ));
            let late = remove_bid(11, 9_990, 9_010);
            publications.advance(&pair, 1.0, &mut book, &late, 10_000, now).unwrap();
            assert!(!pro_depth_is_fresh(&books, &pair, 10_000));
            let venue = prices.get("kucoin").unwrap();
            assert_eq!(venue[&pair].bid, 105.0);
            assert_eq!(venue[&pair].last_updated, 9);
            assert_eq!(*ticker_source_map().get(&pair).unwrap(), (stamp, source));
        }
    }

    #[test]
    fn late_pro_mutation_preserves_a_replacement_from_any_source() {
        let pair = "REPLACEMENTUSDT";
        let now = Instant::now();
        for sequence in [0, 10, 12] {
            let prices = PriceMap::default();
            let signal = UpdateSignal::default();
            let books = L2OrderbookMap::default();
            let mut publications = ProPublications::new(&prices, &signal, &books);
            let mut book = ProBook::default();
            publications.advance(pair, 1.0, &mut book, &base_frame(10, 9_900), 9_950, now).unwrap();
            // Sequence zero covers REST and Classic. A new Pro snapshot may
            // also confirm the same sequence with a later publication time.
            let mut replacement = pro_book_snapshot(&book, 1.0, 9_960, 9_980).unwrap();
            replacement.kucoin_pro = sequence != 0;
            replacement.kucoin_pro_sequence = sequence;
            assert!(publish_depth_book(&books, &prices, pair, replacement));
            let late = remove_bid(11, 9_990, 9_010);
            assert_eq!(publications.advance(pair, 1.0, &mut book, &late, 10_000, now).unwrap(), None);
            let current = books.get("kucoin:REPLACEMENTUSDT").unwrap();
            assert_eq!(current.received_ms, 9_980);
            assert_eq!(current.bids[0].0, 100.0);
            assert_eq!(current.kucoin_pro_sequence, sequence);
        }
    }

    #[test]
    fn confirmed_pro_gap_withdraws_only_the_affected_generation_before_reconnect() {
        let pair = "GAPUSDT";
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let books = L2OrderbookMap::default();
        let mut publications = ProPublications::new(&prices, &signal, &books);
        let mut book = ProBook::default();
        let now = Instant::now();
        let base = base_frame(10, 9_900);
        publications.advance(pair, 1.0, &mut book, &base, 9_950, now).unwrap();
        publications.advance("OTHERUSDT", 1.0, &mut ProBook::default(), &base, 9_950, now).unwrap();
        let gap = remove_bid(12, 9_990, 9_980);
        let mut malformed = gap.clone();
        malformed["d"]["C"] = json!(11);
        assert!(publications.advance(pair, 1.0, &mut book, &malformed, 10_000, now).is_err());
        assert!(pro_depth_is_fresh(&books, pair, 10_000));
        assert!(publications.advance(pair, 1.0, &mut book, &gap, 10_000, now).is_err());
        assert!(!pro_depth_is_fresh(&books, pair, 10_000));
        assert!(pro_depth_is_fresh(&books, "OTHERUSDT", 10_000));
        let mut next = ProBook::default();
        assert_eq!(publications.advance(pair, 1.0, &mut next, &base_frame(11, 10_010), 10_020, now).unwrap(), None);
        assert_eq!(publications.advance(pair, 1.0, &mut next, &base_frame(12, 10_030), 10_040, now).unwrap(), Some(true));
        assert!(pro_depth_is_fresh(&books, pair, 10_040));
    }

    #[test]
    fn reconnect_cannot_replay_a_withdrawn_sequence_or_permanently_block_a_reset() {
        let pair = "RESTARTUSDT";
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let books = L2OrderbookMap::default();
        let mut publications = ProPublications::new(&prices, &signal, &books);
        let mut book = ProBook::default();
        let start = Instant::now();
        publications.advance(pair, 1.0, &mut book, &base_frame(10, 9_900), 9_950, start).unwrap();
        publications.advance(pair, 1.0, &mut book, &remove_bid(11, 9_990, 9_010), 10_000, start).unwrap();
        let mut reconnect = ProBook::default();
        for delay in [100, 750] {
            let seen = start + Duration::from_millis(delay);
            let received = 10_000 + delay as i64;
            let replay = base_frame(10, received - 1);
            assert_eq!(publications.advance(pair, 1.0, &mut reconnect, &replay, received, seen).unwrap(), None);
            assert_eq!(reconnect.sequence, 0);
            assert!(!pro_depth_is_fresh(&books, pair, received));
        }
        // A rejected snapshot leaves the subscription pending. Even a silent
        // channel is still eligible for the normal bounded recovery.
        let raw = "RESTARTUSDTM";
        let wanted = HashSet::from([raw.to_owned()]);
        let started = HashMap::from([(raw.to_owned(), start)]);
        let pending = HashMap::from([(raw.to_owned(), reconnect)]);
        let recovery = ProDepthRecovery::default();
        assert_eq!(recovery.plan(&wanted, &started, &pending, start), (1, None));
        assert_eq!(
            recovery.plan(&wanted, &started, &pending, start + PRO_DEPTH_BASE_TIMEOUT),
            (1, Some(raw)),
        );
        let mut reconnect = ProBook::default();
        let seen = start + Duration::from_millis(751);
        assert_eq!(publications.advance(pair, 1.0, &mut reconnect, &base_frame(1, 10_750), 10_751, seen).unwrap(), Some(true));
        assert!(pro_depth_is_fresh(&books, pair, 10_751));
    }

    #[test]
    fn pro_incremental_book_rejects_sequence_gaps_and_crosses() {
        let mut book = ProBook::default();
        apply_pro_book_message(
            &mut book,
            &json!({
                "t": "snapshot",
                "d": {"O": 20, "C": 20, "b": [["100", "1"]], "a": [["101", "1"]]}
            }),
        )
        .unwrap();
        assert!(apply_pro_book_message(
            &mut book,
            &json!({
                "t": "delta",
                "d": {"O": 22, "C": 22, "b": [], "a": [["101", "2"]]}
            }),
        )
        .is_err());
        apply_pro_book_message(
            &mut book,
            &json!({
                "t": "delta",
                "d": {"O": 21, "C": 21, "b": [["102", "1"]], "a": []}
            }),
        )
        .unwrap();
        assert!(pro_book_snapshot(&book, 1.0, 10_000, 10_100).is_none());
    }

    #[test]
    fn pro_depth_subscription_requests_the_ten_millisecond_orderbook() {
        let subscribe = pro_depth_subscription("XBTUSDTM", true);
        assert_eq!(subscribe["action"], "SUBSCRIBE");
        assert_eq!(subscribe["channel"], "obu");
        assert_eq!(subscribe["tradeType"], "FUTURES");
        assert_eq!(subscribe["symbol"], "XBTUSDTM");
        assert_eq!(subscribe["depth"], "increment@10ms");
        assert_eq!(subscribe["rpiFilter"], 0);
        assert_eq!(subscribe["response"], true);

        let unsubscribe = pro_depth_subscription("XBTUSDTM", false);
        assert_eq!(unsubscribe["action"], "UNSUBSCRIBE");
        assert_eq!(unsubscribe["channel"], "obu");
        assert_eq!(unsubscribe["depth"], "increment@10ms");
    }

    #[test]
    fn pro_depth_retries_only_wanted_symbols_without_a_base() {
        let start = Instant::now();
        let mut recovery = ProDepthRecovery::default();
        let wanted = HashSet::from(["A".to_string(), "B".to_string()]);
        let mut started = HashMap::from([
            ("A".to_string(), start),
            ("B".to_string(), start),
            ("WARM".to_string(), start),
        ]);
        let mut books = HashMap::new();
        // A valid but delayed base was never published. B must not be reset.
        let snapshot = json!({"t":"snapshot", "P":8_000_000_000i64,
            "d":{"O":10, "C":10, "M":8_000_000_000i64, "b":[[100,1]], "a":[[101,2]]}});
        let mut b = ProBook::default();
        assert_eq!(advance_pro_book(&mut b, &snapshot, 10_000).unwrap(), None);
        books.insert("B".to_string(), b);
        let due = start + Duration::from_secs(10);
        let just_before = due - Duration::from_millis(1);
        assert_eq!(recovery.plan(&wanted, &started, &books, just_before), (1, None));

        let mut a = ProBook::default();
        let mut invalid = snapshot.clone();
        invalid["P"] = json!(0);
        let delta = json!({"t":"delta", "P":10_000_000_000i64,
            "d":{"O":11, "C":11, "M":10_000_000_000i64, "b":[[100,2]], "a":[]}});
        assert_eq!(advance_pro_book(&mut a, &invalid, 10_000).unwrap(), None);
        assert_eq!(advance_pro_book(&mut a, &delta, 10_000).unwrap(), None);
        assert_eq!(a.sequence, 0);
        books.insert("A".to_string(), a);
        assert_eq!(recovery.plan(&wanted, &started, &books, due), (1, Some("A")));
        recovery.sent("A", "retry-1", &mut started, due);
        assert_eq!(started["B"], start);
        assert_eq!(books["B"].sequence, 10);
        let a = books.get_mut("A").unwrap();
        assert_eq!(advance_pro_book(a, &snapshot, 10_000).unwrap(), None);
        assert_eq!(advance_pro_book(a, &delta, 10_001).unwrap(), Some((10_000, false)));
        assert_eq!(a.sequence, 11);
        let later = due + Duration::from_secs(60);
        assert_eq!(recovery.plan(&wanted, &started, &books, later), (0, None));
    }

    #[test]
    fn pro_depth_retry_limits_apply_across_symbols_and_wanted_set_changes() {
        let start = Instant::now();
        let after = |ms| start + Duration::from_millis(ms);
        let mut recovery = ProDepthRecovery::default();
        let wanted = HashSet::from(["A".to_string(), "B".to_string()]);
        let mut started = HashMap::from([
            ("A".to_string(), after(1_000)),
            ("B".to_string(), start),
        ]);
        let books = HashMap::new();
        assert_eq!(recovery.plan(&wanted, &started, &books, after(11_000)), (2, Some("B")));
        recovery.sent("B", "retry-1", &mut started, after(11_000));
        assert_eq!(recovery.plan(&wanted, &started, &books, after(15_999)), (2, None));
        assert_eq!(recovery.plan(&wanted, &started, &books, after(16_000)), (2, Some("A")));
        recovery.sent("A", "retry-2", &mut started, after(16_000));
        // Even eviction followed by an ordinary subscription cannot erase the throttle.
        started.remove("B");
        started.insert("B".to_string(), after(17_000));
        assert_eq!(recovery.plan(&wanted, &started, &books, after(40_999)), (2, None));
        assert_eq!(recovery.plan(&wanted, &started, &books, after(41_000)), (2, Some("B")));
        recovery.sent("B", "retry-3", &mut started, after(41_000));
        assert_eq!(recovery.plan(&wanted, &started, &books, after(46_000)), (2, Some("A")));
        recovery.sent("A", "retry-4", &mut started, after(80_000));
        assert_eq!(recovery.recent.len(), 1);
    }

    #[test]
    fn only_current_retry_rejection_rearms_a_base_after_an_in_flight_snapshot() {
        let mut recovery = ProDepthRecovery::default();
        let mut started = HashMap::new();
        let mut books = HashMap::new();
        let wanted = HashSet::from(["A".to_string(), "B".to_string()]);
        let start = Instant::now();
        let now = start + Duration::from_secs(30);
        recovery.sent("A", "retry-old", &mut started, start);
        recovery.sent("B", "retry-peer", &mut started, start + Duration::from_secs(5));
        recovery.sent("A", "retry-current", &mut started, now);
        let snapshot = json!({"t":"snapshot", "P":10_000_000_000i64,
            "d":{"O":10, "C":10, "M":10_000_000_000i64, "b":[[100,1]], "a":[[101,2]]}});
        for raw in ["A", "B"] {
            let book = books.entry(raw.to_owned()).or_insert_with(ProBook::default);
            assert_eq!(advance_pro_book(book, &snapshot, 10_001).unwrap(), Some((10_000, false)));
            started.remove(raw);
        }
        for (id, result) in [("retry-stop", true), ("retry-old", false), ("retry-peer", true)] {
            let ack = json!({"id":id, "result":result});
            assert_eq!(recovery.retry_rejected(&ack, &mut started, &mut books, now).unwrap(), !result);
            assert_eq!(books.len(), 2);
            assert!(started.is_empty());
        }
        assert_eq!(recovery.pending.len(), 1);
        let refused = json!({"id":"retry-current", "result":"false"});
        assert!(recovery.retry_rejected(&refused, &mut started, &mut books, now).unwrap());
        assert!(recovery.pending.is_empty());
        assert_eq!(books["B"].sequence, 10);
        assert!(!books.contains_key("A"));
        assert_eq!(started["A"], now);
        assert_eq!(recovery.plan(&wanted, &started, &books, now), (1, None));
        let due = now + Duration::from_secs(30);
        assert_eq!(recovery.plan(&wanted, &started, &books, due), (1, Some("A")));
    }

    #[test]
    fn pro_depth_retry_requests_and_rejections_are_scoped_to_one_symbol() {
        let mut recovery = ProDepthRecovery::default();
        let mut started = HashMap::new();
        let mut books = HashMap::new();
        let mut rejected = |value: &Value| {
            recovery.retry_rejected(value, &mut started, &mut books, Instant::now())
        };
        let [stop, start] = pro_depth_retry_commands("XBTUSDTM");
        assert_eq!(stop["action"], "UNSUBSCRIBE");
        assert_eq!(start["action"], "SUBSCRIBE");
        assert_ne!(stop["id"], start["id"]);
        for request in [&stop, &start] {
            assert_eq!(request["symbol"], "XBTUSDTM");
            assert_eq!(request["depth"], "increment@10ms");
            let id = request["id"].as_str().unwrap();
            assert!(id.len() <= 40);
            for result in [json!(false), json!("false")] {
                assert!(rejected(&json!({"id":id,"result":result})).unwrap());
            }
            assert!(!rejected(&json!({"id":id,"result":"true"})).unwrap());
        }
        let ordinary = pro_depth_subscription("XBTUSDTM", true);
        assert!(rejected(&json!({"id":ordinary["id"], "result":false})).is_err());
        assert!(rejected(&json!({"code":400})).is_err());
    }

    #[test]
    fn pro_depth_retention_keeps_current_and_newest_warm_symbols() {
        let now = Instant::now();
        let wanted = HashSet::from(["ACTIVE".to_string()]);
        let mut retained = HashMap::from([
            ("ACTIVE".to_string(), now - Duration::from_secs(600)),
            ("EXPIRED".to_string(), now - Duration::from_secs(301)),
        ]);
        for index in 0..20 {
            retained.insert(
                format!("WARM{index}"),
                now - Duration::from_secs(10 + index),
            );
        }

        refresh_pro_depth_retention(&mut retained, &wanted, now);

        assert!(retained.contains_key("ACTIVE"));
        assert!(!retained.contains_key("EXPIRED"));
        assert_eq!(retained.len(), MAX_PRO_DEPTH_RETAINED_SYMBOLS);
        assert!(retained.contains_key("WARM0"));
        assert!(!retained.contains_key("WARM19"));
    }

    #[test]
    fn pro_handoff_keeps_all_active_books_above_the_warm_tail_limit() {
        let now = Instant::now();
        let active: HashSet<_> = (0..=MAX_PRO_DEPTH_RETAINED_SYMBOLS)
            .map(|idx| format!("PAIR{idx}"))
            .collect();
        let mut retained = HashMap::new();
        refresh_pro_depth_retention(&mut retained, &active, now);
        refresh_pro_depth_retention(&mut retained, &HashSet::new(), now + Duration::from_millis(20));
        assert_eq!(retained.len(), active.len());
        refresh_pro_depth_retention(&mut retained, &HashSet::new(), now + Duration::from_secs(2));
        assert_eq!(retained.len(), MAX_PRO_DEPTH_RETAINED_SYMBOLS);
    }

    #[test]
    fn pro_depth_warm_reuse_ignores_transient_wanted_set_rebuild() {
        let now = Instant::now();
        let pair = "MOVUSDTM".to_string();
        let wanted = HashSet::from([pair.clone()]);
        let active = HashSet::new();
        let subscribed = HashSet::from([pair.clone()]);
        let transient = HashMap::from([(pair.clone(), now - Duration::from_millis(20))]);
        let genuinely_idle = HashMap::from([(
            pair,
            now - PRO_DEPTH_WARM_REUSE_MIN_IDLE - Duration::from_millis(1),
        )]);

        assert_eq!(
            pro_depth_warm_reuse_count(&wanted, &active, &subscribed, &transient, now),
            0
        );
        assert_eq!(
            pro_depth_warm_reuse_count(&wanted, &active, &subscribed, &genuinely_idle, now),
            1
        );
    }

    #[test]
    fn pro_snapshot_uses_fresh_push_time_when_idle_matching_time_is_old() {
        let snapshot = json!({
            "t": "snapshot",
            "P": 10_000_000_000i64,
            "d": {"M": 7_000_000_000i64}
        });
        assert_eq!(pro_book_update_ms(&snapshot, 10_100), Some((10_000, 0, true)));

        let stale_push = json!({
            "t": "snapshot",
            "P": 9_000_000_000i64,
            "d": {"M": 9_000_000_000i64}
        });
        assert_eq!(pro_book_update_ms(&stale_push, 10_100), None);
    }

    #[test]
    fn pro_wire_clocks_enforce_receipt_and_the_exact_freshness_limit() {
        let check = |kind: &str, push: i64, matched: i64| {
            pro_book_update_ms(&json!({
                "t":kind, "P":push * 1_000_000, "d":{"M":matched * 1_000_000}
            }), 10_000)
        };
        for kind in ["snapshot", "delta"] {
            let matched = |t| if kind == "delta" { t } else { 0 };
            assert_eq!(check(kind, 10_000, 10_000), Some((10_000, matched(10_000), false)));
            assert_eq!(check(kind, 9_250, 9_250), Some((9_250, matched(9_250), false)));
            assert_eq!(check(kind, 9_249, 9_249), None);
            assert_eq!(check(kind, 10_001, 10_000), None);
            assert_eq!(check(kind, 10_000, 10_001), None);
            assert_eq!(check(kind, 10_000, 50_000), None);
        }
        assert_eq!(check("snapshot", 10_000, 9_249), Some((10_000, 0, true)));
        assert_eq!(check("delta", 10_000, 9_249), None);
    }

    #[test]
    fn delta_expires_by_matching_time_and_replacement_snapshot_uses_its_own_push() {
        let pair = "MATCHCLOCKUSDT";
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let books = L2OrderbookMap::default();
        let mut publications = ProPublications::new(&prices, &signal, &books);
        let mut book = ProBook::default();
        let now = Instant::now();
        let key = "kucoin:MATCHCLOCKUSDT";
        let mut publish = |frame: Value, received| {
            publications.advance(pair, 1.0, &mut book, &frame, received, now).unwrap()
        };
        assert_eq!(publish(base_frame(10, 9_800), 9_810), Some(true));
        // The second frame has an 8 ms push delay and arrives 744 ms after
        // the matching-engine event. Six more ms are usable, seven are not.
        assert_eq!(publish(remove_bid(11, 9_891, 9_883), 10_627), Some(false));
        {
            let current = books.get(key).unwrap();
            assert_eq!((current.updated_ms, current.transaction_ms), (9_891, 9_883));
            assert_eq!(current.kucoin_pro_sequence, 11);
        }
        assert!(pro_depth_is_fresh(&books, pair, 10_633));
        assert!(!pro_depth_is_fresh(&books, pair, 10_634));
        assert_eq!(publish(base_frame(12, 10_640), 10_650), Some(true));
        assert_eq!(books.get(key).unwrap().oldest_source_ms(), 10_640);
        assert!(pro_depth_is_fresh(&books, pair, 11_390));
        assert!(!pro_depth_is_fresh(&books, pair, 11_391));
    }

    #[test]
    fn future_pro_frames_cannot_replace_the_base_or_advance_its_sequence() {
        let mut book = ProBook::default();
        let event = |kind: &str, seq: i64, push: i64, matched: i64, bid: i64| {
            json!({"t":kind, "P":push * 1_000_000, "d":{
                "O":seq, "C":seq, "M":matched * 1_000_000,
                "b":[[bid, 1]], "a":[[103, 1]]
            }})
        };
        let base = event("snapshot", 10, 9_900, 1_000, 100);
        assert_eq!(advance_pro_book(&mut book, &base, 10_000).unwrap(), Some((9_900, true)));
        for kind in ["snapshot", "delta"] {
            for (push, matched) in [(10_001, 10_000), (10_000, 10_001), (9_000, 10_001)] {
                let bad = event(kind, 11, push, matched, 102);
                assert_eq!(advance_pro_book(&mut book, &bad, 10_000).unwrap(), None);
                assert_eq!(book.sequence, 10);
                assert_eq!(book.bids.keys().next_back().unwrap().0, 100.0);
            }
        }
        let valid = event("delta", 11, 10_000, 9_999, 101);
        assert_eq!(advance_pro_book(&mut book, &valid, 10_000).unwrap(), Some((10_000, false)));
        assert_eq!(book.sequence, 11);
        assert_eq!(book.bids.keys().next_back().unwrap().0, 101.0);
    }

    #[test]
    fn pro_delta_still_requires_fresh_matching_engine_time() {
        let fresh = json!({
            "t": "delta",
            "P": "10000000000",
            "d": {"M": "9950000000"}
        });
        assert_eq!(pro_book_update_ms(&fresh, 10_100), Some((10_000, 9_950, false)));

        let stale_matching_time = json!({
            "t": "delta",
            "P": 10_000_000_000i64,
            "d": {"M": 7_000_000_000i64}
        });
        assert_eq!(pro_book_update_ms(&stale_matching_time, 10_100), None);
    }

    #[tokio::test]
    #[ignore = "read-only live KuCoin Pro WebSocket probe"]
    async fn live_pro_incremental_depth_receives_snapshot_without_rest() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
        let prices = std::sync::Arc::new(dashmap::DashMap::new());
        prices.insert("kucoin".to_string(), HashMap::new());
        let signal = std::sync::Arc::new(tokio::sync::Notify::new());
        let books = std::sync::Arc::new(dashmap::DashMap::new());
        let wanted = std::sync::Arc::new(dashmap::DashSet::new());
        wanted.insert("kucoin:BTCUSDT".to_string());
        let normalized = HashMap::from([(
            "BTCUSDT".to_string(),
            ("XBTUSDTM".to_string(), 0.001),
        )]);
        let raw = HashMap::from([(
            "XBTUSDTM".to_string(),
            ("BTCUSDT".to_string(), 0.001),
        )]);
        let mut publications = ProPublications::new(&prices, &signal, &books);
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            run_pro_depth(&mut publications, &wanted, &normalized, &raw),
        )
        .await;
        if let Ok(Err(error)) = result {
            panic!("KuCoin Pro L2 probe failed before timeout: {error}");
        }
        let book = books
            .get("kucoin:BTCUSDT")
            .expect("KuCoin Pro L2 did not publish a BTC snapshot");
        assert!(!book.bids.is_empty());
        assert!(!book.asks.is_empty());
        assert!(book.kucoin_pro);
        drop(book);
        assert!(pro_depth_is_fresh(
            &books,
            "BTCUSDT",
            crate::engine::utils::now_ms()
        ));
    }
}
