//! Binance USDT Futures discovery plus bounded executable-liquidity streams.
//! All-book-ticker finds candidates; bounded top-5 subscriptions verify them.
use anyhow::{anyhow, Context, Result};
use futures_util::{stream::FuturesUnordered, SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio_tungstenite::{client_async_tls, tungstenite::Message};
use tracing::{error, info, warn};

use crate::state::{L2OrderbookMap, L2Snapshot, PriceMap, TickerData, UpdateSignal};

// The stable health probe now follows only BTCUSDT. At that bounded one-symbol
// volume, use Binance's fastest documented partial-depth cadence so the observed
// 250-350 ms route latency still leaves headroom inside the 750 ms freshness gate.
const DEPTH_STREAMS_PER_CONNECTION: usize = 5;
const DEPTH_UPDATE_INTERVAL_MS: u64 = 100;
// Once a route enters the executable candidate set, promote it to Binance's
// fastest documented partial-depth cadence. The bounded health probe uses the
// same cadence; unlike the old all-market stream it carries only one symbol.
const DYNAMIC_DEPTH_UPDATE_INTERVAL_MS: u64 = 100;
const DEPTH_SUBSCRIPTION_REFRESH_SECS: u64 = 1_800;
// Zurich-to-Binance routes can begin near 300 ms and drift past the 750 ms
// execution gate after roughly 35-45 seconds. Rotate independent lanes before
// that point; the stagger keeps at least one admitted socket publishing while
// another performs DNS/TCP/TLS/event-quality selection.
const BASELINE_DEPTH_SESSION_SECS: u64 = 33;
const DYNAMIC_DEPTH_SESSION_SECS: u64 = 25;
const SECOND_DYNAMIC_START_DELAY_SECS: u64 = 12;
// Only change the second lane at a planned reconnect. Deeper streams
// can publish new snapshots when the best five levels are quiet.
const MAX_WIDE_STREAMS: usize = 8;
// Redundant dynamic lanes must never rotate together. Their initial start
// delay is not sufficient: route selection and retry timing eventually make
// two independent fixed-duration loops converge. Coordinate planned rotations
// while keeping the deferred lane connected and publishing.
const MIN_DYNAMIC_ROTATION_STAGGER_SECS: u64 = 10;
// Poll faster than the engine's five-millisecond floor so subscription hand-off
// adds no extra scan cycle.
// This does not send extra exchange traffic: messages are emitted only when
// the deduplicated symbol set actually changes.
const DYNAMIC_DEPTH_REFRESH_MS: u64 = 2;
const DYNAMIC_DEPTH_RETENTION_SECS: u64 = 30;
const DYNAMIC_DEPTH_HANDOFF_GRACE: Duration = Duration::from_secs(1);
const MAX_BASELINE_DEPTH_BACKLOG_MS: i64 = 5_000;
const MAX_BASELINE_CONSECUTIVE_STALE_DEPTH: u32 = 10;
// A stale frame is always dropped by apply_depth_update's 750 ms execution
// gate. Reconnect only for a sustained backlog or a catastrophic one-off lag;
// restarting on a short burst of delayed frames removes every candidate book
// and creates a larger blind window than the rejected frames. The dynamic
// connection multiplexes many symbols, so a frame count does not measure time:
// one delayed update round can contain more messages than the old reconnect
// threshold. Require a continuous wall-clock interval without any fresh
// depth on this socket, including frames already covered by a faster lane.
const MAX_DYNAMIC_DEPTH_BACKLOG_MS: i64 = 10_000;
const MAX_DYNAMIC_STALE_DURATION_MS: u64 = 3_000;
const BASELINE_HEALTH_REFRESH_AGE_MS: i64 = 250;
// Binance documents the all-book websocket with a five-second update speed.
// Refresh the current all-symbol best book once per second so a valid confirmed
// edge is not hidden behind that discovery cadence. The endpoint costs weight
// 5, i.e. 300/minute here, and all
// Binance REST callers still share the 2,200/minute hard stop below the
// documented 2,400/minute limit.
const DISCOVERY_REST_REFRESH_SECS: u64 = 1;
const VOLUME_REFRESH_INTERVAL: Duration = Duration::from_secs(300);
// Public funding metadata is research input for the funding/basis strategy.
// It never authorizes an order by itself; the managed entry path still fetches
// each candidate's funding deadline just in time.
const FUNDING_RATE_REFRESH_SECS: u64 = 60;
// HTTP 403 is not a ban tracked by the shared 418/429 guard.
const FORBIDDEN_RETRY_DELAY: Duration = Duration::from_secs(300);
// 24 ranked candidates plus the profile-wide maximum of 10 owned trades.
pub(crate) const MAX_DYNAMIC_DEPTH_SYMBOLS: usize = 40;
// Binance's documented USD-M market-stream endpoints. The `/public/*` relay
// accepts connections but has been observed delivering ever older events.
const BINANCE_RAW_WS_URL: &str = "wss://fstream.binance.com/ws";
const BINANCE_COMBINED_WS_URL: &str = "wss://fstream.binance.com/stream";
const MAX_MARKET_ROUTE_ATTEMPTS: usize = 4;
const MAX_INITIAL_EVENT_LAG_MS: i64 = 750;
const DEPTH_ROUTE_PROBE_EVENTS: usize = 20;
const MAX_DEPTH_ROUTE_LAG_DRIFT_MS: i64 = 250;
static MARKET_ROUTE_OFFSET: AtomicUsize = AtomicUsize::new(0);
static HEALTH_REST_FALLBACK_SUCCESS: AtomicU64 = AtomicU64::new(0);
static HEALTH_REST_FALLBACK_FAILURE: AtomicU64 = AtomicU64::new(0);
static DISCOVERY_HANDOFF_REJECTIONS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn discovery_handoff_rejections() -> u64 {
    DISCOVERY_HANDOFF_REJECTIONS.load(Ordering::Relaxed)
}

#[derive(Clone, Copy, PartialEq)]
struct TickerVersion {
    source_ms: i64,
    update_id: i64,
}

impl TickerVersion {
    fn follows(self, previous: Self) -> bool {
        self.source_ms >= previous.source_ms
            && (previous.update_id == 0 || self.update_id > previous.update_id)
    }
}

#[derive(Clone, Copy, PartialEq)]
struct BestQuote {
    version: TickerVersion,
    bid: (f64, f64),
    ask: (f64, f64),
}

#[derive(Default)]
struct TickerHistory {
    published: Option<TickerVersion>,
    // A validated L1 seen during depth ownership. Never use its timestamp
    // for the displayed quote or use its prices as execution depth.
    deferred: Option<BestQuote>,
}

#[derive(Clone, Copy)]
enum TopSource {
    Depth,
    Discovery,
    DiscoveryWhileOwned,
}

fn ticker_source_map() -> &'static dashmap::DashMap<String, TickerHistory> {
    static SOURCES: std::sync::OnceLock<dashmap::DashMap<String, TickerHistory>> =
        std::sync::OnceLock::new();
    SOURCES.get_or_init(dashmap::DashMap::new)
}

pub(crate) fn ticker_source_ms(pair: &str) -> Option<i64> {
    ticker_source_map().get(pair)?.published.map(|version| version.source_ms)
}

// All callers hold the Binance price lock. Depth keeps publishing independently
// of faster discovery frames. After expiry, discovery must also catch up with
// versions seen while depth owned the top. An identical repeat may publish once.
fn advance_ticker_version(pair: &str, quote: BestQuote, source: TopSource) -> bool {
    let version = quote.version;
    if version.source_ms <= 0 || version.update_id < 0 {
        return false;
    }
    let mut history = ticker_source_map().entry(pair.to_owned()).or_default();
    if history.published.is_some_and(|last| !version.follows(last)) {
        return false;
    }
    match source {
        TopSource::DiscoveryWhileOwned => {
            if history.deferred.is_none_or(|last| version.follows(last.version)) {
                history.deferred = Some(quote);
            }
            return false;
        }
        TopSource::Discovery => {
            if history.deferred.is_some_and(|last| quote != last && !version.follows(last.version)) {
                DISCOVERY_HANDOFF_REJECTIONS.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            history.deferred = None;
        }
        TopSource::Depth => {
            if history.deferred.is_some_and(|last| {
                version.update_id >= last.version.update_id
                    && version.source_ms >= last.version.source_ms
            }) {
                history.deferred = None;
            }
        }
    }
    history.published = Some(version);
    true
}

#[cfg(test)]
pub(crate) fn record_ticker_source_ms(pair: &str, source_ms: i64) {
    let version = TickerVersion { source_ms, update_id: 0 };
    advance_ticker_version(
        pair,
        BestQuote { version, bid: (0.0, 0.0), ask: (0.0, 0.0) },
        TopSource::Depth,
    );
}

fn dynamic_rotation_is_due(session_elapsed: Duration, last_rotation_elapsed: Duration) -> bool {
    session_elapsed >= Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS)
        && last_rotation_elapsed >= Duration::from_secs(MIN_DYNAMIC_ROTATION_STAGGER_SECS)
}

/// Staggering planned rotations alone cannot cover a peer that is reconnecting
/// or receiving stale depth. Track the usable lifetime of frames on each socket
/// independently of which socket won publication to the shared book.
struct DynamicRotations<const N: usize> {
    origin: Instant,
    fresh_through_ms: [AtomicU64; N],
    // A cached book can remain usable during the start of a backlog. Only
    // timely candidate frames since the last stale one can cover a rotation.
    handoff_through_ms: [AtomicU64; N],
    last_planned: tokio::sync::Mutex<Instant>,
}

impl<const N: usize> DynamicRotations<N> {
    fn new(now: Instant) -> Self {
        Self {
            origin: now,
            fresh_through_ms: std::array::from_fn(|_| AtomicU64::new(0)),
            handoff_through_ms: std::array::from_fn(|_| AtomicU64::new(0)),
            last_planned: tokio::sync::Mutex::new(now),
        }
    }

    fn clock_ms(&self, now: Instant) -> u64 {
        // Zero always denotes a disconnected or unproven session.
        now.saturating_duration_since(self.origin).as_millis() as u64 + 1
    }

    fn observe(&self, lane: usize, received: Instant, symbol: &str, update: &DepthUpdate) {
        // A late frame on this socket can precede the reconnect threshold
        // by seconds. Do not let another lane disconnect on that evidence.
        if matches!(update, DepthUpdate::Stale(_)) {
            self.handoff_through_ms[lane].store(0, Ordering::Release);
            return;
        }
        // BTC is already on the probe socket before SUBSCRIBE. It cannot
        // demonstrate that a replacement is delivering application depth.
        if symbol.is_empty() || symbol.eq_ignore_ascii_case("BTCUSDT") {
            return;
        }
        let lag = match update {
            DepthUpdate::Accepted(lag) | DepthUpdate::Superseded(lag) => *lag,
            _ => return,
        };
        let remaining = MAX_INITIAL_EVENT_LAG_MS - lag.clamp(0, MAX_INITIAL_EVENT_LAG_MS);
        // Different symbols can arrive out of event-time order.
        let through = self.clock_ms(received).saturating_add(remaining as u64);
        self.fresh_through_ms[lane].fetch_max(through, Ordering::Release);
        self.handoff_through_ms[lane].fetch_max(through, Ordering::Release);
    }

    fn disconnected(&self, lane: usize) {
        self.handoff_through_ms[lane].store(0, Ordering::Release);
        self.fresh_through_ms[lane].store(0, Ordering::Release);
    }

    fn claim_rotation(&self, lane: usize, session_start: Instant, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(session_start);
        if elapsed < Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS) {
            return false;
        }
        // A contended claim can wait for the next refresh tick.
        let Ok(mut last) = self.last_planned.try_lock() else {
            return false;
        };
        if !dynamic_rotation_is_due(elapsed, now.saturating_duration_since(*last)) {
            return false;
        }
        let tick = self.clock_ms(now);
        let can_take_over = |other: usize| {
            other != lane && self.handoff_through_ms[other].load(Ordering::Acquire) >= tick
        };
        // Keep the sole healthy lane. Two silent lanes must still be able to
        // recover in turn, at the same intervals as ordinary rotations.
        if N > 1 && self.fresh_through_ms[lane].load(Ordering::Acquire) >= tick
            && !(0..N).any(can_take_over)
        {
            return false;
        }
        self.disconnected(lane);
        *last = now;
        true
    }
}

#[cfg(test)]
pub(crate) fn publish_depth_ticker(
    venue: &mut std::collections::HashMap<String, TickerData>,
    pair: &str,
    bid: (f64, f64),
    ask: (f64, f64),
    source_ms: i64,
) {
    if let Some(ticker) = venue.get_mut(pair) {
        publish_top(ticker, pair, bid, ask, TickerVersion { source_ms, update_id: 0 }, TopSource::Depth);
    }
}

fn publish_top(
    ticker: &mut TickerData,
    pair: &str,
    bid: (f64, f64),
    ask: (f64, f64),
    version: TickerVersion,
    source: TopSource,
) -> bool {
    if !advance_ticker_version(pair, BestQuote { version, bid, ask }, source) {
        return false;
    }
    ticker.bid = bid.0;
    ticker.ask = ask.0;
    ticker.price = (bid.0 + ask.0) / 2.0;
    ticker.bid_size = bid.0 * bid.1;
    ticker.ask_size = ask.0 * ask.1;
    ticker.last_updated = (version.source_ms / 1_000) as u64;
    true
}

/// All full-book writers, including REST prewarm, share the same ordering
/// check. The ticker has a separate source clock because L1 may be newer.
pub(crate) fn publish_depth_book(
    books: &L2OrderbookMap,
    prices: &PriceMap,
    pair: &str,
    book: L2Snapshot,
) -> bool {
    let (Some(&bid), Some(&ask)) = (book.bids.first(), book.asks.first()) else {
        return false;
    };
    let version = TickerVersion {
        source_ms: book.oldest_source_ms(),
        update_id: book.binance_update_id,
    };
    if !crate::state::store_newer_book(books, format!("binance:{pair}"), book) {
        return false;
    }
    if let Some(mut venue) = prices.get_mut("binance") {
        if let Some(ticker) = venue.get_mut(pair) {
            publish_top(ticker, pair, bid, ask, version, TopSource::Depth);
        }
    }
    true
}

pub fn health_rest_fallback_metrics() -> (u64, u64) {
    (
        HEALTH_REST_FALLBACK_SUCCESS.load(Ordering::Relaxed),
        HEALTH_REST_FALLBACK_FAILURE.load(Ordering::Relaxed),
    )
}

type MarketWs =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn event_timestamp_ms(value: &Value) -> Option<i64> {
    value
        .get("E")
        .and_then(Value::as_i64)
        .or_else(|| value.get("data").and_then(event_timestamp_ms))
        .or_else(|| {
            value
                .as_array()
                .and_then(|items| items.iter().find_map(event_timestamp_ms))
        })
}

fn event_lag_ms(text: &str, received_ms: i64) -> Option<i64> {
    let value: Value = serde_json::from_str(text).ok()?;
    event_timestamp_ms(&value).map(|event_ms| received_ms - event_ms)
}

async fn connect_market_route(url: String, address: SocketAddr) -> Result<(MarketWs, String, i64)> {
    let probe_depth_stability = url.contains("@depth");
    let socket = tokio::time::timeout(
        Duration::from_secs(4),
        tokio::net::TcpStream::connect(address),
    )
    .await
    .map_err(|_| anyhow!("TCP timeout via {address}"))?
    .with_context(|| format!("TCP failure via {address}"))?;
    socket
        .set_nodelay(true)
        .with_context(|| format!("TCP_NODELAY failed via {address}"))?;
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(6), client_async_tls(url, socket))
        .await
        .map_err(|_| anyhow!("TLS/WebSocket timeout via {address}"))?
        .with_context(|| format!("TLS/WebSocket failure via {address}"))?;

    // From Zurich, a fast TLS handshake can still lead to a seconds-old event
    // queue. Select on the first exchange-stamped event that is actually usable.
    let first = tokio::time::timeout(Duration::from_secs(7), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    let text = text.to_string();
                    if let Some(lag_ms) = event_lag_ms(&text, crate::engine::utils::now_ms()) {
                        return Ok((text, lag_ms));
                    }
                }
                Some(Ok(Message::Ping(payload))) => ws
                    .send(Message::Pong(payload))
                    .await
                    .with_context(|| format!("Pong failed via {address}"))?,
                Some(Ok(Message::Close(frame))) => {
                    anyhow::bail!("closed before first event via {address}: {frame:?}")
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(anyhow!("receive failure via {address}: {error}")),
                None => anyhow::bail!("ended before first event via {address}"),
            }
        }
    })
    .await
    .map_err(|_| anyhow!("first event timeout via {address}"))??;
    if !(0..=MAX_INITIAL_EVENT_LAG_MS).contains(&first.1) {
        anyhow::bail!("stale first event via {address}: lag_ms={}", first.1);
    }
    if !probe_depth_stability {
        return Ok((ws, first.0, first.1));
    }

    // The problematic Zurich routes often look fresh once and then accumulate
    // a queue immediately. Require a short stable series before admitting a
    // critical depth socket into the candidate path.
    let stable = tokio::time::timeout(Duration::from_secs(4), async {
        let mut latest = first;
        let mut min_lag = latest.1;
        let mut accepted = 1usize;
        while accepted < DEPTH_ROUTE_PROBE_EVENTS {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    let text = text.to_string();
                    let Some(lag_ms) = event_lag_ms(&text, crate::engine::utils::now_ms()) else { continue; };
                    min_lag = min_lag.min(lag_ms);
                    if !(0..=MAX_INITIAL_EVENT_LAG_MS).contains(&lag_ms)
                        || lag_ms > min_lag + MAX_DEPTH_ROUTE_LAG_DRIFT_MS {
                        anyhow::bail!("unstable depth route via {address}: lag_ms={lag_ms} min_lag_ms={min_lag}");
                    }
                    latest = (text, lag_ms);
                    accepted += 1;
                }
                Some(Ok(Message::Ping(payload))) => ws.send(Message::Pong(payload)).await
                    .with_context(|| format!("probe Pong failed via {address}"))?,
                Some(Ok(Message::Close(frame))) => anyhow::bail!("closed during depth probe via {address}: {frame:?}"),
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(anyhow!("depth probe failed via {address}: {error}")),
                None => anyhow::bail!("ended during depth probe via {address}"),
            }
        }
        Ok(latest)
    }).await.map_err(|_| anyhow!("depth stability probe timed out via {address}"))??;
    Ok((ws, stable.0, stable.1))
}

async fn connect_market_ws(url: &str) -> Result<(MarketWs, String)> {
    const HOST: &str = "fstream.binance.com";
    let addresses =
        tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host((HOST, 443)))
            .await
            .map_err(|_| anyhow!("Binance market WS DNS lookup timed out"))?
            .context("Binance market WS DNS lookup failed")?;

    // Oracle-to-Binance routing is asymmetric: individual DNS targets can
    // black-hole TCP or TLS while their siblings remain healthy. Race complete
    // TLS/WebSocket handshakes so one bad address cannot consume the caller's
    // entire reconnect budget. The original hostname stays in `url`, preserving
    // the correct TLS SNI and HTTP Host header.
    let mut addresses: Vec<_> = addresses.collect();
    addresses.sort_unstable();
    addresses.dedup();
    if addresses.is_empty() {
        anyhow::bail!("Binance market WS DNS returned no addresses");
    }
    let address_count = addresses.len();
    let attempt_count = address_count.min(MAX_MARKET_ROUTE_ATTEMPTS);
    let offset = MARKET_ROUTE_OFFSET.fetch_add(attempt_count, Ordering::Relaxed) % address_count;
    let mut attempts = FuturesUnordered::new();
    for index in 0..attempt_count {
        let address = addresses[(offset + index) % address_count];
        let request_url = url.to_string();
        attempts.push(async move {
            connect_market_route(request_url, address)
                .await
                .map(|result| (result, address))
        });
    }

    let mut failures = Vec::new();
    while let Some(attempt) = attempts.next().await {
        match attempt {
            Ok(((ws, first_text, lag_ms), address)) => {
                info!(
                    "[binance_market_ws] selected route via {} first_event_lag_ms={}",
                    address, lag_ms
                );
                return Ok((ws, first_text));
            }
            Err(error) => failures.push(error.to_string()),
        }
    }
    Err(anyhow!(
        "all Binance market WS addresses failed: {}",
        failures.join("; ")
    ))
}

// The baseline exists only as a stable transport-health probe. Discovery uses the
// all-book ticker and every executable/owned symbol is followed by the dynamic
// stream below. One liquid symbol is sufficient for health and avoids the VPS
// receive backlog observed even on a five-symbol combined stream.
const FALLBACK_DEPTH_SYMBOLS: &[&str] = &["BTCUSDT"];

fn binance_disabled(profiles: &[crate::settings::TradingSettings]) -> bool {
    !profiles.is_empty()
        && profiles.iter().all(|p| p.disabled_exchanges.iter().any(|ex| ex == "binance"))
}

pub async fn run(
    prices: PriceMap,
    signal: UpdateSignal,
    l2_books: L2OrderbookMap,
    l2_wanted: std::sync::Arc<dashmap::DashSet<String>>,
    settings: std::sync::Arc<tokio::sync::RwLock<Vec<crate::settings::TradingSettings>>>,
) {
    // Track whether L2 depth stream is already spawned to avoid duplicates
    let mut children = tokio::task::JoinSet::new();
    let discovery_ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let discovery_http = Client::builder()
        .user_agent("cryptoarb-binance-discovery/1")
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("Binance discovery client");
    // Keep one clock through socket rotations and profile changes. The first
    // successful ping enables the initial request. Dropping run cancels both sets.
    let (volume_enabled, enabled) = tokio::sync::watch::channel(false);
    let mut volume_worker = tokio::task::JoinSet::new();
    volume_worker.spawn(run_volume_refresh(
        discovery_http.clone(),
        prices.clone(),
        discovery_ready.clone(),
        settings.clone(),
        enabled,
    ));

    let mut backoff = Duration::from_secs(1);
    loop {
        if binance_disabled(settings.read().await.as_slice()) {
            volume_enabled.send_replace(false);
            children.abort_all();
            while children.join_next().await.is_some() {}
            if backoff == Duration::from_secs(1) {
                info!("[binance] Disabled globally in profiles. Sleeping...");
            }
            backoff = Duration::from_secs(30);
            tokio::time::sleep(backoff).await;
            continue;
        }

        // Pre-flight ban check: use connector's centralized ban state.
        // CRITICAL: Do NOT send ANY HTTP request while banned — it extends the ban!
        if crate::engine::exchanges::binance::is_binance_banned() {
            let remaining = crate::engine::exchanges::binance::binance_ban_remaining_secs();
            error!(
                "[binance] IP still banned ({}s remaining). NO requests sent. Waiting...",
                remaining
            );
            // Wait ban duration + 30s safety margin, capped at 15 min
            let wait = (remaining as u64 + 30).min(900);
            tokio::time::sleep(Duration::from_secs(wait)).await;
            continue;
        }

        if let Err(reason) = crate::engine::exchanges::binance::check_before_binance_rest() {
            warn!("[binance] Skipping ping: {}", reason);
            tokio::time::sleep(Duration::from_secs(60)).await;
            continue;
        }
        match discovery_http
            .get("https://fapi.binance.com/fapi/v1/ping")
            .timeout(Duration::from_secs(10))
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status().as_u16();
                crate::engine::exchanges::binance::record_binance_response(status, resp.headers());
                if status != 200 {
                    let delay = match status {
                        403 => {
                            volume_enabled.send_replace(false);
                            FORBIDDEN_RETRY_DELAY
                        }
                        418 | 429 => Duration::from_secs(10), // recheck the shared ban above
                        _ => Duration::from_secs(60),
                    };
                    error!("[binance] Ping returned HTTP {}. Rechecking in {:?}", status, delay);
                    tokio::time::sleep(delay).await;
                    continue;
                }
            }
            Err(e) => {
                error!("[binance] Ping failed: {}. Backing off 60s.", e);
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
        }

        info!("[binance] Connecting (ban check passed)...");
        volume_enabled.send_replace(true);

        // Spawn L2 depth stream ONCE (not on every reconnect)
        while children.try_join_next().is_some() {}
        if children.is_empty() {
            let l2_books_for_depth = l2_books.clone();
            let prices_for_depth = prices.clone();
            let l2_wanted_for_dynamic = l2_wanted.clone();
            let signal_for_depth = signal.clone();
            let signal_for_dynamic = signal.clone();
            let signal_for_health = signal.clone();
            let signal_for_discovery = signal.clone();
            let discovery_for_depth = discovery_ready.clone();
            let settings_for_health = settings.clone();
            let settings_for_discovery = settings.clone();
            let dynamic_rotations = std::sync::Arc::new(DynamicRotations::<2>::new(Instant::now()));
            children.spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                tokio::join!(
                    run_l2_depth_stream(
                        l2_books_for_depth.clone(),
                        prices_for_depth.clone(),
                        signal_for_depth,
                        discovery_for_depth,
                    ),
                    run_dynamic_l2_depth_stream(
                        l2_books_for_depth.clone(),
                        prices_for_depth.clone(),
                        l2_wanted_for_dynamic.clone(),
                        signal_for_dynamic.clone(),
                        dynamic_rotations.clone(),
                        0,
                    ),
                    async {
                        tokio::time::sleep(Duration::from_secs(SECOND_DYNAMIC_START_DELAY_SECS))
                            .await;
                        run_dynamic_l2_depth_stream(
                            l2_books_for_depth.clone(),
                            prices_for_depth.clone(),
                            l2_wanted_for_dynamic,
                            signal_for_dynamic,
                            dynamic_rotations,
                            1,
                        )
                        .await;
                    },
                    run_l2_health_fallback(
                        l2_books_for_depth.clone(),
                        prices_for_depth.clone(),
                        signal_for_health,
                        settings_for_health,
                    ),
                    run_l1_discovery_fallback(
                        l2_books_for_depth.clone(),
                        prices_for_depth.clone(),
                        signal_for_discovery,
                        settings_for_discovery,
                    ),
                    run_funding_rate_refresh(prices_for_depth.clone())
                );
            });
        }

        let disable_watcher = async {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                if binance_disabled(settings.read().await.as_slice()) {
                    break;
                }
            }
        };

        tokio::select! {
            res = handler(&prices, &signal, &l2_books) => {
                match res {
                    Ok(_)  => { backoff = Duration::from_secs(1); }
                    Err(e) => warn!("[binance] WS disconnected: {}. Reconnecting in {:?}", e, backoff),
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(120));
            }
            _ = disable_watcher => {
                volume_enabled.send_replace(false);
                info!("[binance] Exchange was disabled dynamically. Dropping connection.");
                backoff = Duration::from_secs(1);
            }
        }
    }
}

async fn fetch_all_book_tickers(http: &Client) -> Result<Vec<BinanceBookTicker>, String> {
    crate::engine::exchanges::binance::check_before_binance_rest()?;
    let response = http
        .get("https://fapi.binance.com/fapi/v1/ticker/bookTicker")
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .map_err(|error| format!("Binance book-ticker request failed: {error}"))?;
    let status = response.status();
    let headers = response.headers().clone();
    crate::engine::exchanges::binance::record_binance_response(status.as_u16(), &headers);
    if !status.is_success() {
        return Err(format!(
            "Binance book-ticker returned HTTP {}",
            status.as_u16()
        ));
    }
    response
        .json::<Vec<BinanceBookTicker>>()
        .await
        .map_err(|error| format!("Invalid Binance book-ticker response: {error}"))
}

/// The VPS WebSocket route can leave most of `!bookTicker` stale while keeping
/// the socket open. Poll the low-weight all-symbol best-book snapshot only for
/// active profiles. Candidate depth and the final IOC quote remain independently
/// verified by the dynamic stream and just-in-time depth endpoint.
async fn run_l1_discovery_fallback(
    l2_books: L2OrderbookMap,
    price_map: crate::state::PriceMap,
    signal: UpdateSignal,
    settings: std::sync::Arc<tokio::sync::RwLock<Vec<crate::settings::TradingSettings>>>,
) {
    let http = Client::builder()
        .user_agent("cryptoarb-binance-discovery/1")
        .build()
        .expect("Binance discovery client");
    let mut timer = tokio::time::interval(Duration::from_secs(DISCOVERY_REST_REFRESH_SECS));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_warning = std::time::Instant::now();
    loop {
        timer.tick().await;
        let active = settings.read().await.iter().any(|profile| {
            profile.is_active
                && !profile
                    .disabled_exchanges
                    .iter()
                    .any(|exchange| exchange == "binance")
        });
        if !active {
            continue;
        }
        match fetch_all_book_tickers(&http).await {
            Ok(tickers) => {
                let received_ms = crate::engine::utils::now_ms();
                let mut updated = 0usize;
                let mut venue = price_map.entry("binance".to_string()).or_default();
                for ticker in tickers {
                    updated += usize::from(apply_book_ticker(
                        &mut venue,
                        ticker,
                        received_ms,
                        Some(&l2_books),
                    ));
                }
                drop(venue);
                if updated > 0 {
                    signal.notify_one();
                } else if last_warning.elapsed() >= Duration::from_secs(30) {
                    warn!("[binance_l1_rest] Snapshot contained no fresh valid tickers");
                    last_warning = std::time::Instant::now();
                }
            }
            Err(error) => {
                if last_warning.elapsed() >= Duration::from_secs(30) {
                    warn!("[binance_l1_rest] Refresh failed: {}", error);
                    last_warning = std::time::Instant::now();
                }
            }
        }
    }
}

fn apply_funding_rate_snapshot(snapshot: &Value, price_map: &PriceMap) -> usize {
    let Some(rows) = snapshot.as_array() else {
        return 0;
    };
    let Some(mut venue) = price_map.get_mut("binance") else {
        return 0;
    };
    let mut updated = 0usize;
    for row in rows {
        let Some(symbol) = row["symbol"].as_str() else {
            continue;
        };
        let rate = row["lastFundingRate"]
            .as_str()
            .and_then(|value| value.parse::<f64>().ok())
            .or_else(|| row["lastFundingRate"].as_f64());
        let Some(rate) = rate.filter(|rate| rate.is_finite() && rate.abs() <= 0.1) else {
            continue;
        };
        if let Some(ticker) = venue.get_mut(symbol) {
            ticker.funding_rate = rate;
            updated += 1;
        }
    }
    updated
}

async fn run_funding_rate_refresh(price_map: PriceMap) {
    let http = Client::builder()
        .user_agent("cryptoarb-binance-funding-research/1")
        .build()
        .expect("Binance funding client");
    let mut timer = tokio::time::interval(Duration::from_secs(FUNDING_RATE_REFRESH_SECS));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_warning = std::time::Instant::now();
    loop {
        timer.tick().await;
        if crate::engine::exchanges::binance::check_before_binance_rest().is_err() {
            continue;
        }
        let response = http
            .get("https://fapi.binance.com/fapi/v1/premiumIndex")
            .timeout(Duration::from_secs(10))
            .send()
            .await;
        let result = match response {
            Ok(response) => {
                let status = response.status();
                crate::engine::exchanges::binance::record_binance_response(
                    status.as_u16(),
                    response.headers(),
                );
                if !status.is_success() {
                    Err(format!("HTTP {}", status.as_u16()))
                } else {
                    response
                        .json::<Value>()
                        .await
                        .map_err(|error| error.to_string())
                }
            }
            Err(error) => Err(error.to_string()),
        };
        match result {
            Ok(snapshot) if apply_funding_rate_snapshot(&snapshot, &price_map) > 0 => {}
            Ok(_) => {
                if last_warning.elapsed() >= Duration::from_secs(60) {
                    warn!("[binance_funding] Snapshot contained no usable rates");
                    last_warning = std::time::Instant::now();
                }
            }
            Err(error) => {
                if last_warning.elapsed() >= Duration::from_secs(60) {
                    warn!("[binance_funding] Refresh failed: {}", error);
                    last_warning = std::time::Instant::now();
                }
            }
        }
    }
}

fn baseline_health_refresh_due(active: bool, updated_ms: Option<i64>, now_ms: i64) -> bool {
    active
        && updated_ms
            .map(|updated| now_ms < updated || now_ms - updated > BASELINE_HEALTH_REFRESH_AGE_MS)
            .unwrap_or(true)
}

/// Keep the Binance transport-health probe current when this VPS's WebSocket
/// route delivers old batches. The independent request/response WebSocket probe
/// runs only while a profile is active and accepts the same <=750 ms exchange
/// timestamp as an executable snapshot.
async fn run_l2_health_fallback(
    l2_books: L2OrderbookMap,
    price_map: crate::state::PriceMap,
    signal: UpdateSignal,
    settings: std::sync::Arc<tokio::sync::RwLock<Vec<crate::settings::TradingSettings>>>,
) {
    let key = "binance:BTCUSDT";
    let http = Client::builder()
        .user_agent("cryptoarb-binance-depth-fallback/1")
        .build()
        .expect("Binance depth fallback client");
    let mut last_warning = std::time::Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let active = settings.read().await.iter().any(|profile| {
            profile.is_active
                && !profile
                    .disabled_exchanges
                    .iter()
                    .any(|exchange| exchange == "binance")
        });
        let now = crate::engine::utils::now_ms();
        let updated_ms = l2_books.get(key).map(|book| book.oldest_source_ms());
        if !baseline_health_refresh_due(active, updated_ms, now) {
            continue;
        }
        match crate::engine::exchanges::binance::fetch_public_depth_snapshot_resilient(
            &http, "BTCUSDT",
        )
        .await
        {
            Ok((book, transport)) => {
                if transport
                    == crate::engine::exchanges::binance::PublicDepthTransport::RestFallback
                {
                    HEALTH_REST_FALLBACK_SUCCESS.fetch_add(1, Ordering::Relaxed);
                }
                if publish_depth_book(&l2_books, &price_map, "BTCUSDT", book) {
                    signal.notify_one();
                }
            }
            Err(error) => {
                HEALTH_REST_FALLBACK_FAILURE.fetch_add(1, Ordering::Relaxed);
                if last_warning.elapsed() >= Duration::from_secs(30) {
                    warn!("[binance_l2_health] WS and REST refresh failed: {}", error);
                    last_warning = std::time::Instant::now();
                }
            }
        }
    }
}

fn apply_volume_snapshot(snapshot: &Value, price_map: &PriceMap, requested_ms: i64) -> Result<usize> {
    // A broken response is not a replacement snapshot. A missing or invalid
    // volume on an identified contract, however, must revoke its old turnover.
    let rows = snapshot
        .as_array()
        .filter(|rows| !rows.is_empty())
        .context("Missing Binance 24h ticker array")?;
    let mut volumes = HashMap::with_capacity(rows.len());
    for row in rows {
        let symbol = row["symbol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("Missing Binance 24h ticker symbol")?;
        if !symbol.ends_with("USDT") {
            continue;
        }
        let volume = crate::engine::orders::number(row, "quoteVolume")
            .ok()
            .filter(|v| *v > 0.0)
            .unwrap_or_default();
        // Conflicting duplicate rows cannot establish a reliable turnover.
        volumes.entry(symbol).and_modify(|v| *v = 0.0).or_insert(volume);
    }
    volumes.retain(|_, v| *v > 0.0);
    let count = volumes.len();
    // Parse outside the lock. Visit each existing ticker once, then seed
    // only new symbols. Price, depth, source time and funding stay untouched.
    let mut venue = price_map.entry("binance".into()).or_default();
    for (symbol, ticker) in venue.iter_mut() {
        ticker.vol = volumes.remove(symbol.as_str()).unwrap_or_default();
        ticker.volume_updated_ms = if ticker.vol > 0.0 { requested_ms } else { 0 };
    }
    for (symbol, volume) in volumes {
        let ticker = venue.entry(symbol.to_owned()).or_default();
        ticker.vol = volume;
        ticker.volume_updated_ms = requested_ms;
    }
    Ok(count)
}

async fn wait_for_volume_refresh(
    enabled: &mut tokio::sync::watch::Receiver<bool>,
    due: Instant,
) -> bool {
    // A late wakeup issues at most one request. Re-enabling cannot skip the
    // deadline, including a 403 cooldown, or postpone an overdue refresh.
    if due > Instant::now() {
        tokio::time::sleep_until(due.into()).await;
    }
    enabled.wait_for(|active| *active).await.is_ok()
}

enum VolumeAttempt {
    GuardBlocked { ban_seconds: Option<i64> },
    Sent,
    Forbidden,
}

fn volume_retry_at(previous: Instant, now: Instant, attempt: VolumeAttempt) -> Instant {
    let delay = match attempt {
        // The shared guard reports truncated seconds. Use the ping's safety margin.
        VolumeAttempt::GuardBlocked { ban_seconds: Some(seconds) } => {
            Duration::from_secs(seconds.max(0) as u64 + 30)
        }
        // The weight window is private to the shared guard, which resets strictly
        // after the end of the minute. Recheck it before any network request.
        VolumeAttempt::GuardBlocked { ban_seconds: None } => Duration::from_millis(60_001),
        VolumeAttempt::Sent => VOLUME_REFRESH_INTERVAL,
        VolumeAttempt::Forbidden => FORBIDDEN_RETRY_DELAY,
    };
    previous.max(now + delay)
}

async fn run_volume_refresh(
    http: Client,
    prices: PriceMap,
    discovery_ready: std::sync::Arc<std::sync::atomic::AtomicBool>,
    settings: std::sync::Arc<tokio::sync::RwLock<Vec<crate::settings::TradingSettings>>>,
    mut enabled: tokio::sync::watch::Receiver<bool>,
) {
    let mut due = Instant::now();
    while wait_for_volume_refresh(&mut enabled, due).await {
        // The socket supervisor may be sleeping in its connection backoff.
        if binance_disabled(settings.read().await.as_slice()) {
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }
        if !*enabled.borrow() {
            continue;
        }
        match seed_volumes(&http, &prices, &mut due).await {
            Ok(count) => {
                discovery_ready.store(count > 0, Ordering::Release);
                info!("[binance] Refreshed 24h volume for {} symbols", count);
            }
            // Failed requests and malformed snapshots must not renew turnover.
            Err(error) => warn!("[binance] Volume refresh failed: {}", error),
        }
    }
}

async fn seed_volumes(http: &Client, prices: &PriceMap, retry_at: &mut Instant) -> Result<usize> {
    use crate::engine::exchanges::binance;
    if let Err(reason) = binance::check_before_binance_rest() {
        let ban_seconds = binance::is_binance_banned().then(binance::binance_ban_remaining_secs);
        *retry_at = volume_retry_at(
            *retry_at, Instant::now(), VolumeAttempt::GuardBlocked { ban_seconds },
        );
        return Err(anyhow::Error::msg(reason));
    }
    *retry_at = volume_retry_at(*retry_at, Instant::now(), VolumeAttempt::Sent);
    let requested_ms = crate::engine::utils::now_ms();
    let response = http
        .get("https://fapi.binance.com/fapi/v1/ticker/24hr")
        .timeout(Duration::from_secs(15))
        .send()
        .await?;
    let status = response.status();
    binance::record_binance_response(status.as_u16(), response.headers());
    if status == reqwest::StatusCode::FORBIDDEN {
        // Keep the cooldown through reconnects without stalling WebSocket discovery.
        *retry_at = volume_retry_at(*retry_at, Instant::now(), VolumeAttempt::Forbidden);
    }
    if status != reqwest::StatusCode::OK {
        return Err(anyhow!("Binance 24h ticker returned HTTP {status}"));
    }
    apply_volume_snapshot(&response.json::<Value>().await?, prices, requested_ms)
}

async fn handler(
    price_map: &PriceMap,
    signal: &UpdateSignal,
    l2_books: &L2OrderbookMap,
) -> Result<()> {
    // The all-market book ticker is intentionally discovery-only. Binance documents
    // this aggregate stream with a five-second update speed, and execution needs full
    // quantity depth rather than a top quote. Fresh candidate depth is handled by the
    // bounded streams below and remains mandatory before an order can be sent.
    let (mut ws, first_text) = connect_market_ws(&format!("{BINANCE_RAW_WS_URL}/!bookTicker"))
        .await
        .context("Binance all-book-ticker connect failed")?;
    info!("[binance] Connected (all bookTicker discovery)");
    price_map.entry("binance".to_string()).or_default();
    let connected_at = std::time::Instant::now();

    let mut buffered = Some(Message::Text(first_text.into()));
    loop {
        let message = if let Some(message) = buffered.take() {
            message
        } else {
            match tokio::time::timeout(Duration::from_secs(30), ws.next()).await {
                Ok(Some(message)) => message?,
                _ => break,
            }
        };
        if connected_at.elapsed() > Duration::from_secs(300) {
            break;
        }
        match message {
            Message::Text(text) => {
                let now_ms = crate::engine::utils::now_ms();
                if let Ok(payload) = serde_json::from_str::<BookTickerPayload>(&text) {
                    let tickers = match payload {
                        BookTickerPayload::One(ticker) => vec![ticker],
                        BookTickerPayload::Many(tickers) => tickers,
                    };
                    let mut updated = false;
                    if let Some(mut venue) = price_map.get_mut("binance") {
                        for ticker in tickers {
                            if apply_book_ticker(&mut venue, ticker, now_ms, Some(l2_books)) {
                                updated = true;
                            }
                        }
                    }
                    if updated {
                        signal.notify_one();
                    }
                }
            }
            Message::Close(frame) => {
                warn!("[binance] All-book-ticker closed: {:?}", frame);
                break;
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct BinanceBookTicker {
    #[serde(rename = "st")]
    market_type: Option<i64>,
    #[serde(rename = "E")]
    event_ms: Option<i64>,
    #[serde(rename = "T")]
    transaction_ms: Option<i64>,
    #[serde(rename = "time")]
    rest_ms: Option<i64>,
    #[serde(rename = "u", alias = "lastUpdateId", default)]
    update_id: i64,
    #[serde(rename = "s", alias = "symbol")]
    symbol: String,
    #[serde(rename = "b", alias = "bidPrice")]
    bid: String,
    #[serde(rename = "a", alias = "askPrice")]
    ask: String,
    #[serde(rename = "B", alias = "bidQty")]
    bid_quantity: String,
    #[serde(rename = "A", alias = "askQty")]
    ask_quantity: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum BookTickerPayload {
    One(BinanceBookTicker),
    Many(Vec<BinanceBookTicker>),
}

fn apply_book_ticker(
    venue: &mut std::collections::HashMap<String, TickerData>,
    ticker: BinanceBookTicker,
    received_ms: i64,
    l2_books: Option<&L2OrderbookMap>,
) -> bool {
    // Receipt time can be newer than an in-flight depth snapshot even
    // when the discovery quote predates it. Never advance the exchange
    // clock from an undated WS or REST row.
    let (event_ms, transaction_ms) = match (ticker.event_ms, ticker.transaction_ms, ticker.rest_ms) {
        (Some(event), Some(transaction), None) => (event, transaction),
        (None, None, Some(time)) => (time, time),
        _ => return false,
    };
    if !ticker.symbol.ends_with("USDT")
        || ticker.market_type.is_some_and(|kind| kind != 1)
        || ticker.update_id <= 0
        || ![event_ms, transaction_ms].into_iter().all(|ms| {
            ms > 0 && (0..=2_000).contains(&received_ms.saturating_sub(ms))
        })
    {
        return false;
    }
    let source_ms = event_ms.min(transaction_ms);
    let bid = match ticker.bid.parse::<f64>() {
        Ok(value) if value.is_finite() && value > 0.0 => value,
        _ => return false,
    };
    let ask = match ticker.ask.parse::<f64>() {
        Ok(value) if value.is_finite() && value > bid => value,
        _ => return false,
    };
    let (Ok(bid_quantity), Ok(ask_quantity)) = (
        ticker.bid_quantity.parse::<f64>(),
        ticker.ask_quantity.parse::<f64>(),
    ) else {
        return false;
    };
    if bid_quantity <= 0.0 || ask_quantity <= 0.0
        || !(bid * bid_quantity).is_finite() || !(ask * ask_quantity).is_finite()
        || !(bid + ask).is_finite()
    {
        return false;
    }
    // Validate the entire discovery quote before remembering its version.
    // Keep ownership independent of L1, including on the 750 ms boundary.
    let version = TickerVersion { source_ms, update_id: ticker.update_id };
    let depth = l2_books.and_then(|books| {
        let book = books.get(&format!("binance:{}", ticker.symbol))?;
        Some(TickerVersion {
            source_ms: book.oldest_source_ms(),
            update_id: book.binance_update_id,
        })
    });
    // At startup a depth frame may have arrived before the ticker existed.
    // Its ordering still applies after depth ownership expires.
    if depth.is_some_and(|book| book.update_id > 0 && !version.follows(book)) {
        return false;
    }
    let source = if depth.is_some_and(|book| {
        (0..=750).contains(&received_ms.saturating_sub(book.source_ms))
    }) {
        TopSource::DiscoveryWhileOwned
    } else {
        TopSource::Discovery
    };
    let mut new_ticker = TickerData::default();
    let existing = venue.get_mut(&ticker.symbol);
    let insert = existing.is_none();
    let entry = existing.unwrap_or(&mut new_ticker);
    if entry.last_updated > (source_ms / 1_000) as u64 || !publish_top(
        entry, &ticker.symbol, (bid, bid_quantity), (ask, ask_quantity),
        version, source,
    ) {
        return false;
    }
    if insert {
        venue.insert(ticker.symbol, new_ticker);
    }
    true
}

/// Separate L2 depth streams for the bounded candidate universe.
/// Wait for initial REST discovery; retry fallback discovery promptly if it fails.
async fn run_l2_depth_stream(
    l2_books: L2OrderbookMap,
    price_map: crate::state::PriceMap,
    signal: UpdateSignal,
    discovery_complete: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    let _backoff = Duration::from_secs(1);
    loop {
        // The parent starts REST discovery concurrently. A one-second head start is
        // not enough: locking the fallback universe for 30 minutes loses most books.
        for _ in 0..80 {
            if discovery_complete.load(std::sync::atomic::Ordering::Acquire) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        // Keep the liquid baseline stable. Short-lived/owned candidates are handled by
        // the separate dynamic stream, so they never force all baseline connections to
        // restart or create duplicate subscriptions here.
        let universe: std::collections::HashSet<String> = FALLBACK_DEPTH_SYMBOLS
            .iter()
            .map(|s| s.to_string())
            .collect();
        let mut symbols: Vec<String> = universe.into_iter().collect();
        symbols.sort_unstable();

        info!(
            "[binance_l2] Starting L2 subscriptions for {} symbols (requires {} connections)",
            symbols.len(),
            (symbols.len() + DEPTH_STREAMS_PER_CONNECTION - 1) / DEPTH_STREAMS_PER_CONNECTION
        );

        let mut handles = tokio::task::JoinSet::new();

        for chunk in symbols.chunks(DEPTH_STREAMS_PER_CONNECTION) {
            let chunk_symbols = chunk.to_vec();
            let l2_books_clone = l2_books.clone();
            let prices = price_map.clone();
            let signal = signal.clone();

            handles.spawn(async move {
                let mut backoff = Duration::from_secs(1);
                let max_age = Duration::from_secs(1800);
                let conn_start = std::time::Instant::now();
                let stream_url = depth_stream_url(&chunk_symbols);
                let stream_label = chunk_symbols.join(",");

                loop {
                    if conn_start.elapsed() > max_age {
                        break;
                    }

                    let session_start = std::time::Instant::now();
                    let mut backlog_detected = false;
                    let mut planned_rotation = false;
                    match tokio::time::timeout(
                        Duration::from_secs(10),
                        connect_market_ws(&stream_url),
                    )
                    .await
                    {
                        Ok(Ok((mut ws, first_text))) => {
                            let connected_at = std::time::Instant::now();
                            let mut received = 0u64;
                            let mut accepted = 0u64;
                            let mut stale = 0u64;
                            let mut backlog = DepthBacklog::default();
                            let mut invalid = 0u64;
                            let mut last_lag_ms = 0i64;
                            let mut report_at = std::time::Instant::now();
                            let mut buffered = Some(Message::Text(first_text.into()));
                            loop {
                                if connected_at.elapsed()
                                    >= Duration::from_secs(BASELINE_DEPTH_SESSION_SECS)
                                {
                                    planned_rotation = true;
                                    info!("[binance_l2_chunk] Proactive route rotation");
                                    break;
                                }
                                let msg = if let Some(msg) = buffered.take() {
                                    Ok(msg)
                                } else {
                                    match tokio::time::timeout(Duration::from_secs(30), ws.next()).await {
                                        Ok(Some(msg)) => msg,
                                        _ => break,
                                    }
                                };
                                received += 1;
                                if report_at.elapsed() >= Duration::from_secs(10) {
                                    info!("[binance_l2_quality] symbols={} received={} accepted={} stale={} invalid={} last_lag_ms={}",
                                          stream_label, received, accepted, stale, invalid, last_lag_ms);
                                    received = 0;
                                    accepted = 0;
                                    stale = 0;
                                    invalid = 0;
                                    report_at = std::time::Instant::now();
                                }
                                if conn_start.elapsed() > max_age {
                                    break;
                                }
                                let msg = match msg {
                                    Ok(Message::Close(frame)) => {
                                        warn!("[binance_l2_chunk] Closed: {:?}", frame);
                                        break;
                                    }
                                    Ok(msg) => msg,
                                    Err(e) => {
                                        warn!("[binance_l2_chunk] Receive failed: {}", e);
                                        break;
                                    }
                                };
                                if let Message::Text(text) = msg {
                                    if let Ok(data) = serde_json::from_str::<Value>(&text) {
                                        if data.get("code").is_some() {
                                            warn!(
                                                "[binance_l2_chunk] Subscription rejected: {}",
                                                data
                                            );
                                            break;
                                        }
                                        let update = apply_depth_update(
                                            &data,
                                            &l2_books_clone,
                                            &prices,
                                            &signal,
                                        );
                                        backlog.observe(&update);
                                        match update {
                                            DepthUpdate::Accepted(lag_ms) => {
                                                accepted += 1;
                                                last_lag_ms = lag_ms;
                                            }
                                            DepthUpdate::Superseded(lag_ms) => last_lag_ms = lag_ms,
                                            DepthUpdate::Stale(lag_ms) => {
                                                stale += 1;
                                                last_lag_ms = lag_ms;
                                                let stale_streak = backlog.streak;
                                                if depth_backlog_detected(
                                                    lag_ms,
                                                    stale_streak,
                                                    MAX_BASELINE_DEPTH_BACKLOG_MS,
                                                    MAX_BASELINE_CONSECUTIVE_STALE_DEPTH,
                                                ) {
                                                    backlog_detected = true;
                                                    warn!("[binance_l2_chunk] Backlog detected: lag_ms={} stale_streak={}; reconnecting", lag_ms, stale_streak);
                                                    break;
                                                }
                                            }
                                            DepthUpdate::Invalid => invalid += 1,
                                            DepthUpdate::Ignored => {}
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Err(e)) => {
                            error!("[binance_l2_chunk] Connect failed: {}", e);
                        }
                        Err(_) => {
                            warn!("[binance_l2_chunk] Connect timed out");
                        }
                    }
                    // A successful handshake alone must not reset retry pacing. Keep
                    // the last snapshot in the map: timestamp freshness expires it,
                    // while an active profile's WS health fallback may already have
                    // replaced it with a newer authoritative snapshot.
                    if planned_rotation {
                        backoff = Duration::from_secs(1);
                        continue;
                    }
                    let stable = !backlog_detected && session_start.elapsed() >= Duration::from_secs(60);
                    if stable {
                        backoff = Duration::from_secs(1);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = next_backoff(backoff, stable);
                }
            });

            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        // Periodically recycle long-lived transports. Candidate changes do not affect
        // this timer; the dynamic stream applies them independently within one second.
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(DEPTH_SUBSCRIPTION_REFRESH_SECS)) => {},
            _ = handles.join_next() => {},
        }
        handles.abort_all();
        while handles.join_next().await.is_some() {}
    }
}

/// Protect wanted subscriptions before assigning free capacity. The normal
/// warm retention outlasts a dynamic socket, so under pressure we must retire
/// the oldest idle books first or a new candidate can wait a full rotation.
fn dynamic_subscription_changes(
    active: &mut HashMap<String, Instant>,
    wanted: Vec<String>,
    now: Instant,
) -> (Vec<String>, Vec<String>) {
    let mut missing = Vec::new();
    for symbol in wanted {
        // The socket itself subscribes to this stream at connection time.
        if symbol == "BTCUSDT" {
            continue;
        }
        if let Some(last_seen) = active.get_mut(&symbol) {
            *last_seen = now;
        } else {
            missing.push(symbol);
        }
    }

    let need = (active.len() + missing.len()).saturating_sub(MAX_DYNAMIC_DEPTH_SYMBOLS);
    let mut idle: Vec<_> = active
        .iter()
        .filter_map(|(symbol, last_seen)| {
            let age = now.saturating_duration_since(*last_seen);
            (age > Duration::from_secs(DYNAMIC_DEPTH_RETENTION_SECS)
                || (need > 0 && age >= DYNAMIC_DEPTH_HANDOFF_GRACE))
                .then_some((*last_seen, symbol))
        })
        .collect();
    idle.sort_unstable();
    let retired: Vec<_> = idle
        .into_iter()
        .enumerate()
        .take_while(|(idx, (last_seen, _))| {
            *idx < need || now.saturating_duration_since(*last_seen)
                > Duration::from_secs(DYNAMIC_DEPTH_RETENTION_SECS)
        })
        .map(|(_, (_, symbol))| symbol.clone())
        .collect();
    for symbol in &retired {
        active.remove(symbol);
    }
    missing.truncate(MAX_DYNAMIC_DEPTH_SYMBOLS.saturating_sub(active.len()));
    for symbol in &missing {
        active.insert(symbol.clone(), now);
    }
    (missing, retired)
}

/// Subscription choices are immutable for the life of a socket, including
/// unsubscribe and re-subscribe. The primary lane and BTC always use five.
#[derive(Default)]
struct DepthSampling {
    wide: Vec<String>,
    observed: HashMap<String, (Instant, u64)>,
}

impl DepthSampling {
    fn stream(&self, symbol: &str) -> String {
        let levels = if self.wide.iter().any(|pair| pair == symbol) { 20 } else { 5 };
        format!("{}@depth{levels}@{DYNAMIC_DEPTH_UPDATE_INTERVAL_MS}ms", symbol.to_lowercase())
    }

    fn observe(&mut self, symbol: &str, update: &DepthUpdate) {
        // Count frames even if the primary lane published them first.
        if matches!(update, DepthUpdate::Accepted(_) | DepthUpdate::Superseded(_) | DepthUpdate::Stale(_)) {
            if let Some((_, count)) = self.observed.get_mut(symbol) {
                *count += 1;
            }
        }
    }

    fn next_session(&self, now: Instant) -> Self {
        let mut quiet = Vec::new();
        for (pair, &(start, count)) in &self.observed {
            let duration = now.saturating_duration_since(start);
            // Do not infer low activity from a new or silent subscription.
            if duration < Duration::from_secs(20) || count == 0 {
                continue;
            }
            let rate = count as f64 / duration.as_secs_f64();
            let limit = if self.wide.contains(pair) { 3.0 } else { 2.0 };
            if rate <= limit {
                quiet.push((rate, pair));
            }
        }
        quiet.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));
        Self {
            wide: quiet.into_iter().take(MAX_WIDE_STREAMS).map(|(_, pair)| pair.clone()).collect(),
            observed: HashMap::new(),
        }
    }
}

/// A dedicated low-volume connection follows short-lived discovery candidates.
/// Rebuilding the baseline combined streams is intentionally avoided: doing that
/// creates multi-second gaps and used to miss opportunities that vanished before
/// the 120-second baseline refresh.
async fn run_dynamic_l2_depth_stream(
    l2_books: L2OrderbookMap,
    price_map: crate::state::PriceMap,
    l2_wanted: std::sync::Arc<dashmap::DashSet<String>>,
    signal: UpdateSignal,
    rotations: std::sync::Arc<DynamicRotations<2>>,
    lane: usize,
) {
    let mut backoff = Duration::from_secs(1);
    let mut sampling = DepthSampling::default();
    let mut wide_accepted = 0u64;
    // The 30 s reporting window spans planned 25 s rotations and reconnects.
    // Backlog detection still starts fresh for each socket.
    let mut report_at = std::time::Instant::now();
    let mut received = 0u64;
    let mut accepted = 0u64;
    let mut stale = 0u64;
    let mut invalid = 0u64;
    let mut last_lag_ms = 0i64;

    loop {
        let connection = tokio::time::timeout(
            Duration::from_secs(10),
            connect_market_ws(&format!(
                "{BINANCE_RAW_WS_URL}/btcusdt@depth5@{DYNAMIC_DEPTH_UPDATE_INTERVAL_MS}ms"
            )),
        )
        .await;
        let (mut ws, first_text) = match connection {
            Ok(Ok(connection)) => connection,
            Ok(Err(error)) => {
                warn!("[binance_l2_dynamic] Connect failed: {}", error);
                tokio::time::sleep(backoff).await;
                backoff = next_backoff(backoff, false);
                continue;
            }
            Err(_) => {
                warn!("[binance_l2_dynamic] Connect timed out");
                tokio::time::sleep(backoff).await;
                backoff = next_backoff(backoff, false);
                continue;
            }
        };

        info!("[binance_l2_dynamic] Connected lane={}", lane);
        let session_start = std::time::Instant::now();
        let mut refresh = tokio::time::interval(Duration::from_millis(DYNAMIC_DEPTH_REFRESH_MS));
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut active = HashMap::new();
        let mut request_id = 1u64;
        let mut backlog = DepthBacklog::default();
        let mut backlog_detected = false;
        let mut planned_rotation = false;
        let mut session_stale = false;
        received += 1;
        if let Ok(data) = serde_json::from_str::<Value>(&first_text) {
            let update = apply_depth_update(&data, &l2_books, &price_map, &signal);
            session_stale |= matches!(update, DepthUpdate::Stale(_));
            backlog.observe(&update);
            match update {
                DepthUpdate::Accepted(lag_ms) => {
                    accepted += 1;
                    last_lag_ms = lag_ms;
                }
                DepthUpdate::Superseded(lag_ms) => last_lag_ms = lag_ms,
                DepthUpdate::Stale(lag_ms) => {
                    stale += 1;
                    last_lag_ms = lag_ms;
                }
                DepthUpdate::Invalid => invalid += 1,
                DepthUpdate::Ignored => {}
            }
        } else {
            invalid += 1;
        }

        loop {
            tokio::select! {
                _ = refresh.tick() => {
                    let now = std::time::Instant::now();
                    if rotations.claim_rotation(lane, session_start, now) {
                        planned_rotation = true;
                        info!("[binance_l2_dynamic] Proactive route rotation lane={}", lane);
                        break;
                    }
                    let mut wanted: Vec<String> = l2_wanted
                        .iter()
                        .filter_map(|key| key.strip_prefix("binance:").map(str::to_owned))
                        .filter(|symbol| symbol.ends_with("USDT"))
                        .collect();
                    wanted.sort_unstable();
                    wanted.dedup();
                    let (added, expired) = dynamic_subscription_changes(&mut active, wanted, now);

                    if !expired.is_empty() {
                        let params: Vec<String> = expired
                            .iter()
                            .map(|symbol| sampling.stream(symbol))
                            .collect();
                        let request = serde_json::json!({"method":"UNSUBSCRIBE","params":params,"id":request_id});
                        request_id += 1;
                        if let Err(error) = ws.send(Message::Text(request.to_string())).await {
                            warn!("[binance_l2_dynamic] Unsubscribe failed: {}", error);
                            break;
                        }
                        for symbol in &expired {
                            sampling.observed.remove(symbol);
                        }
                        // A second lane or REST may own a newer snapshot.
                        // Leave it in the shared cache to expire by timestamp.
                        info!(
                            "[binance_l2_dynamic] Unsubscribed {} expired candidates [{}] (active={})",
                            expired.len(),
                            expired.join(","),
                            active.len(),
                        );
                    }

                    if !added.is_empty() {
                        let params: Vec<String> = added
                            .iter()
                            .map(|symbol| sampling.stream(symbol))
                            .collect();
                        let request = serde_json::json!({"method":"SUBSCRIBE","params":params,"id":request_id});
                        request_id += 1;
                        if let Err(error) = ws.send(Message::Text(request.to_string())).await {
                            warn!("[binance_l2_dynamic] Subscribe failed: {}", error);
                            break;
                        }
                        if lane == 1 {
                            let started = Instant::now();
                            for symbol in &added {
                                sampling.observed.insert(symbol.clone(), (started, 0));
                            }
                        }
                        info!(
                            "[binance_l2_dynamic] Subscribed {} candidates [{}] (active={})",
                            added.len(),
                            added.join(","),
                            active.len(),
                        );
                    }
                }
                message = ws.next() => {
                    let message = match message {
                        Some(Ok(Message::Text(text))) => text,
                        Some(Ok(Message::Close(frame))) => {
                            warn!("[binance_l2_dynamic] Closed: {:?}", frame);
                            break;
                        }
                        Some(Ok(_)) => continue,
                        Some(Err(error)) => {
                            warn!("[binance_l2_dynamic] Receive failed: {}", error);
                            break;
                        }
                        None => break,
                    };
                    received += 1;
                    if let Ok(data) = serde_json::from_str::<Value>(&message) {
                        if data.get("code").is_some() {
                            warn!("[binance_l2_dynamic] Subscription rejected: {}", data);
                            break;
                        }
                        let received_at = Instant::now();
                        let update = apply_depth_update(&data, &l2_books, &price_map, &signal);
                        let symbol = depth_symbol(&data);
                        rotations.observe(lane, received_at, symbol, &update);
                        if lane == 1 {
                            if matches!(update, DepthUpdate::Accepted(_)) && sampling.wide.iter().any(|pair| pair == symbol) {
                                wide_accepted += 1;
                            }
                            sampling.observe(symbol, &update);
                            session_stale |= matches!(update, DepthUpdate::Stale(_));
                        }
                        backlog.observe(&update);
                        match update {
                            DepthUpdate::Accepted(lag_ms) => {
                                accepted += 1;
                                last_lag_ms = lag_ms;
                            }
                            DepthUpdate::Superseded(lag_ms) => last_lag_ms = lag_ms,
                            DepthUpdate::Stale(lag_ms) => {
                                stale += 1;
                                last_lag_ms = lag_ms;
                                let stale_for_ms = backlog.stale_for_ms();
                                if dynamic_depth_backlog_detected(
                                    lag_ms,
                                    stale_for_ms,
                                    MAX_DYNAMIC_DEPTH_BACKLOG_MS,
                                    MAX_DYNAMIC_STALE_DURATION_MS,
                                ) {
                                    backlog_detected = true;
                                    warn!("[binance_l2_dynamic] Backlog detected: lag_ms={} stale_for_ms={}; reconnecting lane={}", lag_ms, stale_for_ms, lane);
                                    break;
                                }
                            }
                            DepthUpdate::Invalid => invalid += 1,
                            DepthUpdate::Ignored => {}
                        }
                    } else {
                        invalid += 1;
                    }
                    if report_at.elapsed() >= Duration::from_secs(30) {
                        info!("[binance_l2_dynamic_quality] active={} received={} accepted={} stale={} invalid={} last_lag_ms={} lane={} depth20_accepted={}",
                              active.len(), received, accepted, stale, invalid, last_lag_ms, lane, wide_accepted);
                        wide_accepted = 0;
                        received = 0;
                        accepted = 0;
                        stale = 0;
                        invalid = 0;
                        report_at = std::time::Instant::now();
                    }
                }
            }
        }

        rotations.disconnected(lane);
        if lane == 1 {
            // Recover on the less expensive stream after lag or any
            // unplanned disconnect. Never add a third subscription.
            sampling = if planned_rotation && !session_stale {
                sampling.next_session(Instant::now())
            } else {
                DepthSampling::default()
            };
            info!("[binance_l2_dynamic] Next depth20 pairs={:?} stale={}", sampling.wide, session_stale);
        }
        // A redundant dynamic route may still be publishing the same symbols.
        // Leave the last snapshot in place; its exchange timestamp expires it
        // fail-closed after 750 ms if no healthy route replaces it.
        if planned_rotation {
            backoff = Duration::from_secs(1);
            continue;
        }
        let stable = !backlog_detected && session_start.elapsed() >= Duration::from_secs(60);
        if stable {
            backoff = Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = next_backoff(backoff, stable);
    }
}

enum DepthUpdate {
    Accepted(i64),
    /// A valid, timely frame already covered by an equal or newer shared book.
    Superseded(i64),
    Stale(i64),
    Invalid,
    Ignored,
}

/// Track the health of one socket independently of which lane won publication.
#[derive(Default)]
struct DepthBacklog {
    streak: u32,
    since: Option<Instant>,
}

impl DepthBacklog {
    fn observe(&mut self, update: &DepthUpdate) {
        match update {
            DepthUpdate::Accepted(_) | DepthUpdate::Superseded(_) => *self = Self::default(),
            DepthUpdate::Stale(_) => {
                self.streak = self.streak.saturating_add(1);
                self.since.get_or_insert_with(Instant::now);
            }
            DepthUpdate::Invalid | DepthUpdate::Ignored => {}
        }
    }

    fn stale_for_ms(&self) -> u64 {
        self.since.map_or(0, |start| {
            start.elapsed().as_millis().min(u64::MAX as u128) as u64
        })
    }
}

fn depth_backlog_detected(
    lag_ms: i64,
    stale_streak: u32,
    max_lag_ms: i64,
    max_stale_streak: u32,
) -> bool {
    lag_ms > max_lag_ms || stale_streak >= max_stale_streak
}

fn dynamic_depth_backlog_detected(
    lag_ms: i64,
    stale_for_ms: u64,
    max_lag_ms: i64,
    max_stale_duration_ms: u64,
) -> bool {
    lag_ms > max_lag_ms || stale_for_ms >= max_stale_duration_ms
}

fn depth_symbol(data: &Value) -> &str {
    let depth_data = data.get("data").unwrap_or(data);
    data["stream"]
        .as_str()
        .and_then(|stream| stream.split('@').next())
        .or_else(|| depth_data["s"].as_str())
        .unwrap_or("")
}

fn apply_depth_update(
    data: &Value,
    l2_books: &L2OrderbookMap,
    prices: &PriceMap,
    signal: &UpdateSignal,
) -> DepthUpdate {
    if data.get("code").is_some() || data.get("result").is_some() {
        return DepthUpdate::Ignored;
    }
    let depth_data = data.get("data").unwrap_or(data);
    let symbol = depth_symbol(data).to_uppercase();
    if symbol.is_empty() || !symbol.ends_with("USDT") {
        return DepthUpdate::Ignored;
    }

    let mut bids = parse_levels(depth_data, "bids");
    if bids.is_empty() {
        bids = parse_levels(depth_data, "b");
    }
    let mut asks = parse_levels(depth_data, "asks");
    if asks.is_empty() {
        asks = parse_levels(depth_data, "a");
    }
    if bids.is_empty()
        || asks.is_empty()
        || bids[0].0 >= asks[0].0
        || bids.windows(2).any(|p| p[0].0 <= p[1].0)
        || asks.windows(2).any(|p| p[0].0 >= p[1].0)
    {
        return DepthUpdate::Invalid;
    }

    let received_ms = crate::engine::utils::now_ms();
    let Some(exchange_ms) = depth_data["E"].as_i64() else {
        return DepthUpdate::Invalid;
    };
    if exchange_ms <= 0 || exchange_ms > received_ms || depth_data["st"].as_i64() == Some(2) {
        return DepthUpdate::Invalid;
    }
    let (Some(transaction_ms), Some(update_id)) =
        (depth_data["T"].as_i64(), depth_data["u"].as_i64())
    else { return DepthUpdate::Invalid };
    if transaction_ms <= 0 || transaction_ms > received_ms || update_id <= 0 {
        return DepthUpdate::Invalid;
    }
    let lag_ms = received_ms - exchange_ms.min(transaction_ms);
    if lag_ms > 750 {
        return DepthUpdate::Stale(lag_ms);
    }
    // Validate the entire frame, then keep exactly the same execution
    // horizon on both sockets. Deeper quotes cannot inflate the reserve.
    bids.truncate(5);
    asks.truncate(5);
    if !publish_depth_book(
        l2_books,
        prices,
        &symbol,
        L2Snapshot {
            kucoin_pro: false,
            kucoin_pro_sequence: 0,
            binance_update_id: update_id,
            binance_transaction_ms: transaction_ms,
            bids,
            asks,
            updated_ms: exchange_ms,
            received_ms,
        },
    ) {
        return DepthUpdate::Superseded(lag_ms);
    }
    signal.notify_one();
    DepthUpdate::Accepted(lag_ms)
}

fn depth_stream_url(symbols: &[String]) -> String {
    let streams = symbols
        .iter()
        .map(|symbol| {
            format!(
                "{}@depth5@{}ms",
                symbol.to_lowercase(),
                DEPTH_UPDATE_INTERVAL_MS
            )
        })
        .collect::<Vec<_>>()
        .join("/");
    if symbols.len() == 1 {
        format!("{BINANCE_RAW_WS_URL}/{streams}")
    } else {
        format!("{BINANCE_COMBINED_WS_URL}?streams={streams}")
    }
}

/// Parse [[price, qty], ...] from depth snapshot
fn parse_levels(data: &Value, key: &str) -> Vec<(f64, f64)> {
    data[key]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|level| {
                    let px: f64 = level[0].as_str()?.parse().ok()?;
                    let sz: f64 = level[1].as_str()?.parse().ok()?;
                    if px.is_finite() && sz.is_finite() && px > 0.0 && sz > 0.0 {
                        Some((px, sz))
                    } else {
                        None
                    }
                })
                .collect::<Option<Vec<_>>>()
        })
        .flatten()
        .unwrap_or_default()
}

fn next_backoff(current: Duration, stable: bool) -> Duration {
    if stable {
        Duration::from_secs(1)
    } else {
        (current * 2).min(Duration::from_secs(60))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn depth_stream_uses_routed_combined_url() {
        assert_eq!(
            depth_stream_url(&["BTCUSDT".into(), "ETHUSDT".into()]),
            "wss://fstream.binance.com/stream?streams=btcusdt@depth5@100ms/ethusdt@depth5@100ms"
        );
    }

    #[test]
    fn single_baseline_depth_uses_raw_stream() {
        assert_eq!(
            depth_stream_url(&["BTCUSDT".into()]),
            "wss://fstream.binance.com/ws/btcusdt@depth5@100ms"
        );
    }

    #[test]
    fn baseline_depth_fits_one_connection() {
        assert!(!FALLBACK_DEPTH_SYMBOLS.is_empty());
        assert!(FALLBACK_DEPTH_SYMBOLS.len() <= DEPTH_STREAMS_PER_CONNECTION);
    }

    #[test]
    fn full_dynamic_lane_recycles_only_the_oldest_idle_subscription() {
        let now = Instant::now();
        let mut active: HashMap<_, _> = (0..MAX_DYNAMIC_DEPTH_SYMBOLS)
            .map(|idx| (format!("SYM{idx}USDT"), now - Duration::from_secs(2)))
            .collect();
        active.insert("SYM0USDT".into(), now - Duration::from_secs(9));
        active.insert("SYM1USDT".into(), now - Duration::from_secs(8));
        let (added, removed) = dynamic_subscription_changes(
            &mut active,
            vec!["BTCUSDT".into(), "NEWUSDT".into(), "SYM0USDT".into()],
            now,
        );
        assert_eq!(removed, vec!["SYM1USDT"]);
        assert_eq!(added, vec!["NEWUSDT"]);
        assert!(active.contains_key("SYM0USDT"));
        assert_eq!(active.len(), MAX_DYNAMIC_DEPTH_SYMBOLS);

        // A brief gap during the wanted-set handoff must not cause churn.
        active.values_mut().for_each(|stamp| *stamp = now);
        let (added, removed) = dynamic_subscription_changes(
            &mut active,
            vec!["NEXTUSDT".into()],
            now + Duration::from_millis(20),
        );
        assert!(added.is_empty() && removed.is_empty());
        assert_eq!(active.len(), MAX_DYNAMIC_DEPTH_SYMBOLS);
    }

    #[test]
    fn dynamic_candidate_handoff_is_faster_than_engine_ticks() {
        // Retention makes equal producer/consumer cadence safe without a busy poll.
        assert!(DYNAMIC_DEPTH_REFRESH_MS < 5);
    }

    #[test]
    fn bounded_baseline_and_candidates_use_fast_partial_depth() {
        assert_eq!(DEPTH_UPDATE_INTERVAL_MS, 100);
        assert_eq!(DYNAMIC_DEPTH_UPDATE_INTERVAL_MS, 100);
    }

    #[test]
    fn proactive_route_rotation_is_staggered_and_within_connection_budget() {
        assert!(SECOND_DYNAMIC_START_DELAY_SECS < DYNAMIC_DEPTH_SESSION_SECS);
        assert!(DYNAMIC_DEPTH_SESSION_SECS < BASELINE_DEPTH_SESSION_SECS);
        let five_minutes = 300u64;
        let baseline_races = five_minutes.div_ceil(BASELINE_DEPTH_SESSION_SECS);
        let dynamic_races = five_minutes.div_ceil(DYNAMIC_DEPTH_SESSION_SECS) * 2;
        let steady_attempts = (baseline_races + dynamic_races) * MAX_MARKET_ROUTE_ATTEMPTS as u64;
        // Preserve ample room below Binance's 300-attempt/5-minute IP limit for
        // discovery, execution sockets, transient failures, and operator probes.
        assert!(steady_attempts < 150);
    }

    #[test]
    fn route_quality_uses_exchange_event_time_through_all_payload_shapes() {
        let now = 1_900_000_000_000i64;
        for (value, expected_lag) in [
            (serde_json::json!({"E": now - 12}), 12),
            (
                serde_json::json!({"stream":"btcusdt@depth5@100ms","data":{"E":now - 13}}),
                13,
            ),
            (serde_json::json!([{"E":now - 14}]), 14),
        ] {
            assert_eq!(event_lag_ms(&value.to_string(), now), Some(expected_lag));
        }
        assert_eq!(event_lag_ms(r#"{"result":null,"id":1}"#, now), None);
    }

    #[test]
    fn volume_guard_deferral_does_not_consume_a_request_interval_or_shorten_a_cooldown() {
        use VolumeAttempt::*;
        let now = Instant::now();
        let blocked = |ban_seconds| GuardBlocked { ban_seconds };
        let weight = volume_retry_at(now, now, blocked(None));
        assert_eq!(weight - now, Duration::from_millis(60_001));
        for seconds in [0, 12, 900, 1_800] {
            assert_eq!(
                volume_retry_at(now, now, blocked(Some(seconds))) - now,
                Duration::from_secs(seconds as u64 + 30)
            );
        }
        let sent = volume_retry_at(weight, weight, Sent);
        assert_eq!(sent - weight, Duration::from_secs(300));
        let response = weight + Duration::from_secs(4);
        let forbidden = volume_retry_at(sent, response, Forbidden);
        assert_eq!(forbidden - response, Duration::from_secs(300));
        assert_eq!(volume_retry_at(forbidden, response, blocked(None)), forbidden);
    }

    #[tokio::test]
    async fn turnover_waits_for_initial_ping_and_preserves_its_clock_on_reconnect() {
        let (active, mut enabled) = tokio::sync::watch::channel(false);
        let now = Instant::now();
        {
            let first = wait_for_volume_refresh(&mut enabled, now);
            tokio::pin!(first);
            assert!(futures_util::poll!(&mut first).is_pending());
            active.send_replace(true);
            assert!(first.await);
        }
        assert_eq!(VOLUME_REFRESH_INTERVAL, Duration::from_secs(300));
        for delay in [VOLUME_REFRESH_INTERVAL, FORBIDDEN_RETRY_DELAY] {
            let waiting = wait_for_volume_refresh(&mut enabled, now + delay);
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            for value in [true, true, false, true] {
                active.send_replace(value);
                assert!(futures_util::poll!(&mut waiting).is_pending());
            }
        }
        // An overdue timer remains pending while disabled, then runs immediately.
        active.send_replace(false);
        let overdue = wait_for_volume_refresh(&mut enabled, now);
        tokio::pin!(overdue);
        assert!(futures_util::poll!(&mut overdue).is_pending());
        active.send_replace(true);
        assert!(overdue.await);
    }

    #[test]
    fn volume_snapshot_replaces_only_turnover_and_seeds_new_usdt_pairs() {
        let prices = PriceMap::default();
        let old = TickerData {
            bid: 10.0, ask: 11.0, price: 10.5, vol: 1_000_000.0, funding_rate: 0.0001,
            bid_size: 52.0, ask_size: 53.0, last_updated: 1234, volume_updated_ms: 100,
        };
        prices.insert("binance".into(), HashMap::from([
            ("KEEPUSDT".into(), old.clone()),
            ("GONEUSDT".into(), old),
        ]));
        let snapshot = serde_json::json!([
            {"symbol":"KEEPUSDT","quoteVolume":"1234.5"},
            {"symbol":"NEWUSDT","quoteVolume":6789.5},
            {"symbol":"OTHERUSDC","quoteVolume":9999}
        ]);
        assert_eq!(apply_volume_snapshot(&snapshot, &prices, 1_234_567).unwrap(), 2);
        let venue = prices.get("binance").unwrap();
        assert_eq!(venue.len(), 3);
        assert_eq!(venue["NEWUSDT"].vol, 6789.5);
        assert_eq!(venue["KEEPUSDT"].vol, 1234.5);
        assert_eq!(venue["GONEUSDT"].vol, 0.0);
        assert_eq!(venue["NEWUSDT"].volume_updated_ms, 1_234_567);
        assert_eq!(venue["KEEPUSDT"].volume_updated_ms, 1_234_567);
        assert_eq!(venue["GONEUSDT"].volume_updated_ms, 0);
        for ticker in [&venue["KEEPUSDT"], &venue["GONEUSDT"]] {
            assert_eq!((ticker.bid, ticker.ask, ticker.price), (10.0, 11.0, 10.5));
            assert_eq!((ticker.bid_size, ticker.ask_size), (52.0, 53.0));
            assert_eq!((ticker.funding_rate, ticker.last_updated), (0.0001, 1234));
        }
    }

    #[test]
    fn invalid_volume_revokes_old_turnover_even_when_every_row_is_unusable() {
        use serde_json::json;
        let prices = PriceMap::default();
        let good = json!([{"symbol":"OLDUSDT","quoteVolume":1000000}]);
        for snapshot in [
            json!([{"symbol":"OLDUSDT"}]),
            json!([{"symbol":"OLDUSDT","quoteVolume":""}]),
            json!([{"symbol":"OLDUSDT","quoteVolume":"NaN"}]),
            json!([{"symbol":"OLDUSDT","quoteVolume":"inf"}]),
            json!([{"symbol":"OLDUSDT","quoteVolume":0}]),
            json!([{"symbol":"OLDUSDT","quoteVolume":-1}]),
            json!([{"symbol":"OLDUSDT","quoteVolume":10},{"symbol":"OLDUSDT","quoteVolume":20}]),
        ] {
            assert_eq!(apply_volume_snapshot(&good, &prices, 100).unwrap(), 1);
            assert_eq!(apply_volume_snapshot(&snapshot, &prices, 200).unwrap(), 0);
            let venue = prices.get("binance").unwrap();
            assert_eq!(venue["OLDUSDT"].vol, 0.0);
            assert_eq!(venue["OLDUSDT"].volume_updated_ms, 0);
        }
    }

    #[test]
    fn invalid_24h_response_cannot_publish_a_partial_refresh() {
        use serde_json::json;
        let prices = PriceMap::default();
        let good = json!([{"symbol":"KEEPUSDT","quoteVolume":123}]);
        apply_volume_snapshot(&good, &prices, 100).unwrap();
        for snapshot in [
            json!({"code":-1003}),
            json!([]),
            json!([{"symbol":"KEEPUSDT","quoteVolume":999}, {"code":-1003}]),
        ] {
            assert!(apply_volume_snapshot(&snapshot, &prices, 200).is_err());
            let venue = prices.get("binance").unwrap();
            assert_eq!(venue["KEEPUSDT"].vol, 123.0);
            assert_eq!(venue["KEEPUSDT"].volume_updated_ms, 100);
        }
    }

    #[test]
    fn public_funding_snapshot_updates_existing_symbols_only() {
        let prices = PriceMap::default();
        prices.insert(
            "binance".into(),
            std::collections::HashMap::from([(
                "BTCUSDT".into(),
                TickerData {
                    vol: 123_456.0,
                    volume_updated_ms: 1_234,
                    funding_rate: 0.0001,
                    ..Default::default()
                },
            )]),
        );
        let snapshot = serde_json::json!([
            {"symbol":"BTCUSDT","lastFundingRate":"-0.00001234"},
            {"symbol":"NEWUSDT","lastFundingRate":"0.001"},
            {"symbol":"BTCUSDT","lastFundingRate":"NaN"},
            {"symbol":"BTCUSDT","lastFundingRate":"0.2"}
        ]);

        assert_eq!(apply_funding_rate_snapshot(&snapshot, &prices), 1);
        let venue = prices.get("binance").unwrap();
        assert_eq!(venue.len(), 1);
        assert_eq!(venue["BTCUSDT"].funding_rate, -0.00001234);
        assert_eq!(venue["BTCUSDT"].vol, 123_456.0);
        assert_eq!(venue["BTCUSDT"].volume_updated_ms, 1_234);
    }

    #[test]
    fn ws_health_fallback_runs_only_for_active_stale_baseline() {
        assert!(!baseline_health_refresh_due(false, None, 10_000));
        assert!(baseline_health_refresh_due(true, None, 10_000));
        assert!(!baseline_health_refresh_due(true, Some(9_750), 10_000));
        assert!(baseline_health_refresh_due(true, Some(9_749), 10_000));
        assert!(baseline_health_refresh_due(true, Some(10_001), 10_000));
    }

    #[test]
    fn sustained_or_severe_depth_lag_reconnects() {
        assert!(!depth_backlog_detected(2_000, 1, 2_000, 3));
        assert!(!depth_backlog_detected(751, 2, 2_000, 3));
        assert!(depth_backlog_detected(2_001, 1, 2_000, 3));
        assert!(depth_backlog_detected(751, 3, 2_000, 3));
    }

    #[test]
    fn dynamic_depth_uses_elapsed_staleness_not_multiplexed_frame_count() {
        assert!(!dynamic_depth_backlog_detected(
            4_361,
            1,
            MAX_DYNAMIC_DEPTH_BACKLOG_MS,
            MAX_DYNAMIC_STALE_DURATION_MS,
        ));
        assert!(!dynamic_depth_backlog_detected(
            751,
            MAX_DYNAMIC_STALE_DURATION_MS - 1,
            MAX_DYNAMIC_DEPTH_BACKLOG_MS,
            MAX_DYNAMIC_STALE_DURATION_MS,
        ));
        assert!(dynamic_depth_backlog_detected(
            751,
            MAX_DYNAMIC_STALE_DURATION_MS,
            MAX_DYNAMIC_DEPTH_BACKLOG_MS,
            MAX_DYNAMIC_STALE_DURATION_MS,
        ));
        assert!(dynamic_depth_backlog_detected(
            MAX_DYNAMIC_DEPTH_BACKLOG_MS + 1,
            0,
            MAX_DYNAMIC_DEPTH_BACKLOG_MS,
            MAX_DYNAMIC_STALE_DURATION_MS,
        ));
    }

    #[test]
    fn redundant_dynamic_lanes_cannot_rotate_together() {
        assert!(!dynamic_rotation_is_due(
            Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS - 1),
            Duration::from_secs(MIN_DYNAMIC_ROTATION_STAGGER_SECS),
        ));
        assert!(!dynamic_rotation_is_due(
            Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS),
            Duration::from_secs(MIN_DYNAMIC_ROTATION_STAGGER_SECS - 1),
        ));
        assert!(dynamic_rotation_is_due(
            Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS),
            Duration::from_secs(MIN_DYNAMIC_ROTATION_STAGGER_SECS),
        ));
    }

    #[test]
    fn planned_rotation_keeps_live_depth_when_peer_is_already_backlogged() {
        let start = Instant::now();
        let rotations = DynamicRotations::<2>::new(start);
        let due = start + Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS);
        // 23:38:11.735 to 23:38:13.239. The peer is already stale but its
        // three-second backlog detector has not yet requested a reconnect.
        let stale_since = due - Duration::from_millis(1_504);
        rotations.observe(
            1,
            stale_since - Duration::from_millis(100),
            "ZKPUSDT",
            &DepthUpdate::Accepted(650),
        );
        rotations.observe(1, stale_since, "ZKPUSDT", &DepthUpdate::Stale(900));
        rotations.observe(1, due, "ZKPUSDT", &DepthUpdate::Stale(1_460));
        rotations.observe(1, due, "ZKPUSDT", &DepthUpdate::Ignored);
        rotations.observe(1, due, "ZKPUSDT", &DepthUpdate::Invalid);
        rotations.observe(0, due, "ZKPUSDT", &DepthUpdate::Superseded(300));
        assert!(!rotations.claim_rotation(0, start, due));

        // The rejected claim did not consume the stagger interval.
        let recovered = due + Duration::from_millis(50);
        rotations.observe(1, recovered, "ZKPUSDT", &DepthUpdate::Superseded(400));
        assert!(rotations.claim_rotation(0, start, recovered));
        assert!(!rotations.claim_rotation(1, start, recovered));
    }

    #[test]
    fn recent_book_before_backlog_cannot_cover_a_planned_rotation() {
        let start = Instant::now();
        let due = start + Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS);
        for symbol in ["CTRUSDT", "BTCUSDT"] {
            let rotations = DynamicRotations::<2>::new(start);
            // The peer started receiving late frames 309 ms before rotation.
            // Its earlier good frame still has 200 ms of usable life.
            rotations.observe(1, due - Duration::from_millis(400), "CTRUSDT", &DepthUpdate::Accepted(150));
            rotations.observe(1, due - Duration::from_millis(309), symbol, &DepthUpdate::Stale(900));
            rotations.observe(1, due, "BTCUSDT", &DepthUpdate::Accepted(120));
            rotations.observe(0, due, "DOSUSDT", &DepthUpdate::Accepted(200));
            assert!(!rotations.claim_rotation(0, start, due));
            // An almost-expired recovery does not regain the earlier deadline.
            rotations.observe(1, due, "CTRUSDT", &DepthUpdate::Superseded(740));
            let later = due + Duration::from_millis(11);
            assert!(!rotations.claim_rotation(0, start, later));
            rotations.observe(1, later, "CTRUSDT", &DepthUpdate::Superseded(160));
            assert!(rotations.claim_rotation(0, start, later));
            assert!(!rotations.claim_rotation(1, start, later));
        }
    }

    #[test]
    fn stale_frames_preserve_own_book_until_expiry_then_allow_recovery() {
        let start = Instant::now();
        let due = start + Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS);
        let rotations = DynamicRotations::<2>::new(start);
        for lane in 0..2 {
            rotations.observe(lane, due, "DOSUSDT", &DepthUpdate::Accepted(600));
            rotations.observe(lane, due, "CTRUSDT", &DepthUpdate::Stale(751));
        }
        for lane in 0..2 {
            assert!(!rotations.claim_rotation(lane, start, due + Duration::from_millis(150)));
        }
        assert!(rotations.claim_rotation(0, start, due + Duration::from_millis(151)));
        assert!(!rotations.claim_rotation(1, start, due + Duration::from_millis(151)));
    }

    #[test]
    fn delayed_depth_only_protects_the_remaining_fresh_interval() {
        let start = Instant::now();
        let due = start + Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS);
        for (lag, age, allowed) in [
            (677, 73, true),
            (677, 74, false),
            (-100, 750, true),
            (-100, 751, false),
        ] {
            let rotations = DynamicRotations::<2>::new(start);
            rotations.observe(0, due, "ZKPUSDT", &DepthUpdate::Accepted(100));
            rotations.observe(
                1,
                due - Duration::from_millis(age),
                "ZKPUSDT",
                &DepthUpdate::Accepted(lag),
            );
            assert_eq!(rotations.claim_rotation(0, start, due), allowed);
        }
    }

    #[test]
    fn disconnected_peer_cannot_justify_rotation_during_backoff() {
        let start = Instant::now();
        let due = start + Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS);
        let rotations = DynamicRotations::<2>::new(start);
        rotations.observe(0, due, "ZKPUSDT", &DepthUpdate::Accepted(200));
        assert!(!rotations.claim_rotation(0, start, due));
        rotations.observe(1, due, "ZKPUSDT", &DepthUpdate::Accepted(200));
        rotations.disconnected(1);
        assert!(!rotations.claim_rotation(0, start, due));
        let later = due + Duration::from_secs(60);
        rotations.observe(0, later, "ZKPUSDT", &DepthUpdate::Accepted(200));
        assert!(!rotations.claim_rotation(0, start, later));
        rotations.observe(1, later, "ZKPUSDT", &DepthUpdate::Accepted(200));
        assert!(rotations.claim_rotation(0, start, later));
    }

    #[test]
    fn probe_frames_do_not_certify_replacement_subscriptions() {
        let start = Instant::now();
        let due = start + Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS);
        let rotations = DynamicRotations::<2>::new(start);
        let live = serde_json::json!({"s":"ZKPUSDT"});
        rotations.observe(0, due, depth_symbol(&live), &DepthUpdate::Accepted(150));
        for frame in [
            serde_json::json!({"s":"BTCUSDT"}),
            serde_json::json!({"stream":"btcusdt@depth5@100ms","data":{}}),
            serde_json::json!({"data":{"s":"BTCUSDT"}}),
            serde_json::json!({"data":{}}),
        ] {
            rotations.observe(1, due, depth_symbol(&frame), &DepthUpdate::Accepted(150));
            assert!(!rotations.claim_rotation(0, start, due));
        }
        let replacement = serde_json::json!({"stream":"zkpusdt@depth5@100ms","data":{}});
        rotations.observe(
            1,
            due,
            depth_symbol(&replacement),
            &DepthUpdate::Superseded(200),
        );
        assert!(rotations.claim_rotation(0, start, due));
    }

    #[test]
    fn silent_dynamic_sockets_restart_in_turn_and_single_lane_still_rotates() {
        let start = Instant::now();
        let due = start + Duration::from_secs(DYNAMIC_DEPTH_SESSION_SECS);
        let next = due + Duration::from_secs(MIN_DYNAMIC_ROTATION_STAGGER_SECS);
        let rotations = DynamicRotations::<2>::new(start);
        assert!(!rotations.claim_rotation(0, start, due - Duration::from_millis(1)));
        assert!(rotations.claim_rotation(0, start, due));
        assert!(!rotations.claim_rotation(1, start, next - Duration::from_millis(1)));
        assert!(rotations.claim_rotation(1, start, next));
        assert!(!rotations.claim_rotation(0, due, next));

        let single = DynamicRotations::<1>::new(start);
        single.observe(0, due, "ZKPUSDT", &DepthUpdate::Accepted(150));
        assert!(single.claim_rotation(0, start, due));
    }

    #[test]
    fn malformed_level_rejects_entire_snapshot_side() {
        for bad in [
            serde_json::json!(["NaN", "1"]),
            serde_json::json!(["99", "0"]),
            serde_json::json!(["99"]),
            serde_json::json!(["bad", "1"]),
        ] {
            let data = serde_json::json!({"b": [["100", "2"], bad]});
            assert!(parse_levels(&data, "b").is_empty());
        }
        assert_eq!(
            parse_levels(&serde_json::json!({"b": [["100", "2"], ["99", "3"]]}), "b"),
            vec![(100.0, 2.0), (99.0, 3.0)]
        );
    }

    #[test]
    fn only_quiet_established_subscriptions_can_change_depth_on_rotation() {
        let start = Instant::now();
        let now = start + Duration::from_secs(25);
        let mut session = DepthSampling::default();
        for (pair, n) in [("SLOW", 49), ("FAST", 51), ("HELD", 75), ("HOT", 76), ("SILENT", 0)] {
            session.observed.insert(pair.into(), (start, n));
        }
        session.observed.insert("JUST".into(), (now, 1));
        session.wide = vec!["HELD".into(), "HOT".into()];
        session.observe("SLOW", &DepthUpdate::Superseded(200));
        session.observe("SLOW", &DepthUpdate::Ignored);
        session.observe("BTCUSDT", &DepthUpdate::Accepted(100));
        assert_eq!(session.observed["SLOW"].1, 50);
        assert_eq!(session.stream("SLOW"), "slow@depth5@100ms");
        let next = session.next_session(now);
        assert!(next.observed.is_empty());
        assert_eq!(next.wide, vec!["SLOW".to_owned(), "HELD".to_owned()]);
        assert_eq!(next.stream("SLOW"), "slow@depth20@100ms");
        assert_eq!(next.stream("HELD"), "held@depth20@100ms");
        assert_eq!(next.stream("FAST"), "fast@depth5@100ms");
        assert_eq!(next.stream("BTCUSDT"), "btcusdt@depth5@100ms");
        for i in 1..=12 {
            session.observed.insert(format!("P{i}"), (start, i));
        }
        let bounded = session.next_session(now);
        assert_eq!(bounded.wide.len(), MAX_WIDE_STREAMS);
        assert_eq!(bounded.wide[0], "P1");
        assert_eq!(bounded.wide.last().unwrap(), "P8");
    }

    #[test]
    fn wider_stream_preserves_five_levels_and_cannot_reclock_a_shared_update() {
        use futures_util::FutureExt;
        let books = L2OrderbookMap::default();
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let now = crate::engine::utils::now_ms();
        let mut frame = serde_json::json!({
            "s": "QUIETUSDT", "E": now - 120, "T": now - 150, "u": 181,
            "b": [["100","2"],["99","1"],["98","1"],["97","1"],["96","1"],["95","100"]],
            "a": [["101","2"],["102","1"],["103","1"],["104","1"],["105","1"],["106","100"]]
        });
        let apply = |f: &Value| apply_depth_update(f, &books, &prices, &signal);
        assert!(matches!(apply(&frame), DepthUpdate::Accepted(_)));
        assert!(signal.notified().now_or_never().is_some());
        let first = books.get("binance:QUIETUSDT").unwrap().value().clone();
        assert_eq!((first.bids.len(), first.asks.len()), (5, 5));
        assert_eq!(first.oldest_source_ms(), now - 150);
        frame["E"] = serde_json::json!(now - 50);
        assert!(matches!(apply(&frame), DepthUpdate::Superseded(_)));
        assert!(signal.notified().now_or_never().is_none());
        let next = books.get("binance:QUIETUSDT").unwrap().value().clone();
        assert_eq!(first.updated_ms, next.updated_ms);
        assert_eq!(first.received_ms, next.received_ms);
        frame["u"] = serde_json::json!(182);
        frame["b"][5][0] = serde_json::json!("99");
        assert!(matches!(apply(&frame), DepthUpdate::Invalid));
        frame["b"][5][0] = serde_json::json!("95");
        for field in ["T", "u"] {
            let mut missing = frame.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(matches!(apply(&missing), DepthUpdate::Invalid));
        }
        frame["T"] = serde_json::json!(now - 751);
        assert!(matches!(apply(&frame), DepthUpdate::Stale(_)));
        frame["T"] = serde_json::json!(now - 100);
        assert!(matches!(apply(&frame), DepthUpdate::Accepted(_)));
    }

    #[test]
    fn dynamic_depth_updates_executable_book_and_ticker() {
        let prices = PriceMap::default();
        prices.insert(
            "binance".into(),
            std::collections::HashMap::from([(
                "AINUSDT".into(),
                TickerData {
                    vol: 9_000_000.0,
                    volume_updated_ms: 1_234,
                    ..Default::default()
                },
            )]),
        );
        let books = L2OrderbookMap::default();
        let signal = UpdateSignal::default();
        let now = crate::engine::utils::now_ms();
        let message = serde_json::json!({
            "E": now, "T": now, "u": 3,
            "s": "AINUSDT",
            "b": [["0.1000", "200"]],
            "a": [["0.1002", "300"]]
        });

        assert!(matches!(
            apply_depth_update(&message, &books, &prices, &signal),
            DepthUpdate::Accepted(_)
        ));
        let book = books.get("binance:AINUSDT").unwrap();
        assert_eq!(book.bids, vec![(0.1, 200.0)]);
        assert_eq!(book.asks, vec![(0.1002, 300.0)]);
        let venue = prices.get("binance").unwrap();
        let ticker = &venue["AINUSDT"];
        assert_eq!(ticker.vol, 9_000_000.0);
        assert_eq!(ticker.volume_updated_ms, 1_234);
        assert_eq!(ticker.bid_size, 20.0);
        assert_eq!(ticker.ask_size, 30.06);
    }

    #[test]
    fn a_redundant_stream_cannot_rewind_or_inflate_a_depth_snapshot() {
        let pair = "OBSERVEDUSDT";
        let now = crate::engine::utils::now_ms();
        let prices = PriceMap::default();
        prices.insert("binance".into(), HashMap::from([(pair.into(), TickerData::default())]));
        let books = L2OrderbookMap::default();
        let signal = UpdateSignal::default();
        assert!(publish_depth_book(&books, &prices, pair, L2Snapshot {
            kucoin_pro: false,
            kucoin_pro_sequence: 0,
            binance_update_id: 10,
            binance_transaction_ms: now - 100,
            bids: vec![(100.0, 1.0)], asks: vec![(101.0, 1.0)],
            updated_ms: now - 100, received_ms: now,
        }));
        let late = serde_json::json!({"s":pair,"E":now-200,"T":now-210,"u":9,
            "b":[["95","2"]],"a":[["96","1"]]});
        assert!(matches!(
            apply_depth_update(&late, &books, &prices, &signal),
            DepthUpdate::Superseded(_)
        ));
        for bad_bids in [
            serde_json::json!([["99","1"],["99","2"]]),
            serde_json::json!([["99","1"],["100","2"]]),
        ] {
            let bad = serde_json::json!({"s":pair,"E":now,"T":now,"u":11,"b":bad_bids,"a":[["101","1"]]});
            assert!(matches!(
                apply_depth_update(&bad, &books, &prices, &signal),
                DepthUpdate::Invalid
            ));
        }
        assert_eq!(books.get("binance:OBSERVEDUSDT").unwrap().updated_ms, now - 100);
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 100.0);
        assert_eq!(ticker_source_ms(pair), Some(now - 100));
    }

    #[test]
    fn fresh_duplicate_resets_both_backlogs_without_republishing() {
        use futures_util::FutureExt;

        let books = L2OrderbookMap::default();
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let pair = "DUPLICATEUSDT";
        let now = crate::engine::utils::now_ms();
        let stamp = now - 200;
        let message = serde_json::json!({
            "s":pair, "E":stamp, "T":stamp, "u":3, "b":[["100","2"]], "a":[["101","1"]]
        });
        assert!(publish_depth_book(&books, &prices, pair, L2Snapshot {
            bids: vec![(100.0, 2.0)],
            asks: vec![(101.0, 1.0)],
            updated_ms: stamp,
            received_ms: now - 100,
            ..Default::default()
        }));
        // On the old path the next delayed frame would reconnect both sockets.
        let mut backlog = DepthBacklog {
            streak: MAX_BASELINE_CONSECUTIVE_STALE_DEPTH - 1,
            since: Some(Instant::now() - Duration::from_millis(MAX_DYNAMIC_STALE_DURATION_MS)),
        };
        let update = apply_depth_update(&message, &books, &prices, &signal);
        assert!(matches!(update, DepthUpdate::Superseded(_)));
        backlog.observe(&update);
        assert_eq!(backlog.streak, 0);
        assert!(backlog.since.is_none());
        assert!(signal.notified().now_or_never().is_none());
        let book = books.get("binance:DUPLICATEUSDT").unwrap();
        assert_eq!((book.updated_ms, book.received_ms), (stamp, now - 100));
        assert_eq!(book.bids, vec![(100.0, 2.0)]);
        drop(book);

        backlog.observe(&DepthUpdate::Stale(751));
        assert!(!depth_backlog_detected(
            751, backlog.streak, MAX_BASELINE_DEPTH_BACKLOG_MS, MAX_BASELINE_CONSECUTIVE_STALE_DEPTH,
        ));
        assert!(!dynamic_depth_backlog_detected(
            751, backlog.stale_for_ms(), MAX_DYNAMIC_DEPTH_BACKLOG_MS, MAX_DYNAMIC_STALE_DURATION_MS,
        ));
    }

    #[test]
    fn control_and_invalid_frames_cannot_clear_or_extend_a_stale_streak() {
        let books = L2OrderbookMap::default();
        let prices = PriceMap::default();
        let signal = UpdateSignal::default();
        let now = crate::engine::utils::now_ms();
        let mut backlog = DepthBacklog::default();
        backlog.observe(&DepthUpdate::Stale(751));
        let since = backlog.since;
        let frame = |stamp: i64| serde_json::json!({
            "s":"BADFRAMEUSDT", "E":stamp, "T":stamp, "u":1, "b":[["100","2"]], "a":[["101","1"]]
        });
        let mut suspended = frame(now);
        suspended["st"] = serde_json::json!(2);
        let mut missing = frame(now);
        missing.as_object_mut().unwrap().remove("E");
        let mut crossed = frame(now);
        crossed["b"] = serde_json::json!([["101","1"]]);
        for message in [
            serde_json::json!({"id":1, "result":null}),
            suspended,
            missing,
            crossed,
            frame(0),
            frame(now + 60_000),
        ] {
            let update = apply_depth_update(&message, &books, &prices, &signal);
            assert!(matches!(update, DepthUpdate::Ignored | DepthUpdate::Invalid));
            backlog.observe(&update);
            assert_eq!(backlog.since, since);
            assert_eq!(backlog.streak, 1);
        }
        assert!(books.is_empty());
        let update = apply_depth_update(&frame(now), &books, &prices, &signal);
        assert!(matches!(update, DepthUpdate::Accepted(_)));
        backlog.observe(&update);
        assert!(backlog.since.is_none());
        assert_eq!(backlog.streak, 0);
    }

    #[test]
    fn dynamic_depth_rejects_old_exchange_timestamp() {
        let prices = PriceMap::default();
        let books = L2OrderbookMap::default();
        let signal = UpdateSignal::default();
        let message = serde_json::json!({
            "E": crate::engine::utils::now_ms() - 1_000, "T": crate::engine::utils::now_ms() - 1_100, "u": 2,
            "s": "AINUSDT",
            "b": [["0.1000", "200"]],
            "a": [["0.1002", "300"]]
        });

        assert!(matches!(
            apply_depth_update(&message, &books, &prices, &signal),
            DepthUpdate::Stale(_)
        ));
        assert!(!books.contains_key("binance:AINUSDT"));
    }

    #[tokio::test]
    #[ignore = "live Binance connectivity check"]
    async fn live_dynamic_subscription_receives_partial_depth() {
        let (mut ws, first_text) = connect_market_ws(&format!(
            "{BINANCE_RAW_WS_URL}/btcusdt@depth5@{DYNAMIC_DEPTH_UPDATE_INTERVAL_MS}ms"
        ))
        .await
        .unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut buffered = Some(Message::Text(first_text.into()));
        loop {
            let message = if let Some(message) = buffered.take() {
                message
            } else {
                tokio::time::timeout_at(deadline, ws.next())
                    .await
                    .expect("depth event timeout")
                    .expect("stream closed")
                    .expect("websocket error")
            };
            if let Message::Text(text) = message {
                let data: Value = serde_json::from_str(&text).unwrap();
                if data["s"] == "BTCUSDT" && data["b"].is_array() && data["a"].is_array() {
                    let lag_ms = crate::engine::utils::now_ms() - data["E"].as_i64().unwrap();
                    assert!((0..=750).contains(&lag_ms), "live depth lag was {lag_ms}ms");
                    break;
                }
            }
        }
    }

    #[tokio::test]
    #[ignore = "live Binance connectivity check"]
    async fn live_rest_discovery_receives_fresh_all_symbol_book_tickers() {
        let tickers = fetch_all_book_tickers(&Client::new()).await.unwrap();
        let received_ms = crate::engine::utils::now_ms();
        let mut venue = std::collections::HashMap::new();
        let accepted = tickers
            .into_iter()
            .map(|ticker| usize::from(apply_book_ticker(&mut venue, ticker, received_ms, None)))
            .sum::<usize>();
        assert!(accepted > 100, "only {accepted} fresh discovery tickers");
    }

    #[test]
    fn unstable_sessions_back_off_until_capped() {
        let mut delay = Duration::from_secs(1);
        for expected in [2, 4, 8, 16, 32, 60, 60] {
            delay = next_backoff(delay, false);
            assert_eq!(delay, Duration::from_secs(expected));
        }
        assert_eq!(next_backoff(delay, true), Duration::from_secs(1));
    }

    #[test]
    fn discovery_ticker_preserves_volume_and_rejects_stale_data() {
        let symbol = "DISCOVERYUSDT";
        let mut venue = std::collections::HashMap::from([(
            symbol.to_string(),
            TickerData {
                vol: 42.0,
                volume_updated_ms: 123_456,
                ..Default::default()
            },
        )]);
        let payload: BookTickerPayload = serde_json::from_value(serde_json::json!({
            "E": 1_000_000, "T": 999_998, "u": 10,
            "s": symbol,
            "b": "100.0",
            "B": "2.0",
            "a": "101.0",
            "A": "3.0"
        }))
        .unwrap();
        let ticker = match payload {
            BookTickerPayload::One(ticker) => ticker,
            BookTickerPayload::Many(_) => panic!("single ticker expected"),
        };
        assert!(apply_book_ticker(&mut venue, ticker, 1_000_100, None));
        let updated = &venue[symbol];
        assert_eq!(ticker_source_ms(symbol), Some(999_998));
        assert_eq!(updated.last_updated, 999);
        assert_eq!(updated.vol, 42.0);
        assert_eq!(updated.volume_updated_ms, 123_456);
        assert_eq!(updated.bid, 100.0);
        assert_eq!(updated.ask, 101.0);

        let stale = BinanceBookTicker {
            market_type: None,
            event_ms: None,
            transaction_ms: None,
            rest_ms: Some(900_000),
            update_id: 900_000,
            symbol: symbol.into(),
            bid: "99".into(),
            ask: "100".into(),
            bid_quantity: "1".into(),
            ask_quantity: "1".into(),
        };
        assert!(!apply_book_ticker(&mut venue, stale, 1_000_100, None));
        assert_eq!(venue[symbol].bid, 100.0);
    }

    #[test]
    fn discovery_orders_rest_ws_and_depth_ties_without_renewing_time() {
        let pair = "TESTDISCOVERYTIEUSDT";
        let prices = PriceMap::default();
        prices.insert("binance".into(), HashMap::new());
        let books = L2OrderbookMap::default();
        let ws = |e, t, u| serde_json::json!({
            "s": pair, "E": e, "T": t, "u": u,
            "b":"0.015815", "B":"123", "a":"0.015824", "A":"456"
        });
        let accept = |row: serde_json::Value, at| {
            apply_book_ticker(
                &mut prices.get_mut("binance").unwrap(),
                serde_json::from_value(row).unwrap(), at, Some(&books),
            )
        };
        assert!(accept(ws(10_000, 10_000, 753), 10_144));
        // Different update IDs and bid prices in the same millisecond.
        let rest = serde_json::json!({
            "symbol":pair, "time":10_000, "lastUpdateId":810,
            "bidPrice":"0.015816", "bidQty":"101", "askPrice":"0.015824", "askQty":"456"
        });
        assert!(accept(rest.clone(), 10_624));
        assert!(!accept(rest, 10_625));
        assert!(!accept(ws(10_625, 10_624, 810), 10_626));
        assert!(!accept(ws(10_625, 10_624, 809), 10_626));
        assert!(!accept(ws(10_625, 9_999, 811), 10_626));
        assert_eq!(ticker_source_ms(pair), Some(10_000));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 0.015816);
        assert!(publish_depth_book(&books, &prices, pair, L2Snapshot {
            kucoin_pro: false, kucoin_pro_sequence: 0,
            binance_update_id: 820, binance_transaction_ms: 10_630,
            bids: vec![(0.015817, 1.0)], asks: vec![(0.015824, 1.0)],
            updated_ms: 10_633, received_ms: 10_640,
        }));
        // Expiring the execution book cannot lower the discovery sequence.
        assert!(!accept(ws(11_500, 11_499, 819), 11_510));
        assert_eq!(ticker_source_ms(pair), Some(10_630));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 0.015817);
        assert!(accept(ws(11_500, 11_499, 821), 11_510));
        assert_eq!(ticker_source_ms(pair), Some(11_499));
    }

    #[test]
    fn discovery_remembers_suppressed_ws_when_a_delayed_rest_quote_outlives_depth() {
        let pair = "TESTDISCOVERYHANDOFFORDERUSDT";
        let prices = PriceMap::default();
        prices.insert("binance".into(), HashMap::from([(pair.into(), TickerData::default())]));
        let books = L2OrderbookMap::default();
        assert!(publish_depth_book(&books, &prices, pair, L2Snapshot {
            binance_update_id: 100, binance_transaction_ms: 1_000_000,
            bids: vec![(100.02, 1.0)], asks: vec![(100.04, 1.0)],
            updated_ms: 1_000_001, received_ms: 1_000_050,
            ..Default::default()
        }));
        let accept = |row: Value, at| {
            apply_book_ticker(
                &mut prices.get_mut("binance").unwrap(),
                serde_json::from_value(row).unwrap(), at, Some(&books),
            )
        };
        let ws = serde_json::json!({
            "s":pair, "E":1_000_601, "T":1_000_600, "u":102, "st":1,
            "b":"100.03", "B":"1", "a":"100.05", "A":"1"
        });
        let rest = |id, time, bid| serde_json::json!({
            "symbol":pair, "time":time, "lastUpdateId":id,
            "bidPrice":bid, "bidQty":"1", "askPrice":"100.05", "askQty":"1"
        });
        assert!(!accept(ws, 1_000_750));
        assert_eq!(ticker_source_ms(pair), Some(1_000_000));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 100.02);
        // A late lower bid would reverse the sign against a midpoint of 100.
        assert!(!accept(rest(101, 1_000_450, "99.90"), 1_000_800));
        assert!(!accept(rest(101, 1_000_700, "99.90"), 1_000_801));
        assert!(!accept(rest(103, 1_000_599, "99.90"), 1_000_802));
        assert!(!accept(rest(102, 1_000_600, "99.90"), 1_000_803));
        assert!(!accept(rest(102, 1_000_601, "100.03"), 1_000_804));
        let mut changed_size = rest(102, 1_000_600, "100.03");
        changed_size["askQty"] = serde_json::json!("2");
        assert!(!accept(changed_size, 1_000_804));
        assert_eq!(ticker_source_ms(pair), Some(1_000_000));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 100.02);
        assert!(accept(rest(102, 1_000_600, "100.03"), 1_000_805));
        assert!(!accept(rest(102, 1_000_600, "100.03"), 1_000_806));
        assert_eq!(ticker_source_ms(pair), Some(1_000_600));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 100.03);
        assert_eq!(books.get(&format!("binance:{pair}")).unwrap().binance_update_id, 100);
    }

    #[test]
    fn suppressed_rest_neither_blocks_depth_nor_allows_ws_to_regress_on_expiry() {
        let pair = "TESTDEFERREDRESTUSDT";
        let prices = PriceMap::default();
        prices.insert("binance".into(), HashMap::from([(pair.into(), TickerData::default())]));
        let books = L2OrderbookMap::default();
        let depth = |id, ms| publish_depth_book(&books, &prices, pair, L2Snapshot {
            binance_update_id: id, binance_transaction_ms: ms,
            bids: vec![(100.0, 1.0)], asks: vec![(101.0, 1.0)],
            updated_ms: ms, received_ms: ms + 20,
            ..Default::default()
        });
        let accept = |row: Value, at| {
            apply_book_ticker(
                &mut prices.get_mut("binance").unwrap(),
                serde_json::from_value(row).unwrap(), at, Some(&books),
            )
        };
        let rest = |id, qty| serde_json::json!({
            "symbol":pair, "time":10_500, "lastUpdateId":id,
            "bidPrice":"101", "bidQty":qty, "askPrice":"102", "askQty":"1"
        });
        let ws = |id| serde_json::json!({
            "s":pair, "E":10_510, "T":10_500, "u":id,
            "b":"102", "B":"1", "a":"103", "A":"1"
        });
        assert!(depth(80, 10_000));
        assert!(!accept(rest(90, "1"), 10_600));
        assert!(!accept(rest(85, "1"), 10_601));
        assert!(!accept(rest(99, "0"), 10_602));
        assert!(depth(84, 10_400));
        assert_eq!(ticker_source_ms(pair), Some(10_400));
        assert!(!accept(ws(88), 11_151));
        assert!(accept(ws(91), 11_152));
        assert_eq!(ticker_source_ms(pair), Some(10_500));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 102.0);
        assert!(depth(92, 11_160));
        assert_eq!(ticker_source_ms(pair), Some(11_160));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 100.0);
    }

    #[test]
    fn depth_received_before_the_first_ticker_still_orders_discovery_after_expiry() {
        let pair = "TESTDISCOVERYCOLDUSDT";
        let prices = PriceMap::default();
        prices.insert("binance".into(), HashMap::new());
        let books = L2OrderbookMap::default();
        let depth = |id, ms| publish_depth_book(&books, &prices, pair, L2Snapshot {
            binance_update_id: id, binance_transaction_ms: ms,
            bids: vec![(100.0, 1.0)], asks: vec![(101.0, 1.0)],
            updated_ms: ms, received_ms: ms + 20,
            ..Default::default()
        });
        let accept = |id, ms, at| {
            let row = serde_json::json!({
                "s":pair, "E":ms, "T":ms, "u":id,
                "b":"99", "B":"1", "a":"100", "A":"1"
            });
            apply_book_ticker(
                &mut prices.get_mut("binance").unwrap(),
                serde_json::from_value(row).unwrap(), at, Some(&books),
            )
        };
        assert!(depth(90, 10_500));
        assert!(!accept(89, 10_600, 11_251));
        assert!(!accept(91, 10_400, 11_251));
        assert_eq!(ticker_source_ms(pair), None);
        assert!(accept(91, 10_500, 11_251));
        assert!(depth(92, 11_300));
        assert!(!accept(93, 11_400, 11_402));
        assert!(depth(93, 11_400));
        assert!(ticker_source_map().get(pair).unwrap().deferred.is_none());
        assert_eq!(ticker_source_ms(pair), Some(11_400));
        assert_eq!(prices.get("binance").unwrap()[pair].bid, 100.0);
    }

    #[test]
    fn invalid_discovery_versions_and_empty_quotes_never_advance_the_clock() {
        let pair = "TESTDISCOVERYBADUSDT";
        let mut venue = HashMap::new();
        let raw = serde_json::json!({
            "s":pair, "E":9_950, "T":9_910, "u":31, "st":1,
            "b":"99", "B":"2", "a":"100", "A":"3"
        });
        for field in ["E", "T", "u"] {
            let mut item = raw.clone();
            item.as_object_mut().unwrap().remove(field);
            assert!(!apply_book_ticker(&mut venue, serde_json::from_value(item).unwrap(), 10_000, None));
        }
        for (field, invalid) in [
            ("E", serde_json::json!(10_001)), ("T", serde_json::json!(7_999)),
            ("T", serde_json::json!(10_001)), ("u", serde_json::json!(0)),
            ("st", serde_json::json!(2)),
            ("time", serde_json::json!(9_950)), ("A", serde_json::json!("0")),
            ("B", serde_json::json!("unknown")), ("B", serde_json::json!("1e308")),
        ] {
            let mut item = raw.clone();
            item[field] = invalid;
            assert!(!apply_book_ticker(&mut venue, serde_json::from_value(item).unwrap(), 10_000, None));
        }
        assert!(venue.is_empty());
        assert_eq!(ticker_source_ms(pair), None);
        assert!(apply_book_ticker(&mut venue, serde_json::from_value(raw).unwrap(), 10_000, None));
        assert_eq!(ticker_source_ms(pair), Some(9_910));
    }

    #[test]
    fn undated_discovery_cannot_mask_fresh_depth_or_poison_the_source_clock() {
        let symbol = "NOCLOCKUSDT";
        let mut venue = std::collections::HashMap::from([(
            symbol.to_string(),
            TickerData {
                vol: 42.0,
                ..Default::default()
            },
        )]);
        let raw = serde_json::json!({
            "s": symbol, "b": "99.99", "B": "1", "a": "100.01", "A": "1", "u": 10
        });
        for key in ["E", "time"] {
            for stamp in [None, Some(0), Some(-1)] {
                let mut row = raw.clone();
                if let Some(stamp) = stamp {
                    row[key] = serde_json::json!(stamp);
                }
                let ticker = serde_json::from_value(row).unwrap();
                assert!(!apply_book_ticker(&mut venue, ticker, 1_001_000, None));
                assert_eq!(ticker_source_ms(symbol), None);
                assert_eq!(venue[symbol].last_updated, 0);
            }
        }
        publish_depth_ticker(&mut venue, symbol, (101.99, 3.0), (102.01, 2.0), 1_000_950);
        assert_eq!(ticker_source_ms(symbol), Some(1_000_950));
        assert_eq!(venue[symbol].price, 102.0);
        assert_eq!(venue[symbol].vol, 42.0);
    }

    #[test]
    fn rest_book_ticker_uses_exchange_time_and_preserves_volume() {
        let symbol = "RESTBOOKUSDT";
        let ticker: BinanceBookTicker = serde_json::from_value(serde_json::json!({
            "symbol": symbol,
            "bidPrice": "100.0",
            "bidQty": "2.0",
            "askPrice": "101.0",
            "askQty": "3.0",
            "time": 1_000_000, "lastUpdateId": 10
        }))
        .unwrap();
        let mut venue = std::collections::HashMap::from([(
            symbol.to_string(),
            TickerData {
                vol: 42.0,
                volume_updated_ms: 123_456,
                ..Default::default()
            },
        )]);
        assert!(apply_book_ticker(&mut venue, ticker, 1_000_100, None));
        assert_eq!(venue[symbol].vol, 42.0);
        assert_eq!(venue[symbol].volume_updated_ms, 123_456);
        assert_eq!(venue[symbol].bid_size, 200.0);
        assert_eq!(venue[symbol].ask_size, 303.0);
        assert_eq!(venue[symbol].last_updated, 1_000);
    }

    #[test]
    fn older_websocket_ticker_cannot_replace_newer_rest_snapshot() {
        let symbol = "ORDERINGUSDT";
        let mut venue = std::collections::HashMap::from([(
            symbol.to_string(),
            TickerData {
                bid: 100.0,
                ask: 101.0,
                last_updated: 1_002,
                ..Default::default()
            },
        )]);
        let delayed = BinanceBookTicker {
            market_type: None,
            event_ms: Some(1_001_900),
            transaction_ms: Some(1_001_890),
            rest_ms: None,
            update_id: 1_001_900,
            symbol: symbol.into(),
            bid: "90".into(),
            ask: "91".into(),
            bid_quantity: "1".into(),
            ask_quantity: "1".into(),
        };
        assert!(!apply_book_ticker(&mut venue, delayed, 1_002_100, None));
        assert_eq!(venue[symbol].bid, 100.0);
        assert_eq!(venue[symbol].last_updated, 1_002);
    }

    #[test]
    fn older_ticker_in_the_same_second_cannot_replace_newer_quote() {
        let symbol = "SAMESECONDUSDT";
        let mut venue = std::collections::HashMap::new();
        let newer = BinanceBookTicker {
            market_type: None,
            event_ms: None,
            transaction_ms: None,
            rest_ms: Some(1_000_900),
            update_id: 1_000_900,
            symbol: symbol.into(),
            bid: "100".into(),
            ask: "101".into(),
            bid_quantity: "1".into(),
            ask_quantity: "1".into(),
        };
        assert!(apply_book_ticker(&mut venue, newer, 1_001_000, None));

        let older = BinanceBookTicker {
            market_type: None,
            event_ms: None,
            transaction_ms: None,
            rest_ms: Some(1_000_100),
            update_id: 1_000_901,
            symbol: symbol.into(),
            bid: "90".into(),
            ask: "91".into(),
            bid_quantity: "1".into(),
            ask_quantity: "1".into(),
        };
        assert!(!apply_book_ticker(&mut venue, older, 1_001_050, None));
        assert_eq!(venue[symbol].bid, 100.0);
        assert_eq!(ticker_source_ms(symbol), Some(1_000_900));
    }

    #[test]
    fn discovery_ticker_cannot_overwrite_owned_execution_depth() {
        let books = L2OrderbookMap::default();
        books.insert(
            "binance:HUSDT".into(),
            L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                binance_update_id: 0,
                binance_transaction_ms: 0,
                bids: vec![(0.0614, 1_000.0)],
                asks: vec![(0.0615, 1_000.0)],
                updated_ms: 1_000_000,
                received_ms: 1_000_000,
            },
        );
        let mut venue = std::collections::HashMap::from([(
            "HUSDT".to_string(),
            TickerData {
                bid: 0.0614,
                ask: 0.0615,
                last_updated: 1_000,
                ..Default::default()
            },
        )]);
        let ticker = BinanceBookTicker {
            market_type: None,
            event_ms: None,
            transaction_ms: None,
            rest_ms: Some(1_000_100),
            update_id: 1_000_100,
            symbol: "HUSDT".into(),
            bid: "0.06199".into(),
            ask: "0.06200".into(),
            bid_quantity: "1000".into(),
            ask_quantity: "1000".into(),
        };
        assert!(!apply_book_ticker(
            &mut venue,
            ticker,
            1_000_200,
            Some(&books),
        ));
        assert_eq!(venue["HUSDT"].bid, 0.0614);
        assert_eq!(venue["HUSDT"].ask, 0.0615);
    }

    #[test]
    fn stale_depth_cache_does_not_disable_discovery_or_become_fresh() {
        let symbol = "STALECACHEUSDT";
        let books = L2OrderbookMap::default();
        books.insert(
            format!("binance:{symbol}"),
            L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                binance_update_id: 0,
                binance_transaction_ms: 0,
                bids: vec![(100.0, 1.0)],
                asks: vec![(101.0, 1.0)],
                updated_ms: 1_000_000,
                received_ms: 1_000_000,
            },
        );
        let mut venue = std::collections::HashMap::new();
        let ticker = BinanceBookTicker {
            market_type: None,
            event_ms: None,
            transaction_ms: None,
            rest_ms: Some(1_001_000),
            update_id: 1_001_000,
            symbol: symbol.into(),
            bid: "102".into(),
            ask: "103".into(),
            bid_quantity: "1".into(),
            ask_quantity: "1".into(),
        };
        assert!(apply_book_ticker(
            &mut venue,
            ticker,
            1_001_100,
            Some(&books)
        ));
        assert_eq!(venue[symbol].bid, 102.0);
        assert_eq!(
            books.get(&format!("binance:{symbol}")).unwrap().updated_ms,
            1_000_000
        );
        assert_eq!(ticker_source_ms(symbol), Some(1_001_000));
    }

    #[test]
    fn delayed_depth_after_discovery_recovery_cannot_relabel_an_older_price() {
        let symbol = "HANDOFFUSDT";
        let now = crate::engine::utils::now_ms();
        let prices = PriceMap::default();
        prices.insert(
            "binance".into(),
            std::collections::HashMap::from([(
                symbol.into(),
                TickerData {
                    bid: 102.0,
                    ask: 103.0,
                    ..Default::default()
                },
            )]),
        );
        record_ticker_source_ms(symbol, now - 100);
        let books = L2OrderbookMap::default();
        let signal = UpdateSignal::default();
        let delayed = serde_json::json!({"s":symbol,"E":now-200,"T":now-200,"u":4,
            "b":[["100","1"]],"a":[["101","1"]]});
        assert!(matches!(
            apply_depth_update(&delayed, &books, &prices, &signal),
            DepthUpdate::Accepted(_)
        ));
        assert_eq!(prices.get("binance").unwrap()[symbol].bid, 102.0);
        assert_eq!(ticker_source_ms(symbol), Some(now - 100));
        assert_eq!(
            books.get(&format!("binance:{symbol}")).unwrap().updated_ms,
            now - 200
        );
        let newer = serde_json::json!({"s":symbol,"E":now-50,"T":now-50,"u":5,
            "b":[["104","1"]],"a":[["105","1"]]});
        assert!(matches!(
            apply_depth_update(&newer, &books, &prices, &signal),
            DepthUpdate::Accepted(_)
        ));
        assert_eq!(prices.get("binance").unwrap()[symbol].bid, 104.0);
        assert_eq!(ticker_source_ms(symbol), Some(now - 50));
    }
}
