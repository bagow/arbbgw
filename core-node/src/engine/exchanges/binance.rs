use async_trait::async_trait;
use dashmap::DashSet;
use reqwest::Client;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use super::traits::{ExchangeConnector, PositionInfo};

// ── LEVERAGE & MARGIN TYPE CACHE ───────────────────────────────────────────
// Prevents re-setting leverage/margin on every tick (was ~100 WS reqs per 100ms!).
// Key = "SYMBOL:LEV" e.g. "BEATUSDT:10".
// Once set successfully, never retry until process restart.
static LEVERAGE_CACHE: OnceLock<DashSet<String>> = OnceLock::new();
fn leverage_cache() -> &'static DashSet<String> {
    LEVERAGE_CACHE.get_or_init(|| DashSet::new())
}

static MARGIN_TYPE_CACHE: OnceLock<DashSet<String>> = OnceLock::new();
fn margin_type_cache() -> &'static DashSet<String> {
    MARGIN_TYPE_CACHE.get_or_init(|| DashSet::new())
}

use crate::engine::real::{binance_sign, now_ms, ExchangeKeys};

pub struct BinanceConnector;

// ── IP BAN + WEIGHT TRACKING ────────────────────────────────────────────────
// Single source of truth for ALL Binance REST rate limiting.
// Used by: engine connector, collector, ema_warmup, prewarm.
//
// Binance Futures limits:
//   - 2400 weight per minute (per IP)
//   - 429 = rate limit hit → must stop immediately
//   - 418 = IP auto-ban (after ignoring 429) → 2 min to 3 DAYS
//   - ANY request during ban EXTENDS the ban!

static BINANCE_BANNED_UNTIL_MS: AtomicI64 = AtomicI64::new(0);
static LAST_BAN_LOG_MS: AtomicI64 = AtomicI64::new(0);
static BAN_COUNT: AtomicU32 = AtomicU32::new(0);
static USED_WEIGHT_1M: AtomicU32 = AtomicU32::new(0);
static WEIGHT_WINDOW_RESET_MS: AtomicI64 = AtomicI64::new(0);

const WEIGHT_LIMIT: u32 = 2400;
const WEIGHT_HARD_STOP: u32 = 2200; // Block new requests above this

/// PUBLIC: Check ban + weight before ANY Binance REST request.
/// Call from collector, ema_warmup, or any code that hits fapi.binance.com.
pub fn check_before_binance_rest() -> Result<(), String> {
    let now = now_ms() as i64;

    // 1. Check IP ban
    let banned_until = BINANCE_BANNED_UNTIL_MS.load(Ordering::Relaxed);
    if banned_until > 0 && now < banned_until {
        let remaining_s = (banned_until - now) / 1000;
        let last_log = LAST_BAN_LOG_MS.load(Ordering::Relaxed);
        if now - last_log > 60_000 {
            LAST_BAN_LOG_MS.store(now, Ordering::Relaxed);
            tracing::warn!(
                "[binance] 🚫 IP banned for {}s more. ALL REST requests blocked.",
                remaining_s
            );
        }
        return Err(format!("Binance IP banned for {}s more", remaining_s));
    }
    // Ban expired? Clear.
    if banned_until > 0 && now >= banned_until {
        BINANCE_BANNED_UNTIL_MS.store(0, Ordering::Relaxed);
        BAN_COUNT.store(0, Ordering::Relaxed);
        tracing::info!("[binance] ✅ IP ban expired. Resuming normal operations.");
    }

    // 2. Check weight — reset window if expired
    let reset_at = WEIGHT_WINDOW_RESET_MS.load(Ordering::Relaxed);
    if now > reset_at {
        USED_WEIGHT_1M.store(0, Ordering::Relaxed);
        WEIGHT_WINDOW_RESET_MS.store(now + 60_000, Ordering::Relaxed);
    }

    // 3. Block if weight too high
    let used = USED_WEIGHT_1M.load(Ordering::Relaxed);
    if used >= WEIGHT_HARD_STOP {
        let wait_s = (reset_at - now).max(0) / 1000;
        tracing::warn!(
            "[binance] ⚠️ Weight {}/{} near limit! Blocking. Reset in {}s.",
            used,
            WEIGHT_LIMIT,
            wait_s
        );
        return Err(format!("Binance weight {}/{} too high", used, WEIGHT_LIMIT));
    }

    Ok(())
}

/// Check a rejected close without issuing requests, resetting counters or
/// repeatedly logging the rate limit during the supervisor's 10 ms polls.
pub(crate) fn orders_locally_blocked() -> bool {
    is_binance_banned()
        || ((now_ms() as i64) <= WEIGHT_WINDOW_RESET_MS.load(Ordering::Relaxed)
            && USED_WEIGHT_1M.load(Ordering::Relaxed) >= WEIGHT_HARD_STOP)
}

/// PUBLIC: Is Binance currently banned? (no-request check)
pub fn is_binance_banned() -> bool {
    let until = BINANCE_BANNED_UNTIL_MS.load(Ordering::Relaxed);
    until > 0 && (now_ms() as i64) < until
}

/// PUBLIC: Remaining ban time in seconds (0 if not banned).
pub fn binance_ban_remaining_secs() -> i64 {
    let until = BINANCE_BANNED_UNTIL_MS.load(Ordering::Relaxed);
    if until <= 0 {
        return 0;
    }
    ((until - now_ms() as i64) / 1000).max(0)
}

/// PUBLIC: How much weight remains in the current window.
pub fn binance_remaining_weight() -> u32 {
    let now = now_ms() as i64;
    let reset_at = WEIGHT_WINDOW_RESET_MS.load(Ordering::Relaxed);
    if now > reset_at {
        return WEIGHT_LIMIT;
    }
    WEIGHT_LIMIT.saturating_sub(USED_WEIGHT_1M.load(Ordering::Relaxed))
}

/// PUBLIC: Set a ban directly (e.g. from Binance error "banned until TIMESTAMP").
pub fn set_binance_ban(until_ms: i64) {
    BINANCE_BANNED_UNTIL_MS.fetch_max(until_ms, Ordering::Relaxed);
    BAN_COUNT.fetch_add(1, Ordering::Relaxed);
}

/// PUBLIC: Record response from Binance REST. Tracks weight + detects bans.
pub fn record_binance_response(status: u16, headers: &reqwest::header::HeaderMap) {
    let now = now_ms() as i64;

    // Parse X-MBX-USED-WEIGHT-1M
    if let Some(w) = headers.get("X-MBX-USED-WEIGHT-1M") {
        if let Ok(weight) = w.to_str().unwrap_or("").parse::<u32>() {
            let old = USED_WEIGHT_1M.swap(weight, Ordering::Relaxed);
            let reset_at = WEIGHT_WINDOW_RESET_MS.load(Ordering::Relaxed);
            if now > reset_at || weight < old {
                WEIGHT_WINDOW_RESET_MS.store(now + 60_000, Ordering::Relaxed);
            }
            if weight > 1800 {
                tracing::warn!("[binance] ⚠️ HIGH WEIGHT: {}/{}", weight, WEIGHT_LIMIT);
            }
        }
    }

    // 429: rate limit
    if status == 429 {
        let ban_count = BAN_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
        let base_s: i64 = match ban_count {
            1 => 120,
            2 => 300,
            3 => 600,
            _ => 1800,
        };
        let retry_s = headers
            .get("Retry-After")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let cooldown = retry_s.max(base_s);
        let ban_until = now.saturating_add(cooldown.saturating_mul(1000)).saturating_add(10_000);
        BINANCE_BANNED_UNTIL_MS.fetch_max(ban_until, Ordering::Relaxed);
        tracing::error!(
            "[binance] 🔴 RATE LIMIT (429)! Ban #{} — backoff {}s.",
            ban_count,
            cooldown
        );
    }

    // 418: IP auto-ban
    if status == 418 {
        let ban_count = BAN_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
        let base_s: i64 = match ban_count {
            1 => 600,
            2 => 1800,
            3 => 7200,
            _ => 21600,
        };
        let retry_s = headers
            .get("Retry-After")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let cooldown = retry_s.max(base_s);
        let ban_until = now.saturating_add(cooldown.saturating_mul(1000)).saturating_add(30_000);
        BINANCE_BANNED_UNTIL_MS.fetch_max(ban_until, Ordering::Relaxed);
        tracing::error!(
            "[binance] 💀 IP BANNED (418)! Ban #{} — NO requests for {}s! \
             Every request EXTENDS the ban!",
            ban_count,
            cooldown
        );
    }
}

fn parse_public_depth_snapshot(body: &Value, received_ms: i64) -> Result<crate::state::L2Snapshot, String> {
    fn levels(body: &Value, key: &str) -> Result<Vec<(f64, f64)>, String> {
        body[key]
            .as_array()
            .ok_or_else(|| format!("Binance depth response missing {key}"))?
            .iter()
            .map(|level| {
                let values = level
                    .as_array()
                    .ok_or_else(|| format!("Invalid Binance depth {key} level"))?;
                let price = values.first().and_then(Value::as_str)
                    .and_then(|value| value.parse::<f64>().ok())
                    .ok_or_else(|| format!("Invalid Binance depth {key} price"))?;
                let quantity = values.get(1).and_then(Value::as_str)
                    .and_then(|value| value.parse::<f64>().ok())
                    .ok_or_else(|| format!("Invalid Binance depth {key} quantity"))?;
                if !price.is_finite() || !quantity.is_finite() || price <= 0.0 || quantity <= 0.0 {
                    return Err(format!("Non-positive Binance depth {key} level"));
                }
                Ok((price, quantity))
            })
            .collect()
    }

    let bids = levels(body, "bids")?;
    let asks = levels(body, "asks")?;
    if bids.is_empty()
        || asks.is_empty()
        || bids[0].0 >= asks[0].0
        // Each price aggregates its full size. Repeated levels inflate the reserve.
        || bids.windows(2).any(|levels| levels[0].0 <= levels[1].0)
        || asks.windows(2).any(|levels| levels[0].0 >= levels[1].0)
    {
        return Err("Invalid or unsorted Binance depth response".into());
    }
    let binance_update_id = body["lastUpdateId"]
        .as_i64()
        .filter(|id| *id > 0)
        .ok_or("Binance depth response missing valid lastUpdateId")?;
    let exchange_ms = body["E"]
        .as_i64()
        .filter(|ms| *ms > 0)
        .ok_or("Binance depth response missing exchange timestamp")?;
    let binance_transaction_ms = body["T"]
        .as_i64()
        .filter(|ms| *ms > 0)
        .ok_or("Binance depth response missing valid transaction timestamp T")?;
    // A fresh response E can carry an old transaction T. Preserve the age
    // error format used by the recovery diagnostics for both clocks.
    for timestamp in [exchange_ms, binance_transaction_ms] {
        let age_ms = received_ms.saturating_sub(timestamp);
        if !(0..=750).contains(&age_ms) {
            return Err(format!("Stale Binance depth snapshot: {age_ms}ms"));
        }
    }
    Ok(crate::state::L2Snapshot {
        bids, asks, updated_ms: exchange_ms, received_ms,
        binance_update_id, binance_transaction_ms,
        kucoin_pro: false, kucoin_pro_sequence: 0,
    })
}

fn parse_public_depth_ws_response(
    body: &Value,
    received_ms: i64,
) -> Result<crate::state::L2Snapshot, String> {
    if body["status"].as_i64() != Some(200) || !body["error"].is_null() {
        return Err(format!(
            "Binance public WS depth returned status {:?}: {}",
            body["status"].as_i64(),
            body.get("error").unwrap_or(&Value::Null)
        ));
    }
    // USD-M may place the version in result and the levels at the top
    // level. Never combine conflicting copies of a field into one book.
    let Some(result) = body.get("result") else {
        return parse_public_depth_snapshot(body, received_ms);
    };
    let result = result
        .as_object()
        .ok_or("Invalid Binance public WS depth result")?;
    let mut normalized = json!({});
    for key in ["lastUpdateId", "E", "T", "bids", "asks"] {
        let value = match (result.get(key), body.get(key)) {
            (Some(nested), Some(top)) if nested != top => {
                return Err(format!("Conflicting Binance public WS depth {key}"));
            }
            (Some(value), _) | (_, Some(value)) => value,
            (None, None) => return Err(format!("Binance public WS depth missing {key}")),
        };
        normalized[key] = value.clone();
    }
    parse_public_depth_snapshot(&normalized, received_ms)
}

/// Fetch a just-in-time public top-5 snapshot for the final IOC preflight.
/// This remains fail-closed and uses the same 750 ms exchange timestamp budget as WS depth.
pub async fn fetch_public_depth_snapshot(http: &Client, pair: &str) -> Result<crate::state::L2Snapshot, String> {
    check_before_binance_rest()?;
    let symbol = crate::engine::utils::normalize_symbol(pair);
    let response = http
        .get("https://fapi.binance.com/fapi/v1/depth")
        .query(&[("symbol", symbol.as_str()), ("limit", "5")])
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .map_err(|error| format!("Binance public depth request failed: {error}"))?;
    let status = response.status();
    // Record weight and bans before waiting for a body that may hang,
    // fail decoding or be cancelled. Do not record these headers twice.
    record_binance_response(status.as_u16(), response.headers());
    check_public_depth_body(status, response.json::<Value>().await)
}

fn check_public_depth_body(
    status: reqwest::StatusCode,
    body: Result<Value, impl std::fmt::Display>,
) -> Result<crate::state::L2Snapshot, String> {
    check_rate_limit_body(status, body.as_ref().ok())?;
    if !status.is_success() {
        return Err(format!("Binance public depth returned HTTP {}", status.as_u16()));
    }
    let body = body.map_err(|error| format!("Invalid Binance public depth response: {error}"))?;
    parse_public_depth_snapshot(&body, now_ms() as i64)
}

/// Fetch the same bounded top-5 snapshot through Binance's independent
/// request/response WebSocket API. The public `depth` method needs no API key.
pub async fn fetch_public_depth_snapshot_ws(
    pair: &str,
) -> Result<crate::state::L2Snapshot, String> {
    use crate::engine::exchanges::ws_trader::send_ws_request;

    // The preceding REST attempt can itself install a ban or consume the
    // remaining weight, even when its snapshot is stale or undecodable.
    request_public_depth_ws(pair, check_before_binance_rest(), |req| {
        send_ws_request(req, None)
    })
    .await
}

async fn request_public_depth_ws<F>(
    pair: &str,
    allowed: Result<(), String>,
    send: impl FnOnce(Value) -> F,
) -> Result<crate::state::L2Snapshot, String>
where
    F: std::future::Future<Output = Result<Value, super::ws_queue::Failure>>,
{
    allowed.map_err(|reason| format!("WS depth fallback skipped: {reason}"))?;
    let response = send(json!({
        "id": uuid::Uuid::new_v4().to_string(),
        "method": "depth",
        "params": {
            "symbol": crate::engine::utils::normalize_symbol(pair),
            "limit": 5,
        }
    }))
    .await
    .map_err(|error| format!("Binance public WS depth request failed: {error}"))?;
    parse_public_depth_ws_response(&response, now_ms() as i64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicDepthTransport {
    WebSocket,
    RestFallback,
}

/// Keep both failures separate for monitoring. A late REST response and
/// an unavailable request socket require different remedies.
#[derive(Debug)]
pub struct PublicDepthFailure {
    pub rest: String,
    pub websocket: String,
}

impl std::fmt::Display for PublicDepthFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Binance depth REST recovery failed ({}), WS fallback unavailable ({})",
            self.rest, self.websocket
        )
    }
}

/// Recover a stale streaming book through the independently routed REST depth
/// endpoint first. On this VPS REST remains fresh while both market WS and the
/// request/response WS lane queue old snapshots. The WS request is retained as
/// a fallback for REST failures. Both paths use the same strict parser and
/// <=750 ms exchange-time budget. Both check the shared IP rate guard.
pub async fn fetch_public_depth_snapshot_resilient(
    http: &Client,
    pair: &str,
) -> Result<(crate::state::L2Snapshot, PublicDepthTransport), PublicDepthFailure> {
    match fetch_public_depth_snapshot(http, pair).await {
        Ok(book) => Ok((book, PublicDepthTransport::RestFallback)),
        Err(rest_error) => fetch_public_depth_snapshot_ws(pair)
            .await
            .map(|book| (book, PublicDepthTransport::WebSocket))
            .map_err(|websocket| PublicDepthFailure { rest: rest_error, websocket }),
    }
}

// ── Private helpers (used internally by connector methods) ───────────────────

fn check_ip_ban() -> Result<(), String> {
    check_before_binance_rest()
}

fn detect_ban_from_response(body: &Value) {
    let code = body["code"].as_i64().unwrap_or(0);
    let msg = body["msg"].as_str().unwrap_or("");
    if code == -1003 || code == -1015 {
        if let Some(pos) = msg.find("banned until ") {
            let after = &msg[pos + 13..];
            let ts_str: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(ban_ts) = ts_str.parse::<i64>() {
                set_binance_ban(ban_ts);
                crate::engine::risk_manager::ban_exchange("binance", ban_ts);
            }
        } else {
            let cooldown = now_ms() as i64 + 300_000;
            set_binance_ban(cooldown);
        }
    }
}

// Signed read failures must not expose the request URL or the account payload.
// Apply weight and Retry-After even if receiving the body stalls or is cancelled.
async fn private_read_json(response: reqwest::Response, operation: &str) -> Result<Value, String> {
    let status = response.status();
    record_binance_response(status.as_u16(), response.headers());
    check_private_read_body(operation, status, response.json::<Value>().await)
}

fn check_private_read_body<E>(
    operation: &str,
    status: reqwest::StatusCode,
    body: Result<Value, E>,
) -> Result<Value, String> {
    check_rate_limit_body(status, body.as_ref().ok())?;
    if !status.is_success() || body.as_ref().is_ok_and(|v| v.get("code").is_some()) {
        let code = body.as_ref().ok().and_then(|v| v["code"].as_i64());
        let detail = code.map(|n| format!(" code={n}")).unwrap_or_default();
        return Err(format!("Binance {operation} HTTP {}{detail}", status.as_u16()));
    }
    body.map_err(|_| format!("Binance {operation} invalid JSON"))
}

fn check_rate_limit_body(status: reqwest::StatusCode, body: Option<&Value>) -> Result<(), String> {
    if let Some(b) = body {
        detect_ban_from_response(b);
    }
    if status.as_u16() == 429 {
        return Err("Binance 429 rate limit hit".into());
    }
    if status.as_u16() == 418 {
        return Err("Binance 418 IP banned".into());
    }
    Ok(())
}

async fn execute_binance_order(
    _http: &Client,
    keys: &ExchangeKeys,
    params: &serde_json::Map<String, Value>,
    entry_since: Option<std::time::Instant>,
) -> Result<Value, String> {
    if let Err(error) = check_ip_ban() {
        tracing::warn!("[binance_ws] local order rejection before write: {error}");
        return Ok(json!({"managed_rejection":true}));
    }
    use crate::engine::exchanges::ws_trader::send_ws_request;

    // 1. Build signature for WS (must include apiKey)
    let mut ws_params = params.clone();
    ws_params.insert("apiKey".to_string(), serde_json::json!(keys.binance_key));

    let mut ws_sorted_keys: Vec<&String> = ws_params.keys().collect();
    ws_sorted_keys.sort();
    let ws_qs: String = ws_sorted_keys
        .iter()
        .map(|k| {
            let v = &ws_params[k.as_str()];
            let vs = match v {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => v.to_string(),
            };
            format!("{}={}", k, vs)
        })
        .collect::<Vec<_>>()
        .join("&");

    let ws_sig = binance_sign(&keys.binance_secret, &ws_qs);
    ws_params.insert("signature".to_string(), serde_json::json!(ws_sig));

    let req_id = uuid::Uuid::new_v4().to_string();
    let ws_req = serde_json::json!({
        "id": req_id,
        "method": "order.place",
        "params": ws_params
    });

    match send_ws_request(ws_req, entry_since).await {
        Ok(v_ws) => {
            if let Some(status) = v_ws.get("status") {
                if status.as_i64() == Some(200) {
                    if let Some(res) = v_ws.get("result") {
                        return Ok(res.clone());
                    }
                }
            }
            if let Some(err) = v_ws.get("error") {
                detect_ban_from_response(err);
                if matches!(
                    err["code"].as_i64(),
                    Some(
                        -1021
                            | -1022
                            | -1100
                            | -1102
                            | -1111
                            | -1121
                            | -2010
                            | -2019
                            | -2022
                            | -4003
                            | -4004
                            | -4005
                            | -4014
                            | -4023
                            | -4164
                    )
                ) {
                    return Ok(json!({"managed_rejection":true}));
                }
                tracing::error!("[binance_ws] order error: {}", err);
                return Err(format!(
                    "Binance WS API Error: {}",
                    err["msg"].as_str().unwrap_or("?")
                ));
            }
            Ok(v_ws.get("result").cloned().unwrap_or(v_ws))
        }
        Err(super::ws_queue::Failure::NotSent(reason)) => {
            tracing::warn!("[binance_ws] local order rejection before write: {reason}");
            Ok(json!({"managed_rejection":true}))
        }
        Err(e) => Err(format!("Binance submit: {e}")),
    }
}

fn format_binance_qty(phys_amount: f64, step_size: f64) -> String {
    let step = step_size.max(1e-12);
    let precision = if step < 1.0 {
        let s = format!("{:.8}", step);
        let decimals = s
            .trim_end_matches('0')
            .split('.')
            .nth(1)
            .unwrap_or("")
            .len();
        decimals.min(8)
    } else {
        0
    };
    let rounded = (phys_amount / step).round() * step;
    let mut formatted = format!("{:.*}", precision, rounded);
    if formatted.ends_with('.') {
        formatted.pop();
    }
    formatted
}

fn format_binance_price(price: f64, tick_size: f64) -> String {
    let tick = tick_size.max(1e-12);
    let precision = if tick < 1.0 {
        let s = format!("{:.8}", tick);
        let decimals = s
            .trim_end_matches('0')
            .split('.')
            .nth(1)
            .unwrap_or("")
            .len();
        decimals.min(8)
    } else {
        0
    };
    let rounded = (price / tick).round() * tick;
    let mut formatted = format!("{:.*}", precision, rounded);
    if formatted.ends_with('.') {
        formatted.pop();
    }
    formatted
}

#[async_trait]
impl ExchangeConnector for BinanceConnector {
    async fn symbol_has_no_open_orders(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
    ) -> Result<bool, String> {
        let qs = format!("symbol={pair}&timestamp={}", now_ms());
        let v = managed_binance_get(http, keys, "/fapi/v1/openOrders", &qs).await?;
        Ok(v.as_array()
            .ok_or("Invalid Binance open orders")?
            .is_empty())
    }

    async fn funding_events(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        from: i64,
        to: i64,
    ) -> Result<Vec<crate::engine::orders::FundingEvent>, String> {
        use crate::engine::orders::{identity, number, FundingEvent};
        let mut out = Vec::new();
        for page in 1..=100 {
            let q=format!("symbol={pair}&incomeType=FUNDING_FEE&startTime={from}&endTime={to}&limit=1000&page={page}&timestamp={}",now_ms());
            let v = managed_binance_get(http, keys, "/fapi/v1/income", &q).await?;
            let rows = v.as_array().ok_or("Invalid Binance funding ledger")?;
            for r in rows {
                if r["symbol"].as_str() != Some(pair)
                    || r["incomeType"].as_str() != Some("FUNDING_FEE")
                    || r["asset"].as_str() != Some("USDT")
                {
                    return Err("Binance funding attribution mismatch".into());
                }
                let time_ms = number(r, "time")? as i64;
                if time_ms < from || time_ms > to {
                    return Err("Binance funding outside requested range".into());
                }
                out.push(FundingEvent {
                    id: identity(r, "tranId").ok_or("Missing funding identity")?,
                    time_ms,
                    cost: -number(r, "income")?,
                });
            }
            if rows.len() < 1000 {
                return Ok(out);
            }
        }
        Err("Binance funding pagination incomplete".into())
    }
    fn supports_managed_orders(&self) -> bool {
        true
    }
    async fn submit_managed(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        entry_since: Option<std::time::Instant>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        r.validate()?;
        let mut p=json!({"symbol":r.pair,"side":if r.is_buy{"BUY"}else{"SELL"},"quantity":format_binance_qty(r.quantity,r.multiplier),"newClientOrderId":r.client_id,"timestamp":now_ms(),"newOrderRespType":"RESULT","type":if r.limit_price>0.0{"LIMIT"}else{"MARKET"}}).as_object().unwrap().clone();
        if r.reduce_only {
            p.insert("reduceOnly".into(), json!("true"));
        }
        if r.limit_price > 0.0 {
            p.insert(
                "price".into(),
                json!(format_binance_price(
                    crate::engine::orders::bounded_price(r.limit_price, r.tick_size, r.is_buy),
                    r.tick_size
                )),
            );
            p.insert("timeInForce".into(), json!("IOC"));
        }
        let v = execute_binance_order(http, keys, &p, entry_since).await?;
        if v["managed_rejection"].as_bool() == Some(true) {
            return Ok(crate::engine::orders::OrderObservation::rejected());
        }
        parse_managed_binance(&v, r, BinanceReply::Placement)
    }
    async fn query_managed(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        oid: Option<&str>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        let selector = match oid {
            Some(id) => format!("orderId={}", id),
            None => format!("origClientOrderId={}", r.client_id),
        };
        let qs = format!("symbol={}&{}&timestamp={}", r.pair, selector, now_ms());
        let v = managed_binance_get(http, keys, "/fapi/v1/order", &qs).await?;
        // Let the supervisor act on the fill immediately. Positive fills keep
        // fee=None so risk valuation reserves the taker fee until settlement.
        parse_managed_binance(&v, r, BinanceReply::Lookup)
    }
    async fn reconcile_managed(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        oid: Option<&str>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        let mut o = self.query_managed(http, keys, r, oid).await?;
        if o.filled_quantity > 0.0 && o.fee.is_none() {
            let id = o
                .order_id
                .as_deref()
                .filter(|id| !id.is_empty())
                .ok_or("Binance filled order has no exchange id")?;
            if oid.is_some_and(|expected| expected != id) {
                return Err("Binance order identity changed during settlement".into());
            }
            let qs = format!(
                "symbol={}&orderId={}&limit=1000&timestamp={}",
                r.pair, id, now_ms()
            );
            let fills = managed_binance_get(http, keys, "/fapi/v1/userTrades", &qs).await?;
            o.fee = Some(parse_binance_fill_fee(&fills, &r.pair, id, o.filled_quantity)?);
        }
        Ok(o)
    }
    async fn fetch_balances(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<(f64, f64), String> {
        // The VPS route to Binance's request/response WebSocket is unstable:
        // account queries regularly consume the full 2.5s WS timeout before a
        // fast REST fallback succeeds.  An arbitrage edge cannot survive that
        // delay.  These read-only endpoints have modest request weight and are
        // already protected by the shared ban/weight guard, so query them over
        // REST directly.  The isolated WS order lane remains the execution path.
        check_before_binance_rest()?;
        let timestamp = now_ms();
        let query = format!("timestamp={timestamp}");
        let signature = binance_sign(&keys.binance_secret, &query);
        let response = http
            .get(format!(
                "https://fapi.binance.com/fapi/v2/balance?{query}&signature={signature}"
            ))
            .header("X-MBX-APIKEY", &keys.binance_key)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| "Binance balance transport failure")?;
        let body = private_read_json(response, "balance").await?;
        let result_arr = body
            .as_array()
            .cloned()
            .ok_or("Malformed Binance balance list")?;

        let mut total_balance = 0.0f64;
        let mut available_balance = 0.0f64;

        for item in result_arr {
            let asset = item["asset"].as_str().unwrap_or("");
            if asset == "USDT" {
                total_balance = item["balance"]
                    .as_str()
                    .and_then(|s| s.parse::<f64>().ok())
                    .or_else(|| item["balance"].as_f64())
                    .unwrap_or(0.0);
                available_balance = item["availableBalance"]
                    .as_str()
                    .and_then(|s| s.parse::<f64>().ok())
                    .or_else(|| item["availableBalance"].as_f64())
                    .unwrap_or(0.0);
                break;
            }
        }

        Ok((total_balance, available_balance))
    }

    async fn fetch_taker_fee(&self, http: &Client, keys: &ExchangeKeys, pair: &str) -> Result<f64, String> {
        // USD-M Futures currently documents commission rate as a signed REST
        // endpoint. The former `v1/account.commissionRate` WS method is not part
        // of the API and returns an application error, which used to block every
        // otherwise executable entry before the REST fallback was considered.
        check_before_binance_rest()?;
        let timestamp = now_ms();
        let query = format!("symbol={}&timestamp={}", pair, timestamp);
        let signature = binance_sign(&keys.binance_secret, &query);
        let url = format!(
            "https://fapi.binance.com/fapi/v1/commissionRate?{}&signature={}",
            query, signature
        );
        let response = http
            .get(&url)
            .header("X-MBX-APIKEY", &keys.binance_key)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|_| "Binance fee transport failure")?;
        let body = private_read_json(response, "fee").await?;
        parse_binance_taker_fee(&body)
    }

    async fn ensure_leverage(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        leverage: f64,
    ) -> Result<(), String> {
        check_ip_ban()?;
        let lev = leverage as i64;
        if !leverage.is_finite() || lev < 1 || leverage != lev as f64 {
            return Err("Invalid leverage".into());
        }
        let cache_key = format!("{pair}:{lev}");
        for (path, params) in [
            (
                "/fapi/v1/marginType",
                format!("marginType=CROSSED&symbol={pair}"),
            ),
            ("/fapi/v1/leverage", format!("leverage={lev}&symbol={pair}")),
        ] {
            if (path.ends_with("marginType") && margin_type_cache().contains(pair))
                || (path.ends_with("leverage") && leverage_cache().contains(&cache_key))
            {
                continue;
            }
            let qs = format!("{params}&timestamp={}", now_ms());
            let signature = binance_sign(&keys.binance_secret, &qs);
            let response = http
                .post(format!(
                    "https://fapi.binance.com{path}?{qs}&signature={signature}"
                ))
                .header("X-MBX-APIKEY", &keys.binance_key)
                .timeout(Duration::from_secs(3))
                .send()
                .await
                .map_err(|_| "Binance leverage transport failure")?;
            let status = response.status();
            record_binance_response(status.as_u16(), response.headers());
            let v: Value = response
                .json()
                .await
                .map_err(|_| "Invalid Binance leverage response")?;
            if path.ends_with("marginType") {
                if !status.is_success() && v["code"].as_i64() != Some(-4046) {
                    return Err("Binance cross margin not confirmed".into());
                }
                margin_type_cache().insert(pair.to_string());
            } else {
                if !status.is_success()
                    || v["symbol"].as_str() != Some(pair)
                    || v["leverage"].as_i64() != Some(lev)
                {
                    return Err("Binance leverage not confirmed".into());
                }
                leverage_cache().insert(cache_key.clone());
            }
        }
        Ok(())
    }

    async fn fetch_positions(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<Vec<PositionInfo>, String> {
        check_before_binance_rest()?;
        let timestamp = now_ms();
        let query = format!("timestamp={timestamp}");
        let signature = binance_sign(&keys.binance_secret, &query);
        let response = http
            .get(format!(
                "https://fapi.binance.com/fapi/v2/positionRisk?{query}&signature={signature}"
            ))
            .header("X-MBX-APIKEY", &keys.binance_key)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| "Binance positions transport failure")?;
        let body = private_read_json(response, "positions").await?;
        let result_arr = body
            .as_array()
            .cloned()
            .ok_or("Malformed Binance position list")?;

        let mut positions = Vec::new();
        for p in result_arr {
            let amt = crate::engine::orders::number(&p, "positionAmt")?;
            let symbol = p["symbol"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("Missing Binance position symbol")?;
            if p["positionSide"].as_str() != Some("BOTH") {
                return Err("Managed execution requires one-way position mode".into());
            }
            if amt.abs() < 1e-12 {
                continue;
            }
            positions.push(PositionInfo {
                symbol: symbol.to_string(),
                size: amt,
                entry_price: p["entryPrice"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| p["entryPrice"].as_f64())
                    .unwrap_or(0.0),
                unrealized_pnl: p["unRealizedProfit"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| p["unRealizedProfit"].as_f64())
                    .unwrap_or(0.0),
                realized_pnl: 0.0,
                accumulated_fee: 0.0,
                accumulated_funding: 0.0,
            });
        }
        Ok(positions)
    }

}

pub(crate) fn valid_order_id(id: &str) -> bool {
    id.bytes().all(|c| c.is_ascii_digit()) && id.parse::<u64>().is_ok_and(|n| n > 0)
}

enum BinanceReply {
    Placement,
    Lookup,
}

fn parse_managed_binance(
    v: &Value,
    r: &crate::engine::orders::OrderRequest,
    reply: BinanceReply,
) -> Result<crate::engine::orders::OrderObservation, String> {
    use crate::engine::orders::{identity, number, OrderObservation, OrderState};
    if v["symbol"].as_str() != Some(r.pair.as_str())
        || v["clientOrderId"].as_str() != Some(r.client_id.as_str())
    {
        return Err("Order identity mismatch".into());
    }
    let qty = number(v, "executedQty")?;
    let state = match v["status"].as_str() {
        Some("FILLED") => OrderState::Filled,
        Some("CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH") => OrderState::Cancelled,
        Some("REJECTED") => OrderState::Rejected,
        Some("PARTIALLY_FILLED") => OrderState::PartiallyFilled,
        Some("NEW") => OrderState::Submitted,
        _ => return Err("Unknown Binance order status".into()),
    };
    let order_id = identity(v, "orderId");
    let price = if qty > 0.0 {
        let price = number(v, "avgPrice")
            .ok()
            .filter(|p| *p > 0.0)
            .or_else(|| {
                let average = number(v, "cumQuote").ok()? / qty;
                (average.is_finite() && average > 0.0).then_some(average)
            });
        if price.is_none() {
            // Preserve a placement identity for reconciliation. A lookup
            // without a price must never overwrite a previous partial fill.
            if matches!(reply, BinanceReply::Placement)
                && state == OrderState::Filled
                && (qty - r.quantity).abs() <= r.quantity * 1e-8
            {
                if let Some(id) = order_id.as_deref().filter(|id| valid_order_id(id)) {
                    tracing::warn!(
                        "[binance] Filled order.place response omitted average price for {}; deferring orderId={} reconciliation",
                        r.client_id, id,
                    );
                    return Ok(OrderObservation::pending(order_id));
                }
            }
            return Err("Missing positive Binance execution price".into());
        }
        price
    } else {
        None
    };
    Ok(OrderObservation {
        order_id,
        state,
        filled_quantity: qty,
        average_price: price,
        fee: if qty == 0.0 && state.terminal() {
            Some(0.0)
        } else {
            None
        },
    })
}

fn parse_binance_fill_fee(
    fills: &Value,
    pair: &str,
    order_id: &str,
    expected_quantity: f64,
) -> Result<f64, String> {
    use crate::engine::orders::{identity, number};
    if !expected_quantity.is_finite() || expected_quantity <= 0.0 {
        return Err("Invalid Binance fee reconciliation quantity".into());
    }
    let rows = fills.as_array().ok_or("Invalid Binance fill ledger")?;
    let mut seen = std::collections::HashMap::new();
    let mut quantity = 0.0;
    let mut fee = 0.0;
    for fill in rows {
        if fill["symbol"].as_str() != Some(pair)
            || identity(fill, "orderId").as_deref() != Some(order_id)
        {
            return Err("Binance fill order identity mismatch".into());
        }
        let id = identity(fill, "id")
            .filter(|id| !id.is_empty())
            .ok_or("Binance fill has no trade id")?;
        if fill["commissionAsset"].as_str() != Some("USDT") {
            return Err("Binance fill commission is not in USDT".into());
        }
        let qty = number(fill, "qty")?;
        if qty <= 0.0 {
            return Err("Non-positive Binance fill quantity".into());
        }
        // Commission is a signed cost. A real zero or rebate requires the
        // same complete fill evidence as a positive charge.
        let cost = number(fill, "commission")?;
        if let Some(previous) = seen.insert(id, (qty, cost)) {
            if previous != (qty, cost) {
                return Err("Conflicting Binance fill records".into());
            }
            continue;
        }
        quantity += qty;
        fee += cost;
    }
    // Compare against the actual executed size, including a partial IOC
    // that expired. Truncated or delayed history must remain unverified.
    if seen.is_empty() || (quantity - expected_quantity).abs() > expected_quantity * 1e-8 {
        return Err("Incomplete Binance fill quantity".into());
    }
    if !fee.is_finite() {
        return Err("Nonfinite Binance order commission".into());
    }
    Ok(fee)
}

async fn managed_binance_get(
    http: &Client,
    keys: &ExchangeKeys,
    path: &str,
    qs: &str,
) -> Result<Value, String> {
    check_ip_ban()?;
    let sig = binance_sign(&keys.binance_secret, qs);
    let res = http
        .get(format!(
            "https://fapi.binance.com{}?{}&signature={}",
            path, qs, sig
        ))
        .header("X-MBX-APIKEY", &keys.binance_key)
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .map_err(|_| "Binance query transport failure")?;
    private_read_json(res, "query").await
}

fn parse_binance_taker_fee(value: &Value) -> Result<f64, String> {
    let fee = value["takerCommissionRate"]
        .as_str()
        .and_then(|text| text.parse::<f64>().ok())
        .or_else(|| value["takerCommissionRate"].as_f64())
        .ok_or_else(|| "Binance fee response has no takerCommissionRate".to_string())?;
    if !fee.is_finite() || !(0.0..=0.01).contains(&fee) {
        return Err("Binance returned an invalid taker fee".into());
    }
    Ok(fee)
}

#[cfg(test)]
mod fee_tests {
    use super::*;

    fn managed_request(reduce_only: bool, limit_price: f64) -> crate::engine::orders::OrderRequest {
        crate::engine::orders::OrderRequest {
            client_id: "managed-test".into(),
            pair: "TESTUSDT".into(),
            is_buy: !reduce_only,
            quantity: 3.0,
            limit_price,
            reduce_only,
            multiplier: 1.0,
            tick_size: 0.01,
            leverage: 1.0,
        }
    }

    #[test]
    fn order_lookup_reserves_unverified_fees_for_entry_and_all_exit_types() {
        for (reduce_only, limit_price) in [(false, 10.0), (true, 10.0), (true, 0.0)] {
            let request = managed_request(reduce_only, limit_price);
            let lookup = |status: &str, qty: f64| {
                parse_managed_binance(
                    &json!({
                        "symbol": "TESTUSDT", "clientOrderId": "managed-test",
                        "orderId": 42, "status": status, "executedQty": qty, "avgPrice": "10"
                    }),
                    &request,
                    BinanceReply::Lookup,
                )
                .unwrap()
            };
            for (status, qty) in [("FILLED", 3.0), ("EXPIRED", 2.0), ("PARTIALLY_FILLED", 1.0)] {
                let observation = lookup(status, qty);
                observation.validate(&request).unwrap();
                assert_eq!(observation.fee, None);
                assert!((observation.fee_with_reserve(0.0005) - qty * 0.005).abs() < 1e-12);
            }
            assert_eq!(lookup("NEW", 0.0).fee, None);
            assert_eq!(lookup("EXPIRED", 0.0).fee, Some(0.0));
        }
    }

    fn fill(id: u64, qty: f64, commission: &str) -> Value {
        json!({
            "symbol": "TESTUSDT", "orderId": 42, "id": id, "qty": qty,
            "commissionAsset": "USDT", "commission": commission
        })
    }

    #[test]
    fn settlement_counts_unique_fills_once_and_preserves_signed_fees() {
        let rows = json!([fill(1, 1.0, "0.005"), fill(1, 1.0, "0.005"), fill(2, 2.0, "-0.001")]);
        let fee = parse_binance_fill_fee(&rows, "TESTUSDT", "42", 3.0).unwrap();
        assert!((fee - 0.004).abs() < 1e-12);
        assert!(parse_binance_fill_fee(&rows, "TESTUSDT", "42", 4.0).is_err());
        let free = json!([fill(3, 2.0, "0")]);
        assert_eq!(parse_binance_fill_fee(&free, "TESTUSDT", "42", 2.0), Ok(0.0));
    }

    #[test]
    fn settlement_rejects_incomplete_conflicting_or_unattributed_fees() {
        let parse = |rows: &Value| parse_binance_fill_fee(rows, "TESTUSDT", "42", 2.0);
        assert!(parse(&json!([])).is_err());
        assert!(parse(&json!([fill(1, 1.0, "0.005")])).is_err());
        assert!(parse(&json!([fill(1, 2.0, "0.01"), fill(1, 2.0, "0")])).is_err());
        for (field, invalid) in [
            ("symbol", json!("OTHERUSDT")),
            ("orderId", json!(43)),
            ("id", Value::Null),
            ("qty", json!(0)),
            ("commissionAsset", json!("BNB")),
            ("commission", Value::Null),
            ("commission", json!("NaN")),
        ] {
            let mut row = fill(1, 2.0, "0.01");
            row[field] = invalid;
            assert!(parse(&json!([row])).is_err(), "accepted invalid {field}");
        }
    }

    #[test]
    fn parses_documented_rest_commission_response() {
        assert_eq!(
            parse_binance_taker_fee(&serde_json::json!({
                "symbol": "ONEUSDT",
                "makerCommissionRate": "0.000200",
                "takerCommissionRate": "0.000500"
            }))
            .unwrap(),
            0.0005
        );
    }

    #[test]
    fn rejects_missing_or_out_of_range_commission() {
        assert!(parse_binance_taker_fee(&serde_json::json!({})).is_err());
        assert!(parse_binance_taker_fee(&serde_json::json!({
            "takerCommissionRate": "0.02"
        }))
        .is_err());
    }

    #[test]
    fn filled_ioc_without_average_keeps_identity_for_deferred_reconciliation() {
        use crate::engine::orders::OrderObservation;
        let request = managed_request(false, 10.0);
        let mut response = json!({
            "symbol": "TESTUSDT", "clientOrderId": "managed-test",
            "status": "FILLED",
            "executedQty": "3",
            "orderId": 8413195446_i64
        });
        for quote in [None, Some(json!("0")), Some(json!(-1)), Some(json!("NaN"))] {
            if let Some(quote) = quote {
                response["avgPrice"] = json!("0");
                response["cumQuote"] = quote;
            }
            let pending =
                parse_managed_binance(&response, &request, BinanceReply::Placement).unwrap();
            assert_eq!(
                pending,
                OrderObservation::pending(Some("8413195446".into()))
            );
            assert!(parse_managed_binance(&response, &request, BinanceReply::Lookup).is_err());
        }
        response["status"] = json!("PARTIALLY_FILLED");
        assert!(parse_managed_binance(&response, &request, BinanceReply::Placement).is_err());
        response["status"] = json!("FILLED");
        for bad_id in [Value::Null, json!("0"), json!(""), json!("bad")] {
            response["orderId"] = bad_id;
            assert!(parse_managed_binance(&response, &request, BinanceReply::Placement).is_err());
        }
        response["orderId"] = json!(42);
        response["executedQty"] = json!("30");
        assert!(parse_managed_binance(&response, &request, BinanceReply::Placement).is_err());
        response["executedQty"] = json!("3");
        response["clientOrderId"] = json!("other");
        assert!(parse_managed_binance(&response, &request, BinanceReply::Placement).is_err());
    }

    #[test]
    fn placement_and_lookup_use_positive_average_or_quote_per_unit() {
        let request = managed_request(false, 10.0);
        for (average, quote, expected) in [("0", "27", 9.0), ("9.5", "0", 9.5)] {
            let response = json!({
                "symbol": "TESTUSDT", "clientOrderId": "managed-test", "orderId": 42,
                "status": "FILLED", "executedQty": "3", "avgPrice": average, "cumQuote": quote
            });
            for reply in [BinanceReply::Placement, BinanceReply::Lookup] {
                let fill = parse_managed_binance(&response, &request, reply).unwrap();
                fill.validate(&request).unwrap();
                assert_eq!(fill.state, crate::engine::orders::OrderState::Filled);
                assert_eq!(fill.average_price, Some(expected));
                assert_eq!(fill.fee, None);
            }
        }
    }

    #[test]
    fn private_read_preserves_rate_limit_status_and_redacts_failures() {
        for (code, payload, expected) in [
            (418, "<html>", "Binance 418 IP banned"),
            (429, "", "Binance 429 rate limit hit"),
            (200, "<html>", "Binance query invalid JSON"),
            (502, "proxy", "Binance query HTTP 502"),
            (400, r#"{"code":-2013,"msg":"sensitive"}"#, "Binance query HTTP 400 code=-2013"),
            (200, r#"{"code":-2013,"msg":"sensitive"}"#, "Binance query HTTP 200 code=-2013"),
            (401, r#"{"code":"sensitive"}"#, "Binance query HTTP 401"),
        ] {
            let status = reqwest::StatusCode::from_u16(code).unwrap();
            let error = check_private_read_body("query", status, serde_json::from_str(payload)).unwrap_err();
            assert_eq!(error, expected);
        }
        let failure = Err("unavailable at signed request URL");
        assert_eq!(
            check_private_read_body("balance", reqwest::StatusCode::OK, failure).unwrap_err(),
            "Binance balance invalid JSON"
        );
    }

    #[test]
    fn private_read_preserves_successful_account_and_order_payloads() {
        for value in [
            json!([{"asset":"USDT","availableBalance":"0"}]),
            json!({"orderId":42,"status":"FILLED"}),
            json!({"takerCommissionRate":"0.0005"}),
            json!([]),
        ] {
            let result = check_private_read_body(
                "query", reqwest::StatusCode::OK, Ok::<_, ()>(value.clone()),
            ).unwrap();
            assert_eq!(result, value);
        }
    }

    #[test]
    fn depth_body_errors_cannot_mask_rate_limit_status() {
        for (code, payload, expected) in [
            (418, "<html>", "Binance 418 IP banned"),
            (429, "{", "Binance 429 rate limit hit"),
            (200, "", "Invalid Binance public depth response"),
            (502, "<html>", "Binance public depth returned HTTP 502"),
            (400, r#"{"code":-1121}"#, "Binance public depth returned HTTP 400"),
        ] {
            let status = reqwest::StatusCode::from_u16(code).unwrap();
            let error = check_public_depth_body(status, serde_json::from_str(payload)).unwrap_err();
            assert!(error.starts_with(expected), "{error}");
        }
    }

    fn public_depth_fixture() -> Value {
        json!({
            "lastUpdateId": 42,
            "E": 9_500,
            "T": 9_499,
            "bids": [["100.0", "2.0"], ["99.0", "3.0"]],
            "asks": [["101.0", "4.0"], ["102.0", "5.0"]]
        })
    }

    #[test]
    fn parses_fresh_documented_public_depth_response() {
        let snapshot = parse_public_depth_snapshot(&public_depth_fixture(), 10_000).unwrap();
        assert_eq!(snapshot.binance_update_id, 42);
        assert_eq!(snapshot.binance_transaction_ms, 9_499);
        assert_eq!(snapshot.updated_ms, 9_500);
        assert_eq!(snapshot.received_ms, 10_000);
        assert_eq!(snapshot.bids[0], (100.0, 2.0));
        assert_eq!(snapshot.asks[0], (101.0, 4.0));
    }

    #[test]
    fn public_depth_keeps_the_same_version_on_a_later_response() {
        let mut book = public_depth_fixture();
        let first = parse_public_depth_snapshot(&book, 10_000).unwrap();
        book["E"] = json!(10_001);
        let repeated = parse_public_depth_ws_response(
            &json!({"status": 200, "result": book}),
            10_002,
        )
        .unwrap();
        assert!(repeated.updated_ms > first.updated_ms);
        assert_eq!(repeated.binance_update_id, first.binance_update_id);
        assert_eq!(repeated.binance_transaction_ms, first.binance_transaction_ms);
    }

    #[test]
    fn public_depth_requires_positive_integer_version_and_timestamps() {
        for key in ["lastUpdateId", "E", "T"] {
            let mut book = public_depth_fixture();
            book.as_object_mut().unwrap().remove(key);
            let rejected = |book: &Value| {
                assert!(parse_public_depth_snapshot(book, 10_000).is_err(), "{book}");
                let ws = json!({"status": 200, "result": book});
                assert!(parse_public_depth_ws_response(&ws, 10_000).is_err(), "{ws}");
            };
            rejected(&book);
            for value in [Value::Null, json!(0), json!(-1), json!(9_500.5), json!("9500")] {
                book[key] = value;
                rejected(&book);
            }
        }
    }

    #[test]
    fn public_depth_bounds_event_and_transaction_age_independently() {
        for key in ["E", "T"] {
            let mut book = public_depth_fixture();
            for stamp in [9_250, 10_000] {
                book[key] = json!(stamp);
                let ws = json!({"status": 200, "result": book});
                assert!(parse_public_depth_snapshot(&book, 10_000).is_ok());
                assert!(parse_public_depth_ws_response(&ws, 10_000).is_ok());
            }
            for (stamp, age) in [(9_249, 751), (10_001, -1)] {
                book[key] = json!(stamp);
                let ws = json!({"status": 200, "result": book});
                let expected = format!("Stale Binance depth snapshot: {age}ms");
                assert_eq!(parse_public_depth_snapshot(&book, 10_000).unwrap_err(), expected);
                assert_eq!(parse_public_depth_ws_response(&ws, 10_000).unwrap_err(), expected);
            }
        }
    }

    #[test]
    fn public_depth_requires_distinct_prices_on_both_sides() {
        let valid = json!({
            "lastUpdateId": 42, "E": 9_750, "T": 9_749,
            "bids": [["0.9999", "15"], ["0.9998", "15"], ["0.9997", "15"]],
            "asks": [["1.0000", "15"], ["1.0001", "15"], ["1.0002", "15"]]
        });
        let ws = |book: &Value| json!({"status": 200, "result": book});
        assert!(parse_public_depth_snapshot(&valid, 10_000).is_ok());
        assert!(parse_public_depth_ws_response(&ws(&valid), 10_000).is_ok());
        for (side, price) in [("bids", "0.99980"), ("asks", "1.00010")] {
            let mut duplicate = valid.clone();
            duplicate[side][2][0] = json!(price);
            assert!(parse_public_depth_snapshot(&duplicate, 10_000).is_err());
            assert!(parse_public_depth_ws_response(&ws(&duplicate), 10_000).is_err());
        }
    }

    #[test]
    fn public_depth_parser_rejects_stale_crossed_or_unsorted_books() {
        let valid = serde_json::json!({
            "lastUpdateId": 42, "E": 9_000, "T": 8_999,
            "bids": [["100.0", "2.0"], ["99.0", "3.0"]],
            "asks": [["101.0", "4.0"], ["102.0", "5.0"]]
        });
        assert!(parse_public_depth_snapshot(&valid, 10_000).is_err());
        let crossed = serde_json::json!({
            "lastUpdateId": 42, "E": 10_000, "T": 9_999,
            "bids": [["101.0", "2.0"]],
            "asks": [["101.0", "4.0"]]
        });
        assert!(parse_public_depth_snapshot(&crossed, 10_000).is_err());
        let unsorted = serde_json::json!({
            "lastUpdateId": 42, "E": 10_000, "T": 9_999,
            "bids": [["99.0", "2.0"], ["100.0", "3.0"]],
            "asks": [["101.0", "4.0"]]
        });
        assert!(parse_public_depth_snapshot(&unsorted, 10_000).is_err());
        let missing_exchange_time = serde_json::json!({
            "lastUpdateId": 42, "T": 9_999,
            "bids": [["100.0", "2.0"]],
            "asks": [["101.0", "4.0"]]
        });
        assert!(parse_public_depth_snapshot(&missing_exchange_time, 10_000).is_err());
    }

    #[test]
    fn parses_documented_public_ws_depth_response() {
        let snapshot = parse_public_depth_ws_response(
            &serde_json::json!({
                "id": "request-1",
                "status": 200,
                "result": {"lastUpdateId": 42, "E": 9_750, "T": 9_749},
                "bids": [["100.0", "2.0"], ["99.0", "3.0"]],
                "asks": [["101.0", "4.0"], ["102.0", "5.0"]]
            }),
            10_000,
        )
        .unwrap();
        assert_eq!(snapshot.binance_update_id, 42);
        assert_eq!(snapshot.binance_transaction_ms, 9_749);
        assert_eq!(snapshot.updated_ms, 9_750);
        assert_eq!(snapshot.bids[0], (100.0, 2.0));
        assert_eq!(snapshot.asks[0], (101.0, 4.0));
    }

    #[test]
    fn public_ws_depth_accepts_top_level_metadata_and_rejects_ambiguous_books() {
        let mut flat = public_depth_fixture();
        flat["status"] = json!(200);
        let top = parse_public_depth_ws_response(&flat, 10_000).unwrap();
        assert_eq!(top.binance_update_id, 42);
        assert_eq!(top.binance_transaction_ms, 9_499);
        assert_eq!(top.updated_ms, 9_500);

        let mut mixed = flat.clone();
        mixed["result"] = json!({"bids": flat["bids"], "asks": flat["asks"]});
        mixed.as_object_mut().unwrap().remove("bids");
        mixed.as_object_mut().unwrap().remove("asks");
        let nested = parse_public_depth_ws_response(&mixed, 10_000).unwrap();
        assert_eq!(nested.binance_update_id, top.binance_update_id);
        assert_eq!(nested.binance_transaction_ms, top.binance_transaction_ms);
        assert_eq!(nested.bids, top.bids);
        assert_eq!(nested.asks, top.asks);

        for invalid in [
            Value::Null, json!([]), json!({"lastUpdateId": 43}),
            json!({"E": 9_501}), json!({"T": 9_498}), json!({"T": null}),
            json!({"bids": [["100.0", "4.0"]]}), json!({"asks": []}),
        ] {
            flat["result"] = invalid;
            assert!(parse_public_depth_ws_response(&flat, 10_000).is_err(), "{flat}");
        }
    }

    #[tokio::test]
    async fn depth_ws_skips_send_when_rest_guard_blocks_ban_or_weight() {
        // HTTP 418 and 429 both set the IP ban checked by the shared guard.
        for reason in [
            "Binance IP banned for 630s more",
            "Binance IP banned for 130s more",
            "Binance weight 2200/2400 too high",
        ] {
            let mut sent = false;
            let error = request_public_depth_ws("BTCUSDT", Err(reason.into()), |_| {
                sent = true;
                std::future::ready(Ok(Value::Null))
            })
            .await
            .unwrap_err();
            assert!(!sent);
            assert_eq!(error, format!("WS depth fallback skipped: {reason}"));
        }
    }

    #[tokio::test]
    async fn depth_ws_reports_an_actual_rate_limit_separately_from_a_skipped_send() {
        let error = request_public_depth_ws("BTCUSDT", Ok(()), |request| {
            assert_eq!(request["method"], "depth");
            assert_eq!(request["params"]["symbol"], "BTCUSDT");
            assert_eq!(request["params"]["limit"], 5);
            std::future::ready(Ok(json!({"status": 429})))
        })
        .await
        .unwrap_err();
        assert!(error.starts_with("Binance public WS depth returned status Some(429):"));
    }

    #[test]
    fn public_ws_depth_parser_accepts_nested_levels_but_rejects_errors() {
        let nested = serde_json::json!({
            "id": "request-1",
            "status": 200,
            "result": {
                "lastUpdateId": 42, "E": 10_000, "T": 9_999,
                "bids": [["100.0", "2.0"]],
                "asks": [["101.0", "4.0"]]
            }
        });
        assert!(parse_public_depth_ws_response(&nested, 10_000).is_ok());
        assert!(parse_public_depth_ws_response(
            &serde_json::json!({"status": 400, "error": {"code": -1}}),
            10_000,
        )
        .is_err());
    }

    #[tokio::test]
    #[ignore = "live Binance public depth check"]
    async fn live_public_depth_is_fresh_and_valid() {
        let snapshot = fetch_public_depth_snapshot(&Client::new(), "BTCUSDT")
            .await
            .unwrap();
        assert!(!snapshot.bids.is_empty());
        assert!(!snapshot.asks.is_empty());
        assert!((0..=750).contains(&(now_ms() - snapshot.updated_ms)));
    }

    #[tokio::test]
    #[ignore = "live Binance public WS depth check"]
    async fn live_public_ws_depth_is_fresh_and_valid() {
        let snapshot = fetch_public_depth_snapshot_ws("BTCUSDT").await.unwrap();
        assert!(!snapshot.bids.is_empty());
        assert!(!snapshot.asks.is_empty());
        assert!((0..=750).contains(&(now_ms() - snapshot.updated_ms)));
    }
}
