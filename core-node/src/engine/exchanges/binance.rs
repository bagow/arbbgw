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
        let ban_until = now + cooldown * 1000 + 10_000;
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
        let ban_until = now + cooldown * 1000 + 30_000;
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
        || bids.windows(2).any(|levels| levels[0].0 < levels[1].0)
        || asks.windows(2).any(|levels| levels[0].0 > levels[1].0)
    {
        return Err("Invalid or unsorted Binance depth response".into());
    }
    let exchange_ms = body["E"]
        .as_i64()
        .ok_or("Binance depth response missing exchange timestamp")?;
    if !(0..=750).contains(&(received_ms - exchange_ms)) {
        return Err(format!("Stale Binance depth snapshot: {}ms", received_ms - exchange_ms));
    }
    Ok(crate::state::L2Snapshot { bids, asks, updated_ms: exchange_ms, received_ms })
}

fn parse_public_depth_ws_response(
    body: &Value,
    received_ms: i64,
) -> Result<crate::state::L2Snapshot, String> {
    if body["status"].as_i64() != Some(200) {
        return Err(format!(
            "Binance public WS depth returned status {:?}: {}",
            body["status"].as_i64(),
            body.get("error").unwrap_or(&Value::Null)
        ));
    }
    let result = body["result"]
        .as_object()
        .ok_or("Binance public WS depth response missing result")?;
    // Binance's current USD-M schema documents E/T inside result while bids
    // and asks are top-level. Accept nested levels too so a schema correction
    // cannot silently remove the independent hedge snapshot.
    let normalized = json!({
        "E": result
            .get("E")
            .or_else(|| body.get("E"))
            .cloned()
            .unwrap_or(Value::Null),
        "bids": body
            .get("bids")
            .or_else(|| result.get("bids"))
            .cloned()
            .unwrap_or(Value::Null),
        "asks": body
            .get("asks")
            .or_else(|| result.get("asks"))
            .cloned()
            .unwrap_or(Value::Null),
    });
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
    let headers = response.headers().clone();
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("Invalid Binance public depth response: {error}"))?;
    check_rate_limits(status, &headers, Some(&body)).await?;
    if !status.is_success() {
        return Err(format!("Binance public depth returned HTTP {}", status.as_u16()));
    }
    parse_public_depth_snapshot(&body, now_ms() as i64)
}

/// Fetch the same bounded top-5 snapshot through Binance's independent
/// request/response WebSocket API. The public `depth` method needs no API key.
pub async fn fetch_public_depth_snapshot_ws(
    pair: &str,
) -> Result<crate::state::L2Snapshot, String> {
    use crate::engine::exchanges::ws_trader::send_ws_request;

    let response = send_ws_request(json!({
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

/// Recover a stale streaming book through the independently routed REST depth
/// endpoint first. On this VPS REST remains fresh while both market WS and the
/// request/response WS lane queue old snapshots. The WS request is retained as
/// a fallback for REST failures. Both paths use the same strict parser and
/// <=750 ms exchange-time budget; REST passes through the shared IP rate guard.
pub async fn fetch_public_depth_snapshot_resilient(
    http: &Client,
    pair: &str,
) -> Result<(crate::state::L2Snapshot, PublicDepthTransport), String> {
    match fetch_public_depth_snapshot(http, pair).await {
        Ok(book) => Ok((book, PublicDepthTransport::RestFallback)),
        Err(rest_error) => fetch_public_depth_snapshot_ws(pair)
            .await
            .map(|book| (book, PublicDepthTransport::WebSocket))
            .map_err(|ws_error| {
                format!(
                    "Binance depth REST recovery failed ({rest_error}); WS fallback failed ({ws_error})"
                )
            }),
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

async fn check_rate_limits(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
    body: Option<&Value>,
) -> Result<(), String> {
    // Track weight + ban from headers
    record_binance_response(status.as_u16(), headers);
    // Check body for API-level ban codes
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
    _api_timeout_ms: u64,
    managed: bool,
) -> Result<Value, String> {
    check_ip_ban()?;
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

    match send_ws_request(ws_req).await {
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
                if managed
                    && matches!(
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
                    )
                {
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
        Err(e) => Err(format!("Binance submit outcome UNKNOWN: {}", e)),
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
        let v = execute_binance_order(http, keys, &p, 2000, true).await?;
        if v["managed_rejection"].as_bool() == Some(true) {
            return Ok(crate::engine::orders::OrderObservation::rejected());
        }
        match parse_managed_binance(&v, r) {
            Ok(observation) => Ok(observation),
            Err(parse_error) => {
                let order_id = filled_order_missing_average(&v, &parse_error);
                let Some(order_id) = order_id else {
                    return Err(parse_error);
                };
                // Do not inject a REST lookup into the dual-dispatch hot path.
                // Preserve the exchange identity and let the independent
                // reconciliation loop resolve the rare incomplete response.
                tracing::warn!(
                    "[binance] Filled order.place response omitted average price for {}; deferring orderId={} reconciliation",
                    r.client_id,
                    order_id,
                );
                Ok(crate::engine::orders::OrderObservation::pending(Some(
                    order_id,
                )))
            }
        }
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
        let mut o = parse_managed_binance(&v, r)?;
        if o.filled_quantity > 0.0 {
            let accounting: Result<Option<f64>, String> = async {
                let id = o.order_id.as_deref().ok_or("Missing exchange order id")?;
                let qs = format!(
                    "symbol={}&orderId={}&limit=1000&timestamp={}",
                    r.pair,
                    id,
                    now_ms()
                );
                if let Ok(fills) = managed_binance_get(http, keys, "/fapi/v1/userTrades", &qs).await
                {
                    if let Some(arr) = fills.as_array() {
                        let mut fee = 0.0;
                        let mut qty = 0.0;
                        let mut seen = std::collections::HashSet::new();
                        let mut valid = true;
                        for f in arr {
                            if crate::engine::orders::identity(f, "orderId").as_deref() != Some(id)
                            {
                                continue;
                            }
                            let fid =
                                crate::engine::orders::identity(f, "id").ok_or("Fill has no id")?;
                            if !seen.insert(fid) {
                                continue;
                            }
                            if f["commissionAsset"].as_str() != Some("USDT") {
                                valid = false;
                                break;
                            }
                            qty += crate::engine::orders::number(f, "qty")?;
                            fee += crate::engine::orders::number(f, "commission")?;
                        }
                        if valid && (qty - o.filled_quantity).abs() <= r.quantity * 1e-8 {
                            return Ok(Some(fee));
                        }
                    }
                }
                Ok(None)
            }
            .await;
            if let Ok(fee) = accounting {
                o.fee = fee;
            }
        } else if o.state.terminal() {
            o.fee = Some(0.0);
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
            .map_err(|error| format!("Binance REST balance HTTP error: {error}"))?;
        let status = response.status();
        let headers = response.headers().clone();
        let body: Value = response
            .json()
            .await
            .map_err(|error| format!("Binance REST balance JSON error: {error}"))?;
        check_rate_limits(status, &headers, Some(&body)).await?;
        if !status.is_success() || body.get("code").is_some() {
            return Err(format!("Binance REST balance API error: {body}"));
        }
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
            .map_err(|error| format!("Binance fee HTTP error: {}", error))?;
        let status = response.status();
        let headers = response.headers().clone();
        let body: Value = response
            .json()
            .await
            .map_err(|error| format!("Binance fee JSON error: {}", error))?;
        record_binance_response(status.as_u16(), &headers);
        detect_ban_from_response(&body);
        if !status.is_success() {
            return Err(format!(
                "Binance fee rejected code={} msg={}",
                body["code"], body["msg"]
            ));
        }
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
            .map_err(|error| format!("Binance REST positions HTTP error: {error}"))?;
        let status = response.status();
        let headers = response.headers().clone();
        let body: Value = response
            .json()
            .await
            .map_err(|error| format!("Binance REST positions JSON error: {error}"))?;
        check_rate_limits(status, &headers, Some(&body)).await?;
        if !status.is_success() || body.get("code").is_some() {
            return Err(format!("Binance REST positions API error: {body}"));
        }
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

fn parse_managed_binance(
    v: &Value,
    r: &crate::engine::orders::OrderRequest,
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
    let price = if qty > 0.0 {
        let p = number(v, "avgPrice").unwrap_or(0.0);
        Some(if p > 0.0 {
            p
        } else {
            number(v, "cumQuote")? / qty
        })
    } else {
        None
    };
    Ok(OrderObservation {
        order_id: identity(v, "orderId"),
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

fn filled_order_missing_average(v: &Value, parse_error: &str) -> Option<String> {
    if parse_error != "Missing numeric field cumQuote"
        || v["status"].as_str() != Some("FILLED")
        || crate::engine::orders::number(v, "executedQty").ok()? <= 0.0
    {
        return None;
    }
    crate::engine::orders::identity(v, "orderId")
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
    let status = res.status();
    let headers = res.headers().clone();
    let v: Value = res.json().await.map_err(|_| "Binance query invalid JSON")?;
    let _ = check_rate_limits(status, &headers, Some(&v)).await;
    if !status.is_success() {
        return Err(format!("Binance query rejected code={}", v["code"]));
    }
    Ok(v)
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
        let response = serde_json::json!({
            "status": "FILLED",
            "executedQty": "2620",
            "avgPrice": "0",
            "orderId": 8413195446_i64
        });
        assert_eq!(
            filled_order_missing_average(&response, "Missing numeric field cumQuote"),
            Some("8413195446".to_string())
        );
        assert_eq!(
            filled_order_missing_average(&response, "Order identity mismatch"),
            None
        );
    }

    #[test]
    fn parses_fresh_documented_public_depth_response() {
        let snapshot = parse_public_depth_snapshot(
            &serde_json::json!({
                "lastUpdateId": 42,
                "E": 9_500,
                "T": 9_499,
                "bids": [["100.0", "2.0"], ["99.0", "3.0"]],
                "asks": [["101.0", "4.0"], ["102.0", "5.0"]]
            }),
            10_000,
        )
        .unwrap();
        assert_eq!(snapshot.updated_ms, 9_500);
        assert_eq!(snapshot.bids[0], (100.0, 2.0));
        assert_eq!(snapshot.asks[0], (101.0, 4.0));
    }

    #[test]
    fn public_depth_parser_rejects_stale_crossed_or_unsorted_books() {
        let valid = serde_json::json!({
            "E": 9_000,
            "bids": [["100.0", "2.0"], ["99.0", "3.0"]],
            "asks": [["101.0", "4.0"], ["102.0", "5.0"]]
        });
        assert!(parse_public_depth_snapshot(&valid, 10_000).is_err());
        let crossed = serde_json::json!({
            "E": 10_000,
            "bids": [["101.0", "2.0"]],
            "asks": [["101.0", "4.0"]]
        });
        assert!(parse_public_depth_snapshot(&crossed, 10_000).is_err());
        let unsorted = serde_json::json!({
            "E": 10_000,
            "bids": [["99.0", "2.0"], ["100.0", "3.0"]],
            "asks": [["101.0", "4.0"]]
        });
        assert!(parse_public_depth_snapshot(&unsorted, 10_000).is_err());
        let missing_exchange_time = serde_json::json!({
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
        assert_eq!(snapshot.updated_ms, 9_750);
        assert_eq!(snapshot.bids[0], (100.0, 2.0));
        assert_eq!(snapshot.asks[0], (101.0, 4.0));
    }

    #[test]
    fn public_ws_depth_parser_accepts_nested_levels_but_rejects_errors() {
        let nested = serde_json::json!({
            "id": "request-1",
            "status": 200,
            "result": {
                "E": 10_000,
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
