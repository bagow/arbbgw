//! BitMEX USDT/XBT Perpetual connector
//! Auth: HMAC-SHA256, hex-encoded
//! API key in "api-key" header, signature in "api-signature"

use crate::engine::exchanges::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::ExchangeKeys;
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::Value;
use sha2::Sha256;
use std::time::Duration;

pub struct BitmexConnector;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn bitmex_sign(secret: &str, verb: &str, path: &str, expires: i64, body: &str) -> String {
    let data = format!("{}{}{}{}", verb, path, expires, body);
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(data.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// BitMEX uses "XBTUSD" style internally; for USDT perps the symbol is "BTCUSDT"
fn to_bitmex_symbol(pair: &str) -> String {
    if pair == "BTCUSDT" {
        "XBTUSDT".to_string()
    } else {
        pair.to_string()
    }
}

async fn bitmex_request(
    http: &Client,
    keys: &ExchangeKeys,
    method: &str,
    path: &str,
    body: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let expires = (now_ms() / 1000) + 60;

    // Split path into endpoint and query string, then URL-encode the query values.
    // reqwest will send the encoded URL, so we must sign the ENCODED path.
    let encoded_path = if let Some(idx) = path.find('?') {
        let base = &path[..idx];
        let qs = &path[idx + 1..];
        // Encode each key=value pair's VALUE
        let encoded_qs: String = qs.split('&')
            .map(|pair| {
                if let Some(eq_idx) = pair.find('=') {
                    let key = &pair[..eq_idx];
                    let val = &pair[eq_idx + 1..];
                    // Simple percent-encoding for JSON filter values
                    let encoded_val: String = val.chars().map(|c| match c {
                        '{' => "%7B".to_string(),
                        '}' => "%7D".to_string(),
                        '"' => "%22".to_string(),
                        ':' => "%3A".to_string(),
                        ' ' => "%20".to_string(),
                        '[' => "%5B".to_string(),
                        ']' => "%5D".to_string(),
                        ',' => "%2C".to_string(),
                        _ => c.to_string(),
                    }).collect();
                    format!("{}={}", key, encoded_val)
                } else {
                    pair.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("&");
        format!("{}?{}", base, encoded_qs)
    } else {
        path.to_string()
    };

    let sig = bitmex_sign(&keys.bitmex_secret, method, &encoded_path, expires, body);
    let url = format!("https://www.bitmex.com{}", encoded_path);

    let builder = match method {
        "GET" => http.get(&url),
        "POST" => http.post(&url).header("Content-Type", "application/json").body(body.to_string()),
        "DELETE" => http.delete(&url),
        _ => return Err("Unsupported method".to_string()),
    };

    let resp = builder
        .header("api-key", &keys.bitmex_key)
        .header("api-signature", &sig)
        .header("api-expires", &expires.to_string())
        .timeout(Duration::from_millis(timeout_ms))
        .send()
        .await
        .map_err(|e| format!("BitMEX HTTP error: {}", e))?;

    let status = resp.status().as_u16();
    let v: Value = resp.json().await.map_err(|e| format!("BitMEX JSON parse error: {}", e))?;

    if status >= 400 {
        let msg = v["error"]["message"].as_str().unwrap_or("unknown");
        return Err(format!("BitMEX API error {}: {}", status, msg));
    }
    Ok(v)
}

#[async_trait]
impl ExchangeConnector for BitmexConnector {

    async fn fetch_balances(&self, http: &Client, keys: &ExchangeKeys) -> Result<(f64, f64), String> {
        let parse_f64 = |v: &serde_json::Value| -> Option<f64> {
            v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        };

        let v = bitmex_request(http, keys, "GET", "/api/v1/user/margin?currency=USDt", "", 10_000).await?;
        let wallet_balance: f64 = parse_f64(&v["walletBalance"]).unwrap_or(0.0) / 1_000_000.0; // satoshis → USD
        let available_margin: f64 = parse_f64(&v["availableMargin"]).unwrap_or(0.0) / 1_000_000.0;
        Ok((wallet_balance, available_margin))
    }

    async fn fetch_taker_fee(&self, _http: &Client, _keys: &ExchangeKeys, _pair: &str) -> Result<f64, String> {
        Ok(0.00075) // BitMEX taker fee: 0.075%
    }

    async fn ensure_leverage(&self, http: &Client, keys: &ExchangeKeys, pair: &str, leverage: f64) -> Result<(), String> {
        let sym = to_bitmex_symbol(pair);
        let body = serde_json::json!({ "symbol": sym, "leverage": leverage }).to_string();
        match bitmex_request(http, keys, "POST", "/api/v1/position/leverage", &body, 10_000).await {
            Ok(_) => Ok(()),
            Err(e) => if e.contains("same") || e.contains("already") { Ok(()) } else { Err(e) },
        }
    }


    async fn fetch_positions(&self, http: &Client, keys: &ExchangeKeys) -> Result<Vec<PositionInfo>, String> {
        let v = bitmex_request(http, keys, "GET", "/api/v1/position?filter={\"isOpen\":true}", "", 10_000).await?;
        let mut positions = Vec::new();
        if let Some(arr) = v.as_array() {
            for p in arr {
                let sym_raw = p["symbol"].as_str().unwrap_or("").to_string();
                // Normalize XBTUSDT → BTCUSDT
                let sym = if sym_raw == "XBTUSDT" { "BTCUSDT".to_string() } else { sym_raw };
                let size: f64 = p["currentQty"].as_f64().unwrap_or(0.0);
                if size.abs() < 1e-12 { continue; }
                let entry: f64 = p["avgEntryPrice"].as_f64().unwrap_or(0.0);
                let upnl: f64 = p["unrealisedPnl"].as_f64().unwrap_or(0.0) / 1_000_000.0;
                positions.push(PositionInfo {
                    symbol: sym,
                    size,
                    entry_price: entry,
                    unrealized_pnl: upnl,
                    realized_pnl: 0.0,
                    accumulated_fee: 0.0,
                    accumulated_funding: 0.0,
                });
            }
        }
        Ok(positions)
    }

}
