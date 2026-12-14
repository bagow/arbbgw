//! AscendEX (BitMax) USDT Perpetual connector
//! API v2: REST with HMAC-SHA256 auth
//! Auth: timestamp + accountGroup + path, base64-encoded HMAC-SHA256

use crate::engine::exchanges::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::ExchangeKeys;
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::Value;
use sha2::Sha256;
use std::time::Duration;

pub struct AscendexConnector;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn ascendex_sign(secret: &str, ts: i64, path: &str) -> String {
    let msg = format!("{}+{}", ts, path);
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(msg.as_bytes());
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, mac.finalize().into_bytes())
}

/// AscendEX uses "BTC/USDT" style with slash
fn to_ascendex_symbol(pair: &str) -> String {
    if pair.ends_with("USDT") && !pair.contains('/') {
        let base = &pair[..pair.len() - 4];
        format!("{}/USDT", base)
    } else {
        pair.to_string()
    }
}

const ACCOUNT_GROUP: &str = "0"; // AscendEX account group (user's is 0)
const BASE_URL: &str = "https://ascendex.com";

async fn ascendex_request(
    http: &Client,
    keys: &ExchangeKeys,
    method: &str,
    path: &str,
    body: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let ts = now_ms();
    let sign_path = format!("v2/{}", path);
    let sig = ascendex_sign(&keys.ascendex_secret, ts, &sign_path);
    let url = format!("{}/{}/api/pro/v2/{}", BASE_URL, ACCOUNT_GROUP, path);

    let builder = match method {
        "GET" => http.get(&url),
        "POST" => http.post(&url).header("Content-Type", "application/json").body(body.to_string()),
        "DELETE" => http.delete(&url),
        _ => return Err("Unsupported method".to_string()),
    };

    let resp = builder
        .header("x-auth-key", &keys.ascendex_key)
        .header("x-auth-signature", &sig)
        .header("x-auth-timestamp", &ts.to_string())
        .timeout(Duration::from_millis(timeout_ms))
        .send()
        .await
        .map_err(|e| format!("AscendEX HTTP error: {}", e))?;

    let v: Value = resp.json().await.map_err(|e| format!("AscendEX JSON parse error: {}", e))?;
    let code = v["code"].as_i64().unwrap_or(-1);
    if code != 0 {
        let msg = v["message"].as_str().unwrap_or("unknown");
        return Err(format!("AscendEX API error {}: {}", code, msg));
    }
    Ok(v)
}

#[async_trait]
impl ExchangeConnector for AscendexConnector {

    async fn fetch_balances(&self, http: &Client, keys: &ExchangeKeys) -> Result<(f64, f64), String> {
        let parse_f64 = |v: &serde_json::Value| -> Option<f64> {
            v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        };

        let v = ascendex_request(http, keys, "GET", "futures/position", "", 10_000).await?;
        let mut equity = 0.0;
        let mut available = 0.0;
        if let Some(colls) = v["data"]["collaterals"].as_array() {
            if let Some(b) = colls.iter().find(|c| c["asset"].as_str() == Some("USDT")) {
                equity = parse_f64(&b["balance"]).unwrap_or(0.0);
                available = equity; // AscendEX collateral balance is total
            }
        }
        Ok((equity, available))
    }

    async fn fetch_taker_fee(&self, _http: &Client, _keys: &ExchangeKeys, _pair: &str) -> Result<f64, String> {
        Ok(0.0006) // AscendEX taker fee: 0.06%
    }

    async fn ensure_leverage(&self, http: &Client, keys: &ExchangeKeys, pair: &str, leverage: f64) -> Result<(), String> {
        let sym = to_ascendex_symbol(pair);
        let body = serde_json::json!({ "symbol": sym, "leverage": leverage as u32 }).to_string();
        match ascendex_request(http, keys, "POST", "futures/leverage", &body, 10_000).await {
            Ok(_) => Ok(()),
            Err(e) => if e.contains("same") || e.contains("already") { Ok(()) } else { Err(e) },
        }
    }


    async fn fetch_positions(&self, http: &Client, keys: &ExchangeKeys) -> Result<Vec<PositionInfo>, String> {
        let v = ascendex_request(http, keys, "GET", "futures/position", "", 10_000).await?;
        let mut positions = Vec::new();
        if let Some(arr) = v["data"].as_array() {
            for p in arr {
                let sym_raw = p["symbol"].as_str().unwrap_or("").replace('/', "");
                let size: f64 = p["size"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                if size.abs() < 1e-12 { continue; }
                let side = p["side"].as_str().unwrap_or("");
                let signed = if side == "Short" { -size } else { size };
                let entry: f64 = p["avgEntryPrice"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let upnl: f64 = p["unrealizedPnl"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                positions.push(PositionInfo {
                    symbol: sym_raw, size: signed, entry_price: entry,
                    unrealized_pnl: upnl, realized_pnl: 0.0,
                    accumulated_fee: 0.0, accumulated_funding: 0.0,
                });
            }
        }
        Ok(positions)
    }

}
