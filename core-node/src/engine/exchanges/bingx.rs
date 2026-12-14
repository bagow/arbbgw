//! BingX USDT-M Perpetual Swap exchange connector
//! API v3: REST for orders, WS for data
//! Auth: HMAC-SHA256 of sorted query params

use crate::engine::exchanges::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::ExchangeKeys;
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::Value;
use sha2::Sha256;
use std::time::Duration;

pub struct BingxConnector;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn bingx_sign(secret: &str, params: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(params.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// BingX: symbol format is "BTC-USDT" (with dash separator)
fn to_bingx_symbol(pair: &str) -> String {
    if pair.ends_with("USDT") && !pair.contains('-') {
        let base = &pair[..pair.len() - 4];
        format!("{}-USDT", base)
    } else {
        pair.to_string()
    }
}

async fn bingx_request(
    http: &Client,
    keys: &ExchangeKeys,
    method: &str,
    path: &str,
    params: &str,
    body: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let ts = now_ms().to_string();
    let sign_str = if body.is_empty() {
        format!("{}&timestamp={}", params, ts)
    } else {
        format!("{}&timestamp={}", params, ts)
    };
    let sig = bingx_sign(&keys.bingx_secret, &sign_str);

    let url = if method == "GET" {
        format!(
            "https://open-api.bingx.com{}?{}&timestamp={}&signature={}",
            path, params, ts, sig
        )
    } else {
        format!(
            "https://open-api.bingx.com{}?timestamp={}&signature={}",
            path, ts, sig
        )
    };

    let builder = match method {
        "GET" => http.get(&url),
        "POST" => http
            .post(&url)
            .header("Content-Type", "application/json")
            .body(body.to_string()),
        "DELETE" => http.delete(&url),
        _ => return Err("Unsupported method".to_string()),
    };

    let resp = builder
        .header("X-BX-APIKEY", &keys.bingx_key)
        .timeout(Duration::from_millis(timeout_ms))
        .send()
        .await
        .map_err(|e| format!("BingX HTTP error: {}", e))?;

    let v: Value = resp
        .json()
        .await
        .map_err(|e| format!("BingX JSON parse error: {}", e))?;

    let code = v["code"].as_i64().unwrap_or(-1);
    if code != 0 {
        let msg = v["msg"].as_str().unwrap_or("unknown");
        return Err(format!("BingX API error {}: {}", code, msg));
    }
    Ok(v)
}

#[async_trait]
impl ExchangeConnector for BingxConnector {

    async fn fetch_balances(&self, http: &Client, keys: &ExchangeKeys) -> Result<(f64, f64), String> {
        let v = bingx_request(http, keys, "GET", "/openApi/swap/v2/user/balance", "", "", 10_000).await?;
        let equity: f64 = v["data"]["balance"]["equity"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
        let available: f64 = v["data"]["balance"]["availableMargin"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
        Ok((equity, available))
    }

    async fn fetch_taker_fee(&self, _http: &Client, _keys: &ExchangeKeys, _pair: &str) -> Result<f64, String> {
        Ok(0.0005) // BingX standard taker fee: 0.05%
    }

    async fn ensure_leverage(&self, http: &Client, keys: &ExchangeKeys, pair: &str, leverage: f64) -> Result<(), String> {
        let sym = to_bingx_symbol(pair);
        let params = format!("symbol={}&side=LONG&leverage={}", sym, leverage as u32);
        let _ = bingx_request(http, keys, "POST", "/openApi/swap/v2/trade/leverage", &params, "", 10_000).await;
        let params2 = format!("symbol={}&side=SHORT&leverage={}", sym, leverage as u32);
        match bingx_request(http, keys, "POST", "/openApi/swap/v2/trade/leverage", &params2, "", 10_000).await {
            Ok(_) => Ok(()),
            Err(e) => if e.contains("same") || e.contains("already") { Ok(()) } else { Err(e) },
        }
    }


    async fn fetch_positions(&self, http: &Client, keys: &ExchangeKeys) -> Result<Vec<PositionInfo>, String> {
        let v = bingx_request(http, keys, "GET", "/openApi/swap/v2/user/positions", "symbol=", "", 10_000).await?;
        let mut positions = Vec::new();
        if let Some(arr) = v["data"].as_array() {
            for p in arr {
                let sym_raw = p["symbol"].as_str().unwrap_or("").replace('-', "");
                let size: f64 = p["positionAmt"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                if size.abs() < 1e-12 { continue; }
                let entry: f64 = p["avgPrice"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let upnl: f64 = p["unrealizedProfit"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                positions.push(PositionInfo {
                    symbol: sym_raw,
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
