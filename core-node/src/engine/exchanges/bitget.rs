//! Bitget USDT-FUTURES exchange connector
//! API v2: REST for orders, WS for data
//! Auth: HMAC-SHA256 with passphrase
use crate::engine::exchanges::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::ExchangeKeys;
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::Value;
use sha2::Sha256;
use std::time::Duration;

pub struct BitgetConnector;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Bitget signature: HMAC-SHA256(secret, timestamp + method + requestPath + body)
/// Result is Base64-encoded
fn bitget_sign(secret: &str, timestamp: &str, method: &str, path: &str, body: &str) -> String {
    let prehash = format!("{}{}{}{}", timestamp, method, path, body);
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(prehash.as_bytes());
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, mac.finalize().into_bytes())
}

/// Send authenticated request to Bitget
async fn bitget_request(
    http: &Client,
    keys: &ExchangeKeys,
    method: &str,
    path: &str,
    body: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let ts = now_ms().to_string();
    let sig = bitget_sign(&keys.bitget_secret, &ts, method, path, body);

    let url = format!("https://api.bitget.com{}", path);
    let builder = match method {
        "GET" => http.get(&url),
        "POST" => http
            .post(&url)
            .header("Content-Type", "application/json")
            .body(body.to_string()),
        _ => return Err("Unsupported method".to_string()),
    };

    let resp = builder
        .header("ACCESS-KEY", &keys.bitget_key)
        .header("ACCESS-SIGN", &sig)
        .header("ACCESS-TIMESTAMP", &ts)
        .header("ACCESS-PASSPHRASE", &keys.bitget_passphrase)
        .header("locale", "en-US")
        .timeout(Duration::from_millis(timeout_ms))
        .send()
        .await
        .map_err(|e| format!("Bitget HTTP error: {}", e))?;

    let v: Value = resp
        .json()
        .await
        .map_err(|e| format!("Bitget JSON parse error: {}", e))?;

    let code = v["code"].as_str().unwrap_or("");
    if code != "00000" {
        let msg = v["msg"].as_str().unwrap_or("unknown");
        return Err(format!("Bitget API error {}: {}", code, msg));
    }
    Ok(v)
}

#[async_trait]
impl ExchangeConnector for BitgetConnector {
    async fn fetch_balances(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<(f64, f64), String> {
        let v = bitget_request(
            http,
            keys,
            "GET",
            "/api/v2/mix/account/account?symbol=BTCUSDT&productType=USDT-FUTURES&marginCoin=USDT",
            "",
            10_000,
        )
        .await?;

        let data = &v["data"];
        let equity: f64 = data["accountEquity"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let available: f64 = data["crossedMaxAvailable"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);

        Ok((equity, available))
    }

    async fn fetch_taker_fee(&self, _http: &Client, _keys: &ExchangeKeys, _pair: &str) -> Result<f64, String> {
        // Bitget standard taker fee for USDT-FUTURES
        Ok(0.0006)
    }

    async fn ensure_leverage(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        leverage: f64,
    ) -> Result<(), String> {
        let body = serde_json::json!({
            "symbol": pair,
            "productType": "USDT-FUTURES",
            "marginMode": "crossed",
            "marginCoin": "USDT",
            "leverage": format!("{}", leverage as u32)
        })
        .to_string();

        match bitget_request(
            http,
            keys,
            "POST",
            "/api/v2/mix/account/set-leverage",
            &body,
            10_000,
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                if e.contains("same") || e.contains("already") {
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }


    async fn fetch_positions(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<Vec<PositionInfo>, String> {
        let v = bitget_request(
            http,
            keys,
            "GET",
            "/api/v2/mix/position/all-position?productType=USDT-FUTURES&marginCoin=USDT",
            "",
            10_000,
        )
        .await?;

        let mut positions = Vec::new();
        if let Some(arr) = v["data"].as_array() {
            for p in arr {
                let symbol = p["symbol"].as_str().unwrap_or("").to_string();
                let size: f64 = p["total"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let hold_side = p["holdSide"].as_str().unwrap_or("");
                let signed_size = if hold_side == "short" { -size } else { size };
                if signed_size.abs() < 1e-12 {
                    continue;
                }
                let entry: f64 = p["openPriceAvg"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let upnl: f64 = p["unrealizedPL"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);

                positions.push(PositionInfo {
                    symbol,
                    size: signed_size,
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
