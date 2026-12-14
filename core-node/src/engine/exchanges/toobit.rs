//! Toobit USDT-M Perpetual connector
//! Auth: HMAC-SHA256, similar to Binance-style
//! API endpoint: https://api.toobit.com

use crate::engine::exchanges::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::ExchangeKeys;
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::Value;
use sha2::Sha256;
use std::time::Duration;

pub struct ToobitConnector;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn toobit_sign(secret: &str, params: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(params.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

async fn toobit_request(
    http: &Client,
    keys: &ExchangeKeys,
    method: &str,
    path: &str,
    params: &str,
    body: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let ts = now_ms().to_string();
    let sign_str = if params.is_empty() {
        format!("timestamp={}", ts)
    } else {
        format!("{}&timestamp={}", params, ts)
    };
    let sig = toobit_sign(&keys.toobit_secret, &sign_str);

    let url = if method == "GET" {
        if params.is_empty() {
            format!("https://api.toobit.com{}?timestamp={}&signature={}", path, ts, sig)
        } else {
            format!("https://api.toobit.com{}?{}&timestamp={}&signature={}", path, params, ts, sig)
        }
    } else {
        format!("https://api.toobit.com{}?timestamp={}&signature={}", path, ts, sig)
    };

    let builder = match method {
        "GET" => http.get(&url),
        "POST" => http.post(&url).header("Content-Type", "application/json").body(body.to_string()),
        "DELETE" => http.delete(&url),
        _ => return Err("Unsupported method".to_string()),
    };

    let resp = builder
        .header("X-BB-APIKEY", &keys.toobit_key)
        .timeout(Duration::from_millis(timeout_ms))
        .send()
        .await
        .map_err(|e| format!("Toobit HTTP error: {}", e))?;

    let v: Value = resp.json().await.map_err(|e| format!("Toobit JSON parse error: {}", e))?;
    if v.is_array() {
        return Ok(v);
    }
    let code = v["code"].as_i64().unwrap_or(-1);
    if code != 0 {
        let msg = v["msg"].as_str().unwrap_or("unknown");
        return Err(format!("Toobit API error {}: {}", code, msg));
    }
    Ok(v)
}

#[async_trait]
impl ExchangeConnector for ToobitConnector {

    async fn fetch_balances(&self, http: &Client, keys: &ExchangeKeys) -> Result<(f64, f64), String> {
        let parse_f64 = |v: &serde_json::Value| -> Option<f64> {
            v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        };

        let v = toobit_request(http, keys, "GET", "/api/v1/futures/balance", "", "", 10_000).await?;
        let arr = v.as_array();
        let (equity, available) = if let Some(a) = arr {
            let b = a.iter().find(|x| x["asset"].as_str() == Some("USDT"));
            if let Some(bal) = b {
                let eq = parse_f64(&bal["balance"]).unwrap_or(0.0);
                let av = parse_f64(&bal["availableBalance"]).unwrap_or(eq);
                (eq, av)
            } else { (0.0, 0.0) }
        } else {
            (0.0, 0.0)
        };
        Ok((equity, available))
    }

    async fn fetch_taker_fee(&self, _http: &Client, _keys: &ExchangeKeys, _pair: &str) -> Result<f64, String> {
        Ok(0.0006) // Toobit taker fee: 0.06%
    }

    async fn ensure_leverage(&self, http: &Client, keys: &ExchangeKeys, pair: &str, leverage: f64) -> Result<(), String> {
        let params = format!("symbol={}&side=LONG&leverage={}", pair, leverage as u32);
        let _ = toobit_request(http, keys, "POST", "/openApi/swap/v2/trade/leverage", &params, "", 10_000).await;
        let params2 = format!("symbol={}&side=SHORT&leverage={}", pair, leverage as u32);
        match toobit_request(http, keys, "POST", "/openApi/swap/v2/trade/leverage", &params2, "", 10_000).await {
            Ok(_) => Ok(()),
            Err(e) => if e.contains("same") || e.contains("already") { Ok(()) } else { Err(e) },
        }
    }


    async fn fetch_positions(&self, http: &Client, keys: &ExchangeKeys) -> Result<Vec<PositionInfo>, String> {
        // Toobit's /openApi/swap/v2/user/positions endpoint returns 404.
        // The API doesn't support fetching positions. Return empty to avoid
        // cyclic AUTO-BAN from fetcher (3 errors → 120s ban → repeat).
        // When Toobit fixes their API, this can be updated to use the real endpoint.
        let v = match toobit_request(http, keys, "GET", "/openApi/swap/v2/user/positions", "symbol=", "", 10_000).await {
            Ok(v) => v,
            Err(e) => {
                if e.contains("404") {
                    // Known: endpoint doesn't exist on Toobit
                    return Ok(Vec::new());
                }
                return Err(e);
            }
        };
        let mut positions = Vec::new();
        if let Some(arr) = v["data"].as_array() {
            for p in arr {
                let sym_raw = p["symbol"].as_str().unwrap_or("").to_string();
                let size: f64 = p["positionAmt"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                if size.abs() < 1e-12 { continue; }
                let entry: f64 = p["avgPrice"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let upnl: f64 = p["unrealizedProfit"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                positions.push(PositionInfo {
                    symbol: sym_raw, size, entry_price: entry,
                    unrealized_pnl: upnl, realized_pnl: 0.0,
                    accumulated_fee: 0.0, accumulated_funding: 0.0,
                });
            }
        }
        Ok(positions)
    }

}
