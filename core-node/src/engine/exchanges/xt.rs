//! XT.COM USDT-M Perpetual connector
//! API v4: REST with HMAC-SHA256 auth
//! Auth: sign = HMAC-SHA256(secret, "xt-validate-appkey=KEY&xt-validate-timestamp=TS&xt-validate-recvwindow=5000&xt-validate-algorithms=HmacSHA256&body=BODY")

use crate::engine::exchanges::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::ExchangeKeys;
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::Value;
use sha2::Sha256;
use std::time::Duration;

pub struct XtConnector;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn xt_sign(secret: &str, api_key: &str, ts: i64, path: &str, body: &str) -> String {
    let msg = format!(
        "xt-validate-appkey={}&xt-validate-timestamp={}#{}{}",
        api_key, ts, path,
        if body.is_empty() { String::new() } else { format!("#{}", body) }
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(msg.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// XT.COM uses underscore-separated lowercase: "btc_usdt"
fn to_xt_symbol(pair: &str) -> String {
    if pair.ends_with("USDT") && !pair.contains('_') {
        let base = &pair[..pair.len() - 4];
        format!("{}_usdt", base.to_lowercase())
    } else {
        pair.to_lowercase()
    }
}

async fn xt_request(
    http: &Client,
    keys: &ExchangeKeys,
    method: &str,
    path: &str,
    body: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let ts = now_ms();
    let sig = xt_sign(&keys.xt_secret, &keys.xt_key, ts, path, body);
    let url = format!("https://fapi.xt.com{}", path);

    let builder = match method {
        "GET" => http.get(&url).header("Content-Type", "application/json"),
        "POST" => http.post(&url).header("Content-Type", "application/json").body(body.to_string()),
        "DELETE" => http.delete(&url).header("Content-Type", "application/json"),
        _ => return Err("Unsupported method".to_string()),
    };

    let resp = builder
        .header("xt-validate-appkey", &keys.xt_key)
        .header("xt-validate-timestamp", &ts.to_string())
        .header("xt-validate-signature", &sig)
        .timeout(Duration::from_millis(timeout_ms))
        .send()
        .await
        .map_err(|e| format!("XT HTTP error: {}", e))?;

    let v: Value = resp.json().await.map_err(|e| format!("XT JSON parse error: {}", e))?;
    let result_code = v["returnCode"].as_i64().unwrap_or(-1);
    if result_code != 0 {
        let err_code = v["error"]["code"].as_str().unwrap_or("");
        let err_msg = v["error"]["msg"].as_str().unwrap_or("unknown");
        return Err(format!("XT API error {}: {} ({})", result_code, err_msg, err_code));
    }
    Ok(v)
}

#[async_trait]
impl ExchangeConnector for XtConnector {

    async fn fetch_balances(&self, http: &Client, keys: &ExchangeKeys) -> Result<(f64, f64), String> {
        let parse_f64 = |v: &serde_json::Value| -> Option<f64> {
            v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        };

        let v = xt_request(http, keys, "GET", "/future/user/v1/balance/list", "", 10_000).await?;
        let equity: f64 = v["result"].as_array()
            .and_then(|arr| arr.iter().find(|b| b["coin"].as_str() == Some("usdt") || b["coin"].as_str() == Some("USDT")))
            .and_then(|b| parse_f64(&b["walletBalance"]))
            .unwrap_or(0.0);
        let available: f64 = v["result"].as_array()
            .and_then(|arr| arr.iter().find(|b| b["coin"].as_str() == Some("usdt") || b["coin"].as_str() == Some("USDT")))
            .and_then(|b| parse_f64(&b["availableBalance"]))
            .unwrap_or(0.0);
        Ok((equity, available))
    }

    async fn fetch_taker_fee(&self, _http: &Client, _keys: &ExchangeKeys, _pair: &str) -> Result<f64, String> {
        Ok(0.0006) // XT.COM taker fee: 0.06%
    }

    async fn ensure_leverage(&self, http: &Client, keys: &ExchangeKeys, pair: &str, leverage: f64) -> Result<(), String> {
        let sym = to_xt_symbol(pair);
        let body = serde_json::json!({ "symbol": sym, "leverage": leverage as u32 }).to_string();
        match xt_request(http, keys, "POST", "/future/user/v1/position/adjust-leverage", &body, 10_000).await {
            Ok(_) => Ok(()),
            Err(e) => if e.contains("same") || e.contains("already") { Ok(()) } else { Err(e) },
        }
    }


    async fn fetch_positions(&self, http: &Client, keys: &ExchangeKeys) -> Result<Vec<PositionInfo>, String> {
        let v = xt_request(http, keys, "GET", "/future/user/v1/position/list", "", 10_000).await?;
        let mut positions = Vec::new();
        if let Some(arr) = v["result"].as_array() {
            for p in arr {
                let sym_raw = p["symbol"].as_str().unwrap_or("").replace('_', "").to_uppercase();
                let size: f64 = p["positionAmt"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                if size.abs() < 1e-12 { continue; }
                let side = p["positionSide"].as_str().unwrap_or("");
                let signed = if side == "SHORT" { -size.abs() } else { size.abs() };
                let entry: f64 = p["avgPrice"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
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
