use async_trait::async_trait;
use reqwest::Client;

use serde_json::Value;
use std::time::Duration;

use super::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::{bybit_sign, now_ms, ExchangeKeys};

pub struct BybitConnector;

#[async_trait]
impl ExchangeConnector for BybitConnector {
    async fn fetch_balances(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<(f64, f64), String> {
        let ts = now_ms().to_string();
        let recv = "10000";
        let qs = "accountType=UNIFIED&coin=USDT";
        let sig = bybit_sign(&keys.bybit_secret, &ts, &keys.bybit_key, recv, qs);

        let url = format!("https://api.bybit.com/v5/account/wallet-balance?{}", qs);
        let resp = http.get(&url)
            .header("X-BAPI-API-KEY", &keys.bybit_key)
            .header("X-BAPI-TIMESTAMP", &ts)
            .header("X-BAPI-RECV-WINDOW", recv)
            .header("X-BAPI-SIGN", &sig)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|e| format!("Bybit HTTP error: {}", e))?;

        let v: Value = resp.json().await.map_err(|e| format!("Bybit JSON error: {}", e))?;
        if v["retCode"].as_i64() != Some(0) {
            return Err(format!("Bybit API error: {}", v["retMsg"].as_str().unwrap_or("?")));
        }

        let coin_obj = v["result"]["list"].as_array()
            .and_then(|arr| arr.first())
            .and_then(|first| {
                first["coin"].as_array().and_then(|coins| {
                    coins.iter().find(|c| c["coin"].as_str() == Some("USDT")).cloned()
                })
            });
        if let Some(coin_ref) = coin_obj {
            let wallet: f64 = coin_ref["walletBalance"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let equity: f64 = coin_ref["equity"].as_str().and_then(|s| s.parse().ok()).unwrap_or(wallet);
            let available: f64 = coin_ref["availableToWithdraw"].as_str().and_then(|s| s.parse().ok())
                .or_else(|| coin_ref["availableBalance"].as_str().and_then(|s| s.parse().ok())).unwrap_or(wallet);
            return Ok((equity, available));
        }
        Ok((0.0, 0.0))
    }

    async fn fetch_taker_fee(&self, _http: &Client, _keys: &ExchangeKeys, _pair: &str) -> Result<f64, String> {
        // Bybit default taker fee; rarely changes, cached at startup
        Ok(0.00055)
    }

    async fn ensure_leverage(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        leverage: f64,
    ) -> Result<(), String> {
        use super::ws_bybit::send_bybit_ws_request;
        let _ = super::ws_bybit::get_or_init_bybit_ws(keys.bybit_key.clone(), keys.bybit_secret.clone());
        let req_id = uuid::Uuid::new_v4().to_string();
        let ws_req = serde_json::json!({
            "reqId": req_id,
            "header": {"X-BAPI-TIMESTAMP": now_ms().to_string(), "X-BAPI-RECV-WINDOW": "5000"},
            "op": "position.set-leverage",
            "args": [{"category": "linear", "symbol": pair, "buyLeverage": leverage.to_string(), "sellLeverage": leverage.to_string()}]
        });
        let _ = send_bybit_ws_request(ws_req).await;
        Ok(())
    }


    async fn fetch_positions(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<Vec<PositionInfo>, String> {
        let mut positions = Vec::new();
        let mut cursor = String::new();

        // Bybit V5 uses cursor-based pagination. We must loop until no more pages.
        // Safety limit: 5 pages max (each page ~20 positions = 100 positions total).
        for page in 0..5 {
            let qs = if cursor.is_empty() {
                "category=linear&settleCoin=USDT".to_string()
            } else {
                format!("category=linear&settleCoin=USDT&cursor={}", cursor)
            };

            let ts = now_ms().to_string();
            let recv = "10000";
            let sig = bybit_sign(&keys.bybit_secret, &ts, &keys.bybit_key, recv, &qs);

            let url = format!("https://api.bybit.com/v5/position/list?{}", qs);
            let resp = http.get(&url)
                .header("X-BAPI-API-KEY", &keys.bybit_key)
                .header("X-BAPI-TIMESTAMP", &ts)
                .header("X-BAPI-RECV-WINDOW", recv)
                .header("X-BAPI-SIGN", &sig)
                .timeout(Duration::from_secs(10))
                .send()
                .await
                .map_err(|e| format!("Bybit HTTP error: {}", e))?;

            let v: Value = resp.json().await.map_err(|e| format!("Bybit JSON error: {}", e))?;
            if v["retCode"].as_i64() != Some(0) {
                return Err(format!("Bybit API error: {}", v["retMsg"].as_str().unwrap_or("?")));
            }

            if let Some(arr) = v["result"]["list"].as_array() {
                for p in arr {
                    let size: f64 = p["size"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                    if size.abs() < 1e-12 { continue; }
                    let side = p["side"].as_str().unwrap_or("");
                    let signed_size = if side == "Sell" { -size } else { size };
                    positions.push(PositionInfo {
                        symbol: p["symbol"].as_str().unwrap_or("").to_string(),
                        size: signed_size,
                        entry_price: p["avgPrice"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
                        unrealized_pnl: p["unrealisedPnl"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
                        realized_pnl: p["cumRealisedPnl"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
                        accumulated_fee: 0.0,
                        accumulated_funding: 0.0,
                    });
                }
            }

            // Check for next page cursor
            let next_cursor = v["result"]["nextPageCursor"].as_str().unwrap_or("");
            if next_cursor.is_empty() {
                break; // No more pages
            }
            if page > 0 {
                tracing::debug!("[bybit] fetch_positions pagination: page={} cursor={} total_so_far={}", page + 1, next_cursor, positions.len());
            }
            cursor = next_cursor.to_string();
        }
        Ok(positions)
    }

}
