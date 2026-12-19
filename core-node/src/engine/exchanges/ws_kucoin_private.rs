use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::OnceLock;
use std::time::Duration;
use dashmap::DashMap;

// Order identity comes from the signed order response.
pub static KUCOIN_ORDER_CACHE: OnceLock<Arc<DashMap<String, KucoinOrderState>>> = OnceLock::new();

#[derive(Debug)]
pub enum KucoinOrderState {
    // tradeId -> (contracts, execution price)
    Collecting(HashMap<String, (u64, f64)>),
    Filled { contracts: u64, average_price: f64 },
    Lookup,
}

impl Default for KucoinOrderState {
    fn default() -> Self {
        Self::Collecting(HashMap::new())
    }
}

impl KucoinOrderState {
    // https://www.kucoin.com/docs-new/3470090w0
    // A final match can itself be done. A separate filled event supplies
    // cumulative size but its price is the order price, not a match price.
    pub(super) fn record(&mut self, data: &Value) {
        use crate::engine::orders::{identity, number};
        let Self::Collecting(matches) = self else {
            return;
        };
        let kind = data["type"].as_str().unwrap_or_default();
        let done = data["status"].as_str() == Some("done");
        let size = |key| identity(data, key)?.parse::<u64>().ok().filter(|n| *n > 0);
        if kind == "match" {
            let (Some(id), Some(qty), Some(price)) = (
                identity(data, "tradeId").filter(|id| !id.is_empty()),
                size("matchSize"),
                number(data, "matchPrice").ok().filter(|p| *p > 0.0),
            ) else {
                *self = Self::Lookup;
                return;
            };
            if matches
                .insert(id, (qty, price))
                .is_some_and(|old| old != (qty, price))
            {
                *self = Self::Lookup;
                return;
            }
        }
        if !done && !matches!(kind, "filled" | "canceled") {
            return;
        }
        // A missed match, cancel or malformed terminal event must be resolved
        // by orderId. Never infer a zero fill from an empty local cache.
        let fills = std::mem::take(matches);
        *self = Self::Lookup;
        if !done || !matches!(kind, "filled" | "match") {
            return;
        }
        let Some(expected) = size("filledSize") else {
            return;
        };
        if data.get("size").is_some() && size("size") != Some(expected) {
            return;
        }
        let mut contracts = 0_u64;
        let mut weighted_price = 0.0;
        for (qty, price) in fills.into_values() {
            let Some(total) = contracts.checked_add(qty) else {
                return;
            };
            contracts = total;
            weighted_price += qty as f64 * price;
        }
        if contracts == expected && weighted_price.is_finite() && weighted_price > 0.0 {
            *self = Self::Filled {
                contracts,
                average_price: weighted_price / contracts as f64,
            };
        }
    }
}

pub fn get_order_cache() -> Arc<DashMap<String, KucoinOrderState>> {
    KUCOIN_ORDER_CACHE.get_or_init(|| Arc::new(DashMap::new())).clone()
}

// Ensure the private WS is running for this set of keys
static WS_RUNNING: OnceLock<tokio::sync::Mutex<bool>> = OnceLock::new();

pub async fn ensure_private_ws(api_key: &str, api_secret: &str, passphrase: &str) {
    let mutex = WS_RUNNING.get_or_init(|| tokio::sync::Mutex::new(false));
    let mut is_running = mutex.lock().await;
    if *is_running {
        return;
    }
    
    let key = api_key.to_string();
    let secret = api_secret.to_string();
    let pass = passphrase.to_string();
    
    tokio::spawn(async move {
        kucoin_private_ws_loop(key, secret, pass).await;
    });
    
    *is_running = true;
}

async fn get_bullet_private(api_key: &str, api_secret: &str, passphrase: &str) -> Result<(String, String), String> {
    let path = "/api/v1/bullet-private";
    let v = super::ws_kucoin::send_kucoin_request(
        api_key, api_secret, passphrase,
        "POST", path, "", 10000,
    ).await?;

    if v["code"].as_str() != Some("200000") {
        return Err(format!("Failed to get bullet-private: {}", v));
    }

    let token = v["data"]["token"].as_str().ok_or("No token in bullet-private")?.to_string();
    let endpoint = v["data"]["instanceServers"][0]["endpoint"].as_str().ok_or("No endpoint")?.to_string();
    
    Ok((token, endpoint))
}

async fn kucoin_private_ws_loop(api_key: String, api_secret: String, passphrase: String) {
    let cache = get_order_cache();
    
    loop {
        tracing::info!("[kucoin_ws_private] Fetching bullet-private token...");
        let (token, endpoint) = match get_bullet_private(&api_key, &api_secret, &passphrase).await {
            Ok(res) => res,
            Err(e) => {
                tracing::error!("[kucoin_ws_private] bullet-private error: {}. Retrying in 5s...", e);
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
        };

        let connect_id = uuid::Uuid::new_v4().to_string();
        let ws_url = format!("{}?token={}&connectId={}", endpoint, token, connect_id);

        let (ws_stream, _) = match connect_async(&ws_url).await {
            Ok(res) => res,
            Err(e) => {
                tracing::error!("[kucoin_ws_private] connection failed: {}. Retrying in 2s...", e);
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };

        tracing::info!("[kucoin_ws_private] Connected to KuCoin Private Futures WS!");
        let (mut write, mut read) = ws_stream.split();

        // Send subscription
        let sub_msg = serde_json::json!({
            "id": connect_id,
            "type": "subscribe",
            "topic": "/contractMarket/tradeOrders",
            "privateChannel": true,
            "response": true
        });

        if let Err(e) = write.send(Message::Text(sub_msg.to_string())).await {
            tracing::error!("[kucoin_ws_private] Subscribe send failed: {}", e);
            continue;
        }

        // Ping task
        let (ping_tx, mut ping_rx) = mpsc::channel::<()>(1);
        let ping_handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(18)).await; // KuCoin ping is typically 18s or 50s
                if ping_tx.send(()).await.is_err() {
                    break;
                }
            }
        });

        let mut _read_failed = false;

        loop {
            tokio::select! {
                Some(msg_res) = read.next() => {
                    match msg_res {
                        Ok(Message::Text(t)) => {
                            if let Ok(val) = serde_json::from_str::<Value>(&t) {
                                if val["type"].as_str() == Some("message") && val["topic"].as_str() == Some("/contractMarket/tradeOrders") {
                                    let subject = val["subject"].as_str().unwrap_or("");
                                    if subject == "orderChange" {
                                        let data = &val["data"];
                                        if let Some(id) = crate::engine::orders::identity(data, "orderId")
                                            .filter(|id| !id.is_empty())
                                        {
                                            cache.entry(id).or_default().record(data);
                                        }
                                    }
                                } else if val["type"].as_str() == Some("welcome") {
                                    tracing::info!("[kucoin_ws_private] Received welcome message");
                                }
                            }
                        }
                        Ok(Message::Ping(_)) => {} // tungstenite handles pong
                        Err(e) => {
                            tracing::error!("[kucoin_ws_private] Read error: {}", e);
                            _read_failed = true;
                            break;
                        }
                        _ => {}
                    }
                }
                Some(()) = ping_rx.recv() => {
                    let ping_msg = serde_json::json!({
                        "id": uuid::Uuid::new_v4().to_string(),
                        "type": "ping"
                    });
                    if let Err(e) = write.send(Message::Text(ping_msg.to_string())).await {
                        tracing::error!("[kucoin_ws_private] Ping failed: {}", e);
                        _read_failed = true;
                        break;
                    }
                }
                else => {
                    _read_failed = true;
                    break;
                }
            }
        }

        ping_handle.abort();
        if _read_failed {
            tracing::warn!("[kucoin_ws_private] Connection dropped. Reconnecting in 2s...");
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}
