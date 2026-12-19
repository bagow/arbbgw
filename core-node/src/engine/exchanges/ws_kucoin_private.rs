use std::collections::HashMap;
use tokio::sync::{mpsc, Notify};
use tokio::time::{timeout_at, Instant};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::OnceLock;
use std::time::Duration;
use dashmap::DashMap;

#[derive(Default)]
struct OrderCache {
    orders: DashMap<String, KucoinOrderState>,
    ready: Notify,
}

static KUCOIN_ORDER_CACHE: OnceLock<OrderCache> = OnceLock::new();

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

impl OrderCache {
    fn record(&self, order_id: String, data: &Value) {
        let ready = {
            let mut state = self.orders.entry(order_id).or_default();
            state.record(data);
            !matches!(&*state, KucoinOrderState::Collecting(_))
        };
        if ready {
            // The notification carries no identity. Wake every waiter so an
            // unrelated order cannot consume the intended waiter's signal.
            self.ready.notify_waiters();
        }
    }

    fn take_ready(&self, order_id: &str) -> Option<KucoinOrderState> {
        self.orders
            .remove_if(order_id, |_, state| !matches!(state, KucoinOrderState::Collecting(_)))
            .map(|(_, state)| state)
    }

    async fn wait_until(&self, order_id: &str, deadline: Instant) -> Option<KucoinOrderState> {
        loop {
            // Register before inspecting the cache, including on the first
            // pass when a match may already have arrived before the ACK.
            let wake = self.ready.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            if let Some(state) = self.take_ready(order_id) {
                return Some(state);
            }
            if Instant::now() >= deadline || timeout_at(deadline, wake).await.is_err() {
                return self.take_ready(order_id);
            }
        }
    }
}

// Order identity comes from the signed order response.
pub(super) async fn wait_for_order(order_id: &str) -> Option<KucoinOrderState> {
    let deadline = Instant::now() + Duration::from_millis(150);
    KUCOIN_ORDER_CACHE
        .get_or_init(OrderCache::default)
        .wait_until(order_id, deadline)
        .await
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

// A graceful close and EOF both end the subscription immediately. Keep
// any matches already observed for their original order across reconnects.
fn handle_private_frame(
    cache: &OrderCache,
    frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
) -> bool {
    let text = match frame {
        None | Some(Ok(Message::Close(_))) => return false,
        Some(Err(e)) => {
            tracing::error!("[kucoin_ws_private] Read error: {}", e);
            return false;
        }
        Some(Ok(Message::Text(text))) => text,
        Some(Ok(_)) => return true,
    };
    let Ok(val) = serde_json::from_str::<Value>(&text) else {
        return true;
    };
    match val["type"].as_str() {
        Some("error") => {
            tracing::warn!("[kucoin_ws_private] Private report stream rejected a request");
            return false;
        }
        Some("welcome") => tracing::info!("[kucoin_ws_private] Received welcome message"),
        Some("message")
            if val["topic"].as_str() == Some("/contractMarket/tradeOrders")
                && val["subject"].as_str() == Some("orderChange") =>
        {
            let data = &val["data"];
            if let Some(id) = crate::engine::orders::identity(data, "orderId")
                .filter(|id| !id.is_empty())
            {
                cache.record(id, data);
            }
        }
        _ => {}
    }
    true
}

async fn kucoin_private_ws_loop(api_key: String, api_secret: String, passphrase: String) {
    let cache = KUCOIN_ORDER_CACHE.get_or_init(OrderCache::default);
    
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

        loop {
            tokio::select! {
                frame = read.next() => {
                    if !handle_private_frame(cache, frame) {
                        break;
                    }
                }
                Some(()) = ping_rx.recv() => {
                    let ping_msg = serde_json::json!({
                        "id": uuid::Uuid::new_v4().to_string(),
                        "type": "ping"
                    });
                    if let Err(e) = write.send(Message::Text(ping_msg.to_string())).await {
                        tracing::error!("[kucoin_ws_private] Ping failed: {}", e);
                        break;
                    }
                }
            }
        }

        ping_handle.abort();
        drop(read);
        drop(write);
        tracing::warn!("[kucoin_ws_private] Connection dropped. Reconnecting in 2s...");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    fn fill(contracts: u64) -> Value {
        serde_json::json!({
            "type": "match", "status": "done", "tradeId": "trade-1",
            "matchSize": contracts, "matchPrice": "12.5", "filledSize": contracts
        })
    }

    #[test]
    fn close_eof_and_stream_errors_reconnect_without_consuming_a_fill() {
        let cache = OrderCache::default();
        let text = |value: Value| Some(Ok(Message::Text(value.to_string().into())));
        let mut data = fill(3);
        data["orderId"] = serde_json::json!("own");
        let report = serde_json::json!({
            "type": "message", "topic": "/contractMarket/tradeOrders",
            "subject": "orderChange", "data": data
        });
        assert!(handle_private_frame(&cache, text(report)));
        assert!(!handle_private_frame(&cache, Some(Ok(Message::Close(None)))));
        assert!(!handle_private_frame(&cache, None));
        assert!(!handle_private_frame(&cache, text(serde_json::json!({"type":"error"}))));
        assert!(!handle_private_frame(
            &cache, Some(Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed)),
        ));
        assert!(handle_private_frame(&cache, text(serde_json::json!({"type":"welcome"}))));
        assert!(matches!(
            cache.take_ready("own"),
            Some(KucoinOrderState::Filled { contracts: 3, average_price }) if average_price == 12.5
        ));
        assert!(cache.take_ready("own").is_none());
    }

    #[tokio::test]
    async fn match_before_ack_is_consumed_once_even_at_deadline() {
        let cache = OrderCache::default();
        cache.record("own".into(), &fill(3));
        let state = cache.wait_until("own", Instant::now()).await;
        assert!(matches!(
            state,
            Some(KucoinOrderState::Filled { contracts: 3, average_price }) if average_price == 12.5
        ));
        assert!(cache.wait_until("own", Instant::now()).await.is_none());
    }

    #[tokio::test]
    async fn each_sleeping_waiter_consumes_only_its_own_fill() {
        let cache = OrderCache::default();
        let deadline = Instant::now() + Duration::from_secs(30);
        let first = cache.wait_until("first", deadline);
        let second = cache.wait_until("second", deadline);
        tokio::pin!(first, second);
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(second.as_mut()).is_pending());

        cache.record("second".into(), &fill(4));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(matches!(
            futures_util::poll!(second.as_mut()),
            Poll::Ready(Some(KucoinOrderState::Filled { contracts: 4, .. }))
        ));
        cache.record("first".into(), &fill(3));
        assert!(matches!(
            futures_util::poll!(first.as_mut()),
            Poll::Ready(Some(KucoinOrderState::Filled { contracts: 3, .. }))
        ));
    }

    #[tokio::test]
    async fn missing_match_evidence_wakes_waiter_for_lookup() {
        let cache = OrderCache::default();
        let wait = cache.wait_until("own", Instant::now() + Duration::from_secs(30));
        tokio::pin!(wait);
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        cache.record(
            "own".into(),
            &serde_json::json!({"type": "filled", "status": "done", "filledSize": 3}),
        );
        assert!(matches!(
            futures_util::poll!(wait.as_mut()),
            Poll::Ready(Some(KucoinOrderState::Lookup))
        ));
    }

    #[tokio::test]
    async fn timeout_does_not_consume_partial_matches() {
        let cache = OrderCache::default();
        let mut partial = fill(3);
        partial["status"] = serde_json::json!("match");
        cache.record("own".into(), &partial);
        let deadline = Instant::now() + Duration::from_millis(1);
        assert!(cache.wait_until("own", deadline).await.is_none());
        cache.record(
            "own".into(),
            &serde_json::json!({"type": "filled", "status": "done", "filledSize": 3}),
        );
        assert!(matches!(
            cache.take_ready("own"),
            Some(KucoinOrderState::Filled { contracts: 3, .. })
        ));
    }
}
