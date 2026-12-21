use async_trait::async_trait;
use reqwest::Client;
use serde_json::{json, Value};
use std::time::Duration;

use super::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::{now_ms, ExchangeKeys};

pub struct KucoinConnector;

fn public_depth_number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|raw| raw.parse().ok()))
        .filter(|number| number.is_finite())
}

fn parse_public_depth_side(
    value: &Value,
    multiplier: f64,
) -> Result<Vec<(f64, f64)>, String> {
    if !multiplier.is_finite() || multiplier <= 0.0 {
        return Err("Invalid KuCoin contract multiplier".into());
    }
    let levels = value
        .as_array()
        .ok_or("KuCoin public depth side is not an array")?;
    if levels.is_empty() || levels.len() > 20 {
        return Err("KuCoin public depth side has invalid length".into());
    }
    levels
        .iter()
        .map(|level| {
            let level = level
                .as_array()
                .filter(|level| level.len() >= 2)
                .ok_or("Invalid KuCoin public depth level")?;
            let price = public_depth_number(&level[0])
                .filter(|price| *price > 0.0)
                .ok_or("Invalid KuCoin public depth price")?;
            let contracts = public_depth_number(&level[1])
                .filter(|quantity| *quantity > 0.0)
                .ok_or("Invalid KuCoin public depth quantity")?;
            let quantity = contracts * multiplier;
            if !quantity.is_finite() || quantity <= 0.0 {
                return Err("Invalid KuCoin public depth physical quantity".into());
            }
            Ok((price, quantity))
        })
        .collect()
}

fn parse_public_depth_snapshot(
    body: &Value,
    pair: &str,
    multiplier: f64,
    received_ms: i64,
) -> Result<crate::state::L2Snapshot, String> {
    if body["code"].as_str() != Some("200000") {
        return Err(format!("KuCoin public depth rejected: {}", body["code"]));
    }
    let data = body
        .get("data")
        .filter(|value| value.is_object())
        .ok_or("KuCoin public depth response has no data")?;
    let symbol = managed_kucoin_symbol(pair);
    if data["symbol"].as_str() != Some(symbol.as_str()) {
        return Err("KuCoin public depth symbol mismatch".into());
    }
    let timestamp_ns = data["ts"]
        .as_i64()
        .or_else(|| data["ts"].as_str().and_then(|raw| raw.parse().ok()))
        .ok_or("KuCoin public depth response has no timestamp")?;
    let updated_ms = timestamp_ns / 1_000_000;
    // This is the timestamp on the response itself. A later concurrent
    // cache write cannot explain an exchange time after receipt.
    let age_ms = received_ms.saturating_sub(updated_ms);
    if updated_ms <= 0 || !(0..=750).contains(&age_ms) {
        return Err(format!("Stale KuCoin public depth snapshot: {age_ms}ms"));
    }
    let bids = parse_public_depth_side(&data["bids"], multiplier)?;
    let asks = parse_public_depth_side(&data["asks"], multiplier)?;
    if bids[0].0 >= asks[0].0
        || bids.windows(2).any(|levels| levels[1].0 >= levels[0].0)
        || asks.windows(2).any(|levels| levels[1].0 <= levels[0].0)
    {
        return Err("KuCoin public depth snapshot is crossed or unsorted".into());
    }
    Ok(crate::state::L2Snapshot {
        bids,
        asks,
        updated_ms,
        received_ms,
        kucoin_pro: false,
        kucoin_pro_sequence: 0,
        binance_update_id: 0,
        binance_transaction_ms: 0,
    })
}

/// Fetch a bounded public futures book while the 10 ms Pro stream is warming.
/// The exchange timestamp, symbol and contract multiplier remain mandatory;
/// receipt time is never substituted for stale market data.
pub async fn fetch_public_depth_snapshot(
    http: &Client,
    pair: &str,
    multiplier: f64,
) -> Result<crate::state::L2Snapshot, String> {
    let response = http
        .get("https://api-futures.kucoin.com/api/v1/level2/depth20")
        .query(&[("symbol", managed_kucoin_symbol(pair))])
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .map_err(|error| format!("KuCoin public depth request failed: {error}"))?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("Invalid KuCoin public depth response: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "KuCoin public depth returned HTTP {}",
            status.as_u16(),
        ));
    }
    parse_public_depth_snapshot(&body, pair, multiplier, now_ms())
}

#[async_trait]
impl ExchangeConnector for KucoinConnector {
    async fn symbol_has_no_open_orders(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
    ) -> Result<bool, String> {
        let data = kucoin_managed_call(
            keys,
            "GET",
            &format!(
                "/api/v1/orders?status=active&symbol={}&pageSize=1",
                managed_kucoin_symbol(pair)
            ),
            "",
        )
        .await?;
        Ok(data["items"]
            .as_array()
            .ok_or("Invalid KuCoin open orders")?
            .is_empty()
            && data["totalNum"].as_i64() == Some(0))
    }

    async fn funding_events(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        from: i64,
        to: i64,
    ) -> Result<Vec<crate::engine::orders::FundingEvent>, String> {
        use crate::engine::orders::{identity, number, FundingEvent};
        let symbol = managed_kucoin_symbol(pair);
        let mut windows = vec![(from, to)];
        let mut out = Vec::new();
        let mut requests = 0;
        while let Some((start, end)) = windows.pop() {
            requests += 1;
            if requests > 100 {
                return Err("KuCoin funding pagination incomplete".into());
            }
            let path = format!(
                "/api/v1/funding-history?symbol={symbol}&startAt={start}&endAt={end}&maxCount=100"
            );
            let v = super::ws_kucoin::send_kucoin_request(
                &keys.kucoin_key,
                &keys.kucoin_secret,
                &keys.kucoin_passphrase,
                "GET",
                &path,
                "",
                3000,
            )
            .await?;
            if v["code"].as_str() != Some("200000") {
                return Err("KuCoin funding request failed".into());
            }
            let more = v["data"]["hasMore"]
                .as_bool()
                .ok_or("Missing KuCoin funding pagination")?;
            if more {
                if end <= start {
                    return Err("Ambiguous KuCoin funding page boundary".into());
                }
                let mid = start + (end - start) / 2;
                windows.push((start, mid));
                windows.push((mid + 1, end));
                continue;
            }
            let rows = v["data"]["dataList"]
                .as_array()
                .ok_or("Invalid KuCoin funding ledger")?;
            for r in rows {
                if r["symbol"].as_str() != Some(symbol.as_str())
                    || r["settleCurrency"].as_str() != Some("USDT")
                {
                    return Err("KuCoin funding attribution mismatch".into());
                }
                let time_ms = number(r, "timePoint")? as i64;
                if time_ms < start || time_ms > end {
                    return Err("KuCoin funding outside requested range".into());
                }
                out.push(FundingEvent {
                    id: identity(r, "id").ok_or("Missing KuCoin funding identity")?,
                    time_ms,
                    cost: -number(r, "funding")?,
                });
            }
        }
        Ok(out)
    }
    fn supports_managed_orders(&self) -> bool {
        true
    }
    async fn submit_managed(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        entry_since: Option<std::time::Instant>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        r.validate()?;
        super::ws_kucoin_private::ensure_private_ws(
            &keys.kucoin_key,
            &keys.kucoin_secret,
            &keys.kucoin_passphrase,
        )
        .await;
        let n = r.quantity / r.multiplier;
        if !crate::engine::orders::contract_count_is_integral(n) {
            return Err("Off-grid KuCoin quantity".into());
        }
        let mut body = json!({"clientOid":r.client_id,"symbol":managed_kucoin_symbol(&r.pair),"side":if r.is_buy{"buy"}else{"sell"},"type":if r.limit_price>0.0{"limit"}else{"market"},"size":n.round() as i64,"leverage":r.leverage.to_string(),"marginMode":"CROSS","reduceOnly":r.reduce_only});
        if r.limit_price > 0.0 {
            body["price"] = json!(format!(
                "{:.8}",
                crate::engine::orders::bounded_price(r.limit_price, r.tick_size, r.is_buy)
            ));
            body["timeInForce"] = json!("IOC");
        }
        let v = match super::ws_kucoin_order::send_order(
            &keys.kucoin_key,
            &keys.kucoin_secret,
            &keys.kucoin_passphrase,
            body,
            2000,
            entry_since,
        ).await {
            Ok(response) => response,
            Err(super::ws_queue::Failure::NotSent(reason)) => {
                tracing::warn!("[kucoin_order_ws] local order rejection before write: {reason}");
                return Ok(crate::engine::orders::OrderObservation::rejected());
            }
            Err(error) => return Err(format!("KuCoin submit: {error}")),
        };
        if v["code"].as_str() != Some("200000") {
            if matches!(
                v["code"].as_str(),
                Some(
                    "400001"
                        | "400002"
                        | "400003"
                        | "400004"
                        | "400005"
                        | "400006"
                        | "400007"
                        | "100001"
                        | "300003"
                        | "300004"
                        | "300005"
                        | "300009"
                        | "300011"
                        | "300012"
                )
            ) {
                return Ok(crate::engine::orders::OrderObservation::rejected());
            }
            return Err(format!(
                "KuCoin submission outcome unknown code={}",
                v["code"]
            ));
        }
        let order_id = crate::engine::orders::identity(&v["data"], "orderId")
            .filter(|id| !id.trim().is_empty())
            .ok_or("KuCoin accepted managed order without order id")?;
        if let Some(state) = super::ws_kucoin_private::wait_for_order(&order_id).await {
            return Ok(managed_kucoin_ws_observation(&order_id, &state, r));
        }
        Ok(crate::engine::orders::OrderObservation::pending(Some(
            order_id,
        )))
    }
    async fn query_managed(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        oid: Option<&str>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        // Do not block the hedge-critical path on a second fill-history request.
        // A missing fee remains None (and therefore reserved conservatively) until
        // the background exchange-ledger reconciliation verifies final accounting.
        let (observation, _) = lookup_managed_kucoin(keys, r, oid).await?;
        Ok(observation)
    }
    async fn reconcile_managed(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        oid: Option<&str>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        let (mut observation, order) = lookup_managed_kucoin(keys, r, oid).await?;
        if observation.filled_quantity > 0.0 && observation.fee.is_none() {
            let order_id = observation
                .order_id
                .as_deref()
                .ok_or("KuCoin filled order has no exchange id")?;
            // Anchor the history request to the same verified order snapshot.
            let created_ms = crate::engine::orders::number(&order, "createdAt")? as i64;
            let path = kucoin_fill_history_path(order_id, created_ms, now_ms())?;
            let fills = super::ws_kucoin::send_kucoin_request(
                &keys.kucoin_key,
                &keys.kucoin_secret,
                &keys.kucoin_passphrase,
                "GET",
                &path,
                "",
                3000,
            )
            .await?;
            observation.fee = Some(parse_kucoin_fill_fee(
                &fills,
                &r.pair,
                order_id,
                observation.filled_quantity,
                r.multiplier,
            )?);
        }
        Ok(observation)
    }
    async fn fetch_balances(
        &self,
        __http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<(f64, f64), String> {
        let path = "/api/v1/account-overview?currency=USDT";
        let v = super::ws_kucoin::send_kucoin_request(
            &keys.kucoin_key,
            &keys.kucoin_secret,
            &keys.kucoin_passphrase,
            "GET",
            path,
            "",
            10000,
        )
        .await?;
        let avail = v["data"]["availableBalance"]
            .as_f64()
            .or_else(|| {
                v["data"]["availableBalance"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
            })
            .unwrap_or(0.0);
        let equity = v["data"]["accountEquity"]
            .as_f64()
            .or_else(|| {
                v["data"]["accountEquity"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
            })
            .unwrap_or(0.0);
        Ok((equity, avail))
    }

    async fn fetch_taker_fee(&self, _http: &Client, keys: &ExchangeKeys, pair: &str) -> Result<f64, String> {
        let symbol = managed_kucoin_symbol(pair);
        let path = format!("/api/v1/trade-fees?symbol={symbol}");
        let v = super::ws_kucoin::send_kucoin_request(
            &keys.kucoin_key,
            &keys.kucoin_secret,
            &keys.kucoin_passphrase,
            "GET",
            &path,
            "",
            10000,
        )
        .await?;
        let taker = v["data"]["takerFeeRate"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| v["data"]["takerFeeRate"].as_f64())
            .ok_or_else(|| "Failed to parse KuCoin symbol fee".to_string())?;
        if !(0.0..=0.01).contains(&taker) {
            return Err("KuCoin returned an invalid taker fee".into());
        }
        Ok(taker)
    }

    async fn ensure_leverage(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        leverage: f64,
    ) -> Result<(), String> {
        let symbol = managed_kucoin_symbol(pair);
        let margin_path = format!("/api/v2/position/getMarginMode?symbol={symbol}");
        let leverage_path = format!("/api/v2/getCrossUserLeverage?symbol={symbol}");
        // These are independent, read-only confirmations. Starting them together
        // avoids consuming a short-lived edge with three sequential network trips.
        let (position_mode, mode, current) = tokio::join!(
            kucoin_managed_call(keys, "GET", "/api/v2/position/getPositionMode", ""),
            kucoin_managed_call(keys, "GET", &margin_path, ""),
            kucoin_managed_call(keys, "GET", &leverage_path, ""),
        );
        let position_mode = position_mode?;
        let mode = mode?;
        let current = current?;
        // Only the independent reads are concurrent; any required account
        // mutation below remains ordered and is authoritatively re-verified.
        if position_mode["positionMode"].as_i64() != Some(0) {
            return Err("Managed execution requires KuCoin one-way mode".into());
        }
        if mode["symbol"].as_str() != Some(symbol.as_str()) {
            return Err("KuCoin margin symbol mismatch".into());
        }
        if !matches!(mode["marginMode"].as_str(), Some("CROSS" | "ISOLATED")) {
            return Err("Unknown KuCoin margin mode".into());
        }
        if mode["marginMode"].as_str() != Some("CROSS") {
            let changed = kucoin_managed_call(
                keys,
                "POST",
                "/api/v2/position/changeMarginMode",
                &json!({"symbol":symbol,"marginMode":"CROSS"}).to_string(),
            )
            .await?;
            if changed["symbol"].as_str() != Some(symbol.as_str())
                || changed["marginMode"].as_str() != Some("CROSS")
            {
                return Err("KuCoin cross margin not confirmed".into());
            }
        }
        if !kucoin_leverage_matches(&current, &symbol, leverage) {
            let changed = kucoin_managed_call(
                keys,
                "POST",
                "/api/v2/changeCrossUserLeverage",
                &json!({"symbol":symbol,"leverage":leverage.to_string()}).to_string(),
            )
            .await?;
            if changed.as_bool() != Some(true) {
                return Err("KuCoin leverage change not acknowledged".into());
            }
            let confirmed = kucoin_managed_call(keys, "GET", &leverage_path, "").await?;
            if !kucoin_leverage_matches(&confirmed, &symbol, leverage) {
                return Err("KuCoin cross leverage not confirmed".into());
            }
        }
        Ok(())
    }

    async fn fetch_positions(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<Vec<PositionInfo>, String> {
        let path = "/api/v1/positions";
        let v = super::ws_kucoin::send_kucoin_request(
            &keys.kucoin_key,
            &keys.kucoin_secret,
            &keys.kucoin_passphrase,
            "GET",
            path,
            "",
            10000,
        )
        .await?;
        let code = v["code"].as_str().unwrap_or("");
        if code != "200000" {
            return Err(format!("Kucoin API returned error: {}", v));
        }
        parse_kucoin_positions(&v)
    }
}

fn parse_kucoin_positions(v: &Value) -> Result<Vec<PositionInfo>, String> {
    let mut positions = Vec::new();
    let arr = v["data"].as_array().ok_or("Malformed KuCoin positions")?;
    for p in arr {
        let qty = crate::engine::orders::number(p, "currentQty")?;
        if qty.abs() < 1e-12 {
            continue;
        }
        let raw_sym = p["symbol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("Missing KuCoin position symbol")?;
        // An inverse contract has different units. Keep unsupported positions
        // visible to the unowned-position check without letting symbols_match
        // alias them to a USDT leg after generic symbol normalization.
        let std_sym = crate::engine::utils::kucoin_usdt_pair(raw_sym)
            .unwrap_or_else(|| format!("kucoin:{raw_sym}"));
        let realized = p["realisedPnl"]
            .as_f64()
            .or_else(|| p["realisedPnl"].as_str().and_then(|s| s.parse().ok()))
            .unwrap_or(0.0);
        positions.push(PositionInfo {
            symbol: std_sym,
            size: qty,
            entry_price: p["avgEntryPrice"]
                .as_f64()
                .or_else(|| p["avgEntryPrice"].as_str().and_then(|s| s.parse().ok()))
                .unwrap_or(0.0),
            unrealized_pnl: p["unrealisedPnl"]
                .as_f64()
                .or_else(|| p["unrealisedPnl"].as_str().and_then(|s| s.parse().ok()))
                .unwrap_or(0.0),
            realized_pnl: realized,
            accumulated_fee: 0.0,
            accumulated_funding: 0.0,
        });
    }
    Ok(positions)
}

#[cfg(test)]
mod position_tests {
    use super::*;
    use crate::engine::utils::symbols_match;

    #[test]
    fn inverse_positions_remain_visible_and_never_offset_managed_usdt_contracts() {
        let v = json!({"data": [
            {"symbol":"ETHUSDTM","currentQty":2},
            {"symbol":"ETHUSDM","currentQty":-2},
            {"symbol":"XBTUSDM","currentQty":"1"},
            {"symbol":"XBTUSDTM","currentQty":"-1"},
            {"symbol":"AIXBTUSDTM","currentQty":"3"},
            {"symbol":"ET-HUSDTM","currentQty":12},
            {"symbol":"SOLUSDM","currentQty":0}
        ]});
        let positions = parse_kucoin_positions(&v).unwrap();
        assert_eq!(positions.len(), 6);
        let size = |pair: &str| positions.iter()
            .filter(|p| symbols_match(&p.symbol, pair))
            .map(|p| p.size)
            .sum::<f64>();
        assert_eq!(size("ETHUSDT"), 2.0);
        assert_eq!(size("BTCUSDT"), -1.0);
        assert_eq!(size("AIXBTUSDT"), 3.0);
        assert_eq!(size("AIBTCUSDT"), 0.0);
        assert_eq!(positions[1].symbol, "kucoin:ETHUSDM");
        assert_eq!(positions[2].symbol, "kucoin:XBTUSDM");
        assert!(parse_kucoin_positions(&json!({"data":[{"currentQty":1}]})).is_err());
    }
}

pub(crate) fn managed_kucoin_symbol(pair: &str) -> String {
    if pair == "BTCUSDT" {
        "XBTUSDTM".into()
    } else {
        format!("{}M", pair)
    }
}

#[cfg(test)]
mod public_depth_tests {
    use super::*;

    fn response(timestamp_ns: i64) -> Value {
        json!({
            "code": "200000",
            "data": {
                "symbol": "NILUSDTM",
                "sequence": 42,
                "ts": timestamp_ns,
                "bids": [["0.1273", "2"], [0.1272, 3]],
                "asks": [["0.1274", "4"], [0.1275, 5]]
            }
        })
    }

    #[test]
    fn public_depth_parser_requires_fresh_identity_and_converts_contracts() {
        let book = parse_public_depth_snapshot(
            &response(9_800_000_000),
            "NILUSDT",
            10.0,
            10_000,
        )
        .unwrap();
        assert_eq!(book.updated_ms, 9_800);
        assert!(!book.kucoin_pro);
        assert_eq!(book.bids[0], (0.1273, 20.0));
        assert_eq!(book.asks[1], (0.1275, 50.0));

        let mut wrong = response(9_800_000_000);
        wrong["data"]["symbol"] = json!("OTHERUSDTM");
        assert!(parse_public_depth_snapshot(&wrong, "NILUSDT", 10.0, 10_000).is_err());
        assert!(parse_public_depth_snapshot(
            &response(9_000_000_000),
            "NILUSDT",
            10.0,
            10_000,
        )
        .is_err());
        assert!(parse_public_depth_snapshot(
            &response(9_800_000_000),
            "NILUSDT",
            0.0,
            10_000,
        )
        .is_err());
    }

    #[test]
    fn public_depth_rejects_future_exchange_times_before_book_replacement() {
        let parse = |updated: i64, received| {
            parse_public_depth_snapshot(&response(updated * 1_000_000), "NILUSDT", 10.0, received)
        };
        assert!(parse(0, 5).is_err());
        assert!(parse(9_249, 10_000).is_err());
        assert!(parse(9_250, 10_000).is_ok());
        assert!(parse(10_000, 10_000).is_ok());
        for ahead in [1, 900, 1_000, 1_001] {
            assert!(parse(10_000 + ahead, 10_000).is_err());
        }
    }

    #[test]
    fn newer_rest_book_immediately_revokes_pro_eligibility() {
        use crate::collector::kucoin::{pro_depth_is_fresh, publish_depth_book};
        use crate::state::{L2OrderbookMap, PriceMap};
        let pair = "NILUSDT";
        let prices = PriceMap::default();
        let snapshot = |updated: i64, received| {
            parse_public_depth_snapshot(&response(updated * 1_000_000), pair, 10.0, received)
                .unwrap()
        };
        // Check the age boundary independently for the exchange and local clocks.
        for (updated, received) in [(9_800, 10_000), (10_000, 9_800)] {
            let books = L2OrderbookMap::default();
            assert!(!pro_depth_is_fresh(&books, pair, 10_000));
            // Exercise both cache clocks independently. Only synthesize
            // the reversed clocks here, outside the strict wire parser.
            let mut pro = snapshot(updated, updated);
            pro.received_ms = received;
            pro.kucoin_pro = true;
            pro.kucoin_pro_sequence = 1;
            assert!(publish_depth_book(&books, &prices, pair, pro));
            assert!(pro_depth_is_fresh(&books, pair, 10_550));
            assert!(!pro_depth_is_fresh(&books, pair, 10_551));
            let publish_rest = |stamp| {
                publish_depth_book(&books, &prices, pair, snapshot(stamp, 10_100))
            };
            assert!(!publish_rest(updated));
            assert!(pro_depth_is_fresh(&books, pair, 10_100));
            assert!(publish_rest(updated + 1));
            assert!(!pro_depth_is_fresh(&books, pair, 10_100));
        }
    }

    #[test]
    fn public_depth_parser_rejects_crossed_unsorted_or_malformed_books() {
        let mut crossed = response(9_800_000_000);
        crossed["data"]["asks"][0][0] = json!(0.1272);
        assert!(parse_public_depth_snapshot(&crossed, "NILUSDT", 1.0, 10_000).is_err());

        let mut unsorted = response(9_800_000_000);
        unsorted["data"]["bids"][1][0] = json!(0.1274);
        assert!(parse_public_depth_snapshot(&unsorted, "NILUSDT", 1.0, 10_000).is_err());

        for (side, price) in [("bids", 0.1273), ("asks", 0.1274)] {
            let mut duplicate = response(9_800_000_000);
            duplicate["data"][side][1][0] = json!(price);
            assert!(parse_public_depth_snapshot(&duplicate, "NILUSDT", 1.0, 10_000).is_err());
        }

        let mut malformed = response(9_800_000_000);
        malformed["data"]["asks"][0][1] = json!("nan");
        assert!(parse_public_depth_snapshot(&malformed, "NILUSDT", 1.0, 10_000).is_err());
    }

    #[tokio::test]
    #[ignore = "live KuCoin public depth check"]
    async fn live_public_depth_is_fresh_and_valid() {
        let client = Client::new();
        let mut last_error = None;
        let mut fresh_book = None;
        // KuCoin can occasionally serve a depth20 snapshot just outside the
        // production freshness bound. Production retries on its bounded lane,
        // so the ignored network test should exercise that same behavior
        // instead of failing on one correctly rejected stale response.
        for _ in 0..5 {
            match fetch_public_depth_snapshot(&client, "BTCUSDT", 0.001).await {
                Ok(book) => {
                    fresh_book = Some(book);
                    break;
                }
                Err(error) => last_error = Some(error),
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        let book = fresh_book.unwrap_or_else(|| {
            panic!(
                "KuCoin did not return a fresh BTC depth snapshot after retries: {}",
                last_error.unwrap_or_else(|| "no response".to_string()),
            )
        });
        assert!(!book.bids.is_empty());
        assert!(!book.asks.is_empty());
        assert!(book.bids[0].0 < book.asks[0].0);
        assert!(crate::engine::utils::local_timestamp_is_fresh(
            now_ms(),
            book.updated_ms,
            750,
        ));
    }
}

fn managed_kucoin_ws_observation(
    order_id: &str,
    state: &super::ws_kucoin_private::KucoinOrderState,
    request: &crate::engine::orders::OrderRequest,
) -> crate::engine::orders::OrderObservation {
    use super::ws_kucoin_private::KucoinOrderState;
    use crate::engine::orders::{contract_count_is_integral, OrderObservation, OrderState};
    let pending = || OrderObservation::pending(Some(order_id.to_string()));
    let KucoinOrderState::Filled { contracts, average_price } = *state else {
        return pending();
    };
    // Compare in whole contracts, exactly as submitted. A relative tolerance
    // on base quantity alone can hide a missing contract on large orders.
    let requested = request.quantity / request.multiplier;
    if !contract_count_is_integral(requested) || contracts != requested.round() as u64 {
        return pending();
    }
    let observation = OrderObservation {
        order_id: Some(order_id.to_string()),
        state: OrderState::Filled,
        // Use the same representation as REST dealSize * multiplier. A
        // residual request derived by subtraction may differ by one ULP,
        // moving the journal's first exact-size observation to fee settlement.
        filled_quantity: contracts as f64 * request.multiplier,
        average_price: Some(average_price),
        // The private match stream identifies the fee type but does not prove
        // the complete USDT charge. Reserve until the order ledger confirms it.
        fee: None,
    };
    if observation.validate(request).is_err() {
        return pending();
    }
    observation
}

async fn lookup_managed_kucoin(
    keys: &ExchangeKeys,
    r: &crate::engine::orders::OrderRequest,
    oid: Option<&str>,
) -> Result<(crate::engine::orders::OrderObservation, Value), String> {
    let path = match oid {
        Some(id) if id.trim().is_empty() => return Err("Missing KuCoin order id".into()),
        Some(id) => format!("/api/v1/orders/{id}"),
        None => format!("/api/v1/orders/byClientOid?clientOid={}", r.client_id),
    };
    let order = kucoin_managed_call(keys, "GET", &path, "").await?;
    let observation = parse_managed_kucoin(&order, r, oid)?;
    Ok((observation, order))
}

fn parse_managed_kucoin(
    v: &Value,
    r: &crate::engine::orders::OrderRequest,
    expected_order_id: Option<&str>,
) -> Result<crate::engine::orders::OrderObservation, String> {
    use crate::engine::orders::{identity, number, OrderObservation, OrderState};
    let id = identity(v, "id")
        .filter(|id| !id.trim().is_empty())
        .ok_or("Missing KuCoin order id")?;
    if v["symbol"].as_str() != Some(managed_kucoin_symbol(&r.pair).as_str())
        || v["clientOid"].as_str() != Some(r.client_id.as_str())
        || expected_order_id.is_some_and(|expected| expected != id.as_str())
    {
        return Err("KuCoin identity mismatch".into());
    }
    let contracts = number(v, "dealSize")?;
    let requested = r.quantity / r.multiplier;
    if !crate::engine::orders::contract_count_is_integral(requested)
        || requested.round() < 1.0
        || contracts < 0.0
        || contracts.fract() != 0.0
        || contracts > requested.round()
    {
        return Err("Invalid KuCoin executed contract count".into());
    }
    let qty = contracts * r.multiplier;
    let terminal = if contracts == requested.round() {
        OrderState::Filled
    } else {
        OrderState::Cancelled
    };
    let state = match v["isActive"].as_bool() {
        Some(false) => terminal,
        Some(true) => {
            if qty > 0.0 {
                OrderState::PartiallyFilled
            } else {
                OrderState::Submitted
            }
        }
        None => match v["status"].as_str() {
            Some("done") => terminal,
            Some("open") => OrderState::Submitted,
            _ => return Err("Missing KuCoin order state".into()),
        },
    };
    let fee = if qty == 0.0 && state.terminal() {
        Some(0.0)
    } else if v["feeCurrency"].as_str() == Some("USDT") {
        // A currency label alone cannot confirm a fee, including zero.
        number(v, "fee").ok()
    } else {
        None
    };
    let observation = OrderObservation {
        order_id: Some(id),
        state,
        filled_quantity: qty,
        average_price: if qty > 0.0 {
            Some(number(v, "dealValue")? / qty)
        } else {
            None
        },
        fee,
    };
    observation.validate(r)?;
    Ok(observation)
}

fn parse_kucoin_fill_fee(
    response: &Value,
    pair: &str,
    expected_order_id: &str,
    expected_quantity: f64,
    multiplier: f64,
) -> Result<f64, String> {
    use crate::engine::orders::{contract_count_is_integral, identity, number};
    if response["code"].as_str() != Some("200000") {
        return Err("KuCoin fills lookup rejected".into());
    }
    if expected_order_id.trim().is_empty() || pair.trim().is_empty() {
        return Err("Missing KuCoin fill attribution".into());
    }
    let expected_contracts = expected_quantity / multiplier;
    if !expected_quantity.is_finite()
        || expected_quantity <= 0.0
        || !multiplier.is_finite()
        || multiplier <= 0.0
        || !contract_count_is_integral(expected_contracts)
        || expected_contracts.round() < 1.0
    {
        return Err("Invalid KuCoin fee reconciliation quantity".into());
    }
    let data = &response["data"];
    let items = data["items"]
        .as_array()
        .or_else(|| data["data"].as_array())
        .ok_or("KuCoin fills response has no items")?;
    if items.is_empty() {
        return Err("KuCoin fills response is empty".into());
    }
    if data.get("totalNum").is_some() {
        let total = identity(data, "totalNum")
            .and_then(|n| n.parse::<u64>().ok())
            .ok_or("Invalid KuCoin fill count")?;
        if total > items.len() as u64 {
            return Err("KuCoin fills response is paginated".into());
        }
    }
    let symbol = managed_kucoin_symbol(pair);
    let mut seen = std::collections::HashMap::new();
    let mut contracts = 0.0;
    let mut fee = 0.0;
    for fill in items {
        if fill["symbol"].as_str() != Some(symbol.as_str())
            || identity(fill, "orderId").as_deref() != Some(expected_order_id)
        {
            return Err("KuCoin fill order identity mismatch".into());
        }
        let trade_id = identity(fill, "tradeId")
            .filter(|id| !id.trim().is_empty())
            .ok_or("KuCoin fill has no trade id")?;
        if fill["feeCurrency"].as_str() != Some("USDT") {
            return Err("KuCoin fill fee is not denominated in USDT".into());
        }
        let size = number(fill, "size")?;
        if size <= 0.0 || size.fract() != 0.0 {
            return Err("Invalid KuCoin fill contract count".into());
        }
        // Compare signed costs before deduplicating. A rebate and a charge
        // with the same magnitude are conflicting evidence for one trade.
        let cost = number(fill, "fee")?;
        if let Some(previous) = seen.insert(trade_id, (size, cost)) {
            if previous != (size, cost) {
                return Err("Conflicting KuCoin fill records".into());
            }
            continue;
        }
        contracts += size;
        fee += cost;
    }
    let filled_quantity = contracts * multiplier;
    if !filled_quantity.is_finite() || !fee.is_finite() {
        return Err("Nonfinite KuCoin fill totals".into());
    }
    if contracts != expected_contracts.round()
        || (filled_quantity - expected_quantity).abs() > expected_quantity * 1e-8 + 1e-10
    {
        return Err(format!(
            "KuCoin fills quantity mismatch: expected={expected_quantity} observed={filled_quantity}"
        ));
    }
    Ok(fee)
}

fn kucoin_fill_history_path(
    order_id: &str,
    order_created_ms: i64,
    current_ms: i64,
) -> Result<String, String> {
    if order_id.is_empty() || order_created_ms <= 0 || current_ms < order_created_ms {
        return Err("Invalid KuCoin fill history window".into());
    }
    // KuCoin retains futures fills for three months, but each history query may
    // cover no more than seven days. Anchor the bounded window to the order so
    // reconciliation still works after the endpoint's default recent window.
    const MAX_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;
    let start_ms = order_created_ms.saturating_sub(60_000);
    let end_ms = current_ms.min(start_ms.saturating_add(MAX_WINDOW_MS - 1));
    Ok(format!(
        "/api/v1/fills?orderId={order_id}&startAt={start_ms}&endAt={end_ms}"
    ))
}

#[cfg(test)]
mod managed_ws_tests {
    use super::*;
    use crate::engine::exchanges::ws_kucoin_private::KucoinOrderState;
    use crate::engine::orders::{OrderRequest, OrderState};

    fn request() -> OrderRequest {
        OrderRequest {
            client_id: "managed-test".into(),
            pair: "NILUSDT".into(),
            is_buy: true,
            quantity: 47.0,
            limit_price: 0.13,
            reduce_only: false,
            multiplier: 1.0,
            tick_size: 0.00001,
            leverage: 2.0,
        }
    }

    fn matched(id: &str, qty: u64, price: &str) -> Value {
        json!({
            "type": "match", "status": "match", "tradeId": id,
            "matchSize": qty.to_string(), "matchPrice": price
        })
    }

    fn filled(qty: u64) -> Value {
        json!({
            "status": "done", "type": "filled", "filledSize": qty.to_string(),
            "size": qty.to_string(), "price": "0.13"
        })
    }

    fn assert_pending(state: &KucoinOrderState, request: &OrderRequest) {
        let o = managed_kucoin_ws_observation("order-1", state, request);
        assert_eq!(o.state, OrderState::Submitted);
        assert_eq!(o.order_id.as_deref(), Some("order-1"));
        assert_eq!(o.fee, None);
        assert_eq!(o.average_price, None);
    }

    #[test]
    fn private_ws_done_report_can_complete_managed_fill_without_rest_lookup() {
        let mut state = KucoinOrderState::default();
        let mut event = matched("t1", 47, "0.12736");
        event["status"] = json!("done");
        event["filledSize"] = json!("47");
        state.record(&event);
        let observation = managed_kucoin_ws_observation("order-1", &state, &request());
        assert_eq!(observation.state, OrderState::Filled);
        assert_eq!(observation.filled_quantity, 47.0);
        assert!((observation.average_price.unwrap() - 0.12736).abs() < 1e-12);
        assert_eq!(observation.fee, None);
        assert!((observation.fee_with_reserve(0.0006) - 0.003591552).abs() < 1e-12);
    }

    #[test]
    fn private_ws_report_waits_for_done_and_rejects_overfill() {
        let mut state = KucoinOrderState::default();
        state.record(&matched("t1", 48, "0.12736"));
        assert_pending(&state, &request());
        state.record(&filled(48));
        assert_pending(&state, &request());
    }

    #[test]
    fn missed_matches_even_with_final_filled_size_require_lookup() {
        for qty in [0, 20, 46] {
            let mut state = KucoinOrderState::default();
            if qty > 0 {
                state.record(&matched("t1", qty, "0.12736"));
            }
            state.record(&filled(47));
            assert_pending(&state, &request());
        }
        let mut state = KucoinOrderState::default();
        state.record(&matched("t1", 47, "0.12736"));
        state.record(&json!({"status":"done", "type":"filled"}));
        assert_pending(&state, &request());
    }

    #[test]
    fn duplicate_matches_cannot_replace_missing_contracts_or_change_vwap() {
        let mut r = request();
        r.multiplier = 10.0;
        r.quantity = 40.0;
        let mut state = KucoinOrderState::default();
        let first = matched("t1", 2, "0.12");
        state.record(&first);
        state.record(&first);
        state.record(&filled(4));
        assert_pending(&state, &r);

        let mut state = KucoinOrderState::default();
        state.record(&first);
        state.record(&first);
        state.record(&matched("t2", 2, "0.128"));
        state.record(&filled(4));
        let o = managed_kucoin_ws_observation("order-1", &state, &r);
        assert_eq!(o.state, OrderState::Filled);
        assert_eq!(o.filled_quantity, 40.0);
        let price = o.average_price.unwrap();
        assert!((price - 0.124).abs() < 1e-12);
        assert!((price * o.filled_quantity - 4.96).abs() < 1e-12);

        let mut conflict = KucoinOrderState::default();
        conflict.record(&first);
        conflict.record(&matched("t1", 2, "0.128"));
        conflict.record(&matched("t2", 2, "0.128"));
        conflict.record(&filled(4));
        assert_pending(&conflict, &r);
    }

    #[test]
    fn partial_and_empty_cancels_wait_for_authoritative_order_size() {
        for qty in [0, 12] {
            let mut state = KucoinOrderState::default();
            if qty > 0 {
                state.record(&matched("t1", qty, "0.12"));
            }
            state.record(&json!({"type":"canceled", "status":"done", "filledSize":qty}));
            assert_pending(&state, &request());
            let o = parse_managed_kucoin(
                &json!({
                    "symbol":"NILUSDTM", "id":"order-1", "clientOid":"managed-test",
                    "isActive":false, "dealSize":qty, "dealValue":qty as f64 * 0.12
                }),
                &request(),
                Some("order-1"),
            )
            .unwrap();
            assert_eq!(o.state, OrderState::Cancelled);
            assert_eq!(o.filled_quantity, qty as f64);
            assert_eq!(o.fee, (qty == 0).then_some(0.0));
        }
    }

    #[test]
    fn status_without_a_usable_fee_keeps_execution_and_reserve_until_fills() {
        let mut r = request();
        r.reduce_only = true;
        let mut order = json!({
            "symbol":"NILUSDTM", "id":"order-1", "clientOid":"managed-test",
            "isActive":false, "dealSize":47, "dealValue":"5.64", "feeCurrency":"USDT"
        });
        for fee in [None, Some(Value::Null), Some(json!("NaN"))] {
            if let Some(value) = fee {
                order["fee"] = value;
            }
            let o = parse_managed_kucoin(&order, &r, Some("order-1")).unwrap();
            assert_eq!(o.state, OrderState::Filled);
            assert_eq!(o.filled_quantity, 47.0);
            assert!((o.average_price.unwrap() - 0.12).abs() < 1e-12);
            assert_eq!(o.fee, None);
            assert!((o.fee_with_reserve(0.0006) - 0.003384).abs() < 1e-12);
        }
        order["fee"] = json!("0");
        let free = parse_managed_kucoin(&order, &r, None).unwrap();
        assert_eq!(free.fee, Some(0.0));
        order["feeCurrency"] = json!("KCS");
        assert_eq!(parse_managed_kucoin(&order, &r, None).unwrap().fee, None);
        assert!(parse_managed_kucoin(&order, &r, Some("other")).is_err());
        for (field, invalid) in [
            ("id", json!("")),
            ("id", Value::Null),
            ("clientOid", json!("other")),
            ("symbol", json!("OTHERUSDTM")),
            ("dealSize", json!(48)),
            ("dealSize", json!(1.5)),
            ("dealValue", json!("0")),
        ] {
            let mut bad = order.clone();
            bad[field] = invalid;
            assert!(parse_managed_kucoin(&bad, &r, None).is_err());
        }
    }

    #[test]
    fn residual_fill_quantity_matches_later_rest_fee_lookup_exactly() {
        let mut r = request();
        r.multiplier = 0.1;
        r.reduce_only = true;
        r.quantity = 3.0 * r.multiplier - r.multiplier;
        let mut state = KucoinOrderState::default();
        state.record(&matched("t1", 2, "0.12"));
        state.record(&filled(2));
        let ws = managed_kucoin_ws_observation("order-1", &state, &r);
        let rest = parse_managed_kucoin(
            &json!({
                "symbol": "NILUSDTM", "id": "order-1", "clientOid": "managed-test",
                "isActive": false, "dealSize": "2", "dealValue": "0.024",
                "feeCurrency": "USDT", "fee": "0.0000144"
            }),
            &r,
            Some("order-1"),
        )
        .unwrap();
        assert_ne!(r.quantity, rest.filled_quantity);
        assert_eq!(ws.state, OrderState::Filled);
        assert_eq!(ws.filled_quantity, rest.filled_quantity);
        assert_eq!(ws.fee, None);
        assert!(rest.fee.is_some());
    }

    #[test]
    fn contract_rounding_accepts_binary_noise_but_never_a_missing_contract() {
        let mut r = request();
        r.multiplier = 0.1;
        r.quantity = 0.3;
        let mut state = KucoinOrderState::default();
        state.record(&matched("t1", 3, "0.12"));
        state.record(&filled(3));
        let o = managed_kucoin_ws_observation("order-1", &state, &r);
        assert_eq!(o.state, OrderState::Filled);
        assert_eq!(o.filled_quantity, 3.0 * r.multiplier);
        assert!((o.filled_quantity - r.quantity).abs() < 1e-12);

        r.multiplier = 1.0;
        r.quantity = 1_000_000_000.0;
        let mut state = KucoinOrderState::default();
        state.record(&matched("t1", 999_999_999, "0.12"));
        state.record(&filled(999_999_999));
        assert_pending(&state, &r);
    }
}

async fn kucoin_managed_call(
    keys: &ExchangeKeys,
    method: &str,
    path: &str,
    body: &str,
) -> Result<Value, String> {
    let v = super::ws_kucoin::send_kucoin_request(
        &keys.kucoin_key,
        &keys.kucoin_secret,
        &keys.kucoin_passphrase,
        method,
        path,
        body,
        3000,
    )
    .await?;
    if v["code"].as_str() != Some("200000") || v.get("data").is_none() {
        return Err("KuCoin preflight query rejected".into());
    }
    Ok(v["data"].clone())
}
fn kucoin_leverage_matches(data: &Value, symbol: &str, leverage: f64) -> bool {
    data["symbol"].as_str() == Some(symbol)
        && crate::engine::orders::number(data, "leverage")
            .map(|n| (n - leverage).abs() < 1e-8)
            .unwrap_or(false)
}
#[cfg(test)]
mod cross_leverage_tests {
    use super::*;
    #[test]
    fn leverage_requires_matching_symbol_and_authoritative_value() {
        assert!(kucoin_leverage_matches(
            &json!({"symbol":"XBTUSDTM","leverage":"10"}),
            "XBTUSDTM",
            10.0
        ));
        assert!(!kucoin_leverage_matches(
            &json!({"symbol":"XBTUSDTM","leverage":"3"}),
            "XBTUSDTM",
            10.0
        ));
        assert!(!kucoin_leverage_matches(
            &json!({"symbol":"ETHUSDTM","leverage":"10"}),
            "XBTUSDTM",
            10.0
        ));
        assert!(!kucoin_leverage_matches(
            &json!({"symbol":"XBTUSDTM"}),
            "XBTUSDTM",
            10.0
        ));
    }

    fn fill(id: &str, size: u64, fee: &str) -> Value {
        json!({
            "symbol":"XBTUSDTM", "tradeId":id, "orderId":"o1",
            "size":size, "fee":fee, "feeCurrency":"USDT"
        })
    }

    fn ledger(items: Vec<Value>) -> Value {
        json!({"code":"200000", "data":{"totalNum":items.len(), "items":items}})
    }

    #[test]
    fn fill_ledger_counts_unique_fills_and_preserves_signed_costs() {
        let response = ledger(vec![
            fill("t1", 12, "0.0012"),
            fill("t1", 12, "0.0012"),
            fill("t2", 12, "-0.0003"),
        ]);
        let fee = parse_kucoin_fill_fee(&response, "BTCUSDT", "o1", 240.0, 10.0).unwrap();
        assert!((fee - 0.0009).abs() < 1e-12);
        let free = ledger(vec![fill("t1", 24, "0")]);
        assert_eq!(
            parse_kucoin_fill_fee(&free, "BTCUSDT", "o1", 240.0, 10.0),
            Ok(0.0)
        );
    }

    #[test]
    fn fill_ledger_rejects_unattributed_or_conflicting_rows_even_on_duplicates() {
        let original = fill("t1", 24, "0.0025");
        for (field, invalid) in [
            ("symbol", json!("ETHUSDTM")),
            ("symbol", Value::Null),
            ("orderId", json!("other")),
            ("orderId", Value::Null),
            ("tradeId", json!(" ")),
            ("tradeId", Value::Null),
            ("feeCurrency", json!("KCS")),
            ("feeCurrency", Value::Null),
            ("size", json!(23)),
            ("size", json!(0.5)),
            ("fee", json!("-0.0025")),
            ("fee", json!("0")),
            ("fee", Value::Null),
            ("fee", json!("NaN")),
        ] {
            let mut other = original.clone();
            other[field] = invalid;
            let response = ledger(vec![original.clone(), other]);
            assert!(parse_kucoin_fill_fee(&response, "BTCUSDT", "o1", 240.0, 10.0).is_err());
        }
    }

    #[test]
    fn fill_ledger_rejects_missing_contracts_pagination_and_overflow() {
        let mut rows = ledger(vec![fill("t1", 24, "0.0025")]);
        let parse = |v: &Value, qty| parse_kucoin_fill_fee(v, "BTCUSDT", "o1", qty, 10.0);
        let blank_id = ledger(vec![fill("", 24, "0.0025")]);
        assert!(parse(&blank_id, 240.0).is_err());
        assert!(parse(&rows, 250.0).is_err());
        rows["data"]["totalNum"] = json!("2");
        assert!(parse(&rows, 240.0).is_err());
        let short = ledger(vec![fill("t1", 999_999_999, "1")]);
        assert!(parse(&short, 10_000_000_000.0).is_err());
        let overflow = ledger(vec![fill("t1", 12, "1e308"), fill("t2", 12, "1e308")]);
        assert!(parse(&overflow, 240.0).is_err());
    }

    #[test]
    fn historical_fill_query_is_anchored_and_bounded_to_seven_days() {
        let created = 1_000_000_000;
        let path = kucoin_fill_history_path("o1", created, created + 30 * 24 * 60 * 60 * 1000)
            .unwrap();
        assert!(path.contains("orderId=o1"));
        assert!(path.contains("startAt=999940000"));
        assert!(path.contains("endAt=1604739999"));
        assert!(kucoin_fill_history_path("", created, created).is_err());
    }
}
