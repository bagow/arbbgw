use async_trait::async_trait;
use reqwest::Client;
use serde_json::json;
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;

use super::traits::{ExchangeConnector, PositionInfo};
use crate::engine::real::{gate_sign, ExchangeKeys};

pub struct GateConnector;

fn format_gate_price(price: f64, tick_size: f64) -> String {
    let tick = tick_size.max(1e-12);
    let precision = if tick < 1.0 {
        let s = format!("{:.8}", tick);
        let decimals = s
            .trim_end_matches('0')
            .split('.')
            .nth(1)
            .unwrap_or("")
            .len();
        decimals.min(8)
    } else {
        0
    };
    let rounded = (price / tick).round() * tick;
    let mut formatted = format!("{:.*}", precision, rounded);
    if formatted.ends_with('.') {
        formatted.pop();
    }
    formatted
}

#[async_trait]
impl ExchangeConnector for GateConnector {
    async fn symbol_has_no_open_orders(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
    ) -> Result<bool, String> {
        let contract = pair.replace("USDT", "_USDT");
        let v = managed_gate_get(
            http,
            keys,
            &format!("/api/v4/futures/usdt/orders?contract={contract}&status=open&limit=1"),
        )
        .await?;
        Ok(v.as_array().ok_or("Invalid Gate open orders")?.is_empty())
    }

    async fn funding_events(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        from: i64,
        to: i64,
    ) -> Result<Vec<crate::engine::orders::FundingEvent>, String> {
        use crate::engine::orders::{identity, number, FundingEvent};
        let contract = pair.replace("USDT", "_USDT");
        let mut out = Vec::new();
        for page in 0..100 {
            let path=format!("/api/v4/futures/usdt/account_book?contract={contract}&type=fund&from={}&to={}&limit=100&offset={}",from/1000,(to+999)/1000,page*100);
            let v = managed_gate_get(http, keys, &path).await?;
            let rows = v.as_array().ok_or("Invalid Gate funding ledger")?;
            for r in rows {
                if r["contract"].as_str() != Some(contract.as_str())
                    || r["type"].as_str() != Some("fund")
                {
                    return Err("Gate funding attribution mismatch".into());
                }
                let time_ms = (number(r, "time")? * 1000.0).round() as i64;
                if time_ms < from || time_ms > to {
                    return Err("Funding near trade boundary requires reconciliation".into());
                }
                out.push(FundingEvent {
                    id: identity(r, "id").ok_or("Missing Gate funding identity")?,
                    time_ms,
                    cost: -number(r, "change")?,
                });
            }
            if rows.len() < 100 {
                return Ok(out);
            }
        }
        Err("Gate funding pagination incomplete".into())
    }
    fn supports_managed_orders(&self) -> bool {
        true
    }
    async fn submit_managed(
        &self,
        _http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        _entry_since: Option<std::time::Instant>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        r.validate()?;
        let size = r.quantity / r.multiplier;
        if (size - size.round()).abs() > 1e-8 {
            return Err("Off-grid Gate quantity".into());
        }
        let price = if r.limit_price > 0.0 {
            format_gate_price(
                crate::engine::orders::bounded_price(r.limit_price, r.tick_size, r.is_buy),
                r.tick_size,
            )
        } else {
            "0".into()
        };
        super::ws_gate::get_or_init_gate_ws(keys.gate_key.clone(), keys.gate_secret.clone());
        let v=super::ws_gate::send_gate_ws_request(json!({"request_id":Uuid::new_v4().to_string(),"channel":"futures.order_place","event":"api","payload":{"contract":r.pair.replace("USDT","_USDT"),"size":if r.is_buy{size.round() as i64}else{-(size.round() as i64)},"price":price,"tif":"ioc","reduce_only":r.reduce_only,"text":format!("t-{}",r.client_id)}})).await?;
        if v["header"]["status"].as_str() != Some("200") {
            if matches!(
                v["data"]["errs"]["label"].as_str(),
                Some(
                    "INVALID_PARAM_VALUE"
                        | "INVALID_PARAM_FORMAT"
                        | "INVALID_KEY"
                        | "INVALID_SIGNATURE"
                        | "CONTRACT_NOT_FOUND"
                        | "INSUFFICIENT_AVAILABLE"
                        | "ORDER_SIZE_TOO_SMALL"
                        | "ORDER_SIZE_TOO_LARGE"
                        | "INVALID_PRICE"
                        | "REDUCE_EXCEEDED"
                )
            ) {
                return Ok(crate::engine::orders::OrderObservation::rejected());
            }
            return Err("Gate submission not confirmed".into());
        }
        parse_managed_gate(&v["data"]["result"], r)
    }
    async fn query_managed(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        r: &crate::engine::orders::OrderRequest,
        oid: Option<&str>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        let id = oid
            .map(str::to_string)
            .unwrap_or_else(|| format!("t-{}", r.client_id));
        let path = format!("/api/v4/futures/usdt/orders/{}", id);
        let v = managed_gate_get(http, keys, &path).await?;
        let mut o = parse_managed_gate(&v, r)?;
        if o.filled_quantity > 0.0 {
            let accounting: Result<(f64, f64), String> = async {
                let id = o.order_id.as_deref().ok_or("Missing Gate order id")?;
                let mut qty = 0.0;
                let mut cost = 0.0;
                let mut fee = 0.0;
                let mut seen = std::collections::HashSet::new();
                for page in 0..10 {
                    let path = format!(
                        "/api/v4/futures/usdt/my_trades?contract={}&order={}&limit=100&offset={}",
                        r.pair.replace("USDT", "_USDT"),
                        id,
                        page * 100
                    );
                    let fills = managed_gate_get(http, keys, &path).await?;
                    let arr = fills.as_array().ok_or("Invalid Gate fills")?;
                    for f in arr {
                        if crate::engine::orders::identity(f, "order_id").as_deref() != Some(id) {
                            continue;
                        }
                        let fid = crate::engine::orders::identity(f, "id")
                            .ok_or("Missing Gate execution id")?;
                        if !seen.insert(fid) {
                            continue;
                        }
                        let q = crate::engine::orders::number(f, "size")?.abs() * r.multiplier;
                        qty += q;
                        cost += q * crate::engine::orders::number(f, "price")?;
                        if f.get("point_fee").is_some()
                            && crate::engine::orders::number(f, "point_fee")? != 0.0
                        {
                            return Err(
                                "Gate point fees require separate currency reconciliation".into()
                            );
                        }
                        fee += crate::engine::orders::number(f, "fee")?;
                    }
                    if arr.len() < 100 {
                        break;
                    }
                }
                if (qty - o.filled_quantity).abs() <= r.quantity * 1e-8 && qty > 0.0 {
                    Ok((cost / qty, fee))
                } else {
                    Err("Incomplete Gate fill coverage".into())
                }
            }
            .await;
            if let Ok((price, fee)) = accounting {
                o.average_price = Some(price);
                o.fee = Some(fee);
            }
        } else if o.state.terminal() {
            o.fee = Some(0.0);
        }
        Ok(o)
    }
    async fn fetch_balances(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<(f64, f64), String> {
        let path = "/api/v4/futures/usdt/accounts";
        let headers = gate_sign(&keys.gate_key, &keys.gate_secret, "GET", path, "");

        let url = format!("https://api.gateio.ws{}", path);
        let resp = http
            .get(&url)
            .headers(headers)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|e| format!("Gate HTTP error: {}", e))?;

        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("Gate JSON error: {}", e))?;
        let total = v["total"]
            .as_str()
            .and_then(|s| s.parse::<f64>().ok())
            .or_else(|| v["total"].as_f64())
            .unwrap_or(0.0);
        let avail = v["available"]
            .as_str()
            .and_then(|s| s.parse::<f64>().ok())
            .or_else(|| v["available"].as_f64())
            .unwrap_or(0.0);
        Ok((total, avail))
    }

    async fn fetch_taker_fee(&self, http: &Client, keys: &ExchangeKeys, pair: &str) -> Result<f64, String> {
        let contract = format!("{}_USDT", pair.trim_end_matches("USDT").replace('_', ""));
        let path = format!("/api/v4/futures/usdt/fee?contract={contract}");
        let headers = gate_sign(&keys.gate_key, &keys.gate_secret, "GET", &path, "");
        let value: Value = http.get(format!("https://api.gateio.ws{path}"))
            .headers(headers).timeout(Duration::from_secs(5)).send().await
            .map_err(|e| format!("Gate fee HTTP error: {e}"))?.error_for_status()
            .map_err(|e| format!("Gate fee status error: {e}"))?.json().await
            .map_err(|e| format!("Gate fee JSON error: {e}"))?;
        let item = value.get(&contract).unwrap_or(&value);
        let fee = item["taker_fee"].as_str().and_then(|s| s.parse::<f64>().ok())
            .or_else(|| item["taker_fee"].as_f64())
            .ok_or_else(|| format!("Missing Gate taker fee for {contract}"))?;
        if !(0.0..=0.01).contains(&fee) { return Err("Gate returned an invalid taker fee".into()); }
        Ok(fee)
    }

    async fn ensure_leverage(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        leverage: f64,
    ) -> Result<(), String> {
        let contract = pair.replace("USDT", "_USDT");
        let path=format!("/api/v4/futures/usdt/positions/{contract}/leverage?leverage=0&cross_leverage_limit={leverage}");
        let headers = gate_sign(&keys.gate_key, &keys.gate_secret, "POST", &path, "");
        let response = http
            .post(format!("https://api.gateio.ws{path}"))
            .headers(headers)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| "Gate leverage transport failure")?;
        if !response.status().is_success() {
            return Err("Gate leverage rejected".into());
        }
        let v: Value = response
            .json()
            .await
            .map_err(|_| "Invalid Gate leverage response")?;
        if v["contract"].as_str() != Some(contract.as_str())
            || crate::engine::orders::number(&v, "leverage")? != 0.0
            || (crate::engine::orders::number(&v, "cross_leverage_limit")? - leverage).abs() > 1e-8
        {
            return Err("Gate cross leverage not confirmed".into());
        }
        Ok(())
    }

    async fn fetch_positions(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<Vec<PositionInfo>, String> {
        let v = managed_gate_get(http, keys, "/api/v4/futures/usdt/positions").await?;
        let rows = v.as_array().ok_or("Malformed Gate positions")?;
        let mut out = Vec::new();
        for p in rows {
            let size = crate::engine::orders::number(p, "size")?;
            if p["mode"].as_str() != Some("single") {
                return Err("Managed execution requires Gate one-way mode".into());
            }
            if size == 0.0 {
                continue;
            }
            let symbol = p["contract"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("Missing Gate position symbol")?
                .replace('_', "");
            out.push(PositionInfo {
                symbol,
                size,
                entry_price: crate::engine::orders::number(p, "entry_price")?,
                unrealized_pnl: crate::engine::orders::number(p, "unrealised_pnl")?,
                realized_pnl: crate::engine::orders::number(p, "realised_pnl")?,
                accumulated_fee: 0.0,
                accumulated_funding: 0.0,
            });
        }
        Ok(out)
    }

}

fn parse_managed_gate(
    v: &Value,
    r: &crate::engine::orders::OrderRequest,
) -> Result<crate::engine::orders::OrderObservation, String> {
    use crate::engine::orders::{identity, number, OrderObservation, OrderState};
    if v["contract"].as_str() != Some(r.pair.replace("USDT", "_USDT").as_str())
        || v["text"].as_str() != Some(format!("t-{}", r.client_id).as_str())
    {
        return Err("Gate identity mismatch".into());
    }
    let qty = (number(v, "size")?.abs() - number(v, "left")?.abs()).max(0.0) * r.multiplier;
    let state = match v["status"].as_str() {
        Some("finished") => {
            if v["finish_as"].as_str() == Some("filled") {
                OrderState::Filled
            } else {
                OrderState::Cancelled
            }
        }
        Some("open") => {
            if qty > 0.0 {
                OrderState::PartiallyFilled
            } else {
                OrderState::Submitted
            }
        }
        _ => return Err("Unknown Gate order status".into()),
    };
    Ok(OrderObservation {
        order_id: identity(v, "id"),
        state,
        filled_quantity: qty,
        average_price: if qty > 0.0 {
            Some(number(v, "fill_price")?)
        } else {
            None
        },
        fee: if qty == 0.0 && state.terminal() {
            Some(0.0)
        } else {
            None
        },
    })
}
async fn managed_gate_get(http: &Client, keys: &ExchangeKeys, path: &str) -> Result<Value, String> {
    let headers = gate_sign(&keys.gate_key, &keys.gate_secret, "GET", path, "");
    let res = http
        .get(format!("https://api.gateio.ws{}", path))
        .headers(headers)
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .map_err(|_| "Gate query transport failure")?;
    if !res.status().is_success() {
        return Err(format!("Gate query HTTP {}", res.status()));
    }
    res.json()
        .await
        .map_err(|_| "Gate query invalid JSON".into())
}
