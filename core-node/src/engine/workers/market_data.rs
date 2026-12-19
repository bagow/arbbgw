use reqwest::Client;
use std::sync::Arc;
use tracing::info;
use serde_json::Value;
use std::time::Duration;

fn update_kucoin_contract(ctx: &crate::state::EngineContext, contract: &Value, now_ms: i64) {
    let Some(pair) = contract["symbol"]
        .as_str()
        .and_then(crate::engine::utils::kucoin_usdt_pair)
    else {
        return;
    };
    let key = crate::engine::utils::exchange_pair_key("kucoin", &pair);
    let Ok(spec) = crate::engine::specification::Specification::parse("kucoin", contract, now_ms)
    else {
        // Block new entries but keep the last valid units for owned positions.
        ctx.specifications.remove(&key);
        return;
    };
    // KuCoin Specification accepts only lotSize == 1, so quantity_step is
    // exactly the base quantity per contract required by the order adapter.
    ctx.multipliers.insert(key.clone(), spec.quantity_step);
    ctx.tick_sizes.insert(key.clone(), spec.price_tick);
    if let Some(lt) = contract["firstOpenDate"].as_i64() {
        ctx.launch_times.insert(key.clone(), lt / 1000);
    }
    ctx.specifications.insert(key, spec);
}

fn apply_binance_contracts(
    ctx: &crate::state::EngineContext,
    data: &Value,
    now: i64,
) -> Result<usize, &'static str> {
    let symbols = data["symbols"]
        .as_array()
        .filter(|items| !items.is_empty())
        .ok_or("missing or empty symbols")?;
    // Interpret the same validated step and tick in discovery and at commit.
    // A non-crypto perpetual or an ambiguous symbol cannot authorize orders.
    let mut entries = std::collections::HashMap::new();
    for row in symbols {
        let Some(symbol) = row["symbol"].as_str().filter(|name| name.ends_with("USDT")) else {
            continue;
        };
        let spec = crate::engine::specification::Specification::parse("binance", row, now).ok();
        entries.entry(symbol)
            .and_modify(|previous| *previous = None)
            .or_insert_with(|| spec.map(|s| (s, row["onboardDate"].as_i64())));
    }
    if entries.is_empty() {
        return Err("no USDT symbols");
    }
    // A successful exchange-wide snapshot supersedes the entry authorization
    // for omitted markets. Never refresh an omitted contract's local clock.
    let keep = |key: &str| {
        key.strip_prefix("binance:")
            .is_none_or(|symbol| entries.get(symbol).is_some_and(Option::is_some))
    };
    ctx.specifications.retain(|key, _| keep(key));
    ctx.multipliers.retain(|key, _| keep(key));
    ctx.tick_sizes.retain(|key, _| keep(key));
    ctx.launch_times.retain(|key, _| keep(key));

    let mut count = 0;
    for (symbol, record) in entries {
        let Some((spec, onboard_ms)) = record else { continue };
        let key = crate::engine::utils::exchange_pair_key("binance", symbol);
        ctx.multipliers.insert(key.clone(), spec.quantity_step);
        ctx.tick_sizes.insert(key.clone(), spec.price_tick);
        if let Some(ts) = onboard_ms {
            ctx.launch_times.insert(key.clone(), ts / 1000);
        }
        ctx.specifications.insert(key, spec);
        count += 1;
    }
    Ok(count)
}

async fn refresh_binance_contracts(
    http: &Client,
    ctx: &crate::state::EngineContext,
) -> Result<usize, (String, u64)> {
    use crate::engine::exchanges::binance;
    binance::check_before_binance_rest().map_err(|reason| (reason, 30))?;
    let response = http
        .get("https://fapi.binance.com/fapi/v1/exchangeInfo")
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .map_err(|err| (err.to_string(), 30))?;
    let status = response.status();
    binance::record_binance_response(status.as_u16(), response.headers());
    if status != reqwest::StatusCode::OK {
        let retry = match status.as_u16() {
            403 | 429 => 300,
            418 => 600,
            _ => 30,
        };
        return Err((format!("HTTP {status}"), retry));
    }
    let body = response.json::<Value>().await.map_err(|err| (err.to_string(), 30))?;
    apply_binance_contracts(ctx, &body, crate::engine::utils::now_ms())
        .map_err(|reason| (reason.to_string(), 30))
}

pub fn start_multiplier_fetcher(
    http: Client,
    e_ctx: Arc<crate::state::EngineContext>,
    settings: Arc<tokio::sync::RwLock<Vec<crate::settings::TradingSettings>>>,
) {
    // Gate.io
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            loop {
                // Check if gate is enabled
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"gate".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://api.gateio.ws/api/v4/futures/usdt/contracts")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json.as_array() {
                            let map = &e_ctx.multipliers;
                            let lmap = &e_ctx.launch_times;
                            let tmap = &e_ctx.tick_sizes;
                            for c in arr {
                                let name_stripped =
                                    c["name"].as_str().unwrap_or("").replace("_", "");
                                let key = format!("gate:{}", name_stripped);
                                match crate::engine::specification::Specification::parse("gate", c, crate::engine::utils::now_ms()) {
                                    Ok(spec) => {e_ctx.specifications.insert(key, spec);},
                                    Err(_) => {e_ctx.specifications.remove(&key);},
                                }
                                if let Some(mult_str) = c["quanto_multiplier"].as_str() {
                                    if let Ok(m) = mult_str.parse::<f64>() {
                                        map.insert(format!("gate:{}", name_stripped), m);
                                    }
                                }
                                if let Some(lt) = c["launch_time"].as_i64() {
                                    lmap.insert(format!("gate:{}", name_stripped), lt);
                                }
                                // Gate: order_price_round is the price tick size string
                                if let Some(pr) = c["order_price_round"].as_str() {
                                    if let Ok(tick) = pr.parse::<f64>() {
                                        if tick > 0.0 {
                                            tmap.insert(format!("gate:{}", name_stripped), tick);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("gate:"))
                    .count();
                if loaded > 0 {
                    info!("[multipliers] Gate: loaded {} symbols", loaded);
                    tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                } else {
                    tracing::warn!("[multipliers] Gate: FAILED to load, retrying in 30s");
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                }
            }
        }
    });

    // KuCoin
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            loop {
                // Check if kucoin is enabled
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"kucoin".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://api-futures.kucoin.com/api/v1/contracts/active")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json["data"].as_array() {
                            let now = crate::engine::utils::now_ms();
                            for c in arr {
                                update_kucoin_contract(&e_ctx, c, now);
                            }
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("kucoin:"))
                    .count();
                if loaded > 0 {
                    info!("[multipliers] KuCoin: loaded {} symbols", loaded);
                    tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                } else {
                    tracing::warn!("[multipliers] KuCoin: FAILED to load, retrying in 30s");
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                }
            }
        }
    });

    // Binance USDT-M Futures. Never route trading specifications through
    // a third-party data service or follow a redirect to a different origin.
    tokio::spawn({
        let http = Client::builder()
            .user_agent("cryptoarb-binance-specifications/1")
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("Binance metadata client");
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            loop {
                let disabled = {
                    let profiles = settings.read().await;
                    !profiles.is_empty()
                        && profiles.iter().all(|profile| {
                            profile.disabled_exchanges.iter().any(|name| name == "binance")
                        })
                };
                if disabled {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    continue;
                }
                let retry = match refresh_binance_contracts(&http, &e_ctx).await {
                    Ok(count) => {
                        info!("[multipliers] Binance: loaded {} symbols", count);
                        if count > 0 { 300 } else { 30 }
                    }
                    Err((error, minimum)) => {
                        tracing::warn!("[multipliers] Binance: exchangeInfo unavailable: {}", error);
                        if e_ctx.specifications.iter().any(|e| e.key().starts_with("binance:")) {
                            minimum.max(300)
                        } else {
                            minimum
                        }
                    }
                };
                // Honor the full shared cooldown, including any Retry-After.
                let pause = crate::engine::exchanges::binance::binance_ban_remaining_secs();
                let delay = retry.max(pause.max(0) as u64 + 1);
                tokio::time::sleep(Duration::from_secs(delay)).await;
            }
        }
    });

    // Bybit USDT-M Linear Futures
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            loop {
                // Check if bybit is enabled
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"bybit".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http.get("https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000").send().await {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json["result"]["list"].as_array() {
                            let map = &e_ctx.multipliers;
                            let lmap = &e_ctx.launch_times;
                            let tmap = &e_ctx.tick_sizes;
                            let mut count = 0u32;
                            for c in arr {
                                let sym = c["symbol"].as_str().unwrap_or("");
                                if !sym.ends_with("USDT") { continue; }
                                // tickSize = price precision
                                if let Some(ts_str) = c["priceFilter"]["tickSize"].as_str() {
                                    if let Ok(tick) = ts_str.parse::<f64>() {
                                        if tick > 0.0 {
                                            tmap.insert(format!("bybit:{}", sym), tick); 
                                        }
                                    }
                                }
                                // lotSizeFilter / qtyStep as multiplier/stepSize
                                if let Some(qs_str) = c["lotSizeFilter"]["qtyStep"].as_str() {
                                    if let Ok(qty) = qs_str.parse::<f64>() {
                                        if qty > 0.0 {
                                            map.insert(format!("bybit:{}", sym), qty);
                                            count += 1;
                                        }
                                    }
                                }
                                // launchTime
                                if let Some(lt) = c["launchTime"].as_str() {
                                    if let Ok(ts) = lt.parse::<i64>() {
                                        lmap.insert(format!("bybit:{}", sym), ts / 1000);
                                    }
                                }
                            }
                            info!("[multipliers] Bybit: loaded {} symbols", count);
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("bybit:"))
                    .count();
                if loaded > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                } else {
                    tracing::warn!("[multipliers] Bybit: FAILED to load, retrying in 90s");
                    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
                }
            }
        }
    });

    // Bitget USDT-FUTURES
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            loop {
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"bitget".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json["data"].as_array() {
                            let map = &e_ctx.multipliers;
                            let lmap = &e_ctx.launch_times;
                            let tmap = &e_ctx.tick_sizes;
                            let mut count = 0u32;
                            for c in arr {
                                let sym = c["symbol"].as_str().unwrap_or("");
                                if !sym.ends_with("USDT") {
                                    continue;
                                }
                                // sizeMultiplier is the qty step size (e.g. "0.0001" for BTC)
                                if let Some(sm) = c["sizeMultiplier"].as_str() {
                                    if let Ok(m) = sm.parse::<f64>() {
                                        if m > 0.0 {
                                            map.insert(format!("bitget:{}", sym), m);
                                            count += 1;
                                        }
                                    }
                                }
                                // pricePlace = number of decimal places for price → tick = 10^(-pricePlace)
                                if let Some(pp) = c["pricePlace"].as_str() {
                                    if let Ok(places) = pp.parse::<u32>() {
                                        let tick = 10f64.powi(-(places as i32));
                                        if tick > 0.0 {
                                            tmap.insert(format!("bitget:{}", sym), tick);
                                        }
                                    }
                                }
                                // openTime as launch time (ms timestamp string)
                                if let Some(ot) = c["openTime"].as_str() {
                                    if !ot.is_empty() && ot != "-1" {
                                        if let Ok(ts) = ot.parse::<i64>() {
                                            lmap.insert(format!("bitget:{}", sym), ts / 1000);
                                        }
                                    }
                                }
                            }
                            info!("[multipliers] Bitget: loaded {} symbols", count);
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("bitget:"))
                    .count();
                if loaded > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                } else {
                    tracing::warn!("[multipliers] Bitget: FAILED to load, retrying in 90s");
                    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
                }
            }
        }
    });

    // BingX USDT-M Perpetual Swap
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            loop {
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"bingx".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://open-api.bingx.com/openApi/swap/v2/quote/contracts")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json["data"].as_array() {
                            let map = &e_ctx.multipliers;
                            let tmap = &e_ctx.tick_sizes;
                            let lmap = &e_ctx.launch_times;
                            let mut count = 0u32;
                            for c in arr {
                                let sym_raw = c["symbol"].as_str().unwrap_or("");
                                // BingX uses "BTC-USDT" format, normalize to "BTCUSDT"
                                let sym = sym_raw.replace('-', "");
                                if !sym.ends_with("USDT") {
                                    continue;
                                }
                                // tradeMinQuantity as step size
                                if let Some(tq) = c["tradeMinQuantity"].as_str() {
                                    if let Ok(q) = tq.parse::<f64>() {
                                        if q > 0.0 {
                                            map.insert(format!("bingx:{}", sym), q);
                                            count += 1;
                                        }
                                    }
                                } else if let Some(sz) = c["size"].as_str() {
                                    if let Ok(q) = sz.parse::<f64>() {
                                        if q > 0.0 {
                                            map.insert(format!("bingx:{}", sym), q);
                                            count += 1;
                                        }
                                    }
                                }
                                // tickSize for price precision
                                if let Some(ts) = c["tickSize"].as_str() {
                                    if let Ok(tick) = ts.parse::<f64>() {
                                        if tick > 0.0 {
                                            tmap.insert(format!("bingx:{}", sym), tick);
                                        }
                                    }
                                }
                                // launchTime
                                if let Some(lt) = c["launchTime"].as_i64() {
                                    if lt > 0 {
                                        lmap.insert(format!("bingx:{}", sym), lt / 1000);
                                    }
                                }
                            }
                            info!("[multipliers] BingX: loaded {} symbols", count);
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("bingx:"))
                    .count();
                if loaded > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                } else {
                    tracing::warn!("[multipliers] BingX: FAILED to load, retrying in 90s");
                    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
                }
            }
        }
    });

    // BitMEX
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            loop {
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"bitmex".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://www.bitmex.com/api/v1/instrument/active")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json.as_array() {
                            let map = &e_ctx.multipliers;
                            let tmap = &e_ctx.tick_sizes;
                            let lmap = &e_ctx.launch_times;
                            let mut count = 0u32;
                            for c in arr {
                                let sym_raw = c["symbol"].as_str().unwrap_or("");
                                // Normalize XBTUSDT → BTCUSDT
                                let sym = if sym_raw == "XBTUSDT" {
                                    "BTCUSDT".to_string()
                                } else {
                                    sym_raw.to_string()
                                };
                                if !sym.ends_with("USDT") {
                                    continue;
                                }
                                // lotSize = qty step
                                if let Some(ls) = c["lotSize"].as_f64() {
                                    if ls > 0.0 {
                                        map.insert(format!("bitmex:{}", sym), ls);
                                        count += 1;
                                    }
                                }
                                // tickSize = price step
                                if let Some(ts) = c["tickSize"].as_f64() {
                                    if ts > 0.0 {
                                        tmap.insert(format!("bitmex:{}", sym), ts);
                                    }
                                }
                                // listing date
                                if let Some(listing) = c["listing"].as_str() {
                                    // ISO 8601 format "2020-01-01T00:00:00.000Z"
                                    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(listing) {
                                        lmap.insert(format!("bitmex:{}", sym), dt.timestamp());
                                    }
                                }
                            }
                            info!("[multipliers] BitMEX: loaded {} symbols", count);
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("bitmex:"))
                    .count();
                if loaded > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                } else {
                    tracing::warn!("[multipliers] BitMEX: FAILED to load, retrying in 90s");
                    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
                }
            }
        }
    });

    // AscendEX (BitMax) Futures
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            loop {
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"ascendex".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://ascendex.com/api/pro/v2/futures/contract")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json["data"].as_array() {
                            let map = &e_ctx.multipliers;
                            let tmap = &e_ctx.tick_sizes;
                            let lmap = &e_ctx.launch_times;
                            let mut count = 0u32;
                            for c in arr {
                                // AscendEX: displayName="BTCUSDT", symbol="BTC-PERP"
                                let sym = c["displayName"].as_str().unwrap_or("");
                                if !sym.ends_with("USDT") || sym.is_empty() {
                                    continue;
                                }
                                // lotSize is inside lotSizeFilter
                                if let Some(ls) = c["lotSizeFilter"]["lotSize"].as_str() {
                                    if let Ok(lot) = ls.parse::<f64>() {
                                        if lot > 0.0 {
                                            map.insert(format!("ascendex:{}", sym), lot);
                                            count += 1;
                                        }
                                    }
                                }
                                // tickSize is inside priceFilter
                                if let Some(ts) = c["priceFilter"]["tickSize"].as_str() {
                                    if let Ok(tick) = ts.parse::<f64>() {
                                        if tick > 0.0 {
                                            tmap.insert(format!("ascendex:{}", sym), tick);
                                        }
                                    }
                                }
                                // listingTime → tradingStartTime
                                if let Some(lt) = c["tradingStartTime"].as_i64() {
                                    if lt > 0 {
                                        lmap.insert(format!("ascendex:{}", sym), lt / 1000);
                                    }
                                }
                            }
                            info!("[multipliers] AscendEX: loaded {} symbols", count);
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("ascendex:"))
                    .count();
                if loaded > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                } else {
                    tracing::warn!("[multipliers] AscendEX: FAILED to load, retrying in 90s");
                    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
                }
            }
        }
    });

    // XT.COM USDT-M Futures
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            loop {
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"xt".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://fapi.xt.com/future/market/v1/public/symbol/list")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json["result"].as_array() {
                            let map = &e_ctx.multipliers;
                            let tmap = &e_ctx.tick_sizes;
                            let lmap = &e_ctx.launch_times;
                            let mut count = 0u32;
                            for c in arr {
                                let sym_raw = c["symbol"].as_str().unwrap_or("");
                                // XT uses "btc_usdt" format — normalize to "BTCUSDT"
                                let sym = sym_raw.replace('_', "").to_uppercase();
                                if !sym.ends_with("USDT") {
                                    continue;
                                }
                                // stepSize = qty step
                                if let Some(ss) = c["stepSize"].as_str() {
                                    if let Ok(step) = ss.parse::<f64>() {
                                        if step > 0.0 {
                                            map.insert(format!("xt:{}", sym), step);
                                            count += 1;
                                        }
                                    }
                                } else if let Some(ss) = c["minQty"].as_str() {
                                    if let Ok(step) = ss.parse::<f64>() {
                                        if step > 0.0 {
                                            map.insert(format!("xt:{}", sym), step);
                                            count += 1;
                                        }
                                    }
                                }
                                // priceStep = price tick
                                if let Some(ps) = c["priceStep"].as_str() {
                                    if let Ok(tick) = ps.parse::<f64>() {
                                        if tick > 0.0 {
                                            tmap.insert(format!("xt:{}", sym), tick);
                                        }
                                    }
                                }
                                // listTime / createTime
                                if let Some(lt) = c["listTime"].as_i64() {
                                    if lt > 0 {
                                        lmap.insert(format!("xt:{}", sym), lt / 1000);
                                    }
                                }
                            }
                            info!("[multipliers] XT: loaded {} symbols", count);
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("xt:"))
                    .count();
                if loaded > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                } else {
                    tracing::warn!("[multipliers] XT: FAILED to load, retrying in 90s");
                    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
                }
            }
        }
    });

    // Toobit USDT-M
    tokio::spawn({
        let http = http.clone();
        let e_ctx = e_ctx.clone();
        let settings = settings.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_secs(7)).await;
            loop {
                let is_disabled = {
                    let p = settings.read().await;
                    !p.is_empty()
                        && p.iter()
                            .all(|x| x.disabled_exchanges.contains(&"toobit".to_string()))
                };
                if is_disabled {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue;
                }

                if let Ok(resp) = http
                    .get("https://api.toobit.com/api/v1/exchangeInfo")
                    .send()
                    .await
                {
                    if let Ok(json) = resp.json::<Value>().await {
                        if let Some(arr) = json["symbols"].as_array() {
                            let map = &e_ctx.multipliers;
                            let tmap = &e_ctx.tick_sizes;
                            let _lmap = &e_ctx.launch_times;
                            let mut count = 0u32;
                            for c in arr {
                                let sym = c["symbol"].as_str().unwrap_or("");
                                if !sym.ends_with("USDT") {
                                    continue;
                                }
                                // Parse filters array for LOT_SIZE and PRICE_FILTER
                                if let Some(filters) = c["filters"].as_array() {
                                    for f in filters {
                                        let ft = f["filterType"].as_str().unwrap_or("");
                                        if ft == "LOT_SIZE" {
                                            if let Some(ss) = f["stepSize"].as_str() {
                                                if let Ok(step) = ss.parse::<f64>() {
                                                    if step > 0.0 {
                                                        map.insert(format!("toobit:{}", sym), step);
                                                        count += 1;
                                                    }
                                                }
                                            }
                                        } else if ft == "PRICE_FILTER" {
                                            if let Some(ts) = f["tickSize"].as_str() {
                                                if let Ok(tick) = ts.parse::<f64>() {
                                                    if tick > 0.0 {
                                                        tmap.insert(format!("toobit:{}", sym), tick);
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            info!("[multipliers] Toobit: loaded {} symbols", count);
                        }
                    }
                }
                let loaded = e_ctx
                    .multipliers
                    .iter()
                    .filter(|e| e.key().starts_with("toobit:"))
                    .count();
                if loaded > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                } else {
                    tracing::warn!("[multipliers] Toobit: FAILED to load, retrying in 90s");
                    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn binance_symbol(symbol: &str) -> Value {
        json!({
            "symbol":symbol, "contractType":"PERPETUAL", "status":"TRADING",
            "marginAsset":"USDT", "onboardDate":123000,
            "filters":[
                {"filterType":"LOT_SIZE","stepSize":"0.1","minQty":"0.1","maxQty":"5000"},
                {"filterType":"PRICE_FILTER","tickSize":0.001},
                {"filterType":"MIN_NOTIONAL","notional":"5"}
            ]
        })
    }

    #[test]
    fn binance_metadata_uses_the_same_validated_numbers_for_sizing_and_specifications() {
        let ctx = crate::state::EngineContext::default();
        let row = binance_symbol("COINUSDT");
        let key = "binance:COINUSDT";
        assert_eq!(apply_binance_contracts(&ctx, &json!({"symbols":[row]}), 1000), Ok(1));
        assert_eq!(*ctx.tick_sizes.get(key).unwrap(), 0.001);
        assert_eq!(*ctx.multipliers.get(key).unwrap(), 0.1);
        assert_eq!(*ctx.launch_times.get(key).unwrap(), 123);
        let mut updated = binance_symbol("COINUSDT");
        updated["filters"][0]["stepSize"] = json!(0.2);
        updated["filters"][1]["tickSize"] = json!("0.01");
        assert_eq!(apply_binance_contracts(&ctx, &json!({"symbols":[updated]}), 2000), Ok(1));
        let spec = ctx.specifications.get(key).unwrap();
        assert_eq!(spec.fetched_ms, 2000);
        assert_eq!(spec.quantity_step, 0.2);
        assert_eq!(spec.price_tick, 0.01);
        assert_eq!(*ctx.multipliers.get(key).unwrap(), spec.quantity_step);
        assert_eq!(*ctx.tick_sizes.get(key).unwrap(), spec.price_tick);
    }

    #[test]
    fn ambiguous_or_unsupported_binance_contract_revokes_cached_routing_data() {
        let ctx = crate::state::EngineContext::default();
        let row = binance_symbol("COINUSDT");
        let key = "binance:COINUSDT";
        let mut other = row.clone();
        other["contractType"] = json!("TRADIFI_PERPETUAL");
        for symbols in [json!([other, row]), json!([row, other]), json!([other])] {
            assert_eq!(apply_binance_contracts(&ctx, &json!({"symbols":[row]}), 1000), Ok(1));
            assert_eq!(apply_binance_contracts(&ctx, &json!({"symbols":symbols}), 2000), Ok(0));
            assert!(!ctx.specifications.contains_key(key));
            assert!(!ctx.multipliers.contains_key(key));
            assert!(!ctx.tick_sizes.contains_key(key));
            assert!(!ctx.launch_times.contains_key(key));
        }
    }

    #[test]
    fn binance_omissions_revoke_entry_while_failed_snapshots_cannot_extend_ttl() {
        let ctx = crate::state::EngineContext::default();
        let row = binance_symbol("COINUSDT");
        let key = "binance:COINUSDT";
        update_kucoin_contract(&ctx, &linear("COINUSDTM"), 1000);
        assert_eq!(apply_binance_contracts(&ctx, &json!({"symbols":[row]}), 1000), Ok(1));
        for invalid in [json!({}), json!({"symbols":[]}), json!({"symbols":[{}]})] {
            assert!(apply_binance_contracts(&ctx, &invalid, 300_000).is_err());
            let spec = ctx.specifications.get(key).unwrap();
            assert_eq!(spec.fetched_ms, 1000);
            assert!(!spec.permits(601_001, 1.0, 6.0, 0.1, 0.001));
        }
        let next = json!({"symbols":[binance_symbol("NEWUSDT")]});
        assert_eq!(apply_binance_contracts(&ctx, &next, 400_000), Ok(1));
        assert!(!ctx.specifications.contains_key(key));
        assert!(!ctx.multipliers.contains_key(key));
        assert!(!ctx.tick_sizes.contains_key(key));
        assert!(!ctx.launch_times.contains_key(key));
        assert_eq!(ctx.specifications.get("binance:NEWUSDT").unwrap().fetched_ms, 400_000);
        assert_eq!(*ctx.multipliers.get("kucoin:COINUSDT").unwrap(), 0.001);
        assert_eq!(ctx.specifications.get("kucoin:COINUSDT").unwrap().fetched_ms, 1000);
    }

    fn linear(symbol: &str) -> Value {
        json!({
            "symbol":symbol, "status":"Open", "isInverse":false, "settleCurrency":"USDT",
            "supportCross":true, "lotSize":1, "multiplier":"0.001", "tickSize":"0.1",
            "maxOrderQty":1000000, "firstOpenDate":123000
        })
    }

    #[test]
    fn inverse_contracts_cannot_revoke_or_reprice_linear_contracts() {
        let ctx = crate::state::EngineContext::default();
        for (base, pair) in [("XBT", "BTCUSDT"), ("ETH", "ETHUSDT"), ("AIXBT", "AIXBTUSDT")] {
            update_kucoin_contract(&ctx, &linear(&format!("{base}USDTM")), 1000);
            let inverse = json!({
                "symbol":format!("{base}USDM"), "isInverse":true, "multiplier":-1,
                "tickSize":5, "firstOpenDate":456000
            });
            update_kucoin_contract(&ctx, &inverse, 2000);
            let key = format!("kucoin:{pair}");
            assert_eq!(ctx.specifications.get(&key).unwrap().fetched_ms, 1000);
            assert_eq!(*ctx.multipliers.get(&key).unwrap(), 0.001);
            assert_eq!(*ctx.tick_sizes.get(&key).unwrap(), 0.1);
            assert_eq!(*ctx.launch_times.get(&key).unwrap(), 123);
        }
    }

    #[test]
    fn invalid_linear_spec_blocks_entry_and_keeps_last_valid_units() {
        let ctx = crate::state::EngineContext::default();
        let mut contract = linear("ETHUSDTM");
        update_kucoin_contract(&ctx, &contract, 1000);
        contract["lotSize"] = json!(2);
        contract["multiplier"] = json!(0.02);
        contract["tickSize"] = json!(5);
        update_kucoin_contract(&ctx, &contract, 2000);
        let key = "kucoin:ETHUSDT";
        assert!(!ctx.specifications.contains_key(key));
        assert_eq!(*ctx.multipliers.get(key).unwrap(), 0.001);
        assert_eq!(*ctx.tick_sizes.get(key).unwrap(), 0.1);
    }
}
