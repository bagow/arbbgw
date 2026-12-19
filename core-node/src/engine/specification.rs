//! Entry constraints are obtained from the venue's instrument metadata.
use super::orders::number;
use serde_json::Value;
#[derive(Clone, Debug)]
pub struct Specification {
    pub fetched_ms: i64,
    pub quantity_step: f64,
    pub price_tick: f64,
    pub min_quantity: f64,
    pub max_quantity: f64,
    pub min_notional: f64,
}
impl Specification {
    pub fn parse(exchange: &str, v: &Value, now: i64) -> Result<Self, String> {
        let (step, tick, min, max, notional) = match exchange {
            "binance" => {
                if v["status"].as_str() != Some("TRADING")
                    || v["contractType"].as_str() != Some("PERPETUAL")
                    || v["marginAsset"].as_str() != Some("USDT")
                {
                    return Err("Unsupported Binance instrument".into());
                }
                let filters = v["filters"].as_array().ok_or("Missing Binance filters")?;
                let f = |kind| {
                    filters
                        .iter()
                        .find(|f| f["filterType"].as_str() == Some(kind))
                        .ok_or("Missing Binance filter")
                };
                let lot = f("LOT_SIZE")?;
                (
                    number(lot, "stepSize")?,
                    number(f("PRICE_FILTER")?, "tickSize")?,
                    number(lot, "minQty")?,
                    number(lot, "maxQty")?,
                    number(f("MIN_NOTIONAL")?, "notional")?,
                )
            }
            "gate" => {
                if v["in_delisting"].as_bool() != Some(false)
                    || v["enable_decimal"].as_bool() == Some(true)
                {
                    return Err("Unsupported Gate instrument".into());
                }
                let m = number(v, "quanto_multiplier")?;
                (
                    m,
                    number(v, "order_price_round")?,
                    number(v, "order_size_min")? * m,
                    number(v, "order_size_max")? * m,
                    0.0,
                )
            }
            "kucoin" => {
                if v["status"].as_str() != Some("Open")
                    || v["isInverse"].as_bool() != Some(false)
                    || v["settleCurrency"].as_str() != Some("USDT")
                    || v["supportCross"].as_bool() != Some(true)
                    || number(v, "lotSize")? != 1.0
                {
                    return Err("Unsupported KuCoin instrument".into());
                }
                let m = number(v, "multiplier")?;
                (
                    m,
                    number(v, "tickSize")?,
                    m,
                    number(v, "maxOrderQty")? * m,
                    0.0,
                )
            }
            _ => return Err("Unsupported venue".into()),
        };
        if ![step, tick, min, max, notional]
            .iter()
            .all(|x| x.is_finite())
            || step <= 0.0
            || tick <= 0.0
            || min <= 0.0
            || max < min
            || notional < 0.0
        {
            return Err("Invalid instrument constraints".into());
        }
        Ok(Self {
            fetched_ms: now,
            quantity_step: step,
            price_tick: tick,
            min_quantity: min,
            max_quantity: max,
            min_notional: notional,
        })
    }
    fn current(&self, now: i64, step: f64, tick: f64) -> bool {
        super::utils::local_timestamp_is_fresh(now, self.fetched_ms, 600_000)
            && step.is_finite() && step > 0.0 && tick.is_finite() && tick > 0.0
            && (step - self.quantity_step).abs() <= self.quantity_step * 1e-9
            && (tick - self.price_tick).abs() <= self.price_tick * 1e-9
    }

    /// Before VWAP is available, only reject a minimum notional that fails
    /// even at the profile ceiling. Quantity already refers to the common lot.
    pub fn permits_lot(
        &self, now: i64, quantity: f64, max_notional: f64, step: f64, tick: f64,
    ) -> bool {
        self.current(now, step, tick)
            && quantity.is_finite()
            && quantity >= self.min_quantity
            && quantity <= self.max_quantity
            && max_notional.is_finite()
            && max_notional >= self.min_notional
            && super::orders::contract_count_is_integral(quantity / self.quantity_step)
    }

    pub fn permits(&self, now: i64, quantity: f64, price: f64, step: f64, tick: f64) -> bool {
        price.is_finite() && price > 0.0
            && self.permits_lot(now, quantity, quantity * price, step, tick)
    }
}

/// Release each map guard before looking in another cache. A metadata
/// refresh in progress can expose mixed versions. Reject mismatched grids.
pub fn current_grid(
    ctx: &crate::state::EngineContext, key: &str, now: i64,
) -> Option<(Specification, f64, f64)> {
    let spec = ctx.specifications.get(key)?.value().clone();
    let step = *ctx.multipliers.get(key)?;
    let tick = *ctx.tick_sizes.get(key)?;
    spec.current(now, step, tick).then_some((spec, step, tick))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn current_exchange_filters_override_generic_five_dollar_floor() {
        let v = serde_json::json!({"status":"TRADING","contractType":"PERPETUAL","marginAsset":"USDT","filters":[{"filterType":"LOT_SIZE","stepSize":"0.001","minQty":"0.001","maxQty":"100"},{"filterType":"PRICE_FILTER","tickSize":"0.1"},{"filterType":"MIN_NOTIONAL","notional":"100"}]});
        let s = Specification::parse("binance", &v, 1_000).unwrap();
        assert!(!s.permits(1_001, 0.001, 60_000.0, 0.001, 0.1));
        assert!(s.permits(1_001, 0.002, 60_000.0, 0.001, 0.1));
        assert!(s.permits(999, 0.002, 60_000.0, 0.001, 0.1));
        assert!(!s.permits(-1, 0.002, 60_000.0, 0.001, 0.1));
        assert!(!s.permits(601_001, 0.002, 60_000.0, 0.001, 0.1));
        assert!(!s.permits(1_001, 0.002, 60_000.0, 0.001, 0.01));
        assert!(!s.permits(1_001, 101.0, 60_000.0, 0.001, 0.1));
    }

    #[test]
    fn preflight_uses_the_profile_ceiling_until_actual_prices_are_available() {
        let cap = crate::engine::scanner_common::max_entry_notional(6.0, 15.0);
        let mut s = Specification {
            fetched_ms: 1_000, quantity_step: 0.001, price_tick: 0.01,
            min_quantity: 0.002, max_quantity: 1.0, min_notional: 100.0,
        };
        assert!(!s.permits_lot(1_001, 0.006, cap, 0.001, 0.01));
        s.min_notional = 6.90;
        assert!(s.permits_lot(1_001, 0.006, cap, 0.001, 0.01));
        assert!(!s.permits(1_001, 0.006, 1_000.0, 0.001, 0.01));
        assert!(!s.permits_lot(1_001, 0.001, cap, 0.001, 0.01));
        assert!(!s.permits_lot(1_001, 0.0065, cap, 0.001, 0.01));
        assert!(!s.permits_lot(1_001, 1.001, cap, 0.001, 0.01));
        assert!(!s.permits_lot(1_001, 0.006, f64::INFINITY, 0.001, 0.01));
    }

    #[test]
    fn rejects_tradifi_contract_with_a_crypto_ticker_collision() {
        let tradifi = serde_json::json!({
            "symbol": "BBXUSDT",
            "status": "TRADING",
            "contractType": "TRADIFI_PERPETUAL",
            "marginAsset": "USDT",
            "filters": [
                {"filterType":"LOT_SIZE","stepSize":"0.01","minQty":"0.01","maxQty":"460000"},
                {"filterType":"PRICE_FILTER","tickSize":"0.001"},
                {"filterType":"MIN_NOTIONAL","notional":"5"}
            ]
        });
        assert!(Specification::parse("binance", &tradifi, 1_000).is_err());
    }
}
