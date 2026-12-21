//! Engine utilities — single source of truth for common helpers.
//!
//! Previously duplicated across real.rs, risk_manager.rs, and scanner.rs.

use dashmap::DashMap;
use std::sync::OnceLock;

/// Current time in milliseconds since UNIX epoch.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Current time in seconds since UNIX epoch.
pub fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

/// Check freshness of a timestamp written by another task in this process.
///
/// Callers commonly capture `now` and then read a concurrent DashMap. The
/// writer can publish a newer timestamp between those operations, producing a
/// tiny negative age for data that is actually the freshest available. Keep a
/// bounded tolerance so that race is accepted without treating arbitrary
/// future or stale timestamps as valid.
pub fn local_timestamp_is_fresh(now: i64, updated: i64, max_age_ms: i64) -> bool {
    const CONCURRENT_UPDATE_TOLERANCE_MS: i64 = 1_000;
    if now <= 0 || updated <= 0 || max_age_ms < 0 {
        return false;
    }
    (-CONCURRENT_UPDATE_TOLERANCE_MS..=max_age_ms)
        .contains(&now.saturating_sub(updated))
}

/// Check if a cooldown is still active.
/// Supports two contract modes:
/// 1) `marker` = last event timestamp → active if `now - marker < cooldown_ms`
/// 2) `marker` = blocked-until timestamp → active if `marker > now`
///
/// Mixing modes is a bug source: a blocked-until marker that has just expired
/// would be re-interpreted as a last-event marker and stay active for another
/// full window. Callers that store absolute deadlines must use
/// [`blocked_until_active`] instead.
pub fn cooldown_active(marker: i64, now: i64, cooldown_ms: i64) -> bool {
    if marker <= 0 {
        return false;
    }
    if marker > now {
        return true;
    }
    now - marker < cooldown_ms
}

/// Check an absolute "blocked until" marker (Unix ms). Always pair this with
/// writers that store `now + ttl`, never with last-event markers.
pub fn blocked_until_active(marker: i64, now: i64) -> bool {
    marker > 0 && marker > now
}

/// Decode the exchange's exact linear futures symbol without folding distinct bases.
pub(crate) fn kucoin_usdt_pair(raw: &str) -> Option<String> {
    match raw.strip_suffix("USDTM")? {
        // BTCUSDT orders always go to XBTUSDTM. Never alias a second contract to it.
        "" | "BTC" => None,
        "XBT" => Some("BTCUSDT".into()),
        // Generic account matching strips delimiters and uppercases input.
        // Do not turn a noncanonical wire ID into another managed position.
        base if base.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) => {
            Some(format!("{base}USDT"))
        }
        _ => None,
    }
}

/// Normalize exchange-specific symbol format to canonical form (e.g. "BTCUSDT").
pub fn normalize_symbol(sym: &str) -> String {
    let mut s = sym.to_uppercase();
    s = s.replace(['-', '_', '/'], "");
    if s == "XBTUSDTM" {
        return "BTCUSDT".to_string();
    }
    if s == "XBTUSDT" {
        return "BTCUSDT".to_string();
    }
    if s.ends_with("USDTM") {
        s = s.trim_end_matches('M').to_string();
    }
    s
}

/// Check if two symbols refer to the same instrument.
pub fn symbols_match(a: &str, b: &str) -> bool {
    normalize_symbol(a) == normalize_symbol(b)
}

// The live account's recent KuCoin fills were charged 0.06%. Candidate
// preflight replaces this with the authenticated symbol rate before an order,
// but discovery, public warm ranking and shadow replay need a conservative
// value before that pair-specific request completes.
const KUCOIN_TAKER_FEE_FALLBACK: f64 = 0.0006;

/// Lifetime of a cached taker-fee rate. A stale rate silently changes the
/// round-trip break-even, so readers must enforce this too, not only the
/// candidate-preflight writer.
pub const FEE_TTL_MS: i64 = 3_600_000;

/// Get cached taker fee rate for an exchange (as fraction, e.g. 0.0005 = 0.05%).
/// Falls back when the cached value is missing, stale, or implausible.
pub fn get_exchange_fee(
    exchange: &str,
    pair: &str,
    default_fee: f64,
    e_ctx: &crate::state::EngineContext,
) -> f64 {
    exchange_fee_sample(exchange, pair, default_fee, e_ctx, now_ms()).0
}

/// A fallback has no account timestamp. Capture the effective rate and
/// its evidence in one read, including for the public shadow recorder.
pub(crate) fn exchange_fee_sample(
    exchange: &str,
    pair: &str,
    default_fee: f64,
    e_ctx: &crate::state::EngineContext,
    now: i64,
) -> (f64, Option<i64>) {
    let key = exchange_pair_key(exchange, pair);
    if let Some(quote) = e_ctx.fee_quote(&key) {
        if let Some(rate) = quote.rate_for_window(now, 0) {
            return (rate, Some(quote.requested_ms));
        }
    }
    let fallback = if exchange == "kucoin" {
        default_fee.max(KUCOIN_TAKER_FEE_FALLBACK)
    } else {
        default_fee
    };
    (fallback, None)
}

pub(crate) fn fee_covers_window(stamp: i64, now: i64, required_ms: i64) -> bool {
    stamp > 0 && now >= stamp && (0..=FEE_TTL_MS).contains(&required_ms)
        && now - stamp <= FEE_TTL_MS - required_ms
}

/// An estimate used for discovery must never masquerade as an account quote.
pub(crate) fn cached_taker_fee(
    exchange: &str,
    pair: &str,
    e_ctx: &crate::state::EngineContext,
    now: i64,
) -> Option<f64> {
    cached_taker_fee_for_window(exchange, pair, e_ctx, now, 0)
}

pub(crate) fn cached_taker_fee_for_window(
    exchange: &str,
    pair: &str,
    e_ctx: &crate::state::EngineContext,
    now: i64,
    required_ms: i64,
) -> Option<f64> {
    let key = exchange_pair_key(exchange, pair);
    e_ctx.fee_quote(&key)?.rate_for_window(now, required_ms)
}

/// Static liquidity ranking for exchanges.
/// Lower = more liquid. Used to determine entry order (less liquid first).
pub fn liquidity_rank(exchange: &str) -> u8 {
    match exchange {
        "binance" => 1,
        "bybit" => 2,
        "gate" => 3,
        "bitget" => 4,
        "bingx" => 5,
        "kucoin" => 6,
        "bitmex" => 7,
        "ascendex" => 8,
        "toobit" => 9,
        "xt" => 10,
        _ => 50,
    }
}

/// Build the canonical \"exchange:PAIR\" key used across all DashMaps.
/// Eliminates 15+ `format!("{}:{}", exchange, pair)` duplications.
#[inline]
pub fn exchange_pair_key(exchange: &str, pair: &str) -> String {
    format!("{}:{}", exchange, pair)
}

// ── WS CONNECTED-AT TRACKING ────────────────────────────────────────────────
// Global static (like ban_registry in risk_manager.rs) — avoids threading
// EngineContext through all WS trader loops.

static WS_CONNECTED_AT: OnceLock<DashMap<String, i64>> = OnceLock::new();

fn ws_connected_map() -> &'static DashMap<String, i64> {
    WS_CONNECTED_AT.get_or_init(|| DashMap::new())
}

/// Record when a WS trading connection was established.
/// Called from ws_trader.rs, ws_gate.rs, ws_bybit.rs on reconnect.
pub fn record_ws_connected(exchange: &str) {
    ws_connected_map().insert(exchange.to_string(), now_ms());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kucoin_pairs_only_map_the_exact_xbt_contract() {
        for (raw, pair) in [
            ("XBTUSDTM", "BTCUSDT"),
            ("AIXBTUSDTM", "AIXBTUSDT"),
            ("1000BONKUSDTM", "1000BONKUSDT"),
            ("AUSDTMBUSDTM", "AUSDTMBUSDT"),
        ] {
            assert_eq!(kucoin_usdt_pair(raw).as_deref(), Some(pair));
        }
        for raw in [
            "USDTM", "BTCUSDTM", "ETHUSDM", "XBTUSDM", "AIXBTUSDT", "A_B-USDTM", "xbtUSDTM",
        ] {
            assert_eq!(kucoin_usdt_pair(raw), None);
        }
    }

    #[test]
    fn normalize_symbol_strips_separators_and_case() {
        assert_eq!(normalize_symbol("btc-usdt"), "BTCUSDT");
        assert_eq!(normalize_symbol("BTC_USDT"), "BTCUSDT");
        assert_eq!(normalize_symbol("BTC/USDT"), "BTCUSDT");
        assert_eq!(normalize_symbol("BTCUSDT"), "BTCUSDT");
    }

    #[test]
    fn normalize_symbol_maps_exchange_aliases() {
        assert_eq!(normalize_symbol("XBTUSDTM"), "BTCUSDT");
        assert_eq!(normalize_symbol("XBTUSDT"), "BTCUSDT");
        assert_eq!(normalize_symbol("ETHUSDTM"), "ETHUSDT");
    }

    #[test]
    fn symbols_match_across_exchange_formats() {
        assert!(symbols_match("BTC_USDT", "btc-usdt"));
        assert!(symbols_match("XBTUSDTM", "BTCUSDT"));
        assert!(!symbols_match("BTCUSDT", "ETHUSDT"));
    }

    #[test]
    fn cooldown_inactive_when_marker_unset() {
        assert!(!cooldown_active(0, 1_000_000, 5_000));
        assert!(!cooldown_active(-1, 1_000_000, 5_000));
    }

    #[test]
    fn cooldown_active_for_blocked_until_marker() {
        let now = 1_000_000;
        assert!(cooldown_active(now + 1, now, 0));
    }

    #[test]
    fn cooldown_expires_exactly_at_window_edge() {
        let now = 1_000_000;
        assert!(cooldown_active(now - 4_999, now, 5_000));
        assert!(!cooldown_active(now - 5_000, now, 5_000));
        assert!(!cooldown_active(now - 10_000, now, 5_000));
    }

    #[test]
    fn blocked_until_marker_never_extends_its_own_window() {
        let now = 1_000_000;
        assert!(blocked_until_active(now + 1, now));
        assert!(!blocked_until_active(now, now));
        // A just-expired absolute deadline must not look like a fresh
        // last-event cooldown (the mixed-mode double count).
        assert!(!blocked_until_active(now - 1, now));
        assert!(!blocked_until_active(0, now));
    }

    #[test]
    fn local_freshness_accepts_bounded_concurrent_updates() {
        let now = 10_000;
        assert!(local_timestamp_is_fresh(now, now - 750, 750));
        assert!(!local_timestamp_is_fresh(now, now - 751, 750));
        assert!(local_timestamp_is_fresh(now, now + 1, 750));
        assert!(local_timestamp_is_fresh(now, now + 1_000, 750));
        assert!(!local_timestamp_is_fresh(now, now + 1_001, 750));
        assert!(!local_timestamp_is_fresh(now, 0, 750));
    }

    #[test]
    fn liquidity_rank_orders_thin_exchanges_last() {
        assert!(liquidity_rank("binance") < liquidity_rank("kucoin"));
        assert!(liquidity_rank("kucoin") < liquidity_rank("xt"));
        assert_eq!(liquidity_rank("unknown-exchange"), 50);
    }

    #[test]
    fn exchange_pair_key_is_stable() {
        assert_eq!(exchange_pair_key("gate", "BTCUSDT"), "gate:BTCUSDT");
    }

    #[test]
    fn fee_discovery_distinguishes_zero_from_unknown_or_expired_rates() {
        let ctx = crate::state::EngineContext::default();
        let key = "kucoin:DOSUSDT";
        let at = 1_000;
        let rate = |now| cached_taker_fee("kucoin", "DOSUSDT", &ctx, now);
        assert_eq!(rate(at), None);
        ctx.seed_fee_quote(key.into(), 0.0, 0);
        assert_eq!(rate(at), None);
        ctx.seed_fee_quote(key.into(), 0.0, at);
        assert_eq!(rate(at - 1), None);
        assert_eq!(rate(at), Some(0.0));
        assert_eq!(rate(at + FEE_TTL_MS), Some(0.0));
        assert_eq!(rate(at + FEE_TTL_MS + 1), None);
        for invalid in [f64::NAN, -0.001, 0.011] {
            ctx.seed_fee_quote(key.into(), invalid, at);
            assert_eq!(rate(at), None);
        }
    }

    #[test]
    fn kucoin_fee_fallback_matches_observed_taker_rate_until_preflight() {
        let ctx = crate::state::EngineContext::default();
        assert_eq!(get_exchange_fee("binance", "BTCUSDT", 0.0005, &ctx), 0.0005);
        assert_eq!(get_exchange_fee("kucoin", "BTCUSDT", 0.0005, &ctx), 0.0006);

        ctx.seed_fee_quote("kucoin:BTCUSDT".into(), 0.0004, 0);
        // A rate without a timestamp is not authoritative.
        assert_eq!(get_exchange_fee("kucoin", "BTCUSDT", 0.0005, &ctx), 0.0006);
        ctx.seed_fee_quote("kucoin:BTCUSDT".into(), 0.0004, now_ms());
        assert_eq!(get_exchange_fee("kucoin", "BTCUSDT", 0.0005, &ctx), 0.0004);
        // Stale evidence falls back instead of silently lowering break-even.
        ctx.seed_fee_quote("kucoin:BTCUSDT".into(), 0.0004, now_ms() - FEE_TTL_MS - 1);
        assert_eq!(get_exchange_fee("kucoin", "BTCUSDT", 0.0005, &ctx), 0.0006);
    }

    #[test]
    fn now_ms_and_now_secs_agree() {
        let ms = now_ms();
        let secs = now_secs();
        assert!((ms / 1000 - secs).abs() <= 1);
    }
}
