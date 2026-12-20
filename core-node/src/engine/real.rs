//! Real trading engine for core-node.
//!
//! run_cycle() is called directly by the engine loop (no HTTP).
//! Order placement, Leg Fallback, and Partial Fill Guard are all here.
//! Exchange signing is done inline following the same pattern as real-trader.

use base64::Engine as _;
use hmac::{Hmac, Mac};

use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

// ─── Exchange keys ────────────────────────────────────────────────────────────

#[cfg_attr(test, derive(Default))]
#[derive(Clone)]
pub struct ExchangeKeys {
    pub gate_key: String,
    pub gate_secret: String,
    pub kucoin_key: String,
    pub kucoin_secret: String,
    pub kucoin_passphrase: String,
    pub binance_key: String,
    pub binance_secret: String,
    pub bybit_key: String,
    pub bybit_secret: String,
    pub bitget_key: String,
    pub bitget_secret: String,
    pub bitget_passphrase: String,
    // New exchanges
    pub bingx_key: String,
    pub bingx_secret: String,
    pub bitmex_key: String,
    pub bitmex_secret: String,
    pub ascendex_key: String,
    pub ascendex_secret: String,
    pub xt_key: String,
    pub xt_secret: String,
    pub toobit_key: String,
    pub toobit_secret: String,
}

impl ExchangeKeys {
    pub fn from_env() -> Self {
        Self {
            gate_key: std::env::var("GATE_KEY").unwrap_or_default(),
            gate_secret: std::env::var("GATE_SECRET").unwrap_or_default(),
            kucoin_key: std::env::var("KUCOIN_KEY").unwrap_or_default(),
            kucoin_secret: std::env::var("KUCOIN_SECRET").unwrap_or_default(),
            kucoin_passphrase: std::env::var("KUCOIN_PASSPHRASE").unwrap_or_default(),
            binance_key: std::env::var("BINANCE_KEY").unwrap_or_default(),
            binance_secret: std::env::var("BINANCE_SECRET").unwrap_or_default(),
            bybit_key: std::env::var("BYBIT_KEY").unwrap_or_default(),
            bybit_secret: std::env::var("BYBIT_SECRET").unwrap_or_default(),
            bitget_key: std::env::var("BITGET_KEY").unwrap_or_default(),
            bitget_secret: std::env::var("BITGET_SECRET").unwrap_or_default(),
            bitget_passphrase: std::env::var("BITGET_PASSPHRASE").unwrap_or_default(),
            bingx_key: std::env::var("BINGX_KEY").unwrap_or_default(),
            bingx_secret: std::env::var("BINGX_SECRET").unwrap_or_default(),
            bitmex_key: std::env::var("BITMEX_KEY").unwrap_or_default(),
            bitmex_secret: std::env::var("BITMEX_SECRET").unwrap_or_default(),
            ascendex_key: std::env::var("ASCENDEX_KEY").unwrap_or_default(),
            ascendex_secret: std::env::var("ASCENDEX_SECRET").unwrap_or_default(),
            xt_key: std::env::var("XT_KEY").unwrap_or_default(),
            xt_secret: std::env::var("XT_SECRET").unwrap_or_default(),
            toobit_key: std::env::var("TOOBIT_KEY").unwrap_or_default(),
            toobit_secret: std::env::var("TOOBIT_SECRET").unwrap_or_default(),
        }
    }
    pub fn supports(&self, ex: &str) -> bool {
        match ex {
            "gate" => !self.gate_key.is_empty(),
            "kucoin" => !self.kucoin_key.is_empty(),
            "binance" => !self.binance_key.is_empty(),
            "bybit" => !self.bybit_key.is_empty(),
            "bitget" => !self.bitget_key.is_empty(),
            "bingx" => !self.bingx_key.is_empty(),
            "bitmex" => !self.bitmex_key.is_empty(),
            "ascendex" => !self.ascendex_key.is_empty(),
            "xt" => !self.xt_key.is_empty(),
            "toobit" => !self.toobit_key.is_empty(),
            _ => false,
        }
    }
}

// ─── Helpers (delegated to engine::utils) ─────────────────────────────────────

pub use crate::engine::utils::now_ms;
pub use crate::engine::utils::now_secs;

fn hmac_sha256_hex(secret: &[u8], data: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC any key");
    mac.update(data.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}
#[allow(dead_code)]
fn hmac_sha256_b64(secret: &[u8], data: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC any key");
    mac.update(data.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
}
#[allow(dead_code)]
pub fn kucoin_sign(
    secret: &str,
    passphrase: &str,
    ts: &str,
    method: &str,
    path: &str,
    body: &str,
) -> (String, String) {
    (
        hmac_sha256_b64(
            secret.as_bytes(),
            &format!("{}{}{}{}", ts, method, path, body),
        ),
        hmac_sha256_b64(secret.as_bytes(), passphrase),
    )
}
pub fn gate_sign(
    key: &str,
    secret: &str,
    method: &str,
    path: &str,
    body: &str,
) -> reqwest::header::HeaderMap {
    use sha2::Digest;
    let ts = now_secs().to_string();
    let (url_path, query_str) = if let Some(idx) = path.find('?') {
        (&path[..idx], &path[idx + 1..])
    } else {
        (path, "")
    };
    let body_hash = hex::encode(sha2::Sha512::digest(body.as_bytes()));
    let sign_str = format!("{}\n{}\n{}\n{}\n{}", method, url_path, query_str, body_hash, ts);
    let sig = {
        let mut mac = Hmac::<sha2::Sha512>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(sign_str.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    };
    let mut h = reqwest::header::HeaderMap::new();
    h.insert("KEY", key.parse().unwrap());
    h.insert("SIGN", sig.parse().unwrap());
    h.insert("Timestamp", ts.parse().unwrap());
    h.insert("Content-Type", "application/json".parse().unwrap());
    h
}
pub fn binance_sign(secret: &str, qs: &str) -> String {
    hmac_sha256_hex(secret.as_bytes(), qs)
}
pub fn bybit_sign(secret: &str, ts: &str, api_key: &str, recv_window: &str, body: &str) -> String {
    hmac_sha256_hex(
        secret.as_bytes(),
        &format!("{}{}{}{}", ts, api_key, recv_window, body),
    )
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct Trade {
    pub id: i64,
    pub pair: String,
    pub status: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub direction: String,
    pub volume: f64,
    pub entry_price_a: f64,
    pub entry_price_b: f64,
    pub entry_spread: f64,
    pub entry_time: i64,
    pub highest_spread: f64,
    pub pnl_a: f64,
    pub pnl_b: f64,
    pub close_reason: Option<String>,
    pub contracts_a: f64,
    pub contracts_b: f64,
    pub commission_cost: f64,
    pub slippage_cost: f64,
    /// Accumulated real funding cost since entry (updated every live-update cycle from exchange API).
    /// Positive = we net-paid funding; negative = we net-received funding.
    pub funding_cost: f64,
    /// Structural spread at entry time — the "base level" that the spread will converge to.
    /// Used by exit_manager to determine realistic zero-spread target.
    pub structural_spread: f64,
}

