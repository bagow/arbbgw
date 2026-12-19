use crate::engine::real::ExchangeKeys;
use async_trait::async_trait;
use reqwest::Client;

use serde::{Deserialize, Serialize};

/// Info about a single open position on an exchange.
/// Returned by fetch_positions() — used to verify that trades actually exist on the exchange.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PositionInfo {
    /// Standardised symbol, e.g. "BTCUSDT"
    pub symbol: String,
    /// Signed size: >0 = long, <0 = short, 0 = no position
    pub size: f64,
    /// Average entry price (from exchange)
    pub entry_price: f64,
    /// Unrealised PnL reported by the exchange
    pub unrealized_pnl: f64,
    /// Realised PnL reported by the exchange (if available)
    pub realized_pnl: f64,
    /// Accumulated fee for this position so far
    pub accumulated_fee: f64,
    /// Accumulated funding for this position so far
    pub accumulated_funding: f64,
}

#[async_trait]
pub trait ExchangeConnector: Send + Sync {
    /// Refuse to mix new managed exposure with resting orders owned elsewhere.
    async fn symbol_has_no_open_orders(
        &self,
        _http: &Client,
        _keys: &ExchangeKeys,
        _pair: &str,
    ) -> Result<bool, String> {
        Err("Open order preflight unsupported".into())
    }
    /// Only connectors implementing idempotent identity lookup may open managed trades.
    fn supports_managed_orders(&self) -> bool {
        false
    }
    async fn submit_managed(
        &self,
        _http: &Client,
        _keys: &ExchangeKeys,
        _request: &crate::engine::orders::OrderRequest,
        _entry_since: Option<std::time::Instant>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        Err("Managed order submission unsupported".into())
    }
    async fn query_managed(
        &self,
        _http: &Client,
        _keys: &ExchangeKeys,
        _request: &crate::engine::orders::OrderRequest,
        _order_id: Option<&str>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        Err("Managed order reconciliation unsupported".into())
    }

    /// Resolve final order accounting outside the hedge-critical path.
    /// Connectors may perform extra ledger queries here to prove exact fees.
    async fn reconcile_managed(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        request: &crate::engine::orders::OrderRequest,
        order_id: Option<&str>,
    ) -> Result<crate::engine::orders::OrderObservation, String> {
        self.query_managed(http, keys, request, order_id).await
    }

    /// Return the complete funding ledger for this symbol and inclusive time range.
    /// An incomplete page or unsupported ledger is an error, never an empty success.
    async fn funding_events(
        &self,
        _http: &Client,
        _keys: &ExchangeKeys,
        _pair: &str,
        _from: i64,
        _to: i64,
    ) -> Result<Vec<crate::engine::orders::FundingEvent>, String> {
        Err("Funding ledger unsupported".into())
    }

    /// Fetches balances in USD(T). Returns (wallet_balance, available_margin).
    async fn fetch_balances(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<(f64, f64), String>;

    /// Fetches the account's actual taker fee for one contract. (e.g. 0.0005)
    async fn fetch_taker_fee(&self, http: &Client, keys: &ExchangeKeys, pair: &str) -> Result<f64, String>;

    /// Ensures leverage and margin mode are correctly set.
    async fn ensure_leverage(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
        pair: &str,
        leverage: f64,
    ) -> Result<(), String>;

    /// Fetch all open positions with non-zero size, including accumulated metrics if available.
    async fn fetch_positions(
        &self,
        http: &Client,
        keys: &ExchangeKeys,
    ) -> Result<Vec<PositionInfo>, String>;
}
