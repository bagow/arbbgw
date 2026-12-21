use dashmap::DashMap;
use futures_util::{stream::FuturesUnordered, StreamExt};
use reqwest::Client;
use std::future::Future;
use std::sync::{Arc, OnceLock};
use tokio::time::Duration;
use tracing::{error, info, warn};

use crate::engine::exchanges::{get_connector, traits::PositionInfo};
use crate::engine::real::ExchangeKeys;
use crate::state::EngineContext;

/// Consecutive fetch error counter per exchange.
/// After MAX_CONSECUTIVE_ERRORS, the exchange is auto-banned.
static FETCH_ERROR_COUNTS: OnceLock<DashMap<String, u32>> = OnceLock::new();
fn error_counts() -> &'static DashMap<String, u32> {
    FETCH_ERROR_COUNTS.get_or_init(|| DashMap::new())
}
const MAX_CONSECUTIVE_ERRORS: u32 = 3;
const AUTO_BAN_DURATION_MS: i64 = 120_000; // 2 minutes

/// Record a successful fetch — resets error counter and clears ban.
fn record_fetch_success(ex: &str) {
    let counts = error_counts();
    if counts.get(ex).map(|v| *v > 0).unwrap_or(false) {
        counts.insert(ex.to_string(), 0);
    }
}

/// Record a fetch error — increments counter and auto-bans after threshold.
fn record_fetch_error(ex: &str, e_ctx: &EngineContext) {
    let counts = error_counts();
    let mut entry = counts.entry(ex.to_string()).or_insert(0);
    *entry += 1;
    let count = *entry;
    drop(entry);

    if count >= MAX_CONSECUTIVE_ERRORS {
        let now = crate::engine::utils::now_ms();
        crate::engine::risk_manager::ban_exchange(ex, now + AUTO_BAN_DURATION_MS);
        crate::engine::risk_manager::mark_balance_low(ex, e_ctx);
        error!(
            "[fetcher] 🔴 AUTO-BAN {}: {} consecutive fetch errors. Banned for {}s, balance_low=true.",
            ex, count, AUTO_BAN_DURATION_MS / 1000
        );
        // Reset counter so ban message doesn't repeat every cycle
        counts.insert(ex.to_string(), 0);
    }
}

async fn refresh_exchange(
    ex: &'static str,
    http: Client,
    keys: Arc<ExchangeKeys>,
    e_ctx: Arc<EngineContext>,
) {
    let Some(conn) = get_connector(ex) else {
        return;
    };
    // Both requests start in the same join. Network time counts against the
    // freshness budget, including time spent waiting for the slower endpoint.
    refresh_snapshots(
        ex,
        &e_ctx,
        crate::engine::utils::now_ms(),
        conn.fetch_balances(&http, &keys),
        conn.fetch_positions(&http, &keys),
    )
    .await;
}

async fn refresh_snapshots(
    ex: &str,
    e_ctx: &EngineContext,
    requested_ms: i64,
    balances: impl Future<Output = Result<(f64, f64), String>>,
    positions: impl Future<Output = Result<Vec<PositionInfo>, String>>,
) {
    // While the other endpoint is pending only tighten existing checks.
    // Never refresh a timestamp, grant margin or clear a position early.
    let (balances, positions) = tokio::join!(
        async {
            let (wallet, available) = balances.await?;
            if !wallet.is_finite() || !available.is_finite() {
                crate::engine::risk_manager::mark_balance_low(ex, e_ctx);
                return Err(String::from("non-finite account balance"));
            }
            let low = wallet <= 1.0;
            if low {
                crate::engine::risk_manager::mark_balance_low(ex, e_ctx);
            }
            if let Some(mut cached) = e_ctx.margin_balances.get_mut(ex) {
                if cached.is_finite() && available < *cached {
                    *cached = available;
                }
            }
            Ok((wallet, available, low))
        },
        async {
            positions.await.map(|positions| {
                // Keep published snapshots intact. Revoke freshness if the
                // cached list would still admit a newly occupied symbol.
                let cached = e_ctx.positions.get(ex);
                let old = cached.as_deref().map(Vec::as_slice).unwrap_or_default();
                let blocks = |p: &PositionInfo| !p.size.is_finite() || p.size.abs() > 1e-12;
                let new_exposure = positions.iter().any(|p| {
                    blocks(p)
                        && !old.iter().any(|o| {
                            blocks(o) && crate::engine::utils::symbols_match(&o.symbol, &p.symbol)
                        })
                });
                let previous_count = old.len();
                drop(cached);
                if new_exposure {
                    e_ctx.positions_updated_ms.remove(ex);
                }
                (positions, previous_count)
            })
        }
    );
    let mut had_error = false;

    match balances {
        Ok((wallet, available, low)) => {
            e_ctx.balances.insert(ex.to_string(), wallet);
            e_ctx.margin_balances.insert(ex.to_string(), available);
            e_ctx
                .balances_updated_ms
                .insert(ex.to_string(), requested_ms);
            e_ctx.balance_low.insert(ex.to_string(), low);
        }
        Err(error) => {
            had_error = true;
            let message = error.to_string();
            if message.contains("banned") || message.contains("ban") {
                tracing::debug!("[{}] balance fetch skipped (banned)", ex);
            } else {
                error!("[{}] balance fetch err: {}", ex, message);
            }
        }
    }

    match positions {
        Ok((positions, previous_count)) => {
            if positions.len() != previous_count {
                info!("[{}] positions: {} → {}", ex, previous_count, positions.len());
            }
            e_ctx.positions.insert(ex.to_string(), positions);
            e_ctx
                .positions_updated_ms
                .insert(ex.to_string(), requested_ms);
        }
        Err(error) => {
            had_error = true;
            warn!(
                "[{}] fetch_positions err: {} — keeping previous cache",
                ex, error
            );
        }
    }

    if had_error {
        record_fetch_error(ex, e_ctx);
    } else {
        record_fetch_success(ex);
    }
}

/// Spawn background task that refreshes balances and fee rates.
/// Adaptive intervals:
///   - Normal mode : every 25s — full refresh (balance + fee rates) for all exchanges
///   - Recovery mode: every 5s  — balance ONLY for the exchange(s) with balance_low=true
///     Fee rates are NOT re-fetched in recovery mode to avoid rate limits.
pub fn start_balance_fetcher(
    http: Client,
    keys: Arc<ExchangeKeys>,
    e_ctx: Arc<EngineContext>,
    settings: Arc<tokio::sync::RwLock<Vec<crate::settings::TradingSettings>>>,
) {
    tokio::spawn(async move {
        let normal_interval_s = 25u64;
        let all_exchanges = [
            "binance", "gate", "kucoin", "bybit", "bitget",
            "bingx", "bitmex", "ascendex", "xt", "toobit",
        ];
        let mut refresh_timer = tokio::time::interval(Duration::from_secs(normal_interval_s));
        refresh_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            refresh_timer.tick().await;
            // Check which exchanges are explicitly enabled
            let active_exchanges: Vec<&str> = {
                let p = settings.read().await;
                all_exchanges
                    .into_iter()
                    .filter(|ex| {
                        p.is_empty()
                            || !p
                                .iter()
                                .all(|x| x.disabled_exchanges.contains(&ex.to_string()))
                    })
                    .collect()
            };

            // Clear positions for disabled exchanges to prevent stale ghost positions
            for ex in &all_exchanges {
                if !active_exchanges.contains(ex) {
                    e_ctx.positions.remove(*ex);
                }
            }

            let mut refreshes = FuturesUnordered::new();
            for &ex in &active_exchanges {
                if !keys.supports(ex) {
                    continue;
                }
                refreshes.push(refresh_exchange(
                    ex,
                    http.clone(),
                    keys.clone(),
                    e_ctx.clone(),
                ));
            }
            while refreshes.next().await.is_some() {
            }

            // Diagnostic: log current fee_rates and balances
            {
                let mut fee_diag = String::from("[fetcher] fee_rates:");
                for item in e_ctx.fee_rates.iter() {
                    fee_diag.push_str(&format!(" {}={:.6}", item.key(), item.value()));
                }
                let mut bal_diag = String::from(" | balances:");
                for item in e_ctx.balances.iter() {
                    bal_diag.push_str(&format!(" {}=${:.2}", item.key(), item.value()));
                }
                info!("{}{}", fee_diag, bal_diag);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;
    use tokio::sync::oneshot;

    fn account(ex: &str) -> EngineContext {
        let ctx = EngineContext::default();
        ctx.balances.insert(ex.into(), 10.0);
        ctx.margin_balances.insert(ex.into(), 8.0);
        ctx.balance_low.insert(ex.into(), false);
        ctx.positions.insert(ex.into(), vec![]);
        ctx.balances_updated_ms.insert(ex.into(), 100);
        ctx.positions_updated_ms.insert(ex.into(), 100);
        ctx
    }

    fn exposure(symbol: &str) -> PositionInfo {
        PositionInfo {
            symbol: symbol.into(),
            size: -1.0,
            entry_price: 1.0,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
            accumulated_fee: 0.0,
            accumulated_funding: 0.0,
        }
    }

    #[tokio::test]
    async fn early_balance_can_only_tighten_limits_until_positions_arrive() {
        let ex = "fetch-balance-first";
        for (wallet, available, was_low, pending_margin, pending_low) in [
            (10.0, 3.0, false, 3.0, false),
            (1.0, 8.0, false, 8.0, true),
            (10.0, 8.0, false, 8.0, false),
            (10.0, 9.0, false, 8.0, false),
            (10.0, 9.0, true, 8.0, true),
        ] {
            let ctx = account(ex);
            ctx.balance_low.insert(ex.into(), was_low);
            let (tx, rx) = oneshot::channel();
            let refresh = refresh_snapshots(ex, &ctx, 200, ready(Ok((wallet, available))), async {
                rx.await.unwrap()
            });
            tokio::pin!(refresh);
            assert!(futures_util::poll!(&mut refresh).is_pending());
            assert_eq!(*ctx.margin_balances.get(ex).unwrap(), pending_margin);
            assert_eq!(*ctx.balance_low.get(ex).unwrap(), pending_low);
            assert_eq!(*ctx.balances_updated_ms.get(ex).unwrap(), 100);
            tx.send(Ok(vec![])).unwrap();
            refresh.await;
            assert_eq!(*ctx.margin_balances.get(ex).unwrap(), available);
            assert_eq!(*ctx.balance_low.get(ex).unwrap(), wallet <= 1.0);
            assert_eq!(*ctx.balances_updated_ms.get(ex).unwrap(), 200);
            assert_eq!(*ctx.positions_updated_ms.get(ex).unwrap(), 200);
        }
    }

    #[tokio::test]
    async fn early_positions_block_new_exposure_without_clearing_old_exposure() {
        let ex = "fetch-positions-first";
        for (old, new, revoked) in [
            (vec![], vec![], false),
            (vec![], vec!["Y"], true),
            (vec!["X"], vec![], false),
            (vec!["X"], vec!["X"], false),
            (vec!["BTCUSDT"], vec!["XBTUSDTM"], false),
            (vec!["X"], vec!["Y"], true),
        ] {
            let ctx = account(ex);
            ctx.positions
                .insert(ex.into(), old.iter().copied().map(exposure).collect());
            let symbols = || {
                ctx.positions
                    .get(ex)
                    .unwrap()
                    .iter()
                    .map(|p| p.symbol.clone())
                    .collect::<Vec<_>>()
            };
            let (tx, rx) = oneshot::channel();
            let refresh = refresh_snapshots(
                ex,
                &ctx,
                200,
                async { rx.await.unwrap() },
                ready(Ok(new.iter().copied().map(exposure).collect())),
            );
            tokio::pin!(refresh);
            assert!(futures_util::poll!(&mut refresh).is_pending());
            assert_eq!(symbols(), old);
            assert_eq!(
                ctx.positions_updated_ms.get(ex).map(|v| *v),
                (!revoked).then_some(100)
            );
            tx.send(Ok((10.0, 8.0))).unwrap();
            refresh.await;
            assert_eq!(symbols(), new);
            assert_eq!(*ctx.positions_updated_ms.get(ex).unwrap(), 200);
        }
    }

    #[tokio::test]
    async fn unknown_position_size_is_not_flat_and_a_balance_error_cannot_renew_its_stamp() {
        let ex = "fetch-unknown-position";
        let ctx = account(ex);
        let mut position = exposure("X");
        position.size = f64::NAN;
        let (tx, rx) = oneshot::channel();
        let refresh = refresh_snapshots(
            ex,
            &ctx,
            200,
            async { rx.await.unwrap() },
            ready(Ok(vec![position])),
        );
        tokio::pin!(refresh);
        assert!(futures_util::poll!(&mut refresh).is_pending());
        assert!(!ctx.positions_updated_ms.contains_key(ex));
        tx.send(Err("transport".into())).unwrap();
        refresh.await;
        assert_eq!(*ctx.balances_updated_ms.get(ex).unwrap(), 100);
        assert_eq!(*ctx.positions_updated_ms.get(ex).unwrap(), 200);
        assert!(ctx.positions.get(ex).unwrap()[0].size.is_nan());
    }

    #[tokio::test]
    async fn invalid_balances_block_immediately_and_errors_do_not_refresh_timestamps() {
        for (ex, balance) in [
            ("fetch-wallet-invalid", Ok((f64::NAN, 9.0))),
            ("fetch-margin-invalid", Ok((10.0, f64::INFINITY))),
            ("fetch-transport", Err("transport".into())),
        ] {
            let ctx = account(ex);
            let invalid = balance.is_ok();
            let (tx, rx) = oneshot::channel();
            let refresh =
                refresh_snapshots(ex, &ctx, 200, ready(balance), async { rx.await.unwrap() });
            tokio::pin!(refresh);
            assert!(futures_util::poll!(&mut refresh).is_pending());
            assert_eq!(*ctx.balance_low.get(ex).unwrap(), invalid);
            tx.send(Err("transport".into())).unwrap();
            refresh.await;
            assert_eq!(*ctx.balances_updated_ms.get(ex).unwrap(), 100);
            assert_eq!(*ctx.positions_updated_ms.get(ex).unwrap(), 100);
            assert_eq!(*ctx.balances.get(ex).unwrap(), 10.0);
            assert_eq!(*ctx.margin_balances.get(ex).unwrap(), 8.0);
            assert_eq!(*ctx.balance_low.get(ex).unwrap(), invalid);
        }
    }
}
