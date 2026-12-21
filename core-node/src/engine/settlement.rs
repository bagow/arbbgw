//! Reconcile only owned orders and identified funding ledger entries. No time-window fill sums.
use super::{
    exchanges::get_connector,
    funding_guard::{CAPTURE_MAX_SETTLEMENT_SKEW_MS, EXIT_BUFFER_MS},
    journal::{aggregate, FillBounds, Journal, JournalOrder, ManagedTrade},
    orders::FundingEvent,
    real::ExchangeKeys,
};
use reqwest::Client;
use std::{collections::HashMap, sync::Arc};

const FUNDING_EVENT_TIME_TOLERANCE_MS: i64 = 90_000;

// The time we may have owned a position and the time its funding can appear
// in the ledger are distinct. Only the latter gets a posting tolerance.
#[derive(Debug)]
struct FundingWindow {
    from: i64,
    to: i64,
    expected_ms: Option<i64>,
}

struct FundingQuery {
    leg: &'static str,
    exchange: String,
    window: FundingWindow,
}

impl FundingWindow {
    fn require_evidence(
        &self,
        leg: &str,
        exchange: &str,
        events: &[FundingEvent],
    ) -> anyhow::Result<()> {
        if events
            .iter()
            .any(|e| !(self.from..=self.to).contains(&e.time_ms))
        {
            anyhow::bail!("Funding event outside the owned ledger window for {exchange}");
        }
        if let Some(settlement) = self.expected_ms {
            // The indicative rate, including a zero quote, is not proof of
            // the actual payment. Never convert missing evidence into a zero.
            if !events.iter().any(|event| {
                event.time_ms.abs_diff(settlement) <= FUNDING_EVENT_TIME_TOLERANCE_MS as u64
            }) {
                anyhow::bail!(
                    "Funding ledger for leg {leg} ({exchange}) is not visible yet"
                );
            }
        }
        Ok(())
    }
}

fn capture_window(
    t: &ManagedTrade,
    index: usize,
    orders: &[JournalOrder],
    bounds: &HashMap<String, FillBounds>,
    next_entry_ms: Option<i64>,
    end_ms: i64,
    now_ms: i64,
) -> anyhow::Result<FundingWindow> {
    let (earliest, settlement) = if t.plan.signal.funding_capture {
        let latest = t
            .plan
            .funding_settlement_ms
            .ok_or_else(|| anyhow::anyhow!("Funding capture has no durable settlement"))?;
        match t.plan.funding_settlements_ms {
            Some(times) => {
                anyhow::ensure!(
                    times[0].max(times[1]) == latest
                        && times[0].abs_diff(times[1]) <= CAPTURE_MAX_SETTLEMENT_SKEW_MS as u64,
                    "Inconsistent funding settlement times"
                );
                (times[index], times[index])
            }
            // Older plans only saved the later of two synchronized settlements.
            None => (latest.saturating_sub(CAPTURE_MAX_SETTLEMENT_SKEW_MS), latest),
        }
    } else {
        // EMA is supposed to close before either payment. A delayed or partial
        // close can cross one or both independent settlement clocks.
        let times = t.plan.funding_settlements_ms
            .ok_or_else(|| anyhow::anyhow!("Missing EMA funding schedule"))?;
        let first = times[0].min(times[1]);
        anyhow::ensure!(
            first > t.created_ms && t.plan.funding_settlement_ms.is_none()
                && first.checked_sub(EXIT_BUFFER_MS) == t.plan.funding_deadline_ms,
            "Inconsistent EMA funding schedule"
        );
        (times[index], times[index])
    };
    anyhow::ensure!(earliest > 0, "Invalid funding settlement timestamp");

    let leg = ["A", "B"][index];
    let mut first_send = i64::MAX;
    let mut last_close = i64::MIN;
    let mut proven_open = 0.0;
    for o in orders
        .iter()
        .filter(|o| o.leg == leg && o.observation.filled_quantity > 0.0)
    {
        let span = bounds
            .get(&o.request.client_id)
            .ok_or_else(|| anyhow::anyhow!("Missing fill bounds for leg {leg}"))?;
        anyhow::ensure!(
            t.created_ms <= span.submitted_ms
                && span.submitted_ms <= span.confirmed_ms
                && span.confirmed_ms <= end_ms,
            "Inconsistent fill times for leg {leg}"
        );
        let quantity = o.observation.filled_quantity;
        if o.request.reduce_only {
            // Only the last positive close fill can prove a partial hedge flat.
            last_close = last_close.max(span.confirmed_ms);
            if span.submitted_ms <= settlement {
                proven_open -= quantity;
            }
        } else {
            first_send = first_send.min(span.submitted_ms);
            if span.confirmed_ms < earliest {
                proven_open += quantity;
            }
        }
    }
    anyhow::ensure!(
        first_send <= last_close,
        "Missing completed exposure for leg {leg}"
    );
    anyhow::ensure!(
        next_entry_ms.is_none_or(|next| last_close < next),
        "Ambiguous overlapping exposure for leg {leg}"
    );
    let overlaps = first_send <= settlement && last_close >= earliest;
    let mut to = last_close;
    // Search beyond the exit only when the position was definitely still
    // held at settlement. Cap the search before the next owner of this pair.
    if overlaps && proven_open > 1e-9 {
        let until = settlement
            .saturating_add(FUNDING_EVENT_TIME_TOLERANCE_MS)
            .min(now_ms)
            .min(next_entry_ms.map_or(i64::MAX, |next| next.saturating_sub(1)));
        to = to.max(until);
    }
    Ok(FundingWindow {
        from: first_send,
        to,
        expected_ms: overlaps.then_some(settlement),
    })
}

/// This snapshot protects scheduling capacity. Reservation still reads the
/// journal transactionally, including if a refresh fails.
pub async fn start(
    j: Journal,
    http: Client,
    keys: Arc<ExchangeKeys>,
) -> tokio::sync::watch::Receiver<Arc<HashMap<String, i64>>> {
    let initial = j.pair_loss_quarantines(super::utils::now_ms()).await;
    let mut refresh = initial.is_err();
    let (tx, rx) = tokio::sync::watch::channel(Arc::new(initial.unwrap_or_else(|e| {
        tracing::warn!("[accounting] Cannot preload loss quarantine: {}", e);
        HashMap::new()
    })));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(30));
        loop {
            tick.tick().await;
            match j.accounting_due().await {
                Ok(rows) => {
                    refresh |= !rows.is_empty();
                    for (t, end) in rows {
                        if let Err(e) = j.accounting_attempt(t.id, None).await {
                            tracing::error!("Accounting DB: {}", e);
                            continue;
                        }
                        if let Err(e) = reconcile(&j, &http, &keys, &t, end).await {
                            tracing::warn!("[accounting] trade={} pending: {}", t.id, e);
                            let _ = j.accounting_attempt(t.id, Some(e.to_string())).await;
                        }
                    }
                }
                Err(e) => tracing::error!("Cannot load accounting queue: {}", e),
            }
            if refresh {
                match j.pair_loss_quarantines(super::utils::now_ms()).await {
                    Ok(latest) => {
                        // Replace the whole map so corrected PnL can lift an
                        // obsolete deadline independently of ordinary pauses.
                        tx.send_replace(Arc::new(latest));
                        refresh = false;
                    }
                    Err(e) => tracing::warn!("[accounting] Cannot refresh loss quarantine: {}", e),
                }
            }
        }
    });
    rx
}
async fn reconcile(
    j: &Journal,
    http: &Client,
    keys: &ExchangeKeys,
    t: &ManagedTrade,
    end: i64,
) -> anyhow::Result<()> {
    let orders = j.orders(t.id).await?;
    for o in &orders {
        if o.observation.fee.is_none() && o.observation.filled_quantity > 0.0 {
            let c =
                get_connector(&o.exchange).ok_or_else(|| anyhow::anyhow!("Missing connector"))?;
            let observed = c
                .reconcile_managed(http, keys, &o.request, o.observation.order_id.as_deref())
                .await
                .map_err(anyhow::Error::msg)?;
            j.observe(o, observed).await?;
        }
    }
    let queries = project_for_settlement(j, t, end).await?;
    let mut events = Vec::new();
    for FundingQuery {
        leg,
        exchange,
        window,
    } in queries
    {
        let c = get_connector(&exchange).ok_or_else(|| anyhow::anyhow!("Missing connector"))?;
        let ledger = c
            .funding_events(http, keys, &t.plan.signal.pair, window.from, window.to)
            .await
            .map_err(anyhow::Error::msg)?;
        window.require_evidence(leg, &exchange, &ledger)?;
        events.extend(ledger.into_iter().map(|event| (exchange.clone(), event)));
    }
    j.settle(t.id, events).await
}

async fn project_for_settlement(
    j: &Journal,
    t: &ManagedTrade,
    end: i64,
) -> anyhow::Result<Vec<FundingQuery>> {
    let orders = j.orders(t.id).await?;
    let signal = &t.plan.signal;
    anyhow::ensure!(
        orders.iter().all(|o| {
            o.request.pair == signal.pair
                && ((o.leg == "A" && o.exchange == signal.exchange_a)
                    || (o.leg == "B" && o.exchange == signal.exchange_b))
        }),
        "Order attribution does not match the execution plan"
    );
    if orders.iter().any(|o| {
        !o.observation.state.terminal()
            || (o.observation.filled_quantity > 0.0 && o.observation.fee.is_none())
    }) {
        anyhow::bail!("Order fees incomplete");
    }
    if aggregate(&orders, "A").remaining() > 1e-9 || aggregate(&orders, "B").remaining() > 1e-9 {
        anyhow::bail!("Trade still has owned exposure");
    }
    anyhow::ensure!(
        orders
            .iter()
            .any(|o| !o.request.reduce_only && o.observation.filled_quantity > 0.0),
        "Closed trade has no owned entry fills"
    );
    // Persist the confirmed commissions even if a venue is unavailable or
    // has yet to publish its funding ledger. Net PnL stays pending until settle.
    j.project(t, &orders, true).await?;
    let timing = if t.plan.signal.funding_capture || t.plan.funding_settlements_ms.is_some() {
        Some(j.funding_bounds(t.id, end).await?)
    } else {
        None
    };
    let mut queries = Vec::new();
    for (index, (leg, ex)) in [
        ("A", &t.plan.signal.exchange_a),
        ("B", &t.plan.signal.exchange_b),
    ]
    .into_iter()
    .enumerate()
    {
        if aggregate(&orders, leg).opened == 0.0 {
            continue;
        }
        let window = match &timing {
            Some((bounds, next)) => capture_window(
                t,
                index,
                &orders,
                bounds,
                *next,
                end,
                super::utils::now_ms(),
            )?,
            None => FundingWindow {
                from: t.created_ms,
                to: end,
                expected_ms: None,
            },
        };
        queries.push(FundingQuery {
            leg,
            exchange: ex.clone(),
            window,
        });
    }
    Ok(queries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::journal::Plan;
    use shared::{TradeSignal, TradingSettings};

    fn capture_trade() -> ManagedTrade {
        ManagedTrade {
            id: 7,
            state: "CLOSED".into(),
            reason: Some("FUNDING_CAPTURE_COMPLETE".into()),
            created_ms: 1_000_000,
            plan: Plan {
                entry_fees: None,
                funding_deadline_ms: Some(2_030_000),
                funding_settlement_ms: Some(2_000_000),
                funding_settlements_ms: None,
                funding_rate_a: Some(0.002),
                funding_rate_b: Some(-0.0002),
                signal: TradeSignal {
                    profile_id: "funding".into(),
                    pair: "TESTUSDT".into(),
                    exchange_a: "binance".into(),
                    exchange_b: "kucoin".into(),
                    direction: "SHORT_A_LONG_B".into(),
                    contracts_a: 1.0,
                    contracts_b: 1.0,
                    target_qty_a: 1.0,
                    target_qty_b: 1.0,
                    limit_price_a: 1.0,
                    limit_price_b: 1.0,
                    entry_a: 1.0,
                    entry_b: 1.0,
                    actual_vol_a_usd: 6.0,
                    actual_vol_b_usd: 6.0,
                    break_even_pct: 0.2,
                    spread: 0.0,
                    structural_spread: 0.0,
                    close_cross_cost_pct: 0.0,
                    is_a_higher: true,
                    funding_capture: true,
                    expected_funding_pct: 0.176,
                    tick_a: 0.001,
                    tick_b: 0.001,
                    mult_a: 1.0,
                    mult_b: 1.0,
                },
                settings: TradingSettings::default(),
            },
        }
    }

    fn event(id: &str, time_ms: i64, cost: f64) -> FundingEvent {
        FundingEvent {
            id: id.into(),
            time_ms,
            cost,
        }
    }

    fn entry(
        leg: &str,
        exchange: &str,
        qty: f64,
        price: f64,
    ) -> super::super::journal::JournalOrder {
        use super::super::orders::{OrderObservation, OrderRequest, OrderState};
        super::super::journal::JournalOrder {
            updated_ms: 0,
            trade_id: 7,
            leg: leg.into(),
            exchange: exchange.into(),
            request: OrderRequest {
                client_id: format!("entry-{leg}"),
                pair: "TESTUSDT".into(),
                is_buy: leg == "B",
                quantity: qty,
                limit_price: price,
                reduce_only: false,
                multiplier: 1.0,
                tick_size: 0.001,
                leverage: 1.0,
            },
            observation: OrderObservation {
                order_id: Some(format!("oid-{leg}")),
                state: OrderState::Filled,
                filled_quantity: qty,
                average_price: Some(price),
                fee: Some(0.001),
            },
        }
    }

    fn fills(
        leg: &str,
        close_sent: i64,
        close_confirmed: i64,
    ) -> (Vec<JournalOrder>, HashMap<String, FillBounds>) {
        let ex = if leg == "A" { "binance" } else { "kucoin" };
        let open = entry(leg, ex, 6.0, 1.0);
        let mut close = open.clone();
        close.request.client_id = format!("close-{leg}");
        close.request.reduce_only = true;
        close.request.is_buy = !open.request.is_buy;
        let bounds = HashMap::from([
            (
                open.request.client_id.clone(),
                FillBounds {
                    submitted_ms: 1_000_000,
                    confirmed_ms: 1_001_000,
                },
            ),
            (
                close.request.client_id.clone(),
                FillBounds {
                    submitted_ms: close_sent,
                    confirmed_ms: close_confirmed,
                },
            ),
        ]);
        (vec![open, close], bounds)
    }

    #[test]
    fn legacy_early_exit_2049_precedes_both_scheduled_settlements() {
        let mut trade = capture_trade();
        let settlement = 2_000_000;
        trade.created_ms = settlement - 69_643;
        trade.plan.signal.exchange_a = "kucoin".into();
        trade.plan.signal.exchange_b = "binance".into();
        let end = settlement - 63_661;
        for (index, leg) in ["A", "B"].into_iter().enumerate() {
            let close = settlement - [64_263, 63_706][index];
            let (mut orders, mut bounds) = fills(leg, settlement - 64_563, close);
            for o in &mut orders {
                o.exchange = ["kucoin", "binance"][index].into();
            }
            let open = bounds.get_mut(&orders[0].request.client_id).unwrap();
            open.submitted_ms = trade.created_ms;
            open.confirmed_ms = settlement - [69_258, 68_564][index];
            let window =
                capture_window(&trade, index, &orders, &bounds, None, end, 2_100_000).unwrap();
            assert_eq!(window.from, trade.created_ms);
            assert_eq!(window.to, close);
            assert!(window
                .require_evidence(leg, &orders[0].exchange, &[])
                .is_ok());
        }
    }

    #[tokio::test]
    async fn early_single_leg_unwind_projects_fees_before_checking_the_ledger() {
        use crate::engine::{orders::OrderObservation, startup::init_trades_db, utils::now_ms};
        let db = tokio_rusqlite::Connection::open_in_memory().await.unwrap();
        init_trades_db(&db).await.unwrap();
        let journal = Journal { db };
        journal.init().await.unwrap();
        let mut plan = capture_trade().plan;
        let settlement = now_ms() + 240_000;
        plan.funding_settlement_ms = Some(settlement);
        plan.funding_deadline_ms = Some(settlement + 30_000);
        let id = journal.reserve(plan).await.unwrap().unwrap();
        let trade = journal.active().await.unwrap().remove(0);
        let (mut orders, _) = fills("A", 0, 0);
        orders[1].observation.order_id = Some("exit-A".into());
        orders[1].observation.fee = None;
        let mut rejected = entry("B", "kucoin", 6.0, 1.0);
        rejected.observation = OrderObservation::rejected();
        orders.push(rejected);
        for order in &mut orders {
            order.trade_id = id;
            let mut initial = order.clone();
            initial.observation = OrderObservation::pending(None);
            journal.prepare(&initial).await.unwrap();
            journal
                .observe(order, order.observation.clone())
                .await
                .unwrap();
        }
        journal.project(&trade, &orders, true).await.unwrap();
        let end = now_ms();
        assert!(project_for_settlement(&journal, &trade, end).await.is_err());
        assert_eq!(
            journal.accounting_blocks().await.unwrap()[0]["accounting_status"],
            "FEES_PENDING"
        );
        orders[1].observation.fee = Some(0.002);
        journal
            .observe(&orders[1], orders[1].observation.clone())
            .await
            .unwrap();
        let queries = project_for_settlement(&journal, &trade, end).await.unwrap();
        assert_eq!(
            journal.accounting_blocks().await.unwrap()[0]["accounting_status"],
            "FUNDING_PENDING"
        );
        let pending: (f64, Option<f64>) = journal
            .db
            .call(move |c| {
                c.query_row(
                    "SELECT commission_cost,pnl FROM trades WHERE id=?",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(Into::into)
            })
            .await
            .unwrap();
        assert_eq!(pending, (0.003, None));
        assert_eq!(queries.len(), 1);
        let query = &queries[0];
        assert_eq!(query.exchange, "binance");
        query
            .window
            .require_evidence(query.leg, &query.exchange, &[])
            .unwrap();
        journal.settle(id, Vec::new()).await.unwrap();
        assert!(journal.accounting_blocks().await.unwrap().is_empty());
        let net: f64 = journal
            .db
            .call(move |c| {
                c.query_row("SELECT pnl FROM trades WHERE id=?", [id], |r| r.get(0))
                    .map_err(Into::into)
            })
            .await
            .unwrap();
        assert_eq!(net, -0.003);
    }

    #[test]
    fn missing_legacy_receipt_inside_schedule_uncertainty_remains_pending() {
        let trade = capture_trade();
        let end = 2_000_000 - CAPTURE_MAX_SETTLEMENT_SKEW_MS;
        let (orders, bounds) = fills("A", end - 100, end);
        let window = capture_window(&trade, 0, &orders, &bounds, None, end, 2_100_000).unwrap();
        assert!(window.require_evidence("A", "binance", &[]).is_err());
    }

    #[test]
    fn legacy_2048_requires_both_receipts_and_can_find_a_delayed_posting() {
        let mut trade = capture_trade();
        trade.created_ms = 2_000_000 - 194_267;
        let end = 2_006_543;
        for (index, leg) in ["A", "B"].into_iter().enumerate() {
            let close = 2_000_000 + [6_535, 836][index];
            let (orders, mut bounds) = fills(leg, 2_000_543, close);
            let open = bounds.get_mut(&orders[0].request.client_id).unwrap();
            open.submitted_ms = trade.created_ms;
            open.confirmed_ms = 2_000_000 - [193_383, 193_949][index];
            let exchange = &orders[0].exchange;
            let window =
                capture_window(&trade, index, &orders, &bounds, None, end, 2_100_000).unwrap();
            assert_eq!(window.to, 2_090_000);
            assert!(window.require_evidence(leg, exchange, &[]).is_err());
            assert!(window
                .require_evidence(leg, exchange, &[event("old", 1_850_000, 1.0)])
                .is_err());
            assert!(window
                .require_evidence(leg, exchange, &[event("payment", 2_020_000, -0.02)])
                .is_ok());
            let next = capture_window(
                &trade,
                index,
                &orders,
                &bounds,
                Some(2_012_000),
                end,
                2_100_000,
            )
            .unwrap();
            assert_eq!(next.to, 2_011_999);
            assert!(next
                .require_evidence(leg, exchange, &[event("other", 2_020_000, -0.02)])
                .is_err());
        }
    }

    #[test]
    fn estimated_zero_is_not_a_confirmed_zero_and_late_fills_need_review() {
        let mut trade = capture_trade();
        trade.plan.funding_rate_a = Some(0.0);
        let (orders, bounds) = fills("A", 2_001_000, 2_002_000);
        let window =
            capture_window(&trade, 0, &orders, &bounds, None, 2_003_000, 2_010_000).unwrap();
        assert_eq!(window.to, 2_010_000);
        assert!(window.require_evidence("A", "binance", &[]).is_err());
        assert!(window
            .require_evidence("A", "binance", &[event("no charge", 2_000_000, 0.0)])
            .is_ok());
        assert!(capture_window(&trade, 0, &orders, &bounds, None, 2_001_500, 2_010_000).is_err());
        assert!(capture_window(
            &trade,
            0,
            &orders,
            &bounds,
            Some(2_001_900),
            2_003_000,
            2_010_000
        )
        .is_err());
    }

    #[test]
    fn delayed_acknowledgement_is_not_evidence_of_holding_across_funding() {
        let trade = capture_trade();
        let end = 2_006_543;
        let (orders, bounds) = fills("B", 1_930_000, end);
        let window = capture_window(&trade, 1, &orders, &bounds, None, end, 2_100_000).unwrap();
        assert_eq!(window.to, end);
        assert!(window.require_evidence("B", "kucoin", &[]).is_err());
    }

    #[test]
    fn late_ema_close_checks_only_crossed_venues_and_waits_for_each_posting() {
        let mut trade = capture_trade();
        trade.plan.signal.funding_capture = false;
        trade.plan.funding_settlement_ms = None;
        trade.plan.funding_deadline_ms = Some(2_000_000 - EXIT_BUFFER_MS);
        let end = 2_002_000;
        for times in [[2_000_000, 2_000_000], [2_000_000, 5_600_000], [5_600_000, 2_000_000]] {
            trade.plan.funding_settlements_ms = Some(times);
            for (index, leg) in ["A", "B"].into_iter().enumerate() {
                let (orders, bounds) = fills(leg, end - 100, end);
                let ex = &orders[0].exchange;
                let window = capture_window(&trade, index, &orders, &bounds, None, end, 2_120_000).unwrap();
                let crossed = times[index] <= end;
                assert_eq!(window.require_evidence(leg, ex, &[]).is_err(), crossed);
                assert_eq!(window.to, if crossed { 2_090_000 } else { end });
                assert_eq!(
                    window.require_evidence(leg, ex, &[event("late", 2_010_000, 0.1)]).is_ok(),
                    crossed
                );
            }
        }
        let (orders, bounds) = fills("A", end - 100, end);
        trade.plan.funding_deadline_ms = Some(2_000_000);
        assert!(capture_window(&trade, 0, &orders, &bounds, None, end, 2_120_000).is_err());
    }

    #[test]
    fn closing_between_different_settlements_requires_only_the_earlier_venue() {
        let mut trade = capture_trade();
        trade.plan.funding_settlements_ms = Some([1_950_000, 2_000_000]);
        let end = 1_975_000;
        for (index, leg) in ["A", "B"].into_iter().enumerate() {
            let (orders, bounds) = fills(leg, end - 100, end);
            let window =
                capture_window(&trade, index, &orders, &bounds, None, end, 2_100_000).unwrap();
            assert_eq!(
                window
                    .require_evidence(leg, &orders[0].exchange, &[])
                    .is_err(),
                index == 0
            );
        }
    }

    #[test]
    fn first_partial_close_does_not_remove_funding_on_the_remaining_quantity() {
        let mut trade = capture_trade();
        trade.plan.funding_settlements_ms = Some([2_000_000, 2_000_000]);
        let (mut orders, mut bounds) = fills("A", 1_960_000, 1_962_000);
        orders[1].observation.filled_quantity = 5.0;
        orders[1].observation.state = super::super::orders::OrderState::Cancelled;
        let mut last = orders[1].clone();
        last.request.client_id = "remainder".into();
        last.observation.filled_quantity = 1.0;
        bounds.insert(
            last.request.client_id.clone(),
            FillBounds {
                submitted_ms: 2_001_000,
                confirmed_ms: 2_002_000,
            },
        );
        orders.push(last);
        let window =
            capture_window(&trade, 0, &orders, &bounds, None, 2_002_000, 2_100_000).unwrap();
        assert_eq!(window.to, 2_090_000);
        assert!(window.require_evidence("A", "binance", &[]).is_err());
    }
}
