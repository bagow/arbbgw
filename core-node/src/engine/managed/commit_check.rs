//! Final, local check on the SQLite worker before ENTRY becomes durable.
//! No I/O, order updates, awaiting or changes to the previously fitted prices.
use super::{
    check_entry_tickers, entry_budget, entry_prepared, entry_spread_is_widening,
    order_ws_ready, EntrySizeRules, EntryTickerError,
};
use crate::engine::{book, funding_guard, scanner, scanner_common, utils};
use crate::state::{EngineContext, PriceMap};
use shared::{TradeSignal, TradingSettings};
use std::time::{Duration, Instant};

pub(super) struct Prepared {
    pub margin_multiplier: f64,
    pub scan_started: Instant,
    pub size_rules: EntrySizeRules,
    pub fees: (f64, f64),
    pub spread: f64,
    pub deadline: Option<i64>,
    pub settlements: Option<[i64; 2]>,
    pub capture_rates: Option<(f64, f64)>,
}

pub(super) fn validate(
    ctx: &EngineContext,
    prices: &PriceMap,
    s: &TradeSignal,
    profile: &TradingSettings,
    Prepared {
        margin_multiplier,
        scan_started,
        size_rules,
        fees,
        spread,
        deadline,
        settlements,
        capture_rates,
    }: Prepared,
) -> Result<(i64, String, f64), &'static str> {
    let now = utils::now_ms();
    if ctx.entries_halted() || !entry_prepared(ctx, s, profile) {
        return Err("rejected_commit_preflight");
    }
    for (exchange, fee) in [(&s.exchange_a, fees.0), (&s.exchange_b, fees.1)] {
        let key = utils::exchange_pair_key(exchange, &s.pair);
        if !order_ws_ready(exchange)
            || (exchange == "binance"
                && crate::engine::exchanges::binance::check_before_binance_rest().is_err())
            || ctx.fee_rates.get(&key).map(|value| *value) != Some(fee)
            || (exchange == "kucoin" && !crate::collector::kucoin::pro_depth_is_fresh(&ctx.l2_books, &s.pair, now))
        {
            return Err("rejected_commit_preflight");
        }
    }
    check_commit_tickers(prices, s, profile, now)?;

    let (a, b) = funding_guard::cached_info(ctx, &s.exchange_a, &s.pair)
        .zip(funding_guard::cached_info(ctx, &s.exchange_b, &s.pair))
        .ok_or("rejected_commit_funding")?;
    let holding = profile.max_holding_time_ms;
    let valid = if s.funding_capture {
        capture_rates == Some((a.rate, b.rate))
            && funding_guard::capture_window(a.next_ts, b.next_ts, now, holding)
                .is_some_and(|(_, exit)| Some(exit) == deadline)
    } else {
        capture_rates.is_none()
            && deadline.is_some()
            && funding_guard::deadline(a.next_ts, b.next_ts, now, holding) == deadline
    };
    if !valid || settlements != Some([a.next_ts, b.next_ts]) {
        return Err("rejected_commit_funding");
    }
    let checked = check_books(ctx, s, profile, size_rules, fees, spread, capture_rates, utils::now_ms())?;
    let detail = serde_json::to_string(&checked).map_err(|_| "rejected_commit_evidence")?;
    // Both account snapshots and the open-order checks may have changed
    // during the two SQLite waits or while pricing the last pair of books.
    check_account(ctx, s, checked.required_margin(s, profile.leverage as f64, margin_multiplier))?;
    if ctx.entries_halted() || !entry_prepared(ctx, s, profile) {
        return Err("rejected_commit_preflight");
    }
    // Fresh quotes cannot restore continuity across a stalled reservation.
    // All candidates in this batch share the scan's original timestamp.
    // A book near expiry can age out during pricing or serialization,
    // even while the scan itself remains inside the dispatch deadline.
    checked.check_book_age(utils::now_ms())?;
    check_confirmation_age(scan_started, Instant::now())?;
    Ok((checked.quote_ms, detail, checked.exposure(s)))
}

fn check_account(
    ctx: &EngineContext,
    s: &TradeSignal,
    required: [f64; 2],
) -> Result<(), &'static str> {
    if !crate::engine::risk_manager::verify_trade_health(&s.exchange_a, &s.exchange_b, ctx) {
        return Err("rejected_commit_account");
    }
    for (exchange, minimum) in [(&s.exchange_a, required[0]), (&s.exchange_b, required[1])] {
        if !super::cached_pair_is_flat(ctx, exchange, &s.pair) {
            return Err("rejected_commit_position");
        }
        if !minimum.is_finite() || minimum <= 0.0
            || !ctx.margin_balances.get(exchange)
                .is_some_and(|available| available.is_finite() && *available >= minimum)
        {
            return Err("rejected_commit_margin");
        }
    }
    Ok(())
}

fn check_commit_tickers(
    prices: &PriceMap,
    signal: &TradeSignal,
    profile: &TradingSettings,
    now: i64,
) -> Result<(), &'static str> {
    check_entry_tickers(prices, signal, profile, now).map_err(|reason| match reason {
        EntryTickerError::Stale => "rejected_commit_preflight",
        EntryTickerError::Volume => "rejected_commit_volume",
        EntryTickerError::ExpiredVolume => "rejected_commit_volume_age",
    })
}

fn check_confirmation_age(scan_started: Instant, now: Instant) -> Result<(), &'static str> {
    let limit = Duration::from_millis(scanner::MAX_CONFIRMATION_GAP_MS as u64);
    match now.checked_duration_since(scan_started) {
        Some(age) if age <= limit => Ok(()),
        _ => Err("rejected_commit_confirmation_expired"),
    }
}

// The persisted signal describes discovery. Record the final two valuations
// separately, using only the exact books which passed the transaction check.
#[derive(Debug, PartialEq, serde::Serialize)]
struct EntryCheck {
    quote_ms: i64,
    updated_ms: [i64; 2],
    received_ms: [i64; 2],
    fee_rates: [f64; 2],
    exit_depth: [Option<book::ExitDepth>; 2],
    structural_reserve_pct: f64,
    vwap: Valuation,
    ioc: Valuation,
}

impl EntryCheck {
    fn check_book_age(&self, finished_ms: i64) -> Result<(), &'static str> {
        // Use the two snapshots actually priced. A newer book in the
        // cache cannot extend the validity of the earlier valuation.
        let oldest = self.updated_ms[0].min(self.updated_ms[1])
            .min(self.received_ms[0]).min(self.received_ms[1]);
        if !scanner::observation_is_current(self.quote_ms, finished_ms, oldest) {
            return Err("rejected_commit_books_expired");
        }
        Ok(())
    }

    // A sell limit is a floor. A better short VWAP can increase the
    // notional even when the spread has narrowed since preparation.
    fn notionals(&self, s: &TradeSignal) -> [f64; 2] {
        let leg = |i: usize, qty: f64| self.vwap.prices[i].max(self.ioc.prices[i]) * qty;
        [leg(0, s.target_qty_a), leg(1, s.target_qty_b)]
    }

    fn exposure(&self, s: &TradeSignal) -> f64 {
        let [a, b] = self.notionals(s);
        a.max(b)
    }

    fn required_margin(&self, s: &TradeSignal, leverage: f64, multiplier: f64) -> [f64; 2] {
        let [a, b] = self.notionals(s);
        [a.max(s.actual_vol_a_usd), b.max(s.actual_vol_b_usd)]
            .map(|usd| super::entry_margin(usd, leverage, multiplier))
    }
}

#[derive(Debug, PartialEq, serde::Serialize)]
struct Valuation {
    prices: [f64; 2],
    spread_pct: f64,
    budget_pct: f64,
    // Immediate unwind on venue A's notional, before any funding payment.
    net_pct: Option<f64>,
    worst_pct: Option<f64>,
    // Before entry require the same stop margin against both notionals.
    worst_stop_pct: Option<f64>,
    credit_pct: Option<f64>,
}

fn check_books(
    ctx: &EngineContext,
    s: &TradeSignal,
    profile: &TradingSettings,
    size_rules: EntrySizeRules,
    (fa, fb): (f64, f64),
    prepared_spread: f64,
    capture_rates: Option<(f64, f64)>,
    now: i64,
) -> Result<EntryCheck, &'static str> {
    let reserve =
        scanner_common::required_depth_usd(profile.trade_volume, profile.min_depth_percent);
    let scanner::PricedPair {
        prices: (books, sell_ms, buy_ms, _), received_ms, exit_depth,
    } = scanner::priced_pair_from(
        |key| ctx.l2_books.get(key),
        [
            &utils::exchange_pair_key(&s.exchange_a, &s.pair),
            &utils::exchange_pair_key(&s.exchange_b, &s.pair),
        ],
        s.is_a_higher,
        s.target_qty_a,
        now,
        reserve,
        book::exit_depth,
    )
    .ok_or("rejected_commit_depth")?;
    // A compatible average can hide an unreachable final level on one side.
    for (quote, buy, limit, tick) in [
        (books.entry_a, !s.is_a_higher, s.limit_price_a, s.tick_a),
        (books.entry_b, s.is_a_higher, s.limit_price_b, s.tick_b),
    ] {
        let eps = (4.0 * f64::EPSILON * quote.worst_price).min(tick * 1e-6);
        if !limit.is_finite()
            || (buy && quote.worst_price > limit + eps)
            || (!buy && quote.worst_price < limit - eps)
        {
            return Err("rejected_commit_ioc");
        }
    }
    // A better fill can move either leg outside its allowed notional.
    // An updated venue filter can also invalidate an unchanged limit.
    let vwap = [books.entry_a.vwap, books.entry_b.vwap];
    let limits = [s.limit_price_a, s.limit_price_b];
    if !size_rules.permits(ctx, s, profile, now, &[vwap, limits]) {
        return Err("rejected_commit_specification");
    }
    let gross = books.spread_at(vwap[0], vwap[1]);
    if !s.funding_capture && entry_spread_is_widening(s.spread.min(prepared_spread), gross) {
        return Err("rejected_commit_widening");
    }
    // A move on the opposite sides can consume the stop buffer, EMA
    // budget or funding credit even if neither entry price has changed.
    let structural_reserve_pct = books.reserve_for(s).ok_or("rejected_commit_budget")?;
    let value = |[pa, pb]: [f64; 2], movement| -> Result<Valuation, &'static str> {
        let spread = books.spread_at(pa, pb);
        let funding = if s.funding_capture {
            Some(capture_rates.and_then(|rates| {
                scanner_common::FundingTerms::at(s.is_a_higher, rates, pa, pb)
            }).ok_or("rejected_commit_budget")?)
        } else {
            None
        };
        let liquidation = books.liquidation_at(pa, pb, fa, fb);
        let budget_pct = entry_budget(
            profile,
            spread,
            structural_reserve_pct,
            scanner_common::directional_ioc_break_even_pct(fa, fb, s.is_a_higher, spread),
            funding,
            liquidation,
            movement,
        )
        .map_err(|_| "rejected_commit_budget")?;
        Ok(Valuation {
            prices: [pa, pb],
            spread_pct: spread,
            budget_pct,
            net_pct: liquidation.map(|v| v.average),
            worst_pct: liquidation.map(|v| v.worst),
            worst_stop_pct: liquidation.map(|v| v.worst_stop_pct),
            credit_pct: funding.map(|v| v.credit_pct),
        })
    };
    Ok(EntryCheck {
        quote_ms: now,
        updated_ms: if s.is_a_higher { [sell_ms, buy_ms] } else { [buy_ms, sell_ms] },
        received_ms,
        fee_rates: [fa, fb],
        exit_depth,
        structural_reserve_pct,
        vwap: value(vwap, profile.slippage_percent)?,
        ioc: value(limits, 0.0)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::specification::Specification;
    use crate::state::{L2Snapshot, TickerData};

    const SIZE_RULES: EntrySizeRules = EntrySizeRules {
        tolerance_pct: 15.0,
        min_notional: 5.05,
    };

    fn fixture(short_a: bool) -> (EngineContext, TradeSignal, TradingSettings) {
        let ctx = EngineContext::default();
        let book = |bid, ask| L2Snapshot {
            kucoin_pro: false,
            kucoin_pro_sequence: 0,
            bids: vec![(bid, 10.0)],
            asks: vec![(ask, 10.0)],
            updated_ms: 10_000,
            received_ms: 10_000,
            ..Default::default()
        };
        ctx.l2_books.insert("high:TEST".into(), book(101.3, 101.31));
        ctx.l2_books.insert("low:TEST".into(), book(99.99, 100.0));
        for key in ["high:TEST", "low:TEST"] {
            ctx.specifications.insert(
                key.into(),
                Specification {
                    fetched_ms: 10_000,
                    quantity_step: 1.0,
                    price_tick: 0.01,
                    min_quantity: 1.0,
                    max_quantity: 100.0,
                    min_notional: 5.0,
                },
            );
        }
        let profile = TradingSettings {
            trade_volume: 100.0,
            min_depth_percent: 500.0,
            hard_stop_percent: 0.4,
            slippage_percent: 0.05,
            min_entry_spread: 1.0,
            max_entry_spread: 5.0,
            min_structural_deviation: 0.35,
            ..Default::default()
        };
        let (a, b, pa, pb, la, lb) = if short_a {
            ("high", "low", 101.3, 100.0, 101.26, 100.04)
        } else {
            ("low", "high", 100.0, 101.3, 100.04, 101.26)
        };
        let signal = TradeSignal {
            profile_id: profile.id.clone(),
            pair: "TEST".into(),
            exchange_a: a.into(),
            exchange_b: b.into(),
            direction: "high>low".into(),
            is_a_higher: short_a,
            contracts_a: 1.0,
            contracts_b: 1.0,
            target_qty_a: 1.0,
            target_qty_b: 1.0,
            limit_price_a: la,
            limit_price_b: lb,
            entry_a: pa,
            entry_b: pb,
            actual_vol_a_usd: pa,
            actual_vol_b_usd: pb,
            break_even_pct: 0.30,
            spread: 1.3,
            structural_spread: 0.25,
            close_cross_cost_pct: scanner_common::close_cross_cost_pct(
                (101.3, 101.31), (99.99, 100.0),
            ),
            funding_capture: false,
            expected_funding_pct: 0.0,
            tick_a: 0.01,
            tick_b: 0.01,
            mult_a: 1.0,
            mult_b: 1.0,
        };
        (ctx, signal, profile)
    }

    #[test]
    fn reservation_rechecks_both_accounts_after_pricing() {
        use crate::engine::exchanges::traits::PositionInfo;
        for short_a in [true, false] {
            let (ctx, s, _) = fixture(short_a);
            let now = utils::now_ms();
            let check = || check_account(&ctx, &s, [2.0, 3.0]);
            for (ex, margin) in [(&s.exchange_a, 2.0), (&s.exchange_b, 3.0)] {
                ctx.balances_updated_ms.insert(ex.clone(), now);
                ctx.positions_updated_ms.insert(ex.clone(), now);
                ctx.margin_balances.insert(ex.clone(), margin);
                ctx.positions.insert(ex.clone(), vec![]);
            }
            assert_eq!(check(), Ok(()));
            for (ex, margin) in [(&s.exchange_a, 2.0), (&s.exchange_b, 3.0)] {
                ctx.balances_updated_ms.remove(ex);
                assert_eq!(check(), Err("rejected_commit_account"));
                ctx.balances_updated_ms.insert(ex.clone(), now);
                for bad in [margin - 0.001, f64::NAN, f64::INFINITY] {
                    ctx.margin_balances.insert(ex.clone(), bad);
                    assert_eq!(check(), Err("rejected_commit_margin"));
                }
                ctx.margin_balances.insert(ex.clone(), margin);
                let position = PositionInfo {
                    symbol: s.pair.clone(),
                    size: 1.0,
                    entry_price: 100.0,
                    unrealized_pnl: 0.0,
                    realized_pnl: 0.0,
                    accumulated_fee: 0.0,
                    accumulated_funding: 0.0,
                };
                let monitor = |requested_ms, received_ms, positions| {
                    ctx.managed_positions.insert(ex.clone(), crate::state::PositionSnapshot {
                        requested_ms, received_ms, positions,
                    });
                };
                monitor(now - 20, now - 1, vec![position.clone()]);
                assert_eq!(check(), Ok(()));
                monitor(now - 20, now, vec![position.clone()]);
                assert_eq!(check(), Err("rejected_commit_position"));
                monitor(now, now, vec![position.clone()]);
                assert_eq!(check(), Err("rejected_commit_position"));
                ctx.positions.insert(ex.clone(), vec![position]);
                monitor(now, now, vec![]);
                assert_eq!(check(), Err("rejected_commit_position"));
                ctx.positions.remove(ex);
                assert_eq!(check(), Err("rejected_commit_position"));
                ctx.positions.insert(ex.clone(), vec![]);
                assert_eq!(check(), Ok(()));
            }
        }
    }

    fn tickers(signal: &TradeSignal) -> PriceMap {
        let prices = PriceMap::default();
        for exchange in [&signal.exchange_a, &signal.exchange_b] {
            prices.entry(exchange.clone()).or_default().insert(
                signal.pair.clone(),
                TickerData {
                    bid: 99.99,
                    ask: 100.0,
                    price: 99.995,
                    vol: 500_000.0,
                    volume_updated_ms: 9_980,
                    last_updated: 10,
                    ..Default::default()
                },
            );
        }
        prices
    }

    #[test]
    fn turnover_can_expire_between_entry_and_commit_even_with_fresh_quotes() {
        let (_, mut signal, mut profile) = fixture(true);
        profile.min_volume_millions = 0.5;
        signal.exchange_a = "binance".into();
        signal.exchange_b = "kucoin".into();
        let now = 1_000_000;
        for (exchange, ttl) in [("binance", 630_000), ("kucoin", 150_000)] {
            let prices = tickers(&signal);
            for mut row in prices.iter_mut() {
                let quote = row.get_mut(&signal.pair).unwrap();
                quote.last_updated = 1_000;
                quote.volume_updated_ms = now;
            }
            let set_time = |stamp| {
                prices.get_mut(exchange).unwrap().get_mut(&signal.pair).unwrap().volume_updated_ms = stamp;
            };
            set_time(now - ttl);
            assert_eq!(check_entry_tickers(&prices, &signal, &profile, now), Ok(()));
            assert_eq!(
                check_commit_tickers(&prices, &signal, &profile, now + 1),
                Err("rejected_commit_volume_age"),
            );
            for bad in [0, now + 1] {
                set_time(bad);
                assert_eq!(
                    check_entry_tickers(&prices, &signal, &profile, now),
                    Err(EntryTickerError::ExpiredVolume),
                );
            }
        }
    }

    #[test]
    fn commit_rechecks_turnover_on_both_legs_even_with_fresh_prices() {
        let (ctx, signal, mut profile) = fixture(true);
        profile.min_volume_millions = 0.5;
        for exchange in [&signal.exchange_a, &signal.exchange_b] {
            let prices = tickers(&signal);
            assert_eq!(check_entry_tickers(&prices, &signal, &profile, 10_000), Ok(()));
            assert_eq!(check_commit_tickers(&prices, &signal, &profile, 10_100), Ok(()));
            prices.get_mut(exchange).unwrap().get_mut(&signal.pair).unwrap().vol = 499_999.0;
            assert_eq!(evaluate(&ctx, &signal, &profile), Ok(()));
            assert_eq!(
                check_commit_tickers(&prices, &signal, &profile, 10_100),
                Err("rejected_commit_volume"),
            );
        }
    }

    #[test]
    fn entry_requires_positive_finite_turnover_and_preserves_price_age_limit() {
        let (_, signal, mut profile) = fixture(false);
        let prices = tickers(&signal);
        profile.min_volume_millions = 0.0;
        assert_eq!(check_commit_tickers(&prices, &signal, &profile, 11_999), Ok(()));
        assert_eq!(
            check_commit_tickers(&prices, &signal, &profile, 12_000),
            Err("rejected_commit_preflight"),
        );
        for volume in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            prices.get_mut(&signal.exchange_b).unwrap().get_mut(&signal.pair).unwrap().vol = volume;
            assert_eq!(
                check_entry_tickers(&prices, &signal, &profile, 10_100),
                Err(EntryTickerError::Volume),
            );
        }
    }

    fn evaluate(
        ctx: &EngineContext,
        signal: &TradeSignal,
        profile: &TradingSettings,
    ) -> Result<(), &'static str> {
        check_books(
            ctx,
            signal,
            profile,
            SIZE_RULES,
            (0.0005, 0.0006),
            signal.spread,
            signal.funding_capture.then_some((0.005, 0.0)),
            10_100,
        ).map(|_| ())
    }

    #[test]
    fn commit_expires_the_exact_exchange_and_receipt_clocks_after_pricing() {
        for short_a in [true, false] {
            for by_receipt in [true, false] {
                let (ctx, s, profile) = fixture(short_a);
                let high = usize::from(!short_a);
                // Both books qualify at 10_100. A 1 ms stall reaches
                // the inclusive age limit, a 2 ms stall exceeds it.
                if by_receipt {
                    ctx.l2_books.get_mut("high:TEST").unwrap().received_ms = 9_351;
                    ctx.l2_books.get_mut("low:TEST").unwrap().received_ms = 9_700;
                } else {
                    ctx.l2_books.get_mut("high:TEST").unwrap().transaction_ms = 9_351;
                }
                let check = check_books(
                    &ctx, &s, &profile, SIZE_RULES, (0.0005, 0.0006), s.spread, None, 10_100,
                ).unwrap();
                let data = serde_json::to_value(&check).unwrap();
                assert_eq!(data["received_ms"][high], if by_receipt { 9_351 } else { 10_000 });
                assert_eq!(data["received_ms"][1 - high], if by_receipt { 9_700 } else { 10_000 });
                assert_eq!(data["updated_ms"][high], if by_receipt { 10_000 } else { 9_351 });
                assert_eq!(check.check_book_age(10_101), Ok(()));
                let mut replacement = ctx.l2_books.get_mut("high:TEST").unwrap();
                replacement.received_ms = 10_102;
                replacement.transaction_ms = 10_102;
                drop(replacement);
                assert_eq!(check.check_book_age(10_102), Err("rejected_commit_books_expired"));
                assert_eq!(check.check_book_age(10_099), Err("rejected_commit_books_expired"));
            }
        }
    }

    #[test]
    fn exit_depth_uses_the_commit_books_in_venue_order_and_never_gates_entry() {
        for short_a in [true, false] {
            let (ctx, s, profile) = fixture(short_a);
            let inspect = || check_books(
                &ctx, &s, &profile, SIZE_RULES, (0.0005, 0.0006), s.spread, None, 10_100,
            ).unwrap();
            let initial = inspect();
            ctx.l2_books.get_mut("high:TEST").unwrap().asks =
                vec![(101.31, 2.0), (101.40, 0.5), (102.0, 0.5)];
            ctx.l2_books.get_mut("low:TEST").unwrap().bids = vec![(99.99, 3.0)];
            let current = inspect();
            assert_eq!(current.vwap, initial.vwap);
            assert_eq!(current.ioc, initial.ioc);
            let data = serde_json::to_value(&current).unwrap();
            let high = usize::from(!short_a);
            assert_eq!(data["exit_depth"][high], serde_json::json!({
                "best_price": 101.31, "best_qty": 2.0,
                "worst_price": 101.31, "after_best_price": 102.0,
            }));
            assert_eq!(data["exit_depth"][1 - high], serde_json::json!({
                "best_price": 99.99, "best_qty": 3.0,
                "worst_price": 99.99, "after_best_price": null,
            }));
        }
    }

    #[test]
    fn entry_stop_checks_both_notionals_at_vwap_and_limits_in_either_order() {
        for short_a in [true, false] {
            let (ctx, mut s, profile) = fixture(short_a);
            let fees = if short_a { (0.0005, 0.0006) } else { (0.0006, 0.0005) };
            let inspect = |signal: &TradeSignal| check_books(
                &ctx, signal, &profile, SIZE_RULES, fees, signal.spread, None, 10_100,
            );
            let initial = inspect(&s).unwrap();
            let stop = initial.vwap.worst_stop_pct.unwrap();
            assert!((stop + 0.241299).abs() < 1e-10);
            assert_eq!(initial.vwap.net_pct, initial.vwap.worst_pct);
            assert_eq!(initial.vwap.worst_pct.unwrap() > stop, short_a);
            assert!((initial.ioc.worst_stop_pct.unwrap() + 0.321174530188).abs() < 1e-9);

            // Both books retain depth and enough edge. Even at exact
            // opening prices only one venue order would pass the old stop.
            ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 101.34;
            ctx.l2_books.get_mut("low:TEST").unwrap().bids[0].0 = 99.96;
            let [a, b] = scanner_common::entry_liquidation_by_leg(
                true, 101.30, 100.0, 101.34, 99.96, 1.0, 0.0005, 0.0006,
            ).unwrap();
            assert!(a > -0.30 && b < -0.30);
            s.limit_price_a = s.entry_a;
            s.limit_price_b = s.entry_b;
            assert_eq!(inspect(&s), Err("rejected_commit_budget"));

            // With a finer tick, both pass at VWAP while the adverse
            // 0.05% IOC prices can still cross the smaller notional's stop.
            for key in ["high:TEST", "low:TEST"] {
                ctx.specifications.get_mut(key).unwrap().price_tick = 0.0001;
            }
            s.tick_a = 0.0001;
            s.tick_b = 0.0001;
            ctx.l2_books.get_mut("low:TEST").unwrap().bids[0].0 = 99.9614;
            let safe = inspect(&s).unwrap();
            assert!((safe.vwap.worst_stop_pct.unwrap() + 0.29989684).abs() < 1e-9);
            (s.limit_price_a, s.limit_price_b) =
                if short_a { (101.2494, 100.05) } else { (100.05, 101.2494) };
            let [a, b] = scanner_common::entry_liquidation_by_leg(
                true, 101.2494, 100.05, 101.34, 99.9614, 1.0, 0.0005, 0.0006,
            ).unwrap();
            assert!(a > -0.40 && b < -0.40);
            assert_eq!(inspect(&s), Err("rejected_commit_budget"));
        }
    }

    #[test]
    fn commit_charges_only_extra_width_even_if_neither_entry_price_moves() {
        for short_a in [true, false] {
            let (ctx, mut s, profile) = fixture(short_a);
            // Meet the stop and the EMA budget at exactly the opening prices.
            s.limit_price_a = s.entry_a;
            s.limit_price_b = s.entry_b;
            s.structural_spread = 0.63 + s.close_cross_cost_pct;
            let inspect = |signal: &TradeSignal| check_books(
                &ctx, signal, &profile, SIZE_RULES, (0.0005, 0.0006),
                signal.spread, None, 10_100,
            );
            let before = inspect(&s).unwrap();
            assert_eq!(before.structural_reserve_pct, s.structural_spread);
            assert!(before.ioc.budget_pct > 0.008 && before.ioc.budget_pct < 0.009);

            ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 101.33;
            ctx.l2_books.get_mut("low:TEST").unwrap().bids[0].0 = 99.97;
            assert_eq!(inspect(&s), Err("rejected_commit_budget"));
            // Leave enough room to inspect both new valuations.
            s.structural_spread -= 0.03;
            let wider = inspect(&s).unwrap();
            let cost = scanner_common::close_cross_cost_pct((101.3, 101.33), (99.97, 100.0));
            assert!((wider.structural_reserve_pct - (0.60 + cost)).abs() < 1e-12);
            assert_eq!(before.vwap.prices, wider.vwap.prices);
            assert!(wider.ioc.worst_pct.unwrap() > -0.30);
            // The updated width is now included. A narrower book cannot
            // erase the reserve already used to confirm this signal.
            s.structural_spread = wider.structural_reserve_pct;
            s.close_cross_cost_pct = cost;
            assert_eq!(inspect(&s).unwrap(), wider);
            ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 101.31;
            assert_eq!(inspect(&s).unwrap().structural_reserve_pct, s.structural_spread);
            s.close_cross_cost_pct = f64::NAN;
            assert_eq!(inspect(&s), Err("rejected_commit_budget"));
        }
    }

    #[test]
    fn old_signals_remain_readable_without_the_crossing_breakdown() {
        let (_, s, _) = fixture(true);
        let mut raw = serde_json::to_value(&s).unwrap();
        raw.as_object_mut().unwrap().remove("close_cross_cost_pct").unwrap();
        let restored: TradeSignal = serde_json::from_value(raw).unwrap();
        assert_eq!(restored.close_cross_cost_pct, 0.0);
        assert_eq!(restored.structural_spread, s.structural_spread);
    }

    #[test]
    fn entry_evidence_keeps_venue_order_and_the_actual_commit_prices() {
        for short_a in [true, false] {
            let (ctx, mut s, profile) = fixture(short_a);
            ctx.l2_books.get_mut("low:TEST").unwrap().updated_ms = 9_900;
            // Do not copy the nominal discovery price into the final evidence.
            s.entry_a = 102.0;
            let check = check_books(
                &ctx, &s, &profile, SIZE_RULES, (0.0005, 0.0006), s.spread, None, 10_100,
            ).unwrap();
            let prices = if short_a { [101.3, 100.0] } else { [100.0, 101.3] };
            let times = if short_a { [10_000, 9_900] } else { [9_900, 10_000] };
            assert_eq!(check.updated_ms, times);
            assert_eq!(check.fee_rates, [0.0005, 0.0006]);
            assert_eq!(check.vwap.prices, prices);
            assert_eq!(check.exposure(&s), 101.3);
            assert_eq!(check.ioc.prices, [s.limit_price_a, s.limit_price_b]);
            assert!(check.vwap.budget_pct > check.ioc.budget_pct && check.ioc.budget_pct > 0.0);
            assert!(check.vwap.worst_pct.unwrap() > check.ioc.worst_pct.unwrap());
            assert_eq!(check.vwap.net_pct, check.vwap.worst_pct);
            let event = serde_json::to_value(check).unwrap();
            assert_eq!(event["quote_ms"], 10_100);
            assert!(event["ioc"]["credit_pct"].is_null());
        }
    }

    #[test]
    fn missing_unwind_without_stop_has_no_estimated_pnl() {
        let (ctx, s, mut profile) = fixture(false);
        profile.hard_stop_percent = 0.0;
        ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].1 = 0.5;
        let check = check_books(
            &ctx, &s, &profile, SIZE_RULES, (0.0005, 0.0006), s.spread, None, 10_100,
        ).unwrap();
        for price in [check.vwap, check.ioc] {
            assert!(price.net_pct.is_none() && price.worst_pct.is_none());
        }
    }

    #[test]
    fn confirmation_age_has_the_scanner_boundary_without_rounding() {
        let start = Instant::now();
        let boundary = start + Duration::from_millis(250);
        assert_eq!(check_confirmation_age(start, boundary), Ok(()));
        assert_eq!(
            check_confirmation_age(start, boundary + Duration::from_nanos(1)),
            Err("rejected_commit_confirmation_expired")
        );
    }

    #[test]
    fn fresh_books_after_a_previous_candidate_do_not_restart_confirmation() {
        let start = Instant::now();
        let next_candidate = start + Duration::from_millis(180);
        assert_eq!(check_confirmation_age(start, next_candidate), Ok(()));
        let commit = next_candidate + Duration::from_millis(130);
        for short_a in [true, false] {
            let (ctx, s, profile) = fixture(short_a);
            assert_eq!(evaluate(&ctx, &s, &profile), Ok(()));
            assert_eq!(
                check_confirmation_age(start, commit),
                Err("rejected_commit_confirmation_expired")
            );
        }
    }

    #[test]
    fn improved_short_fill_must_stay_inside_the_six_dollar_profile() {
        let (ctx, mut s, mut profile) = fixture(false);
        profile.trade_volume = 6.0;
        s.target_qty_a = 40.0;
        s.target_qty_b = 40.0;
        s.mult_a = 10.0;
        s.contracts_a = 4.0;
        s.contracts_b = 40.0;
        s.tick_a = 0.00001;
        s.tick_b = 0.00001;
        s.entry_a = 0.17000;
        s.entry_b = 0.17249;
        s.limit_price_a = 0.17008;
        s.limit_price_b = 0.17241;
        s.actual_vol_a_usd = s.target_qty_a * s.limit_price_a;
        s.actual_vol_b_usd = s.target_qty_b * s.entry_b;
        s.spread = (s.entry_b - s.entry_a) / s.entry_a * 100.0;
        for (key, step) in [("low:TEST", s.mult_a), ("high:TEST", s.mult_b)] {
            let mut spec = ctx.specifications.get_mut(key).unwrap();
            spec.quantity_step = step;
            spec.price_tick = 0.00001;
        }
        let update = |buy, sell| {
            for (key, bid, ask) in [
                ("low:TEST", buy - s.tick_a, buy),
                ("high:TEST", sell, sell + s.tick_b),
            ] {
                let mut book = ctx.l2_books.get_mut(key).unwrap();
                book.bids = vec![(bid, 2000.0)];
                book.asks = vec![(ask, 2000.0)];
            }
        };
        update(s.entry_a, s.entry_b);
        assert_eq!(evaluate(&ctx, &s, &profile), Ok(()));
        update(0.17001, 0.17250); // Exactly $6.90 on the short leg.
        let improved = check_books(
            &ctx, &s, &profile, SIZE_RULES, (0.0005, 0.0006), s.spread, None, 10_100,
        ).unwrap();
        assert!(improved.exposure(&s) > s.actual_vol_b_usd);
        assert!((improved.exposure(&s) - 6.90).abs() < 1e-12);
        let [long, short] = improved.required_margin(&s, 2.0, 1.2);
        let original = super::super::entry_margin(s.actual_vol_b_usd, 2.0, 1.2);
        assert!(short > original);
        assert!((short - (6.90 / 2.0 * 1.2 + 6.90 * 0.002)).abs() < 1e-12);
        assert!(long >= super::super::entry_margin(s.actual_vol_a_usd, 2.0, 1.2));
        update(0.17002, 0.17251); // $6.9004 despite a narrower spread.
        assert_eq!(
            evaluate(&ctx, &s, &profile),
            Err("rejected_commit_specification")
        );
    }

    #[test]
    fn better_buy_vwap_must_respect_both_notional_floors() {
        for short_a in [true, false] {
            let (ctx, s, mut p) = fixture(short_a);
            p.trade_volume = 100.0 / 0.85;
            assert_eq!(evaluate(&ctx, &s, &p), Ok(()));
            ctx.l2_books.get_mut("low:TEST").unwrap().bids[0].0 = 99.98;
            ctx.l2_books.get_mut("low:TEST").unwrap().asks[0].0 = 99.99;
            ctx.l2_books.get_mut("high:TEST").unwrap().bids[0].0 = 101.28;
            assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_specification"));
            p.trade_volume = 100.0;
            assert_eq!(evaluate(&ctx, &s, &p), Ok(()));
            let rules = EntrySizeRules {
                min_notional: 100.0,
                ..SIZE_RULES
            };
            assert_eq!(
                check_books(&ctx, &s, &p, rules, (0.0005, 0.0006), s.spread, None, 10_100),
                Err("rejected_commit_specification")
            );
        }
    }

    #[test]
    fn commit_rechecks_fixed_limits_against_current_venue_filters() {
        for short_a in [true, false] {
            let (ctx, s, p) = fixture(short_a);
            assert_eq!(evaluate(&ctx, &s, &p), Ok(()));
            // The VWAP still clears the venue floor, the sell IOC does not.
            ctx.specifications
                .get_mut("high:TEST")
                .unwrap()
                .min_notional = 101.28;
            assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_specification"));
            ctx.specifications
                .get_mut("high:TEST")
                .unwrap()
                .min_notional = 101.26;
            assert_eq!(evaluate(&ctx, &s, &p), Ok(()));
            ctx.specifications.get_mut("low:TEST").unwrap().price_tick = 0.02;
            assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_specification"));
            ctx.specifications.remove("low:TEST");
            assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_specification"));
        }
    }

    #[test]
    fn commit_reprices_commissions_on_the_short_leg_at_both_limits() {
        for short_a in [true, false] {
            let (ctx, mut s, p) = fixture(short_a);
            let spread = (101.26_f64 - 100.04) / 100.04 * 100.0;
            // An equal-notional estimate would admit these limits by 0.0001 pp.
            s.structural_spread = spread - 0.30 - p.min_structural_deviation - 0.0001;
            assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_budget"));
            s.structural_spread -= 0.002;
            s.break_even_pct =
                scanner_common::directional_ioc_break_even_pct(0.0005, 0.0006, short_a, spread);
            assert_eq!(evaluate(&ctx, &s, &p), Ok(()));
        }
    }

    #[test]
    fn both_live_limits_must_still_reach_the_full_lot() {
        for short_a in [true, false] {
            let (ctx, s, p) = fixture(short_a);
            assert_eq!(evaluate(&ctx, &s, &p), Ok(()));
            // VWAP remains inside the limit. The final fill no longer does.
            ctx.l2_books.get_mut("low:TEST").unwrap().asks = vec![(100.0, 0.9), (100.05, 9.1)];
            assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_ioc"));
            ctx.l2_books.get_mut("low:TEST").unwrap().asks = vec![(100.0, 10.0)];
            ctx.l2_books.get_mut("high:TEST").unwrap().bids = vec![(101.3, 0.9), (101.25, 9.1)];
            assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_ioc"));
        }
    }

    #[test]
    fn entry_rechecks_clocks_reserve_and_opposite_prices() {
        let (ctx, s, p) = fixture(true);
        assert_eq!(
            check_books(&ctx, &s, &p, SIZE_RULES, (0.0005, 0.0006), s.spread, None, 10_751),
            Err("rejected_commit_depth")
        );
        ctx.l2_books.get_mut("low:TEST").unwrap().received_ms = 9_599;
        assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_depth"));
        ctx.l2_books.get_mut("low:TEST").unwrap().received_ms = 10_000;
        ctx.l2_books.get_mut("low:TEST").unwrap().asks[0].1 = 2.0;
        assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_depth"));
        ctx.l2_books.get_mut("low:TEST").unwrap().asks[0].1 = 10.0;
        ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 101.45;
        assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_budget"));
        ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 101.31;
        ctx.l2_books.get_mut("high:TEST").unwrap().bids[0].0 = 101.305;
        assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_widening"));
    }

    #[test]
    fn reserve_uses_fresh_prices_and_reversal_uses_the_fitted_spread() {
        let (ctx, mut s, p) = fixture(false);
        s.entry_a = 100.1;
        ctx.l2_books.get_mut("low:TEST").unwrap().asks[0].1 = 4.999;
        assert_eq!(evaluate(&ctx, &s, &p), Err("rejected_commit_depth"));
        ctx.l2_books.get_mut("low:TEST").unwrap().asks[0].1 = 5.0;
        assert_eq!(evaluate(&ctx, &s, &p), Ok(()));
        assert_eq!(
            check_books(&ctx, &s, &p, SIZE_RULES, (0.0005, 0.0006), 1.28, None, 10_100),
            Err("rejected_commit_widening")
        );
    }

    #[test]
    fn funding_must_cover_the_current_unwind_even_at_both_reserved_limits() {
        let (ctx, mut s, mut profile) = fixture(true);
        s.funding_capture = true;
        s.expected_funding_pct = 0.40;
        s.limit_price_a = 100.16;
        ctx.l2_books.get_mut("high:TEST").unwrap().bids[0].0 = 100.20;
        ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 100.21;
        assert_eq!(evaluate(&ctx, &s, &profile), Ok(()));
        let check = check_books(
            &ctx, &s, &profile, SIZE_RULES, (0.0005, 0.0006), s.spread, Some((0.005, 0.0)), 10_100,
        ).unwrap();
        assert!(check.ioc.credit_pct.unwrap() < s.expected_funding_pct);
        assert!(check.ioc.budget_pct > 0.0 && check.ioc.net_pct.unwrap() < 0.0);
        // A stale signal credit cannot substitute for the revalidated pair of rates.
        for rates in [None, Some((0.002, 0.0)), Some((0.0, 0.005))] {
            assert_eq!(
                check_books(&ctx, &s, &profile, SIZE_RULES, (0.0005, 0.0006), s.spread, rates, 10_100),
                Err("rejected_commit_budget")
            );
        }
        // With the stop off this can only be blocked by the funding budget.
        profile.hard_stop_percent = 0.0;
        ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 100.25;
        assert_eq!(evaluate(&ctx, &s, &profile), Err("rejected_commit_budget"));
    }
}
