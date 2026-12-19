//! Final, local check on the SQLite worker before ENTRY becomes durable.
//! No I/O, order updates, awaiting or changes to the previously fitted prices.
use super::{
    candidate_is_prepared, entry_budget, entry_spread_is_widening, order_ws_ready, ticker_is_fresh,
};
use crate::engine::{funding_guard, scanner, scanner_common, utils};
use crate::state::{EngineContext, PriceMap};
use shared::{TradeSignal, TradingSettings};
use std::sync::atomic::Ordering;

pub(super) struct Prepared {
    pub fees: (f64, f64),
    pub spread: f64,
    pub deadline: Option<i64>,
    pub capture: Option<([i64; 2], (f64, f64))>,
}

pub(super) fn validate(
    ctx: &EngineContext,
    prices: &PriceMap,
    s: &TradeSignal,
    profile: &TradingSettings,
    Prepared {
        fees,
        spread,
        deadline,
        capture,
    }: Prepared,
) -> Result<(), &'static str> {
    let now = utils::now_ms();
    if ctx.is_killed.load(Ordering::Acquire)
        || !candidate_is_prepared(
            &s.exchange_a,
            &s.exchange_b,
            &s.pair,
            profile.leverage as f64,
            super::entry_fee_coverage_ms(profile.max_holding_time_ms),
            ctx,
        )
    {
        return Err("rejected_commit_preflight");
    }
    for (exchange, fee) in [(&s.exchange_a, fees.0), (&s.exchange_b, fees.1)] {
        let key = utils::exchange_pair_key(exchange, &s.pair);
        if !order_ws_ready(exchange)
            || (exchange == "binance"
                && crate::engine::exchanges::binance::check_before_binance_rest().is_err())
            || !ticker_is_fresh(prices, exchange, &s.pair, now)
            || ctx.fee_rates.get(&key).map(|value| *value) != Some(fee)
            || (exchange == "kucoin" && !crate::collector::kucoin::pro_depth_is_fresh(&s.pair, now))
        {
            return Err("rejected_commit_preflight");
        }
    }

    let (a, b) = funding_guard::cached_info(ctx, &s.exchange_a, &s.pair)
        .zip(funding_guard::cached_info(ctx, &s.exchange_b, &s.pair))
        .ok_or("rejected_commit_funding")?;
    let holding = profile.max_holding_time_ms;
    let valid = if s.funding_capture {
        capture == Some(([a.next_ts, b.next_ts], (a.rate, b.rate)))
            && funding_guard::capture_window(a.next_ts, b.next_ts, now, holding)
                .is_some_and(|(_, exit)| Some(exit) == deadline)
    } else {
        capture.is_none()
            && deadline.is_some()
            && funding_guard::deadline(a.next_ts, b.next_ts, now, holding) == deadline
    };
    if !valid {
        return Err("rejected_commit_funding");
    }
    check_books(ctx, s, profile, fees, spread, utils::now_ms())?;
    if ctx.is_killed.load(Ordering::Acquire) {
        return Err("rejected_commit_preflight");
    }
    Ok(())
}

fn check_books(
    ctx: &EngineContext,
    s: &TradeSignal,
    profile: &TradingSettings,
    (fa, fb): (f64, f64),
    prepared_spread: f64,
    now: i64,
) -> Result<(), &'static str> {
    let reserve =
        scanner_common::required_depth_usd(profile.trade_volume, profile.min_depth_percent);
    let (books, _, _) = scanner::priced_books(
        ctx,
        &utils::exchange_pair_key(&s.exchange_a, &s.pair),
        &utils::exchange_pair_key(&s.exchange_b, &s.pair),
        s.is_a_higher,
        s.target_qty_a,
        now,
        reserve,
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
    let gross = books.spread_at(books.entry_a.vwap, books.entry_b.vwap);
    if !s.funding_capture && entry_spread_is_widening(s.spread.min(prepared_spread), gross) {
        return Err("rejected_commit_widening");
    }
    // A move on the *opposite* sides can consume the stop buffer or the
    // funding credit even if neither entry price has changed.
    for (pa, pb, movement) in [
        (
            books.entry_a.vwap,
            books.entry_b.vwap,
            profile.slippage_percent,
        ),
        (s.limit_price_a, s.limit_price_b, 0.0),
    ] {
        let spread = books.spread_at(pa, pb);
        entry_budget(
            profile,
            spread,
            s.structural_spread,
            scanner_common::directional_ioc_break_even_pct(fa, fb, s.is_a_higher, spread),
            s.funding_capture.then_some(s.expected_funding_pct),
            books.liquidation_at(pa, pb, fa, fb),
            movement,
        )
        .map_err(|_| "rejected_commit_budget")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::L2Snapshot;

    fn fixture(short_a: bool) -> (EngineContext, TradeSignal, TradingSettings) {
        let ctx = EngineContext::default();
        let book = |bid, ask| L2Snapshot {
            bids: vec![(bid, 10.0)],
            asks: vec![(ask, 10.0)],
            updated_ms: 10_000,
            received_ms: 10_000,
        };
        ctx.l2_books.insert("high:TEST".into(), book(101.3, 101.31));
        ctx.l2_books.insert("low:TEST".into(), book(99.99, 100.0));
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
            funding_capture: false,
            expected_funding_pct: 0.0,
            tick_a: 0.01,
            tick_b: 0.01,
            mult_a: 1.0,
            mult_b: 1.0,
        };
        (ctx, signal, profile)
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
            (0.0005, 0.0006),
            signal.spread,
            10_100,
        )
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
            check_books(&ctx, &s, &p, (0.0005, 0.0006), s.spread, 10_751),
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
            check_books(&ctx, &s, &p, (0.0005, 0.0006), 1.28, 10_100),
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
        // With the stop off this can only be blocked by the funding budget.
        profile.hard_stop_percent = 0.0;
        ctx.l2_books.get_mut("high:TEST").unwrap().asks[0].0 = 100.25;
        assert_eq!(evaluate(&ctx, &s, &profile), Err("rejected_commit_budget"));
    }
}
