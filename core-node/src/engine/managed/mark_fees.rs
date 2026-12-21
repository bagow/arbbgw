//! Keep a cold restart from repricing a live hedge at two default fee rates.
//! Never seed the entry cache or infer paid commissions from these estimates.
use super::{entry_fee_coverage_ms, fee_covers_window};
use crate::engine::{
    journal::{EntryFee, ManagedTrade},
    utils,
};
use crate::state::EngineContext;
use shared::TradeSignal;

/// Plan serialization precedes the final SQLite check. That check independently
/// verifies the exact two rates against the prepared entry.
pub(super) fn snapshot(
    ctx: &EngineContext,
    signal: &TradeSignal,
    rates: [f64; 2],
) -> Option<[EntryFee; 2]> {
    let capture = |venue: &str, rate: f64| {
        let key = utils::exchange_pair_key(venue, &signal.pair);
        let quote = ctx.fee_quote(&key)?;
        if quote.rate != rate || !(0.0..=0.01).contains(&rate) || quote.requested_ms <= 0 {
            return None;
        }
        Some(EntryFee {
            profile_id: signal.profile_id.clone(),
            venue: venue.to_owned(),
            pair: signal.pair.clone(),
            requested_ms: quote.requested_ms,
            rate,
        })
    };
    Some([
        capture(&signal.exchange_a, rates[0])?,
        capture(&signal.exchange_b, rates[1])?,
    ])
}

pub(super) fn rates(ctx: &EngineContext, trade: &ManagedTrade, now: i64) -> [f64; 2] {
    let s = &trade.plan.signal;
    let venues = [s.exchange_a.as_str(), s.exchange_b.as_str()];
    let saved = trade.plan.entry_fees.as_ref().filter(|fees| {
        trade.created_ms <= now
            && !s.profile_id.is_empty()
            && s.profile_id == trade.plan.settings.id
            && venues[0] != venues[1]
            && fees.iter().zip(venues).all(|(fee, venue)| {
                fee.venue == venue
                    && fee.profile_id == s.profile_id
                    && fee.pair == s.pair
                    && (0.0..=0.01).contains(&fee.rate)
                    && fee_covers_window(
                        fee.requested_ms,
                        trade.created_ms,
                        entry_fee_coverage_ms(trade.plan.settings.max_holding_time_ms),
                    )
            })
    });
    let rate = |i: usize| {
        let venue = venues[i];
        // A single lookup establishes both the rate and whether this venue
        // is cold. Never revive saved rates over invalid or expired evidence.
        let key = utils::exchange_pair_key(venue, &s.pair);
        if let Some(quote) = ctx.fee_quote(&key) {
            return quote.rate_for_window(now, 0).unwrap_or(0.001);
        }
        if let Some(fees) = saved {
            if fee_covers_window(fees[i].requested_ms, now, 0) {
                return fees[i].rate;
            }
        }
        0.001
    };
    [rate(0), rate(1)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::journal::Plan;

    const OPEN: i64 = 10_000_000;
    const STAMP: i64 = OPEN - 5_000;
    const A: &str = "binance:TESTUSDT";
    const B: &str = "kucoin:TESTUSDT";
    const RATES: [f64; 2] = [0.0005, 0.0006];

    fn prepared() -> (EngineContext, Plan) {
        let ctx = EngineContext::default();
        let mut plan = crate::engine::journal::tests::plan();
        plan.settings.id = plan.signal.profile_id.clone();
        plan.signal.exchange_a = "binance".into();
        plan.signal.exchange_b = "kucoin".into();
        plan.settings.max_holding_time_ms = 600_000;
        for (key, rate) in [A, B].into_iter().zip(RATES) {
            assert!(ctx.store_fee_quote(key.into(), rate, STAMP));
        }
        plan.entry_fees = snapshot(&ctx, &plan.signal, RATES);
        assert!(plan.entry_fees.is_some());
        (ctx, plan)
    }

    fn recover(plan: &Plan) -> ManagedTrade {
        ManagedTrade {
            id: 1,
            created_ms: OPEN,
            state: "OPEN".into(),
            reason: None,
            plan: serde_json::from_str(&serde_json::to_string(plan).unwrap()).unwrap(),
        }
    }

    #[test]
    fn unchanged_books_must_not_trigger_a_stop_after_restart() {
        let (warm, plan) = prepared();
        let cold = EngineContext::default();
        let trade = recover(&plan);
        let net = |[a, b]: [f64; 2]| {
            let (sell, buy) = (0.10150, 0.10000);
            let (cover, dispose) = (0.10151, 0.09999);
            100.0 * (sell - cover + dispose - buy - a * (sell + cover) - b * (buy + dispose)) / sell
        };
        let restored = rates(&cold, &trade, OPEN + 200);
        assert_eq!(restored, rates(&warm, &trade, OPEN + 200));
        assert_eq!(restored, RATES);
        assert!(net(restored) > -0.30);
        assert!(net([0.001; 2]) < -0.40);
        assert!(cold.fee_quotes.is_empty());
    }

    #[test]
    fn cold_to_live_handoff_keeps_the_same_stop_and_tp_on_unchanged_rates() {
        let (_, plan) = prepared();
        let trade = recover(&plan);
        let ctx = EngineContext::default();
        // Long A, short B. A single fallback to 0.001 on A would trigger a
        // false stop at the first valuation and miss TP at the second.
        let outcomes = |[a, b]: [f64; 2]| {
            let net = |sell: f64, buy: f64| {
                let pnl = sell - 0.04449 + 0.04533 - buy
                    - a * (0.04449 + sell) - b * (0.04533 + buy);
                super::super::exit_percentages(pnl, 0.04449, 0.04533)
            };
            let stop = net(0.04448, 0.04536).stop;
            (super::super::hard_stop_reached(Some(stop), 0.40), net(0.04464, 0.04533).net >= 0.10)
        };
        assert_eq!(outcomes([0.001, RATES[1]]), (true, false));
        let check = || {
            let observed = rates(&ctx, &trade, OPEN + 200);
            assert_eq!(observed, RATES);
            assert_eq!(outcomes(observed), (false, true));
        };
        check();
        assert!(ctx.store_fee_quote(A.into(), RATES[0], OPEN + 20));
        check();
        assert!(ctx.store_fee_quote(B.into(), RATES[1], OPEN + 50));
        assert!(!ctx.store_fee_quote(A.into(), 0.001, OPEN + 10));
        check();
        let saved = snapshot(&ctx, &trade.plan.signal, RATES).unwrap();
        assert_eq!((saved[0].requested_ms, saved[1].requested_ms), (OPEN + 20, OPEN + 50));
    }

    #[test]
    fn expired_malformed_or_unrelated_plan_cannot_supply_a_rate() {
        let (_, plan) = prepared();
        let cold = EngineContext::default();
        let mut trade = recover(&plan);
        let end = STAMP + utils::FEE_TTL_MS;
        assert_eq!(rates(&cold, &trade, end), RATES);
        assert_eq!(rates(&cold, &trade, end + 1), [0.001; 2]);
        assert_eq!(rates(&cold, &trade, OPEN - 1), [0.001; 2]);
        for bad in [
            "missing",
            "malformed",
            "profile",
            "settings",
            "pair",
            "venue",
            "future",
            "coverage",
            "invalid",
        ] {
            let mut value = serde_json::to_value(&plan).unwrap();
            match bad {
                "missing" => {
                    value.as_object_mut().unwrap().remove("entry_fees");
                }
                "malformed" => value["entry_fees"] = serde_json::json!([{}]),
                "profile" => value["entry_fees"][0]["profile_id"] = "other".into(),
                "settings" => value["settings"]["id"] = "other".into(),
                "pair" => value["entry_fees"][0]["pair"] = "OTHERUSDT".into(),
                "venue" => value["entry_fees"][0]["venue"] = "kucoin".into(),
                "future" => value["entry_fees"][0]["requested_ms"] = (OPEN + 1).into(),
                "coverage" => {
                    value["entry_fees"][0]["requested_ms"] = (OPEN - utils::FEE_TTL_MS + 100).into()
                }
                _ => value["entry_fees"][1]["rate"] = (-0.0001).into(),
            }
            trade.plan = serde_json::from_value(value).unwrap();
            assert_eq!(rates(&cold, &trade, OPEN + 2), [0.001; 2], "{bad}");
        }
    }

    #[test]
    fn newer_live_rate_wins_and_bad_cache_cannot_reactivate_a_plan() {
        let (_, plan) = prepared();
        let ctx = EngineContext::default();
        let trade = recover(&plan);
        ctx.seed_fee_quote(A.into(), 0.0009, 0);
        assert_eq!(rates(&ctx, &trade, OPEN), [0.001, RATES[1]]);
        ctx.seed_fee_quote(A.into(), 0.0009, OPEN);
        assert_eq!(rates(&ctx, &trade, OPEN), [0.0009, RATES[1]]);
        ctx.seed_fee_quote(A.into(), 0.0009, OPEN - utils::FEE_TTL_MS - 1);
        assert_eq!(rates(&ctx, &trade, OPEN), [0.001, RATES[1]]);
        ctx.seed_fee_quote(B.into(), f64::NAN, OPEN);
        assert_eq!(rates(&ctx, &trade, OPEN), [0.001; 2]);
        assert!(snapshot(&ctx, &plan.signal, RATES).is_none());
    }
}
