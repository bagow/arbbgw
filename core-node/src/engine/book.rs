//! Canonical order-book quantities are always in the base asset.
#[derive(Clone, Copy, Debug)]
pub struct DepthQuote {
    pub vwap: f64,
    /// Last consumed level: the IOC limit must reach this price to cover the
    /// requested quantity. An average price is not an executable limit.
    pub worst_price: f64,
}

fn valid_level(price: f64, size: f64, previous: Option<f64>, buy: bool) -> bool {
    price.is_finite()
        && price > 0.0
        && size.is_finite()
        && size >= 0.0
        && previous.is_none_or(|p| if buy { price >= p } else { price <= p })
}

pub fn quote(
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    buy: bool,
    quantity: f64,
) -> Option<DepthQuote> {
    if !quantity.is_finite() || quantity <= 0.0 {
        return None;
    }
    let levels = if buy { asks } else { bids };
    let mut remaining = quantity;
    let mut cost = 0.0;
    let mut previous = None;
    for &(price, size) in levels {
        if !valid_level(price, size, previous, buy) {
            return None;
        }
        previous = Some(price);
        let take = size.min(remaining);
        cost += price * take;
        remaining -= take;
        if remaining <= quantity * 1e-10 {
            let average = cost / (quantity - remaining);
            return if average.is_finite() {
                Some(DepthQuote {
                    vwap: average,
                    worst_price: price,
                })
            } else {
                None
            };
        }
    }
    None
}

/// Check the cumulative opening side against both reserve floors. Lower bids
/// can dilute the cash value, while expensive asks can hide a shortage of coins.
pub(super) fn covers_reserve(levels: &[(f64, f64)], buy: bool, entry_vwap: f64, usd: f64) -> bool {
    let required_qty = usd / entry_vwap;
    if !required_qty.is_finite() || required_qty <= 0.0 || !usd.is_finite() || usd <= 0.0 {
        return false;
    }
    let mut previous = None;
    let (mut quantity, mut notional) = (0.0_f64, 0.0_f64);
    for &(price, size) in levels {
        if !valid_level(price, size, previous, buy) {
            return false;
        }
        previous = Some(price);
        quantity += size;
        notional += price * size;
        if !quantity.is_finite() || !notional.is_finite() {
            return false;
        }
        // Keep quote's quantity tolerance. Allow only floating-point roundoff
        // when summing the dollar value of the visible levels.
        if required_qty - quantity <= required_qty * 1e-10
            && usd - notional <= usd * (8.0 * f64::EPSILON)
        {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ioc_limit_covers_the_last_level_in_both_directions() {
        let asks = [(100.0, 1.0), (102.0, 1.0)];
        let buy = quote(&[], &asks, true, 2.0).unwrap();
        assert_eq!(buy.vwap, 101.0);
        assert_eq!(buy.worst_price, 102.0);
        assert_eq!(
            asks.iter()
                .filter(|(p, _)| *p <= buy.vwap)
                .map(|(_, q)| q)
                .sum::<f64>(),
            1.0
        );
        let bids = [(100.0, 1.0), (98.0, 1.0)];
        let sell = quote(&bids, &[], false, 2.0).unwrap();
        assert_eq!(sell.vwap, 99.0);
        assert_eq!(sell.worst_price, 98.0);
        assert_eq!(
            bids.iter()
                .filter(|(p, _)| *p >= sell.worst_price)
                .map(|(_, q)| q)
                .sum::<f64>(),
            2.0
        );
    }
    #[test]
    fn full_coverage_is_required() {
        assert!(quote(&[], &[(10.0, 9.99)], true, 10.0).is_none());
    }
    #[test]
    fn sizes_are_base_units_without_a_second_contract_multiplier() {
        assert_eq!(
            quote(&[], &[(10.0, 2.0), (11.0, 2.0)], true, 4.0).map(|q| q.vwap),
            Some(10.5)
        );
    }
    #[test]
    fn invalid_and_unsorted_books_are_rejected() {
        assert!(quote(&[], &[(10.0, 1.0), (9.0, 1.0)], true, 2.0).is_none());
        assert!(quote(&[], &[(f64::NAN, 10.0)], true, 1.0).is_none());
    }

    #[test]
    fn reserve_requires_both_cash_value_and_base_quantity() {
        let bids = [(0.008267, 730.0), (0.008266, 2899.0), (0.008265, 1.0)];
        // 3629 coins exceed 30 / 0.008267, but only fetch 29.998044 USDT.
        assert!(!covers_reserve(&bids[..2], false, 0.008267, 30.0));
        assert!(covers_reserve(&bids, false, 0.008267, 30.0));
        let asks = [(10.0, 1.0), (20.0, 1.0), (21.0, 1.0)];
        assert!(!covers_reserve(&asks[..2], true, 10.0, 30.0));
        assert!(covers_reserve(&asks, true, 10.0, 30.0));
        assert!(covers_reserve(
            &[(10.0, 1.0), (8.0, 2.5)],
            false,
            10.0,
            30.0
        ));
    }

    #[test]
    fn reserve_rejects_bad_levels_beyond_the_entry_lot() {
        for bad in [
            (11.0, 3.0),
            (0.0, 3.0),
            (f64::NAN, 3.0),
            (9.0, -1.0),
            (9.0, f64::INFINITY),
            (9.0, f64::MAX),
        ] {
            assert!(!covers_reserve(
                &[(10.0, 1.0), bad, (8.0, 5.0)],
                false,
                10.0,
                30.0
            ));
        }
        assert!(!covers_reserve(
            &[(10.0, 1.0), (9.0, 3.0)],
            true,
            10.0,
            30.0
        ));
    }
}
