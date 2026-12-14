pub struct PnlResult {
    pub gross_pnl: f64,
}

/// Calculate current gross PnL for a position based on actual coin sizes
pub fn calculate_gross_pnl(
    is_a_higher: bool,
    entry_price_a: f64,
    entry_price_b: f64,
    current_price_a: f64,
    current_price_b: f64,
    coins_a: f64,
    coins_b: f64,
) -> PnlResult {
    let pnl_a = if is_a_higher {
        (entry_price_a - current_price_a) * coins_a
    } else {
        (current_price_a - entry_price_a) * coins_a
    };

    let pnl_b = if is_a_higher {
        (current_price_b - entry_price_b) * coins_b
    } else {
        (entry_price_b - current_price_b) * coins_b
    };

    PnlResult {
        gross_pnl: pnl_a + pnl_b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-9,
            "expected {expected}, got {actual}"
        );
    }

    #[test]
    fn gross_pnl_converging_spread_is_profitable() {
        // is_a_higher = true -> шорт A, лонг B. Спред 101/100 схлопывается в 100.5/100.5.
        let r = calculate_gross_pnl(true, 101.0, 100.0, 100.5, 100.5, 1.0, 1.0);
        approx(r.gross_pnl, 1.0);
    }

    #[test]
    fn gross_pnl_widening_spread_is_a_loss() {
        let r = calculate_gross_pnl(true, 101.0, 100.0, 102.0, 99.0, 1.0, 1.0);
        approx(r.gross_pnl, -2.0);
    }

    #[test]
    fn gross_pnl_is_direction_symmetric() {
        let a_high = calculate_gross_pnl(true, 101.0, 100.0, 100.5, 100.5, 2.0, 2.0);
        let b_high = calculate_gross_pnl(false, 100.0, 101.0, 100.5, 100.5, 2.0, 2.0);
        approx(a_high.gross_pnl, b_high.gross_pnl);
    }

    #[test]
    fn gross_pnl_scales_linearly_with_coin_size() {
        let one = calculate_gross_pnl(true, 101.0, 100.0, 100.5, 100.5, 1.0, 1.0);
        let ten = calculate_gross_pnl(true, 101.0, 100.0, 100.5, 100.5, 10.0, 10.0);
        approx(ten.gross_pnl, one.gross_pnl * 10.0);
    }
}
