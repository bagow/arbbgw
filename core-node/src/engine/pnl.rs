pub struct PnlResult {
    pub gross_pnl: f64,
}

/// Value the complete position after a partial close. Only the residual
/// quantities move with the market. Paid fees are accounted for separately.
pub fn marked_gross_pnl(
    short_a: bool,
    a: &super::journal::LegTotals,
    b: &super::journal::LegTotals,
    price_a: f64,
    price_b: f64,
) -> f64 {
    let remaining = calculate_gross_pnl(
        short_a,
        a.entry_price(),
        b.entry_price(),
        price_a,
        price_b,
        a.remaining(),
        b.remaining(),
    )
    .gross_pnl;
    let realized_a = a.exit_value - a.entry_price() * a.closed;
    let realized_b = b.exit_value - b.entry_price() * b.closed;
    remaining
        + if short_a {
            realized_b - realized_a
        } else {
            realized_a - realized_b
        }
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

    #[test]
    fn partial_close_keeps_realized_cash_on_each_side() {
        use super::super::journal::LegTotals;
        // Short 2 at 101, buy one back at 97 and mark the remainder at 103.
        // Long 2 at 100, both already sold at 99.5. Net gross = 4 - 2 - 1.
        let a = LegTotals {
            opened: 2.0,
            closed: 1.0,
            entry_value: 202.0,
            exit_value: 97.0,
            fee: 0.1,
        };
        let b = LegTotals {
            opened: 2.0,
            closed: 2.0,
            entry_value: 200.0,
            exit_value: 199.0,
            fee: 0.2,
        };
        approx(marked_gross_pnl(true, &a, &b, 103.0, 0.0), 1.0);
        approx(marked_gross_pnl(false, &b, &a, 500.0, 103.0), 1.0);
        approx(marked_gross_pnl(true, &a, &b, 106.0, 500.0), -2.0);
    }

    #[test]
    fn marks_converge_to_the_actual_exit_proceeds() {
        use super::super::journal::LegTotals;
        let a = LegTotals {
            opened: 3.0,
            entry_value: 303.0,
            ..Default::default()
        };
        let b = LegTotals {
            opened: 3.0,
            entry_value: 300.0,
            ..Default::default()
        };
        approx(marked_gross_pnl(true, &a, &b, 102.0, 101.0), 0.0);
        let a = LegTotals {
            closed: 3.0,
            exit_value: 309.0,
            ..a
        };
        let b = LegTotals {
            closed: 3.0,
            exit_value: 297.0,
            ..b
        };
        approx(marked_gross_pnl(true, &a, &b, 0.0, 0.0), -9.0);
        approx(marked_gross_pnl(false, &a, &b, 0.0, 0.0), 9.0);
    }
}
