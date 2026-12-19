import json
import unittest

from analyze_stop_reentry import DAY_MS, summarize


def trade(i, **changes):
    row = dict(id=i, profile_id="p", strategy_revision=6, pair="ABCUSDT",
               direction="b>a", entry_time=i * 1000, exit_time=i * 1000 + 500,
               status="CLOSED", accounting_status="VERIFIED", close_reason="TP", pnl=0.1,
               funding_capture=0, is_a_higher=False, limit_price_a=100, limit_price_b=101.8,
               structural_spread=0.75, break_even_pct=0.30)
    row.update(changes)
    return row


def stop(i, **changes):
    return trade(i, close_reason="HARD_STOP", pnl=-0.2, **changes)


def report(*rows):
    return summarize({"trades": list(rows)}, "p", 6)


class StopReentryTests(unittest.TestCase):
    def test_decisions_use_each_plan_and_ignore_fill_prices_and_outcomes(self):
        baseline = stop(1, entry_price_a=100, entry_price_b=102)
        weaker = trade(2, structural_spread=1.0, limit_price_b=101.9,
                       entry_price_a=100, entry_price_b=103)
        stronger = trade(3, is_a_higher=1, limit_price_a=101.9, limit_price_b=100, pnl=-0.04)
        result = report(stronger, weaker, baseline)
        self.assertEqual(result, summarize([baseline, weaker, stronger], "p", 6))
        a, b = result["comparisons"]
        self.assertAlmostEqual(a["stop"]["planned_deviation_pct"], 0.75)
        self.assertAlmostEqual(a["reentry"]["planned_deviation_pct"], 0.60)
        self.assertAlmostEqual(a["reentry"]["fill_gross_pct"], 3.0)
        self.assertTrue(a["would_exclude"])
        self.assertTrue(a["stop_verified_ms_assumed"])
        self.assertAlmostEqual(b["reentry"]["planned_deviation_pct"], 0.85)
        self.assertIsNone(b["reentry"]["fill_gross_pct"])
        self.assertFalse(b["would_exclude"])
        self.assertEqual(result["distinct_prior_stops"], 1)
        self.assertIn("one stop", result["limitations"][0])
        self.assertEqual(result["reentries_excluded"]["wins"], 1)
        self.assertEqual(result["reentries_kept"]["losses"], 1)
        self.assertAlmostEqual(result["ema_observed"]["net_pnl_usdt"], -0.14)
        self.assertAlmostEqual(result["ema_remaining"]["net_pnl_usdt"], -0.24)

    def test_equal_or_higher_cost_is_excluded(self):
        result = report(stop(1), trade(2), trade(3, limit_price_b=101.9, break_even_pct=0.41))
        self.assertEqual(result["reentries_excluded"]["count"], 2)

    def test_rolling_window_is_measured_from_exit_to_entry(self):
        last = 1500 + DAY_MS
        result = report(stop(1), trade(2, entry_time=last, exit_time=last + 1),
                        trade(3, entry_time=last + 2, exit_time=last + 3))
        self.assertEqual(result["comparable_reentries"], 1)
        self.assertEqual(result["comparisons"][0]["elapsed_ms"], DAY_MS)

    def test_no_future_exit_or_delayed_confirmation(self):
        result = report(stop(1, exit_time=2500, verified_ms=3600), trade(2), trade(3), trade(4))
        self.assertEqual(result["comparable_reentries"], 1)
        comparison = result["comparisons"][0]
        self.assertEqual(comparison["reentry"]["id"], 4)
        self.assertFalse(comparison["stop_verified_ms_assumed"])

    def test_latest_observed_exit_wins_even_after_hypothetical_exclusion(self):
        result = report(stop(1), stop(2, limit_price_b=101.6), trade(3, limit_price_b=101.7))
        a, b = result["comparisons"]
        self.assertTrue(a["would_exclude"])
        self.assertEqual(b["stop"]["id"], 2)
        self.assertFalse(b["would_exclude"])

    def test_only_same_route_revision_profile_and_verified_losing_stop(self):
        rows = [stop(1, pair="ZZZ"), stop(2, direction="a>b"), stop(3, profile_id="q"),
                stop(4, strategy_revision=5), stop(5, accounting_status="FUNDING_PENDING"),
                stop(6, status="OPEN"), trade(7, close_reason="HARD_STOP", pnl=0.0),
                trade(8, close_reason="HARD_STOP"), trade(9, pnl=-0.5), trade(10)]
        result = report(*rows)
        self.assertEqual(result["comparable_reentries"], 0)
        self.assertIn("No comparable reentries", result["limitations"][0])
        self.assertIsNone(result["reentries_excluded"]["net_pnl_usdt"])
        self.assertEqual(result["skipped"], {"outside_scope": 2, "not_closed_verified": 2})

    def test_intervening_funding_and_wins_leave_ema_baseline_intact(self):
        result = report(stop(1), trade(2), trade(3, funding_capture=True),
                        stop(4, funding_capture=1), trade(5))
        self.assertEqual(result["skipped"]["funding_capture"], 2)
        self.assertEqual([c["stop"]["id"] for c in result["comparisons"]], [1, 1])

    def test_broken_plans_do_not_reveal_an_older_baseline(self):
        for field in ({"funding_capture": None}, {"funding_capture": "false"},
                      {"is_a_higher": 2}, {"structural_spread": None}, {"limit_price_a": 0},
                      {"limit_price_b": float("nan")}, {"break_even_pct": -1}):
            with self.subTest(field=field):
                result = report(stop(1), stop(2, **field), trade(3))
                self.assertEqual(result["comparable_reentries"], 0)
                self.assertEqual(result["skipped"]["unknown_stop_plan"], 1)
                self.assertEqual(result["skipped"]["unknown_strategy_or_invalid_plan"], 1)
                self.assertEqual(result["ema_remaining"]["count"], 1)
                json.dumps(result, allow_nan=False)

    def test_rejects_duplicate_and_invalid_verified_records(self):
        with self.assertRaises(ValueError):
            report(trade(1), trade(1))
        for field in ({"verified_ms": 1499}, {"pnl": float("inf")}, {"exit_time": 999}):
            with self.assertRaises(ValueError):
                report(trade(1, **field))


if __name__ == "__main__":
    unittest.main()
