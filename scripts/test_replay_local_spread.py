import contextlib
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

import replay_local_spread as local


def sample(t, high=100.0, *, reverse=False, mark=False):
    a, b = (100.0, high) if reverse else (high, 100.0)
    row = dict(build_sha="A", recorded_ms=t, capture_reason="discovery", nomination_ms=None,
               spread=dict(pair="TESTUSDT", exchangeA="binance", exchangeB="kucoin",
                           direction="binance>kucoin", volA=1e6, volB=1e6))
    for leg, bid, fee in (("a", a, .0005), ("b", b, .0006)):
        row["book_" + leg] = dict(bids=[[bid, 2]], asks=[[round(bid + .01, 2), 2]],
                                  received_ms=t - 10, updated_ms=t - 20, kucoin_pro=leg == "b")
        if not mark:
            row["fee_" + leg] = fee
            row["fee_" + leg + "_updated_ms"] = t - 100
            row["funding_" + leg] = dict(next_ts=t + 1_000_000)
            row["spec_" + leg] = dict(fetched_ms=t - 10, quantity_step=.01, price_tick=.01,
                                      min_quantity=.01, max_quantity=100, min_notional=5)
    if mark:
        row.update(capture_reason="outcome_followup", nomination_ms=10_000)
        row["spread"] = {k: row["spread"][k] for k in ("pair", "exchangeA", "exchangeB")}
    return row


def past(high=100.0):
    return [sample(t, high, mark=True) for t in range(60_000, 98_000, 2_000)]


def excursion(reverse=False):
    rows = [sample(100_000 + i * 100, price, reverse=reverse)
            for i, price in enumerate([100.8] * 5 + [100.79, 100.79])]
    # A positive exit is only reachable when it survives the following update.
    return rows + [sample(100_700, mark=True), sample(100_800, mark=True)]


class LocalSpreadTests(unittest.TestCase):
    def setUp(self):
        self.profile = dict(notional_usdt=6, max_entry_spread=5, min_entry_spread=1,
                            min_depth_percent=500, min_volume_usd=500_000, max_intra_spread_pct=.2,
                            hard_stop_percent=.4, slippage_percent=.05, volume_tolerance_pct=15,
                            take_profit_percent=.1, max_holding_time_ms=600_000, max_book_skew_ms=400,
                            trailing_activation_percent=.1, trailing_distance_percent=.1,
                            binance_min_notional=5.05, min_structural_deviation=.35)
        self.config = local.model(self.profile)

    def replay(self, rows):
        return local.replay_rows(rows, self.config)

    def test_signed_signal_uses_both_venues_and_all_four_fees(self):
        for reverse in (False, True):
            report = self.replay(past() + excursion(reverse))
            entry, = report["recent_paper"]
            self.assertEqual(entry["direction"], "kucoin>binance" if reverse else "binance>kucoin")
            self.assertEqual((entry["entry_ms"], entry["end_ms"]), (100_500, 100_800))
            self.assertEqual(entry["outcome"], "TP")
            fs, fl = (.0006, .0005) if reverse else (.0005, .0006)
            net = (100.79 - 100.01 + 100 - 100.01 - (100.79 + 100.01) * fs - 200.01 * fl)
            self.assertAlmostEqual(entry["net_usdt"], net * .06)
            self.assertAlmostEqual(report["best_by_direction"][entry["direction"]]["median_net_pct"],
                                   100 * (net + .01 * (1 - fs)) / 100.8)
            self.assertFalse(entry["estimated_metadata"])
            self.assertEqual(self.profile["min_entry_spread"], 1)

    def test_distinguishes_spread_costs_from_unfavorable_movement(self):
        for reverse in (False, True):
            report = self.replay(past() + [sample(100_000, 100.15, reverse=reverse)])
            self.assertEqual(report["movement"], {"within_fees": 1, "no_narrowing": 1})
            direction = "kucoin>binance" if reverse else "binance>kucoin"
            best = report["best_by_direction"][direction]
            self.assertEqual(best["history_points"], 18)
            self.assertAlmostEqual(best["matched_move_pct"], 100 * .13 / 100.15)
            fs, fl = (.0006, .0005) if reverse else (.0005, .0006)
            self.assertAlmostEqual(best["matched_fees_pct"], 100 * (200.16 * fs + 200.01 * fl) / 100.15)
            self.assertAlmostEqual(best["matched_move_pct"] - best["matched_fees_pct"],
                                   best["median_net_pct"])
            self.assertFalse(report["paper"])

    def test_same_history_rows_price_the_median_and_its_fee_components(self):
        # The expensive underlying raises fees despite a lower raw gap.
        rows = past()
        for i, row in enumerate(rows):
            bid, gap = (100., .2) if i < 9 else (200., .15) if i == 9 else (100., .23)
            row["book_a"].update(asks=[[bid + gap, 2]], bids=[[bid + gap - .01, 2]])
            row["book_b"].update(bids=[[bid, 2]], asks=[[bid + .01, 2]])
        # 18 usable prices, costs for gaps .2 and .23 precede the .15 price.
        report = self.replay(rows + [sample(100_000, 100.8)])
        best = report["best_by_direction"]["binance>kucoin"]
        self.assertAlmostEqual(best["matched_move_pct"], 100 * (.79 - .215) / 100.8)
        self.assertAlmostEqual(best["matched_fees_pct"], 100 * (201.015 * .0005 + 200.01 * .0006) / 100.8)
        self.assertEqual(report["movement"]["above_fees"], 1)
        # With 17 prices the ninth by total cost now has a .23 gap.
        odd = self.replay(rows[1:] + [sample(100_000, 100.8)])["best_by_direction"]["binance>kucoin"]
        self.assertEqual(odd["history_points"], 17)
        self.assertAlmostEqual(odd["matched_move_pct"], 100 * (.79 - .23) / 100.8)

    def test_local_reversal_may_start_with_a_negative_raw_spread(self):
        report = self.replay(past(99.0) + [sample(100_000, 99.9)])
        lead = report["best_by_direction"]["binance>kucoin"]
        self.assertLess(lead["gross_pct"], 0)
        self.assertGreater(lead["median_net_pct"], .1)
        self.assertEqual(report["directions"]["candidate"], 1)

    def test_history_excludes_recent_and_future_points_and_requires_full_quantity(self):
        row = sample(100_000, 100.8)
        old = past()
        self.assertEqual(self.replay([row] + past())["directions"], {"history": 2})
        # The twelfth point is inside the 5 s exclusion, even though the span is long.
        short = old[:11] + [old[-1]]
        self.assertEqual(self.replay(short + [row])["directions"], {"history": 2})
        for value in old:
            value["book_a"]["asks"] = [[100.01, .01]]
        self.assertNotIn("binance>kucoin", self.replay(old + [row])["best_by_direction"])

    def test_live_ticker_in_a_nomination_matches_discovery_without_duplicate_books(self):
        rows = past() + excursion()
        expected = self.replay(rows)
        for row in rows:
            if row["capture_reason"] == "discovery":
                row.update(capture_reason="unstable_l1_nomination", nomination_ms=90_000,
                           live_spread=dict(row["spread"]))
        self.assertEqual(self.replay(rows), expected)

    def test_duplicate_opposite_nomination_and_followups_do_not_open_positions(self):
        rows = past() + excursion()
        doubled = self.replay([x for row in rows for x in (row, row)])
        self.assertEqual(doubled["snapshots"]["duplicate"], len(rows))
        self.assertEqual(doubled["paper"]["wins"], 1)
        for row in rows:
            row.update(capture_reason="unstable_l1_nomination", nomination_ms=90_000)
        report = self.replay(rows)
        self.assertFalse(report["directions"])
        self.assertFalse(report["recent_paper"])

    def test_gaps_build_boundaries_and_missing_quotes_cannot_confirm_profit(self):
        rows = excursion()
        self.assertFalse(self.replay(past() + rows[:2] + rows[4:])["recent_paper"])
        self.assertFalse(self.replay(past() + [dict(row, build_sha="B") for row in rows])["recent_paper"])
        self.assertEqual(self.replay(past() + rows[:-1])["paper"]["END_OF_ARCHIVE"], 1)
        rows[6] = sample(100_600, 100.4)
        self.assertEqual(self.replay(past() + rows)["paper"]["ONE_SIDED"], 1)
        rows = excursion()
        rows[-1] = sample(100_800, 100.2, mark=True)
        self.assertEqual(self.replay(past() + rows)["paper"]["EXIT_ONE_SIDED"], 1)
        rows = excursion()
        rows[6]["book_b"]["kucoin_pro"] = False
        self.assertEqual(self.replay(past() + rows)["paper"]["INVALID_BOOK"], 1)

    def test_build_filter_does_not_join_sessions_across_an_excluded_build(self):
        middle = dict(sample(99_000), build_sha="B")
        report = local.replay_rows(past() + [middle] + excursion(), self.config, build="A")
        self.assertFalse(report["recent_paper"])
        self.assertEqual(report["directions"], {"history": 14})
        rows = excursion()
        middle = dict(sample(100_550), build_sha="B")
        report = local.replay_rows(past() + rows[:6] + [middle] + rows[6:], self.config, build="A")
        self.assertEqual(report["paper"]["SESSION_CHANGE"], 1)
        self.assertEqual(report["paper"]["wins"], 0)

    def test_new_build_and_backwards_clock_both_reset_paper_cooldown(self):
        first = past() + excursion()
        self.assertEqual(self.replay(first + first)["paper"]["wins"], 2)
        second = past() + excursion()
        for row in second:
            row.update(build_sha="B", recorded_ms=row["recorded_ms"] + 45_000)
            for key in ("book_a", "book_b"):
                for clock in ("updated_ms", "received_ms"):
                    row[key][clock] += 45_000
        self.assertEqual(self.replay(first + second)["paper"]["wins"], 2)

    def test_gap_uses_last_valid_pair_and_ignores_compression_and_stale_ticks(self):
        # Last retained snapshot at 96 s, last valid observation at 97.5 s.
        rows = past() + [sample(97_500, mark=True)]
        at_limit = self.replay(rows + [sample(102_500, 100.8)])
        self.assertEqual(at_limit["directions"]["candidate"], 1)
        stale = sample(100_000, mark=True)
        stale["book_a"]["received_ms"] = 99_000
        missed = self.replay(rows + [stale, sample(102_501, 100.8)])
        self.assertEqual(missed["snapshots"]["history_gap"], 1)
        self.assertEqual(missed["directions"], {"history": 2})

    def test_future_specification_and_regressing_book_are_rejected(self):
        row = sample(100_000, 100.8)
        row["spec_a"]["fetched_ms"] = 100_001
        self.assertEqual(self.replay([row])["directions"], {"future_specification": 2})
        row = sample(100_100, 100.8)
        row["book_a"]["updated_ms"] = 99_979
        report = self.replay([sample(100_000), row])
        self.assertEqual(report["snapshots"]["clock_regression"], 1)

    def test_confirmation_requires_a_real_unwind_improvement(self):
        rows = [sample(100_000 + i * 100, 100.8) for i in range(8)]
        report = self.replay(past() + rows)
        self.assertEqual(report["directions"]["candidate"], 8)
        self.assertFalse(report["recent_paper"])

    def test_unknown_metadata_requires_explicit_estimates_and_known_blackout_wins(self):
        row = sample(100_000, 100.8)
        del row["fee_a_updated_ms"], row["funding_a"]
        self.assertEqual(self.replay([row])["directions"], {"fee_freshness": 2})
        config = local.model(self.profile, (.0005, .0006))
        self.assertEqual(local.metadata(row, config, False)[0], "funding_unavailable")
        self.assertEqual(local.metadata(row, config, True), (None, True))
        row["funding_b"]["next_ts"] = 100_001
        self.assertEqual(local.metadata(row, config, True)[0], "funding_blackout")
        row["recorded_ms"] = 3_599_999
        self.assertEqual(local.metadata(row, config, True)[0], "unknown_near_funding")

    def test_rejects_stale_clocks_invalid_limits_and_inadequate_depth(self):
        row = sample(100_000, 100.8)
        row["book_b"]["received_ms"] = 100_001
        self.assertEqual(self.replay([row])["snapshots"]["book_clock"], 1)
        row["book_b"]["received_ms"] = 99_500
        self.assertEqual(self.replay([row])["snapshots"]["book_skew"], 1)
        row = sample(100_000, 100.8)
        row["book_a"]["bids"] = [[100.8, .2]]
        self.assertEqual(local.price(local.directional_row(row, True), self.config)[1], "reserve_depth")
        row["book_a"]["bids"] = [[100.799, 2]]
        self.assertEqual(local.price(local.directional_row(row, True), self.config)[1], "ioc_limits")
        row["book_a"]["bids"] = [[100.8, 2]]
        row["book_a"]["asks"] = [[100.92, 2]]
        self.assertEqual(local.price(local.directional_row(row, True), self.config)[1], "hard_stop")

    def test_cli_reads_a_shadow_copy_without_writes(self):
        with tempfile.TemporaryDirectory() as work:
            db, config = Path(work) / "shadow-books.db", Path(work) / "status.json"
            config.write_text(json.dumps({"profile": self.profile}))
            with contextlib.closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("CREATE TABLE book_samples(id INTEGER PRIMARY KEY, snapshot TEXT)")
                conn.executemany("INSERT INTO book_samples(snapshot) VALUES(?)",
                                 [(json.dumps(x),) for x in past() + excursion()])
            before = db.read_bytes()
            with contextlib.redirect_stdout(io.StringIO()) as out:
                local.main([str(db), "--profile-json", str(config), "--build", "A"])
            self.assertEqual(json.loads(out.getvalue())["paper"]["wins"], 1)
            self.assertEqual(before, db.read_bytes())


if __name__ == "__main__":
    unittest.main()
