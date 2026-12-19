import copy
import gzip
import json
from pathlib import Path
import tempfile
import sqlite3
import unittest
from unittest.mock import patch

import arb_watch as watch
import test_replay_opportunities as fixtures


class TradeBookTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.books = watch.TradeBooks(self.out)
        self.trade = dict(id=100, pair="AUSDT", entry_time=100_000, exit_time=None,
                          status="OPEN", accounting="must never be in the archive")
        self.path = self.out / "trade-books" / "100.jsonl.gz"

    def push(self, ms, pair="AUSDT", side="a>b"):
        row = dict(recorded_ms=ms, spread=dict(pair=pair, direction=side),
                   book_a=dict(asks=[[1.23, 4]]), book_b=dict(bids=[[1.25, 4]]))
        raw = json.dumps(row, separators=(",", ":"))
        self.books.observe(row, raw)
        return raw

    def lines(self):
        with gzip.open(self.path, "rt") as f:
            return f.read().splitlines()

    def test_delayed_ledger_keeps_only_the_pair_inside_the_trade_window(self):
        self.push(89_999)
        expected = [self.push(90_000), self.push(94_000), self.push(100_000)]
        self.push(100_100, "BUSDT")
        expected.append(self.push(129_000))
        self.books.save([self.trade])
        self.assertEqual(self.lines(), expected)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        self.trade.update(exit_time=132_000, status="CLOSED")
        expected.extend(self.push(ms) for ms in (132_000, 159_000))
        self.books.save([self.trade])
        expected.append(self.push(162_000))
        self.push(162_001)
        self.push(189_000)
        self.books.save([self.trade])
        self.assertEqual(self.lines(), expected)

    def test_restart_skips_duplicates_but_preserves_a_split_batch(self):
        expected = [self.push(95_000), self.push(100_000)]
        self.books.save([self.trade])
        self.books = watch.TradeBooks(self.out)
        self.push(95_000)
        self.push(100_000)
        expected.append(self.push(100_000, side="b>a"))
        self.push(100_000, side="b>a")
        expected.append(self.push(100_100))
        self.books.save([self.trade])
        self.books.save([self.trade])
        self.assertEqual(self.lines(), expected)

    def test_bounded_memory_compressed_size_and_numeric_retention(self):
        self.push(40_000)
        self.push(90_001)
        self.assertEqual(len(self.books.rows), 1)
        self.books.BUFFER_BYTES = self.books.used + 100
        self.push(99_000)
        self.assertLessEqual(self.books.used, self.books.BUFFER_BYTES)
        self.assertEqual(len(self.books.rows), 1)
        self.books.save([self.trade])
        existing = self.path.read_bytes()
        self.books.FILE_BYTES = len(existing) + 1
        self.push(100_100)
        self.books.save([self.trade])
        self.assertEqual(self.path.read_bytes(), existing)
        self.books.FILE_BYTES = 12 * 1024**2
        self.books.save([dict(self.trade, id=i) for i in range(94, 103)])
        self.assertEqual({p.name for p in self.path.parent.iterdir()},
                         {f"{i}.jsonl.gz" for i in range(95, 103)})

    def test_archive_failure_preserves_previous_members_and_retries(self):
        expected = [self.push(95_000)]
        self.books.save([self.trade])
        expected.append(self.push(100_000))
        with patch.object(watch.gzip, "compress", side_effect=OSError("disk full")):
            self.books.save([self.trade])
        self.assertEqual(self.books.errors, 1)
        self.assertEqual(self.lines(), expected[:1])
        self.books.save([self.trade])
        self.assertEqual(self.lines(), expected)

    def test_full_batch_catches_up_without_timing_out_queued_quotes(self):
        row = dict(snapshot=self.push(90_000))
        first = dict(trades=[], verified_count=0, wins=0, unresolved_count=0,
                     clean=True, net_usdt=0)
        final = dict(first, verified_count=2, wins=2, net_usdt=0.1)
        with patch.object(watch, "now_ms", side_effect=[100_000, 100_000, 130_000]), \
                patch.object(watch.time, "sleep") as pause, patch.object(watch, "report"), \
                patch.object(watch, "rolling_record"), patch.object(watch, "Analysis") as analysis, \
                patch.object(watch, "profile", return_value={"enabled": True}), \
                patch.object(watch, "readonly", side_effect=lambda _: sqlite3.connect(":memory:")), \
                patch.object(watch.arb_verified, "summary", side_effect=[first, final]), \
                patch.object(watch, "read_tail", return_value=(640, [row] * 640, 0)):
            analysis.return_value.forward.open = {"example": True}
            watch.cycle(self.out, self.out, 0, "test")
            analysis.return_value.forward.advance.assert_not_called()
            pause.assert_called_once_with(0.1)

    def test_monitor_uses_only_existing_polls_even_when_the_profile_is_missing(self):
        snapshot = self.push(99_000)
        first = dict(trades=[], verified_count=0, wins=0, unresolved_count=0,
                     clean=True, net_usdt=0)
        final = dict(first, trades=[self.trade], verified_count=2, wins=2, net_usdt=0.1)
        with patch.object(watch, "now_ms", side_effect=[100_000, 100_000, 130_000]), \
                patch.object(watch.time, "sleep"), patch.object(watch, "report"), \
                patch.object(watch, "rolling_record"), patch.object(watch, "profile", side_effect=ValueError), \
                patch.object(watch, "readonly", side_effect=lambda _: sqlite3.connect(":memory:")) as opens, \
                patch.object(watch.arb_verified, "summary", side_effect=[first, final]), \
                patch.object(watch, "read_tail", return_value=(1, [{"snapshot": snapshot}], 0)):
            watch.cycle(self.out, self.out, 0, "test")
        self.assertEqual([call.args[0].name for call in opens.call_args_list],
                         ["real-trader.db", "vps-api.db", "shadow-books.db", "real-trader.db", "vps-api.db"])
        self.assertEqual(self.lines(), [snapshot])


class MonitorTests(unittest.TestCase):
    def setUp(self):
        sample = fixtures.ReplayParityTests()
        sample.setUp()
        self.profile = dict(sample.profile, enabled=True, disabled_exchanges=[],
                            trailing_activation_percent=0.1, trailing_distance_percent=0.1)
        self.samples = sample._paper_samples()
        for row in self.samples[:5]:
            row["book_a"]["asks"] = [[101.12, 2]]

    def next_books(self, row, delay=100):
        follow = copy.deepcopy(row)
        follow["recorded_ms"] += delay
        for key in ("book_a", "book_b"):
            for name in ("received_ms", "updated_ms"):
                follow[key][name] += delay
        return follow

    def test_recent_variant_requires_two_separate_pre_signal_exit_quotes_at_size(self):
        for case in ("sufficient", "thin", "repeated", "late", "stale", "expired"):
            with self.subTest(case=case):
                a = watch.Analysis()
                first = self.next_books(self.samples[0], -12_000)
                first["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
                first["capture_reason"] = "outcome_followup"
                second = self.next_books(first, {"repeated": 1_000, "late": 10_000}.get(case, 3_000))
                if case == "thin":
                    first["book_a"]["asks"] = [[100.01, 0.1]]
                if case == "stale":
                    first["book_a"]["received_ms"] -= 800
                if case == "expired":
                    first = self.next_books(first, -700_000)
                for row in (first, second):
                    a.sample(row, self.profile)
                for row in copy.deepcopy(self.samples[:6]):
                    row["capture_reason"] = "discovery"
                    a.sample(row, self.profile)
                self.assertEqual(a.snapshot()["history_checked"], 2)
                self.assertEqual(a.snapshot()["history_passed"], 2 if case == "sufficient" else 0)
                for lane in ("ema_next", "tight_next"):
                    self.assertIn((lane, "TESTUSDT"), a.forward.open)
                    self.assertEqual((lane + "_recent", "TESTUSDT") in a.forward.open, case == "sufficient")

    def test_require_multiple_real_winners_positive_total_and_clean_accounting(self):
        base = dict(wins=2, verified_count=4, unresolved_count=0, clean=True, net_usdt=0.01)
        self.assertTrue(watch.target_met(base))
        for args in (dict(wins=1), dict(net_usdt=-0.1), dict(unresolved_count=1),
                     dict(clean=False), dict(net_usdt=float("nan")), dict(wins=5)):
            self.assertFalse(watch.target_met({**base, **args}))

    def test_paper_only_first_full_confirmation_and_real_costs(self):
        a = watch.Analysis()
        for row in self.samples[:5]:
            a.sample(row, self.profile)
        self.assertFalse(a.forward.open)
        a.sample(self.samples[5], self.profile)
        self.assertEqual(len(a.forward.open), 1)
        a.sample(self.samples[6], self.profile)
        row = self.samples[-1]
        row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(row, self.profile)
        self.assertFalse(a.forward.closed)
        a.sample(self.next_books(row), self.profile)
        trade, = a.forward.closed
        self.assertEqual(trade["outcome"], "TP")
        self.assertEqual(trade["lane"], "no_persistence")
        self.assertGreater(trade["net_usdt"], 0.0)
        self.assertLess(trade["net_usdt"], 1.08)
        self.assertTrue(trade["estimated_metadata"])
        self.assertFalse(a.forward.open)

    def test_closed_spreads_use_rounded_ioc_prices_and_keep_vwap_in_both_directions(self):
        for short_a in (True, False):
            with self.subTest(short_a=short_a):
                analysis = watch.Analysis()
                rows = copy.deepcopy(self.samples)
                rows[-1]["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
                if not short_a:
                    for row in rows:
                        row["book_a"], row["book_b"] = row["book_b"], row["book_a"]
                        sp = row["spread"]
                        sp["direction"] = "kucoin>binance"
                        sp["bidA"], sp["bidB"] = sp["bidB"], sp["bidA"]
                        sp["askA"], sp["askB"] = sp["askB"], sp["askA"]
                for row in rows[:6]:
                    analysis.sample(row, self.profile)
                analysis.sample(rows[6], self.profile)
                analysis.sample(rows[-1], self.profile)
                analysis.sample(self.next_books(rows[-1]), self.profile)
                trade, = analysis.forward.closed
                self.assertEqual(trade["outcome"], "TP")
                self.assertAlmostEqual(trade["entry_vwap_gross_pct"], 1.1)
                self.assertAlmostEqual(trade["entry_gross_pct"], (101.05 - 100.05) / 100.05 * 100)
                short_fee, long_fee = (0.0005, 0.0006) if short_a else (0.0006, 0.0005)
                fees = (101.05 + 100.01) * short_fee + (100.05 + 99.99) * long_fee
                self.assertAlmostEqual(trade["net_usdt"], trade["quantity"] * (0.98 - fees))

    def test_gap_cannot_turn_into_virtual_winner(self):
        a = watch.Analysis()
        for row in self.samples[:6]:
            a.sample(row, self.profile)
        a.sample(self.samples[6], self.profile)
        row = self.samples[-1]
        row["recorded_ms"] += 2000
        row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(row, self.profile)
        self.assertEqual(a.forward.closed[0]["outcome"], "MISSING_BOOKS")
        self.assertIsNone(a.forward.closed[0]["net_usdt"])
        self.assertEqual(a.forward.totals["no_persistence"]["wins"], 0)

    def test_outcome_followup_is_usable_for_exits_only(self):
        a = watch.Analysis()
        for row in self.samples[:6]:
            a.sample(row, self.profile)
        a.sample(self.samples[6], self.profile)
        row = self.samples[-1]
        row["capture_reason"] = "outcome_followup"
        row["spread"] = {k: row["spread"][k] for k in ("pair", "exchangeA", "exchangeB")}
        row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(row, self.profile)
        a.sample(self.next_books(row), self.profile)
        self.assertEqual(a.forward.closed[0]["outcome"], "TP")
        self.assertEqual(a.counters["outcome_followup"], 2)
        self.assertFalse(a.forward.pending)

    def test_global_gap_counts_use_distinct_batches_and_reset_with_build(self):
        analysis = watch.Analysis()
        base = self.samples[0]
        for offset in (0, 0, 250, 501, 501, 1252):
            analysis.sample(dict(base, recorded_ms=base["recorded_ms"] + offset), self.profile)
        self.assertEqual(analysis.counters["batches"], 4)
        self.assertEqual(analysis.counters["batch_gaps_gt_250ms"], 2)
        self.assertEqual(analysis.counters["batch_gaps_gt_750ms"], 1)
        self.assertEqual(analysis.counters["max_batch_gap_ms"], 751)
        analysis.sample(dict(base, build_sha="next"), self.profile)
        self.assertEqual(analysis.counters["batches"], 1)
        self.assertEqual(analysis.counters["max_batch_gap_ms"], 0)

    def test_build_change_removes_preceding_research_outcomes(self):
        a = watch.Analysis()
        for row in self.samples[:6]:
            a.sample(row, self.profile)
        self.assertTrue(a.forward.open)
        a.forward.totals["old"] = dict(wins=3)
        row = dict(self.samples[6], build_sha="new-build")
        a.sample(row, self.profile)
        self.assertEqual(a.started_ms, row["recorded_ms"])
        self.assertEqual(a.counters["sampled"], 1)
        self.assertFalse(a.forward.open)
        self.assertFalse(a.forward.totals)

    def test_next_quote_requires_both_sides_before_counting_a_paper_exit(self):
        for kind in ("both", "one", "late"):
            a = watch.Analysis()
            rows = copy.deepcopy(self.samples)
            for row in rows:
                row["capture_reason"] = "discovery"
            for row in rows[:6]:
                a.sample(row, self.profile)
            self.assertTrue(a.forward.open["ema_next", "TESTUSDT"]["pending_fill"])
            if kind == "one":
                rows[6]["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
            if kind == "late":
                rows[6]["recorded_ms"] += 151
            a.sample(rows[6], self.profile)
            rows[7]["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
            a.sample(rows[7], self.profile)
            a.sample(self.next_books(rows[7]), self.profile)
            for lane in ("ema_next", "tight_next", "ema_next_converging", "tight_next_converging"):
                totals = a.forward.totals[lane]
                self.assertEqual(totals["wins"], int(kind == "both"))
                if kind != "both":
                    self.assertEqual(totals["ONE_SIDED" if kind == "one" else "NO_ENTRY_QUOTE"], 1)
                    self.assertEqual(totals["net_usdt"], 0)

    def test_crossed_target_disappearing_on_next_quote_is_not_a_paper_win(self):
        for kind in ("missing", "both", "one"):
            with self.subTest(kind=kind):
                a = self.next_quote_analysis()
                a.sample(self.samples[6], self.profile)
                row = self.samples[7]
                row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
                a.sample(row, self.profile)
                self.assertFalse(a.forward.closed)
                follow = self.next_books(row, 251 if kind == "missing" else 100)
                follow["book_a"].update(bids=[[101, 2]], asks=[[101.01, 2]])
                if kind == "both":
                    follow["book_b"].update(bids=[[99, 2]], asks=[[99.01, 2]])
                a.sample(follow, self.profile)
                for lane in ("ema_next", "tight_next", "ema_next_converging", "tight_next_converging"):
                    tally = a.forward.totals[lane]
                    reason = {"missing": "NO_EXIT_QUOTE", "both": "EXIT_MISSED", "one": "EXIT_ONE_SIDED"}[kind]
                    self.assertEqual(tally[reason], 1)
                    self.assertEqual(tally["wins"], 0)
                    self.assertEqual(tally["net_usdt"], 0.0)

    def test_flat_exit_gap_blocks_only_experimental_convergence(self):
        a = watch.Analysis()
        for row in self.samples[:6]:
            row["capture_reason"] = "discovery"
            row["spread"].update(has_structural_spread=True)
            row["book_a"]["asks"] = [[101.11, 2]]
            a.sample(row, self.profile)
        self.assertEqual({key[0] for key in a.forward.open}, {"profile", "no_persistence", "ema_next", "tight_next"})

    def test_opposite_funding_row_does_not_cancel_ema_confirmation(self):
        for missing in (False, True):
            with self.subTest(missing=missing):
                a = watch.Analysis()
                for n, row in enumerate(copy.deepcopy(self.samples[:6])):
                    row.update(capture_reason="discovery", nomination_ms=None)
                    row["spread"].update(has_structural_spread=True)
                    reverse = dict(row, spread=dict(row["spread"], direction="kucoin>binance",
                                                    spread=-1.1))
                    # Two rows of one pass can arrive in either order. If only
                    # the other direction was seen in a pass, restart the run.
                    batch = [reverse] if missing and n == 3 else [row, reverse]
                    if n % 2:
                        batch.reverse()
                    for observation in batch:
                        a.sample(observation, self.profile)
                for lane in ("profile", "no_persistence", "ema_next", "tight_next"):
                    self.assertEqual((lane, "TESTUSDT") in a.forward.open, not missing)

    def next_quote_analysis(self):
        a = watch.Analysis()
        for row in self.samples:
            row["capture_reason"] = "discovery"
        for row in self.samples[:6]:
            a.sample(row, self.profile)
        return a

    def test_unchanged_book_clocks_cannot_produce_a_fill_or_a_win(self):
        for clock in ("updated_ms", "received_ms"):
            with self.subTest(clock=clock):
                a = self.next_quote_analysis()
                for tick in (6, 7):
                    row = copy.deepcopy(self.samples[tick])
                    row["book_a"][clock] = self.samples[5]["book_a"][clock]
                    if tick == 7:
                        row["recorded_ms"] = self.samples[5]["recorded_ms"] + 250
                        row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
                    a.sample(row, self.profile)
                    if tick == 6:
                        self.assertTrue(a.forward.open["ema_next", "TESTUSDT"]["pending_fill"])
                for lane in ("ema_next", "tight_next"):
                    totals = a.forward.totals[lane]
                    self.assertEqual(totals["NO_ENTRY_QUOTE"], 1)
                    self.assertNotIn("ONE_SIDED", totals)
                    self.assertEqual(totals["wins"], 0)

    def test_old_exchange_event_received_after_signal_cannot_confirm_any_lane(self):
        for offset in (-1, 0):
            with self.subTest(offset=offset):
                a = self.next_quote_analysis()
                decision = self.samples[5]["recorded_ms"]
                for tick in (6, 7):
                    row = copy.deepcopy(self.samples[tick])
                    row["book_a"]["updated_ms"] = decision + offset
                    a.sample(row, self.profile)
                a.forward.advance(decision + 251)
                for lane in ("ema_next", "tight_next", "no_persistence"):
                    totals = a.forward.totals[lane]
                    self.assertEqual(totals["NO_ENTRY_QUOTE"], 1)
                    self.assertEqual(totals["wins"], 0)

    def test_late_packet_does_not_replace_first_post_decision_update(self):
        a = self.next_quote_analysis()
        first = copy.deepcopy(self.samples[6])
        first["book_a"]["updated_ms"] = self.samples[5]["recorded_ms"] - 1
        a.sample(first, self.profile)
        self.assertTrue(a.forward.open["ema_next", "TESTUSDT"]["pending_fill"])
        miss = copy.deepcopy(self.samples[7])
        miss["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(miss, self.profile)
        for lane in ("ema_next", "tight_next", "no_persistence"):
            self.assertEqual(a.forward.totals[lane]["ONE_SIDED"], 1)

    def test_pre_decision_exit_packet_or_future_clock_cannot_confirm_profit(self):
        for kind in ("queued", "future_exchange", "future_receipt"):
            with self.subTest(kind=kind):
                a = self.next_quote_analysis()
                a.sample(self.samples[6], self.profile)
                target = copy.deepcopy(self.samples[7])
                target["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
                a.sample(target, self.profile)
                follow = self.next_books(target)
                if kind == "queued":
                    follow["book_a"]["updated_ms"] = target["recorded_ms"] - 1
                else:
                    clock = "updated_ms" if kind == "future_exchange" else "received_ms"
                    follow["book_a"][clock] = follow["recorded_ms"] + 1
                a.sample(follow, self.profile)
                a.forward.advance(target["recorded_ms"] + 251)
                for lane in ("ema_next", "tight_next", "no_persistence"):
                    totals = a.forward.totals[lane]
                    self.assertEqual(totals["NO_EXIT_QUOTE"], 1)
                    self.assertEqual(totals["wins"], 0)
                    self.assertEqual(totals["net_usdt"], 0)

    def test_first_update_per_venue_is_binding_even_if_price_improves(self):
        a = self.next_quote_analysis()
        first = copy.deepcopy(self.samples[6])
        first["book_b"] = self.samples[5]["book_b"]
        first["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(first, self.profile)
        self.assertTrue(a.forward.open["ema_next", "TESTUSDT"]["pending_fill"])
        # A has recovered by the time B first updates. A's initial miss stands.
        a.sample(self.samples[7], self.profile)
        for lane in ("ema_next", "tight_next"):
            totals = a.forward.totals[lane]
            self.assertEqual(totals["ONE_SIDED"], 1)
            self.assertEqual(totals["wins"], 0)

    def test_separate_venue_updates_can_complete_at_250_ms(self):
        a = self.next_quote_analysis()
        first = copy.deepcopy(self.samples[6])
        first["book_b"] = self.samples[5]["book_b"]
        a.sample(first, self.profile)
        second = copy.deepcopy(self.samples[7])
        second["book_a"] = first["book_a"]
        second["recorded_ms"] = self.samples[5]["recorded_ms"] + 250
        second["book_b"]["received_ms"] = second["recorded_ms"]
        a.sample(second, self.profile)
        for lane in ("ema_next", "tight_next"):
            self.assertFalse(a.forward.open[lane, "TESTUSDT"]["pending_fill"])

    def test_book_regression_during_confirmation_cannot_price_a_profit(self):
        a = self.next_quote_analysis()
        first = copy.deepcopy(self.samples[6])
        first["book_b"] = self.samples[5]["book_b"]
        a.sample(first, self.profile)
        second = copy.deepcopy(self.samples[7])
        second["book_a"]["updated_ms"] = self.samples[5]["book_a"]["updated_ms"]
        second["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(second, self.profile)
        for lane in ("ema_next", "tight_next"):
            totals = a.forward.totals[lane]
            self.assertEqual(totals["NO_ENTRY_QUOTE"], 1)
            self.assertEqual(totals["wins"], 0)

    def test_rejection_profile_change_or_build_change_restarts_clock(self):
        for kind in ("profile", "build", "stale", "spread", "volume"):
            a = watch.Analysis()
            for n, row in enumerate(copy.deepcopy(self.samples)):
                p = self.profile.copy()
                if kind == "profile" and n >= 3:
                    p["take_profit_percent"] = 0.2
                if kind == "build" and n >= 3:
                    row["build_sha"] = "next"
                if kind == "stale" and n == 3:
                    row["book_a"]["updated_ms"] -= 3000
                if kind == "spread" and n == 3:
                    row["spread"]["spread"] = 0.1
                if kind == "volume" and n == 3:
                    row["spread"]["volB"] = 100
                a.sample(row, p)
            self.assertFalse(a.forward.open)
            self.assertFalse(a.forward.closed)

    def test_first_post_signal_fill_inside_deadline_grace_is_still_time_stopped(self):
        a = watch.Analysis()
        self.profile.update(max_holding_time_ms=50)
        for row in self.samples[:7]:
            a.sample(row, self.profile)
        trade, = a.forward.closed
        self.assertEqual(trade["outcome"], "TIME_STOP")
        self.assertLess(trade["net_usdt"], 0)

    def test_late_quote_cannot_turn_missed_exit_into_a_profit(self):
        a = watch.Analysis()
        self.profile.update(max_holding_time_ms=150)
        for row in self.samples[:6]:
            a.sample(row, self.profile)
        a.sample(self.samples[6], self.profile)
        row = self.samples[-1]
        row["recorded_ms"] += 250
        row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(row, self.profile)
        trade, = a.forward.closed
        self.assertEqual(trade["outcome"], "NO_DEADLINE_QUOTE")
        self.assertIsNone(trade["net_usdt"])

    def test_l1_hurdle_is_independent_of_missing_fees_and_book_age(self):
        a = watch.Analysis()
        for i, row in enumerate(self.samples[:2]):
            row.update(capture_reason="discovery", fee_a_updated_ms=None)
            row["spread"].update(has_structural_spread=True, structural_spread=1.0 - i)
            if not i:
                row["book_a"]["updated_ms"] = 0
            a.sample(row, self.profile)
        self.assertEqual(a.counters["l1/reached"], 1)
        self.assertEqual(a.counters["l1/below"], 1)
        self.assertEqual(a.counters["profile/book_freshness"], 1)
        self.assertEqual(a.counters["profile/fee_freshness"], 1)
        best, = a.snapshot()["nearest"]
        self.assertAlmostEqual(best["delta_pct"], 0.2)
        self.assertEqual(a.counters["l2/priced"], 1)
        self.assertEqual(a.snapshot()["execution"][0]["quantity"], 1)
        self.assertFalse(a.forward.open)

    def test_missing_history_is_distinct_from_missing_directional_coverage(self):
        a = watch.Analysis()
        for row, verified, covered in zip(self.samples, [False, True, True], [False, False, True]):
            row.update(capture_reason="discovery")
            row["spread"].update(structural_verified=verified, has_structural_spread=covered,
                                 structural_min=0.1, structural_max=0.0)
            a.sample(row, self.profile)
        self.assertEqual(a.counters["l1/unstable"], 3)
        for k in ("unverified", "direction", "invalid_range"):
            self.assertEqual(a.counters["history/" + k], 1)

    def test_diagnostics_cannot_displace_profile_pairs_from_their_ranking(self):
        a = watch.Analysis()
        for i in range(17):
            a.pairs[(f"D{i}USDT", "diagnostic_intra_spread")] = 100 + i
            a.pairs[(f"P{i}USDT", "book_skew")] = 1 + i
        snapshot = a.snapshot()
        self.assertEqual(len(snapshot["reasons"]), 16)
        self.assertTrue(all(r["reason"] == "diagnostic_intra_spread" for r in snapshot["reasons"]))
        self.assertEqual(snapshot["profile_reasons"], [
            dict(pair=f"P{i}USDT", reason="book_skew", count=i + 1) for i in range(16, 0, -1)])
        ledger = dict(verified_count=0, wins=0, losses=0, unresolved_count=0, net_usdt=0.0, trades=[])
        text = watch.render(dict(ledger=ledger, profile_id="test", started_ms=1, as_of_ms=2,
                                 after_id=77, goal_met=False, analysis=snapshot))
        profile, diagnostics = text.split("### Diagnostic observations")
        self.assertIn("P16USDT | book_skew | 17", profile)
        self.assertNotIn("D16USDT", profile)
        self.assertIn("D16USDT | diagnostic_intra_spread | 116", diagnostics)

    def test_book_rejections_distinguish_requested_and_retained_depth(self):
        for first, second, requested, expected in (
                (True, True, True, "both"), (True, False, True, "binance"),
                (False, True, True, "kucoin"), (True, True, False, "not_requested"),
                (False, True, None, "unknown")):
            a = watch.Analysis()
            row = self.samples[0]
            row["capture_reason"] = "discovery"
            for leg in ("a", "b"):
                book = row["book_" + leg]
                book["requested"] = requested
                is_binance = row["spread"]["exchange" + leg.upper()] == "binance"
                bad = first if is_binance else second
                book["updated_ms"] = 0 if bad else row["recorded_ms"]
            a.sample(row, self.profile)
            self.assertEqual(a.counters["profile/book_freshness"], 1)
            self.assertEqual(a.counters["invalid_book/" + expected], 1)

    def test_headline_spread_can_disappear_at_full_size(self):
        a = watch.Analysis()
        row = self.samples[0]
        row.update(capture_reason="discovery")
        row["spread"].update(has_structural_spread=True)
        row["book_a"]["bids"] = [[101.1, 0.1], [100.5, 2]]
        a.sample(row, self.profile)
        result, = a.snapshot()["execution"]
        self.assertEqual(a.counters["l2/entry_budget"], 1)
        self.assertLess(result["delta_pct"], 0)
        self.assertAlmostEqual(result["gross_pct"], 0.56)
        self.assertFalse(a.forward.open)

    def test_source_database_cannot_be_modified(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "shadow.db"
            with sqlite3.connect(src) as db:
                db.execute("CREATE TABLE book_samples(id INTEGER PRIMARY KEY,snapshot TEXT)")
                db.executemany("INSERT INTO book_samples(snapshot) VALUES (?)", [("{}",)] * 3000)
            db.close()
            with watch.closing(watch.readonly(src)) as db:
                with self.assertRaises(sqlite3.OperationalError):
                    db.execute("DELETE FROM book_samples")
                self.assertEqual(watch.read_tail(db, None), (3000, [], 0))
                cursor, rows, skipped = watch.read_tail(db, 0)
                self.assertEqual((cursor, len(rows), skipped), (1240, 640, 600))

    def test_unavailable_schedule_or_paper_result_never_claims_profit(self):
        row = self.samples[0]
        row["funding_a"] = dict(next_ts=row["recorded_ms"] + 60_000)
        self.assertEqual(watch.trial_event(row, self.profile), (None, "funding_blackout"))
        data = watch.Analysis().snapshot()
        data["paper_totals"]["test"] = dict(wins=3, losses=0, incomplete=0, net_usdt=10.0)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            ledger = dict(verified_count=0, wins=0, losses=0, clean=True, unresolved_count=0,
                          net_usdt=0.0, trades=[])
            watch.report(path, dict(ledger=ledger, profile_id="test", started_ms=1, as_of_ms=2,
                                   after_id=77, goal_met=watch.target_met(ledger), analysis=data))
            self.assertFalse((path / "verified-profit.json").exists())
            self.assertFalse(json.loads((path / "status.json").read_text())["goal_met"])
