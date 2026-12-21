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
                patch.object(watch.DiscoveryL1, "poll") as poll, \
                patch.object(watch, "read_tail", return_value=(640, [row] * 640, 0)):
            analysis.return_value.forward.open = {"example": True}
            watch.cycle(self.out, self.out, 0, "test")
            analysis.return_value.forward.advance.assert_not_called()
            poll.assert_not_called()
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

    def test_discovery_only_polls_idle_batches_after_profile_and_build_start(self):
        first = dict(trades=[], verified_count=0, wins=0, unresolved_count=0, clean=True, net_usdt=0)
        final = dict(first, verified_count=2, wins=2, net_usdt=0.1)
        def batch(stamp, build="one"):
            raw = json.loads(self.push(stamp))
            raw.update(capture_reason="outcome_followup", build_sha=build)
            return [dict(snapshot=json.dumps(raw))]

        old, new = dict(enabled=True, min_entry_spread=1), dict(enabled=True, min_entry_spread=2)
        reads = [(0, [], 0), (1, batch(99_900), 0), (2, batch(101_500), 3),
                 (3, batch(105_500, "two"), 0), (4, batch(129_900, "two"), 0)]
        with patch.object(watch, "now_ms", side_effect=[100_000, 100_000, 102_000, 104_000,
                                                         106_000, 130_000, 160_000]), \
                patch.object(watch.time, "sleep") as pause, patch.object(watch, "report"), \
                patch.object(watch, "rolling_record"), patch.object(watch, "profile", side_effect=[old, new, new]), \
                patch.object(watch, "readonly", side_effect=lambda _: sqlite3.connect(":memory:")), \
                patch.object(watch.arb_verified, "summary", side_effect=[first, first, final]), \
                patch.object(watch.DiscoveryL1, "poll") as poll, \
                patch.object(watch, "read_tail", side_effect=reads):
            watch.cycle(self.out, self.out, 0, "test")
        self.assertEqual([call.args for call in poll.call_args_list], [
            (self.out / "vps-api.db", old, 100_000),
            (self.out / "vps-api.db", old, 105_500),
            (self.out / "vps-api.db", new, 130_000)])
        self.assertEqual([call.args[0] for call in pause.call_args_list], [2] * len(reads))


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

    def test_funding_route_keeps_one_complete_quote_below_ema_threshold(self):
        f = fixtures.ReplayParityTests()
        f.setUp()
        f.funding_snapshot()
        cfg = dict(f.profile, enabled=True, disabled_exchanges=[])
        a = watch.Analysis()
        row = dict(f.sample, capture_reason="discovery")
        row["funding_b"]["rate"] = -0.0065
        a.sample(row, cfg)
        best, = a.snapshot()["funding_routes"]
        self.assertEqual(best["reason"], "funding_liquidation_budget")
        self.assertEqual(best["priced"], 1)
        self.assertLess(best["budget_pct"], 0)
        self.assertAlmostEqual(best["budget_pct"], best["unwind_pct"] + best["credit_pct"]
                               - watch.replay.FUNDING_MIN_PROFIT_PCT)
        stale = self.next_books(row)
        stale["funding_b"]["rate"] = -0.01
        stale["book_a"]["received_ms"] -= 1_000
        a.sample(stale, cfg)
        a.sample(dict(row, capture_reason="unstable_l1_nomination"), cfg)
        route, = a.snapshot()["funding_routes"]
        self.assertEqual(route, dict(best, count=2, reasons={"funding_liquidation_budget": 1,
                                                           "book_freshness": 1}))
        self.assertEqual(best["reasons"], {"funding_liquidation_budget": 1})
        self.assertFalse(a.forward.open)
        self.assertEqual(a.counters["funding/eligible"], 0)
        a.sample(dict(row, build_sha="new", funding_b=None), cfg)
        self.assertEqual(a.snapshot()["funding_routes"], [])

    def test_funding_examples_bound_memory_and_separate_settlements(self):
        a = watch.Analysis()
        sp = dict(pair="TESTUSDT", direction="binance>kucoin")
        for n in range(300):
            a.record_funding_check(sp, "book_skew", n, dict(settlement_ms=n+100_000, edge_pct=.31))
        self.assertEqual(len(a.funding_routes), 256)
        report = json.loads(json.dumps(a.snapshot(), allow_nan=False))
        self.assertEqual([x["settlement_ms"] for x in report["funding_routes"]],
                         list(range(100_299, 100_287, -1)))
        self.assertNotIn("budget_pct", report["funding_routes"][0])
        self.assertEqual(report["funding_routes"][0]["priced"], 0)

    def test_trial_flags_insufficient_fee_lifetime_without_rejecting_or_repricing(self):
        row = self.next_books(self.samples[0], 4_000_000)
        now = row["recorded_ms"]
        row.update(fee_a_updated_ms=now, fee_b_updated_ms=now - 2_990_000)
        for leg in "ab":
            row["spec_" + leg]["fetched_ms"] = now
            row["funding_" + leg] = {"next_ts": now + 700_000, "rate": 0}
        event, reason = watch.trial_event(row, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertFalse(event["estimated_metadata"])
        row["fee_b_updated_ms"] -= 1
        estimated, reason = watch.trial_event(row, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertEqual(estimated, dict(event, estimated_metadata=True))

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

    def test_profile_waits_for_limits_only_on_the_confirmation_snapshot(self):
        fixture = fixtures.ReplayParityTests()
        fixture.setUp()
        rows = fixture._vwap_confirmation_samples()
        profile = dict(self.profile, **fixture.profile)
        key = ("profile", "TESTUSDT")
        for failed in (False, True):
            with self.subTest(failed=failed):
                analysis = watch.Analysis()
                samples = rows[:2] + [self.next_books(rows[1], 250) if failed else rows[2]]
                for row in samples:
                    analysis.sample(dict(row, capture_reason="discovery"), profile)
                self.assertEqual(analysis.counters["profile/ioc_hard_stop"], 3 if failed else 2)
                self.assertFalse(any(k[:2] == key for k in analysis.forward.pending))
                self.assertEqual(key in analysis.forward.open, not failed)
                if failed:
                    analysis.sample(dict(self.next_books(rows[2], 90), capture_reason="discovery"), profile)
                    self.assertNotIn(key, analysis.forward.open)

    def test_l1_stop_or_missing_ticker_prevents_a_confirmed_paper_win(self):
        fixture = fixtures.ReplayParityTests()
        fixture.setUp()
        rows = fixture._l1_exit_samples()
        profile = fixture.profile
        key = ("profile", "TESTUSDT")
        for kind, expected in (("discovery", "L1_HARD_STOP"),
                               ("unstable_l1_nomination", "L1_UNAVAILABLE"),
                               ("outcome_followup", "L1_UNAVAILABLE"),
                               (None, "TP")):
            with self.subTest(kind=kind):
                f = watch.Forward()
                for row in rows[:6]:
                    event, _ = watch.replay.evaluate(row, profile)
                    f.consider("profile", row, event, profile)
                f.mark(rows[6])
                pos = f.open[key]
                self.assertFalse(pos["pending_fill"])
                if kind:
                    gap = dict(rows[7], capture_reason=kind)
                    if kind != "discovery":
                        gap["nomination_ms"] = 100_000
                    if kind == "outcome_followup":
                        gap["spread"] = {k: gap["spread"][k] for k in ("pair", "exchangeA", "exchangeB")}
                    if kind == "discovery":
                        mark = watch.replay.l1_exit_guard(pos["entry"], gap, 0.4, {})
                        self.assertAlmostEqual(mark[1], -0.6038903704)
                    f.mark(gap)
                for row in rows[8:]:
                    f.mark(row)
                trade, = f.closed
                self.assertEqual(trade["outcome"], expected)
                if kind is None:
                    self.assertAlmostEqual(trade["net_usdt"], 0.015241824)
                else:
                    self.assertIsNone(trade["net_usdt"])
                    self.assertEqual(trade["end_ms"], 101_160)
                    self.assertEqual(f.totals["profile"], dict(
                        wins=0, losses=0, net_usdt=0, incomplete=1, **{expected: 1}))
                    self.assertEqual(f.cooldown[key], 101_160 + 1_800_000)

    def test_forward_and_replay_stop_at_same_ioc_loss_on_smaller_leg(self):
        fixture = fixtures.ReplayParityTests()
        fixture.setUp()
        rows = fixture._l1_exit_samples()
        profile = fixture.profile
        for full_book in (True, False):
            with self.subTest(full_book=full_book):
                f = watch.Forward()
                for row in rows[:6]:
                    event, _ = watch.replay.evaluate(row, profile)
                    f.consider("profile", row, event, profile)
                f.mark(rows[6])
                entry = f.open["profile", "TESTUSDT"]["entry"]
                row = copy.deepcopy(rows[7])
                if full_book:
                    row["spread"].update(askA=0.10131, bidA=0.10130, sourceMsB=row["recorded_ms"])
                    row["book_b"].update(updated_ms=row["recorded_ms"],
                                         received_ms=row["recorded_ms"])
                    row["book_a"].update(bids=[[0.10130, 500]],
                                         asks=[[0.10131, 58], [0.10137, 1]])
                else:
                    row["spread"].update(askA=0.10137, bidA=0.10136)
                replayed = watch.replay.simulate_exit([row], entry, profile)
                f.mark(row)
                trade, = f.closed
                self.assertAlmostEqual(trade["stop_pct"], -0.4011334333)
                self.assertEqual(trade["stop_pct"], replayed["stop_pct"])
                if full_book:
                    self.assertEqual(trade["outcome"], "HARD_STOP")
                    self.assertEqual(replayed["outcome"], "HARD_STOP")
                    self.assertAlmostEqual(replayed["worst_exit_net_pct"], -0.3963792593)
                    self.assertAlmostEqual(trade["net_usdt"], -0.023678706)
                else:
                    self.assertEqual(trade["outcome"], "L1_HARD_STOP")
                    self.assertEqual(replayed["unresolved_reason"], "l1_hard_stop")
                    self.assertAlmostEqual(replayed["l1_stop_net_pct"], -0.3963792593)
                    self.assertIsNone(trade["net_usdt"])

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

    def test_new_fee_at_confirmation_requires_a_fresh_market_window(self):
        a = watch.Analysis()
        for i, row in enumerate(self.samples[:6]):
            row.update(capture_reason="discovery", fee_a=0.0005 if i < 5 else 0.00049)
            a.sample(row, self.profile)
        self.assertFalse(a.forward.open)
        for delta in (100, 200, 300, 400, 500):
            a.sample(self.next_books(self.samples[5], delta), self.profile)
        trade = a.forward.open["ema_next", "TESTUSDT"]
        self.assertEqual(trade["entry"]["recorded_ms"], self.samples[5]["recorded_ms"] + 500)
        self.assertEqual(trade["entry"]["fee_a"], 0.00049)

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

    def test_entry_prices_must_still_coexist_when_second_venue_updates(self):
        for change in ("price", "size"):
            with self.subTest(change=change):
                a = self.next_quote_analysis()
                first = copy.deepcopy(self.samples[6])
                first["book_b"] = self.samples[5]["book_b"]
                a.sample(first, self.profile)
                second = copy.deepcopy(self.samples[7])
                if change == "price":
                    second["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
                else:
                    second["book_a"]["bids"][0][1] = 1e-6
                    second["book_a"]["bids"] = second["book_a"]["bids"][:1]
                a.sample(second, self.profile)
                for lane in ("ema_next", "tight_next"):
                    self.assertNotIn((lane, "TESTUSDT"), a.forward.open)
                    totals = a.forward.totals[lane]
                    self.assertEqual(totals["ENTRY_NOT_JOINT"], 1)
                    self.assertEqual(totals["net_usdt"], 0)

    def test_exit_prices_seen_separately_cannot_confirm_profit(self):
        a = self.next_quote_analysis()
        a.sample(self.samples[6], self.profile)
        target = copy.deepcopy(self.samples[7])
        target["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(target, self.profile)
        first = self.next_books(target)
        first["book_a"] = target["book_a"]
        a.sample(first, self.profile)
        second = self.next_books(target, 200)
        second["book_b"].update(bids=[[99, 2]], asks=[[99.01, 2]])
        a.sample(second, self.profile)
        for lane in ("ema_next", "tight_next"):
            totals = a.forward.totals[lane]
            self.assertEqual(totals["wins"], 0)
            self.assertEqual(totals["EXIT_NOT_JOINT"], 1)
            self.assertEqual(totals["net_usdt"], 0)

    def test_confirmation_detects_rollback_from_intermediate_update(self):
        for clock in ("updated_ms", "received_ms"):
            with self.subTest(clock=clock):
                a = self.next_quote_analysis()
                decision = self.samples[5]
                for elapsed in (80, 160):
                    partial = self.next_books(decision, elapsed)
                    partial["book_b"] = decision["book_b"]
                    a.sample(partial, self.profile)
                second = self.next_books(decision, 230)
                second["book_a"][clock] = decision["book_a"][clock] + 120
                a.sample(second, self.profile)
                self.assertEqual(a.forward.totals["ema_next"]["NO_ENTRY_QUOTE"], 1)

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
        self.assertEqual(a.counters["profile_l1/unknown/book_freshness"], 1)
        self.assertEqual(a.counters["profile_l1/unknown/fee_freshness"], 1)
        self.assertEqual(a.snapshot()["execution"][0]["quantity"], 1)
        self.assertFalse(a.forward.open)

    def test_profile_rejections_keep_their_independent_l1_budget(self):
        a = watch.Analysis()
        for i, baseline in enumerate((0.2, 1.0, 0.2, 0.2)):
            row = self.depth_sample(100 * i, baseline)
            if i == 2:
                row["spread"]["has_structural_spread"] = False
            if i == 3:
                row["book_a"]["received_ms"] -= 450
            else:
                row["book_a"]["updated_ms"] = 0
            a.sample(row, self.profile)
        counts = a.snapshot()["counts"]
        self.assertEqual(counts["profile/book_freshness"], 3)
        self.assertEqual(counts["profile/book_skew"], 1)
        self.assertEqual(counts["profile_l1/above/book_skew"], 1)
        for group in ("above", "insufficient", "unknown"):
            self.assertEqual(counts[f"profile_l1/{group}/book_freshness"], 1)
        self.assertEqual(counts["l1/reached"], 2)
        self.assertEqual(counts["l1/below"], 1)
        self.assertEqual(counts["l1/unstable"], 1)
        a.sample(dict(row, build_sha="next", capture_reason="outcome_followup"), self.profile)
        self.assertFalse(any(k.startswith("profile_l1/") for k in a.counters))

    def test_l1_groups_require_both_live_quotes_and_confirmed_fees(self):
        row = self.depth_sample(baseline=0.2)
        now = row["recorded_ms"]
        self.assertEqual(watch.profile_l1_group(row, self.profile, 0), "insufficient")
        for leg in "ab":
            for change in ("missing", "expired", "future", "override", "undated", "old", "no_rate"):
                with self.subTest(leg=leg, change=change):
                    a = watch.Analysis()
                    sample = copy.deepcopy(row)
                    sample["book_a"]["updated_ms"] = 0
                    config = dict(self.profile)
                    if change == "override":
                        config["fee_overrides"] = {sample["spread"]["exchange" + leg.upper()]: 0.0004}
                    elif change in ("undated", "old"):
                        sample["spread"]["sourceMs" + leg.upper()] = None if change == "undated" else now - 2000
                    elif change == "no_rate":
                        sample.pop("fee_" + leg)
                    else:
                        sample["fee_" + leg + "_updated_ms"] = dict(
                            missing=None, expired=1, future=now + 1)[change]
                        if change == "expired":
                            sample["recorded_ms"] = 3_000_000
                            sample["spread"].update(sourceMsA=3_000_000, sourceMsB=3_000_000)
                    a.sample(sample, config)
                    self.assertEqual(a.counters["profile_l1/unknown/book_freshness"], 1)
                    self.assertEqual(a.counters["profile_l1/above/book_freshness"], 0)
                    self.assertEqual(a.counters["l1/no_estimate" if change == "no_rate" else "l1/reached"], 1)

    def test_l1_hurdle_reserves_the_short_fee_for_each_direction(self):
        config = dict(self.profile, min_entry_spread=1, min_structural_deviation=0.35)
        row = dict(self.samples[0], capture_reason="discovery", fee_a=0.0005, fee_b=0.0006)
        for direction, hurdle in (("binance>kucoin", 1.398297), ("kucoin>binance", 1.3985764)):
            with self.subTest(direction=direction):
                a = watch.Analysis()
                row["spread"].update(direction=direction, has_structural_spread=True,
                                     structural_spread=0.7469, spread=1.3970)
                a.economics(row, config)
                best, = a.snapshot()["nearest"]
                self.assertAlmostEqual(best["hurdle_pct"], hurdle)
                self.assertAlmostEqual(best["delta_pct"], 1.3970 - hurdle)
                self.assertEqual(a.counters["l1/below"], 1)
                self.assertEqual(a.counters["l1/reached"], 0)
                self.assertFalse(a.execution)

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

    def test_discovery_uses_the_profile_and_peak_without_touching_book_results(self):
        a = watch.Analysis()
        config = dict(self.profile, min_entry_spread=1, disabled_exchanges=["gate"])
        a.sample(dict(self.samples[0], capture_reason="outcome_followup", build_sha="one"), config)
        before = a.snapshot()
        row = dict(self.samples[0]["spread"], pair="ZKPUSDT", spread=1.0079,
                   structural_verified=False, volA=1_190_000)
        reverse = dict(row, direction="kucoin>binance", structural_verified=True)
        stable = dict(reverse, pair="ABCUSDT", has_structural_spread=True)
        invalid = dict(stable, pair="BADUSDT", structural_max=-2)
        excluded = [dict(row, pair="SMALL", spread=0.99), dict(row, pair="BIG", spread=5.1),
                    dict(row, pair="LOW", volB=499_999), dict(row, pair="LOW2", volA=499_999),
                    dict(row, pair="OTHER", exchangeA="gate", direction="gate>kucoin")]
        for ts, data in (
                (99_999, [dict(row, spread=3)]),
                (100_100, [row, reverse, stable, invalid, *excluded]),
                (100_100, [dict(row, spread=3)]),
                (100_050, [dict(row, spread=4)]),
                (100_200, [dict(row, spread=1.01), dict(row, spread=1.02, structural_spread=0.31)]),
                (100_300, [dict(row, structural_verified=True, has_structural_spread=True)]),
                (100_400, [])):
            a.discovery_l1.observe(dict(ts=ts, data=data), 110_000, 100_500, config, a.started_ms)
        a.discovery_l1.observe(dict(ts=100_600, data=[row]), 110_000, 100_600,
                               dict(config, enabled=False), a.started_ms)
        after = a.snapshot()
        result = after.pop("discovery_l1")
        before.pop("discovery_l1")
        self.assertEqual(after, before)
        self.assertEqual(result["snapshots"], 4)
        self.assertEqual(result["latest_ms"], 100_400)
        self.assertEqual(result["rows"], 6)
        self.assertEqual(result["top"][0], dict(pair="ZKPUSDT", direction="binance>kucoin",
                         spread=1.02, structural_spread=0.31, recorded_ms=100_200,
                         count=3, reason="unverified"))
        self.assertCountEqual([row["reason"] for row in result["top"]],
                              ["unverified", "direction", "stable", "invalid_range"])

    def test_discovery_counts_routes_before_they_reach_the_top_and_resets_per_segment(self):
        for change in ("profile", "build"):
            with self.subTest(change=change):
                a = watch.Analysis()
                base = dict(self.samples[0], capture_reason="outcome_followup", build_sha="one")
                a.sample(base, self.profile)
                rows = [dict(base["spread"], pair=f"P{i}USDT", spread=1 + i * 0.1) for i in range(12)]
                a.discovery_l1.observe(dict(ts=100_100, data=rows), 110_000, 100_500, self.profile, 100_000)
                top = a.snapshot()["discovery_l1"]["top"]
                self.assertEqual(len(top), 10)
                self.assertNotIn("P0USDT", [row["pair"] for row in top])
                a.discovery_l1.observe(dict(ts=100_200, data=[dict(rows[0], spread=3)]),
                                       110_000, 100_500, self.profile, 100_000)
                peak = a.snapshot()["discovery_l1"]["top"][0]
                self.assertEqual((peak["pair"], peak["count"]), ("P0USDT", 2))
                config = dict(self.profile, min_entry_spread=1) if change == "profile" else self.profile
                a.sample(dict(base, recorded_ms=100_600, build_sha="two" if change == "build" else "one"),
                         config)
                self.assertEqual(a.snapshot()["discovery_l1"],
                                 dict(snapshots=0, rows=0, errors=0, latest_ms=None, top=[]))

    def test_discovery_cache_is_read_only_bounded_and_isolates_failures(self):
        cache = watch.DiscoveryL1()
        with tempfile.TemporaryDirectory() as tmp, patch.object(watch, "now_ms", return_value=105_000):
            path = Path(tmp) / "vps-api.db"
            cache.poll(path, self.profile, 100_000)
            self.assertFalse(path.exists())
            good = dict(ts=104_000, data=[self.samples[0]["spread"]])
            with watch.closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE server_cache(key TEXT PRIMARY KEY, value TEXT, expires_at INTEGER)")
                for payload, expiry in (("{", 110_000), (" " * 1048576 + "{}", 110_000),
                                        (json.dumps(dict(good, ts=101_999)), 110_000),
                                        (json.dumps(dict(good, ts=105_001)), 110_000),
                                        (json.dumps(good), 105_000),
                                        (json.dumps(dict(good, data=[{}])), 110_000),
                                        (json.dumps(good), 110_000)):
                    db.execute("INSERT OR REPLACE INTO server_cache VALUES('snapshot',?,?)", (payload, expiry))
                    db.commit()
                    cache.poll(path, self.profile, 100_000)
                with patch.object(watch.sqlite3, "connect", wraps=sqlite3.connect) as connect:
                    cache.poll(path, self.profile, 100_000)
                    self.assertEqual(connect.call_count, 1)
                    self.assertIn("mode=ro", connect.call_args.args[0])
                    self.assertLess(connect.call_args.kwargs["timeout"], 0.1)
        result = cache.snapshot()
        self.assertEqual(result["errors"], 7)
        self.assertEqual(result["snapshots"], 1)
        self.assertEqual(result["rows"], 1)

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

    def test_profile_route_times_use_only_matching_discovery_book_records(self):
        a = watch.Analysis()
        base = dict(self.samples[0], capture_reason="discovery", nomination_ms=None)
        sp = dict(base["spread"], pair="DOSUSDT", structural_verified=False)
        for ms, spread in ((0, 1.1), (102, 1.5), (203, 1.5), (314, 1.2)):
            row = self.next_books(base, ms)
            row["spread"] = dict(sp, spread=spread)
            a.sample(row, self.profile)
        # A peak at the same pair on the separately sampled public ranking
        # cannot change a book timestamp or spread.
        a.discovery_l1.observe(dict(ts=100_202, data=[dict(sp, spread=1.5715)]),
                               110_000, 100_500, self.profile, 100_000)
        for other in (dict(base, spread=dict(sp, direction="kucoin>binance")),
                      dict(base, spread=sp, book_a=dict(base["book_a"], updated_ms=0))):
            a.sample(other, self.profile)
        before = a.snapshot()
        expected = dict(pair="DOSUSDT", direction="binance>kucoin", reason="structural_regime",
                        first_ms=100_000, last_ms=100_314, count=4,
                        peak_ms=100_102, peak_spread_pct=1.5)
        self.assertEqual(before["profile_routes"][0], expected)
        self.assertEqual([(r["direction"], r["reason"], r["count"]) for r in before["profile_routes"]], [
            ("binance>kucoin", "structural_regime", 4), ("kucoin>binance", "structural_regime", 1),
            ("binance>kucoin", "book_freshness", 1)])
        self.assertEqual(before["profile_reasons"][0], dict(pair="DOSUSDT", reason="structural_regime", count=5))
        self.assertEqual(before["discovery_l1"]["top"][0]["recorded_ms"], 100_202)
        for kind in ("unstable_l1_nomination", "low_volume_l1_nomination", "outcome_followup",
                     "discovery", "unknown"):
            a.sample(dict(base, spread=dict(sp, spread=4), capture_reason=kind,
                          nomination_ms=99_950), self.profile)
        for other in (dict(sp, volA=1), dict(sp, volB=1), dict(sp, spread=0.1), dict(sp, spread=6)):
            a.sample(dict(base, spread=other), self.profile)
        self.assertEqual(a.snapshot()["profile_routes"], before["profile_routes"])
        a.sample(dict(base, spread=dict(sp, spread=2)), self.profile)
        self.assertEqual(a.snapshot()["profile_routes"][0]["peak_spread_pct"], 2)
        self.assertEqual(before["profile_routes"][0], expected)

    def test_profile_routes_keep_earlier_peak_before_top_16_and_reset_per_segment(self):
        for change in ("profile", "build"):
            with self.subTest(change=change):
                a = watch.Analysis()
                base = dict(self.samples[0], capture_reason="discovery", nomination_ms=None, build_sha="one")
                for i in range(17):
                    sp = dict(base["spread"], pair=f"P{i}USDT", spread=1.4)
                    a.sample(dict(base, spread=sp), self.profile)
                routes = a.snapshot()["profile_routes"]
                self.assertEqual(len(routes), 16)
                self.assertNotIn("P16USDT", [r["pair"] for r in routes])
                a.sample(dict(self.next_books(base, 123), spread=dict(sp, spread=1.3)), self.profile)
                top = a.snapshot()["profile_routes"][0]
                self.assertEqual((top["pair"], top["count"], top["peak_ms"], top["last_ms"]),
                                 ("P16USDT", 2, 100_000, 100_123))
                config = dict(self.profile, min_entry_spread=1) if change == "profile" else self.profile
                a.sample(dict(base, capture_reason="outcome_followup",
                              build_sha="two" if change == "build" else "one"), config)
                self.assertEqual(a.snapshot()["profile_routes"], [])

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

    def lot_sample(self, delay=0, step=0.01):
        row = self.next_books(self.samples[0], delay)
        now = row["recorded_ms"]
        row.pop("nomination_ms", None)
        row.update(capture_reason="discovery", funding_a=dict(next_ts=3_600_000, rate=0),
                   funding_b=dict(next_ts=3_600_000, rate=0))
        row["spread"].update(has_structural_spread=True, sourceMsA=now - 50, sourceMsB=now - 50)
        # 1.00 passes on average, but its final level violates the price cap.
        row["book_a"]["bids"] = [[101.1, 0.90], [100.6, 2]]
        row["spec_a"]["quantity_step"] = step
        return row

    def test_diagnostic_confirmation_matches_nomination_replay_at_rounded_limits(self):
        fixture = fixtures.ReplayParityTests()
        fixture.setUp()
        rows = fixture._vwap_confirmation_samples()
        profile = dict(self.profile, **fixture.profile)
        for reject_last in (False, True):
            with self.subTest(reject_last=reject_last):
                a = watch.Analysis()
                frozen = dict(rows[0]["spread"], has_structural_spread=False)
                snapshots = rows[:2] + [self.next_books(rows[1], 250) if reject_last else rows[2]]
                samples = [dict(row, spread=frozen, capture_reason="unstable_l1_nomination",
                                nomination_ms=99_990) for row in snapshots]
                for row in samples:
                    a.sample(row, profile)
                report, = watch.replay.summarize_nomination_diagnostics(
                    samples, profile, exit_samples=lambda: iter(samples),
                )
                trade = report["paper_trade"]
                self.assertEqual(trade is None, reject_last)
                self.assertNotIn(("profile", "TESTUSDT"), a.forward.open)
                pos = a.forward.open.get(("no_persistence", "TESTUSDT"))
                self.assertEqual(pos is None, reject_last)
                if pos:
                    self.assertEqual(pos["entry"]["recorded_ms"], trade["entry_ms"])
                    self.assertEqual(trade["entry_ms"], 100_500)
                self.assertEqual(a.counters["paper/ioc_hard_stop"], 3 if reject_last else 2)

    def test_live_ticker_and_nomination_share_one_book_update(self):
        a = watch.Analysis()
        for row in self.samples[:6]:
            live = dict(row["spread"], spread=1.2, has_structural_spread=True,
                        sourceMsA=row["recorded_ms"], sourceMsB=row["recorded_ms"])
            sample = dict(row, live_spread=live, funding_a=dict(next_ts=3_600_000, rate=0),
                          funding_b=dict(next_ts=3_600_000, rate=0))
            a.sample(sample, self.profile)
            self.assertEqual(sample["nomination_ms"], 99_950)
            self.assertEqual(sample["spread"]["spread"], 1.1)
        for key in ("sampled", "batches", "live_nomination", "profile/eligible", "paper/eligible",
                    "ema_next/eligible", "tight_next/eligible", "funding/funding_window"):
            self.assertEqual(a.counters[key], 6, key)
        self.assertEqual(a.pairs["TESTUSDT", "diagnostic_eligible"], 6)
        self.assertEqual(a.snapshot()["profile_routes"][0]["peak_spread_pct"], 1.2)
        for lane in ("profile", "no_persistence", "ema_next", "tight_next"):
            self.assertEqual(a.forward.open[lane, "TESTUSDT"]["entry"]["recorded_ms"], 100_500)

    def test_missing_or_mismatched_live_ticker_breaks_only_discovery_confirmation(self):
        for change in (None, dict(pair="OTHERUSDT"), dict(exchangeA="other"),
                       dict(exchangeB="other"), dict(direction="kucoin>binance")):
            with self.subTest(change=change):
                a = watch.Analysis()
                for n, row in enumerate(self.samples[:6]):
                    live = dict(row["spread"], has_structural_spread=True)
                    if n == 3:
                        live = None if change is None else dict(live, **change)
                    a.sample(dict(row, live_spread=live), self.profile)
                self.assertEqual(a.counters["profile/eligible"], 5)
                self.assertEqual(a.counters["paper/eligible"], 6)
                self.assertEqual(set(a.forward.open), {("no_persistence", "TESTUSDT")})

    def test_new_nomination_restarts_only_its_own_confirmation(self):
        a = watch.Analysis()
        for n, row in enumerate(self.samples[:6]):
            live = dict(row["spread"], has_structural_spread=True)
            a.sample(dict(row, live_spread=live, nomination_ms=99_950 if n < 3 else 100_300),
                     self.profile)
        self.assertIn(("profile", "TESTUSDT"), a.forward.open)
        self.assertNotIn(("no_persistence", "TESTUSDT"), a.forward.open)
        pending = a.forward.pending["no_persistence", "TESTUSDT", "binance>kucoin", 100_300]
        self.assertEqual([e["recorded_ms"] for e in pending], [100_300, 100_400, 100_500])

    def test_live_and_frozen_tickers_have_independent_profile_windows(self):
        for frozen_outside in (True, False):
            with self.subTest(frozen_outside=frozen_outside):
                a = watch.Analysis()
                for row in self.samples[:6]:
                    frozen = row["spread"]
                    live = dict(frozen, has_structural_spread=True)
                    if frozen_outside:
                        frozen = dict(frozen, volB=400_000)
                    else:
                        live["spread"] = 0.1
                    a.sample(dict(row, spread=frozen, live_spread=live), self.profile)
                self.assertEqual(a.counters["profile/eligible"], 6 if frozen_outside else 0)
                self.assertEqual(a.counters["paper/eligible"], 0 if frozen_outside else 6)
                self.assertEqual(("profile", "TESTUSDT") in a.forward.open, frozen_outside)
                self.assertEqual(("no_persistence", "TESTUSDT") in a.forward.open, not frozen_outside)

    def test_mark_uses_current_ticker_for_l1_stop_on_a_retained_route(self):
        fixture = fixtures.ReplayParityTests()
        fixture.setUp()
        rows = fixture._l1_exit_samples()
        profile = dict(self.profile, **fixture.profile)
        a = watch.Analysis()
        frozen = dict(rows[0]["spread"], has_structural_spread=False)
        for row in rows[:8]:
            a.sample(dict(row, capture_reason="unstable_l1_nomination", nomination_ms=99_950,
                          spread=frozen, live_spread=row["spread"]), profile)
        self.assertEqual(a.forward.totals["profile"]["L1_HARD_STOP"], 1)

    def test_smaller_lot_needs_admissible_limits_on_confirmation(self):
        a = watch.Analysis()
        for ms in (0, 250):
            row = self.lot_sample(ms)
            row["book_a"]["bids"][0][1] = 0.85
            a.sample(row, self.profile)
        self.assertFalse(a.snapshot()["lot_trials"])
        self.assertEqual(a.counters["min_lot/ioc_entry_budget"], 2)
        # Cover 0.86 at the best bid without widening the VWAP spread.
        last = self.lot_sample(500)
        last["book_a"]["bids"][0][0] = 101.09
        last["spread"].update(bidA=101.09, spread=1.09)
        a.sample(last, self.profile)
        self.assertIn(("min_lot", "TESTUSDT"), a.forward.open)
        self.assertNotIn(("profile", "TESTUSDT"), a.forward.open)
        self.assertEqual(a.counters["min_lot/eligible"], 1)

    def test_minimum_lot_has_its_own_confirmation_and_cannot_change_profile_or_ledger(self):
        a = watch.Analysis()
        for ms in (0, 250, 500):
            a.sample(self.lot_sample(ms), self.profile)
        self.assertEqual(a.counters["profile/ioc_entry_budget"], 3)
        self.assertEqual(a.counters["profile/eligible"], 0)
        self.assertEqual(a.counters["min_lot/eligible"], 3)
        result, = a.snapshot()["lot_trials"]
        self.assertEqual(result["default_quantity"], 1.0)
        self.assertAlmostEqual(result["quantity"], 0.86)
        self.assertEqual(result["reason"], "ioc_entry_budget")
        self.assertAlmostEqual(result["gross_pct"], 1.1)
        self.assertEqual(result["recorded_ms"], 100_500)
        pos = a.forward.open["min_lot", "TESTUSDT"]
        self.assertTrue(pos["pending_fill"])
        self.assertNotIn(("profile", "TESTUSDT"), a.forward.open)
        self.assertEqual(self.profile["notional_usdt"], 101.1)
        self.assertNotIn("ledger", a.snapshot())
        a.sample(dict(self.lot_sample(600), build_sha="next", capture_reason="outcome_followup"),
                 self.profile)
        self.assertFalse(a.snapshot()["lot_trials"])
        self.assertFalse(a.forward.open)
        self.assertFalse(a.counters["min_lot/eligible"])

    def test_smaller_lot_must_persist_and_pass_continuously_for_half_a_second(self):
        a = watch.Analysis()
        for ms in (0, 250):
            a.sample(self.lot_sample(ms), self.profile)
        a.sample(self.lot_sample(500, step=0.1), self.profile)
        key = ("min_lot", "TESTUSDT")
        self.assertNotIn(key, a.forward.open)
        a.sample(self.lot_sample(750, step=0.1), self.profile)
        row = self.lot_sample(1_000, step=0.1)
        row["spread"]["has_structural_spread"] = False
        a.sample(row, self.profile)
        self.assertEqual(a.counters["min_lot/eligible"], 4)
        self.assertNotIn(key, a.forward.open)
        for ms in (1_250, 1_500):
            a.sample(self.lot_sample(ms, step=0.1), self.profile)
            self.assertNotIn(key, a.forward.open)
        a.sample(self.lot_sample(1_750, step=0.1), self.profile)
        self.assertAlmostEqual(a.forward.open[key]["entry"]["quantity"], 0.9)

    def test_minimum_lot_is_never_tried_for_a_nomination_or_an_eligible_standard_lot(self):
        a = watch.Analysis()
        with patch.object(watch.replay, "evaluate_minimum_lot") as minimum:
            a.sample(dict(self.lot_sample(), capture_reason="unstable_l1_nomination"), self.profile)
            row = self.lot_sample(100)
            row["book_a"]["bids"] = [[101.1, 2]]
            a.sample(row, self.profile)
            self.assertEqual(a.counters["profile/eligible"], 1)
            row = self.lot_sample(200)
            row["spread"]["structural_spread"] = 1.1
            a.sample(row, self.profile)
            minimum.assert_not_called()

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

    def depth_sample(self, delay=0, baseline=0.85):
        row = self.lot_sample(delay)
        row["spread"].update(structural_spread=baseline, bidSizeAUsd=777, askSizeBUsd=888)
        row["book_a"].update(requested=True, bids=[[101.1, 0.1], [100.5, 2]])
        row["book_b"].update(requested=True, asks=[[100, 4]])
        return row

    def stop_sample(self, delay=0, move=0.07, reverse=False, baseline=0.2):
        row = self.depth_sample(delay, baseline)
        row["book_a"].update(bids=[[101.1, 2]], asks=[[101.1 + move, 2]])
        row["book_b"].update(asks=[[100, 2]], bids=[[99.99, 2]])
        if reverse:
            row["book_a"], row["book_b"] = row["book_b"], row["book_a"]
            row["spread"].update(direction="kucoin>binance", bidA=99.99, askA=100,
                                 bidB=101.1, askB=101.11)
        return row

    def test_stop_rejections_use_worse_notional_per_direction_and_keep_closest_snapshot(self):
        a = watch.Analysis()
        profile = dict(self.profile, hard_stop_percent=0.4, slippage_percent=0.05)
        for reverse, start in ((False, 0), (True, 500)):
            a.sample(self.stop_sample(start, 0.18, reverse), profile)
            a.sample(self.stop_sample(start + 100, 0.07, reverse, baseline=0.72), profile)
            a.sample(self.stop_sample(start + 200, 0.1, reverse), profile)
            a.sample(self.stop_sample(start + 300, 0.01, reverse), profile)
            a.sample(dict(self.stop_sample(start + 400, 0.07, reverse), fee_a_updated_ms=None), profile)
        snap = a.snapshot()
        self.assertEqual(snap["counts"]["l2/hard_stop_compatibility"], 8)
        self.assertEqual(snap["counts"]["profile/hard_stop_compatibility"], 6)
        self.assertEqual(snap["counts"]["profile/eligible"], 2)
        self.assertEqual(snap["execution"][0]["recorded_ms"], 100000)
        rows = {r["direction"]: r for r in snap["stop_rejections"]}
        self.assertEqual(len(rows), 2)
        # With a 0.08 loss before fees the smaller 100 USDT notional breaches
        # the reserve in either direction. Dividing by 101.1 would pass.
        for direction, ms, fee in (("binance>kucoin", 100100, 0.221129),
                                   ("kucoin>binance", 100600, 0.221357)):
            row = rows[direction]
            self.assertEqual(row["pair"], "TESTUSDT")
            self.assertEqual((row["at_or_below_stop"], row["reserve_only"]), (1, 2))
            self.assertEqual(row["recorded_ms"], ms)
            self.assertGreater(row["required_pct"], 1.05)
            self.assertAlmostEqual(row["stop_net_pct"], -0.08 - fee)
            self.assertAlmostEqual(row["shortfall_pp"], 0.08 + fee - 0.3)
            # Nearest snapshot, with each spread narrowed to its own tick.
            fa, fb = (0.0005, 0.0006) if ms == 100100 else (0.0006, 0.0005)
            self.assertAlmostEqual(row["one_tick_net_pct"], -0.02 - 202.21 * fa - 199.99 * fb)
        a.sample(dict(self.stop_sample(1000), capture_reason="outcome_followup"),
                 dict(profile, slippage_percent=0.04))
        self.assertEqual(a.snapshot()["stop_rejections"], [])

    def test_tick_diagnostic_uses_venue_specific_prices_and_fees(self):
        sample = dict(spec_a=dict(price_tick=0.01), spec_b=dict(price_tick=0.03))
        event = dict(is_a_higher=False, entry_a=100, entry_b=102,
                     fee_a=0.0005, fee_b=0.0006, quantity=7)
        expected = -0.04 - 199.99 * 0.0005 - 204.03 * 0.0006
        self.assertAlmostEqual(watch.one_tick_stop_estimate(event, sample), expected)
        for bad in (None, float("nan"), 0, -0.01, 1e-22, 100):
            sample["spec_a"]["price_tick"] = bad
            self.assertIsNone(watch.one_tick_stop_estimate(event, sample))

    def test_stop_rejection_boundaries_and_budget(self):
        a = watch.Analysis()
        profile = dict(self.profile, hard_stop_percent=0.4, slippage_percent=0.05)
        a.economics(self.depth_sample(baseline=0.2), profile, profile_reason="hard_stop_compatibility")
        self.assertEqual(a.counters["l2/entry_budget"], 1)
        self.assertFalse(a.stop_rejections)
        event, _ = watch.replay.diagnose_nomination_sample(self.stop_sample(), profile)
        floor = -0.4 + 2 * 0.05
        for net in (None, float("nan"), -0.4, floor, floor + 0.0001):
            a.record_stop_rejection(dict(event, initial_stop_net_pct=net), profile)
        row, = a.snapshot()["stop_rejections"]
        self.assertEqual((row["at_or_below_stop"], row["reserve_only"]), (1, 1))
        self.assertEqual((row["stop_pct"], row["floor_pct"]), (-0.4, floor))
        self.assertEqual(row["shortfall_pp"], 0)

    def test_research_keeps_widening_when_substituting_new_prices(self):
        row = self.depth_sample()
        sp = row["spread"]
        sp.update(bidA=101.1, askA=101.11, bidB=99.99, askB=100.0)
        row["book_a"]["asks"] = [[101.13, 2]]
        row["book_b"]["bids"] = [[99.97, 4]]
        before = copy.deepcopy(row)
        with patch.object(watch, "trial_event", return_value=(None, "entry_budget")) as trial:
            watch.Analysis().research(row, self.profile)
        self.assertEqual(before, row)
        self.assertEqual(trial.call_count, 2)
        for call in trial.call_args_list:
            sample = call.args[0]
            updated = sample["spread"]
            extra = 50 * (0.03 / 101.115 + 0.03 / 99.985 - 0.01 / 101.105 - 0.01 / 99.995)
            self.assertAlmostEqual(updated["structural_spread"], sp["structural_spread"] + extra)
            self.assertEqual(watch.replay.extra_close_cross_cost_pct(
                updated, sample["book_a"], sample["book_b"]), 0)

    def test_paired_capacity_tracks_both_marginal_prices_and_caps_at_lot(self):
        capacity = watch.paired_depth_capacity
        self.assertEqual(capacity([[104, 2], [102, 8]], [[100, 4], [101, 8]], 1, 10), 4)
        self.assertEqual(capacity([[104, 4], [102, 8]], [[100, 2], [101, 8]], 1, 10), 4)
        self.assertEqual(capacity([[104, 4]], [[100, 2], [101, 8]], 1, 3), 3)
        self.assertEqual(capacity([[101, 10]], [[100, 20]], 1, 5), 0)
        self.assertEqual(capacity([[0.0505, 10]], [[0.0500, 20]], 1, 5), 0)
        self.assertEqual(capacity([[103, 0], [102, 2]], [[100, 0], [100.5, 5]], 1, 3), 2)
        self.assertIsNone(capacity([[103, 10], [103, 10]], [[100, 5]], 1, 20))
        self.assertIsNone(capacity([[103, 10]], [[100, 5], [99, 7]], 1, 20))
        self.assertIsNone(capacity([], [[100, 5]], 1, 1))

    def test_depth_capacity_below_hurdle_is_diagnostic_only(self):
        a = watch.Analysis()
        row = self.depth_sample()
        sp = row["spread"]
        cost = watch.replay.directional_ioc_break_even_pct(
            *watch.replay.sample_fees(row, self.profile), True, sp["spread"],
        )
        sp["structural_spread"] = sp["spread"] + 0.1216 - cost - self.profile["min_structural_deviation"]
        self.assertFalse(a.economics(row, self.profile))
        result, = a.snapshot()["depth_examples"]
        self.assertAlmostEqual(result["paired_capacity"], 0.1)
        self.assertAlmostEqual(result["delta_pct"], -0.1216)
        self.assertFalse(a.execution)
        self.assertFalse(a.forward.open)

    def test_depth_example_uses_actual_opening_levels_in_either_direction(self):
        for short_a in (True, False):
            with self.subTest(short_a=short_a):
                a = watch.Analysis()
                row = self.depth_sample()
                row.update(fee_a_updated_ms=None, funding_b=None)
                if not short_a:
                    row["book_a"], row["book_b"] = row["book_b"], row["book_a"]
                    row["spread"].update(direction="kucoin>binance", bidA=99.99, askA=100,
                                         bidB=101.1, askB=101.11)
                a.sample(row, self.profile)
                result, = a.snapshot()["depth_examples"]
                self.assertEqual(result["direction"], row["spread"]["direction"])
                self.assertEqual((result["sell_quantity"], result["buy_quantity"]), (0.1, 4))
                self.assertEqual(result["paired_capacity"], 0.1)
                self.assertAlmostEqual(result["sell_vwap"], 100.56)
                self.assertAlmostEqual(result["buy_vwap"], 100)
                self.assertEqual(result["quantity"], 1)
                self.assertAlmostEqual(result["l1_pct"], 1.1)
                self.assertAlmostEqual(result["gross_pct"], 0.56)
                self.assertAlmostEqual(result["hurdle_pct"], 1.1511 if short_a else 1.15132)
                # The opposite ask moved from 101.11 to 101.12 while the bid held.
                extra = 50 * (0.02 / 101.11 - 0.01 / 101.105)
                self.assertAlmostEqual(result["required_pct"], (1.15056 if short_a else 1.150672) + extra)
                event, _ = watch.replay.diagnose_nomination_sample(row, self.profile)
                self.assertAlmostEqual(result["net_pct"], event["initial_liquidation_net_pct"])
                self.assertEqual(a.counters["l1/below"], 1)
                self.assertFalse(any(k.startswith(("l2/", "min_lot/")) for k in a.counters))
                self.assertFalse(a.execution)
                self.assertFalse(a.forward.open)

    def test_depth_example_skips_retained_unsynchronised_and_legacy_data(self):
        for case in ("unstable_l1_nomination", "outcome_followup", "nomination_ms", "unstable",
                     "retained", "missing_clock", "future", "skew", "stale", "source", "thin"):
            with self.subTest(case=case):
                a = watch.Analysis()
                row = self.depth_sample()
                if case in ("unstable_l1_nomination", "outcome_followup"):
                    row["capture_reason"] = case
                elif case == "nomination_ms":
                    row["nomination_ms"] = row["recorded_ms"]
                elif case == "unstable":
                    row["spread"]["has_structural_spread"] = False
                elif case == "retained":
                    row["book_b"]["requested"] = False
                elif case == "missing_clock":
                    del row["book_a"]["received_ms"]
                elif case == "future":
                    row["book_b"]["received_ms"] = row["recorded_ms"] + 1
                elif case == "skew":
                    row["book_b"]["received_ms"] -= 401
                elif case == "stale":
                    row["book_a"]["updated_ms"] -= 751
                elif case == "source":
                    row["spread"]["sourceMsA"] -= 2000
                elif case == "thin":
                    row["book_a"]["bids"] = [[101.1, 0.1]]
                a.sample(row, self.profile)
                self.assertEqual(a.snapshot()["depth_examples"], [])

    def test_depth_example_only_reprices_improvements_and_reuses_reached_quote(self):
        a = watch.Analysis()
        with patch.object(watch.replay, "diagnose_nomination_sample",
                          wraps=watch.replay.diagnose_nomination_sample) as priced:
            self.assertFalse(a.economics(self.depth_sample(baseline=1), self.profile))
            priced.assert_not_called()
            for delay in (100, 200):
                self.assertFalse(a.economics(self.depth_sample(delay), self.profile))
            self.assertEqual(priced.call_count, 1)
            self.assertTrue(a.economics(self.depth_sample(300, baseline=0.2), self.profile))
            self.assertEqual(priced.call_count, 2)
        result, = a.snapshot()["depth_examples"]
        self.assertEqual(result["recorded_ms"], 100_300)
        self.assertEqual(a.counters["l2/entry_budget"], 1)

    def test_depth_examples_are_bounded_and_reset_per_profile_and_build(self):
        for switch in ("build", "profile"):
            a = watch.Analysis()
            for i in range(8):
                row = self.depth_sample(i, baseline=0.89 - i * 0.01)
                row["spread"]["pair"] = f"P{i}USDT"
                a.sample(row, self.profile)
            self.assertEqual(len(a.depth_examples), 6)
            self.assertEqual([x["pair"] for x in a.snapshot()["depth_examples"]],
                             [f"P{i}USDT" for i in range(7, 1, -1)])
            row = self.depth_sample(100, baseline=1)
            if switch == "build":
                row["build_sha"] = "next"
            config = dict(self.profile, min_volume_usd=1) if switch == "profile" else self.profile
            a.sample(row, config)
            self.assertEqual(a.snapshot()["depth_examples"], [])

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
