import copy
import json
from pathlib import Path
import tempfile
import sqlite3
import unittest

import arb_watch as watch
import test_replay_opportunities as fixtures


class MonitorTests(unittest.TestCase):
    def setUp(self):
        sample = fixtures.ReplayParityTests()
        sample.setUp()
        self.profile = dict(sample.profile, enabled=True, disabled_exchanges=[],
                            trailing_activation_percent=0.1, trailing_distance_percent=0.1)
        self.samples = sample._paper_samples()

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
        row = self.samples[-1]
        row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(row, self.profile)
        trade, = a.forward.closed
        self.assertEqual(trade["outcome"], "TP")
        self.assertEqual(trade["lane"], "no_persistence")
        self.assertGreater(trade["net_usdt"], 0.0)
        self.assertLess(trade["net_usdt"], 1.08)
        self.assertTrue(trade["estimated_metadata"])
        self.assertFalse(a.forward.open)

    def test_gap_cannot_turn_into_virtual_winner(self):
        a = watch.Analysis()
        for row in self.samples[:6]:
            a.sample(row, self.profile)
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
        row = self.samples[-1]
        row["capture_reason"] = "outcome_followup"
        row["spread"] = {k: row["spread"][k] for k in ("pair", "exchangeA", "exchangeB")}
        row["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        a.sample(row, self.profile)
        self.assertEqual(a.forward.closed[0]["outcome"], "TP")
        self.assertEqual(a.counters["outcome_followup"], 1)
        self.assertFalse(a.forward.pending)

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
            for lane in ("ema_next", "tight_next"):
                totals = a.forward.totals[lane]
                self.assertEqual(totals["wins"], int(kind == "both"))
                if kind != "both":
                    self.assertEqual(totals["ONE_SIDED" if kind == "one" else "NO_ENTRY_QUOTE"], 1)
                    self.assertEqual(totals["net_usdt"], 0)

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

    def test_late_quote_cannot_turn_missed_exit_into_a_profit(self):
        a = watch.Analysis()
        self.profile.update(max_holding_time_ms=50)
        for row in self.samples[:6]:
            a.sample(row, self.profile)
        row = self.samples[-1]
        row["recorded_ms"] += 150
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
