import copy
import json
from pathlib import Path
from contextlib import closing
import sqlite3
import tempfile
import unittest
from unittest import mock

import replay_opportunities as replay


class ReplayOpportunityTests(unittest.TestCase):
    def test_database_grid_streams_build_filtered_samples_once(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "shadow.db"
            with closing(sqlite3.connect(database)) as db, db:
                db.execute("CREATE TABLE book_samples(id INTEGER PRIMARY KEY, snapshot TEXT NOT NULL)")
                for build in ("old", "new", "new"):
                    db.execute(
                        "INSERT INTO book_samples(snapshot) VALUES(?)",
                        (json.dumps({"build_sha": build}),),
                    )

            seen = []

            def reject(sample, profile):
                seen.append((sample["_replay_index"], profile["label"]))
                return None, "test_rejection"

            profiles = {
                "a": {"label": "a", "max_holding_time_ms": 1_000},
                "b": {"label": "b", "max_holding_time_ms": 1_000},
            }
            with mock.patch.object(replay, "evaluate_for_confirmation", side_effect=reject):
                report = replay.summarize_database_profiles(database, "new", profiles)

            self.assertEqual(seen, [(1, "a"), (1, "b"), (2, "a"), (2, "b")])
            self.assertEqual(report["a"]["samples"], 2)
            self.assertEqual(report["b"]["reasons"], {"test_rejection": 2})

    def test_database_grid_reopens_stream_only_for_confirmed_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "shadow.db"
            with closing(sqlite3.connect(database)) as db, db:
                db.execute("CREATE TABLE book_samples(id INTEGER PRIMARY KEY, snapshot TEXT NOT NULL)")
                for recorded_ms in (1_000, 1_250, 1_500):
                    db.execute(
                        "INSERT INTO book_samples(snapshot) VALUES(?)",
                        (json.dumps({"recorded_ms": recorded_ms}),),
                    )

            route = ("TESTUSDT", "kucoin", "binance", "kucoin>binance")

            def eligible(sample, _profile):
                stamp = sample["recorded_ms"]
                return {
                    "route": route,
                    "quantity": 1.0,
                    "recorded_ms": stamp,
                    "gross_pct": 1.0,
                    "headroom_pct": 0.1,
                    "book_a_updated_ms": stamp,
                    "book_b_updated_ms": stamp,
                }, "eligible"

            def exit_result(samples, entry, _profile):
                self.assertEqual([row["_replay_index"] for row in samples], [0, 1, 2])
                self.assertEqual(entry["recorded_ms"], 1_500)
                return {
                    "outcome": "TP",
                    "exit_ms": 1_500,
                    "net_pct": 0.1,
                    "net_usdt": 0.006,
                    "best_pct": 0.1,
                    "worst_pct": 0.1,
                }

            profile = {"max_holding_time_ms": 1_000}
            with (
                mock.patch.object(replay, "evaluate_for_confirmation", side_effect=eligible),
                mock.patch.object(replay, "simulate_exit", side_effect=exit_result) as simulated,
            ):
                report = replay.summarize_database_profiles(
                    database,
                    None,
                    {"profile": profile},
                )["profile"]

            self.assertEqual(simulated.call_count, 1)
            self.assertEqual(report["confirmed_cycle_outcomes"], {"TP": 1})
            self.assertEqual(report["durable_windows"][0]["samples"], 3)

    def test_quote_requires_full_sorted_depth(self):
        self.assertEqual(replay.quote([[10.0, 1.0], [11.0, 1.0]], 2.0, True)["vwap"], 10.5)
        self.assertIsNone(replay.quote([[10.0, 1.0]], 2.0, True))
        self.assertIsNone(replay.quote([[11.0, 1.0], [10.0, 1.0]], 2.0, True))

    def test_reserve_requires_notional_and_coin_coverage_on_sorted_levels(self):
        bids = [[0.008267, 730], [0.008266, 2899], [0.008265, 1]]
        self.assertAlmostEqual(sum(p * q for p, q in bids[:2]), 29.998044)
        self.assertFalse(replay.covers_reserve(bids[:2], False, 0.008267, 30))
        self.assertTrue(replay.covers_reserve(bids, False, 0.008267, 30))
        self.assertTrue(replay.covers_reserve([[10, 1], [8, 2.5]], False, 10, 30))
        asks = [[10, 1], [20, 1], [21, 1]]
        self.assertFalse(replay.covers_reserve(asks[:2], True, 10, 30))
        self.assertTrue(replay.covers_reserve(asks, True, 10, 30))
        for bad in ([11, 3], [0, 3], [float("nan"), 3], [9, -1], [9, float("inf")], [9, 1e308]):
            with self.subTest(bad=bad):
                self.assertFalse(replay.covers_reserve([[10, 1], bad, [8, 5]], False, 10, 30))
        self.assertFalse(replay.covers_reserve([[10, 1], [9, 3]], True, 10, 30))

    def test_common_grid_matches_both_contract_steps(self):
        self.assertEqual(replay.common_quantity_step(100.0, 1.0), 100.0)
        self.assertEqual(replay.common_quantity_step(0.01, 0.001), 0.01)
        self.assertEqual(replay.lot_size(6.0, 0.0035, 100.0, 1.0, 15.0), 1700.0)

    def test_windows_require_duration_and_separate_routes(self):
        route = ("TESTUSDT", "kucoin", "binance", "binance>kucoin")
        events = [
            {"route": route, "recorded_ms": 1_000},
            {"route": route, "recorded_ms": 2_000},
            {"route": route, "recorded_ms": 10_000},
        ]
        windows = replay.group_windows(events, 5_000)
        self.assertEqual([len(rows) for _, rows in windows], [2, 1])

    def test_break_even_reserves_four_fees_and_slippage_legs(self):
        self.assertAlmostEqual(replay.break_even_pct(0.0006, 0.0005), 0.30)

    def test_short_fee_is_weighted_by_its_notional_with_a_base_floor(self):
        cost = replay.directional_ioc_break_even_pct
        self.assertAlmostEqual(cost(0.0005, 0.0006, True, 2), 0.302)
        self.assertAlmostEqual(cost(0.0005, 0.0006, False, 2), 0.3024)
        self.assertAlmostEqual(cost(0.0006, 0.0005, False, 2), 0.302)
        self.assertAlmostEqual(cost(0.0005, 0.0006, False, -2), 0.30)
        self.assertIsNone(cost(None, 0.0006, False, 2))
        self.assertIsNone(cost(0.0005, 0.0006, True, float("nan")))

    def test_structural_regime_requires_persistent_verified_direction(self):
        stable = {
            "structural_verified": True,
            "has_structural_spread": True,
            "structural_min": 0.1409,
            "structural_max": 4.6924,
        }
        self.assertTrue(replay.directional_structural_regime_is_stable(stable))
        self.assertFalse(replay.directional_structural_regime_is_stable({
            **stable,
            "has_structural_spread": False,
            "structural_min": -5.1507,
        }))
        self.assertFalse(replay.directional_structural_regime_is_stable({
            **stable,
            "structural_max": float("nan"),
        }))

    def test_crossing_cost_reserves_both_internal_spreads(self):
        cost = replay.crossing_cost_pct(True, 101.0, 100.0, 101.2, 99.8)
        self.assertAlmostEqual(cost, 0.4 / 101.0 * 100)

    def test_initial_liquidation_cannot_begin_inside_hard_stop(self):
        immediate = replay.initial_liquidation_net_pct(
            True, 101.0, 100.0, 101.2, 99.8, 1.0, 0.0005, 0.0005
        )
        self.assertLess(immediate, -0.4)
        self.assertLessEqual(
            immediate,
            -0.4 + 2 * 0.05,
        )
        self.assertFalse(
            replay.hard_stop_entry_is_compatible(immediate, 0.4, 0.05)
        )
        self.assertTrue(
            replay.hard_stop_entry_is_compatible(immediate, 0.7, 0.05)
        )

    def test_confirmation_requires_a_non_widening_future_sample(self):
        rows = [
            {"quantity": 1, "recorded_ms": 1_000, "gross_pct": 1.0, "book_a_updated_ms": 990, "book_b_updated_ms": 995},
            {"quantity": 1, "recorded_ms": 1_200, "gross_pct": 1.0, "book_a_updated_ms": 1_190, "book_b_updated_ms": 1_195},
            {"quantity": 1, "recorded_ms": 1_400, "gross_pct": 1.1, "book_a_updated_ms": 1_390, "book_b_updated_ms": 1_395},
            {"quantity": 1, "recorded_ms": 1_500, "gross_pct": 1.1, "book_a_updated_ms": 1_490, "book_b_updated_ms": 1_495},
            {"quantity": 1, "recorded_ms": 1_700, "gross_pct": 1.0, "book_a_updated_ms": 1_690, "book_b_updated_ms": 1_695},
            {"quantity": 1, "recorded_ms": 1_900, "gross_pct": 0.9, "book_a_updated_ms": 1_890, "book_b_updated_ms": 1_895},
            {"quantity": 1, "recorded_ms": 2_000, "gross_pct": 0.9, "book_a_updated_ms": 1_990, "book_b_updated_ms": 1_995},
        ]
        self.assertEqual(replay.confirmed_entry(rows, 500), rows[6])

    def test_same_lot_and_monotone_clocks_for_the_entire_confirmation(self):
        def sample(t, q):
            return dict(recorded_ms=t, gross_pct=1.2, quantity=q,
                        book_a_updated_ms=t-10, book_b_updated_ms=t-5)

        for old, new in ((30, 40), (40, 30)):
            rows = [sample(1000, old), sample(1250, old), sample(1500, new),
                    sample(1750, new), sample(2000, new)]
            self.assertIsNone(replay.confirmed_entry(rows[:4], 500))
            self.assertEqual(replay.confirmed_entry(rows, 500), rows[-1])

        for changes in (dict(book_a_updated_ms=1230), dict(book_b_updated_ms=1235),
                        dict(recorded_ms=1249), dict(quantity=None), dict(quantity=0)):
            rows = [sample(1000, 30), sample(1250, 30), dict(sample(1500, 30), **changes),
                    sample(1700, 30)]
            self.assertIsNone(replay.confirmed_entry(rows, 500))

    def test_confirmation_tracks_fees_and_clocks_by_sell_and_buy_venue(self):
        def sample(t, short_a=True, sell=0.0005, buy=0.0006, sell_ms=None):
            sell_ms = sell_ms if sell_ms is not None else t - 10
            buy_ms = t - 75
            return dict(recorded_ms=t, quantity=3, gross_pct=1.5, is_a_higher=short_a,
                        fee_a=sell if short_a else buy, fee_b=buy if short_a else sell,
                        book_a_updated_ms=sell_ms if short_a else buy_ms,
                        book_b_updated_ms=buy_ms if short_a else sell_ms)

        start = [sample(1000), sample(1250)]
        for change in (dict(sell=0.00049), dict(buy=0.00059),
                       dict(sell=0.0006, buy=0.0005)):
            shifted = [sample(t, False, **change) for t in (1500, 1750, 2000)]
            self.assertIsNone(replay.confirmed_entry(start + shifted[:2], 500))
            self.assertEqual(replay.confirmed_entry(start + shifted, 500), shifted[2])
        # A/B swap alone cannot throw away a valid window, or hide a
        # regression of the seller's book behind the buyer's older clock.
        self.assertEqual(replay.confirmed_entry(start + [sample(1500, False)], 500),
                         sample(1500, False))
        self.assertIsNone(replay.confirmed_entry(start + [sample(1500, False, sell_ms=1220)], 500))

    def test_require_executable_unwind_improvement_without_late_rebound(self):
        def run(gaps, **change):
            rows = [dict(recorded_ms=i*100, gross_pct=2.0, book_a_updated_ms=i*100,
                         book_b_updated_ms=i*100, min_tick=0.01, quantity=1, exit_gap=value)
                    for i, value in enumerate(gaps)]
            rows[3].update(change)
            return replay.confirmed_entry(rows, 500, require_convergence=True)
        shrinking = [2, 2, 2, 1.99, 1.98, 1.99]
        self.assertIsNotNone(run(shrinking))
        self.assertIsNone(run([2, 2, 2, 2, 2, 2]))
        self.assertIsNone(run([2, 2, 2, 1.95, 1.96, 1.99]))
        for changes in (dict(quantity=2), dict(exit_gap=None), dict(min_tick=0.02),
                        dict(min_tick=float("nan")), dict(exit_gap=float("nan"))):
            self.assertIsNone(run(shrinking, **changes))

    def test_confirmation_tracks_estimates_only_in_the_accepted_window(self):
        def sample(ms, estimated=False, **changes):
            row = dict(recorded_ms=ms, gross_pct=1.2, quantity=30,
                       book_a_updated_ms=ms-10, book_b_updated_ms=ms-5,
                       estimated_metadata=estimated)
            return dict(row, **changes)
        for estimate_at in range(3):
            rows = [sample(1000 + 250*i, i == estimate_at) for i in range(3)]
            first, second = replay.scanner_confirmations(
                rows + [sample(t) for t in (1600, 1850, 2100)], 500,
            )
            self.assertTrue(first["estimated_metadata"])
            self.assertFalse(second["estimated_metadata"])
            self.assertEqual(rows[-1]["estimated_metadata"], estimate_at == 2)
        for previous in ([sample(500, True)], [sample(900, True, quantity=5)],
                         [sample(500, True, gross_pct=0.9), sample(750)]):
            confirmed = replay.confirmed_entry(previous + [sample(t) for t in (1000, 1250, 1500)], 500)
            self.assertEqual(confirmed, sample(1500))

    def test_confirmation_rejects_sparse_or_one_sided_book_updates(self):
        sparse = [
            {"quantity": 1, "recorded_ms": 1_000, "gross_pct": 1.0, "book_a_updated_ms": 990, "book_b_updated_ms": 995},
            {"quantity": 1, "recorded_ms": 1_600, "gross_pct": 0.9, "book_a_updated_ms": 1_590, "book_b_updated_ms": 1_595},
        ]
        self.assertIsNone(replay.confirmed_entry(sparse, 500))

        one_sided = [
            {"quantity": 1, "recorded_ms": 1_000, "gross_pct": 1.0, "book_a_updated_ms": 990, "book_b_updated_ms": 995},
            {"quantity": 1, "recorded_ms": 1_200, "gross_pct": 0.9, "book_a_updated_ms": 1_190, "book_b_updated_ms": 995},
            {"quantity": 1, "recorded_ms": 1_400, "gross_pct": 0.9, "book_a_updated_ms": 1_390, "book_b_updated_ms": 995},
            {"quantity": 1, "recorded_ms": 1_600, "gross_pct": 0.9, "book_a_updated_ms": 1_590, "book_b_updated_ms": 995},
        ]
        self.assertIsNone(replay.confirmed_entry(one_sided, 500))

    def test_exit_valuation_includes_all_four_fees(self):
        entry = {
            "route": ("TESTUSDT", "kucoin", "binance", "kucoin>binance"),
            "recorded_ms": 1_000,
            "entry_a": 101.0,
            "entry_b": 100.0,
            "quantity": 1.0,
            "fee_a": 0.001,
            "fee_b": 0.001,
            "is_a_higher": True,
        }
        sample = {
            "recorded_ms": 2_000,
            "spread": {
                "pair": "TESTUSDT",
                "exchangeA": "kucoin",
                "exchangeB": "binance",
            },
            "book_a": {
                "updated_ms": 2_000,
                "bids": [[100.4, 2.0]],
                "asks": [[100.5, 2.0]],
            },
            "book_b": {
                "updated_ms": 2_000,
                "bids": [[100.5, 2.0]],
                "asks": [[100.6, 2.0]],
            },
        }
        value = replay.exit_valuation(entry, sample)
        self.assertAlmostEqual(value["average"]["net_usdt"], 0.598, places=9)

        sample["book_b"]["updated_ms"] = 1_600
        self.assertIsNotNone(replay.exit_valuation(entry, sample))
        sample["book_b"]["updated_ms"] = 1_599
        self.assertIsNone(replay.exit_valuation(entry, sample))

    def _exit_entry(self):
        return {
            "route": ("TESTUSDT", "binance", "kucoin", "binance>kucoin"),
            "recorded_ms": 1_000,
            "entry_a": 100.0,
            "entry_b": 100.0,
            "quantity": 1.0,
            "fee_a": 0.0,
            "fee_b": 0.0,
            "is_a_higher": True,
        }

    def _exit_sample(self, stamp, ask_a, bid_b):
        return {
            "recorded_ms": stamp,
            "spread": {
                "pair": "TESTUSDT",
                "exchangeA": "binance",
                "exchangeB": "kucoin",
            },
            "book_a": {
                "updated_ms": stamp,
                "bids": [[ask_a - 0.1, 2.0]],
                "asks": [[ask_a, 2.0]],
            },
            "book_b": {
                "updated_ms": stamp,
                "bids": [[bid_b, 2.0]],
                "asks": [[bid_b + 0.1, 2.0]],
            },
        }

    def test_trailing_stop_gives_back_from_the_peak(self):
        samples = [
            self._exit_sample(1_100, 100.0, 100.20),
            self._exit_sample(1_200, 100.0, 100.12),
        ]
        profile = {
            "max_holding_time_ms": 10_000,
            "max_book_skew_ms": 250,
            "take_profit_percent": 5.0,
            "hard_stop_percent": 5.0,
            "trailing_activation_percent": 0.1,
            "trailing_distance_percent": 0.05,
        }
        result = replay.simulate_exit(samples, self._exit_entry(), profile)
        self.assertEqual(result["outcome"], "TRAILING_STOP")
        self.assertEqual(result["exit_ms"], 1_200)

    def test_tp_and_trailing_keep_leg_a_when_positive_stop_mark_is_lower(self):
        entry = dict(self._exit_entry(), entry_b=102.0, is_a_higher=False,
                     route=("TESTUSDT", "kucoin", "binance", "binance>kucoin"))
        first = self._exit_sample(1_100, 102, 100.101)
        p = dict(max_holding_time_ms=60_000, max_book_skew_ms=400,
                 take_profit_percent=0.1, hard_stop_percent=0.4,
                 trailing_activation_percent=0.1, trailing_distance_percent=0.05)
        result = replay.simulate_exit([first], entry, p)
        self.assertEqual(result["outcome"], "TP")
        self.assertAlmostEqual(result["net_pct"], 0.101)
        self.assertAlmostEqual(result["stop_pct"], 0.101 / 102 * 100)
        self.assertLess(result["stop_pct"], 0.1)
        second = self._exit_sample(1_200, 102, 100.04)
        result = replay.simulate_exit([first, second], entry, dict(p, take_profit_percent=1))
        self.assertEqual(result["outcome"], "TRAILING_STOP")
        self.assertAlmostEqual(result["best_pct"], 0.101)
        self.assertAlmostEqual(result["net_pct"], 0.04)

    def test_time_stop_is_reported_instead_of_unresolved_when_requested(self):
        samples = [self._exit_sample(1_200, 100.0, 99.99)]
        base = {
            "max_holding_time_ms": 1_000,
            "max_book_skew_ms": 250,
            "take_profit_percent": 5.0,
            "hard_stop_percent": 5.0,
        }
        self.assertEqual(
            replay.simulate_exit(samples, self._exit_entry(), base)["outcome"],
            "UNRESOLVED",
        )
        result = replay.simulate_exit(
            samples, self._exit_entry(), {**base, "time_stop_is_exit": True}
        )
        self.assertEqual(result["outcome"], "TIME_STOP")
        self.assertEqual(result["exit_ms"], 1_200)

    def test_exit_gap_blocks_a_later_profit_and_time_stop_fallback(self):
        profile = dict(max_holding_time_ms=60_000, max_book_skew_ms=400,
                       take_profit_percent=0.1, hard_stop_percent=0.4,
                       time_stop_is_exit=True)
        first = self._exit_sample(1_100, 100.0, 100.01)
        unrelated = self._exit_sample(1_400, 100.0, 100.5)
        unrelated["spread"]["pair"] = "OTHERUSDT"
        thin = self._exit_sample(1_600, 100.0, 100.5)
        thin["book_b"]["bids"][0][1] = 0.1
        stale = self._exit_sample(1_800, 100.0, 100.5)
        stale["book_a"]["updated_ms"] = 1_000
        for gap in (750, 751, 15_000):
            with self.subTest(gap=gap):
                last = self._exit_sample(1_100 + gap, 100.0, 100.5)
                result = replay.simulate_exit([first, unrelated, thin, stale, last],
                                              self._exit_entry(), profile)
                self.assertEqual(result["max_gap_ms"], gap)
                if gap == 750:
                    self.assertEqual(result["outcome"], "TP")
                else:
                    self.assertEqual(result["outcome"], "UNRESOLVED")
                    self.assertEqual(result["unresolved_reason"], "observation_gap")
                    self.assertIsNone(result["exit_ms"])
                    self.assertIsNone(result["net_usdt"])
                    self.assertIsNone(result["net_pct"])
                    self.assertAlmostEqual(result["best_pct"], 0.01)

    def test_take_profit_can_be_bounded_by_entry_headroom(self):
        entry = self._exit_entry()
        entry["headroom_pct"] = 0.1
        samples = [self._exit_sample(1_100, 100.0, 100.09)]
        profile = {
            "max_holding_time_ms": 10_000,
            "max_book_skew_ms": 250,
            "take_profit_percent": 1.0,
            "hard_stop_percent": 5.0,
        }
        self.assertNotEqual(
            replay.simulate_exit(samples, entry, profile)["outcome"], "TP"
        )
        bounded = replay.simulate_exit(
            samples, entry, {**profile, "tp_from_headroom": True}
        )
        self.assertEqual(bounded["outcome"], "TP")

    def test_l1_stop_uses_entry_direction_and_exchange_clocks_only_without_full_l2(self):
        entry = dict(self._exit_entry(), recorded_ms=10_000)
        p = dict(max_holding_time_ms=60_000, max_book_skew_ms=400,
                 take_profit_percent=0.1, hard_stop_percent=0.5)
        row = self._exit_sample(10_500, 100, 100.5)
        row.update(capture_reason="discovery")
        # L1 shows a loss. A full valid exit must still use L2 first.
        row["spread"].update(sourceMsA=10_500, sourceMsB=8_000, askA=100.5, bidB=100)
        self.assertEqual(replay.simulate_exit([row], entry, p)["outcome"], "TP")
        row["book_a"]["asks"][0][1] = 0.1
        # The supervisor compares whole seconds, so even 2500 ms here is fresh.
        self.assertEqual(replay.l1_exit_guard(entry, row, 0.5, {}), ("l1_hard_stop", -0.5))
        self.assertIsNone(replay.l1_exit_guard(entry, row, 0, {}))
        row["spread"]["sourceMsB"] = 7_999
        self.assertIsNone(replay.l1_exit_guard(entry, row, 0.5, {}))
        row["spread"].update(sourceMsB=10_500, pair="OTHERUSDT")
        self.assertIsNone(replay.l1_exit_guard(entry, row, 0.5, {}))

        # Original B is short. The snapshot swaps the venues and direction.
        entry.update(route=("TESTUSDT", "binance", "kucoin", "kucoin>binance"), is_a_higher=False)
        row["spread"].update(exchangeA="kucoin", exchangeB="binance", pair="TESTUSDT",
                             direction="binance>kucoin")
        self.assertEqual(replay.l1_exit_guard(entry, row, 0.5, {}), ("l1_hard_stop", -0.5))
        row["spread"]["exchangeB"] = "other"
        self.assertIsNone(replay.l1_exit_guard(entry, row, 0.5, {}))

    def test_favorable_l1_never_proves_profit_or_renews_l2_coverage(self):
        p = dict(max_holding_time_ms=60_000, max_book_skew_ms=400,
                 take_profit_percent=0.1, hard_stop_percent=0.5)
        row = self._exit_sample(1_500, 100, 100.5)
        row.update(capture_reason="discovery")
        row["spread"].update(sourceMsA=1_500, sourceMsB=1_500, askA=100, bidB=100.5)
        row["book_b"]["bids"][0][1] = 0.1
        last = self._exit_sample(1_751, 100, 100.5)
        result = replay.simulate_exit([row, last], self._exit_entry(), p)
        self.assertEqual(result["unresolved_reason"], "observation_gap")
        self.assertIsNone(result["net_usdt"])
        self.assertIsNone(result["best_pct"])

    def test_full_book_validation_rejects_bad_deeper_level(self):
        book = {
            "updated_ms": 1_000,
            "bids": [[10.0, 1.0], [10.5, 1.0]],
            "asks": [[11.0, 1.0], [12.0, 1.0]],
        }
        self.assertFalse(replay.valid_book(book, 1_000))

    def test_entry_rejects_books_from_different_market_moments(self):
        sample = {
            "recorded_ms": 2_000,
            "spread": {"exchangeA": "binance", "exchangeB": "kucoin"},
            "book_a": {"updated_ms": 2_000, "bids": [[10.0, 1.0]], "asks": [[11.0, 1.0]]},
            "book_b": {"updated_ms": 1_700, "bids": [[10.0, 1.0]], "asks": [[11.0, 1.0]]},
        }
        event, reason = replay.evaluate(sample, {"max_book_skew_ms": 250})
        self.assertIsNone(event)
        self.assertEqual(reason, "book_skew")

    def test_sequential_cycles_do_not_double_count_one_live_pair(self):
        cycles = [
            {"pair": "A", "entry_ms": 1_000, "exit_ms": 5_000, "outcome": "TP"},
            {"pair": "A", "entry_ms": 2_000, "exit_ms": 4_000, "outcome": "TP"},
            {"pair": "B", "entry_ms": 2_000, "exit_ms": 4_000, "outcome": "TP"},
            {"pair": "A", "entry_ms": 66_000, "exit_ms": None, "outcome": "UNRESOLVED"},
        ]
        selected = replay.select_sequential_cycles(cycles, 1_800_000)
        self.assertEqual(
            [(row["pair"], row["entry_ms"]) for row in selected],
            [("A", 1_000), ("B", 2_000), ("A", 66_000)],
        )

    def test_nomination_diagnostics_price_unstable_l1_without_weakening_l2_checks(self):
        sample = {
            "capture_reason": "unstable_l1_nomination",
            "nomination_ms": 1_900,
            "recorded_ms": 2_000,
            "spread": {
                "pair": "TESTUSDT",
                "exchangeA": "kucoin",
                "exchangeB": "binance",
                "direction": "binance>kucoin",
                "spread": 1.0,
                "structural_spread": 0.1,
                "structural_verified": True,
                "has_structural_spread": False,
                "structural_min": -0.2,
                "structural_max": 0.4,
                "volA": 2_000_000.0,
                "volB": 3_000_000.0,
                "askA": 100.0,
                "bidA": 99.8,
                "askB": 101.2,
                "bidB": 101.0,
            },
            "book_a": {
                "updated_ms": 1_990,
                "bids": [[99.8, 2.0]],
                "asks": [[100.0, 2.0]],
            },
            "book_b": {
                "updated_ms": 1_980,
                "bids": [[101.0, 2.0]],
                "asks": [[101.2, 2.0]],
            },
            "spec_a": {
                "fetched_ms": 1_500,
                "min_quantity": 0.01,
                "max_quantity": 100.0,
                "min_notional": 5.0,
                "quantity_step": 0.01,
            },
            "spec_b": {
                "fetched_ms": 1_500,
                "min_quantity": 0.01,
                "max_quantity": 100.0,
                "min_notional": 5.0,
                "quantity_step": 0.01,
            },
            "fee_a": 0.0005,
            "fee_b": 0.0005,
            "fee_a_updated_ms": None,
            "fee_b_updated_ms": None,
        }
        profile = {
            "notional_usdt": 6.0,
            "min_entry_spread": 0.5,
            "max_entry_spread": 5.0,
            "min_structural_deviation": 0.45,
            "min_depth_percent": 500.0,
            "min_volume_usd": 500_000.0,
            "max_intra_spread_pct": 1.0,
            "volume_tolerance_pct": 15.0,
            "hard_stop_percent": 0.4,
            "slippage_percent": 0.05,
            "max_book_skew_ms": 250,
        }
        report = replay.summarize_nomination_diagnostics([sample], profile, 1_000)
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["reasons"], {"priced": 1})
        self.assertEqual(report[0]["priced_samples"], 1)

        self.assertAlmostEqual(report[0]["diagnostic_actual_volume_a_usdt_min"], 6.0)
        self.assertEqual(report[0]["budget_pass_samples"], 1)

        overrides = {**profile, "fee_overrides": {"kucoin": 0.0006}}
        overridden, reason = replay.diagnose_nomination_sample(sample, overrides)
        self.assertEqual(reason, "priced")
        self.assertEqual(overridden["fee_a"], 0.0006)
        self.assertEqual(overridden["fee_b"], 0.0005)
        self.assertAlmostEqual(overridden["required_pct"], 0.851)
        reversed_venues = copy.deepcopy(sample)
        reversed_venues["spread"]["exchangeA"] = "binance"
        reversed_venues["spread"]["exchangeB"] = "kucoin"
        self.assertEqual(replay.sample_fees(reversed_venues, overrides), (0.0005, 0.0006))
        self.assertEqual(report[0]["hard_stop_pass_samples"], 0)
        self.assertEqual(report[0]["both_pass_samples"], 0)
        self.assertAlmostEqual(report[0]["gross_pct_max"], 1.0)
        self.assertAlmostEqual(report[0]["required_pct_max"], 0.831)

        coarse = copy.deepcopy(sample)
        coarse["capture_reason"] = "unstable_l1_nomination"
        coarse["spread"].update({
            "askA": 0.044,
            "bidA": 0.0439,
            "askB": 0.0445,
            "bidB": 0.0444,
        })
        coarse["book_a"] = {
            "updated_ms": 1_990,
            "bids": [[0.0439, 1_000.0]],
            "asks": [[0.044, 1_000.0]],
        }
        coarse["book_b"] = {
            "updated_ms": 1_980,
            "bids": [[0.0444, 1_000.0]],
            "asks": [[0.0445, 1_000.0]],
        }
        coarse["spec_a"].update({
            "quantity_step": 100.0,
            "min_quantity": 100.0,
            "max_quantity": 100_000.0,
        })
        coarse["spec_b"].update({
            "quantity_step": 1.0,
            "min_quantity": 1.0,
            "max_quantity": 100_000.0,
        })
        report = replay.summarize_nomination_diagnostics([coarse], profile, 1_000)
        # No common lot falls in the intersection of both notional ranges.
        self.assertEqual(report[0]["reasons"], {"lot_grid": 1})
        self.assertEqual(report[0]["priced_samples"], 0)
        self.assertIsNone(report[0]["diagnostic_quantity_min"])
        self.assertEqual(report[0]["budget_pass_samples"], 0)
        self.assertEqual(report[0]["hard_stop_pass_samples"], 0)
        self.assertEqual(report[0]["both_pass_samples"], 0)

        sample["capture_reason"] = "low_volume_l1_nomination"
        sample["spread"]["has_structural_spread"] = True
        sample["spread"]["volA"] = 430_000.0
        report = replay.summarize_nomination_diagnostics([sample], profile, 1_000)
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["capture_reason"], "low_volume_l1_nomination")
        self.assertEqual(report[0]["volume_a"], 430_000.0)
        self.assertEqual(report[0]["reasons"], {"priced": 1})
        self.assertEqual(report[0]["priced_samples"], 1)

    def test_explicit_fee_overrides_enable_labelled_counterfactual_replay(self):
        sample = {
            "recorded_ms": 2_000,
            "spread": {
                "pair": "TESTUSDT",
                "exchangeA": "kucoin",
                "exchangeB": "binance",
                "direction": "binance>kucoin",
                "spread": 1.0,
                "structural_spread": 0.1,
                "structural_verified": True,
                "has_structural_spread": True,
                "structural_min": 0.1,
                "structural_max": 1.1,
                "volA": 2_000_000.0,
                "volB": 3_000_000.0,
                "askA": 100.0,
                "bidA": 99.8,
                "askB": 101.2,
                "bidB": 101.0,
            },
            "book_a": {
                "updated_ms": 1_990,
                "bids": [[99.8, 2.0]],
                "asks": [[100.0, 2.0]],
            },
            "book_b": {
                "updated_ms": 1_980,
                "bids": [[101.0, 2.0]],
                "asks": [[101.2, 2.0]],
            },
            "spec_a": {
                "fetched_ms": 1_500,
                "min_quantity": 0.01,
                "max_quantity": 100.0,
                "min_notional": 5.0,
                "quantity_step": 0.01,
            },
            "spec_b": {
                "fetched_ms": 1_500,
                "min_quantity": 0.01,
                "max_quantity": 100.0,
                "min_notional": 5.0,
                "quantity_step": 0.01,
            },
            "fee_a": 0.0005,
            "fee_b": 0.0005,
            "fee_a_updated_ms": None,
            "fee_b_updated_ms": None,
        }
        profile = {
            "notional_usdt": 6.0,
            "min_entry_spread": 0.5,
            "max_entry_spread": 5.0,
            "min_structural_deviation": 0.45,
            "min_depth_percent": 500.0,
            "min_volume_usd": 500_000.0,
            "max_intra_spread_pct": 1.0,
            "volume_tolerance_pct": 15.0,
            "hard_stop_percent": 0.0,
            "slippage_percent": 0.05,
            "max_book_skew_ms": 250,
        }
        event, reason = replay.evaluate(sample, profile)
        self.assertIsNone(event)
        self.assertEqual(reason, "fee_freshness")

        profile["fee_overrides"] = {"binance": 0.0005, "kucoin": 0.0006}
        sample["spec_a"]["price_tick"] = sample["spec_b"]["price_tick"] = 0.01
        event, reason = replay.evaluate(sample, profile)
        self.assertEqual(reason, "eligible")
        self.assertAlmostEqual(event["fee_a"], 0.0006)
        self.assertAlmostEqual(event["fee_b"], 0.0005)

    def test_run_contract_uses_real_technical_settings_and_requires_them(self):
        config = {
            "notional_usdt": 6, "min_entry_spread": 0.5, "max_entry_spread": 5,
            "min_structural_deviation": 0.45, "min_depth_percent": 500,
            "take_profit_percent": 0.1, "hard_stop_percent": 0.4,
            "slippage_percent": 0.05, "max_holding_time_ms": 600_000,
            "min_volume_millions": 0.5,
        }
        technical = {"intra_spread_max_pct": "0.2", "vol_tolerance_pct": "15.0"}
        profile = replay.profile_from_run_config(config, technical, {"kucoin": 0.0006})
        self.assertEqual(profile["volume_tolerance_pct"], 15.0)
        self.assertEqual(profile["max_intra_spread_pct"], 0.2)
        self.assertEqual(profile["max_holding_time_ms"], 600_000)
        self.assertEqual(profile["min_structural_deviation"], 0.45)
        self.assertEqual(profile["fee_overrides"], {"kucoin": 0.0006})
        with self.assertRaises(KeyError):
            replay.profile_from_run_config(config, {})
        with self.assertRaises(ValueError):
            replay.profile_from_run_config({**config, "notional_usdt": float("nan")}, technical)


class ReplayParityTests(unittest.TestCase):
    def setUp(self):
        self.profile = {
            "notional_usdt": 101.1,
            "volume_tolerance_pct": 15,
            "min_entry_spread": 0.9,
            "max_entry_spread": 5.0,
            "min_volume_usd": 500_000,
            "max_intra_spread_pct": 0.2,
            "min_depth_percent": 100,
            "min_structural_deviation": 0.0,
            "hard_stop_percent": 1.0,
            "slippage_percent": 0.05,
            "take_profit_percent": 0.1,
            "max_holding_time_ms": 600_000,
            "max_book_skew_ms": replay.MAX_EXECUTION_BOOK_SKEW_MS,
        }
        spec = {
            "fetched_ms": 99_000, "quantity_step": 0.01, "price_tick": 0.01,
            "min_quantity": 0.01, "max_quantity": 100, "min_notional": 5,
        }
        self.sample = {
            "recorded_ms": 100_000,
            "spread": {
                "pair": "TESTUSDT", "exchangeA": "binance", "exchangeB": "kucoin",
                "direction": "binance>kucoin", "spread": 1.10,
                "structural_spread": 0.2, "structural_verified": True,
                "has_structural_spread": True, "structural_min": 0.01, "structural_max": 1.2,
                "volA": 1e6, "volB": 1e6, "bidA": 101.10, "askA": 101.11,
                "bidB": 99.99, "askB": 100.0,
            },
            "spec_a": spec.copy(), "spec_b": spec.copy(),
            "fee_a_updated_ms": 99_000, "fee_b_updated_ms": 99_000,
            "fee_a": 0.0005, "fee_b": 0.0006,
            "book_a": {
                "bids": [[101.10, 2]], "asks": [[101.11, 2]],
                "updated_ms": 99_950, "received_ms": 99_960,
            },
            "book_b": {
                "bids": [[99.99, 2]], "asks": [[100, 2]],
                "updated_ms": 99_950, "received_ms": 99_960,
            },
        }

    def test_inclusive_ticker_width_matches_discovery_in_both_venues_and_replay(self):
        # Six INIT observations had an exact 0.20% width. Subtracting
        # the two floats first put that width just above the limit.
        self.assertGreater((0.31062 - 0.31) / 0.31 * 100, 0.2)
        for venue in ("A", "B"):
            for ask, wide in ((0.31061, False), (0.31062, False), (0.31063, True)):
                with self.subTest(venue=venue, ask=ask):
                    row = copy.deepcopy(self.sample)
                    row["spread"].update({"bid" + venue: 0.31, "ask" + venue: ask})
                    row["book_" + venue.lower()].update(bids=[[0.31, 500]], asks=[[ask, 500]])
                    # Isolate the width check from all later gates.
                    row.pop("spec_a")
                    expected = "intra_spread" if wide else "specification"
                    for price in (replay.evaluate, replay.diagnose_nomination_sample):
                        self.assertEqual(price(row, self.profile), (None, expected))

    def test_invalid_width_limit_rejects_replay(self):
        for limit in (None, float('nan'), float('inf'), -0.1, True):
            with self.subTest(limit=limit):
                settings = dict(self.profile, max_intra_spread_pct=limit)
                self.assertEqual(replay.evaluate(self.sample, settings), (None, "intra_spread"))

    def _paper_samples(self):
        rows = []
        for tick in range(8):
            sample = copy.deepcopy(self.sample)
            sample.update(capture_reason="unstable_l1_nomination", nomination_ms=99_950)
            sample["spread"]["has_structural_spread"] = False
            sample["recorded_ms"] += tick * 100
            for key in ("book_a", "book_b"):
                sample[key]["updated_ms"] += tick * 100
                sample[key]["received_ms"] += tick * 100
            rows.append(sample)
        return rows

    def _l1_exit_samples(self):
        self.profile.update(notional_usdt=6, min_depth_percent=500, min_entry_spread=1,
                            min_structural_deviation=0.35, hard_stop_percent=0.4,
                            trailing_activation_percent=0.1, trailing_distance_percent=0.1)
        for side in "ab":
            self.sample["spec_" + side].update(quantity_step=1, price_tick=0.00001)
            self.sample["funding_" + side] = dict(next_ts=999_999, rate=0)

        def tick(ms, ask=0.10131, bid=0.09999, lag=0):
            row = copy.deepcopy(self.sample)
            row.update(recorded_ms=ms, capture_reason="discovery", nomination_ms=None)
            sp = row["spread"]
            sp.update(bidA=round(ask - 0.00001, 5), askA=ask, sourceMsA=ms,
                      bidB=bid, askB=round(bid + 0.00001, 5), sourceMsB=ms-lag,
                      structural_spread=0.3)
            sp["spread"] = round((sp["bidA"] / sp["askB"] - 1) * 100, 4)
            for side in "AB":
                stamp = sp["sourceMs" + side]
                row["book_" + side.lower()].update(
                    bids=[[sp["bid" + side], 500]], asks=[[sp["ask" + side], 500]],
                    received_ms=stamp, updated_ms=stamp)
            return row

        # Six observations confirm entry. A seventh confirms both legs. The
        # L1 stop precedes two quotes that would otherwise yield a paper TP.
        return [tick(100_000 + i * 110) for i in range(7)] + [
            tick(101_160, ask=0.10158, lag=500),
            tick(101_270, bid=0.10059), tick(101_380, bid=0.10059),
        ]

    def test_l1_stop_vetoes_later_tp_and_time_fallback_without_pricing_the_close(self):
        rows = self._l1_exit_samples()
        entry, _ = replay.evaluate(rows[5], self.profile)
        self.assertEqual(entry["quantity"], 59)
        self.assertEqual(replay.simulate_exit(rows[8:], entry, self.profile)["outcome"], "TP")
        self.profile["time_stop_is_exit"] = True
        result = replay.simulate_exit(rows, entry, self.profile)
        self.assertEqual(result["outcome"], "UNRESOLVED")
        self.assertEqual(result["unresolved_reason"], "l1_hard_stop")
        self.assertEqual(result["l1_stop_ms"], 101_160)
        self.assertAlmostEqual(result["l1_stop_net_pct"], -0.5048706811)
        self.assertAlmostEqual(result["worst_pct"], -0.2382023692)
        for field in ("exit_ms", "net_pct", "net_usdt"):
            self.assertIsNone(result[field])
        first = dict(result, pair="TESTUSDT", entry_ms=100_550)
        retry = dict(pair="TESTUSDT", entry_ms=800_000, exit_ms=801_000, outcome="TP")
        self.assertEqual(replay.select_sequential_cycles([first, retry], 600_000), [first])

    def test_unverified_ticker_blocks_paper_profit_without_claiming_an_l1_stop(self):
        rows = self._l1_exit_samples()
        entry, _ = replay.evaluate(rows[5], self.profile)
        for patch in (dict(sourceMsA=None), dict(sourceMsB=101_161),
                      dict(askA=float("nan")), dict(bidB=0)):
            with self.subTest(patch=patch):
                gap = copy.deepcopy(rows[7])
                gap["spread"].update(patch)
                result = replay.simulate_exit([gap, *rows[8:]], entry, self.profile)
                self.assertEqual(result["unresolved_reason"], "l1_unavailable")
                self.assertNotIn("l1_stop_ms", result)
                self.assertIsNone(result["net_usdt"])

    def test_nomination_cannot_replace_the_live_stop_check_in_the_same_batch(self):
        rows = self._l1_exit_samples()
        entry, _ = replay.evaluate(rows[5], self.profile)
        frozen = dict(rows[7], capture_reason="unstable_l1_nomination", nomination_ms=100_000)
        live = dict(rows[7], spread=dict(rows[7]["spread"], askA=0.10131, bidA=0.10130))
        path = [live, frozen, rows[8]]
        self.assertEqual(replay.simulate_exit(path, entry, self.profile)["outcome"], "TP")
        frozen["recorded_ms"] += 1
        result = replay.simulate_exit(path, entry, self.profile)
        self.assertEqual(result["unresolved_reason"], "l1_unavailable")
        self.assertIsNone(result["net_usdt"])

    def test_paper_trade_first_confirmation_includes_fees_and_uses_future_books(self):
        rows = self._paper_samples()
        rows[-1]["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        report = replay.summarize_nomination_diagnostics(
            rows, self.profile, exit_samples=lambda: iter(rows),
        )[0]
        paper = report["paper_trade"]
        self.assertEqual(paper["entry_ms"], 100_500)
        self.assertEqual(paper["exit_ms"], 100_700)
        self.assertEqual(paper["max_gap_ms"], 100)
        self.assertEqual(paper["outcome"], "TP")
        self.assertAlmostEqual(paper["net_usdt"], 1.08 - 201.11 * 0.0005 - 199.99 * 0.0006)

    def test_paper_trade_does_not_count_marks_or_bridge_rejections(self):
        rows = self._paper_samples()
        report = replay.summarize_nomination_diagnostics(
            rows, self.profile, exit_samples=lambda: iter(rows),
        )[0]
        self.assertEqual(report["paper_trade"]["outcome"], "UNRESOLVED")
        self.assertIsNone(report["paper_trade"]["net_usdt"])
        rows[3]["book_a"]["received_ms"] = 1
        report = replay.summarize_nomination_diagnostics(
            rows, self.profile, exit_samples=lambda: self.fail("unexpected exit scan"),
        )[0]
        self.assertIsNone(report["paper_trade"])

    def test_followup_marks_nominated_position_but_cannot_generate_an_entry(self):
        rows = self._paper_samples()
        follow = rows[-1]
        follow["capture_reason"] = "outcome_followup"
        follow["spread"] = {key: follow["spread"][key] for key in ("pair", "exchangeA", "exchangeB")}
        follow["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        state = replay.new_replay_state()
        replay.observe_sample(follow, self.profile, state)
        self.assertEqual(state["events"], [])
        self.assertFalse(state["reset_at_ms"])
        self.assertFalse(state["funding_reasons"])
        for delayed, expected in ((False, "TP"), (True, "UNRESOLVED")):
            if delayed:
                follow["recorded_ms"] += 800
                for key in ("book_a", "book_b"):
                    follow[key]["updated_ms"] += 800
                    follow[key]["received_ms"] += 800
            result, = replay.summarize_nomination_diagnostics(
                rows, self.profile, exit_samples=lambda: iter(rows)
            )
            trade = result["paper_trade"]
            self.assertEqual(trade["outcome"], expected)
            if delayed:
                self.assertIsNone(trade["net_usdt"])
                self.assertEqual(trade["unresolved_reason"], "observation_gap")
                self.assertEqual(trade["max_gap_ms"], 900)

    def test_attached_discovery_uses_the_current_ticker_without_mutating_the_nomination(self):
        rows = self._paper_samples()
        for row in rows[:6]:
            row["live_spread"] = dict(row["spread"], has_structural_spread=True)
        original = copy.deepcopy(rows)
        report = replay.summarize(rows, self.profile)
        self.assertEqual(report["samples"], 8)
        self.assertEqual(report["entry_check_samples"], 6)
        self.assertEqual(report["reasons"], {"eligible": 6, "unstable_l1_nomination": 2})
        self.assertEqual(len(report["confirmed_cycles"]), 1)
        self.assertEqual(rows, original)

    def test_only_a_matching_ticker_on_a_valid_nomination_can_supply_discovery(self):
        row = self._paper_samples()[0]
        self.assertIs(replay.discovery_view(row), row)
        for field in ("pair", "exchangeA", "exchangeB", "direction"):
            with self.subTest(field=field):
                row["live_spread"] = dict(row["spread"], **{field: "other"})
                self.assertIs(replay.discovery_view(row), row)
        row["live_spread"] = dict(row["spread"], has_structural_spread=True)
        for key, value in [("capture_reason", "outcome_followup"), ("nomination_ms", None),
                           ("nomination_ms", row["recorded_ms"] + 1)]:
            invalid = dict(row, **{key: value})
            self.assertIs(replay.discovery_view(invalid), invalid)
        row["capture_reason"] = "low_volume_l1_nomination"
        view = replay.discovery_view(row)
        self.assertEqual(view["capture_reason"], "discovery")
        self.assertIsNone(view["nomination_ms"])
        self.assertIs(view["book_a"], row["book_a"])

    def test_nomination_cannot_create_or_reset_ema_but_can_mark_an_exit(self):
        rows = self._paper_samples()
        for row in rows:
            row["spread"]["has_structural_spread"] = True
        # The prices would pass an ordinary entry, but these are saved nominations.
        skipped = replay.summarize(rows, self.profile)
        self.assertEqual(skipped["samples"], 8)
        self.assertEqual(skipped["entry_check_samples"], 0)
        self.assertEqual(skipped["eligible_samples"], 0)
        self.assertEqual(skipped["reasons"], {"unstable_l1_nomination": 8})
        self.assertEqual(skipped["confirmed_cycles"], [])
        for i in (0, 1, 3, 4, 5):
            rows[i].update(capture_reason="discovery", nomination_ms=None)
        rows[2]["spread"]["has_structural_spread"] = False
        rows[-1]["book_a"].update(bids=[[100, 2]], asks=[[100.01, 2]])
        report = replay.summarize(rows, self.profile)
        self.assertEqual(report["entry_check_samples"], 5)
        self.assertEqual(report["reasons"], {"eligible": 5, "unstable_l1_nomination": 3})
        cycle, = report["confirmed_cycles"]
        self.assertEqual(cycle["entry_ms"], 100_500)
        self.assertEqual(cycle["exit_ms"], 100_700)
        self.assertEqual(cycle["outcome"], "TP")

    def test_intersection_can_round_up_or_down_and_reject_empty_grids(self):
        self.assertEqual(replay.lot_size(6, 0.171, 10, 1, 15, 0.174), 30)
        self.assertEqual(replay.lot_size(6, 0.174, 10, 1, 16, 0.165), 40)
        self.assertIsNone(replay.lot_size(6, 0.10, 1, 1, 15, 0.20))
        self.assertEqual(replay.lot_size(10, 4, 1, 1, 25, 4), 3)

    def test_recorded_rejection_resets_ema_confirmation(self):
        samples = []
        for i in range(6):
            sample = copy.deepcopy(self.sample)
            sample["recorded_ms"] += 110 * i
            for key in ("book_a", "book_b"):
                sample[key]["updated_ms"] += 110 * i
                sample[key]["received_ms"] += 110 * i
            samples.append(sample)
        self.assertEqual(len(replay.summarize(samples, self.profile)["durable_windows"]), 1)
        samples[2]["spread"]["has_structural_spread"] = False
        self.assertEqual(replay.summarize(samples, self.profile)["durable_windows"], [])

    def test_receipt_skew_and_freshness_match_entry_and_exit(self):
        a, b = self.sample["book_a"], self.sample["book_b"]
        a["updated_ms"] = 99_300
        b["received_ms"] = a["received_ms"] - 400
        entry, reason = replay.evaluate(self.sample, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertIsNotNone(replay.exit_valuation(entry, self.sample))
        b["received_ms"] -= 1
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "book_skew")
        self.assertEqual(replay.diagnose_nomination_sample(self.sample, self.profile)[1], "book_skew")
        self.assertIsNone(replay.exit_valuation(entry, self.sample))
        b["received_ms"] = 99_249
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "book_freshness")
        del b["received_ms"]
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "book_freshness")
        del a["received_ms"]
        report = replay.summarize([self.sample], self.profile)
        self.assertEqual(report["legacy_book_samples"], 1)
        self.assertEqual(report["reasons"], {"book_skew": 1})

    @staticmethod
    def _swapped_venues(row):
        reverse = copy.deepcopy(row)
        for key in ("exchange", "bid", "ask", "vol"):
            a, b = key + "A", key + "B"
            reverse["spread"][a], reverse["spread"][b] = row["spread"][b], row["spread"][a]
        for key in ("spec", "book", "fee", "funding"):
            a, b = key + "_a", key + "_b"
            if a in row and b in row:
                reverse[a], reverse[b] = row[b], row[a]
        reverse["fee_a_updated_ms"], reverse["fee_b_updated_ms"] = (
            row["fee_b_updated_ms"], row["fee_a_updated_ms"]
        )
        return reverse

    def test_entry_stop_requires_both_notional_bases_even_when_leg_a_passes(self):
        self.profile.update(notional_usdt=6, min_depth_percent=500, hard_stop_percent=0.4)
        row = self.sample
        row["spread"].update(bidA=101.20, askA=101.24, bidB=99.96, spread=1.2)
        row["book_a"].update(bids=[[101.20, 2]], asks=[[101.24, 2]])
        row["book_b"]["bids"] = [[99.96, 2]]
        for sample, mark in ((row, -0.297624506), (self._swapped_venues(row), -0.301196)):
            with self.subTest(first=sample["spread"]["exchangeA"]):
                self.assertEqual(replay.evaluate(sample, self.profile), (None, "hard_stop_compatibility"))
                diagnostic, _ = replay.diagnose_nomination_sample(sample, self.profile)
                self.assertAlmostEqual(diagnostic["initial_liquidation_net_pct"], mark)
                self.assertAlmostEqual(diagnostic["initial_stop_net_pct"], -0.301196)
                self.assertFalse(diagnostic["hard_stop_pass"])

    def test_rounded_limits_must_clear_both_stops_on_every_attempt(self):
        self.profile.update(notional_usdt=6, min_depth_percent=500, hard_stop_percent=0.4)
        row = self.sample
        row["spread"].update(bidA=101.20, askA=101.24, bidB=99.97, spread=1.2)
        row["spec_a"]["quantity_step"] = 0.001
        row["book_b"]["bids"] = [[99.97, 2]]
        # A 0.06 coin order needs 0.001 at the second level. The initial
        # VWAP clears the stop in both examples and both venue orders.
        for last_bid in (101.19, 101.09):
            row["book_a"].update(bids=[[101.20, 0.059], [last_bid, 2]], asks=[[101.24, 2]])
            for sample in (row, self._swapped_venues(row)):
                with self.subTest(last_bid=last_bid, first=sample["spread"]["exchangeA"]):
                    event, reason = replay.evaluate(sample, self.profile)
                    if last_bid == 101.19:
                        # A full movement fails on the buy leg's smaller notional.
                        self.assertEqual(reason, "eligible")
                        self.assertAlmostEqual(event["ioc_movement_pct"], 0.025)
                        self.assertAlmostEqual(event["ioc_stop_net_pct"], -0.341130774)
                    else:
                        # Even zero movement gives -0.396822% on the sell
                        # notional and -0.401147% on the buy notional.
                        self.assertEqual((event, reason), (None, "ioc_hard_stop"))

    def _vwap_confirmation_samples(self):
        self.profile.update(notional_usdt=6, min_depth_percent=500, min_entry_spread=1,
                            min_structural_deviation=0.35, hard_stop_percent=0.4)
        self.sample["spec_a"]["quantity_step"] = 0.001
        self.sample["book_b"]["bids"] = [[99.97, 2]]
        rows = []
        for ms in (100_000, 100_250, 100_500):
            row = copy.deepcopy(self.sample)
            row["recorded_ms"] = ms
            for book in (row["book_a"], row["book_b"]):
                book.update(updated_ms=ms, received_ms=ms)
            # Only the last snapshot covers all 0.06 coins at the best bid.
            bids = [[101.18, 2]] if ms == 100_500 else [[101.20, 0.059], [101.09, 2]]
            bid = bids[0][0]
            row["book_a"].update(bids=bids, asks=[[bid + 0.04, 2]])
            row["spread"].update(bidA=bid, askA=bid + 0.04, bidB=99.97, spread=bid - 100)
            rows.append(row)

        return rows

    def test_vwap_confirmation_precedes_ioc_limit_checks(self):
        rows = self._vwap_confirmation_samples()
        priced = [replay.diagnose_nomination_sample(row, self.profile)[0] for row in rows]
        self.assertTrue(all(e["budget_pass"] and e["hard_stop_pass"] for e in priced))
        self.assertEqual([e["ioc_rejection"] for e in priced], ["ioc_hard_stop", "ioc_hard_stop", None])
        self.assertIs(replay.confirmed_entry(priced, 500), priced[-1])
        report = replay.summarize(rows, self.profile)
        self.assertEqual([e["entry_ms"] for e in report["confirmed_cycles"]], [100_500])
        self.assertEqual(report["reasons"], {"ioc_hard_stop": 2, "eligible": 1})
        self.assertEqual((report["scanner_samples"], report["eligible_samples"]), (3, 1))
        self.assertEqual(replay.evaluate(rows[0], self.profile), (None, "ioc_hard_stop"))

    def test_failed_limits_consume_confirmation_and_require_another_full_window(self):
        first, _, last = self._vwap_confirmation_samples()
        rows = []
        for i in range(6):
            row = copy.deepcopy(first if i < 3 else last)
            stamp = 100_000 + 250 * i
            row["recorded_ms"] = stamp
            for key in ("book_a", "book_b"):
                row[key].update(updated_ms=stamp, received_ms=stamp)
            rows.append(row)
        self.assertFalse(replay.summarize(rows[:5], self.profile)["confirmed_cycles"])
        report = replay.summarize(rows, self.profile)
        self.assertEqual([e["entry_ms"] for e in report["confirmed_cycles"]], [101_250])

    def test_missing_reverse_liquidation_cannot_pass_the_stop_check(self):
        original = replay.initial_liquidation_net_pct

        def partial(short_a, *args):
            return original(short_a, *args) if short_a else None

        with mock.patch.object(replay, "initial_liquidation_net_pct", side_effect=partial):
            self.assertEqual(replay.evaluate(self.sample, self.profile), (None, "hard_stop_compatibility"))
            diagnostic, _ = replay.diagnose_nomination_sample(self.sample, self.profile)
            self.assertIsNotNone(diagnostic["initial_liquidation_net_pct"])
            self.assertIsNone(diagnostic["initial_stop_net_pct"])
            self.assertIsNone(diagnostic["ioc_stop_net_pct"])

    def test_stop_rejects_thin_exit_tail_even_if_vwap_passes(self):
        entry, _ = replay.evaluate(self.sample, self.profile)
        self.sample["book_a"]["asks"] = [[101.11, 0.99], [102.11, 0.01]]
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "hard_stop_compatibility")
        diagnostic, _ = replay.diagnose_nomination_sample(self.sample, self.profile)
        self.assertFalse(diagnostic["hard_stop_pass"])
        self.assertAlmostEqual(diagnostic["initial_liquidation_net_pct"], -0.248371909)
        self.assertAlmostEqual(diagnostic["initial_stop_net_pct"], -1.241599)
        result = replay.simulate_exit([self.sample], entry, self.profile)
        self.assertEqual(result["outcome"], "HARD_STOP")
        self.assertAlmostEqual(result["net_pct"], -0.248371909)
        self.assertAlmostEqual(result["worst_exit_net_pct"], -1.228090010)

    def test_exit_stop_uses_both_notionals_for_last_level_and_l1_in_either_order(self):
        self.profile["hard_stop_percent"] = 0.4
        row = copy.deepcopy(self.sample)
        row.update(recorded_ms=100_100, capture_reason="discovery")
        row["book_a"]["asks"] = [[101.11, 0.99], [101.27, 0.01]]
        row["spread"].update(sourceMsA=100_100, sourceMsB=100_100)
        gap = dict(row, book_b=None, spread=dict(row["spread"], askA=101.27))
        # All four fees included. Only the smaller entry notional breaches 0.4%.
        net = -0.18 - (101.1 + 101.27) * 0.0005 - (100 + 99.99) * 0.0006
        for sample in (self.sample, self._swapped_venues(self.sample)):
            with self.subTest(first=sample["spread"]["exchangeA"]):
                entry, _ = replay.evaluate(sample, self.profile)
                pct_a = net / entry["entry_a"] * 100
                result = replay.simulate_exit([row], entry, self.profile)
                self.assertEqual(result["outcome"], "HARD_STOP")
                self.assertAlmostEqual(result["stop_pct"], -0.401179)
                self.assertAlmostEqual(result["worst_exit_net_pct"], pct_a)
                self.assertGreater(result["net_pct"], -0.4)
                result = replay.simulate_exit([gap], entry, self.profile)
                self.assertEqual(result["unresolved_reason"], "l1_hard_stop")
                self.assertAlmostEqual(result["stop_pct"], -0.401179)
                self.assertAlmostEqual(result["l1_stop_net_pct"], pct_a)
                self.assertIsNone(result["net_usdt"])

    def test_retained_nomination_is_not_live_ticker_evidence(self):
        self.sample["spread"]["sourceMsA"] = 98_999
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "ticker_freshness")
        self.assertEqual(replay.diagnose_nomination_sample(self.sample, self.profile)[1], "priced")
        self.sample["spread"]["sourceMsA"] = 99_000
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "eligible")

    def test_time_stop_needs_a_nearby_post_deadline_observation(self):
        self.profile["max_holding_time_ms"] = 100
        entry, _ = replay.evaluate(self.sample, self.profile)
        self.sample["recorded_ms"] = 100_110
        self.assertEqual(replay.simulate_exit([self.sample], entry, self.profile)["outcome"], "TIME_STOP")
        self.sample["recorded_ms"] = 100_351
        self.assertEqual(replay.simulate_exit([self.sample], entry, self.profile)["outcome"], "UNRESOLVED")

    def test_disabled_stop_and_unlimited_holding(self):
        self.profile.update(hard_stop_percent=0, max_holding_time_ms=0, time_stop_is_exit=True)
        entry, _ = replay.evaluate(self.sample, self.profile)
        self.sample["recorded_ms"] += 50
        self.assertEqual(replay.simulate_exit([self.sample], entry, self.profile)["outcome"], "UNRESOLVED")
        self.sample["book_a"]["asks"] = [[100.00, 2]]
        self.sample["book_a"]["bids"] = [[99.99, 2]]
        self.assertEqual(replay.simulate_exit([self.sample], entry, self.profile)["outcome"], "TP")

    def test_rounded_ioc_prices_must_preserve_the_entry_budget_and_stop(self):
        # Extra depth beyond the one-coin fill covers the 101.10 USDT reserve.
        self.sample["book_a"]["bids"] = [[101.10, 0.99], [100.40, 0.01], [100.39, 1]]
        self.sample["book_b"]["asks"] = [[100, 0.99], [100.30, 0.01], [100.31, 1]]
        self.profile.update(min_entry_spread=1.0, hard_stop_percent=2.0)
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "ioc_entry_budget")
        diagnostic, _ = replay.diagnose_nomination_sample(self.sample, self.profile)
        self.assertAlmostEqual(diagnostic["ioc_limit_spread_pct"], (100.36 / 100.34 - 1) * 100)
        self.assertAlmostEqual(diagnostic["ioc_stop_net_pct"], -1.316457046)
        self.profile["hard_stop_percent"] = 1.0
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "ioc_hard_stop")

    def test_specification_is_rechecked_after_rounding(self):
        self.sample["spec_a"]["min_notional"] = 101.08
        self.assertAlmostEqual(replay.bounded_ioc_price(101.10, False, 0.05, 0.01), 101.05)
        self.assertAlmostEqual(replay.bounded_ioc_price(100.00, True, 0.05, 0.01), 100.05)
        event, reason = replay.evaluate(self.sample, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertAlmostEqual(event["ioc_limit_a"], 101.08)
        self.assertAlmostEqual(event["ioc_limit_b"], 100.02)
        self.assertEqual(event["ioc_movement_pct"], 0.025)
        # A VWAP above the minimum cannot rescue a last level below it.
        self.sample["book_a"]["bids"] = [[101.10, 0.99], [101.07, 0.01], [101.06, 1]]
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "ioc_specification_a")

    def test_trade_2052_rechecks_short_fees_at_l1_vwap_and_each_rounded_limit(self):
        # Trade 2052 recorded these limits and a 0.7469% reserve. Synthetic
        # depth isolates each check because the original books are unavailable.
        self.profile.update(notional_usdt=6, min_depth_percent=500, min_entry_spread=1,
                            min_structural_deviation=0.35, hard_stop_percent=0.4)
        row = self.sample
        row.update(fee_a=0.0005, fee_b=0.0006)
        for key in ("spec_a", "spec_b"):
            row[key].update(quantity_step=1, price_tick=0.0001)
        row["spread"].update(pair="TRADOORUSDT", spread=1.3970, structural_spread=0.7469,
                             bidA=0.6242, askA=0.6243, bidB=0.6155, askB=0.6156)
        row["book_a"].update(bids=[[0.6242, 100]], asks=[[0.6243, 100]])
        row["book_b"].update(bids=[[0.6155, 100]], asks=[[0.6156, 100]])
        self.assertEqual(replay.evaluate(row, self.profile)[1], "l1_deviation")
        # A better discovery quote still cannot rescue this VWAP. The weaker
        # book bid also widens A by one tick relative to discovery.
        row["spread"].update(spread=1.4133, bidA=0.6243, askA=0.6244)
        row["book_a"]["asks"] = [[0.6244, 100]]
        self.assertEqual(replay.evaluate(row, self.profile)[1], "entry_budget")
        event, reason = replay.diagnose_nomination_sample(row, self.profile)
        self.assertEqual(reason, "priced")
        self.assertAlmostEqual(event["gross_pct"], 1.3970110461)
        self.assertAlmostEqual(event["required_pct"], 1.4063066225)
        self.assertAlmostEqual(event["headroom_pct"], -0.0092955763)

        # VWAP improves but the final five coins still need the old sell limit.
        row["book_a"]["bids"] = [[0.6243, 5], [0.6242, 100]]
        self.assertEqual(replay.evaluate(row, self.profile)[1], "ioc_entry_budget")
        event, _ = replay.diagnose_nomination_sample(row, self.profile)
        self.assertTrue(event["budget_pass"] and event["hard_stop_pass"])
        self.assertAlmostEqual(event["ioc_limit_a"], 0.6242)
        self.assertAlmostEqual(event["ioc_limit_b"], 0.6156)
        self.assertEqual(event["ioc_rejection"], "ioc_entry_budget")

        # A smaller synthetic reserve lets the second attempt pass by 0.000014
        # points. Reusing the higher VWAP fee would incorrectly reject it.
        row["spread"].update(spread=1.4620, bidA=0.6246, askA=0.6247, structural_spread=0.7456)
        row["book_a"].update(bids=[[0.6246, 9], [0.6242, 100]], asks=[[0.6247, 100]])
        event, reason = replay.evaluate(row, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertAlmostEqual(event["ioc_movement_pct"], event["headroom_pct"] / 4)
        self.assertAlmostEqual(event["ioc_limit_a"], 0.6242)
        self.assertAlmostEqual(event["ioc_limit_b"], 0.6156)
        self.assertLess(event["ioc_limit_spread_pct"], event["required_pct"])

    def test_tighter_caps_preserve_the_spread_in_both_directions(self):
        self.profile["min_entry_spread"] = 1.0
        self.sample["spread"].update(spread=1.05, bidA=101.05, askA=101.06)
        self.sample["book_a"].update(bids=[[101.05, 2]], asks=[[101.06, 2]])
        self.sample["spec_a"]["price_tick"] = self.sample["spec_b"]["price_tick"] = 0.0001
        for short_a in (True, False):
            if not short_a:
                self.sample["book_a"], self.sample["book_b"] = self.sample["book_b"], self.sample["book_a"]
                self.sample["spread"].update(
                    direction="kucoin>binance", bidA=99.99, askA=100, bidB=101.05, askB=101.06,
                )
            event, reason = replay.evaluate(self.sample, self.profile)
            self.assertEqual(reason, "eligible")
            self.assertAlmostEqual(event["ioc_movement_pct"], 0.0125)
            self.assertAlmostEqual(event["ioc_limit_spread_pct"], 1.0247719035)
            self.assertGreater(event["ioc_limit_spread_pct"], event["required_pct"])
            sell = event["ioc_limit_a"] if short_a else event["ioc_limit_b"]
            buy = event["ioc_limit_b"] if short_a else event["ioc_limit_a"]
            self.assertLessEqual(sell, 101.05)
            self.assertGreaterEqual(buy, 100)

    def test_exact_decimal_limits_remain_reachable_above_a_million_ticks(self):
        for price, tick in [(1.048577, 1e-6), (10.4858, 1e-5)]:
            for buy in (True, False):
                self.assertEqual(replay.bounded_ioc_price(price, buy, 0, tick), price)
                for offset in (-0.0001, 0.0001):
                    self.assertIsNone(replay.bounded_ioc_price(price + offset * tick, buy, 0, tick))

    def test_full_lot_can_reach_the_exact_last_tick_without_extra_slippage(self):
        self.profile.update(notional_usdt=6, min_depth_percent=500, min_entry_spread=1,
                            min_structural_deviation=0.35, hard_stop_percent=0.4)
        row = self.sample
        for key in ("spec_a", "spec_b"):
            row[key].update(quantity_step=1, price_tick=1e-6)
        row["spread"].update(spread=(1.049 / 1.036 - 1) * 100, structural_spread=0.56,
                             bidA=1.049, askA=1.049001, bidB=1.035999, askB=1.036)
        row["book_a"].update(bids=[[1.049, 5], [1.048577, 100]], asks=[[1.049001, 100]])
        row["book_b"].update(bids=[[1.035999, 100]], asks=[[1.036, 100]])
        event, reason = replay.evaluate(row, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertEqual(event["quantity"], 6)
        self.assertEqual(event["ioc_movement_pct"], 0)
        self.assertEqual(event["ioc_limit_a"], 1.048577)
        self.assertEqual(event["ioc_limit_b"], 1.036)
        self.assertGreater(event["ioc_limit_spread_pct"], event["required_pct"])
        row["spread"]["structural_spread"] += 0.004
        self.assertEqual(replay.evaluate(row, self.profile)[1], "ioc_entry_budget")

    def test_rounding_keeps_the_last_consumed_level_reachable(self):
        for buy in (True, False):
            self.assertIsNone(replay.bounded_ioc_price(100.005, buy, 0, 0.01))
            self.assertIsNotNone(replay.bounded_ioc_price(100.005, buy, 0.01, 0.01))
            self.assertIsNone(replay.bounded_ioc_price(0.123456789, buy, 0, 1e-9))
            self.assertAlmostEqual(replay.bounded_ioc_price(0.04006, buy, 0, 0.00001), 0.04006)
            self.assertIsNone(replay.bounded_ioc_price(100, buy, 0, 0))

    def test_tighter_two_level_buy_preserves_the_full_initial_stop_buffer(self):
        self.profile.update(notional_usdt=6, min_depth_percent=500, min_entry_spread=1,
                            min_structural_deviation=0.35, hard_stop_percent=0.4)
        self.sample.update(fee_a=0.0006, fee_b=0.0005)
        self.sample["spread"].update(
            exchangeA="kucoin", exchangeB="binance", direction="kucoin>binance",
            bidA=0.04051, askA=0.04052, bidB=0.04004, askB=0.04006,
            spread=1.1233, structural_spread=0.1012,
        )
        self.sample["spec_a"].update(quantity_step=10, price_tick=0.00001, max_quantity=1000)
        self.sample["spec_b"].update(quantity_step=1, price_tick=0.00001, max_quantity=1000)
        self.sample["book_a"].update(bids=[[0.04051, 1000]], asks=[[0.04052, 1000]])
        self.sample["book_b"].update(bids=[[0.04004, 1000]], asks=[[0.04006, 138], [0.04007, 1000]])
        event, reason = replay.evaluate(self.sample, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertEqual(event["quantity"], 150)
        self.assertAlmostEqual(event["initial_liquidation_net_pct"], -0.2949108862)
        self.assertAlmostEqual(event["initial_stop_net_pct"], -0.298217709)
        self.assertAlmostEqual(event["ioc_stop_net_pct"], -0.370938124)
        self.assertEqual(event["ioc_movement_pct"], 0.025)
        self.assertAlmostEqual(event["ioc_limit_a"], 0.04050)
        self.assertAlmostEqual(event["ioc_limit_b"], 0.04008)
        self.profile["hard_stop_percent"] = 0.39
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "hard_stop_compatibility")

    def test_kucoin_pro_flag_applies_to_entries_only_and_preserves_legacy_replay(self):
        row = self.sample
        entry, reason = replay.evaluate(row, self.profile)
        self.assertEqual(reason, "eligible")
        row["book_a"]["kucoin_pro"] = False
        for flag in [None, False, 1, "true"]:
            row["book_b"]["kucoin_pro"] = flag
            self.assertEqual(replay.evaluate(row, self.profile), (None, "kucoin_pro"))
            self.assertIsNotNone(replay.exit_valuation(entry, row))
        row["book_b"]["kucoin_pro"] = True
        self.assertEqual(replay.evaluate(row, self.profile)[1], "eligible")
        self.funding_snapshot()
        self.assertEqual(replay.evaluate_funding(row, self.profile), (None, "kucoin_pro"))
        row["book_a"]["kucoin_pro"], row["book_b"]["kucoin_pro"] = True, False
        self.assertEqual(replay.evaluate_funding(row, self.profile)[1], "eligible")

    def test_optional_sigma_and_depth_gates(self):
        self.sample["spread"]["spread_sigma_pct"] = 0.4
        self.profile.update(min_depth_percent=0, k_sigma=2)
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "l1_deviation")
        self.profile["k_sigma"] = 1
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "eligible")

    def _six_usdt_books(self, short_a):
        self.profile.update(notional_usdt=6, min_depth_percent=500, min_entry_spread=1,
                            min_structural_deviation=0.35, hard_stop_percent=0.4)
        high, low = ("a", "b") if short_a else ("b", "a")
        s = self.sample["spread"]
        s.update(direction="binance>kucoin" if short_a else "kucoin>binance",
                 spread=1.29886, structural_spread=0.54)
        self.sample["spec_a"].update(quantity_step=1, price_tick=0.000001, max_quantity=5000)
        self.sample["spec_b"].update(quantity_step=10, price_tick=0.000001, max_quantity=5000)
        sell, buy = self.sample["book_" + high], self.sample["book_" + low]
        sell.update(bids=[[0.008267, 3660]], asks=[[0.008268, 740]])
        buy.update(bids=[[0.008160, 740]], asks=[[0.008161, 5000]])
        for leg in ("a", "b"):
            s["bid" + leg.upper()] = self.sample["book_" + leg]["bids"][0][0]
            s["ask" + leg.upper()] = self.sample["book_" + leg]["asks"][0][0]
        return sell, buy

    def test_venue_order_cannot_force_a_worse_ioc_level(self):
        _, buy = self._six_usdt_books(True)
        buy["asks"] = [[0.008161, 730], [0.008190, 5000]]
        row = self.sample
        row["spread"].update(sourceMsA=99_000, sourceMsB=99_000)
        row.update(funding_a={"rate": 0, "next_ts": 800_000},
                   funding_b={"rate": 0, "next_ts": 700_001})
        reverse = copy.deepcopy(row)
        for prefix in ("exchange", "bid", "ask", "vol", "sourceMs"):
            a, b = prefix + "A", prefix + "B"
            reverse["spread"][a], reverse["spread"][b] = row["spread"][b], row["spread"][a]
        for prefix in ("spec", "book", "fee", "funding"):
            a, b = prefix + "_a", prefix + "_b"
            reverse[a], reverse[b] = row[b], row[a]
        for sample in (row, reverse):
            result, reason = replay.evaluate(sample, self.profile)
            self.assertEqual(reason, "eligible")
            self.assertEqual(result["quantity"], 730)
            self.assertEqual(result["route"][3], "binance>kucoin")
            self.assertAlmostEqual(result["gross_pct"], 1.29886, places=5)
            self.assertAlmostEqual(result["ioc_limit_spread_pct"], 1.200245, places=6)

    def test_each_opening_side_uses_its_own_price_for_the_reserve(self):
        for short_a in (True, False):
            with self.subTest(short_a=short_a):
                sell, buy = self._six_usdt_books(short_a)

                # The higher venue has 30.25722 USDT. The lower venue's
                # 3676.02-coin requirement would incorrectly veto its 3660.
                result, reason = replay.evaluate(self.sample, self.profile)
                self.assertEqual(reason, "eligible")
                self.assertEqual(result["quantity"], 730)
                sell["bids"] = [[0.008267, 730], [0.008266, 2899]]
                self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "reserve_depth")
                sell["bids"] = [[0.008267, 3660]]
                buy["asks"] = [[0.008161, 740], [0.010000, 2920]]
                self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "reserve_depth")
                self.assertEqual(replay.evaluate(self.sample, dict(self.profile, min_depth_percent=0))[1],
                                 "eligible")

    def _minimum_lot_books(self, short_a=True):
        sides = self._six_usdt_books(short_a)
        self.sample["spec_a"]["quantity_step"] = 2
        self.sample["spec_b"]["quantity_step"] = 3
        self.sample["spread"].update(sourceMsA=99_000, sourceMsB=99_000)
        self.sample.update(funding_a={"rate": 0, "next_ts": 800_000},
                           funding_b={"rate": 0, "next_ts": 700_001})
        return sides

    def test_l2_widening_raises_only_the_ema_execution_floor_in_both_directions(self):
        for short_a in (True, False):
            with self.subTest(short_a=short_a):
                sell, buy = self._minimum_lot_books(short_a)
                self.sample["spread"]["structural_spread"] = 0.63
                before, reason = replay.evaluate(self.sample, self.profile)
                self.assertEqual(reason, "eligible")
                # Entry prices stay unchanged. Both closing sides widen from one
                # to three ticks, with enough liquidity to pass the hard stop.
                sell["asks"] = [[0.008270, 740]]
                buy["bids"] = [[0.008158, 740]]
                for evaluate in (replay.evaluate, replay.evaluate_minimum_lot):
                    self.assertEqual(evaluate(self.sample, self.profile), (None, "entry_budget"))
                after, reason = replay.diagnose_nomination_sample(self.sample, self.profile)
                self.assertEqual(reason, "priced")
                self.assertTrue(after["hard_stop_pass"])
                self.assertEqual(after["gross_pct"], before["gross_pct"])
                self.assertAlmostEqual(after["required_pct"] - before["required_pct"],
                                       0.0243497644453, places=12)

    def test_ioc_uses_the_same_l2_widening_as_vwap_even_with_a_deeper_last_fill(self):
        self.profile["min_structural_deviation"] = 0.35
        self.sample["spread"]["structural_spread"] = 0.43
        self.sample["book_a"]["bids"] = [[101.10, 0.9], [101.09, 2]]
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "eligible")
        self.sample["book_a"]["asks"] = [[101.14, 2]]
        self.assertEqual(replay.evaluate(self.sample, self.profile), (None, "ioc_entry_budget"))
        event, _ = replay.diagnose_nomination_sample(self.sample, self.profile)
        self.assertTrue(event["budget_pass"] and event["hard_stop_pass"])
        self.assertAlmostEqual(event["required_pct"], 1.0959321272)
        self.assertAlmostEqual(event["ioc_limit_spread_pct"], 1.09)
        self.assertEqual(event["ioc_rejection"], "ioc_entry_budget")

    def test_equal_narrower_and_legacy_books_keep_the_recorded_reserve(self):
        self.profile["min_structural_deviation"] = 0.35
        sp = self.sample["spread"]
        sp.update(structural_spread=0.43, bidB=99.98)
        self.sample["book_b"]["bids"] = [[99.98, 2]]
        expected = replay.evaluate(self.sample, self.profile)
        self.assertEqual(expected[1], "eligible")
        self.assertEqual(expected[0]["required_pct"], 0.43 + expected[0]["fixed_cost_pct"] + 0.35)
        # B widens by one tick but A narrows by three. Compare the combined cost.
        sp.update(askA=101.14, bidB=99.99)
        self.assertEqual(replay.evaluate(self.sample, self.profile), expected)
        # Missing opposite L1 quotes cannot be reconstructed from the L2 book.
        del sp["askA"], sp["bidB"]
        self.assertEqual(replay.evaluate(self.sample, self.profile), expected)
        self.sample["book_a"]["asks"] = [[101.14, 2]]
        result, reason = replay.evaluate(self.sample, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertEqual(result["required_pct"], expected[0]["required_pct"])

    def test_minimum_lot_uses_both_discovery_prices_and_keeps_default(self):
        for short_a in (True, False):
            expected = 726
            with self.subTest(short_a=short_a):
                _, buy = self._minimum_lot_books(short_a)
                normal, _ = replay.evaluate(self.sample, self.profile)
                self.assertEqual(normal["quantity"], expected)
                self.assertNotIn("default_quantity", normal)
                # Common step 6. At the cheaper venue, 624 coins miss $5.10.
                event, reason = replay.evaluate_minimum_lot(self.sample, self.profile)
                self.assertEqual(reason, "eligible")
                self.assertEqual(event["quantity"], 630)
                self.assertEqual(event["default_quantity"], expected)
                self.assertEqual(event["funding_deadline_ms"], 640_001)
                self.assertEqual(event["fixed_cost_pct"], normal["fixed_cost_pct"])
                self.assertEqual(replay.evaluate(self.sample, self.profile)[0], normal)

                # The last level needed for the larger entry breaches the stop.
                buy["asks"] = [[0.008161, 630], [0.008190, 5000]]
                self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "ioc_hard_stop")
                self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile)[0], event)
                buy["asks"][0][1] = 629
                self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile),
                                 (None, "ioc_hard_stop"))

    def test_minimum_lot_keeps_full_reserve_and_prices_unwind_at_selected_size(self):
        for short_a in (True, False):
            with self.subTest(short_a=short_a):
                sell, buy = self._minimum_lot_books(short_a)
                buy["bids"] = [[0.008160, 630]]
                self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "unwind_depth")
                self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile)[1], "eligible")
                buy["bids"][0][1] = 629
                self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile),
                                 (None, "unwind_depth"))
                buy["bids"].append([0.008100, 120])
                self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile),
                                 (None, "hard_stop_compatibility"))
                buy["bids"] = [[0.008160, 740]]
                # Each side covers five smaller lots but falls short of $30.
                for levels in (sell["bids"], buy["asks"]):
                    size = levels[0][1]
                    levels[0][1] = 3600
                    self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile),
                                     (None, "reserve_depth"))
                    levels[0][1] = size

    def test_minimum_lot_does_not_search_for_a_different_passing_size(self):
        self._minimum_lot_books()
        # Discovery permits 624 coins. The cheaper L2 fill would drop below
        # $5.10, so recalculating a larger lot from L2 would hide a rejection.
        original = self.sample["spread"].copy()
        self.sample["spread"].update(bidA=0.008281, askA=0.008282, bidB=0.008174, askB=0.008175,
                                     spread=1.29664)
        self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile),
                         (None, "actual_volume"))
        self.sample["spread"] = original
        self.sample["spec_b"]["min_quantity"] = 631
        self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile),
                         (None, "specification_b"))
        self.sample["spec_b"]["quantity_step"] = 100
        self.assertEqual(replay.evaluate(self.sample, self.profile)[0]["quantity"], 700)
        self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile),
                         (None, "no_smaller_lot"))
        self.sample["spec_b"]["quantity_step"] = 500
        self.assertEqual(replay.evaluate_minimum_lot(self.sample, self.profile), (None, "lot_grid"))

    def test_minimum_lot_requires_complete_current_evidence_even_in_legacy_samples(self):
        self._minimum_lot_books()
        for section, keys, reason in (
            (None, ("funding_a", "funding_b"), "funding_unavailable"),
            ("spread", ("sourceMsA", "sourceMsB"), "ticker_freshness"),
            (None, ("fee_a_updated_ms", "fee_b_updated_ms"), "fee_freshness"),
        ):
            for missing in ((keys[0],), (keys[1],), keys):
                with self.subTest(missing=missing):
                    row = copy.deepcopy(self.sample)
                    source = row[section] if section else row
                    for key in missing:
                        del source[key]
                    self.assertEqual(replay.evaluate_minimum_lot(row, self.profile), (None, reason))
        for side in ("a", "b"):
            with self.subTest(side=side):
                row = copy.deepcopy(self.sample)
                del row["book_" + side]["received_ms"]
                self.assertEqual(replay.evaluate_minimum_lot(row, self.profile), (None, "book_freshness"))
        for section, key, value, reason in (
            ("spread", "sourceMsA", 98_999, "ticker_freshness"),
            ("spread", "sourceMsB", None, "ticker_freshness"),
            ("spread", "structural_verified", False, "structural_regime"),
            ("book_a", "received_ms", 99_249, "book_freshness"),
            ("book_b", "updated_ms", 99_249, "book_freshness"),
            ("book_b", "received_ms", 99_559, "book_skew"),
            ("spec_a", "fetched_ms", 0, "specification_a"),
            ("funding_b", "next_ts", 700_000, "funding_blackout"),
        ):
            with self.subTest(section=section, key=key, value=value):
                row = copy.deepcopy(self.sample)
                row[section][key] = value
                self.assertEqual(replay.evaluate_minimum_lot(row, self.profile), (None, reason))
        legacy = copy.deepcopy(self.sample)
        for side in ("a", "b"):
            del legacy["book_" + side]["received_ms"]
            del legacy["funding_" + side]
            del legacy["spread"]["sourceMs" + side.upper()]
        self.assertEqual(replay.evaluate(legacy, self.profile)[1], "eligible")
        self.assertEqual(replay.evaluate_minimum_lot(legacy, self.profile), (None, "book_freshness"))
        overrides = dict(self.profile, fee_overrides={"binance": 0.0005})
        self.sample["fee_a_updated_ms"] = 100_001
        self.assertEqual(replay.evaluate(self.sample, overrides)[1], "eligible")
        self.assertEqual(replay.evaluate_minimum_lot(self.sample, overrides), (None, "fee_freshness"))

    def _retime_for_fee_checks(self):
        # Keep the oldest synthetic fee timestamp positive and all other data current.
        now = 4_000_000
        self.sample.update(recorded_ms=now, fee_a_updated_ms=now, fee_b_updated_ms=now)
        self.sample["spread"].update(sourceMsA=now, sourceMsB=now)
        for leg in "ab":
            self.sample["book_" + leg].update(updated_ms=now, received_ms=now)
            self.sample["spec_" + leg]["fetched_ms"] = now
        return now

    def test_entry_fee_age_reserves_hold_and_exit_for_both_ema_lots(self):
        for invalid in [0, -1, True, None]:
            self.assertFalse(replay.fee_fresh_for_entry(invalid, 100_000, self.profile))
        self._minimum_lot_books()
        now = self._retime_for_fee_checks()
        for leg in "ab":
            self.sample["funding_" + leg]["next_ts"] = now + 4_000_000
        for hold, max_age in ((600_000, 2_990_000), (3_600_000, 1_800_000), (0, 1_800_000)):
            profile = dict(self.profile, max_holding_time_ms=hold)
            for evaluate in (replay.evaluate, replay.evaluate_minimum_lot):
                with self.subTest(hold=hold, check=evaluate.__name__):
                    self.sample["fee_a_updated_ms"] = now - max_age
                    self.assertEqual(evaluate(self.sample, profile)[1], "eligible")
                    for age in (max_age + 1, 3_600_001, -1):
                        self.sample["fee_a_updated_ms"] = now - age
                        self.assertEqual(evaluate(self.sample, profile), (None, "fee_freshness"))
        self.sample["fee_a_updated_ms"] = now - 2_990_001
        overrides = dict(self.profile, fee_overrides={"binance": 0.0005})
        self.assertEqual(replay.evaluate(self.sample, overrides)[1], "eligible")
        self.assertEqual(replay.evaluate_minimum_lot(self.sample, overrides), (None, "fee_freshness"))
        self.assertEqual(replay.diagnose_nomination_sample(self.sample, self.profile)[1], "priced")

    def test_funding_fee_age_uses_profile_hold_even_if_settlement_is_sooner(self):
        self.funding_snapshot()
        now = self._retime_for_fee_checks()
        for leg in "ab":
            self.sample["funding_" + leg]["next_ts"] = now + 70_000
        self.sample["fee_b_updated_ms"] = now - 2_990_000
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "eligible")
        self.sample["fee_b_updated_ms"] -= 1
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile), (None, "fee_freshness"))
        overrides = dict(self.profile, fee_overrides={"binance": 0.0005})
        self.assertEqual(replay.evaluate_funding(self.sample, overrides)[1], "eligible")

    def test_ema_funding_blackout_and_deadline(self):
        self.sample["funding_a"] = {"rate": 0.0, "next_ts": 700_000}
        self.sample["funding_b"] = {"rate": 0.0, "next_ts": 800_000}
        self.assertEqual(replay.evaluate(self.sample, self.profile)[1], "funding_blackout")
        self.sample["funding_a"]["next_ts"] += 1
        entry, _ = replay.evaluate(self.sample, self.profile)
        self.assertEqual(entry["funding_deadline_ms"], 640_001)
        self.sample["recorded_ms"] = 640_001
        for key in ("book_a", "book_b"):
            self.sample[key].update(updated_ms=640_000, received_ms=640_001)
        result = replay.simulate_exit([self.sample], entry, self.profile)
        self.assertEqual(result["outcome"], "UNRESOLVED")
        self.assertEqual(result["unresolved_reason"], "observation_gap")

        def continuous_books():
            for stamp in range(entry["recorded_ms"], entry["funding_deadline_ms"], 750):
                row = copy.deepcopy(self.sample)
                row["recorded_ms"] = stamp
                for key in ("book_a", "book_b"):
                    row[key].update(updated_ms=stamp, received_ms=stamp)
                yield row
            yield self.sample

        result = replay.simulate_exit(continuous_books(), entry, self.profile)
        self.assertEqual(result["outcome"], "FUNDING_BOUNDARY")

    def funding_snapshot(self):
        # EGLD entry-size and fee example with synthetic depth.
        self.profile.update(
            notional_usdt=6, min_depth_percent=500, min_entry_spread=1,
            min_structural_deviation=0.35, hard_stop_percent=0.4,
        )
        self.sample["spread"].update(
            exchangeA="kucoin", exchangeB="binance", direction="kucoin>binance",
            has_structural_spread=False, spread=0.15854, bidA=2.527, askA=2.528,
            bidB=2.522, askB=2.523,
        )
        self.sample.update(
            fee_a=0.0006, fee_b=0.0005,
            funding_a={"rate": -0.004731, "next_ts": 169_643},
            funding_b={"rate": -0.00944243, "next_ts": 169_643},
        )
        self.sample["book_a"].update(bids=[[2.527, 20]], asks=[[2.528, 20]])
        self.sample["book_b"].update(bids=[[2.522, 20]], asks=[[2.523, 20]])
        for key in ("spec_a", "spec_b"):
            self.sample[key].update(price_tick=0.001, quantity_step=0.1)

    def test_funding_prices_the_actual_unwind_without_an_extra_ema_width_reserve(self):
        self.funding_snapshot()
        expected = replay.evaluate_funding(self.sample, self.profile)
        self.assertEqual(expected[1], "eligible")
        self.sample["spread"].update(askA=2.5271, bidB=2.5229)
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile), expected)

    def test_funding_audit_uses_the_same_quotes_and_vwap_budget_as_the_entry(self):
        self.funding_snapshot()
        self.sample["funding_b"]["next_ts"] = 180_000
        expected = replay.evaluate_funding(self.sample, self.profile)
        self.assertEqual(expected[1], "eligible")
        audit = {}
        with mock.patch.object(replay, "quote", wraps=replay.quote) as quote:
            result = replay.evaluate_funding(self.sample, self.profile, funding_audit=audit)
        self.assertEqual(result, expected)
        self.assertEqual(quote.call_count, 4)
        self.assertEqual(audit["settlement_ms"], 180_000)
        self.assertAlmostEqual(audit["edge_pct"], 0.471143)
        self.assertEqual(audit["qty"], expected[0]["quantity"])
        self.assertAlmostEqual(audit["unwind_pct"], -0.298990898)
        projected = (-0.004731 * 2.527 + 0.00944243 * 2.523) / 2.527 * 100
        self.assertAlmostEqual(audit["credit_pct"], projected * replay.FUNDING_HAIRCUT)
        self.assertEqual(audit["budget_pct"], expected[0]["headroom_pct"])

    def test_funding_audit_excludes_invalid_edges_and_stops_at_the_first_rejection(self):
        self.funding_snapshot()
        for field, value, reason in [
            ("funding_b", {"rate": -0.009, "next_ts": 160_000}, "funding_window"),
            ("funding_b", {"rate": 0.001, "next_ts": 169_643}, "funding_edge"),
            ("spread", dict(self.sample["spread"], direction="kucoin>other"), "direction"),
            ("fee_a_updated_ms", None, "fee_freshness"),
        ]:
            with self.subTest(reason=reason):
                row = {**self.sample, field: value}
                audit = {}
                result = replay.evaluate_funding(row, self.profile, funding_audit=audit)
                self.assertEqual(result, replay.evaluate_funding(row, self.profile))
                self.assertEqual(result, (None, reason))
                if reason == "fee_freshness":
                    self.assertEqual(set(audit), {"settlement_ms", "edge_pct"})
                else:
                    self.assertEqual(audit, {})

    def test_funding_notional_mismatch_cannot_create_credit_by_swapping_venues(self):
        self.profile.update(notional_usdt=6, min_depth_percent=500, hard_stop_percent=0.4)
        row = self.sample
        row.update(funding_a=dict(rate=-0.006, next_ts=200_000),
                   funding_b=dict(rate=-0.00962, next_ts=200_000))
        row["spread"].update(bidA=100.40, askA=100.41, spread=0.40)
        row["book_a"].update(bids=[[100.40, 2]], asks=[[100.41, 2]])
        reverse = self._swapped_venues(row)
        audits = []
        for book in [row, reverse]:
            audit = {}
            result = replay.evaluate_funding(book, self.profile, funding_audit=audit)
            self.assertEqual(result, replay.evaluate_funding(book, self.profile))
            self.assertEqual(result, (None, "funding_liquidation_budget"))
            self.assertLess(audit["budget_pct"], 0)
            self.assertAlmostEqual(audit["budget_pct"], audit["unwind_pct"] + audit["credit_pct"]
                                   - replay.FUNDING_MIN_PROFIT_PCT)
            audits.append(audit)
        for key in ("qty", "unwind_pct", "credit_pct", "budget_pct"):
            self.assertAlmostEqual(audits[0][key], audits[1][key])
        row["funding_b"]["rate"] = -0.0105
        a, b = [replay.evaluate_funding(book, self.profile)[0] for book in [row, reverse]]
        self.assertAlmostEqual(a["headroom_pct"], b["headroom_pct"])
        self.assertAlmostEqual(a["ioc_limit_a"], b["ioc_limit_b"])
        self.assertAlmostEqual(a["ioc_limit_b"], b["ioc_limit_a"])

    def test_funding_counts_do_not_credit_projected_payments_to_pnl(self):
        self.funding_snapshot()
        entry, reason = replay.evaluate_funding(self.sample, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertAlmostEqual(entry["initial_liquidation_net_pct"], -0.298990898)
        self.assertAlmostEqual(entry["initial_stop_net_pct"], -0.299464923)
        projected = (-0.004731 * 2.527 + 0.00944243 * 2.523) / 2.527 * 100
        self.assertAlmostEqual(entry["headroom_pct"], projected * 0.8 - 0.298990898 - 0.05)
        report = replay.summarize([self.sample, self.sample], self.profile)
        self.assertEqual(report["funding_capture"]["eligible_samples"], 2)
        self.assertEqual(report["funding_capture"]["distinct_route_settlements"], 1)
        self.assertEqual(report["confirmed_cycles"], [])
        self.assertEqual(report["reasons"], {"funding_priority": 2})

    def test_retained_and_unknown_captures_cannot_nominate_funding(self):
        self.funding_snapshot()
        rows = [dict(self.sample, capture_reason=kind, nomination_ms=99_950)
                for kind in ("unstable_l1_nomination", "low_volume_l1_nomination",
                             "outcome_followup", "unknown", None)]
        report = replay.summarize(rows, self.profile)
        self.assertEqual(report["entry_check_samples"], 0)
        self.assertEqual(report["funding_capture"]["eligible_samples"], 0)
        self.assertFalse(report["funding_capture"]["reasons"])
        self.assertEqual(report["reasons"], dict(unstable_l1_nomination=1,
                         low_volume_l1_nomination=1, outcome_followup=1, non_discovery=2))

    def test_funding_requires_both_schedules_correct_direction_and_sufficient_credit(self):
        self.funding_snapshot()
        self.sample["funding_b"] = None
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "funding_unavailable")
        self.sample["funding_b"] = {"rate": -0.00944243, "next_ts": 160_000}
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "funding_window")
        self.sample["funding_b"].update(next_ts=169_643, rate=0.001)
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "funding_edge")
        self.sample["funding_b"]["rate"] = -0.0065
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "funding_liquidation_budget")
        self.sample["funding_b"]["rate"] = -0.00944243
        self.profile["max_holding_time_ms"] = 0
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "eligible")
        self.sample["book_a"]["asks"] = [[2.528, 2.3], [2.529, 0.1]]
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "hard_stop_compatibility")

    def test_limit_prices_can_consume_funding_surplus(self):
        self.funding_snapshot()
        self.profile["hard_stop_percent"] = 0.5
        self.sample["book_a"]["bids"] = [[2.527, 2.3], [2.526, 20]]
        audit = {}
        result = replay.evaluate_funding(self.sample, self.profile, funding_audit=audit)
        self.assertEqual(result, replay.evaluate_funding(self.sample, self.profile))
        self.assertEqual(result, (None, "ioc_funding_budget"))
        self.assertGreater(audit["budget_pct"], 0)

    def test_negative_basis_can_breach_volume_tolerance_at_ioc_limits(self):
        self.funding_snapshot()
        self.profile.update(hard_stop_percent=0.5, volume_tolerance_pct=1.08)
        self.sample["book_a"].update(bids=[[2.523, 20]], asks=[[2.524, 20]])
        self.sample["book_b"].update(bids=[[2.526, 20]], asks=[[2.527, 20]])
        self.sample["spread"].update(
            bidA=2.523, askA=2.524, bidB=2.526, askB=2.527, spread=-0.15829
        )
        self.sample["spec_b"]["price_tick"] = 0.0001
        event, reason = replay.evaluate_funding(self.sample, self.profile)
        self.assertEqual(reason, "eligible")
        self.assertAlmostEqual(event["ioc_limit_b"], 2.527)
        self.assertAlmostEqual(event["ioc_movement_pct"], event["headroom_pct"] / 8)
        # A deeper buy book can still breach the upper bound at zero movement.
        self.sample["book_b"]["asks"] = [[2.527, 2.3], [2.5271, 20]]
        self.profile["volume_tolerance_pct"] = 1.0805
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "ioc_volume")
        self.profile["volume_tolerance_pct"] = 15
        self.assertEqual(replay.evaluate_funding(self.sample, self.profile)[1], "eligible")


if __name__ == "__main__":
    unittest.main()
