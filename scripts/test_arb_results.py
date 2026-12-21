import copy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import arb_results as results


class ResultsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.state = dict(after_id=12, as_of_ms=1700000000000, started_ms=1699999990000,
                          shadow_last_ms=1699999999000, data_errors=0, profile_id="real-default",
                          profile={"enabled": True}, goal_met=False,
                          ledger=dict(wins=0, verified_count=0, losses=0, unresolved_count=0,
                                      net_usdt=0.0, first_win_id=None, trades=[], clean=True),
                          analysis=dict(counts={"profile/book_freshness": 5}, paper_open=1,
                                        paper_totals={"profile": dict(wins=2, losses=0, incomplete=0,
                                                                      net_usdt=4.2)}))

    def test_book_failure_breakdown_and_single_retry_for_timeout_only(self):
        self.state["analysis"]["counts"].update({"invalid_book/kucoin": 3, "invalid_book/not_requested": 2})
        report = results.render(self.state, self.state["as_of_ms"])
        self.assertIn("Проверку не прошёл только KuCoin | 3", report)
        self.assertIn("хотя бы один из стаканов | 2", report)
        self.assertIn("до его обновления в текущем цикле", report)
        self.assertNotIn("L1 выше порога", report)
        err = results.subprocess.CalledProcessError
        ok = results.subprocess.CompletedProcess([], 0, stdout=b"{}")
        with patch.dict(results.os.environ, ARB_OBSERVER_HOST="192.0.2.1"), patch.object(
                results.time, "sleep") as pause, patch.object(results.subprocess, "run") as call:
            call.side_effect = [err(255, [], stderr=b"Connection timed out during banner exchange"), ok]
            self.assertEqual(results.fetch(12), {})
            self.assertEqual(call.call_count, 2)
            pause.assert_called_once_with(3)
            call.reset_mock()
            call.side_effect = [err(255, [], stderr=b"Host key verification failed")]
            with self.assertRaises(err):
                results.fetch(12)
            self.assertEqual(call.call_count, 1)

    def test_profile_table_separates_l1_budget_from_rejection_and_keeps_all_counts(self):
        counts = self.state["analysis"]["counts"]
        counts.update({"profile/book_skew": 2, "profile/eligible": 1, "l1/reached": 6,
                       "profile_l1/above/book_freshness": 1, "profile_l1/insufficient/book_freshness": 2,
                       "profile_l1/unknown/book_freshness": 2, "profile_l1/unknown/book_skew": 2,
                       "profile_l1/above/eligible": 1})
        report = results.render(self.state, self.state["as_of_ms"])
        self.assertIn("L1 выше порога | L1 на пороге или ниже | Недостаточно данных |", report)
        self.assertIn("актуальные комиссии обеих бирж", report)
        self.assertIn("стакан устарел или не прошёл проверку | 5 | 1 | 2 | 2 |", report)
        self.assertIn("время стаканов расходится | 2 | 0 | 0 | 2 |", report)
        self.assertIn("требуется подтверждение | 1 | 1 | 0 | 0 |", report)
        self.assertIn("| Всего | 8 | 2 | 2 | 4 |", report)
        del counts["profile_l1/unknown/book_skew"]
        report = results.render(self.state, self.state["as_of_ms"])
        self.assertNotIn("L1 выше порога", report)
        self.assertIn("время стаканов расходится | 2 |", report)

    def test_distinguishes_funding_checks_archive_skips_and_live_routes(self):
        analysis = self.state["analysis"]
        analysis["counts"].update({"funding/funding_window": 24, "funding/funding_edge": 3,
                                   "funding/book_skew": 1, "skipped_overload": 14})
        analysis["reasons"] = [
            dict(pair="XDUSDT", reason="diagnostic_entry_budget", count=42),
            dict(pair="CUSDT", reason="book_freshness", count=5),
        ]
        report = results.render(self.state, self.state["as_of_ms"])
        self.assertIn("Пропущено при чтении архива — 14", report)
        self.assertIn("shadow_dropped_batches_total", report)
        self.assertNotIn("XDUSDT", report)
        self.assertIn("CUSDT | стакан устарел или не прошёл проверку | 5", report)
        self.assertNotIn("В старом срезе", report)
        self.assertIn("Фандинг проверен на 28 снимках", report)
        self.assertIn("время расчёта не подходит для входа | 24", report)
        self.assertIn("разница ставок в выбранном направлении ниже порога | 3", report)
        self.assertIn("время стаканов расходится | 1", report)

    def test_funding_routes_show_unpriced_and_negative_without_claiming_profit(self):
        t = self.state["as_of_ms"]
        sample = dict(pair="HANAUSDT", direction="binance>kucoin", count=8, priced=3, edge_pct=.135,
                      reason="funding_liquidation_budget", recorded_ms=t, settlement_ms=t+180_000)
        self.state["analysis"]["funding_routes"] = [
            dict(sample, qty=380, unwind_pct=-.31, credit_pct=.108, budget_pct=-.252),
            dict(sample, pair="TNSRUSDT", priced=0, reason="book_skew")]
        report = results.render(self.state, t)
        live, detail = report.split("### Какие пары проверены перед фандингом")
        self.assertNotIn("HANAUSDT", live)
        self.assertIn("HANAUSDT | binance → kucoin | 3 / 8", detail)
        self.assertIn("0.135000 | 380 | -0.310000 | +0.108000 | -0.252000", detail)
        self.assertIn("— | — | — | — | время стаканов расходится", detail)

    def test_discovery_is_separate_from_book_coverage_and_real_fills(self):
        state = self.state
        t = state["as_of_ms"]
        self.assertNotIn("Первые цены на биржах", results.render(state, t))
        q = dict(pair="ZKPUSDT", direction="kucoin>binance", count=3, spread=1.0079,
                 structural_spread=0.1234, reason="unverified", recorded_ms=t)
        state["analysis"]["discovery_l1"] = dict(
            snapshots=4, rows=4, errors=1, latest_ms=t, top=[q, dict(
                q, pair="ABCUSDT", count=1, reason="stable", spread=1.001)])
        report = results.render(state, t)
        live, rest = report.split("## Первые цены на биржах")
        best, books = rest.split("## Проверка входов на записанных стаканах")
        self.assertNotIn("ZKPUSDT", live + books)
        self.assertIn("ZKPUSDT | kucoin → binance | 1.0079 | — | EMA не подтверждена | 3", best)
        self.assertIn("0.1234 | направление подтверждено | 1", best)
        self.assertIn("Ошибок чтения котировок — 1", best)
        self.assertIn("стакан устарел или не прошёл проверку | 5", books)

    def test_profile_breakdown_survives_diagnostic_top_and_warns_for_old_snapshots(self):
        analysis = self.state["analysis"]
        analysis["counts"] = {"profile/book_freshness": 614, "profile/book_skew": 22,
                              "profile/structural_regime": 230, "l1/unstable": 854, "l1/below": 12}
        analysis["reasons"] = [
            dict(pair=f"D{i}USDT", reason="diagnostic_entry_budget", count=1000) for i in range(16)]
        ordinary = dict(pair="PUSDT", reason="structural_regime", count=230)
        report = results.render(self.state, self.state["as_of_ms"])
        self.assertIn("В старом срезе", report)
        self.assertIn("0 из 866 обычных снимков", report)
        self.assertIn("фильтр устойчивости спреда | 230", report)
        self.assertNotIn("D0USDT", report)
        analysis["reasons"][-1] = ordinary
        report = results.render(self.state, self.state["as_of_ms"])
        self.assertIn("230 из 866 обычных снимков", report)
        self.assertIn("PUSDT | фильтр устойчивости спреда | 230", report)
        analysis["reasons"][-1] = analysis["reasons"][0]
        analysis["profile_reasons"] = [ordinary]
        report = results.render(self.state, self.state["as_of_ms"])
        self.assertNotIn("В старом срезе", report)
        self.assertIn("PUSDT | фильтр устойчивости спреда | 230", report)
        self.assertNotIn("D0USDT", report)

    def test_profile_route_times_and_public_snapshot_peak_are_independent(self):
        analysis = self.state["analysis"]
        t = 1_797_690_818_676
        public = dict(pair="DOSUSDT", direction="binance>kucoin", count=2, spread=1.5715,
                      structural_spread=1.7061, reason="unverified", recorded_ms=t)
        analysis["discovery_l1"] = dict(snapshots=93, rows=2, errors=0, latest_ms=t, top=[public])
        analysis["counts"] = {"profile/structural_regime": 3}
        analysis["profile_reasons"] = [dict(pair="DOSUSDT", reason="structural_regime", count=3)]
        analysis["profile_routes"] = [dict(pair="DOSUSDT", direction="binance>kucoin",
                                           reason="structural_regime", count=3, first_ms=t+324,
                                           last_ms=t+535, peak_ms=t+427, peak_spread_pct=1.4321)]
        report = results.render(self.state, self.state["as_of_ms"])
        public, books = report.split("## Проверка входов на записанных стаканах")
        self.assertIn("1.5715 | — | EMA не подтверждена | 2 | 19.12.2026 16:33:38.676", public)
        self.assertNotIn("1.5715", books)
        self.assertIn("DOSUSDT | binance → kucoin | фильтр устойчивости спреда | 3 | "
                      "19.12.2026 16:33:39.000 | 19.12.2026 16:33:39.211 | 1.4321 | "
                      "19.12.2026 16:33:39.103", books)
        self.assertIn("отдельным публикациям сканера", books)
        self.assertNotIn("### Какие пары проверял наблюдатель", books)

    def test_depth_examples_show_both_legs_and_distinguish_ticker_from_full_lot(self):
        state = self.state
        now = state["as_of_ms"]
        self.assertNotIn("Хватает ли монет", results.render(state, now))
        state["analysis"]["depth_examples"] = [
            dict(pair="DOSUSDT", direction="binance>kucoin", recorded_ms=1_797_685_359_900,
                 sell_quantity=1100, buy_quantity=10, quantity=110, l1_pct=1.7235,
                 sell_vwap=0.05312, buy_vwap=0.0531563636364,
                 hurdle_pct=1.7161235, gross_pct=-0.06840, required_pct=1.7144, net_pct=-2.0368)]
        report = results.render(state, now)
        live, rest = report.split("## Проверка входов на записанных стаканах")
        books, paper = rest.split("## Виртуальные сделки")
        self.assertNotIn("DOSUSDT", live + paper)
        self.assertIn("Только диагностика", books)
        self.assertIn("Актуальность комиссий, фандинг и доступность входа на счёте", books)
        self.assertIn("Выход учитывает четыре комиссии", books)
        self.assertIn("19.12.2026 15:02:39.900 | DOSUSDT | binance → kucoin | "
                      "1100 / 10 | 110 | 0.05312 / 0.0531563636 | 1.7235 / 1.7161 | -0.0684 / 1.7144 | -2.0368", books)

        self.assertIn("-2.0368 | — |", books)
        state["analysis"]["depth_examples"][0]["paired_capacity"] = 20
        self.assertIn("-2.0368 | 20 |", results.render(state, now))

    def test_stop_rejections_show_measured_subset_and_nearest_estimates_only_in_book_section(self):
        now = self.state["as_of_ms"]
        analysis = self.state["analysis"]
        analysis["counts"]["profile/hard_stop_compatibility"] = 9
        self.assertNotIn("### Отказы по стопу", results.render(self.state, now))
        row = dict(pair="TESTUSDT", direction="kucoin>binance", recorded_ms=now - 123,
                   quantity=270, gross_pct=2.06635, required_pct=1.2712, stop_pct=-0.5,
                   floor_pct=-0.42, stop_net_pct=-0.50969, shortfall_pp=0.08969,
                   at_or_below_stop=3, reserve_only=0, one_tick_net_pct=-0.31312)
        analysis["stop_rejections"] = [row, dict(row, direction="binance>kucoin", at_or_below_stop=1,
                                                reserve_only=2, stop_net_pct=-0.4201, shortfall_pp=0.0001,
                                                one_tick_net_pct=None)]
        live, rest = results.render(self.state, now).split("## Проверка входов на записанных стаканах")
        books, paper = rest.split("## Виртуальные сделки")
        self.assertNotIn("TESTUSDT", live + paper)
        self.assertIn("На 6 из 9 снимков", books)
        self.assertIn("На уровне стопа -0.5000% или ниже — 4", books)
        self.assertIn("Только в резерве на проскальзывание — 2", books)
        self.assertIn("оценка немедленного закрытия", books)
        self.assertIn("строго выше -0.4200%", books)
        self.assertLess(books.index("binance → kucoin"), books.index("kucoin → binance"))
        self.assertIn(f"{results.stamp_ms(now - 123)} | TESTUSDT | binance → kucoin | "
                      "1 | 2 | 270 | 2.0663 / 1.2712 | -0.4201 | 0.0001 | — |", books)
        self.assertIn("По одному шагу, %", books)
        self.assertIn("-0.5097 | 0.0897 | -0.3131 |", books)

    def test_min_lot_uses_profile_reserve_and_keeps_snapshot_results_separate(self):
        state = self.state
        now = state["as_of_ms"]
        state["profile"].update(notional_usdt=12.5, volume_tolerance_pct=8, min_depth_percent=250)
        analysis = state["analysis"]
        analysis["counts"].update({"min_lot/no_smaller_lot": 3, "min_lot/eligible": 2,
                                   "min_lot/reserve_depth": 4, "min_lot/ioc_volume": 1})
        row = dict(pair="TESTUSDT", direction="kucoin>binance", recorded_ms=now,
                   default_quantity=110, quantity=102.5, gross_pct=1.50421, required_pct=1.41,
                   stop_net_pct=-0.22811, reason="ioc_entry_budget")
        analysis["execution"] = [dict(row, pair="FIRSTUSDT", l1_pct=1.60),
                                 dict(row, pair="THINUSDT", l1_pct=1.60, stop_net_pct=None)]
        analysis["lot_trials"] = [row, dict(row, pair="OTHERUSDT", stop_net_pct=None, reason="entry_depth")]
        analysis["profile_reasons"] = [dict(pair="ABCUSDT", reason="book_freshness", count=5)]
        report = results.render(state, now)
        before, rest = report.split("### Проверка меньшего лота для EMA")
        block, after = rest.split("### Проверка стандартного лота")
        self.assertIn("FIRSTUSDT | 102.5 | 1.6000 | 1.5042 | 1.4100 | -0.2281 |", before)
        self.assertIn("THINUSDT | 102.5 | 1.6000 | 1.5042 | 1.4100 | — |", before)
        for section in (before, block):
            self.assertIn("меньшую из двух оценок в процентах от номиналов бирж A и B", section)
        self.assertNotIn("TESTUSDT", before + after)
        self.assertIn("отдельные снимки без подтверждения входа", block)
        self.assertIn("12.5 USDT с допуском ±8%", block)
        self.assertIn("Резерв глубины остался прежним — 31.25 USDT", block)
        self.assertIn("Всего снимков — 10. Без меньшего лота в пределах допуска — 3.", block)
        self.assertIn("Проверка меньшего лота пройдена в 2 из 7", block)
        self.assertIn("мало ликвидности — 4", block)
        self.assertIn("объём по лимитной цене вне допуска — 1", block)
        self.assertIn(f"{results.stamp(now)} | TESTUSDT | kucoin → binance | 110 → 102.5 | "
                      "1.5042 | 1.4100 | -0.2281 | не хватает запаса при лимитной цене", block)
        self.assertIn("1.4100 | — | недостаточно глубины для входа", block)
        self.assertIn("ABCUSDT | стакан устарел или не прошёл проверку | 5", after)
        self.assertNotIn("min_lot", report)

    def test_min_lot_omits_empty_section_and_handles_no_smaller_quantity(self):
        now = self.state["as_of_ms"]
        analysis = self.state["analysis"]
        self.assertNotIn("меньшего лота", results.render(self.state, now))
        analysis["lot_trials"] = []
        analysis["counts"]["min_lot/eligible"] = 0
        self.assertNotIn("меньшего лота", results.render(self.state, now))
        analysis["counts"]["min_lot/no_smaller_lot"] = 5
        report = results.render(self.state, now)
        self.assertIn("Без меньшего лота в пределах допуска — 5", report)
        self.assertNotIn("0 из 0", report)
        self.assertNotIn("Цель на каждой бирже", report)
        self.assertNotIn("Почему не подошёл обычный лот", report)

    def test_min_lot_paper_totals_and_details_are_labelled_only_in_models(self):
        now = self.state["as_of_ms"]
        analysis = self.state["analysis"]
        analysis["paper_totals"]["min_lot"] = dict(wins=1, losses=0, incomplete=0, net_usdt=0.01)
        analysis["paper_closed"] = [dict(lane="min_lot", pair="TESTUSDT", entry_ms=now-500,
                                         end_ms=now, outcome="TP", entry_gross_pct=1.17, net_usdt=0.01)]
        live, paper = results.render(self.state, now).split("## Виртуальные сделки")
        self.assertNotIn("меньшим лотом", live)
        self.assertIn("прибыльных пар 0", live)
        self.assertIn("Профиль с меньшим лотом — прибыльных 1", paper)
        self.assertIn("TESTUSDT | Профиль с меньшим лотом | 1.1700", paper)
        self.assertIn("меняется только количество монет", paper)
        self.assertIn("включая глубину стаканов и расходы", paper)

    def test_signed_convergence_for_balanced_verified_pairs_and_overlapping_rejections(self):
        row = dict(id=14, pair="EXAMPLEUSDT", entry_time=1700000000000, exit_time=1700000001000,
                   status="CLOSED", close_reason="TP", verified=True, balanced=True,
                   opened_qty_a=3, entry_price_a=2, net_usdt=0.018, gross_pnl=0.024,
                   commission_cost=0.012, funding_cost=-0.006)
        self.state["ledger"].update(trades=[
            row, dict(row, id=15, gross_pnl=-0.006, funding_cost=0, net_usdt=-0.018),
            dict(row, id=16, verified=False), dict(row, id=17, balanced=False),
        ])
        self.state["analysis"]["counts"]["l1/unstable"] = 37
        report = results.render(self.state, self.state["as_of_ms"])
        table = report.split("### Покрыло ли сужение спреда расходы")[1].split("## Проверка входов")[0]
        self.assertIn("14 | +40.00 | 20.00 | -10.00 | +30.00", table)
        self.assertIn("15 | -10.00 | 20.00 | 0.00 | -30.00", table)
        self.assertNotIn("| 16 |", table)
        self.assertNotIn("| 17 |", table)
        self.assertIn("Для 37 обычных снимков", report)

    def test_actual_gaps_use_the_same_short_and_long_at_exit_and_signed_funding(self):
        row = dict(id=14, pair="EXAMPLEUSDT", entry_time=1700000000000, exit_time=1700000001000,
                   status="CLOSED", accounting_status="VERIFIED", close_reason="TP", verified=True,
                   balanced=True, exchange_a="binance", exchange_b="kucoin", short_leg="A",
                   opened_qty_a=3, opened_qty_b=3, closed_qty_a=3, closed_qty_b=3,
                   entry_price_a=2.01, entry_price_b=2, exit_price_a=1.998, exit_price_b=2,
                   gross_pnl=.036, commission_cost=.012, funding_cost=.003, net_usdt=.021,
                   exit_signal=dict(price_a=99, price_b=98))
        reverse = dict(row, id=15, short_leg="B", gross_pnl=-.036,
                       funding_cost=-.018, net_usdt=-.030)
        self.state["ledger"].update(trades=[row, reverse, dict(row, id=16, closed_qty_b=None)],
                                    verified_count=3)
        report = results.render(self.state, self.state["as_of_ms"])
        table = report.split("### Разница цен по исполнениям, USDT за монету")[1].split("## Проверка")[0]
        self.assertIn("14 | EXAMPLEUSDT | binance / kucoin | 3 | +0.01 | -0.002 | +0.005 |", table)
        self.assertIn("15 | EXAMPLEUSDT | kucoin / binance | 3 | -0.01 | +0.002 | -0.008 |", table)
        self.assertIn("| 14 | binance | шорт | 2.01 | 1.998 | +0.03600000 | — |", table)
        self.assertIn("| 15 | binance | лонг | 2.01 | 1.998 | -0.03600000 | — |", table)
        self.assertNotIn("| 16 |", table)
        marks = dict(l2_price_runs=4, l2_polls=5, l2_worst_changes_a=0, l2_worst_changes_b=3)
        row["exit_signal"]["exit_marks"] = marks
        fresh = results.render(self.state, self.state["as_of_ms"])
        self.assertIn("| 14 | binance | шорт | 2.01 | 1.998 | +0.03600000 | 0 |", fresh)
        self.assertIn("| 15 | kucoin | шорт | 2 | 2 | +0.00000000 | 3 |", fresh)
        marks["l2_worst_changes_b"] = 4
        self.assertIn("| 14 | binance | шорт | 2.01 | 1.998 | +0.03600000 | — |",
                      results.render(self.state, self.state["as_of_ms"]))

    def test_old_gap_requires_a_unique_side_and_all_four_balanced_quantities(self):
        row = dict(status="CLOSED", accounting_status="VERIFIED", verified=True, balanced=True,
                   exchange_a="binance", exchange_b="kucoin", opened_qty_a=2, opened_qty_b=2,
                   closed_qty_a=2, closed_qty_b=2, entry_price_a=100, entry_price_b=101,
                   exit_price_a=102, exit_price_b=102, gross_pnl=2, commission_cost=.05,
                   funding_cost=-.17, net_usdt=2.12)
        self.assertEqual(results.execution_spreads(row), ("kucoin", "binance", 2, 1, 0, 1.06))
        flat = dict(row, exit_price_a=101, gross_pnl=0, net_usdt=.12)
        self.assertIsNone(results.execution_spreads(flat))
        self.assertEqual(results.execution_spreads(dict(flat, short_leg="B"))[3:], (1, 1, 1.06))
        for changed in [
            dict(verified=False), dict(balanced=False), dict(status="OPEN"),
            dict(accounting_status="FUNDING_PENDING"), dict(exchange_a="kucoin"),
            dict(short_leg="A"), dict(short_leg=None), dict(short_leg="X"),
            dict(closed_qty_a=1), dict(opened_qty_b=1, closed_qty_b=1),
            dict(entry_price_b=0), dict(exit_price_b=None), dict(exit_price_a=float("nan")),
            dict(closed_qty_b=True), dict(funding_cost=float("inf")),
            dict(gross_pnl=-1), dict(net_usdt=1.95),
        ]:
            with self.subTest(changed=changed):
                self.assertIsNone(results.execution_spreads(dict(row, **changed)))
        for missing in row:
            with self.subTest(missing=missing):
                self.assertIsNone(results.execution_spreads({k: v for k, v in row.items() if k != missing}))

    def test_paper_only_then_first_and_final_real_alert_once(self):
        with patch.object(results, "fetch", return_value=self.state), patch.object(results, "notify") as alert:
            self.assertFalse(results.sync(self.out, 12))
            alert.assert_not_called()
            self.state["ledger"].update(wins=1, verified_count=2, first_win_id=14, net_usdt=-0.04)
            self.assertFalse(results.sync(self.out, 12))
            self.assertFalse(results.sync(self.out, 12))
            alert.assert_called_once()
            self.assertIn("№14", alert.call_args.args[0])
            self.state["ledger"].update(wins=2, verified_count=3, net_usdt=0.01)
            self.state["goal_met"] = True
            self.assertTrue(results.sync(self.out, 12))
            self.assertTrue(results.sync(self.out, 12))
            self.assertEqual(alert.call_count, 2)
            self.assertTrue((self.out / "complete").exists())

    def test_missing_books_have_no_net_and_paper_profit_stays_separate(self):
        now = self.state["as_of_ms"]
        row = dict(lane="ema_next", pair="ALLOUSDT", entry_ms=now-993, end_ms=now,
                   outcome="MISSING_BOOKS", entry_gross_pct=0.70567, net_usdt=None)
        self.state["analysis"]["paper_closed"] = [row, dict(row, lane="tight_next", outcome="TP",
                                                            entry_gross_pct=0.65239,
                                                            entry_vwap_gross_pct=0.7001, net_usdt=0.011)]
        report = results.render(self.state, now)
        live, paper = report.split("## Виртуальные сделки")
        self.assertIn("прибыльных пар 0", live)
        self.assertNotIn("ALLOUSDT", live)
        self.assertIn("Ожидается первый снимок", live)
        self.assertIn("0.7057 | — | 0.993 | нет оценки выхода более 750 мс | —", paper)
        self.assertIn("0.7001 | 0.6524 | 0.993 | цель | +0.01100000", paper)

    def test_prices_only_seen_separately_have_their_own_incomplete_count(self):
        now = self.state["as_of_ms"]
        row = dict(lane="profile", pair="TESTUSDT", entry_ms=now-200, end_ms=now,
                   outcome="ENTRY_NOT_JOINT", entry_gross_pct=1.1, net_usdt=None)
        analysis = self.state["analysis"]
        analysis["paper_closed"] = [row, dict(row, outcome="EXIT_NOT_JOINT")]
        analysis["paper_totals"]["profile"].update(incomplete=4, ONE_SIDED=1,
                                                   ENTRY_NOT_JOINT=1, EXIT_NOT_JOINT=2)
        live, paper = results.render(self.state, now).split("## Виртуальные сделки")
        self.assertNotIn("TESTUSDT", live)
        self.assertIn("одна доступная сторона 1, цены только по отдельности 3", paper)
        for action in ("входа", "выхода"):
            self.assertIn(f"цены {action} на весь объём видны только по отдельности | —", paper)

    def test_mark_estimated_metadata_only_for_the_affected_model(self):
        now = self.state["as_of_ms"]
        row = dict(lane="tight_next", pair="DOSUSDT", entry_ms=now-316, end_ms=now,
                   outcome="NO_ENTRY_QUOTE", entry_gross_pct=1.73598, net_usdt=None)
        self.state["analysis"]["paper_closed"] = [row, dict(row, estimated_metadata=True)]
        live, paper = results.render(self.state, now).split("## Виртуальные сделки")
        self.assertNotIn("(оценочные данные)", live)
        self.assertEqual(paper.count("(оценочные данные)"), 1)
        self.assertIn("хотя бы на одном снимке", paper)

    def test_paper_l1_stop_and_unavailable_ticker_have_separate_unpriced_outcomes(self):
        now = self.state["as_of_ms"]
        row = dict(lane="profile", pair="TESTUSDT", entry_ms=now-610, end_ms=now,
                   outcome="L1_HARD_STOP", entry_gross_pct=1.2, net_usdt=None)
        self.state["analysis"]["paper_closed"] = [row, dict(row, outcome="L1_UNAVAILABLE")]
        live, paper = results.render(self.state, now).split("## Виртуальные сделки")
        self.assertNotIn("TESTUSDT", live)
        self.assertIn("стоп по лучшим ценам, стоимость выхода неизвестна | —", paper)
        self.assertIn("не удалось проверить стоп по лучшим ценам | —", paper)
        self.assertIn("Сохранённая номинация не даёт текущих цен", paper)

    def test_display_reconciled_costs_and_exit_signal_only_where_available(self):
        now = self.state["as_of_ms"]
        row = dict(id=14, pair="EXAMPLEUSDT", entry_time=now-1234, exit_time=now,
                   status="CLOSED", close_reason="HARD_STOP", verified=True, net_usdt=-0.017,
                   gross_pnl=-0.005, commission_cost=0.012, funding_cost=0.0,
                   exit_signal=dict(source="L2", net_pct=-0.37, worst_pct=-0.41))
        pending = dict(row, id=13, verified=False, issue="pending", commission_cost=9.87654321)
        del pending["exit_signal"]
        self.state["ledger"].update(trades=[row, pending], losses=1, unresolved_count=1,
                                    verified_count=1, net_usdt=-0.017)
        report = results.render(self.state, now)
        self.assertIn("1.234 | -0.00500000 | 0.01200000 | 0.00000000 | L2 | -0.3700 | -0.4100", report)
        self.assertIn("1.234 | — | — | — | — | — | —", report)
        self.assertNotIn("9.87654321", report)
        row.update(observed_ms={"entry_a": 950, "exit_a": 614}, exchange_a="binance", exchange_b="kucoin")
        row["exit_signal"]["exit_marks"] = dict(best_limit_pct=-0.109, best_limit_ms=now-234,
            worst_limit_pct=-0.41, best_vwap_pct=-0.065, partial=True, l2_price_runs=4,
            max_l2_gap_ms=280, l2_polls=32)
        self.state["book_capture_errors"] = 1
        report = results.render(self.state, now)
        self.assertIn("14 | -0.0650 | -0.1090 | -0.4100 | 1.000 | 4 | 280 | частичная", report)
        self.assertIn("14 | binance | 950 | 614", report)
        self.assertIn("14 | kucoin | — | —", report)
        self.assertIn("Ошибок архивации стаканов — 1", report)

    def test_exit_stop_separates_decision_from_setting_and_keeps_legacy_reports(self):
        now = self.state["as_of_ms"]
        row = dict(id=14, pair="EXAMPLEUSDT", entry_time=now-1234, exit_time=now,
                   status="CLOSED", close_reason="HARD_STOP", verified=True, net_usdt=-.017,
                   gross_pnl=-.005, commission_cost=.012, funding_cost=0.)
        l2 = dict(source="L2", net_pct=-.25, worst_pct=-.39, hard_stop_pct=.4)
        l1 = dict(source="L1", net_pct=-.38)
        trades = [dict(row, exit_signal=l2), dict(row, id=13, exit_signal=l1), dict(row, id=15)]
        self.state["ledger"].update(trades=trades, verified_count=3, losses=3, net_usdt=-.051)
        legacy = results.render(self.state, now)
        self.assertNotIn("Проверка стопа при выходе", legacy)
        for value in (None, False, "PRIVATE", float("nan"), float("-inf"), -(10**500), -.38):
            with self.subTest(stop=value):
                l2["stop_pct"] = value
                self.assertEqual(results.render(self.state, now), legacy)
        l2["stop_pct"] = -.40321
        l1["stop_pct"] = -.38
        report = results.render(self.state, now)
        self.assertEqual(report.count("Проверка стопа при выходе"), 1)
        self.assertIn("| 14 | L2 | -0.39000 | -0.40321 | 0.40000 |", report)
        self.assertIn("| 13 | L1 | -0.38000 | -0.38000 | — |", report)
        self.assertIn("**-0.05100000 USDT**", report)

    def test_exit_depth_reasons_follow_the_venues_of_each_trade(self):
        now = self.state["as_of_ms"]
        row = dict(id=14, pair="EXAMPLEUSDT", entry_time=now-1234, exit_time=now,
                   status="CLOSED", close_reason="HARD_STOP", verified=True, net_usdt=-0.017,
                   gross_pnl=-0.005, commission_cost=0.012, funding_cost=0.0,
                   exchange_a="kucoin", exchange_b="binance")
        reverse = dict(row, id=13, exchange_a="binance", exchange_b="kucoin")
        self.state["ledger"].update(trades=[row, reverse], verified_count=2, losses=2, net_usdt=-0.034)
        for trade in (row, reverse):
            trade["exit_signal"] = dict(source="L1", exit_marks=dict(
                l2_polls=0, l1_polls=10, missing_polls=4, max_l2_gap_ms=700))
        old = results.render(self.state, now)
        self.assertNotIn("Почему не удалось оценить выход", old)
        marks = row["exit_signal"]["exit_marks"]
        for invalid in (None, ["missing_a"], {}, {"depth_a": 0, "depth_b": False, "changed": 0.1},
                        {"skew": -2, "invalid_a": "2", "PRIVATE": 123}, {"skew": 2**64},
                        {"depth_a": 10, "missing_b": 5}):
            with self.subTest(invalid=invalid):
                marks["l2_rejections"] = invalid
                self.assertEqual(results.render(self.state, now), old)
        marks["l2_rejections"] = dict(missing_a=1, exchange_age_b=3, depth_b=4, changed=2, skew=4,
                                      PRIVATE=123, invalid_a=True)
        reverse["exit_signal"]["exit_marks"]["l2_rejections"] = dict(
            missing_a=7, receipt_age_b=1, invalid_a=4)
        report = results.render(self.state, now)
        self.assertEqual(report.count("Почему не удалось оценить выход"), 1)
        self.assertIn("только первая причина", report)
        self.assertIn("| 14 | kucoin | нет стакана | 1 |", report)
        self.assertIn("| 14 | binance | время обновления на бирже вне допуска | 3 |", report)
        self.assertIn("| 14 | binance | не удалось оценить весь объём | 4 |", report)
        self.assertIn("| 14 | kucoin | стакан изменился при повторной проверке | 2 |", report)
        self.assertIn("| 14 | обе | разница во времени получения больше 400 мс | 4 |", report)
        self.assertIn("| 13 | binance | нет стакана | 7 |", report)
        self.assertIn("| 13 | kucoin | время получения стакана вне допуска | 1 |", report)
        self.assertIn("| 13 | binance | ошибка на первом уровне стакана | 4 |", report)
        self.assertNotIn("PRIVATE", report)
        self.assertIn("**-0.03400000 USDT**", report)

    def test_entry_check_estimates_never_replace_actual_profit(self):
        now = self.state["as_of_ms"]
        value = dict(prices=[20.1, 20.0], spread_pct=0.5, budget_pct=0.125,
                     net_pct=-0.25, worst_pct=-0.27, credit_pct=0.425)
        check = dict(quote_ms=now-1000, updated_ms=[now-1150, now-1040], fee_rates=[0.0005, 0.0006],
                     vwap=value, ioc=dict(value, spread_pct=0.4, budget_pct=0.025, worst_pct=-0.37))
        row = dict(id=14, pair="TESTUSDT", entry_time=now-1200, exit_time=now, status="CLOSED",
                   close_reason="HARD_STOP", verified=True, net_usdt=-0.017, gross_pnl=-0.005,
                   commission_cost=0.012, funding_cost=0.0, entry_check=check)
        self.state["ledger"].update(trades=[row, dict(row, id=13, verified=False)],
                                    verified_count=1, unresolved_count=1, losses=1, net_usdt=-0.017)
        report = results.render(self.state, now)
        self.assertIn("| 14 | VWAP | 150 / 40 | 0.50000 | 0.12500 | -0.25000 | -0.27000 | — | 0.42500 |", report)
        self.assertIn("| 14 | IOC | 150 / 40 | 0.40000 | 0.02500 | -0.25000 | -0.37000 | — | 0.42500 |", report)
        check["vwap"]["worst_stop_pct"] = -0.27135
        check["ioc"]["worst_stop_pct"] = -0.37148
        report = results.render(self.state, now)
        self.assertIn("Проверка стопа при входе, %", report)
        self.assertIn("-0.27000 | -0.27135 | 0.42500 |", report)
        self.assertIn("-0.37000 | -0.37148 | 0.42500 |", report)
        self.assertNotIn("| 13 | IOC |", report)
        self.assertIn("**-0.01700000 USDT**", report)
        for mode in ("vwap", "ioc"):
            check[mode].update(net_pct=None, worst_pct=None, worst_stop_pct=None, credit_pct=None)
        self.assertIn("0.12500 | — | — | — | — |", results.render(self.state, now))

    def test_entry_exit_depth_uses_the_short_leg_and_only_the_increment_over_worst(self):
        now = self.state["as_of_ms"]
        value = dict(spread_pct=.5, budget_pct=.125, net_pct=-.25, worst_pct=-.27, credit_pct=None)
        check = dict(quote_ms=now-1000, updated_ms=[now-1150, now-1040], vwap=value, ioc=value)
        row = dict(id=14, pair="TESTUSDT", entry_time=now-1200, exit_time=now, status="CLOSED",
                   close_reason="HARD_STOP", verified=True, balanced=True, net_usdt=-.017, gross_pnl=-.005,
                   commission_cost=.012, funding_cost=0, exchange_a="kucoin", exchange_b="binance",
                   short_leg="A", entry_check=check)
        reverse = dict(row, id=15, short_leg="B", entry_check=dict(check))
        self.state["ledger"].update(trades=[row, reverse, dict(row, id=16, verified=False)],
                                    verified_count=2, unresolved_count=1, losses=2, net_usdt=-.034)
        old_report = results.render(self.state, now)
        self.assertNotIn("Выход без лучшего уровня", old_report)
        check["exit_depth"] = None
        self.assertEqual(results.render(self.state, now), old_report)
        buy = dict(best_price=99, best_qty=3.25, worst_price=100, after_best_price=100.25)
        sell = dict(best_price=201, best_qty=2, worst_price=200, after_best_price=199.9)
        check["exit_depth"] = [buy, sell]
        reverse["entry_check"]["exit_depth"] = [dict(sell, after_best_price=200), buy]
        report = results.render(self.state, now)
        self.assertEqual(report.count("### Выход без лучшего уровня"), 1)
        self.assertIn("не означает исполнения", report)
        self.assertIn("без повторного учёта комиссий", report)
        self.assertIn("| 14 | kucoin | покупка | 99 | 3.25 | 100 | 100.25 | 25.00 |", report)
        self.assertIn("| 14 | binance | продажа | 201 | 2 | 200 | 199.9 | 5.00 |", report)
        self.assertIn("| 15 | kucoin | продажа | 201 | 2 | 200 | 200 | 0.00 |", report)
        self.assertIn("| 15 | binance | покупка | 99 | 3.25 | 100 | 100.25 | 25.00 |", report)
        self.assertNotIn("| 16 | kucoin |", report)
        self.assertIn("**-0.03400000 USDT**", report)

    def test_entry_exit_depth_distinguishes_missing_books_and_missing_size_after_removal(self):
        book = dict(best_price=.00025, best_qty=4200, worst_price=.00024, after_best_price=None)
        row = dict(id=14, exchange_a="binance", exchange_b="kucoin", short_leg="B",
                   entry_check=dict(exit_depth=[book, None]))
        lines = results.entry_exit_depth([row])
        self.assertIn("| 14 | binance | продажа | 0.00025 | 4200 | 0.00024 | — | — |", lines)
        self.assertIn("| 14 | kucoin | покупка | — | — | — | — | — |", lines)
        self.assertEqual(results.entry_exit_depth([dict(row, short_leg=None)]), [])
        self.assertEqual(results.entry_exit_depth([dict(row, entry_check=dict(exit_depth=[book]))]), [])
        for bad in [{}, dict(book, worst_price=0), dict(book, after_best_price=.00025),
                    dict(book, best_qty=float("nan"))]:
            row["entry_check"]["exit_depth"] = [bad, book]  # The second book is on the wrong side.
            self.assertEqual(results.entry_exit_depth([row]), [])

    def test_exit_stress_removes_one_side_at_a_time_in_either_order(self):
        buy = dict(best_price=101.31, best_qty=3, worst_price=101.31, after_best_price=101.50)
        sell = dict(best_price=99.99, best_qty=4, worst_price=99.99, after_best_price=99.88)
        for short in ("A", "B"):
            def venues(a, b):
                return [a, b] if short == "A" else [b, a]

            check = dict(exit_depth=venues(buy, sell), fee_rates=venues(.0006, .0005),
                         vwap=dict(prices=venues(101.3, 100)), ioc=dict(prices=venues(101.25, 100.05)))
            a, b = venues("kucoin", "binance")
            row = dict(id=14, exchange_a=a, exchange_b=b, short_leg=short, entry_check=check,
                       exit_signal=dict(hard_stop_pct=.4), net_usdt=-.017)
            saved = copy.deepcopy(row)
            lines = results.entry_exit_depth([row])
            # Buyback stress costs .21 + .221675 in fees on a long notional of 100.
            self.assertIn("| 14 | kucoin | -0.431675 | -0.531404 | -0.400000 |", lines)
            self.assertIn("| 14 | binance | -0.351506 | -0.451275 | -0.400000 |", lines)
            self.assertIn("запас на проскальзывание обеих сторон", " ".join(lines))
            self.assertEqual(row, saved)

    def test_exit_stress_never_invents_missing_depth_fees_or_thresholds(self):
        buy = dict(best_price=101, best_qty=4, worst_price=101, after_best_price=101.5)
        sell = dict(best_price=100, best_qty=4, worst_price=100, after_best_price=None)
        check = dict(exit_depth=[buy, sell], fee_rates=[0, 0],
                     vwap=dict(prices=[101, 100]), ioc=dict(prices=[None, 100]))
        row = dict(id=14, exchange_a="kucoin", exchange_b="binance", short_leg="A", entry_check=check)
        lines = results.entry_exit_depth([row])
        self.assertIn("| 14 | kucoin | -0.500000 | — | — |", lines)
        self.assertEqual(sum("| 14 | binance |" in line for line in lines), 1)
        for fees in (None, [], [0], [1, 0], [False, 0], [.0005, None], [0, float("nan")], [0, 10**400]):
            check["fee_rates"] = fees
            lines = results.entry_exit_depth([row])
            self.assertIn("### Выход без лучшего уровня стакана", lines)
            self.assertNotIn("### Риск пары при снятии лучшей цены", lines)
        check["fee_rates"] = [0, 0]
        for bad in (None, {}, dict(sell, worst_price=101), dict(sell, best_qty=10**400)):
            check["exit_depth"] = [buy, bad]
            self.assertNotIn("### Риск пары при снятии лучшей цены", results.entry_exit_depth([row]))
        check["exit_depth"] = [buy, sell]
        check["vwap"]["prices"] = [102, 99]
        self.assertNotIn("### Риск пары при снятии лучшей цены", results.entry_exit_depth([row]))

    def test_exit_stress_render_keeps_actual_results_and_ignores_current_profile(self):
        now = self.state["as_of_ms"]
        value = dict(prices=[101, 100], spread_pct=1, budget_pct=.05,
                     net_pct=-.02, worst_pct=-.02, credit_pct=None)
        depth = [dict(best_price=101.01, best_qty=4, worst_price=101.01, after_best_price=101.5),
                 dict(best_price=99.99, best_qty=4, worst_price=99.99, after_best_price=None)]
        check = dict(exit_depth=depth, fee_rates=[0, 0], vwap=value, ioc=value,
                     quote_ms=now-500, updated_ms=[now-600, now-700])
        trade = dict(id=14, exchange_a="kucoin", exchange_b="binance", short_leg="A",
                     pair="TESTUSDT", entry_time=now-1000, exit_time=now, status="CLOSED",
                     close_reason="TP", verified=True, balanced=True, net_usdt=.021,
                     gross_pnl=.031, commission_cost=.01, funding_cost=0, entry_check=check)
        self.state["ledger"].update(trades=[trade], verified_count=1, wins=1,
                                    first_win_id=14, net_usdt=.021)
        self.state["profile"].update(hard_stop_percent=.4, slippage_percent=.05)
        report = results.render(self.state, now)
        self.assertIn("| 14 | kucoin | -0.510000 | -0.510000 | — |", report)
        self.assertIn("**+0.02100000 USDT**", report)
        self.assertEqual(self.state["ledger"]["wins"], 1)

    def test_failed_notification_retries_and_blocks_completion(self):
        self.state["ledger"].update(wins=2, verified_count=2, first_win_id=14, net_usdt=0.01)
        self.state["goal_met"] = True
        with patch.object(results, "fetch", return_value=self.state), patch.object(
                results, "notify", side_effect=[OSError(), None]):
            self.assertFalse(results.sync(self.out, 12))
            self.assertFalse((self.out / "complete").exists())
            self.assertTrue(results.sync(self.out, 12))

    def test_refuse_wrong_session_or_inconsistent_result(self):
        for change in (dict(after_id=0), dict(profile_id="wrong"), dict(goal_met=True)):
            with self.assertRaises(ValueError):
                results.validate({**copy.deepcopy(self.state), **change}, 12)

    def test_stale_snapshot_and_failed_fetch(self):
        now = self.state["as_of_ms"]
        self.assertNotIn("задерживается", results.render(self.state, now))
        self.assertIn("задерживается", results.render(self.state, now + 310000))
        with patch.object(results, "fetch", side_effect=[self.state, OSError()]):
            results.sync(self.out, 12)
            self.assertFalse(results.sync(self.out, 12))
        report = (self.out / "report.md").read_text()
        self.assertIn("задерживается", report)
        self.assertIn("стакан устарел или не прошёл проверку | 5", report)
