import inspect
import json
import sqlite3
import unittest

from arb_verified import summary


class VerifiedTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE trades (
                id INTEGER PRIMARY KEY, profile_id, pair, exchange_a, exchange_b, status,
                accounting_status, entry_time, exit_time, close_reason, entry_price_a, entry_price_b,
                exit_price_a, exit_price_b, opened_qty_a, opened_qty_b, closed_qty_a, closed_qty_b,
                pnl_a, pnl_b, fee_a, fee_b, net_pnl_a, net_pnl_b,
                gross_pnl, commission_cost, funding_cost, pnl, accounting_error);
            CREATE TABLE execution_orders (
                trade_id, leg, exchange, client_id TEXT PRIMARY KEY, created_ms, request, observation);
            CREATE TABLE execution_observations (client_id, observed_ms, observation);
            CREATE TABLE execution_plans (trade_id INTEGER PRIMARY KEY, plan);
            CREATE TABLE funding_events (trade_id, exchange, time_ms, cost);
        """)

    def add_trade(self, ident=2050, qty_a=2, qty_b=2, price=102, capture=False, profile="real-default"):
        # A buys at 100. B sells at 101. A closes in two attempts.
        fee_a, fee_b = (.03 if qty_a else 0), (.02 if qty_b else 0)
        a = qty_a * (price - 100)
        b = qty_b * (101 - 102)
        funding_a, funding_b = (-.2, .03) if capture else (0, 0)
        net = a + b - fee_a - fee_b - funding_a - funding_b
        self.db.execute("""
            INSERT INTO trades VALUES (?,?, 'FOOUSDT','gate','binance',?,'VERIFIED',
                1000,3000,'TP',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'PRIVATE_ERROR')
        """, (ident, profile, "CLOSED" if qty_a or qty_b else "CANCELLED",
              100 if qty_a else 0, 101 if qty_b else 0,
              price if qty_a else None, 102 if qty_b else None, qty_a, qty_b, qty_a, qty_b,
              a, b, fee_a, fee_b, a - fee_a - funding_a, b - fee_b - funding_b,
              a + b, fee_a + fee_b, funding_a + funding_b, net))
        plan = {"signal": {"funding_capture": capture}, "settings": {"key": "PRIVATE_KEY"}}
        if capture:
            plan.update(funding_settlement_ms=2000, funding_settlements_ms=[1900, 2000])
        self.db.execute("INSERT INTO execution_plans VALUES (?,?)", (ident, json.dumps(plan)))
        if capture:
            self.db.executemany("INSERT INTO funding_events VALUES (?,?,?,?)", [
                (ident, "gate", 1900, funding_a), (ident, "binance", 2000, funding_b)])

        def order(leg, seq, qty, px, partial=False):
            client = f"PRIVATE_CLIENT_{ident}{leg}{seq}"
            req = dict(client_id=client, pair="FOOUSDT", quantity=2 if partial or not qty else qty,
                       is_buy=(leg == "A") != bool(seq), reduce_only=bool(seq))
            obs = dict(state="Cancelled" if partial or not qty else "Filled", filled_quantity=qty,
                       order_id=f"PRIVATE_RECEIPT_{ident}_{seq}" if qty else None,
                       average_price=px if qty else None, fee=.01 if qty else None)
            self.db.execute("INSERT INTO execution_orders VALUES (?,?,?,?,?,?,?)", (
                ident, leg, "gate" if leg == "A" else "binance", client,
                1100 if not seq else 2100 + seq, json.dumps(req), json.dumps(obs)))

        order("A", 0, qty_a, 100)
        order("B", 0, qty_b, 101)
        if qty_a:
            order("A", 1, qty_a / 2, price - .5, partial=True)
            order("A", 2, qty_a / 2, price + .5)
        if qty_b:
            order("B", 1, qty_b, 102)

    def report(self):
        self.db.commit()
        self.db.execute("PRAGMA query_only=ON")
        try:
            result = summary(self.db, 2049, "real-default")
            self.assertFalse(self.db.in_transaction)
            self.assertNotIn("PRIVATE", json.dumps(result, allow_nan=False))
            return result
        finally:
            self.db.execute("PRAGMA query_only=OFF")

    def add_entry_check(self):
        self.db.execute("""CREATE TABLE execution_events(
            id INTEGER PRIMARY KEY, client_id,trade_id,event,at_ms,detail)""")
        check = dict(
            quote_ms=1100, updated_ms=[990, 1080], fee_rates=[.0006, .0005],
            vwap=dict(prices=[100, 101.2], spread_pct=1.2, budget_pct=.2,
                      net_pct=-.21, worst_pct=-.27, credit_pct=None),
            ioc=dict(prices=[100, 101.1], spread_pct=1.1, budget_pct=.1,
                     net_pct=-.31, worst_pct=-.37, credit_pct=None),
        )
        self.db.execute("""
            INSERT INTO execution_events VALUES(NULL,'PRIVATE_CLIENT_2050A0',2050,'ENTRY_CHECKED',1100,?)
        """, (json.dumps(check),))
        return check

    def test_entry_check_is_redacted_and_separate_from_receipts_and_exit_signal(self):
        self.add_trade(price=101)  # Losing fills despite a positive estimated budget.
        baseline = self.report()
        self.assertEqual((baseline["wins"], baseline["losses"]), (0, 1))
        check = self.add_entry_check()
        check["structural_reserve_pct"] = .125
        detail = dict(check, extra="PRIVATE_KEY", ioc=dict(check["ioc"], note="PRIVATE_NOTE"))
        self.db.execute("UPDATE execution_events SET detail=?", (json.dumps(detail),))
        self.db.execute("""
            INSERT INTO execution_events VALUES(NULL,'PRIVATE_CLIENT_2050A1',2050,'SEND_STARTED',2101,?)
        """, (json.dumps(dict(source="L2", net_pct=.8)),))
        report = self.report()
        self.assertEqual(report["trades"][0].pop("entry_check"), check)
        self.assertEqual(report["trades"][0].pop("exit_signal"), dict(source="L2", net_pct=.8))
        self.assertEqual(report, baseline)

    def test_entry_check_keeps_nullable_fields_and_fractional_fees(self):
        self.add_trade()
        baseline = self.report()
        check = self.add_entry_check()
        check.update(quote_ms=1000, updated_ms=[250, 1000], fee_rates=[0, .01], structural_reserve_pct=0)
        for key in ("vwap", "ioc"):
            check[key].update(net_pct=None, worst_pct=None, worst_stop_pct=None)
        self.db.execute("UPDATE execution_events SET at_ms=1000,detail=?", (json.dumps(check),))
        report = self.report()
        self.assertEqual(report["trades"][0].pop("entry_check"), check)
        self.assertEqual(report, baseline)
        for key in ("vwap", "ioc"):
            check[key].update(net_pct=-.23, worst_pct=-.27, worst_stop_pct=-.27,
                              credit_pct=.4, spread_pct=-.1)
        self.db.execute("UPDATE execution_events SET detail=?", (json.dumps(check),))
        report = self.report()
        self.assertEqual(report["trades"][0].pop("entry_check"), check)
        self.assertEqual(report, baseline)

    def test_entry_check_keeps_both_stop_bases_and_the_structural_reserve(self):
        self.add_trade(price=101)
        baseline = self.report()
        check = self.add_entry_check()
        check["structural_reserve_pct"] = .315
        for key in ("vwap", "ioc"):
            value = check[key]
            value["prices"].reverse()
            value["worst_stop_pct"] = value["worst_pct"] * value["prices"][0] / value["prices"][1]
        self.db.execute("UPDATE execution_events SET detail=?", (json.dumps(check),))
        report = self.report()
        self.assertEqual(report["trades"][0].pop("entry_check"), check)
        self.assertEqual(report, baseline)

    def test_entry_check_exit_depth_preserves_leg_order_and_redacts_extra_fields(self):
        self.add_trade(price=101)
        baseline = self.report()
        check = self.add_entry_check()
        a = dict(best_price=99.9, best_qty=.125, worst_price=99.8, after_best_price=99.7)
        b = dict(best_price=102, best_qty=3, worst_price=102, after_best_price=None)
        for depth in ([a, b], [None, b], [a, None], [None, None]):
            with self.subTest(depth=depth):
                supplied = [None if leg is None else dict(leg, note="PRIVATE") for leg in depth]
                detail = json.dumps(dict(check, exit_depth=supplied))
                self.db.execute("UPDATE execution_events SET detail=?", (detail,))
                report = self.report()
                self.assertEqual(report["trades"][0].pop("entry_check"), dict(check, exit_depth=depth))
                self.assertEqual(report, baseline)

    def test_invalid_exit_depth_preserves_entry_check_and_accounting(self):
        self.add_trade()
        check = self.add_entry_check()
        baseline = self.report()
        leg = dict(best_price=102, best_qty=3, worst_price=102, after_best_price=None)
        invalid = [None, {}, "PRIVATE", [], [leg], [leg, None, None], [leg, False], [[], leg]]
        for key in leg:
            invalid.append([leg, {k: v for k, v in leg.items() if k != key}])
            for value in (0, -1, True, "PRIVATE", float("inf"), float("nan"), 10**500, None):
                if key != "after_best_price" or value is not None:
                    invalid.append([dict(leg, **{key: value}), leg])
        for depth in invalid:
            with self.subTest(depth=depth):
                detail = json.dumps(dict(check, exit_depth=depth))
                self.db.execute("UPDATE execution_events SET detail=?", (detail,))
                self.assertEqual(self.report(), baseline)

    def test_entry_check_rejects_ambiguous_or_unverified_events(self):
        self.add_trade()
        self.add_trade(2051)
        baseline = self.report()
        self.add_entry_check()
        for client in ("PRIVATE_CLIENT_2050B0", "PRIVATE_CLIENT_2050A1",
                       "PRIVATE_CLIENT_2051A0", None):
            with self.subTest(client=client):
                self.db.execute("UPDATE execution_events SET client_id=?", (client,))
                self.assertEqual(self.report(), baseline)
        self.db.execute("UPDATE execution_events SET client_id='PRIVATE_CLIENT_2050A0'")
        self.db.execute("""
            INSERT INTO execution_events VALUES(NULL,'PRIVATE_CLIENT_2050B0',2050,'ENTRY_CHECKED',1100,NULL)
        """)
        self.assertEqual(self.report(), baseline)
        self.db.execute("DELETE FROM execution_events WHERE detail IS NULL")
        self.db.execute("UPDATE trades SET pnl=999 WHERE id=2050")
        report = self.report()
        self.assertEqual(report["wins"], 1)
        self.assertEqual(report["unresolved_count"], 1)
        self.assertNotIn("entry_check", report["trades"][1])

    def test_corrupt_entry_check_is_ignored_in_full(self):
        self.add_trade()
        baseline = self.report()
        check = self.add_entry_check()
        for when, body in [
            (999, dict(check, quote_ms=999)), (3001, dict(check, quote_ms=3001, updated_ms=[3000]*2)),
            (1101, check), (1100, dict(check, quote_ms=1100.0)),
            (1100, dict(check, updated_ms=[349, 1100])), (1100, dict(check, updated_ms=[2101, 1100])),
            (1100, dict(check, fee_rates=[True, 0])), (1100, dict(check, fee_rates=[-.1, 0])),
            (1100, dict(check, fee_rates=[.0005, .0101])), (1100, dict(check, fee_rates=[0])),
            (1100, dict(check, ioc=None)), (1100, dict(check, vwap={})),
            (1100, dict(check, ioc=dict(check["ioc"], prices=[1, 2, 3]))),
            (1100, dict(check, vwap=dict(check["vwap"], prices=[1, 0]))),
            (1100, dict(check, ioc=dict(check["ioc"], budget_pct=0))),
            (1100, dict(check, ioc=dict(check["ioc"], spread_pct=float("nan")))),
            (1100, dict(check, vwap=dict(check["vwap"], net_pct=float("inf")))),
            (1100, dict(check, ioc=dict(check["ioc"], credit_pct=-1))),
            (1100, dict(check, vwap=dict(check["vwap"], worst_pct="PRIVATE_VALUE"))),
            (1100, dict(check, vwap=dict(check["vwap"], worst_pct=10**500))),
            (1100, dict(check, structural_reserve_pct=-.01)),
            (1100, dict(check, structural_reserve_pct=float("nan"))),
            (1100, dict(check, structural_reserve_pct=True)),
            (1100, dict(check, ioc=dict(check["ioc"], worst_stop_pct=-.36))),
            (1100, dict(check, vwap=dict(check["vwap"], worst_stop_pct=None))),
            (1100, dict(check, ioc=dict(check["ioc"], worst_pct=None, worst_stop_pct=-.4))),
            (1100, dict(check, vwap=dict(check["vwap"], worst_stop_pct=float("-inf")))),
            (1100, dict(check, ioc=dict(check["ioc"], worst_stop_pct=float("nan")))),
            (1100, dict(check, ioc=dict(check["ioc"], worst_stop_pct="PRIVATE_VALUE"))),
            (1100, dict(check, vwap=dict(check["vwap"], worst_stop_pct=False))),
            (1100, None), (1100, "broken"), (1100, '{"quote_ms":1100,' + json.dumps(check)[1:]),
            (1100, '{"exit_depth":[null,null],"exit_depth":[null,null],' + json.dumps(check)[1:]),
        ]:
            with self.subTest(when=when, body=body):
                detail = json.dumps(body) if isinstance(body, dict) else body
                self.db.execute("UPDATE execution_events SET at_ms=?,detail=?", (when, detail))
                self.assertEqual(self.report(), baseline)

    def test_trigger_metadata_does_not_change_fills_and_never_exposes_arbitrary_text(self):
        self.add_trade(2050)
        baseline = self.report()
        self.db.execute("CREATE TABLE execution_events(id INTEGER PRIMARY KEY, trade_id,event,at_ms,detail)")
        detail = json.dumps(dict(source="L2", quote_ms=2500, net_pct=0.25, worst_pct=0.11,
                                 price_a="PRIVATE_PRICE", extra="PRIVATE_NOTE"))
        self.db.executemany("INSERT INTO execution_events VALUES(NULL,2050,'SEND_STARTED',?,?)",
                            [(1000, None), (2510, detail), (2520, "PRIVATE_NOTE")])
        observed = self.report()
        info = observed["trades"][0].pop("exit_signal")
        self.assertEqual(info, dict(source="L2", quote_ms=2500, net_pct=0.25, worst_pct=0.11))
        self.assertEqual(observed, baseline)
        marks = dict(best_limit_pct=-0.08, best_limit_ms=1510, worst_limit_pct=-0.40,
                     worst_limit_ms=2700, l2_polls=7, l1_polls=1, missing_polls=0,
                     max_l2_gap_ms=180, l2_price_runs=2, partial=False)
        self.db.execute("UPDATE execution_events SET detail=?", (json.dumps(dict(
            source="L2", exit_marks=dict(marks, best_vwap_ms=950, best_vwap_pct=0.15,
                                         last_ms="PRIVATE_VALUE", extra="PRIVATE_NOTE"))),))
        observed = self.report()
        self.assertEqual(observed["trades"][0].pop("exit_signal")["exit_marks"], marks)
        self.assertEqual(observed, baseline)
        self.db.execute("UPDATE execution_events SET detail='broken'")
        self.assertEqual(self.report(), baseline)

    def test_exit_leg_changes_require_two_counters_within_joint_runs(self):
        self.add_trade()
        baseline = self.report()
        self.db.execute("CREATE TABLE execution_events(id INTEGER PRIMARY KEY, trade_id,event,at_ms,detail)")
        self.db.execute("INSERT INTO execution_events VALUES(NULL,2050,'SEND_STARTED',2510,NULL)")
        def check(a, b, runs=3):
            marks = dict(l2_polls=5, l2_price_runs=runs)
            changes = dict(l2_worst_changes_a=a, l2_worst_changes_b=b)
            self.db.execute("UPDATE execution_events SET detail=?", (json.dumps(dict(
                source="L2", exit_marks=dict(marks, **changes))),))
            report = self.report()
            got = report["trades"][0].pop("exit_signal")["exit_marks"]
            self.assertEqual(report, baseline)
            return {k: v for k, v in got.items() if k not in marks}

        self.assertEqual(check(2, 0), dict(l2_worst_changes_a=2, l2_worst_changes_b=0))
        for args in [(None, 2), (-1, 0), (False, 1), (2, 3), (0, "private"), (0, 0, 6), (0, 0, 0)]:
            with self.subTest(args=args):
                self.assertEqual(check(*args), {})

    def test_exit_stop_uses_source_specific_mark_without_changing_receipts(self):
        self.add_trade()
        baseline = self.report()
        self.db.execute("CREATE TABLE execution_events(id INTEGER PRIMARY KEY, trade_id,event,at_ms,detail)")
        self.db.execute("INSERT INTO execution_events VALUES(NULL,2050,'SEND_STARTED',2510,NULL)")

        def read(signal):
            self.db.execute("UPDATE execution_events SET detail=?", (json.dumps(signal),))
            report = self.report()
            observed = report["trades"][0].pop("exit_signal")
            self.assertEqual(report, baseline)
            return observed

        l2 = dict(source="L2", net_pct=-.25, worst_pct=-.39, hard_stop_pct=.4,
                  exit_marks=dict(l2_polls=7))
        l1 = dict(source="L1", net_pct=-.38, hard_stop_pct=.4)
        for signal in (l2, l1, dict(source="L2", worst_pct=.31), dict(source="L1", net_pct=0)):
            reference = signal["worst_pct" if signal["source"] == "L2" else "net_pct"]
            for value in (reference, reference * (1.05 if reference < 0 else .95)):
                expected = dict(signal, stop_pct=value)
                self.assertEqual(read(expected), expected)
            for value in (None, True, "PRIVATE", {}, [], float("nan"), float("-inf"),
                          float("inf"), -(10**500), reference + .001):
                with self.subTest(signal=signal, stop=value):
                    self.assertEqual(read(dict(signal, stop_pct=value)), signal)
            if reference >= 0:
                self.assertEqual(read(dict(signal, stop_pct=-.4)), signal)
        for signal in (dict(source="unavailable", net_pct=-.2, worst_pct=-.3),
                       dict(source="L2", net_pct=-.2), dict(source="L1", worst_pct=-.3)):
            self.assertEqual(read(dict(signal, stop_pct=-.4)), signal)

    def test_exit_book_rejections_only_publish_known_positive_counters(self):
        self.add_trade()
        self.db.execute("CREATE TABLE execution_events(id INTEGER PRIMARY KEY, trade_id,event,at_ms,detail)")
        self.db.execute("INSERT INTO execution_events VALUES(NULL,2050,'SEND_STARTED',2510,NULL)")

        def read(marks):
            detail = json.dumps(dict(source="L1", exit_marks=marks))
            self.db.execute("UPDATE execution_events SET detail=?", (detail,))
            return self.report()

        marks = dict(l2_polls=5, l1_polls=10, missing_polls=2, partial=False)
        legacy = read(marks)
        valid = dict.fromkeys(("missing_a", "missing_b", "exchange_age_a", "exchange_age_b",
                               "receipt_age_a", "receipt_age_b", "invalid_a", "invalid_b",
                               "depth_a", "depth_b", "changed", "skew"), 1)
        for supplied, expected in [
                (dict(valid, PRIVATE_REASON=10), valid),
                (dict(missing_a=True, missing_b=-1, exchange_age_a=0, exchange_age_b=3.0,
                      receipt_age_a="PRIVATE", receipt_age_b=2**64, invalid_a=[], invalid_b=None,
                      depth_a={"PRIVATE": 3}, depth_b="1", changed=False, skew=2), {"skew": 2})]:
            current = read(dict(marks, l2_rejections=supplied))
            audit = current["trades"][0]["exit_signal"]["exit_marks"]
            self.assertEqual(audit.pop("l2_rejections"), expected)
            self.assertEqual(current, legacy)
        for invalid in (None, "PRIVATE", ["depth_a"], {}, {"depth_a": 0}, {"PRIVATE": 1},
                        {"depth_a": 10, "skew": 3}):
            with self.subTest(invalid=invalid):
                self.assertEqual(read(dict(marks, l2_rejections=invalid)), legacy)

    def test_latency_uses_first_matching_quantity_and_largest_delay_per_leg(self):
        self.add_trade()
        for row in self.db.execute("SELECT * FROM execution_orders"):
            obs = json.loads(row["observation"])
            delay = 440 if row["created_ms"] == 2102 else 215
            for dt, version in ((1, dict(obs, order_id="different")),
                                (80, dict(obs, filled_quantity=0)),
                                (delay, dict(obs, fee=None)), (550, obs)):
                self.db.execute("INSERT INTO execution_observations VALUES (?,?,?)",
                                (row["client_id"], row["created_ms"] + dt, json.dumps(version)))
        result = self.report()
        self.assertTrue(result["clean"])
        self.assertEqual(result["trades"][0]["observed_ms"],
                         dict(entry_a=215, entry_b=215, exit_a=440, exit_b=215))
        self.db.execute("UPDATE execution_observations SET observation='broken'")
        self.assertNotIn("observed_ms", self.report()["trades"][0])

    def test_scope_and_totals(self):
        self.add_trade(2049)
        self.add_trade(2050, profile="other")
        self.add_trade(2051, qty_b=0)  # positive unhedged unwind
        self.add_trade(2052, qty_a=0)  # negative unhedged unwind
        self.add_trade(2053, qty_b=1)  # unequal exposures
        self.add_trade(2054, capture=True)
        self.add_trade(2055, price=101)  # flat before fees
        self.add_trade(2056, qty_a=0, qty_b=0)
        report = self.report()
        self.assertTrue(report["clean"])
        self.assertEqual(report["verified_count"], 5)
        self.assertEqual((report["wins"], report["losses"], report["first_win_id"]), (1, 2, 2054))
        self.assertAlmostEqual(report["net_usdt"], 3.97 - 2.02 + 2.95 + 2.12 - .05)
        self.assertFalse(report["trades"][2]["balanced"])
        self.assertEqual(report["trades"][1]["exit_price_a"], 102)
        self.assertEqual([row.get("short_leg") for row in report["trades"]],
                         ["B", "B", None, None, None])

    def test_short_leg_follows_fills_even_with_flat_gross_and_unequal_exit_sizes(self):
        self.add_trade(price=101)
        # A closes 0.5 at 99.5 and 1.5 at 101.5. Its VWAP remains 101.
        self.db.execute("""UPDATE execution_orders SET observation=json_set(
            observation,'$.filled_quantity',0.5,'$.average_price',99.5)
            WHERE leg='A' AND created_ms=2101""")
        self.db.execute("""UPDATE execution_orders SET request=json_set(request,'$.quantity',1.5),
            observation=json_set(observation,'$.filled_quantity',1.5)
            WHERE leg='A' AND created_ms=2102""")
        row = self.report()["trades"][0]
        self.assertTrue(row["verified"])
        self.assertEqual((row["short_leg"], row["exit_price_a"], row["gross_pnl"]), ("B", 101, 0))
        for order in self.db.execute("SELECT client_id,request FROM execution_orders").fetchall():
            req = json.loads(order["request"])
            req["is_buy"] = not req["is_buy"]
            self.db.execute("UPDATE execution_orders SET request=? WHERE client_id=?",
                            (json.dumps(req), order["client_id"]))
        self.db.execute("""UPDATE trades SET pnl_a=-2,pnl_b=2,net_pnl_a=-2.03,net_pnl_b=1.98""")
        self.assertEqual(self.report()["trades"][0]["short_leg"], "A")
        self.db.execute("DELETE FROM execution_orders WHERE leg='A' AND created_ms=2102")
        self.assertNotIn("short_leg", self.report()["trades"][0])

    def test_unresolved_and_empty(self):
        self.add_trade(qty_a=0, qty_b=0)
        self.assertTrue(self.report()["clean"])
        self.add_trade(2051)
        self.add_trade(2052)
        self.add_trade(2053)
        self.db.execute("UPDATE trades SET status='OPEN' WHERE id=2051")
        self.db.execute("UPDATE trades SET accounting_status='FUNDING_PENDING' WHERE id=2052")
        self.db.execute("UPDATE trades SET status='CANCELLED' WHERE id=2053")
        report = self.report()
        self.assertFalse(report["clean"])
        self.assertEqual(report["unresolved_count"], 3)
        self.assertEqual(report["verified_count"], 0)
        self.assertIsNone(report["first_win_id"])

    def test_corrupted_evidence_cannot_win(self):
        self.add_trade(capture=True)
        for update in (
            "UPDATE trades SET pnl=5",
            "UPDATE trades SET closed_qty_b=1",
            "UPDATE trades SET fee_a=1",
            "UPDATE trades SET gross_pnl=5",
            "UPDATE trades SET funding_cost=0",
            "UPDATE trades SET exit_price_a=1e999",
            "DELETE FROM execution_orders WHERE leg='A'",
            "UPDATE execution_orders SET observation='PRIVATE_FAILURE'",
            "UPDATE execution_orders SET observation=json_set(observation,'$.fee',NULL)",
            "UPDATE execution_orders SET observation=json_set(observation,'$.state','Unknown')",
            "UPDATE execution_orders SET observation=json_set(observation,'$.order_id','same')",
            "UPDATE execution_orders SET request=json_set(request,'$.pair','OTHERUSDT')",
            "UPDATE execution_orders SET request=json_set(request,'$.is_buy',json('true'))",
            "DELETE FROM funding_events WHERE exchange='gate'",
            "UPDATE funding_events SET exchange='gate'",
        ):
            with self.subTest(update=update):
                self.db.execute("SAVEPOINT change")
                try:
                    self.db.execute(update)
                    result = summary(self.db, 2049, "real-default")
                    self.assertTrue(self.db.in_transaction)
                    self.assertEqual(result["unresolved_count"], 1)
                    self.assertEqual(result["wins"], 0)
                    self.assertNotIn("PRIVATE", json.dumps(result, allow_nan=False))
                finally:
                    self.db.execute("ROLLBACK TO change")
                    self.db.execute("RELEASE change")

    def test_zero_funding_requires_receipts_for_capture(self):
        self.add_trade()
        self.db.execute("""UPDATE execution_plans SET plan=json_set(plan,
            '$.signal.funding_capture',1,'$.funding_settlement_ms',2000,
            '$.funding_settlements_ms',json_array(1900,2000))""")
        self.assertFalse(self.report()["clean"])
        self.db.executemany("INSERT INTO funding_events VALUES (2050,?,2000,0)", [
            ("gate",), ("binance",)])
        self.assertTrue(self.report()["clean"])

    def test_capture_closed_one_leg_before_settlement(self):
        self.add_trade(capture=True)
        # A was flat at 1800. Only B was exposed at settlement. A subsequent
        # fee correction is not a new fill, even if observed after exit_time.
        self.db.execute("UPDATE execution_orders SET created_ms=1700 WHERE leg='A' AND created_ms>2000")
        self.db.execute("""
            INSERT INTO execution_observations
            SELECT client_id,created_ms+100,observation FROM execution_orders
        """)
        self.db.execute("""
            INSERT INTO execution_observations
            SELECT client_id,5000,observation FROM execution_orders
        """)
        self.db.execute("DELETE FROM funding_events WHERE exchange='gate'")
        self.db.execute("UPDATE trades SET funding_cost=.03,pnl=pnl-.2,net_pnl_a=net_pnl_a-.2")
        report = self.report()
        self.assertTrue(report["clean"])
        self.assertEqual(report["wins"], 1)
        self.assertAlmostEqual(report["net_usdt"], 1.92)
        # Leave one partial close unconfirmed until after the boundary. The
        # later matching quantity must control whether a receipt is needed.
        self.db.execute("""
            UPDATE execution_observations SET observed_ms=2000
            WHERE client_id='PRIVATE_CLIENT_2050A2' AND observed_ms=1800
        """)
        self.assertEqual(self.report()["trades"][0]["issue"], "missing_settlement_a")

    def test_cross_trade_receipts_and_symbol_scope(self):
        self.add_trade(2050)
        self.add_trade(2051)
        self.db.execute("""
            UPDATE execution_orders SET observation=replace(observation,'2051_','2050_')
            WHERE trade_id=2051
        """)
        report = self.report()
        self.assertEqual(report["wins"], 0)
        self.assertEqual(report["unresolved_count"], 2)
        self.assertTrue(all(row["issue"] == "duplicate_receipt" for row in report["trades"]))
        # Monitoring begins after the first trade, but its receipts remain owned.
        report = summary(self.db, 2050, "real-default")
        self.assertEqual(report["unresolved_count"], 1)
        self.assertIsNone(report["first_win_id"])
        self.db.execute("UPDATE trades SET pair='OTHERUSDT' WHERE id=2051")
        self.db.execute("UPDATE execution_orders SET request=replace(request,'FOOUSDT','OTHERUSDT') "
                        "WHERE trade_id=2051")
        self.assertEqual(self.report()["wins"], 2)

    def test_delayed_ema_exit_requires_receipts_on_each_exposed_venue(self):
        self.add_trade()
        self.db.execute("UPDATE trades SET exit_time=64000")
        self.db.execute("""UPDATE execution_plans SET plan=json_set(plan,
            '$.funding_deadline_ms',3000,'$.funding_settlements_ms',json_array(63000,63000))""")
        self.db.execute("UPDATE execution_orders SET created_ms=63100 WHERE created_ms>2000")
        self.db.execute("""
            INSERT INTO execution_observations
            SELECT client_id,created_ms+100,observation FROM execution_orders
        """)
        self.db.execute("INSERT INTO funding_events VALUES (2050,'gate',63000,0)")
        self.assertEqual(self.report()["trades"][0]["issue"], "missing_settlement_b")
        self.db.execute("INSERT INTO funding_events VALUES (2050,'binance',73000,0.07)")
        self.db.execute("UPDATE trades SET funding_cost=.07,pnl=pnl-.07,net_pnl_b=net_pnl_b-.07")
        self.assertTrue(self.report()["clean"])
        self.assertAlmostEqual(self.report()["net_usdt"], 1.88)
        self.db.execute("UPDATE execution_plans SET plan=json_set(plan,'$.funding_settlements_ms[1]',3600000)")
        self.assertEqual(self.report()["trades"][0]["issue"], "funding_time")
        self.db.execute("DELETE FROM funding_events WHERE exchange='binance'")
        self.db.execute("UPDATE trades SET funding_cost=0,pnl=pnl+.07,net_pnl_b=net_pnl_b+.07")
        self.assertTrue(self.report()["clean"])
        self.db.execute("UPDATE execution_plans SET plan=json_set(plan,'$.funding_deadline_ms',5000)")
        self.assertEqual(self.report()["trades"][0]["issue"], "funding_schedule")

    def test_ema_delayed_close_and_redaction(self):
        self.add_trade()
        self.db.execute("UPDATE trades SET exit_time=64000,close_reason='PRIVATE_CLIENT_2050A0'")
        self.db.execute("UPDATE execution_plans SET plan=json_set(plan,'$.funding_deadline_ms',3000)")
        report = self.report()
        self.assertFalse(report["clean"])
        self.assertEqual(report["trades"][0]["issue"], "missing_boundary_funding")
        self.assertIsNone(report["trades"][0]["close_reason"])
        self.db.execute("INSERT INTO funding_events VALUES (2050,'gate',63000,0)")
        self.assertTrue(self.report()["clean"])

    def test_standalone_payload_and_history_limit(self):
        for ident in range(2050, 2070):
            self.add_trade(ident)
        namespace = {}
        exec(inspect.getsource(summary), namespace)
        result = namespace["summary"](self.db, 2049, "real-default")
        self.assertEqual(result["wins"], 20)
        self.assertEqual(result["first_win_id"], 2050)
        self.assertEqual([t["id"] for t in result["trades"]], list(range(2069, 2057, -1)))
        self.assertEqual(result, self.report())


if __name__ == "__main__":
    unittest.main()
