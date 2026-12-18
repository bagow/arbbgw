import unittest
from unittest.mock import patch

if __package__:
    from . import audit_shadow
    from .audit_shadow import recorded_demand, summarize_shadow, valid_book
else:
    import audit_shadow
    from audit_shadow import recorded_demand, summarize_shadow, valid_book


class ShadowTests(unittest.TestCase):
    @staticmethod
    def sample():
        book = {"updated_ms": 1900, "received_ms": 2000, "requested": True,
                "bids": [[100, 1]], "asks": [[101, 1]]}
        return {"recorded_ms": 2000, "spread": {"pair": "BTCUSDT", "exchangeA": "binance",
                "exchangeB": "kucoin"}, "book_a": book, "book_b": book.copy()}

    def test_receipt_quality_uses_replay_boundaries_and_separates_demand(self):
        boundary, skewed, stale, invalid = (self.sample() for _ in range(4))
        boundary["book_a"]["received_ms"] = 1600
        skewed["book_a"]["received_ms"] = 1599
        stale["book_a"].update(received_ms=1249, requested=False)
        invalid["book_a"].update(received_ms=None, requested=False)
        invalid["book_b"]["requested"] = False
        report = summarize_shadow(iter([boundary, skewed, stale, invalid]))
        self.assertEqual(report["both_books_fresh_and_valid"], 4)
        quality = report["receipt_quality"]
        self.assertTrue(quality["available"])
        self.assertEqual(quality["max_receipt_skew_ms"], 400)
        self.assertEqual(quality["both_received_ms"], 4)
        self.assertEqual(quality["book_skew"], 1)
        self.assertEqual(quality["book_freshness"], 2)
        self.assertEqual(quality["fresh_and_synchronized"], 1)
        self.assertEqual(quality["fresh_and_synchronized_percent"], 25.0)
        groups = report["by_recorded_demand"]
        self.assertEqual(groups["both_requested"]["receipt_quality"]["fresh_and_synchronized_percent"], 50.0)
        self.assertEqual(groups["one_requested"]["receipt_quality"]["book_freshness"], 1)
        self.assertEqual(groups["neither_requested"]["receipt_quality"]["book_freshness"], 1)
        self.assertIsNone(groups["unknown"]["receipt_quality"]["fresh_and_synchronized_percent"])

    def test_partial_and_legacy_receipts_are_outside_the_denominator(self):
        legacy, partial_a, partial_b, current = (self.sample() for _ in range(4))
        del legacy["book_a"]["received_ms"], legacy["book_b"]["received_ms"]
        del partial_a["book_a"]["received_ms"], partial_b["book_b"]["received_ms"]
        for sample in (legacy, partial_a, partial_b):
            del sample["book_a"]["requested"]
        report = summarize_shadow([legacy, partial_a, partial_b, current])
        quality = report["receipt_quality"]
        self.assertEqual(quality["legacy_without_received_ms"], 1)
        self.assertEqual(quality["partial_received_ms"], 2)
        self.assertEqual(quality["both_received_ms"], 1)
        self.assertEqual(quality["fresh_and_synchronized_percent"], 100.0)
        unknown = report["by_recorded_demand"]["unknown"]["receipt_quality"]
        self.assertEqual(unknown["partial_received_ms"], 2)
        self.assertIsNone(unknown["fresh_and_synchronized_percent"])

    def test_replay_allows_concurrent_updates_without_changing_original_metric(self):
        sample = self.sample()
        sample["book_a"]["updated_ms"] = 2001
        sample["book_a"]["received_ms"] = 2001
        report = summarize_shadow([sample])
        self.assertEqual(report["both_books_fresh_and_valid"], 0)
        self.assertEqual(report["receipt_quality"]["fresh_and_synchronized"], 1)

    def test_standalone_audit_without_replay_keeps_original_metrics(self):
        with patch.object(audit_shadow, "replay", None):
            report = summarize_shadow([self.sample()])
        self.assertEqual(report["both_books_fresh_and_valid"], 1)
        quality = report["receipt_quality"]
        self.assertFalse(quality["available"])
        self.assertEqual(quality["both_received_ms"], 1)
        self.assertIsNone(quality["fresh_and_synchronized"])
        self.assertIsNone(quality["fresh_and_synchronized_percent"])

    def test_stale_future_crossed_and_unsorted_books_are_not_executable(self):
        book = {"updated_ms": 1000, "bids": [[100, 1]], "asks": [[101, 1]]}
        self.assertTrue(valid_book(book, 1750))
        self.assertFalse(valid_book(book, 1751))
        self.assertFalse(valid_book(book, 999))
        self.assertFalse(valid_book({**book,"asks":[[99,1]]},1000))
        self.assertFalse(valid_book({**book,"asks":[[102,1],[101,1]]},1000))
        self.assertFalse(valid_book({**book,"asks":[[101,float("nan")]]},1000))
        self.assertFalse(valid_book(None, 1000))

    def test_one_stale_leg_invalidates_the_pair(self):
        book = {"updated_ms":1000,"bids":[[100,1]],"asks":[[101,1]]}
        sample = {"recorded_ms":1000,"spread":{"pair":"BTCUSDT","exchangeA":"binance",
            "exchangeB":"kucoin","structural_verified":True},"book_a":book,"book_b":book}
        report = summarize_shadow([sample,{**sample,"book_a":{**book,"updated_ms":1}}])
        self.assertEqual(report["samples"],2)
        self.assertEqual(report["both_books_fresh_and_valid"],1)
        self.assertEqual(report["both_books_valid_and_structural_verified"],1)
        self.assertEqual(report["stale_or_invalid_by_venue"],{"binance":1})
        self.assertEqual(report["by_recorded_demand"]["unknown"]["samples"], 2)
        self.assertIsNone(report["by_recorded_demand"]["both_requested"]["fresh_and_valid_percent"])

    def test_cached_books_do_not_dilute_requested_route_quality(self):
        book = {"updated_ms": 1000, "bids": [[100, 1]], "asks": [[101, 1]], "requested": True}
        sample = {"recorded_ms": 1000, "spread": {"pair": "BTCUSDT", "exchangeA": "binance",
            "exchangeB": "kucoin", "structural_verified": True}, "book_a": book, "book_b": book}
        stale = {**book, "updated_ms": 1, "requested": False}
        cached = {**sample, "book_a": stale, "book_b": stale}
        partial = {**sample, "book_b": stale}
        report = summarize_shadow([sample, cached, partial])
        groups = report["by_recorded_demand"]
        self.assertEqual(report["samples"], 3)
        self.assertEqual(report["both_books_fresh_and_valid"], 1)
        self.assertEqual(groups["both_requested"]["samples"], 1)
        self.assertEqual(groups["both_requested"]["fresh_and_valid_percent"], 100.0)
        self.assertEqual(groups["both_requested"]["stale_or_invalid_by_venue"], {})
        self.assertEqual(groups["neither_requested"]["stale_or_invalid_by_venue"], {"binance": 1, "kucoin": 1})
        self.assertEqual(groups["one_requested"]["stale_or_invalid_by_venue"], {"kucoin": 1})
        self.assertEqual(sum(group["samples"] for group in groups.values()), report["samples"])

    def test_unknown_demand_is_not_guessed_from_freshness_or_partial_metadata(self):
        for flags in ((None, None), (True, None), (False, None), (1, True), ("false", False)):
            sample = {"book_a": {"requested": flags[0]}, "book_b": {"requested": flags[1]}}
            self.assertEqual(recorded_demand(sample), "unknown")
        self.assertEqual(recorded_demand({}), "unknown")
        self.assertEqual(recorded_demand({"book_a": None, "book_b": None}), "unknown")
        self.assertEqual(recorded_demand({"book_a": [], "book_b": "invalid"}), "unknown")

    def test_empty_report_does_not_claim_zero_percent_feed_health(self):
        report = summarize_shadow([])
        self.assertIsNone(report["receipt_quality"]["fresh_and_synchronized_percent"])
        for group in report["by_recorded_demand"].values():
            self.assertEqual(group["samples"], 0)
            self.assertIsNone(group["fresh_and_valid_percent"])
            self.assertIsNone(group["receipt_quality"]["fresh_and_synchronized_percent"])


if __name__ == "__main__":
    unittest.main()
