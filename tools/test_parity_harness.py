"""Offline regression tests for the manual yfinance parity gate."""

import unittest
from pathlib import Path
from unittest.mock import patch

import parity_harness as harness


def bars(*closes):
    return {"bars": [{"date": str(i + 1), "close": close} for i, close in enumerate(closes)]}


def snapshot(price=100, close=100):
    return {
        "ok": True,
        "quote": {"symbol": "AAPL", "regularMarketPrice": price},
        "history": bars(close, close),
        "earnings_dates": {"rows": []},
        "income_stmt": {"rows": []},
    }


class ParityGateTests(unittest.TestCase):
    def run_fixture(self, swift, python):
        with patch.object(harness, "fetch_swift_snapshot", return_value=swift), patch.object(
            harness, "fetch_python_snapshot", return_value=python
        ):
            return harness.run_harness(
                package_path=Path("."),
                symbols=["AAPL"],
                swift_bin="unused",
                period="1mo",
                interval="1d",
                history_limit=30,
                earnings_limit=4,
                income_limit=4,
                income_freq="yearly",
                timeout_sec=20,
            )["summary"]

    def test_optional_skips_do_not_mask_a_real_failure(self):
        summary = self.run_fixture(snapshot(close=200), snapshot(close=100))
        self.assertEqual(summary["fail"], 1)
        self.assertEqual(summary["skip"], 0)
        self.assertEqual(harness.gate_exit_code(summary), 1)

    def test_all_skipped_is_not_a_green_gate(self):
        summary = self.run_fixture({}, {})
        self.assertEqual(summary["skip"], 1)
        self.assertEqual(summary["score"], 0)
        self.assertEqual(harness.gate_exit_code(summary), 1)

    def test_mix_of_pass_and_wholly_skipped_symbols_is_not_full_coverage(self):
        with patch.object(harness, "fetch_swift_snapshot", side_effect=[snapshot(), {}]), patch.object(
            harness, "fetch_python_snapshot", side_effect=[snapshot(), {}]
        ):
            summary = harness.run_harness(
                package_path=Path("."), symbols=["AAPL", "MSFT"], swift_bin="unused",
                period="1mo", interval="1d", history_limit=30, earnings_limit=4,
                income_limit=4, income_freq="yearly", timeout_sec=20,
            )["summary"]
        self.assertEqual(summary["score"], 50)
        self.assertEqual(harness.gate_exit_code(summary), 1)

    def test_boolean_or_overflowing_value_is_not_a_price(self):
        self.assertIsNone(harness.to_float(True))
        self.assertIsNone(harness.to_float(10 ** 1000))

    def test_valid_market_data_passes_when_optional_surfaces_are_absent(self):
        summary = self.run_fixture(snapshot(), snapshot())
        self.assertEqual(summary["pass"], 1)
        self.assertEqual(summary["score"], 100)
        self.assertEqual(harness.gate_exit_code(summary), 0)

    def test_absent_required_quote_does_not_pass_with_history(self):
        swift, python = snapshot(price=None), snapshot(price=None)
        summary = self.run_fixture(swift, python)
        self.assertEqual(summary["fail"], 1)

    def test_empty_quotes_and_null_histories_do_not_pass(self):
        self.assertEqual(harness.compare_quote({}, {}).status, "skip")
        self.assertEqual(harness.compare_history(bars(None, None), bars(None, None)).status, "fail")
        self.assertEqual(harness.compare_history(bars(11, None), bars(11, 12)).status, "fail")

    def test_missing_and_materially_different_quote_price_fails(self):
        self.assertEqual(harness.compare_quote({}, {"regularMarketPrice": 100}).status, "fail")
        self.assertEqual(harness.compare_quote({"regularMarketPrice": 1}, {"regularMarketPrice": 100}).status, "fail")

    def test_single_bad_bar_is_not_averaged_away(self):
        swift = bars(*([100] * 29 + [150]))
        python = bars(*([100] * 30))
        self.assertEqual(harness.compare_history(swift, python).status, "fail")

    def test_duplicate_and_low_coverage_dates_fail(self):
        swift, python = bars(100, 100, 100, 100, 100), bars(100, 100, 100, 100, 100)
        swift["bars"][1]["date"] = swift["bars"][0]["date"]
        self.assertEqual(harness.compare_history(swift, python).status, "fail")
        swift = bars(100, 100, 100, 100, 100)
        for i in range(1, 5):
            swift["bars"][i]["date"] = str(100 + i)
        self.assertEqual(harness.compare_history(swift, python).status, "fail")

    def test_optional_rows_with_no_numeric_overlap_are_skipped(self):
        earnings = {"rows": [{"date": "2026-01-01"}, {"date": "2026-04-01"}]}
        income = {"rows": [{"year": "2025"}, {"year": "2026"}]}
        self.assertEqual(harness.compare_earnings(earnings, earnings).status, "skip")
        self.assertEqual(harness.compare_income(income, income).status, "skip")

    def test_optional_rows_missing_one_sided_values_fail(self):
        earnings = {"rows": [{"date": "2026-01-01", "epsEstimate": 2}]}
        null_earnings = {"rows": [{"date": "2026-01-01"}]}
        income = {"rows": [{"year": "2026", "totalRevenue": 100}]}
        null_income = {"rows": [{"year": "2026"}]}
        self.assertEqual(harness.compare_earnings(earnings, null_earnings).status, "fail")
        self.assertEqual(harness.compare_income(income, null_income).status, "fail")


if __name__ == "__main__":
    unittest.main()
