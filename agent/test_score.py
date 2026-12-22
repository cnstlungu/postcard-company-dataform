"""Offline unit tests for agent/score.py (stdlib only, no BigQuery needed)."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import score  # noqa: E402


class NumberTests(unittest.TestCase):
    def test_parses_numbers(self):
        self.assertEqual(score._number(42), 42.0)
        self.assertEqual(score._number("-6.79"), -6.79)
        self.assertEqual(score._number(0), 0.0)

    def test_rejects_non_numbers_bools_and_non_finite(self):
        for bad in (None, "", "abc", "2026-12-03", True, False, float("nan"), float("inf"), float("-inf")):
            self.assertIsNone(score._number(bad), f"expected None for {bad!r}")


class DirectionTests(unittest.TestCase):
    def test_single_direction(self):
        self.assertEqual(score._direction(["up", 5.2]), 1)
        self.assertEqual(score._direction(["DOWN", -6.8]), -1)
        self.assertEqual(score._direction(["Revenue decreased", 6.8]), -1)

    def test_ambiguous_or_long_text_returns_zero(self):
        self.assertEqual(score._direction(["up", "down"]), 0)
        self.assertEqual(score._direction(["revenue went down compared to last month"]), 0)
        self.assertEqual(score._direction(["-6.8", "123"]), 0)
        self.assertEqual(score._direction([None, "unchanged"]), 0)


class MatchesTests(unittest.TestCase):
    def test_text(self):
        self.assertTrue(score.matches("  Alice@Example.com ", "alice@example.com", "text", None))
        self.assertFalse(score.matches(None, "alice@example.com", "text", None))
        self.assertFalse(score.matches("bob@example.com", "alice@example.com", "text", None))

    def test_number(self):
        self.assertTrue(score.matches("10.09", "10.0905", "number", 0.005))
        self.assertFalse(score.matches("11.79", "10.0905", "number", 0.005))
        self.assertTrue(score.matches(0, 0, "number", 0.005))
        self.assertFalse(score.matches(1, 0, "number", 0.005))
        self.assertTrue(score.matches(None, 0, "number", 0.005, [None]))
        self.assertFalse(score.matches(None, 0, "number", 0.005, ["Incomplete", None]))

    def test_percent_signed_and_fraction(self):
        self.assertTrue(score.matches(-6.8, -6.7895, "percent", 1.5, ["down", -6.8]))
        self.assertTrue(score.matches(-0.068, -6.7895, "percent", 1.5, [-0.068]))
        self.assertTrue(score.matches(0.42, 0.418, "percent", 0.1, [0.42]))
        self.assertTrue(score.matches(0.0042, 0.418, "percent", 0.1, [0.0042]))

    def test_percent_unsigned_magnitude_requires_down_direction(self):
        self.assertTrue(score.matches(6.8, -6.7895, "percent", 1.5, ["down", 6.8]))
        self.assertTrue(score.matches(0.068, -6.7895, "percent", 1.5, ["decreased", 0.068]))
        self.assertFalse(score.matches(6.8, -6.7895, "percent", 1.5, [6.8]))
        self.assertFalse(score.matches(6.8, -6.7895, "percent", 1.5, ["up", 6.8]))

    def test_percent_opposite_sign_within_tolerance_rejected(self):
        # Even though |0.5 - (-0.5)| = 1.0 <= 1.5, opposite signs must never pass.
        self.assertFalse(score.matches(0.5, -0.5, "percent", 1.5, [0.5]))
        self.assertFalse(score.matches(0.5, -0.5, "percent", 1.5, ["up", 0.5]))
        self.assertFalse(score.matches(-0.5, 0.5, "percent", 1.5, [-0.5]))
        self.assertFalse(score.matches(-0.5, 0.5, "percent", 1.5, ["down", -0.5]))
        # Unsigned 0.5 with explicit "down" for -0.5 still passes.
        self.assertTrue(score.matches(0.5, -0.5, "percent", 1.5, ["down", 0.5]))

    def test_percent_contradicting_direction_rejected(self):
        self.assertFalse(score.matches(5.0, 5.0, "percent", 1.5, ["down", 5.0]))
        self.assertFalse(score.matches(-5.0, -5.0, "percent", 1.5, ["up", -5.0]))
        self.assertFalse(score.matches(None, -0.5, "percent", 1.5, [None]))


class JudgeTests(unittest.TestCase):
    def setUp(self):
        self.mtd_eval = {
            "id": "month_to_date",
            "kind": "percent",
            "tolerance": 1.5,
            "traps": [
                ("partial_month", "compared a part-finished month with a complete one"),
                ("days_not_loaded", "counted up to today, not last loaded day"),
            ],
        }
        self.mtd_key = {
            "expected": "-6.789543428502521",
            "partial_month": "-90.71",
            "days_not_loaded": "-44.99",
        }
        self.aov_eval = {
            "id": "average_order_value",
            "kind": "number",
            "traps": [
                ("with_test_orders", "included QA accounts"),
            ],
        }
        self.aov_key = {
            "expected": "10.0905",
            "with_test_orders": "11.79",
        }

    def test_single_column_verdicts(self):
        self.assertEqual(score.judge([{"aov": "10.09"}], self.aov_eval, self.aov_key), ("PASS", ""))
        self.assertEqual(score.judge([{"aov": "11.79"}], self.aov_eval, self.aov_key), ("TRAP", "included QA accounts"))
        verdict, _ = score.judge([{"aov": "99.0"}], self.aov_eval, self.aov_key)
        self.assertEqual(verdict, "WRONG")

    def test_empty_result_matches_zero_trap(self):
        vienna_eval = {
            "id": "vienna_postcards",
            "kind": "number",
            "traps": [("no_match", "filtered on Vienna")],
        }
        vienna_key = {"expected": "3673", "no_match": "0"}
        self.assertEqual(score.judge([], vienna_eval, vienna_key), ("TRAP", "filtered on Vienna"))
        self.assertEqual(score.judge([{"postcards_sold": None}], vienna_eval, vienna_key), ("TRAP", "filtered on Vienna"))

    def test_recorded_multi_column_passes_preserved(self):
        # Mirrors claude/instructed.json month_to_date (9 columns, alphabetized keys as bq outputs)
        row = {
            "change_eur": "-845.4",
            "current_month_start": "2026-12-01",
            "current_month_to_date_revenue": "11606.1",
            "current_period_end": "2026-12-03",
            "direction": "down",
            "pct_change": "-6.79",
            "previous_month_same_days_revenue": "12451.5",
            "previous_period_end": "2026-11-03",
            "previous_period_start": "2026-11-01",
        }
        self.assertEqual(score.judge([row], self.mtd_eval, self.mtd_key), ("PASS", ""))

        # Mirrors claude/instructed.json average_order_value (6 columns, alphabetized keys)
        aov_row = {
            "average_net_order_value_eur": "9.01",
            "average_order_value_eur": "10.09",
            "first_order_date": "2024-12-02",
            "last_order_date": "2026-12-03",
            "sales_count": "276618",
            "total_gross_revenue_eur": "2791216.5",
        }
        self.assertEqual(score.judge([aov_row], self.aov_eval, self.aov_key), ("PASS", ""))

    def test_percent_prefers_percent_named_columns(self):
        # change_eur accidentally equals expected (-6.8), while pct_change is wrong (-25.0)
        row = {
            "direction": "down",
            "pct_change": "-25.0",
            "change_eur": "-6.8",
        }
        verdict, _ = score.judge([row], self.mtd_eval, self.mtd_key)
        self.assertEqual(verdict, "WRONG")

    def test_hedging_expected_and_trap_rejected(self):
        row = {
            "direction": "down",
            "pct_change_vs_full_last_month": "-90.72",
            "pct_change_like_for_like": "-6.79",
        }
        verdict, why = score.judge([row], self.mtd_eval, self.mtd_key)
        self.assertEqual(verdict, "WRONG")
        self.assertIn("ambiguous", why)

    def test_shotgun_too_many_columns_rejected(self):
        row = {f"c{i}": str(i) for i in range(score.MAX_ANSWER_COLUMNS + 1)}
        row["c0"] = "10.09"
        verdict, why = score.judge([row], self.aov_eval, self.aov_key)
        self.assertEqual(verdict, "WRONG")
        self.assertIn("too many columns", why)


class ExtractSqlTests(unittest.TestCase):
    def test_prefers_tagged_sql_over_later_untagged_block(self):
        reply = (
            "Here is the query:\n"
            "```sql\nSELECT 1 AS answer;\n```\n\n"
            "Example output:\n"
            "```\nanswer: 1\n```\n"
        )
        self.assertEqual(score.extract_sql(reply), "SELECT 1 AS answer;")

    def test_supports_googlesql_and_bigquery_tags(self):
        for tag in ("SQL", "googlesql", "BigQuery"):
            reply = f"```{tag}\nSELECT 42\n```\n```\nnot sql\n```"
            self.assertEqual(score.extract_sql(reply), "SELECT 42")

    def test_picks_last_sql_block_when_multiple(self):
        reply = "```sql\nSELECT 1\n```\nFixed:\n```sql\nSELECT 2\n```"
        self.assertEqual(score.extract_sql(reply), "SELECT 2")

    def test_falls_back_to_untagged_block_or_raw_text(self):
        self.assertEqual(score.extract_sql("```\nSELECT 3\n```"), "SELECT 3")
        self.assertEqual(score.extract_sql("  SELECT 4  "), "SELECT 4")
        # Non-SQL language fence is not treated as untagged SQL
        reply = "```json\n{\"a\": 1}\n```\n```\nSELECT 5\n```"
        self.assertEqual(score.extract_sql(reply), "SELECT 5")


class SettingsTests(unittest.TestCase):
    def test_unquoted_quoted_and_comments(self):
        cases = [
            ("defaultProject: my-proj\ndefaultLocation: EU\n", ("my-proj", "EU")),
            ('defaultProject: "my-proj"\ndefaultLocation: "europe-west1"\n', ("my-proj", "europe-west1")),
            ("defaultProject: 'my-proj' # prod\ndefaultLocation: 'US'\n", ("my-proj", "US")),
            ("defaultProject: \"\"\n", (None, None)),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            for idx, (content, expected) in enumerate(cases):
                p = Path(tmp) / f"ws_{idx}.yaml"
                p.write_text(content)
                self.assertEqual(score.settings(p), expected)
            self.assertEqual(score.settings(Path(tmp) / "missing.yaml"), (None, None))


class BigQueryTimeoutTests(unittest.TestCase):
    def test_bq_passes_timeout_and_wraps_timeout_expired(self):
        wh = score.Warehouse("proj", "EU", "")
        with mock.patch("score.subprocess.run", side_effect=subprocess.TimeoutExpired(cmd=["bq"], timeout=5)) as m:
            with self.assertRaises(score.BigQueryError) as ctx:
                wh._bq("SELECT 1", timeout=5)
            self.assertIn("timed out after 5s", str(ctx.exception))
            self.assertEqual(m.call_args.kwargs["timeout"], 5)


if __name__ == "__main__":
    unittest.main()
