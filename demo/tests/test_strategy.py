"""Validate immutable account profiles and truthful strategy report presentation."""

from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "demo"))
from strategy import StrategySession, defaults, validate


class StrategyTests(unittest.TestCase):
    def test_reject_invalid_fixed_point_and_account_constraints(self):
        for field, value in (("initial_cash", "nan"), ("initial_cash", "1\nuser=bob"),
                             ("fee_bps", "1001"), ("decision_ms", True),
                             ("imbalance_entry", "1"), ("imbalance_exit", "0.9")):
            with self.subTest(field=field, value=value):
                profile = defaults(ROOT)
                profile[field] = value
                with self.assertRaises(ValueError):
                    validate(profile)
        for field, value in (("initial_position", "-1"), ("order_quantity", "0.000000001"),
                             ("max_position", "0.0001"), ("twap_target", "0")):
            with self.subTest(field=field, value=value):
                profile = defaults(ROOT)
                profile["products"]["BTC"][field] = value
                with self.assertRaises(ValueError):
                    validate(profile)

    def test_resume_preserves_baseline_and_refuses_new_account_parameters(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            session = StrategySession(directory, ROOT)
            original = defaults(ROOT)
            session.configure(original)
            report = session.new_run()
            restored = StrategySession(directory, ROOT)
            self.assertEqual(restored.report, report)
            self.assertEqual(restored.profile, original)
            for field, value in (("strategy", "twap"), ("initial_cash", "100001")):
                changed = deepcopy(original)
                changed[field] = value
                with self.assertRaisesRegex(ValueError, "fixed"):
                    restored.configure(changed)
            self.assertEqual(restored.profile, original)
            self.assertEqual(json.loads((directory / "strategy/profile.json").read_text()), original)

    def test_no_live_account_until_current_run_reconciles(self):
        with tempfile.TemporaryDirectory() as temporary:
            session = StrategySession(Path(temporary), ROOT)
            session.configure(None)
            report = session.new_run()
            summary = {"timestamp_ms": int(time.time() * 1000), "orders": [],
                       "clean_stop": False, "reconciled": True}
            (report / "summary.json").write_text(json.dumps(summary))
            # A complete current report is sufficient, even if stdout READY was interleaved.
            self.assertEqual(session.snapshot(True)["status"], "running")
            session.message("READY account=alice")
            session.message("MARKET_READY symbol=BTC fresh")
            self.assertEqual(session.snapshot(True)["markets"], {"BTC": True})
            session.message("DISCONNECTED unknown outcome")
            self.assertEqual(session.snapshot(True)["status"], "reconciling")
            self.assertEqual(session.snapshot(True)["markets"], {})
            self.assertEqual(session.snapshot(False)["status"], "attention")
            session.new_run()
            self.assertIsNone(session.snapshot(True)["summary"])

    def test_credentials_only_enter_process_environment(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            exchange = directory / "exchange.conf"
            exchange.write_text("user=alice,local-secret\n")
            session = StrategySession(directory, ROOT)
            environment = session.environment(exchange)
            self.assertEqual(environment["MIDAS_STRATEGY_PASSWORD"], "local-secret")
            self.assertNotIn("local-secret", json.dumps(session.snapshot(False)))
            session.configure(None)
            self.assertNotIn("local-secret", (directory / "strategy/strategy.conf").read_text())


if __name__ == "__main__":
    unittest.main()
