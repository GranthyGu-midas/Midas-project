#!/usr/bin/env python3
"""Exercise the demo's strategy controls against real native processes and Gateway history."""

import argparse
from copy import deepcopy
from decimal import Decimal
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import signal
import sys
import time

from integration import ROOT, TestDemo


class StrategyDemo(TestDemo):
    def action(self, name, shard=None, profile=None, expected_error=None, speed=1):
        self.request("/api/action", {"action": name, "shard": shard, "speed": speed, "strategy": profile})
        result = self.wait(lambda state: state["busy"] is None, 100)
        if expected_error:
            assert expected_error in (result["error"] or ""), result["error"]
        else:
            assert not result["error"], result["error"]
        print(f"PASS action={name} shard={shard} expected_error={expected_error}", flush=True)
        return result

    def account(self, predicate):
        return self.wait(lambda state: state["strategy"]["status"] == "running"
                         and predicate(state["strategy"]["summary"]))

    def profile(self, name):
        profile = deepcopy(self.state()["strategy"]["profile"])
        profile.update(strategy=name, decision_ms="100", twap_interval_ms="250",
                       cooldown_ms="200", max_hold_ms="300", imbalance_entry="0.01")
        return profile

    def run(self):
        try:
            self.start()
            profile = self.profile("twap")
            profile["fee_bps"] = "10"
            for product in profile["products"].values():
                product.update(initial_position="0", order_quantity="0.01", twap_target="0.03")
            self.action("strategy_start", profile=profile)
            filled = self.account(lambda account: account["trades"] == 6)
            filled = self.wait(lambda state: 0 < self.events(state) < state["dataset"]["events"])
            assert filled["processes"]["chronoflow"]["running"]
            summary = filled["strategy"]["summary"]
            assert abs(Decimal(str(summary["cash"])) - Decimal("99993.93394")) < Decimal("0.000001")
            assert len(summary["recent_fills"]) == 6
            assert all(isinstance(fill["id"], str) and isinstance(fill["order_id"], str)
                       for fill in summary["recent_fills"])
            assert "alice-pass" not in json.dumps(filled)
            valued = self.wait(lambda state: state["strategy"]["performance"]["last_valid"] is not None
                               and abs(state["strategy"]["performance"]["last_valid"]["net_pnl"] + .06606) < .000001)
            curve = valued["strategy"]["performance"]
            assert curve["points"][0][1] == 0 and curve["last_valid"]["carried_trades"] == 0
            continuous = self.wait(lambda state: state["strategy"]["performance"]["samples"] >= 12)
            assert all(point[1] is not None for point in continuous["strategy"]["performance"]["points"]), (
                "Healthy Publisher updates produced invalid PnL marks")
            baseline = Path(valued["session"]) / "strategy/performance/baseline.txt"
            baseline_bytes = baseline.read_bytes()
            self.action("pause")
            self.wait(lambda state: state["strategy"]["summary"]["replay_enabled"] is False)
            self.action("strategy_stop")
            stopped = self.state()["strategy"]
            assert stopped["status"] == "stopped" and stopped["summary"]["orders"] == []
            changed = deepcopy(profile)
            changed["initial_cash"] = "123"
            self.action("strategy_start", profile=changed, expected_error="fixed")
            self.action("start", speed=5)
            assert self.state()["q"]["speed"] == 5
            self.action("pause")
            fast_session = self.state()["session"]
            self.stop(script=True)
            self.start()
            assert self.state()["session"] == fast_session and self.state()["q"]["speed"] == 5
            self.wait(lambda state: state["publication_ms"] == 40)

            # Crash the strategy itself after reaching its target. History prevents a second buy.
            self.action("strategy_start")
            resumed = self.account(lambda account: account["trades"] == 6)
            assert resumed["strategy"]["summary"]["recent_fills"] == summary["recent_fills"]
            assert baseline.read_bytes() == baseline_bytes
            os.kill(resumed["processes"]["strategy"]["pid"], signal.SIGKILL)
            self.wait(lambda state: state["strategy"]["status"] == "attention")
            self.action("strategy_start")
            self.account(lambda account: account["trades"] == 6)
            time.sleep(0.8)
            assert self.state()["strategy"]["summary"]["trades"] == 6
            old_session = self.state()["session"]
            self.stop(script=True)
            self.start()
            assert self.state()["session"] == old_session
            self.action("strategy_start")
            self.account(lambda account: account["trades"] == 6)
            assert baseline.read_bytes() == baseline_bytes
            assert len(self.state()["strategy"]["performance"]["points"]) >= len(curve["points"])
            self.action("strategy_stop")

            # Maker orders must survive engine faults without becoming invented duplicate quotes.
            self.action("new_session")
            assert not self.state()["strategy"]["configured"] and Path(old_session).exists()
            self.action("strategy_start", profile=self.profile("maker"))
            ready = self.account(lambda account: account["open_orders"] == 4)
            assert ready["strategy"]["summary"]["reserved_cash"] > 0
            assert self.events(ready) < ready["dataset"]["events"]
            self.action("pause")
            self.account(lambda account: account["open_orders"] == 0 and not account["replay_enabled"])
            self.action("start")
            self.account(lambda account: account["open_orders"] == 4)
            self.action("crash", "1")
            self.wait(lambda state: not state["strategy"]["markets"].get("BTC", False))
            self.action("recover", "1")
            self.account(lambda account: account["open_orders"] == 4 and account["reconnects"] >= 1)
            self.action("restart", "2")
            self.account(lambda account: account["open_orders"] == 4)
            # Whole-demo shutdown cancels maker orders while Gateway is still available.
            report = Path(self.state()["strategy"]["report"])
            self.stop(script=True)
            final = json.loads((report / "summary.json").read_text())
            assert final["clean_stop"] and not final["orders"] and final["reserved_cash"] == 0
            self.start()
            self.action("new_session")
            # Joining an accelerated replay retains the selected rate for every component.
            self.action("start", speed=5)
            self.wait(lambda state: 0 < self.events(state) < state["dataset"]["events"])
            self.action("strategy_start", profile=self.profile("imbalance"))
            assert self.state()["q"]["speed"] == 5
            accelerated = self.account(lambda account: account["trades"] >= 2
                                      and account["replay_speed"] == 5
                                      and Decimal(account["products"]["BTC"]["sold"]) > 0)
            assert accelerated["publication_ms"] == 40
            publisher_logs = list((Path(accelerated["session"]) / "logs").glob("publisher-*.log"))
            assert any("PUBLISHER_SPEED speed=5 period_ns=40000000" in path.read_text()
                       for path in publisher_logs)
            finished = self.wait(lambda state: state["q"]["state"] == "complete"
                                 and state["strategy"]["status"] == "stopped", 45)
            assert finished["strategy"]["summary"]["open_orders"] == 0
            assert finished["strategy"]["performance"]["last_valid"]["source_ms"] == (
                finished["dataset"]["start_ms"] + finished["dataset"]["duration_ms"])
            self.stop()
            print(f"PASS concurrent replay/trading, three strategies, PnL recovery, pause and completion\nEvidence: {self.root}", flush=True)
        finally:
            if self.process and self.process.poll() is None:
                self.process.send_signal(signal.SIGINT)
                self.process.wait(timeout=120)
            if self.output:
                self.output.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build/bin")
    args = parser.parse_args()
    demo = StrategyDemo(args)
    spec = importlib.util.spec_from_file_location("strategy_demo_fixture", ROOT / "tests/chronoflow/process.py")
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    args.bundle = demo.root / "bundle"
    manifest = fixture.fixture(args.bundle)
    # Keep historical events arriving while strategies trade and fault/recovery controls run.
    path = args.bundle / "events.bin"
    data = bytearray(path.read_bytes())
    for offset in range(64, len(data), 64):
        row = list(fixture.RECORD.unpack_from(data, offset))
        row[2] *= 10
        row[1] = int(manifest["start_ns"]) + row[2]
        fixture.RECORD.pack_into(data, offset, *row)
    path.write_bytes(data)
    manifest["duration_ns"] = str(int(manifest["duration_ns"]) * 10)
    manifest["end_ns"] = str(int(manifest["start_ns"]) + int(manifest["duration_ns"]))
    manifest["files"]["events.bin"]["sha256"] = hashlib.sha256(data).hexdigest()
    (args.bundle / "manifest.json").write_text(json.dumps(manifest))
    demo.run()


if __name__ == "__main__":
    main()
