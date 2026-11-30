#!/usr/bin/env python3
"""Exercise real native services through the demo API and its stop script.

Uses an isolated runtime, retains evidence, and does not touch normal engine data.
"""

import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[2]


class TestDemo:
    def __init__(self, args):
        self.args = args
        self.root = Path(tempfile.mkdtemp(prefix="midas-demo-integration-"))
        with socket.socket() as connection:
            connection.bind(("127.0.0.1", 0))
            self.port = connection.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self.token = None
        self.process = None
        self.output = None

    def request(self, path, data=None, headers=None):
        if data is not None:
            headers = headers or {"Content-Type": "application/json", "X-Demo-Token": self.token}
            request = Request(self.url + path, json.dumps(data).encode(), headers, method="POST")
        else:
            request = Request(self.url + path)
        with urlopen(request, timeout=5) as response:
            return json.load(response)

    def state(self):
        return self.request("/api/state")

    def wait(self, predicate, timeout=30):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError(f"Demo exited {self.process.returncode}; see {self.root}")
            try:
                last = self.state()
                if predicate(last):
                    return last
            except (OSError, URLError):
                pass
            time.sleep(0.15)
        raise AssertionError(f"Timed out: q={last and last['q']}, busy={last and last['busy']}, "
                             f"error={last and last['error']}; evidence={self.root}")

    def start(self):
        self.output = (self.root / f"server-{time.time_ns()}.log").open("w")
        self.process = subprocess.Popen(
            [sys.executable, "-B", str(ROOT / "demo/server.py"), "--runtime-dir", str(self.root),
             "--port", str(self.port), "--bundle", str(self.args.bundle), "--build-dir", str(self.args.build_dir)],
            cwd=ROOT, stdout=self.output, stderr=subprocess.STDOUT)
        self.wait(lambda state: len(state["assets"]) == 2)
        self.token = self.request("/api/bootstrap")["token"]

    def action(self, name, shard=None):
        self.request("/api/action", {"action": name, "shard": shard, "speed": 5})
        result = self.wait(lambda state: state["busy"] is None, 100)
        assert not result["error"], result["error"]
        print(f"PASS action={name} shard={shard}", flush=True)
        return result

    @staticmethod
    def events(state):
        return sum(asset["events"] for asset in state["assets"])

    def stop(self, script=False):
        if not self.process or self.process.poll() is not None:
            return
        pids = [item["pid"] for item in self.state()["processes"].values()]
        if script:
            subprocess.run(["bash", str(ROOT / "demo/stop.sh"), "--runtime-dir", str(self.root)],
                           check=True, timeout=120)
        else:
            self.process.send_signal(signal.SIGINT)
        assert self.process.wait(timeout=120) == 0
        self.output.close()
        for pid in pids:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                continue
            raise AssertionError(f"Owned process {pid} was left alive")
        assert not (self.root / "control.json").exists()
        print("PASS clean shutdown, no owned processes left", flush=True)

    def run(self):
        try:
            self.start()
            for headers in ({"Content-Type": "application/json"},
                            {"Content-Type": "application/json", "X-Demo-Token": self.token,
                             "Origin": "https://unrelated.example"}):
                try:
                    self.request("/api/action", {"action": "start"}, headers)
                    raise AssertionError("Unauthorized control was accepted")
                except HTTPError as error:
                    assert error.code == 403
            self.action("start")
            self.wait(lambda state: self.events(state) > 5000)
            self.action("pause")
            paused = self.wait(lambda state: not state["processes"]["chronoflow"]["running"])
            self.action("start")
            self.wait(lambda state: self.events(state) > self.events(paused) + 1000)

            for shard, fault in (("1", "shutdown"), ("2", "crash")):
                before = self.state()
                slot = before["assets"][int(shard) - 1]["engine"]["active"]
                old_pid = before["processes"][f"shard-{shard}-{slot}"]["pid"]
                self.action(fault, shard)
                self.wait(lambda state: state["q"]["state"] == "waiting")
                offline = self.wait(lambda state: not state["assets"][int(shard) - 1]["online"])
                assert offline["processes"]["chronoflow"]["running"]
                self.action("recover", shard)
                restored = self.wait(lambda state: state["q"]["state"] == "running"
                                     and self.events(state) > self.events(before))
                assert restored["processes"][f"shard-{shard}-{slot}"]["pid"] != old_pid
                assert restored["assets"][int(shard) - 1]["recovery"] is not None

            for shard in ("1", "2"):
                self.action("restart", shard)
                self.wait(lambda state: state["assets"][int(shard) - 1]["engine"]["active"] == "B")

            finished = self.wait(lambda state: state["q"]["state"] == "complete"
                                 and self.events(state) == state["dataset"]["events"]
                                 and all(asset["market"]["trade_count"] == asset["commit"].get("trade_count")
                                         for asset in state["assets"]), 150)
            for asset in finished["assets"]:
                assert len(asset["book"]["bids"]) == len(asset["book"]["asks"]) == 5
                assert asset["market"]["candles"] and asset["market"]["trades"]
                assert asset["observer_lag"] == 0
                assert not asset["feed_error"]
            totals = [asset["market"]["trade_count"] for asset in finished["assets"]]
            original_session = finished["session"]
            print(f"PASS full bundle: {self.events(finished)} events; trades={totals}", flush=True)
            self.stop(script=True)

            self.start()
            restored = self.wait(lambda state: [asset["market"]["trade_count"] for asset in state["assets"]] == totals)
            assert restored["session"] == original_session
            self.action("start")
            self.wait(lambda state: state["q"]["state"] == "complete")
            assert [asset["market"]["trade_count"] for asset in self.state()["assets"]] == totals
            self.action("new_session")
            new = self.wait(lambda state: state["session"] != original_session and self.events(state) == 0)
            assert Path(original_session).exists()
            assert all(asset["market"]["trade_count"] == 0 for asset in new["assets"])
            self.stop()
            print(f"PASS recovery across server restart and preserved new-session history\nEvidence: {self.root}", flush=True)
        finally:
            if self.process and self.process.poll() is None:
                self.process.send_signal(signal.SIGINT)
                self.process.wait(timeout=120)
            if self.output:
                self.output.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path,
                        default=ROOT / "data/replay/hyperliquid_btc_eth_20261123T135500Z_5m_v1")
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build/bin")
    TestDemo(parser.parse_args()).run()


if __name__ == "__main__":
    main()
