#!/usr/bin/env python3
"""Exercise StrategyRunner against real Gateway, Router, shards and Publisher."""

import argparse
from decimal import Decimal
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import tempfile
import threading
import time


ROOT = Path(__file__).resolve().parents[2]


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


exchange = module("strategy_exchange_helpers", ROOT / "tests/coinbase/process.py")
chrono = module("strategy_chronoflow_helpers", ROOT / "tests/chronoflow/process.py")


def check(value, message):
    if not value:
        raise AssertionError(message)


def wait(predicate, message, timeout=20):
    return exchange.eventually(predicate, message, timeout)


def events(path):
    file = path / "events.jsonl"
    if not file.exists():
        return []
    result = []
    for line in file.read_text().splitlines():
        try:
            result.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return result


def state(path):
    try:
        return json.loads((path / "summary.json").read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def config(path, strategy, user, position="0", target="0.03"):
    path.write_text(
        f"strategy={strategy}\nuser={user}\ninitial_cash=100000\n"
        f"product=1,BTC,0.01,{position},1,{target}\n"
        f"product=2,ETH,0.01,{position},1,{target}\n"
        "decision_ms=100\ntwap_interval_ms=250\ncooldown_ms=200\n"
        "stale_ms=600\nmax_hold_ms=60000\nshutdown_timeout_ms=5000\n")
    return path


def launch_strategy(deployment, strategy, user, position="0", suffix="", port=None):
    cfg = config(deployment.root / f"strategy-{strategy}{suffix}.conf", strategy, user, position)
    output = deployment.root / f"strategy-{strategy}{suffix}"
    args = ["bash", ROOT / "src/scripts/run_strategy.sh", "--build-dir", deployment.bin,
            "--config", cfg, "--exchange-config", deployment.config,
            "--publisher-config", deployment.pub, "--output", output]
    if port:
        args += ["--gateway-port", port]
    proc = deployment.launch(args, f"strategy-{strategy}{suffix}.log")
    wait(lambda: any(e["event"] == "READY" for e in events(output)), "Strategy did not reconcile")
    return proc, output


def stop_strategy(proc, output):
    proc.send_signal(signal.SIGTERM)
    check(proc.wait(timeout=10) == 0, f"Strategy stop failed: {output}")
    check(state(output)["clean_stop"] and state(output)["open_orders"] == 0,
          "Strategy left unconfirmed orders")
    report = state(output)
    check(report["orders"] == [] and report["reserved_cash"] == 0,
          "Final demo report retained canceled orders or reserved funds")
    fills = report["recent_fills"]
    check(len(fills) == min(64, report["trades"]), "Recent fills are not bounded/reconstructed")
    check(len({item["id"] for item in fills}) == len(fills), "Report contains duplicate own fills")
    check(all(isinstance(item["id"], str) and isinstance(item["order_id"], str) for item in fills),
          "Order/trade IDs must stay exact in browser JSON")


def multicast(deployment):
    publisher = next(p for p in deployment.children
                     if Path(p.args[0]).name == "market_broadcast")
    publisher.terminate()
    publisher.wait(timeout=10)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    lines = [line for line in deployment.pub.read_text().splitlines()
             if not line.startswith("udp_receiver=")]
    lines += [f"multicast_group=239.10.10.9,{port}", "multicast_interface=127.0.0.1",
              "client_late_after_ms=600", "client_stale_after_ms=1200"]
    deployment.pub.write_text("\n".join(lines) + "\n")
    return deployment.launch([deployment.bin / "market_broadcast", "publish", "--config", deployment.pub],
                             "publisher-multicast.log")


def seed(deployment, buy_size="10", sell_size="10"):
    buyer = exchange.Client(deployment.gateway, "Alice")
    seller = exchange.Client(deployment.gateway, "Bob")
    bids = {}
    for symbol in ("BTC", "ETH"):
        bids[symbol] = buyer.order(symbol, 1, "99", buy_size)
        seller.order(symbol, 2, "101", sell_size)
    wait(lambda: len(exchange.market(deployment.query, 1)[1]) == 2, "No public book")
    return buyer, seller, bids


class LostAckProxy:
    """Drop one committed NEW acknowledgement, then reconnect transparently."""

    def __init__(self, upstream):
        self.upstream = upstream
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.port = self.listener.getsockname()[1]
        self.stop = threading.Event()
        self.dropped = False
        self.new_orders = 0
        self.error = None
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def run(self):
        try:
            while not self.stop.is_set():
                try:
                    client, _ = self.listener.accept()
                except socket.timeout:
                    continue
                with client, socket.create_connection(("127.0.0.1", self.upstream), timeout=5) as server:
                    buffer = bytearray()
                    suppress = False
                    ended = False
                    while not ended and not self.stop.is_set():
                        for source in select.select([client, server], [], [], 0.1)[0]:
                            data = source.recv(65536)
                            if not data:
                                ended = True
                                break
                            if source is client:
                                buffer.extend(data)
                                while len(buffer) >= exchange.HEADER.size:
                                    kind, length, _ = exchange.HEADER.unpack_from(buffer)
                                    if len(buffer) < length:
                                        break
                                    frame = bytes(buffer[:length])
                                    del buffer[:length]
                                    if kind == 3:
                                        self.new_orders += 1
                                        suppress = not self.dropped
                                    server.sendall(frame)
                            elif suppress:
                                # Responses are emitted by the real engine only after durability.
                                self.dropped = True
                                ended = True
                                break
                            else:
                                client.sendall(data)
        except (OSError, EOFError) as error:
            if not self.stop.is_set():
                self.error = repr(error)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=7)
        self.listener.close()
        check(not self.thread.is_alive(), "Proxy thread leaked")
        check(self.error is None, f"Proxy failed: {self.error}")


def twap_case(binary, root):
    deployment = exchange.Deployment(binary, root)
    clients = []
    proxy = None
    try:
        multicast(deployment)
        buyer, seller, _ = seed(deployment)
        clients += [buyer, seller]
        proxy = LostAckProxy(deployment.gateway)
        proc, output = launch_strategy(deployment, "twap", "Dave", port=proxy.port)
        wait(lambda: state(output).get("trades") == 6, "TWAP targets were not filled")
        check(proxy.dropped and proxy.new_orders == 6, "Unknown-outcome order was resubmitted")
        check(any("outcome unknown" in e["detail"] for e in events(output)), "Missing lost-ack diagnostic")
        check(state(output)["products"]["BTC"]["bought"] == "0.03000000", "BTC target overshoot")
        check(state(output)["products"]["ETH"]["bought"] == "0.03000000", "ETH target overshoot")
        check(exchange.rpc(deployment.control, "restart 1")["ok"], "Planned restart failed")
        time.sleep(0.8)
        stop_strategy(proc, output)
        # Recreate the entire strategy process. The target comes from account history.
        proc, reloaded = launch_strategy(deployment, "twap", "Dave", suffix="-reloaded")
        wait(lambda: state(reloaded).get("trades") == 6, "History was not rebuilt after process restart")
        time.sleep(1)
        check(not any(e["event"] == "SEND" for e in events(reloaded)), "Restart bought the target again")
        stop_strategy(proc, reloaded)
        check(state(output)["cash"] == state(reloaded)["cash"], "Reconstruction changed cash")
        # More than one history page on BTC, plus an independent ETH page.
        history_client = exchange.Client(deployment.gateway, "Dave")
        clients.append(history_client)
        for _ in range(260):
            history_client.order("BTC", 1, "101", "0.00000001", 1)
        history_client.snapshot()
        history_client.close()
        clients.remove(history_client)
        proc, paged = launch_strategy(deployment, "twap", "Dave", suffix="-paged")
        wait(lambda: state(paged).get("trades") == 266, "Paginated history was truncated")
        check(state(paged)["products"]["BTC"]["bought"] == "0.03000260", "History page accounting")
        expected_cash = Decimal("100000") - Decimal("101") * Decimal("0.06000260")
        check(abs(Decimal(str(state(paged)["cash"])) - expected_cash) < Decimal("0.00000001"),
              "Paginated history reconstructed the wrong cash balance")
        stop_strategy(proc, paged)
        print("PASS TWAP: two products, lost durable acknowledgement, target, restart, cash", flush=True)
    finally:
        for client in clients:
            client.close()
        deployment.close()
        if proxy:
            proxy.close()


def maker_case(binary, root):
    deployment = exchange.Deployment(binary, root)
    clients = []
    proxy = None
    try:
        publisher = multicast(deployment)
        buyer, seller, _ = seed(deployment)
        clients += [buyer, seller]
        proxy = LostAckProxy(deployment.gateway)
        proc, output = launch_strategy(deployment, "maker", "Carol", position="0.1", port=proxy.port)
        wait(lambda: state(output).get("open_orders") == 4, "Maker did not quote both sides/products")
        check(proxy.dropped and proxy.new_orders == 4, "Lost GTC acknowledgement duplicated a quote")
        seller.order("BTC", 2, "99", "10.005", 1)
        wait(lambda: state(output).get("trades") == 1, "Maker did not receive its partial fill")
        check(state(output)["products"]["BTC"]["position"] == "0.10500000", "Partial-fill position")
        buyer.order("BTC", 1, "100", "10")
        wait(lambda: any("quote_price_changed" in e["detail"] for e in events(output)),
             "Maker did not cancel when the best price changed")
        wait(lambda: any("action=NEW" in e["detail"] and "price=100 " in e["detail"]
                         for e in events(output)), "Maker did not reprice")
        publisher.terminate()
        publisher.wait(timeout=10)
        wait(lambda: state(output).get("open_orders") == 0, "Stale feed did not cancel quotes")
        before = sum(e["event"] == "SEND" and "action=NEW" in e["detail"] for e in events(output))
        time.sleep(0.8)
        after = sum(e["event"] == "SEND" and "action=NEW" in e["detail"] for e in events(output))
        check(before == after, "Strategy traded on stale quotes")
        deployment.launch([binary / "market_broadcast", "publish", "--config", deployment.pub],
                          "publisher-restored.log")
        wait(lambda: state(output).get("open_orders") == 4, "New Publisher epoch did not recover")
        stop_strategy(proc, output)
        print("PASS maker: FIFO partial fill, reprice, stale cancel, epoch recovery, orderly stop", flush=True)
    finally:
        for client in clients:
            client.close()
        deployment.close()
        if proxy:
            proxy.close()


def imbalance_case(binary, root):
    deployment = exchange.Deployment(binary, root)
    clients = []
    try:
        multicast(deployment)
        buyer, seller, bids = seed(deployment, "8", "2")
        clients += [buyer, seller]
        proc, output = launch_strategy(deployment, "imbalance", "Dave")
        wait(lambda: state(output).get("trades") == 2, "Imbalance entries missing")
        for order_id in bids.values():
            buyer.reduce(order_id, "1")
        wait(lambda: state(output).get("trades") == 4, "Imbalance exits missing")
        for holding in state(output)["products"].values():
            check(holding["position"] == "0.00000000", "Exit left unexpected inventory")
        check(any("imbalance_exit" in e["detail"] for e in events(output)), "No signal-based exit")
        stop_strategy(proc, output)
        print("PASS imbalance: Publisher signal, two-product entry/exit, fill-driven exposure", flush=True)
    finally:
        for client in clients:
            client.close()
        deployment.close()


class ReplayDeployment(chrono.Deployment):
    def __init__(self, binary, root, manifest):
        self.market_ports = {}
        for shard in (1, 2):
            with socket.socket() as reserved:
                reserved.bind(("127.0.0.1", 0))
                self.market_ports[shard] = reserved.getsockname()[1]
        super().__init__(binary, root, manifest)
        self.bin = binary
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            query = reserved.getsockname()[1]
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reserved:
            reserved.bind(("127.0.0.1", 0))
            udp = reserved.getsockname()[1]
        self.pub = root / "publisher.conf"
        lines = ["symbols=1:BTC,2:ETH", f"multicast_group=239.10.10.9,{udp}",
                 "multicast_interface=127.0.0.1", "query_host=127.0.0.1", f"query_port={query}"]
        for shard in (1, 2):
            lines.append(f"shard=s{shard},tcp,127.0.0.1,{self.market_ports[shard]},"
                         f"{root}/unused-{shard}.mmap,{shard}")
        self.pub.write_text("\n".join(lines) + "\n")
        self.launch([binary / "market_broadcast", "publish", "--config", self.pub], "publisher.log")

    def worker(self, shard):
        self.generation += 1
        process = self.launch(
            [self.binary / "market_matching_engine", "--shard", shard, "--config", self.config,
             "--data-dir", self.root / "engine-data", "--market-port", self.market_ports[shard],
             "--checkpoint-ms", "200"], f"worker-{shard}-{self.generation}.log")
        self.workers[shard] = process
        return process


def replay_case(binary, root):
    bundle = root / "bundle"
    manifest = chrono.fixture(bundle)
    # Stretch this deterministic fixture to ten seconds at native replay speed.
    data = bytearray((bundle / "events.bin").read_bytes())
    start = int(manifest["start_ns"])
    for offset in range(64, len(data), 64):
        record = list(chrono.RECORD.unpack_from(data, offset))
        record[2] *= 5
        record[1] = start + record[2]
        chrono.RECORD.pack_into(data, offset, *record)
    (bundle / "events.bin").write_bytes(data)
    manifest["files"]["events.bin"]["sha256"] = hashlib.sha256(data).hexdigest()
    manifest["duration_ns"] = str(int(manifest["duration_ns"]) * 5)
    manifest["end_ns"] = str(start + int(manifest["duration_ns"]))
    (bundle / "manifest.json").write_text(json.dumps(manifest))
    deployment = ReplayDeployment(binary, root / "exchange", manifest)
    try:
        proc, output = launch_strategy(deployment, "twap", "Alice")
        replay, replay_log = deployment.replay(bundle, 1)
        wait(lambda: state(output).get("trades") == 6, "No trades against ChronoFlow orders")
        deployment.workers[1].kill()
        deployment.workers[1].wait(timeout=10)
        wait(lambda: any(e["event"] == "DISCONNECTED" for e in events(output)), "No shard-failure warning")
        deployment.worker(1)
        wait(lambda: state(output).get("reconciled") and state(output).get("reconnects", 0) >= 1,
             "Strategy did not reconcile after shard recovery")
        check(replay.wait(timeout=30) == 0, f"ChronoFlow recovery failed: {replay_log}")
        stop_strategy(proc, output)
        check(state(output)["trades"] == 6, "Recovery duplicated strategy fills")
        check(len([e for e in events(output) if e["event"] == "SEND" and
                   "action=NEW" in e["detail"]]) == 6, "Recovery repeated strategy input")
        print("PASS ChronoFlow coexistence: same books, two shards, crash recovery, no duplicate buys", flush=True)
    finally:
        deployment.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="strategy-", dir=args.output.resolve()))
    os.environ["MIDAS_STRATEGY_PASSWORD"] = "test"
    os.environ["NO_COLOR"] = "1"
    print("EVIDENCE", root, flush=True)
    for name, case in (("twap", twap_case), ("maker", maker_case),
                       ("imbalance", imbalance_case), ("chronoflow", replay_case)):
        path = root / name
        path.mkdir()
        case(args.binary.resolve(), path)
    (root / "results.json").write_text(json.dumps({"passed": True, "cases": 4}, indent=2))
    print("PASS strategy process suite", flush=True)


if __name__ == "__main__":
    main()
