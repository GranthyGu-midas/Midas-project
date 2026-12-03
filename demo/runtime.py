"""Own an isolated real exchange and expose a small, serialized operator interface."""

from collections import deque
import importlib.util
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
import uuid

from feeds import Bundle, JournalReader, MarketView, snapshot
from strategy import StrategySession, validate as validate_strategy


ROOT = Path(__file__).resolve().parents[1]
CLUSTER_PATH = ROOT / "src/matching_engine/cluster"
sys.path.insert(0, str(CLUSTER_PATH))
SPEC = importlib.util.spec_from_file_location("midas_demo_cluster", CLUSTER_PATH / "run.py")
cluster_module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cluster_module)
Rpc = cluster_module.Rpc
worker_status = cluster_module.worker_status


def atomic_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    os.replace(temporary, path)


class DemoCluster(cluster_module.Cluster):
    def __init__(self, args, app):
        self.app = app
        super().__init__(args)

    def spawn(self, key, arguments):
        process = self.app.spawn(key, arguments, self.logs)
        with self.process_lock:
            self.processes[key] = process
        return process


class Application:
    ACTIONS = {"start", "pause", "shutdown", "crash", "recover", "restart", "new_session",
               "strategy_start", "strategy_stop"}

    def __init__(self, args):
        self.args = args
        self.lock = threading.RLock()
        self.operation = threading.Lock()
        self.closing = threading.Event()
        self.observers_stop = threading.Event()
        self.observers = []
        self.processes = {}
        self.readers = {}
        self.logs = deque(maxlen=200)
        self.log_sequence = 0
        self.cluster = None
        self.session = None
        self.job = None
        self.error = None
        self.instance = uuid.uuid4().hex
        self.q_state = "ready"
        self.speed = args.speed
        self.publication_ms = 200
        self.report = None
        self.strategy = None
        self.replay_anchor = None
        self.replay_offset = 0
        self.replay_cursor = 0
        self.market_after = 0
        self.assets = {}
        self.bundle = Bundle(args.bundle)
        self.runtime = args.runtime_dir.resolve()
        self.runtime.mkdir(parents=True, exist_ok=True)
        self.console_color = sys.stdout.isatty() and "NO_COLOR" not in os.environ
        cluster_module.log = self.cluster_log
        for name in ("market_matching_engine", "market_engine_router", "market_gateway",
                     "market_broadcast", "market_chronoflow", "market_strategy"):
            if not os.access(args.build_dir / name, os.X_OK):
                raise ValueError(f"Missing {name} in {args.build_dir}; run bash src/scripts/build.sh")

    def event(self, component, message, level="info"):
        message = re.sub(r"\x1b\[[0-9;]*m", "", message)
        with self.lock:
            self.log_sequence += 1
            entry = {"id": self.log_sequence, "time": int(time.time() * 1000),
                     "component": component, "message": message.rstrip(), "level": level}
            self.logs.append(entry)
            line = f"{time.strftime('%H:%M:%S')} [{component}] {message.rstrip()}"
            if self.console_color:
                color = {"info": "36", "success": "32", "warning": "33", "error": "31"}[level]
                line = f"\033[{color}m{line}\033[0m"
            print(line, flush=True)
            if self.session:
                with (self.session / "events.jsonl").open("a") as out:
                    out.write(json.dumps(entry, ensure_ascii=False) + "\n")

    def cluster_log(self, event, **fields):
        level = "error" if "FAILED" in event or "ATTENTION" in event else "info"
        if "COMPLETE" in event or "READY" in event:
            level = "success"
        values = {key: round(value, 2) if isinstance(value, float) else value
                  for key, value in fields.items()}
        self.event("cluster", event + " " + " ".join(f"{k}={v}" for k, v in values.items()), level)

    def spawn(self, name, arguments, log_dir=None, environment=None):
        log_dir = log_dir or self.session / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        path = log_dir / f"{name}-{time.time_ns()}.log"
        process = subprocess.Popen(list(map(str, arguments)), cwd=ROOT,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   text=True, encoding="utf-8", errors="replace", bufsize=1,
                                   env=environment)
        with self.lock:
            self.processes[name] = process

        def output():
            with path.open("w") as out:
                for line in process.stdout:
                    out.write(line)
                    out.flush()
                    level = "info"
                    if "ERROR" in line or "FAILED" in line:
                        level = "error"
                    elif "PAUSED" in line or "RECOVERY_WAIT" in line:
                        level = "warning"
                    elif "COMPLETE" in line or "RESUMED" in line:
                        level = "success"
                    if name == "chronoflow":
                        self.q_message(line)
                    if name == "strategy":
                        with self.lock:
                            self.strategy.message(line)
                        if line.startswith("ACCOUNT "):
                            continue  # Structured reports drive the account panel; keep full stdout on disk.
                        if line.startswith(("STOPPED ", "UNCLEAN_STOP ")):
                            line = line.split("; {")[0] + "\n"
                        if line.startswith(("DISCONNECTED ", "UNCLEAN_STOP ")):
                            level = "error"
                        elif line.startswith(("READY ", "FILL ", "STOPPED ")):
                            level = "success"
                        elif line.startswith(("REJECTED ", "STOPPING ")):
                            level = "warning"
                    if name == "publisher" and "PUBLISHER_SPEED " in line:
                        period = re.search(r"period_ns=(\d+)", line)
                        if period:
                            with self.lock:
                                self.publication_ms = int(period.group(1)) / 1000000
                    if name == "publisher" and "Published index=" in line:
                        index = re.search(r"Published index=(\d+)", line)
                        if index and int(index.group(1)) % 50:
                            continue  # Every publication remains in the component log.
                    self.event(name, line, level)
            process.stdout.close()
            code = process.wait()
            with self.lock:
                current = self.processes.get(name) is process
                if current and name == "chronoflow" and self.q_state != "complete":
                    self.replay_cursor = self.replay_time()
                    self.q_state = "paused" if code in (0, 130, -15) else "error"
                    self.write_replay_control()
            self.event(name, f"PROCESS_EXIT pid={process.pid} code={code}",
                       "warning" if code != 0 else "info")

        reader = threading.Thread(target=output, name=f"log-{name}", daemon=True)
        self.readers[process.pid] = reader
        reader.start()
        self.event(name, f"PROCESS_STARTED pid={process.pid} logfile={path}")
        return process

    def q_message(self, line):
        with self.lock:
            self.replay_cursor = self.replay_time()
            if "CHRONOFLOW_BUNDLE_READY" in line:
                self.q_state = "bootstrap"
            elif "CHRONOFLOW_REPLAY_STARTED" in line:
                fields = dict(re.findall(r"(\w+)=([^\s]+)", line))
                self.replay_offset = int(fields["offset_ns"])
                self.replay_anchor = int(fields.get("anchor_monotonic_ns", time.monotonic_ns() + 100000000))
                self.market_after = time.time_ns()
                self.q_state = "running"
            elif "CHRONOFLOW_PAUSED" in line or "CHRONOFLOW_RECOVERY_WAIT" in line:
                self.q_state = "waiting"
            elif "CHRONOFLOW_COMPLETE" in line:
                self.q_state = "complete"
            elif "CHRONOFLOW_ERROR" in line:
                self.q_state = "error"
            self.write_replay_control()
            if "CHRONOFLOW_RECOVERY_POINT" in line:
                fields = dict(re.findall(r"(\w+)=([^\s]+)", line))
                asset = self.assets.get(fields.get("shard"))
                if asset is not None:
                    asset["recovery"] = {"input": fields.get("input", "0"),
                                         "source_time_ns": fields.get("source_time_ns", "0")}

    def replay_time(self):
        if self.q_state == "complete":
            return self.bundle.start + self.bundle.duration
        if self.q_state == "running" and self.replay_anchor is not None:
            elapsed = max(0, time.monotonic_ns() - self.replay_anchor)
            offset = min(self.bundle.duration, self.replay_offset + int(elapsed * self.speed))
            return self.bundle.start + offset
        return self.replay_cursor or self.bundle.start

    def write_replay_control(self):
        if not self.strategy:
            return
        path = self.strategy.directory / "replay.control"
        temporary = path.with_suffix(".tmp")
        enabled = (self.q_state == "running" and not self.closing.is_set()
                   and self.replay_time() < self.bundle.start + self.bundle.duration)
        temporary.write_text(f"MIDAS_REPLAY 1 {time.time_ns()} {int(enabled)} "
                             f"{int(self.q_state == 'complete')} {self.replay_time()} {self.market_after}\n")
        os.replace(temporary, path)

    def stop_process(self, name, crash=False):
        with self.lock:
            process = self.processes.get(name)
        if process and process.poll() is None:
            process.kill() if crash else process.terminate()
            try:
                process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                self.event(name, "Graceful stop timed out; sending SIGKILL", "warning")
                process.kill()
                process.wait(timeout=5)
        if process:
            reader = self.readers.get(process.pid)
            if reader:
                reader.join(timeout=2)

    def new_config(self):
        self.session = self.runtime / (time.strftime("run-%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6])
        config_dir = self.session / "config"
        config_dir.mkdir(parents=True)
        # Hold all sockets until the complete distinct port set has been allocated.
        reservations = []

        def port():
            connection = socket.socket()
            connection.bind(("127.0.0.1", 0))
            reservations.append(connection)
            return connection.getsockname()[1]

        try:
            gateway, router, query, multicast = port(), port(), port(), port()
            topology = {"router_admin_port": port(), "supervisor_port": port(), "shards": {}}
            for shard in ("1", "2"):
                topology["shards"][shard] = {"market": port()}
                for slot in ("A", "B"):
                    topology["shards"][shard][slot] = {
                        "order": port(), "control": port(), "market": port()
                    }
            lines = []
            replacements = {
                "gateway_listen": f"127.0.0.1,{gateway}",
                "router_listen": f"127.0.0.1,{router}",
                "engine_endpoint": f"127.0.0.1,{router}",
            }
            for line in (ROOT / "src/config/exchange.conf").read_text().splitlines():
                key = line.split("=", 1)[0].strip()
                if key in replacements:
                    line = key + "=" + replacements[key]
                elif key == "shard":
                    shard = line.split("=", 1)[1].split(",")[0].strip()
                    line = f"shard={shard},127.0.0.1,{topology['shards'][shard]['A']['order']}"
                lines.append(line)
            (config_dir / "exchange.conf").write_text("\n".join(lines) + "\n")
            atomic_json(config_dir / "cluster.json", topology)
            publisher = ["symbols=1:BTC,2:ETH"]
            for shard in ("1", "2"):
                publisher.append(f"shard=shard-{shard},tcp,127.0.0.1,"
                                 f"{topology['shards'][shard]['market']},/tmp/unused-demo-{shard}.mmap,{shard}")
            publisher += [f"multicast_group=239.10.10.1,{multicast}",
                          "multicast_interface=127.0.0.1", "multicast_ttl=1", "multicast_loopback=1",
                          "query_host=127.0.0.1", f"query_port={query}", "snapshot_every=10"]
            (config_dir / "publisher.conf").write_text("\n".join(publisher) + "\n")
            metadata = {"dataset": self.bundle.dataset.hex(), "bundle": str(self.bundle.path),
                        "query_port": query, "gateway_port": gateway, "router_port": router,
                        "multicast_port": multicast}
            atomic_json(self.session / "session.json", metadata)
            atomic_json(self.runtime / "last-session.json", {"path": str(self.session)})
        finally:
            for connection in reservations:
                connection.close()

    def prepare(self, fresh=False):
        pointer = self.runtime / "last-session.json"
        if not fresh and pointer.exists():
            self.session = Path(json.loads(pointer.read_text())["path"])
            metadata = json.loads((self.session / "session.json").read_text())
            if metadata["dataset"] != self.bundle.dataset.hex():
                raise ValueError("Last session uses another dataset; use --new-session to preserve it and start fresh")
        else:
            self.new_config()
        self.metadata = json.loads((self.session / "session.json").read_text())
        self.speed = self.metadata.get("speed", self.speed)
        self.publication_ms = 200
        # Older sessions keep their engine data and gain the same isolated timing file.
        speed_file = self.session / "replay.speed"
        for name in ("exchange.conf", "publisher.conf"):
            path = self.session / "config" / name
            lines = [line for line in path.read_text().splitlines()
                     if not line.startswith("replay_speed_file=")]
            lines.append(f"replay_speed_file={speed_file}")
            path.write_text("\n".join(lines) + "\n")
        self.strategy = StrategySession(self.session, ROOT)
        self.replay_anchor = None
        self.replay_offset = 0
        self.replay_cursor = self.bundle.start
        self.market_after = 0
        self.write_replay_control()
        config_dir = self.session / "config"
        args = SimpleNamespace(
            config=config_dir / "exchange.conf", market_config=config_dir / "publisher.conf",
            cluster_config=config_dir / "cluster.json", build_dir=self.args.build_dir,
            data_dir=self.session / "data", log_dir=self.session / "logs",
            checkpoint_ms=1000, pending_mib=64, sync_timeout=90,
            copy_mib_per_second=0, trace=False,
        )
        self.assets = {shard: {"symbol": symbol, "online": False, "book": None,
                               "input": 0, "source_ms": 0, "bootstrap": 0, "events": 0,
                               "commit": {}, "observer_lag": 0, "feed_error": None,
                               "market": MarketView().export(), "recovery": None}
                       for shard, symbol in (("1", "BTC"), ("2", "ETH"))}
        self.cluster = DemoCluster(args, self)
        self.cluster.start()
        self.spawn("gateway", [self.args.build_dir / "market_gateway", "gateway", "--config", args.config])
        self.spawn("publisher", [self.args.build_dir / "market_broadcast", "publish", "--config", args.market_config])
        self.wait_port(self.metadata["gateway_port"], "gateway")
        self.wait_port(self.metadata["query_port"], "publisher")
        self.observers_stop = threading.Event()
        self.observers = [threading.Thread(target=self.observe, args=(shard,), daemon=True,
                                            name=f"market-{shard}") for shard in ("1", "2")]
        for observer in self.observers:
            observer.start()
        self.event("demo", f"SESSION_READY path={self.session}", "success")

    def wait_port(self, port, name):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.closing.is_set():
                raise InterruptedError("Demo is stopping")
            process = self.processes[name]
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited during startup; inspect its log")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.05)
        raise TimeoutError(f"{name} startup timed out")

    def observe(self, shard):
        journal = JournalReader(self.bundle, int(shard))
        market = MarketView()
        last_problem = None
        while not self.observers_stop.is_set():
            started = time.monotonic()
            cluster = self.cluster
            active = dict(cluster.state["shards"][shard])
            ports = cluster.shards[shard][active["active"]]
            update = {"online": False}
            try:
                with Rpc(ports["control"], timeout=0.4) as rpc:
                    commit = worker_status(rpc.call("status"))
                update["online"] = True
                update["commit"] = commit
                market.add(journal.poll(active["root"], commit))
                bootstrap, events = self.bundle.progress(int(shard), journal.input)
                update.update(input=journal.input, source_ms=journal.source_time // 1_000_000,
                              bootstrap=bootstrap, events=events,
                              observer_lag=max(0, commit["seq"] - journal.sequence),
                              market=market.export(), feed_error=None)
                last_problem = None
            except (OSError, ConnectionError, ValueError, RuntimeError) as error:
                update["feed_error"] = str(error)
                if str(error) != last_problem:
                    self.event(f"observer-{shard}", str(error), "warning")
                    last_problem = str(error)
            try:
                update["book"] = snapshot(self.metadata["query_port"], int(shard))
            except (OSError, ConnectionError, ValueError):
                pass  # Keep the last snapshot, with its original age visibly increasing.
            with self.lock:
                self.assets[shard].update(update)
                if shard == "1":
                    self.write_replay_control()
                    # Collect reports without requiring an open browser tab.
                    process = self.processes.get("strategy")
                    if self.strategy:
                        self.strategy.snapshot(bool(process and process.poll() is None))
            self.observers_stop.wait(max(0.01, 0.2 / self.speed - (time.monotonic() - started)))

    def state(self):
        with self.lock:
            cluster = self.cluster
            cluster_status = cluster.status() if cluster else {"shards": {}, "metrics": []}
            assets = []
            for shard, value in self.assets.items():
                item = dict(value)
                item["engine"] = cluster_status["shards"].get(shard, {})
                item["shard"] = shard
                assets.append(item)
            processes = {name: {"pid": process.pid, "running": process.poll() is None,
                                "exit": process.poll()} for name, process in self.processes.items()}
            return {"now": int(time.time() * 1000), "instance": self.instance, "dataset": self.bundle.info(),
                    "session": str(self.session), "assets": assets, "processes": processes,
                    "q": {"state": self.q_state, "speed": self.speed, "report": self.report},
                    "publication_ms": self.publication_ms,
                    "strategy": self.strategy.snapshot(processes.get("strategy", {}).get("running", False))
                                if self.strategy else None,
                    "busy": self.job, "error": self.error, "logs": list(self.logs),
                    "ports": getattr(self, "metadata", {}), "restarts": cluster_status["metrics"],
                    "transition": cluster_status.get("transition"), "closing": self.closing.is_set()}

    def submit(self, action, shard=None, speed=None, strategy=None):
        if not isinstance(action, str) or action not in self.ACTIONS:
            raise ValueError("Unknown demo action")
        if action in {"shutdown", "crash", "recover", "restart"} and shard not in ("1", "2"):
            raise ValueError("Select BTC (1) or ETH (2)")
        if speed is not None and speed not in (0.5, 1, 2, 5):
            raise ValueError("Supported speeds: 0.5, 1, 2, 5")
        if action == "strategy_start" and strategy is not None:
            strategy = validate_strategy(strategy)
        if self.closing.is_set() or not self.operation.acquire(blocking=False):
            raise RuntimeError("Another operation is running")
        with self.lock:
            self.job = {"action": action, "shard": shard, "started": int(time.time() * 1000)}
            self.error = None

        def execute():
            try:
                self.event("operator", f"ACTION_BEGIN action={action} shard={shard or 'all'}")
                self.perform(action, shard, speed, strategy)
                self.event("operator", f"ACTION_COMPLETE action={action} shard={shard or 'all'}", "success")
            except Exception as error:
                with self.lock:
                    self.error = str(error)
                self.event("operator", f"ACTION_FAILED {action}: {error}", "error")
            finally:
                with self.lock:
                    self.job = None
                self.operation.release()

        threading.Thread(target=execute, daemon=True, name="demo-operator").start()

    def perform(self, action, shard, speed, strategy=None):
        if action == "start":
            process = self.processes.get("chronoflow")
            if process and process.poll() is None:
                raise RuntimeError("ChronoFlow is already running or waiting for recovery")
            if self.cluster.state.get("transition"):
                raise RuntimeError("An unfinished promotion needs inspection before replay")
            requested_speed = speed or self.speed
            self.speed = requested_speed
            self.metadata["speed"] = self.speed
            atomic_json(self.session / "session.json", self.metadata)
            self.report = str(self.session / "reports" / f"chronoflow-{time.time_ns()}")
            self.q_state = "starting"
            self.spawn("chronoflow", [self.args.build_dir / "market_chronoflow", "--bundle", self.bundle.path,
                                     "--config", self.session / "config/exchange.conf", "--output", self.report,
                                     "--speed", self.speed, "--recovery-seconds", 3600])
        elif action == "pause":
            with self.lock:
                self.replay_cursor = self.replay_time()
                if self.q_state != "complete":
                    self.q_state = "paused"
                self.write_replay_control()
            self.stop_process("chronoflow")
            if self.q_state != "complete":
                self.q_state = "paused"
            if self.processes.get("strategy") and self.processes["strategy"].poll() is None:
                self.event("strategy", "REPLAY_PAUSED: strategy stops new decisions and cancels quotes; resume replay to continue", "warning")
        elif action == "strategy_start":
            process = self.processes.get("strategy")
            if process and process.poll() is None:
                raise RuntimeError("StrategyRunner is already running")
            # Drain the previous run's log reader before replacing its report/state.
            self.stop_process("strategy")
            if self.cluster.state.get("transition"):
                raise RuntimeError("Finish or inspect the pending engine promotion first")
            finished = self.q_state == "complete" or sum(asset["events"] for asset in self.assets.values()) == self.bundle.info()["events"]
            if finished and not self.strategy.profile:
                raise RuntimeError("Replay has finished; create a new session to test a strategy during the historical flow")
            for name in ("gateway", "publisher"):
                if self.processes[name].poll() is not None:
                    raise RuntimeError(f"{name} is offline")
            environment = StrategySession.environment(self.session / "config/exchange.conf")
            with self.lock:
                config = self.strategy.configure(strategy)
                previous = self.strategy.snapshot(False)["performance"]["last_valid"]
                if previous and self.q_state != "running":
                    self.replay_cursor = max(self.replay_cursor, previous["source_ms"] * 1000000)
            with self.lock:
                report = self.strategy.new_run()
                if finished:
                    self.q_state = "complete"
                self.write_replay_control()
            self.spawn("strategy", [self.args.build_dir / "market_strategy", "--config", config,
                                    "--demo-session", self.session, "--output", report,
                                    "--performance-dir", self.strategy.directory / "performance",
                                    "--replay-control", self.strategy.directory / "replay.control"],
                       environment=environment)
            replay = self.processes.get("chronoflow")
            if not finished and (replay is None or replay.poll() is not None):
                self.perform("start", None, speed or self.speed)
        elif action == "strategy_stop":
            if not self.stop_strategy():
                raise RuntimeError("Strategy stopped but cancellation could not be confirmed; recover engines and resume the same account to reconcile")
        elif action == "new_session":
            self.stop_services()
            self.processes = {}
            self.q_state = "ready"
            self.report = None
            self.prepare(fresh=True)
        else:
            if self.cluster.state.get("transition"):
                raise RuntimeError("Unfinished promotion: inspect cluster-state.json before further changes")
            active = self.cluster.state["shards"][shard]
            name = f"shard-{shard}-{active['active']}"
            process = self.processes.get(name)
            running = process is not None and process.poll() is None
            if action in {"shutdown", "crash"}:
                if not running:
                    raise RuntimeError("Engine is already offline")
                self.event(name, "ENGINE_SHUTDOWN" if action == "shutdown" else "ENGINE_CRASH_SIGKILL", "warning")
                self.stop_process(name, crash=action == "crash")
                self.cluster.phases[shard] = "offline"
            elif action == "recover":
                if running:
                    raise RuntimeError("Engine is already running")
                self.cluster.phases[shard] = "recovering"
                status = self.cluster.launch_worker(shard, active["active"], active["root"], active["binary"])
                self.cluster.phases[shard] = "active"
                self.event(name, f"ENGINE_RECOVERED committed_batch={status['seq']}", "success")
            elif action == "restart":
                if not running:
                    raise RuntimeError("Recover the offline engine before a planned restart")
                self.cluster.restart(shard)

    def stop_strategy(self):
        process = self.processes.get("strategy")
        self.stop_process("strategy")
        if not process:
            return True
        with self.lock:
            status = self.strategy.snapshot(False)
        clean = process.returncode == 0 and status["summary"] and status["summary"].get("clean_stop")
        if not clean:
            self.event("strategy", "ACCOUNT_ATTENTION: shutdown did not confirm cancellation; keep this session and reconcile after recovery", "error")
        return bool(clean)

    def stop_services(self):
        # Gateway and shards must remain available for the strategy's final cancellations.
        self.stop_strategy()
        self.stop_process("chronoflow")
        self.observers_stop.set()
        for observer in self.observers:
            observer.join(timeout=3)
        self.stop_process("gateway")
        self.stop_process("publisher")
        if self.cluster:
            self.cluster.close()
            self.cluster = None
        for process in list(self.processes.values()):
            reader = self.readers.get(process.pid)
            if reader:
                reader.join(timeout=2)

    def close(self):
        self.closing.set()
        if self.cluster:
            self.cluster.stop.set()
        with self.operation:
            self.event("demo", "Stopping owned processes; keeping all session data and logs", "warning")
            self.stop_services()
        self.bundle.close()
