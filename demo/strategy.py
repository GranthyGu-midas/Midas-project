"""StrategyRunner launch profiles and its own account reports, without trading logic."""

from copy import deepcopy
from decimal import Decimal
import json
import os
import re
import time

from performance import PerformanceReader


TIMERS = ("decision_ms", "twap_interval_ms", "cooldown_ms", "max_hold_ms", "stale_ms",
          "request_timeout_ms", "reconnect_ms", "shutdown_timeout_ms")
NUMBERS = ("initial_cash", "fee_bps", "imbalance_entry", "imbalance_exit")
PRODUCT_FIELDS = ("order_quantity", "initial_position", "max_position", "twap_target")
MAX_FIXED = Decimal(2**63 - 1) / 100_000_000


def atomic_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    os.replace(temporary, path)


def defaults(root):
    result = {"products": {}}
    for line in (root / "src/config/strategy.conf").read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        key, value = line.split("=", 1)
        if key == "strategy" or key in TIMERS + NUMBERS:
            result[key] = value
        elif key == "product":
            _, symbol, *values = value.split(",")
            result["products"][symbol] = dict(zip(PRODUCT_FIELDS, values))
    return validate(result)


def numeric(value, name, minimum=Decimal(0), maximum=MAX_FIXED):
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise ValueError(f"{name}: expected a decimal number")
    text = str(value)
    if not re.fullmatch(r"-?[0-9]{1,11}(?:\.[0-9]{1,8})?", text):
        raise ValueError(f"{name}: use a decimal with at most eight fractional digits")
    number = Decimal(text)
    if not minimum <= number <= maximum:
        raise ValueError(f"{name}: must be between {minimum} and {maximum}")
    return "0" if number.is_zero() else format(number, "f")


def validate(profile):
    if not isinstance(profile, dict) or set(profile) != set(TIMERS + NUMBERS + ("strategy", "products")):
        raise ValueError("Expected a complete strategy profile with supported fields")
    result = deepcopy(profile)
    if result["strategy"] not in ("twap", "maker", "imbalance"):
        raise ValueError("Select twap, maker or imbalance")
    for field in TIMERS:
        value = result[field]
        if isinstance(value, bool) or not re.fullmatch(r"[0-9]{1,7}", str(value)) or not 1 <= int(value) <= 3600000:
            raise ValueError(f"{field}: expected milliseconds in 1..3600000")
        result[field] = str(int(value))
    result["initial_cash"] = numeric(result["initial_cash"], "initial_cash")
    result["fee_bps"] = numeric(result["fee_bps"], "fee_bps", maximum=Decimal(1000))
    result["imbalance_entry"] = numeric(result["imbalance_entry"], "imbalance_entry",
                                        Decimal("0.00000001"), Decimal("0.99999999"))
    result["imbalance_exit"] = numeric(result["imbalance_exit"], "imbalance_exit", Decimal(-1),
                                       Decimal(result["imbalance_entry"]))
    products = result["products"]
    if not isinstance(products, dict) or set(products) != {"BTC", "ETH"}:
        raise ValueError("Configure exactly BTC and ETH")
    for symbol, product in products.items():
        if not isinstance(product, dict) or set(product) != set(PRODUCT_FIELDS):
            raise ValueError(f"{symbol}: expected quantity, initial/max position and TWAP target")
        for field in PRODUCT_FIELDS:
            minimum = Decimal(0) if field == "initial_position" else Decimal("0.00000001")
            product[field] = numeric(product[field], f"{symbol}.{field}", minimum)
        values = {key: Decimal(value) for key, value in product.items()}
        if max(values["initial_position"], values["order_quantity"]) > values["max_position"]:
            raise ValueError(f"{symbol}: initial position and order quantity must not exceed max position")
        if values["initial_position"] + values["twap_target"] > MAX_FIXED:
            raise ValueError(f"{symbol}: target plus initial position exceeds the quantity range")
    return result


class StrategySession:
    """One immutable account baseline per isolated demo session. Caller holds app.lock."""

    def __init__(self, session, root):
        self.directory = session / "strategy"
        self.directory.mkdir(exist_ok=True)
        self.defaults = defaults(root)
        self.profile = None
        self.report = None
        self.summary = None
        self.summary_stamp = None
        self.report_error = None
        self.markets = {}
        self.last_event = None
        self.reconcile_after = 0
        self.performance = PerformanceReader(self.directory / "performance/equity.csv")
        path = self.directory / "profile.json"
        if path.exists():
            self.profile = validate(json.loads(path.read_text()))
        pointer = self.directory / "latest.json"
        if pointer.exists():
            name = json.loads(pointer.read_text())["run"]
            if not re.fullmatch(r"run-\d+", name):
                raise ValueError("Invalid strategy report pointer")
            self.report = self.directory / name

    def configure(self, profile):
        candidate = validate(profile) if profile is not None else self.profile or self.defaults
        if self.profile is not None and candidate != self.profile:
            raise ValueError("This session's strategy and initial account are fixed; create a new session to change them")
        lines = [f"strategy={candidate['strategy']}", "user=alice", "password_env=MIDAS_STRATEGY_PASSWORD"]
        lines += [f"{key}={candidate[key]}" for key in NUMBERS + TIMERS]
        for index, symbol in enumerate(("BTC", "ETH"), 1):
            values = ",".join(candidate["products"][symbol][key] for key in PRODUCT_FIELDS)
            lines.append(f"product={index},{symbol},{values}")
        config = self.directory / "strategy.conf"
        config.write_text("\n".join(lines) + "\n")
        atomic_json(self.directory / "profile.json", candidate)
        self.profile = deepcopy(candidate)
        return config

    def new_run(self):
        self.report = self.directory / f"run-{time.time_ns()}"
        self.report.mkdir()
        atomic_json(self.directory / "latest.json", {"run": self.report.name})
        self.summary = None
        self.summary_stamp = None
        self.report_error = None
        self.markets = {}
        self.last_event = None
        self.reconcile_after = int(time.time() * 1000)
        return self.report

    @staticmethod
    def environment(exchange):
        for line in exchange.read_text().splitlines():
            if line.startswith("user=alice,"):
                result = dict(os.environ)
                result["MIDAS_STRATEGY_PASSWORD"] = line.split(",", 1)[1].strip()
                result["NO_COLOR"] = "1"
                return result
        raise ValueError("Demo strategy account alice is missing from the session exchange config")

    def message(self, line):
        event, _, detail = line.strip().partition(" ")
        if event in {"MARKET_READY", "PAUSED"}:
            symbol = re.search(r"\bsymbol=(BTC|ETH)\b", detail)
            if symbol:
                self.markets[symbol.group(1)] = event == "MARKET_READY"
        elif event in {"DISCONNECTED", "ERROR", "STRATEGY_ERROR", "UNCLEAN_STOP"}:
            self.markets = {"BTC": False, "ETH": False}
            self.reconcile_after = int(time.time() * 1000) + 1
        if event in {"SEND", "FILL", "REJECTED", "DISCONNECTED", "ERROR", "STRATEGY_ERROR", "UNCLEAN_STOP", "STOPPED"}:
            self.last_event = {"event": event, "detail": detail.split("; {")[0][:400],
                               "time": int(time.time() * 1000)}

    def snapshot(self, running):
        if self.report:
            path = self.report / "summary.json"
            try:
                stamp = path.stat().st_mtime_ns
                if stamp != self.summary_stamp:
                    summary = json.loads(path.read_text())
                    if not isinstance(summary, dict) or "timestamp_ms" not in summary or "orders" not in summary:
                        raise ValueError("Rebuild market_strategy to publish the demo account report")
                    self.summary = summary
                    self.summary_stamp = stamp
                    self.report_error = None
            except FileNotFoundError:
                pass
            except (OSError, ValueError) as error:
                self.report_error = str(error)
        summary = self.summary
        age = int(time.time() * 1000) - summary["timestamp_ms"] if summary else None
        fresh = running and summary is not None and 0 <= age <= 3000 and not self.report_error
        # The native atomic report is authoritative. Concurrent stdout writers may
        # interleave READY with feed diagnostics, so its text is not a readiness gate.
        reconciled = (fresh and summary.get("reconciled", False)
                      and summary["timestamp_ms"] >= self.reconcile_after)
        if running:
            status = "running" if reconciled else "reconciling"
        elif not self.report:
            status = "ready"
        else:
            status = "stopped" if summary and summary.get("clean_stop") else "attention"
        self.performance.poll()
        return {"configured": self.profile is not None, "profile": self.profile or self.defaults,
                "user": "alice", "running": running, "status": status, "fresh": fresh,
                "summary": summary, "report": str(self.report) if self.report else None,
                "markets": self.markets if reconciled else {}, "last_event": self.last_event,
                "error": self.report_error, "performance": self.performance.snapshot()}
