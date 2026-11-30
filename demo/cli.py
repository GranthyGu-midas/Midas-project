#!/usr/bin/env python3
"""Stop only the demo that owns a runtime directory; never kill by process name."""

import argparse
import json
from pathlib import Path
import sys
import time
from urllib.error import URLError
from urllib.request import Request, urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("stop", "status"))
    parser.add_argument("--runtime-dir", type=Path, default=Path(__file__).resolve().parent / "runtime")
    args = parser.parse_args()
    path = args.runtime_dir / "control.json"
    if not path.exists():
        print("No running demo is registered in this runtime directory.")
        return 0
    control = json.loads(path.read_text())
    try:
        if args.command == "status":
            with urlopen(control["url"] + "/api/state", timeout=3) as response:
                state = json.load(response)
            print(json.dumps({key: state[key] for key in ("session", "q", "strategy", "busy", "error", "processes")}, indent=2))
            return 0
        request = Request(control["url"] + "/api/shutdown", data=b"{}", method="POST",
                          headers={"Content-Type": "application/json", "X-Demo-Token": control["token"]})
        with urlopen(request, timeout=5) as response:
            result = json.load(response)
        print("Stopping StrategyRunner, ChronoFlow and owned exchange processes; keeping data and logs…", flush=True)
        deadline = time.monotonic() + 120
        while path.exists() and time.monotonic() < deadline:
            if json.loads(path.read_text()).get("token") != control["token"]:
                break
            time.sleep(0.2)
        if path.exists() and json.loads(path.read_text()).get("token") == control["token"]:
            print("Shutdown is still in progress. Check the foreground terminal.", file=sys.stderr)
            return 1
        print(f"Stopped. Session retained: {result.get('session', control['session'])}")
        return 0
    except (URLError, OSError, ValueError) as error:
        print(f"Cannot reach demo: {error}. No unrelated process was terminated.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
