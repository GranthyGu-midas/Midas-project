#!/usr/bin/env python3
"""Loopback-only HTTP console for the real ChronoFlow exchange demo."""

import argparse
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
from pathlib import Path
import secrets
import signal
import sys
import threading
from urllib.parse import urlsplit

from runtime import Application, ROOT, atomic_json


STATIC = Path(__file__).resolve().parent / "static"


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(5)

    def log_message(self, *_):
        pass

    def trusted_host(self):
        port = self.server.server_port
        return self.headers.get("Host") in (f"127.0.0.1:{port}", f"localhost:{port}")

    def reply(self, status, payload, content_type="application/json; charset=utf-8"):
        data = json.dumps(payload, ensure_ascii=False).encode() if isinstance(payload, dict) else payload
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self'; "
                         "style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
                         "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        if not self.trusted_host():
            self.reply(403, {"error": "Use the local demo address"})
            return
        path = urlsplit(self.path).path
        if path in ("/api/state", "/api/bootstrap"):
            result = self.server.app.state()
            if path == "/api/bootstrap":
                result["token"] = self.server.token
            self.reply(200, result)
            return
        files = {"/": "index.html", "/index.html": "index.html", "/styles.css": "styles.css",
                 "/app.js": "app.js", "/charts.js": "charts.js", "/strategy.js": "strategy.js", "/pnl.js": "pnl.js",
                 "/favicon.svg": "favicon.svg"}
        if path not in files:
            self.reply(404, {"error": "Not found"})
            return
        target = STATIC / files[path]
        kind = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        self.reply(200, target.read_bytes(), kind + "; charset=utf-8")

    def do_POST(self):
        origin = self.headers.get("Origin")
        allowed = (None, f"http://127.0.0.1:{self.server.server_port}",
                   f"http://localhost:{self.server.server_port}")
        token = self.headers.get("X-Demo-Token", "")
        if not self.trusted_host() or origin not in allowed or not secrets.compare_digest(token, self.server.token):
            self.reply(403, {"error": "Local demo authorization failed"})
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096 or self.headers.get_content_type() != "application/json":
                raise ValueError("Expected a small JSON request")
            request = json.loads(self.rfile.read(size))
            if not isinstance(request, dict):
                raise ValueError("Expected a JSON object")
            path = urlsplit(self.path).path
            if path == "/api/shutdown":
                self.reply(202, {"ok": True, "message": "Stopping; session data is retained",
                                 "session": str(self.server.app.session)})
                self.server.stopping.set()
            elif path == "/api/action":
                self.server.app.submit(request.get("action"), request.get("shard"),
                                       request.get("speed"), request.get("strategy"))
                self.reply(202, {"ok": True})
            else:
                self.reply(404, {"error": "Unknown endpoint"})
        except (ValueError, TypeError) as error:
            self.reply(400, {"error": str(error)})
        except RuntimeError as error:
            self.reply(409, {"error": str(error)})


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--bundle", type=Path,
                        default=ROOT / "data/replay/hyperliquid_btc_eth_20261123T135500Z_5m_v1")
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build/bin")
    parser.add_argument("--runtime-dir", type=Path, default=Path(__file__).resolve().parent / "runtime")
    parser.add_argument("--new-session", action="store_true", help="Preserve old runs; create fresh engine data")
    parser.add_argument("--auto-replay", action="store_true")
    parser.add_argument("--speed", type=float, choices=(0.5, 1, 2, 5), default=1)
    args = parser.parse_args()
    if not 1024 <= args.port <= 65535:
        parser.error("--port must be in 1024..65535")
    args.build_dir = args.build_dir.resolve()
    args.bundle = args.bundle.resolve()
    args.runtime_dir = args.runtime_dir.resolve()
    return args


def main():
    args = arguments()
    args.runtime_dir.mkdir(parents=True, exist_ok=True)
    lock = (args.runtime_dir / "demo.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("This runtime already has a demo. Use its URL or run demo/stop.sh.", file=sys.stderr)
        return 1
    app = None
    server = None
    control = args.runtime_dir / "control.json"
    stopping = threading.Event()
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, lambda *_: stopping.set())
    try:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
        server.daemon_threads = True
        server.timeout = 0.2
        server.token = secrets.token_urlsafe(32)
        server.stopping = stopping
        app = Application(args)
        server.app = app
        app.prepare(fresh=args.new_session)
        atomic_json(control, {"url": f"http://127.0.0.1:{args.port}", "token": server.token,
                              "pid": os.getpid(), "session": str(app.session)})
        control.chmod(0o600)
        app.event("demo", f"OPEN http://127.0.0.1:{args.port} | Ctrl-C or bash demo/stop.sh to stop", "success")
        if args.auto_replay and not stopping.is_set():
            app.submit("start", speed=args.speed)
        while not stopping.is_set():
            server.handle_request()
        return 0
    except Exception as error:
        print(f"DEMO_ERROR: {error}", file=sys.stderr, flush=True)
        return 1
    finally:
        if app:
            app.close()
        if server:
            server.server_close()
        if control.exists():
            control.unlink()
        lock.close()


if __name__ == "__main__":
    sys.exit(main())
