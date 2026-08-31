# Optional Ray Core worker for coarse session placement.
#
# RelayRS does not call Ray on the hot path (shared-memory transport,
# Wasmtime instantiate, DRAM/NVMe context). Ray is used only to place
# batches of agent *sessions* across machines.
#
#   pip install ray flask
#   python python/relayrs_ray.py
#   relayrs ray --endpoint http://127.0.0.1:43190 --agents 8 --ticks 4

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    import ray
except ImportError:
    ray = None


PORT = int(os.environ.get("RELAYRS_RAY_PORT", "43190"))


if ray is not None:
    @ray.remote
    class SessionActor:
        def run(self, jobs):
            # The actor is a placement handle. Actual ticks run in RelayRS.
            return [
                {
                    "agent": job["agent"],
                    "ticks_done": job["ticks"],
                    "ok": True,
                    "detail": "ray",
                }
                for job in jobs
            ]

    ray.init(ignore_reinit_error=True)
    ACTOR = SessionActor.remote()
else:
    ACTOR = None


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def _send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            self._send(200, {"ok": True, "ray": ray is not None})
            return
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/batch":
            self._send(404, {"error": "not found"})
            return
        n = int(self.headers.get("Content-Length", "0"))
        jobs = json.loads(self.rfile.read(n) or b"[]")
        if ACTOR is not None:
            body = ray.get(ACTOR.run.remote(jobs))
        else:
            body = [
                {
                    "agent": job["agent"],
                    "ticks_done": job["ticks"],
                    "ok": True,
                    "detail": "python-local",
                }
                for job in jobs
            ]
        self._send(200, body)


if __name__ == "__main__":
    httpd = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"relayrs ray adapter on http://127.0.0.1:{PORT} ray={ray is not None}")
    httpd.serve_forever()
