"""Run a local browser dashboard for the in-process OIF reference runtime."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from oif import Dependency, Rejected, Runtime, new_envelope  # noqa: E402
from oif.tracing import trace_id  # noqa: E402

FLOW = "prior-auth-status@1"
SCHEMA_VERSION = "1.0.0"
SCHEMA_URI = "https://example.org/oif/prior-auth-status/1.0.0"
SCHEMA = {
    "type": "object",
    "required": ["requestId", "status"],
    "properties": {
        "requestId": {"type": "string"},
        "status": {"enum": ["submitted", "pended", "approved", "denied"]},
    },
}
WEB_ROOT = Path(__file__).with_name("web")
MAX_BODY_BYTES = 16_384

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

class Dashboard:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.runtime = Runtime()
        self.runtime.registry.register(FLOW, SCHEMA_VERSION, SCHEMA)
        self.token = self.runtime.add_producer("payer-system", FLOW)
        self.deliveries: list[dict] = []
        self.activity: list[dict] = []
        self.runtime.dispatcher.route(FLOW, Dependency("provider-system", self._receive))

    def _receive(self, envelope: dict) -> None:
        self.deliveries.append({
            "messageId": envelope["id"],
            "requestId": envelope["data"]["requestId"],
            "status": envelope["data"]["status"],
            "receivedAt": utc_now(),
        })

    def submit(self, request_id: str, status: str) -> tuple[int, dict]:
        with self.lock:
            envelope = new_envelope(
                source="urn:oif:payer-system",
                type="org.oif.healthcare.priorauth.status",
                flow=FLOW,
                schema_uri=SCHEMA_URI,
                schema_version=SCHEMA_VERSION,
                idempotency_key=f"{request_id}-{status}",
                partition_key=request_id,
                data={"requestId": request_id, "status": status},
            )
            signed = self.runtime.signer.sign("payer-system", envelope)
            before_deliveries = len(self.deliveries)
            before_duplicates = self.runtime.dispatcher.stats.skipped_duplicates
            try:
                self.runtime.gateway.submit(self.token, signed)
                self.runtime.dispatcher.run_until_idle(FLOW)
            except Rejected as error:
                item = {
                    "messageId": envelope["id"],
                    "requestId": request_id,
                    "status": status,
                    "result": "rejected",
                    "reasonCode": error.reason.value,
                    "traceId": trace_id(envelope["traceparent"]),
                    "time": utc_now(),
                }
                self.activity.append(item)
                return 422, {"event": item, "state": self.state()}

            if len(self.deliveries) > before_deliveries:
                result = "delivered"
            elif self.runtime.dispatcher.stats.skipped_duplicates > before_duplicates:
                result = "duplicate"
            else:
                result = "queued"
            item = {
                "messageId": envelope["id"],
                "requestId": request_id,
                "status": status,
                "result": result,
                "traceId": trace_id(envelope["traceparent"]),
                "time": utc_now(),
            }
            self.activity.append(item)
            return 200, {"event": item, "state": self.state()}

    def state(self) -> dict:
        with self.lock:
            recent_activity = list(reversed(self.activity[-12:]))
            traces = []
            for item in recent_activity[:8]:
                spans = self.runtime.spans.spans_for(item["traceId"])
                traces.append({
                    "traceId": item["traceId"],
                    "requestId": item["requestId"],
                    "status": item["status"],
                    "result": item["result"],
                    "spans": [
                        {"name": span.name, "component": span.component, "attributes": span.attributes}
                        for span in spans
                    ],
                })
            dead_letters = list(reversed(self.runtime.dlq.records(flow=FLOW)[-8:]))
            return {
                "flow": FLOW,
                "summary": {
                    "delivered": len(self.deliveries),
                    "rejected": sum(item["result"] == "rejected" for item in self.activity),
                    "auditEntries": len(self.runtime.audit),
                    "auditChainValid": self.runtime.audit.verify(),
                    "deadLetters": len(self.runtime.dlq),
                    "duplicateSkips": self.runtime.dispatcher.stats.skipped_duplicates,
                },
                "deliveries": list(reversed(self.deliveries[-12:])),
                "activity": recent_activity,
                "deadLetterRecords": [
                    {key: record[key] for key in ("messageId", "reasonCode", "failedAt", "component", "attempts")}
                    for record in dead_letters
                ],
                "traces": traces,
            }

class DashboardHandler(BaseHTTPRequestHandler):
    dashboard: Dashboard
    server_version = "OIFLocal/1.0"

    def _send(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self'; script-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=True).encode("utf-8")
        self._send(status, "application/json; charset=utf-8", body)

    def _read_json(self) -> dict:
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError as error:
            raise ValueError("Invalid Content-Length") from error
        if content_length < 1 or content_length > MAX_BODY_BYTES:
            raise ValueError("Request body must be between 1 and 16384 bytes")
        try:
            payload = json.loads(self.rfile.read(content_length))
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise ValueError("Request body must be valid JSON") from error
        if not isinstance(payload, dict):
            raise ValueError("Request body must be a JSON object")
        return payload

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path == "/api/state":
            self._send_json(200, self.dashboard.state())
            return
        assets = {
            "/": ("index.html", "text/html; charset=utf-8"),
            "/app.js": ("app.js", "text/javascript; charset=utf-8"),
            "/styles.css": ("styles.css", "text/css; charset=utf-8"),
        }
        asset = assets.get(path)
        if asset is None:
            self._send_json(404, {"error": "Not found"})
            return
        filename, content_type = asset
        self._send(200, content_type, (WEB_ROOT / filename).read_bytes())

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        if path == "/api/demo":
            demo_path = PROJECT_ROOT / "examples" / "prior_auth_demo.py"
            try:
                result = subprocess.run(
                    [sys.executable, str(demo_path)],
                    cwd=PROJECT_ROOT,
                    capture_output=True,
                    text=True,
                    timeout=20,
                    check=False,
                )
            except subprocess.TimeoutExpired as error:
                output = error.stdout or ""
                if isinstance(output, bytes):
                    output = output.decode("utf-8", errors="replace")
                self._send_json(504, {"error": "Demo timed out", "output": output})
                return
            self._send_json(200 if result.returncode == 0 else 500, {
                "returnCode": result.returncode,
                "output": result.stdout,
                "error": result.stderr,
            })
            return

        if path != "/api/events":
            self._send_json(404, {"error": "Not found"})
            return
        try:
            payload = self._read_json()
            request_id = payload.get("requestId")
            status = payload.get("status")
            if not isinstance(request_id, str) or not isinstance(status, str):
                raise ValueError("requestId and status must be strings")
            request_id = request_id.strip()
            status = status.strip()
            if not request_id or len(request_id) > 64 or not request_id.isascii() or not all(
                char.isalnum() or char in "._-" for char in request_id
            ):
                raise ValueError("requestId must be 1-64 ASCII letters, numbers, dots, underscores, or hyphens")
            if not status or len(status) > 32:
                raise ValueError("status must be between 1 and 32 characters")
        except ValueError as error:
            self._send_json(400, {"error": str(error)})
            return
        response_status, response = self.dashboard.submit(request_id, status)
        self._send_json(response_status, response)

    def log_message(self, format: str, *args: object) -> None:
        print(f"{self.address_string()} - {format % args}")

def main() -> None:
    port = int(os.environ.get("OIF_WEB_PORT", "8765"))
    DashboardHandler.dashboard = Dashboard()
    server = ThreadingHTTPServer(("127.0.0.1", port), DashboardHandler)
    print(f"OIF dashboard running at http://127.0.0.1:{port} (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping OIF dashboard")
    finally:
        server.server_close()

if __name__ == "__main__":
    main()