"""Run a local browser dashboard or the Streamlit-hosted OIF dashboard."""
from __future__ import annotations

import html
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

class StreamlitDashboard:
    @staticmethod
    def is_active() -> bool:
        try:
            from streamlit.runtime.scriptrunner import get_script_run_ctx
        except ImportError:
            return False
        return get_script_run_ctx(suppress_warning=True) is not None

    @staticmethod
    def render() -> None:
        import streamlit as st

        st.set_page_config(page_title="OIF | Integration Control Room", layout="wide")
        if "oif_dashboard" not in st.session_state:
            st.session_state["oif_dashboard"] = Dashboard()
        dashboard = st.session_state["oif_dashboard"]
        st.markdown(f"<style>{StreamlitDashboard.css()}</style>", unsafe_allow_html=True)

        def submit_event(status: str | None = None) -> None:
            request_id = st.session_state.get("request_id", "").strip()
            status = status or st.session_state["event_status"]
            valid_id = request_id and len(request_id) <= 64 and request_id.isascii() and all(
                char.isalnum() or char in "._-" for char in request_id
            )
            if not valid_id:
                st.session_state["event_notice"] = (
                    "error", "Request ID must be 1-64 ASCII letters, numbers, dots, underscores, or hyphens."
                )
                return
            response_status, response = dashboard.submit(request_id, status)
            event = response["event"]
            if response_status == 422:
                notice = ("error", f"Rejected at the boundary: {event['reasonCode']}.")
            elif event["result"] == "duplicate":
                notice = ("warning", "Duplicate detected; the consumer side effect was skipped.")
            else:
                notice = ("success", "Event accepted and runtime state refreshed.")
            st.session_state["event_notice"] = notice

        def run_demo() -> None:
            demo_path = PROJECT_ROOT / "examples" / "prior_auth_demo.py"
            try:
                result = subprocess.run(
                    [sys.executable, str(demo_path)], cwd=PROJECT_ROOT, capture_output=True,
                    text=True, timeout=20, check=False,
                )
                st.session_state["demo_output"] = result.stdout or result.stderr or "Demo finished without output."
                st.session_state["demo_status"] = "COMPLETE" if result.returncode == 0 else "FAILED"
            except subprocess.TimeoutExpired as error:
                output = error.stdout or ""
                if isinstance(output, bytes):
                    output = output.decode("utf-8", errors="replace")
                st.session_state["demo_output"] = f"Demo timed out.\n{output}"
                st.session_state["demo_status"] = "FAILED"

        # Callbacks run before the script body, so the state below already reflects the click.
        state = dashboard.state()
        summary = state["summary"]
        traces = state["traces"]
        esc = html.escape

        def table(headers: tuple[str, ...], rows: list[list[str]], empty: str) -> str:
            head = "".join(f"<th>{header}</th>" for header in headers)
            body = "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
            if not body:
                body = f'<tr><td class="empty-cell" colspan="{len(headers)}">{empty}</td></tr>'
            return f'<div class="table-wrap"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'

        def clock(value: str) -> str:
            return esc(value[11:19]) if value else "-"

        st.markdown(
            '<header class="topbar"><a class="brand"><span class="brand-mark">O</span>'
            '<span><strong>OIF</strong><small>OPEN INTEGRATION FRAMEWORK</small></span></a>'
            '<nav class="main-nav"><a class="nav-link is-active">Overview</a><a class="nav-link">Live console</a>'
            '<a class="nav-link">Demo run</a></nav>'
            '<div class="runtime-status"><span class="status-pulse"></span> LOCAL RUNTIME</div></header>'
            '<section class="page-heading"><div><p class="eyebrow">REFERENCE RUNTIME <span>/</span> PRIOR AUTHORIZATION</p>'
            '<h1>Integration control room</h1>'
            '<p class="lede">A live view of validation, delivery, recovery signals, and audit integrity.</p></div>'
            f'<div class="flow-tag"><span class="flow-tag-dot"></span><span>{esc(FLOW)}</span></div></section>'
            '<section class="flow-section"><div class="section-heading"><div><p class="eyebrow">MESSAGE PATH</p>'
            '<h2>One event, visible at every hop</h2></div><span class="section-note">In-memory &middot; synthetic data</span></div>'
            '<div class="flow-map">'
            '<div class="flow-node source-node"><span class="node-index">01</span><strong>Payer system</strong><small>signed producer</small></div>'
            '<span class="flow-arrow"></span>'
            '<div class="flow-node"><span class="node-index">02</span><strong>Gateway</strong><small>auth &middot; schema &middot; integrity</small></div>'
            '<span class="flow-arrow"></span>'
            '<div class="flow-node broker-node"><span class="node-index">03</span><strong>Event broker</strong><small>ordered delivery</small></div>'
            '<span class="flow-arrow"></span>'
            '<div class="flow-node target-node"><span class="node-index">04</span><strong>Provider system</strong><small>idempotent consumer</small></div>'
            '</div></section>'
            '<section class="metric-grid">'
            f'<article class="metric metric-green"><span class="metric-label">DELIVERED</span><strong>{summary["delivered"]}</strong><span>consumer acknowledgements</span></article>'
            f'<article class="metric metric-coral"><span class="metric-label">REJECTED</span><strong>{summary["rejected"]}</strong><span>stopped at the boundary</span></article>'
            f'<article class="metric metric-ink"><span class="metric-label">AUDIT ENTRIES</span><strong>{summary["auditEntries"]}</strong><span>tamper-evident chain</span></article>'
            f'<article class="metric metric-amber"><span class="metric-label">DUPLICATES SKIPPED</span><strong>{summary["duplicateSkips"]}</strong><span>idempotency protection</span></article>'
            '</section>',
            unsafe_allow_html=True,
        )

        with st.container(key="workspace"):
            main_column, trace_column = st.columns([3, 1], gap="small")
            with main_column:
                valid = summary["auditChainValid"]
                st.markdown(
                    '<div class="section-heading console-heading"><div><p class="eyebrow">LIVE CONSOLE</p>'
                    '<h2>Send a status update</h2></div>'
                    f'<span class="chain-badge {"is-valid" if valid else "is-invalid"}"><span class="badge-dot"></span> '
                    f'{"Audit chain intact" if valid else "Audit chain invalid"}</span></div>',
                    unsafe_allow_html=True,
                )
                request_column, status_column, submit_column = st.columns([2, 1.4, 1])
                with request_column:
                    st.text_input("Request ID", value="PA-1001", max_chars=64, key="request_id")
                with status_column:
                    st.selectbox("Status", ["submitted", "pended", "approved", "denied"], key="event_status")
                with submit_column:
                    st.markdown('<div style="height:1.7rem"></div>', unsafe_allow_html=True)
                    st.button("Send event \u2197", type="primary", key="send", on_click=submit_event, use_container_width=True)
                resend_column, invalid_column, hint_column = st.columns([1, 1, 2.4])
                with resend_column:
                    st.button("Resend same event", key="resend", on_click=submit_event, use_container_width=True)
                with invalid_column:
                    st.button("Try invalid status", key="invalid", on_click=submit_event, args=("lost",), use_container_width=True)
                with hint_column:
                    kind, message = st.session_state.get("event_notice", ("info", "Submissions pass through the real OIF gateway."))
                    st.markdown(f'<span class="quick-hint is-{kind}">{esc(message)}</span>', unsafe_allow_html=True)
                separator = " \u00b7 "
                activity_rows = [
                    [
                        clock(item["time"]), esc(item["requestId"]), esc(item["status"]),
                        f'<span class="result-pill {esc(item["result"])}">'
                        f'{esc(item["result"] + (separator + item["reasonCode"] if item.get("reasonCode") else ""))}</span>',
                        f'<span class="trace-link">{esc(item["traceId"][:8])}&hellip;</span>',
                    ]
                    for item in state["activity"]
                ]
                count = len(state["activity"])
                st.markdown(
                    f'<div class="table-heading"><h3>Recent activity</h3><span>{count} recent event{"" if count == 1 else "s"}</span></div>'
                    + table(("TIME", "REQUEST", "STATUS", "RESULT", "TRACE"), activity_rows, "No events yet. Send one to start the trace."),
                    unsafe_allow_html=True,
                )
            with trace_column:
                st.markdown(
                    '<div class="panel-heading"><div><p class="eyebrow">OBSERVABILITY</p><h3>Trace spans</h3></div>'
                    f'<span class="trace-count">{sum(len(trace["spans"]) for trace in traces)}</span></div>',
                    unsafe_allow_html=True,
                )
                selected = traces[0] if traces else None
                if traces:
                    labels = {
                        trace["traceId"]: f"{trace['requestId']} / {trace['status']} / {trace['result']}"
                        for trace in traces
                    }
                    selected_id = st.selectbox(
                        "Trace", list(labels), label_visibility="collapsed", format_func=labels.__getitem__,
                    )
                    selected = next(trace for trace in traces if trace["traceId"] == selected_id)
                spans = "".join(
                    f'<li class="span-item"><strong>{esc(span["name"])}</strong><small>{esc(span["component"])}</small></li>'
                    for span in (selected["spans"] if selected else [])
                ) or '<li class="span-empty">Waiting for the first event</li>'
                caption = (
                    f'{esc(selected["requestId"])} &middot; {esc(selected["status"])} &middot; {esc(selected["result"])}'
                    if selected else "Choose an event to see its path through the runtime."
                )
                st.markdown(
                    f'<p class="panel-copy">{caption}</p><ol class="span-list">{spans}</ol>'
                    f'<div class="trace-id-row"><span>TRACE ID</span><code>{esc(selected["traceId"]) if selected else "-"}</code></div>',
                    unsafe_allow_html=True,
                )

        delivery_rows = [
            [esc(item["requestId"]), esc(item["status"]), clock(item["receivedAt"])] for item in state["deliveries"]
        ]
        dlq_rows = [
            [esc(item["reasonCode"]), esc(item["component"]), clock(item["failedAt"])]
            for item in state["deadLetterRecords"]
        ]
        st.markdown(
            '<section class="lower-grid"><section class="data-panel"><div class="section-heading compact-heading">'
            '<div><p class="eyebrow">CONSUMER</p><h2>Delivered messages</h2></div>'
            '<span class="live-label"><i></i> LIVE</span></div>'
            + table(("REQUEST", "STATUS", "RECEIVED"), delivery_rows, "No messages delivered.")
            + '</section><section class="data-panel dlq-panel"><div class="section-heading compact-heading">'
            '<div><p class="eyebrow">BOUNDARY &amp; DELIVERY FAILURES</p><h2>Dead-letter queue</h2></div>'
            f'<span class="dlq-count">{summary["deadLetters"]}</span></div>'
            + table(("REASON", "COMPONENT", "TIME"), dlq_rows, "No dead letters.")
            + '</section></section>',
            unsafe_allow_html=True,
        )

        with st.container(key="demo"):
            intro_column, output_column = st.columns([1, 1.7], gap="large")
            with intro_column:
                st.markdown(
                    '<div class="demo-intro"><p class="eyebrow">END-TO-END WALKTHROUGH</p><h2>Run the reference demo</h2>'
                    '<p>Runs the same synthetic prior-authorization scenarios from the project example in a fresh process.</p></div>',
                    unsafe_allow_html=True,
                )
                st.button("Run full demo \u2197", key="run_demo", on_click=run_demo)
            with output_column:
                demo_status = st.session_state.get("demo_status", "READY")
                st.markdown(
                    '<div class="demo-output-wrap"><div class="output-topline"><span>TERMINAL OUTPUT</span>'
                    f'<span class="{"is-error" if demo_status == "FAILED" else ""}">{demo_status}</span></div>'
                    f'<pre>{esc(st.session_state.get("demo_output", "The demo has not been run yet."))}</pre></div>',
                    unsafe_allow_html=True,
                )
        st.markdown(
            '<footer class="page-footer"><span>OIF REFERENCE CORE &middot; 0.1.0a1</span>'
            '<span>Synthetic records &middot; in-memory runtime</span></footer>',
            unsafe_allow_html=True,
        )

    @staticmethod
    def css() -> str:
        # Reuse the local dashboard stylesheet, minus rules that would restyle Streamlit's own widgets.
        source = (WEB_ROOT / "styles.css").read_text(encoding="utf-8")
        root_block = source[: source.index("}") + 1]
        rules = [
            line for line in source[source.index(".topbar {"):].splitlines()
            if not line.strip().startswith(("main {", "input", "h1, h2, h3, p"))
        ]
        return root_block + "\n".join(rules) + """
.stApp { background-color: var(--paper); background-image: radial-gradient(#d9e0d8 0.55px, transparent 0.55px); background-size: 15px 15px; overflow-x: hidden; }
header[data-testid="stHeader"], footer, #MainMenu, [data-testid="stToolbar"], [data-testid="stDecoration"] { display: none !important; }
.block-container { max-width: 1260px; padding: 0 28px 1rem; }
.block-container .topbar { margin: 0 calc(50% - 50vw); padding: 0 max(28px, calc(50vw - 630px)); }
.block-container .page-heading { margin-bottom: 0; }
[data-testid="stMarkdownContainer"] p { margin: 0; }
[data-testid="stMarkdownContainer"] .eyebrow { margin-bottom: 9px; }
[data-testid="stMarkdownContainer"] .lede { margin: 0; }
[data-testid="stVerticalBlock"] { gap: .6rem; }
.st-key-workspace { border: 1px solid var(--line); border-radius: var(--radius); background: var(--surface); padding: 22px 24px; margin-top: 4px; }
.st-key-workspace [data-testid="stColumn"]:last-child { border-left: 1px solid var(--line); background: #f8faf7; padding: 4px 14px; margin: -22px -24px -22px 0; padding-top: 22px; }
.st-key-workspace .table-heading { margin-top: 12px; }
.st-key-workspace .trace-panel-spacer { height: 0; }
.st-key-workspace .stSelectbox label, .st-key-workspace .stTextInput label { font-size: 10px; font-weight: 700; color: #58665e; }
.st-key-workspace [data-baseweb="select"] > div, .st-key-workspace [data-baseweb="input"] { border-radius: 3px; border-color: #d6dfd6; background: #fff; font-size: 12px; }
.stButton button { min-height: 2.35rem; border-radius: 3px; font-weight: 700; }
.stButton button p { color: inherit; font-size: 11px; font-weight: 750; }
.stButton button[kind="primary"] { border-color: var(--green); background: var(--green); color: #fff; }
.stButton button[kind="primary"]:hover { border-color: var(--green-dark); background: var(--green-dark); }
.stButton button[kind="secondary"] { border: 1px solid #d9e2d9; background: #f8faf7; color: #43534a; }
.st-key-resend button, .st-key-invalid button { min-height: 1.95rem; }
.st-key-resend button p, .st-key-invalid button p { font-size: 10px; }
.st-key-invalid button { border-color: #e7c4be; background: #fff; color: #a34539; }
.quick-hint { display: block; margin: .55rem 0 0 .4rem; font-size: 10px; color: #839087; }
.quick-hint.is-error { color: #a43e33; }
.quick-hint.is-warning { color: #88530e; }
.quick-hint.is-success { color: var(--green-dark); }
.lower-grid { margin-top: 0; }
.st-key-demo { margin-top: 14px; padding: 23px 24px; border-radius: var(--radius); background: #203c31; color: #f4f7f1; }
.st-key-demo .demo-intro h2 { margin-bottom: 8px; color: #f4f7f1; }
.st-key-demo .stButton button { border: 1px solid #8fb89a; background: transparent; color: #f4f7f1; }
.st-key-demo .stButton button:hover { background: #ffffff12; }
.st-key-demo .demo-intro > p:not(.eyebrow) { margin-bottom: 15px; }
.table-wrap table { margin: 0; }
.table-wrap th, .table-wrap td { background: transparent; }
"""

def main() -> None:
    if StreamlitDashboard.is_active():
        StreamlitDashboard.render()
        return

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