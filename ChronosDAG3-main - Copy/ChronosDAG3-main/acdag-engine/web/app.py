"""
web/app.py — Flask API server for the ChronosDAG web dashboard.

Run:
    python web/app.py
    open http://localhost:5001
"""
import json
import os
import queue
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from flask import Flask, Response, jsonify, request, send_from_directory

from engine import ContextEngine
from reconstruct import reconstruct_context
from scenarios.realworld_demo import (
    get_eval_events,
    get_incident_signal,
    get_train_events,
)

ContextEngine.reconstruct_context = reconstruct_context

# ── Globals ──────────────────────────────────────────────────────────────────
app    = Flask(__name__, static_folder="static", static_url_path="/static")
engine = ContextEngine()
_lock  = threading.Lock()

# SSE event queue — one shared broadcast queue (fan-out via polling)
_sse_queue: "queue.Queue[dict]" = queue.Queue(maxsize=500)

# Recent events ring buffer (for /api/events)
_recent: list = []
_MAX_RECENT = 200

# Stats
_stats = {
    "events_ingested": 0,
    "services":        0,
    "latency_ms":      0.0,
    "throughput":      0,
    "incidents":       0,
    "renames":         0,
    "status":          "idle",
}


def _push(event: dict):
    """Thread-safe: store event in recent buffer + SSE queue."""
    with _lock:
        _recent.append(event)
        if len(_recent) > _MAX_RECENT:
            _recent.pop(0)
        _stats["events_ingested"] += 1
        if event.get("kind") == "incident_signal":
            _stats["incidents"] += 1
        if event.get("kind") == "topology" and event.get("change") == "rename":
            _stats["renames"] += 1
    try:
        _sse_queue.put_nowait(event)
    except queue.Full:
        pass


def _ingest_and_push(events: list):
    """Ingest a batch and push each event to SSE/recent."""
    with _lock:
        engine.ingest(events)
        svc_count = len(engine.vertex_registry)
        _stats["services"] = svc_count
    for e in events:
        _push(e)


# ── Routes ────────────────────────────────────────────────────────────────────

@app.route("/")
def index():
    static_dir = os.path.join(os.path.dirname(__file__), "static")
    return send_from_directory(static_dir, "index.html")


@app.route("/api/stats")
def api_stats():
    with _lock:
        return jsonify(dict(_stats))


@app.route("/api/events")
def api_events():
    limit = int(request.args.get("limit", 50))
    with _lock:
        return jsonify(_recent[-limit:])


@app.route("/api/topology")
def api_topology():
    ts_str = request.args.get("ts")
    if ts_str:
        from datetime import datetime
        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    else:
        from datetime import datetime, timezone
        ts = datetime.now(timezone.utc)

    with _lock:
        dag = engine._slice_active_dag(ts)

    nodes = [
        {"id": alias, "logical_id": lid, "label": alias}
        for alias, lid in dag["vertices"].items()
    ]
    edges = [
        {"source": s, "target": t}
        for s, t in dag["edges"]
    ]
    # Also add alias edges from edge_registry
    alias_edges = []
    with _lock:
        for (src, dst) in engine.edge_registry:
            if src in dag["vertices"] and dst in dag["vertices"]:
                alias_edges.append({"source": src, "target": dst})

    return jsonify({"nodes": nodes, "edges": alias_edges})


@app.route("/api/ingest", methods=["POST"])
def api_ingest():
    data = request.get_json(force=True)
    events = data if isinstance(data, list) else [data]
    _ingest_and_push(events)
    return jsonify({"ok": True, "count": len(events)})


@app.route("/api/reconstruct", methods=["POST"])
def api_reconstruct():
    signal = request.get_json(force=True)
    t0 = time.perf_counter()
    with _lock:
        ctx = reconstruct_context(engine, signal)
    ms = (time.perf_counter() - t0) * 1000
    with _lock:
        _stats["latency_ms"] = round(ms, 3)
    return jsonify({**ctx, "_latency_ms": ms})


@app.route("/api/scenario/load_history", methods=["POST"])
def api_load_history():
    """Pre-load 7 days of training data (non-blocking, streamed via SSE)."""
    def _run():
        _stats["status"] = "loading"
        events = get_train_events()
        BATCH = 50
        for i in range(0, len(events), BATCH):
            batch = events[i:i+BATCH]
            _ingest_and_push(batch)
            time.sleep(0.05)   # pace so SSE is visible in UI
        _stats["status"] = "ready"
        _push({"kind": "__system__", "msg": "✅ 7-day history loaded", "ts": _now()})

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return jsonify({"ok": True, "events": len(get_train_events())})


@app.route("/api/scenario/run_incident", methods=["POST"])
def api_run_incident():
    """Stream eval events then reconstruct INC-714."""
    def _run():
        _stats["status"] = "incident"
        events = get_eval_events()
        for ev in events[:-1]:   # exclude remediation at first
            _ingest_and_push([ev])
            time.sleep(0.4)
        _push({"kind": "__system__", "msg": "⚡ INCIDENT SIGNAL — INC-714 FIRING", "ts": _now()})
        time.sleep(0.5)

        signal = get_incident_signal()
        t0 = time.perf_counter()
        with _lock:
            ctx = reconstruct_context(engine, signal)
        ms = (time.perf_counter() - t0) * 1000
        with _lock:
            _stats["latency_ms"] = round(ms, 3)
            _stats["incidents"] += 1

        _push({
            "kind":    "__context__",
            "ts":      _now(),
            "context": ctx,
            "signal":  signal,
            "latency_ms": ms,
        })
        _stats["status"] = "ready"

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return jsonify({"ok": True})


# ── Server-Sent Events ────────────────────────────────────────────────────────

@app.route("/api/stream")
def api_stream():
    def generate():
        # Send initial heartbeat
        yield "data: {\"kind\":\"__connected__\"}\n\n"
        while True:
            try:
                event = _sse_queue.get(timeout=25)
                yield f"data: {json.dumps(event)}\n\n"
            except queue.Empty:
                yield "data: {\"kind\":\"__heartbeat__\"}\n\n"

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5001))
    print(f"\n  ChronosDAG Web Dashboard -> http://localhost:{port}\n")
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
