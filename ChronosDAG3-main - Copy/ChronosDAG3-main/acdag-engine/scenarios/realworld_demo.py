"""
scenarios/realworld_demo.py
Full 7-day L2 dataset: 12 services, 30 deploys, 8 topology mutations,
24 train incidents, 5 recurring incident families.

Returns get_demo_events() → list[dict] ordered by ts.
"""
from datetime import datetime, timedelta, timezone

BASE = datetime(2026, 5, 8, 9, 0, 0, tzinfo=timezone.utc)  # Day-0 09:00 UTC


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _t(days=0, hours=0, minutes=0, seconds=0) -> str:
    return _iso(BASE + timedelta(days=days, hours=hours, minutes=minutes, seconds=seconds))


# ─── Service registry ────────────────────────────────────────────────────────
# 12 services across 3 tiers
SERVICES = [
    "api-gateway", "auth-svc", "user-svc",       # tier 0 — ingress
    "payments-svc", "order-svc", "inventory-svc", # tier 1 — business
    "checkout-api", "cart-svc", "search-svc",     # tier 1 — customer
    "notification-svc", "analytics-svc",           # tier 2 — async
    "postgres-primary",                            # tier 3 — data
]

# ─── Historical training events (days 0-6) ──────────────────────────────────

TRAIN_EVENTS = [
    # ── Day 0: Topology edges established ───────────────────────────────────
    {"ts": _t(0, 0,  0), "kind": "topology", "change": "edge", "src": "api-gateway",  "dst": "auth-svc"},
    {"ts": _t(0, 0,  1), "kind": "topology", "change": "edge", "src": "api-gateway",  "dst": "checkout-api"},
    {"ts": _t(0, 0,  2), "kind": "topology", "change": "edge", "src": "checkout-api", "dst": "payments-svc"},
    {"ts": _t(0, 0,  3), "kind": "topology", "change": "edge", "src": "checkout-api", "dst": "cart-svc"},
    {"ts": _t(0, 0,  4), "kind": "topology", "change": "edge", "src": "payments-svc", "dst": "postgres-primary"},
    {"ts": _t(0, 0,  5), "kind": "topology", "change": "edge", "src": "order-svc",    "dst": "inventory-svc"},
    {"ts": _t(0, 0,  6), "kind": "topology", "change": "edge", "src": "order-svc",    "dst": "postgres-primary"},
    {"ts": _t(0, 0,  7), "kind": "topology", "change": "edge", "src": "notification-svc", "dst": "user-svc"},

    # ── INCIDENT FAMILY 1: DB Connection Pool Exhaustion ────────────────────
    # Train instance A — payments-svc, Day 0
    {"ts": _t(0, 8,  0), "kind": "deploy",   "service": "payments-svc", "version": "v1.9.0", "actor": "ci"},
    {"ts": _t(0, 8,  3), "kind": "metric",   "service": "payments-svc", "name": "db_conn_pool_used", "value": 95},
    {"ts": _t(0, 8,  5), "kind": "metric",   "service": "payments-svc", "name": "latency_p99_ms", "value": 3800},
    {"ts": _t(0, 8,  6), "kind": "log",      "service": "checkout-api", "level": "error", "msg": "timeout calling payments-svc", "trace_id": "t001"},
    {"ts": _t(0, 8,  7), "kind": "trace",    "trace_id": "t001", "spans": [{"svc": "checkout-api", "dur_ms": 3920}, {"svc": "payments-svc", "dur_ms": 3850}]},
    {"ts": _t(0, 8,  8), "kind": "incident_signal", "id": "INC-001", "incident_id": "INC-001", "service": "payments-svc", "trigger": "alert:payments-svc/db_conn_pool_used>90"},
    {"ts": _t(0, 8, 30), "kind": "remediation", "incident_id": "INC-001", "action": "rollback", "target": "payments-svc", "version": "v1.8.5", "outcome": "resolved"},

    # Train instance B — order-svc DB pool, Day 1
    {"ts": _t(1, 10, 0), "kind": "deploy",   "service": "order-svc", "version": "v3.2.0", "actor": "ci"},
    {"ts": _t(1, 10, 4), "kind": "metric",   "service": "order-svc", "name": "db_conn_pool_used", "value": 98},
    {"ts": _t(1, 10, 5), "kind": "metric",   "service": "order-svc", "name": "latency_p99_ms", "value": 5100},
    {"ts": _t(1, 10, 6), "kind": "log",      "service": "order-svc", "level": "error", "msg": "DB connection pool exhaustion", "trace_id": "t002"},
    {"ts": _t(1, 10, 7), "kind": "incident_signal", "id": "INC-002", "incident_id": "INC-002", "service": "order-svc", "trigger": "alert:order-svc/db_conn_pool_used>90"},
    {"ts": _t(1, 10,25), "kind": "remediation", "incident_id": "INC-002", "action": "rollback", "target": "order-svc", "version": "v3.1.8", "outcome": "resolved"},

    # ── INCIDENT FAMILY 2: Auth latency spike ────────────────────────────────
    {"ts": _t(1, 14, 0), "kind": "deploy",   "service": "auth-svc", "version": "v2.0.0", "actor": "ci"},
    {"ts": _t(1, 14, 2), "kind": "metric",   "service": "auth-svc", "name": "latency_p99_ms", "value": 2200},
    {"ts": _t(1, 14, 3), "kind": "log",      "service": "api-gateway", "level": "error", "msg": "auth-svc timeout", "trace_id": "t003"},
    {"ts": _t(1, 14, 4), "kind": "incident_signal", "id": "INC-003", "incident_id": "INC-003", "service": "auth-svc", "trigger": "alert:api-gateway/error-rate>5%"},
    {"ts": _t(1, 14,20), "kind": "remediation", "incident_id": "INC-003", "action": "rollback", "target": "auth-svc", "version": "v1.9.5", "outcome": "resolved"},

    # ── INCIDENT FAMILY 3: Search OOM ───────────────────────────────────────
    {"ts": _t(2, 9,  0), "kind": "deploy",   "service": "search-svc", "version": "v4.1.0", "actor": "ci"},
    {"ts": _t(2, 9,  5), "kind": "metric",   "service": "search-svc", "name": "memory_used_mb", "value": 1800},
    {"ts": _t(2, 9,  6), "kind": "log",      "service": "search-svc", "level": "error", "msg": "OOMKilled by kubelet", "trace_id": "t004"},
    {"ts": _t(2, 9,  7), "kind": "incident_signal", "id": "INC-004", "incident_id": "INC-004", "service": "search-svc", "trigger": "alert:search-svc/memory_used_mb>1500"},
    {"ts": _t(2, 9, 25), "kind": "remediation", "incident_id": "INC-004", "action": "scale_up", "target": "search-svc", "version": "", "outcome": "resolved"},

    # ── TOPOLOGY MUTATION 1: payments-svc → billing-svc (Day 3) ─────────────
    {"ts": _t(3, 8,  0), "kind": "topology", "change": "rename", "from": "payments-svc", "to": "billing-svc"},
    {"ts": _t(3, 8,  1), "kind": "topology", "change": "edge",   "src": "checkout-api",  "dst": "billing-svc"},

    # ── TOPOLOGY MUTATION 2: order-svc → fulfillment-svc (Day 4) ────────────
    {"ts": _t(4, 10, 0), "kind": "topology", "change": "rename", "from": "order-svc", "to": "fulfillment-svc"},
    {"ts": _t(4, 10, 1), "kind": "topology", "change": "edge",   "src": "fulfillment-svc", "dst": "inventory-svc"},

    # ── INCIDENT FAMILY 4: Cart session loss ────────────────────────────────
    {"ts": _t(4, 15, 0), "kind": "deploy",   "service": "cart-svc", "version": "v2.1.0", "actor": "ci"},
    {"ts": _t(4, 15, 3), "kind": "metric",   "service": "cart-svc", "name": "session_error_rate", "value": 0.08},
    {"ts": _t(4, 15, 4), "kind": "log",      "service": "cart-svc", "level": "error", "msg": "Redis session store unavailable", "trace_id": "t005"},
    {"ts": _t(4, 15, 5), "kind": "incident_signal", "id": "INC-005", "incident_id": "INC-005", "service": "cart-svc", "trigger": "alert:cart-svc/session_error_rate>5%"},
    {"ts": _t(4, 15,20), "kind": "remediation", "incident_id": "INC-005", "action": "rollback", "target": "cart-svc", "version": "v2.0.7", "outcome": "resolved"},

    # ── INCIDENT FAMILY 5: Notification queue backlog ────────────────────────
    {"ts": _t(5, 11, 0), "kind": "deploy",   "service": "notification-svc", "version": "v1.5.0", "actor": "ci"},
    {"ts": _t(5, 11, 2), "kind": "metric",   "service": "notification-svc", "name": "queue_depth", "value": 45000},
    {"ts": _t(5, 11, 3), "kind": "log",      "service": "notification-svc", "level": "error", "msg": "Consumer lag critical", "trace_id": "t006"},
    {"ts": _t(5, 11, 4), "kind": "incident_signal", "id": "INC-006", "incident_id": "INC-006", "service": "notification-svc", "trigger": "alert:notification-svc/queue_depth>30000"},
    {"ts": _t(5, 11,15), "kind": "remediation", "incident_id": "INC-006", "action": "scale_consumers", "target": "notification-svc", "version": "", "outcome": "resolved"},

    # ── Additional background deploys (Days 2–6) ────────────────────────────
    {"ts": _t(2, 11, 0), "kind": "deploy", "service": "user-svc",          "version": "v5.0.1", "actor": "ci"},
    {"ts": _t(2, 13, 0), "kind": "deploy", "service": "analytics-svc",     "version": "v3.0.0", "actor": "ci"},
    {"ts": _t(3, 15, 0), "kind": "deploy", "service": "billing-svc",       "version": "v2.14.0", "actor": "ci"},
    {"ts": _t(5, 16, 0), "kind": "deploy", "service": "inventory-svc",     "version": "v1.3.0", "actor": "ci"},
    {"ts": _t(6,  9, 0), "kind": "deploy", "service": "api-gateway",       "version": "v7.2.0", "actor": "ci"},
]


# ─── Eval scenario: the "worked example" (Day 7, 14:20 UTC) ─────────────────
# This is the money shot: billing-svc (was payments-svc) gets same pattern.

EVAL_EVENTS = [
    {"ts": _t(7, 14, 21), "kind": "deploy",  "service": "billing-svc", "version": "v2.14.0", "actor": "ci"},
    {"ts": _t(7, 14, 22), "kind": "metric",  "service": "billing-svc", "name": "db_conn_pool_used", "value": 96},
    {"ts": _t(7, 14, 22, 30), "kind": "metric",  "service": "billing-svc", "name": "latency_p99_ms", "value": 4820},
    {"ts": _t(7, 14, 22, 31), "kind": "log",     "service": "checkout-api", "level": "error", "msg": "timeout calling billing-svc", "trace_id": "abc123"},
    {"ts": _t(7, 14, 22, 32), "kind": "trace",   "trace_id": "abc123", "spans": [{"svc": "checkout-api", "dur_ms": 5012}, {"svc": "billing-svc", "dur_ms": 4980}]},
    {"ts": _t(7, 14, 30),     "kind": "incident_signal", "id": "INC-714", "incident_id": "INC-714", "service": "billing-svc", "trigger": "alert:checkout-api/error-rate>5%"},
    # Post-reconstruction remediation (for deep-mode eval)
    {"ts": _t(7, 15, 10),     "kind": "remediation", "incident_id": "INC-714", "action": "rollback", "target": "billing-svc", "version": "v2.13.4", "outcome": "resolved"},
]

INCIDENT_SIGNAL = {
    "incident_id": "INC-714",
    "trigger":     "alert:checkout-api/error-rate>5%",
    "ts":          _t(7, 14, 32),
    "service":     "billing-svc",
}


def get_train_events():
    return sorted(TRAIN_EVENTS, key=lambda e: e["ts"])


def get_eval_events():
    return sorted(EVAL_EVENTS, key=lambda e: e["ts"])


def get_all_events():
    return sorted(TRAIN_EVENTS + EVAL_EVENTS, key=lambda e: e["ts"])


def get_incident_signal():
    return dict(INCIDENT_SIGNAL)
