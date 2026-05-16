test_events = [

    {
        "incident_id": "INC-CPU-001",
        "service": "payments-svc",
        "trigger": "cpu_usage_above_90",
        "severity": "high",
        "ts": "2026-05-15T14:00:00+00:00",
        "remediation": {
            "action": "restart_pod",
            "target": "payments-svc",
            "outcome": "resolved"
        }
    },
    {
    "incident_id": "LOG-CPU-1",
    "service": "payments-svc",
    "kind": "log",
    "trigger": "cpu saturation warning",
    "severity": "warning",
    "ts": "2026-05-15T15:50:00+00:00"
},

{
    "incident_id": "TRACE-CPU-1",
    "service": "payments-svc",
    "kind": "trace",
    "trigger": "request latency spike",
    "severity": "warning",
    "ts": "2026-05-15T15:52:00+00:00"
},

    {
        "incident_id": "INC-CPU-003",
        "service": "payments-svc",
        "trigger": "cpu_usage_above_95",
        "severity": "critical",
        "ts": "2026-05-15T14:30:00+00:00",
        "remediation": {
            "action": "restart_pod",
            "target": "payments-svc",
            "outcome": "resolved"
        }
    },

    {
        "incident_id": "DEPLOY-CPU-1",
        "service": "payments-svc",
        "kind": "deploy",
        "trigger": "deployment_completed",
        "severity": "info",
        "ts": "2026-05-15T15:10:00+00:00"
    },

    {
        "incident_id": "METRIC-CPU-1",
        "service": "payments-svc",
        "kind": "metric",
        "trigger": "cpu_spike_detected",
        "severity": "warning",
        "ts": "2026-05-15T15:40:00+00:00"
    },

    {
        "incident_id": "RECOVERY-1",
        "service": "payments-svc",
        "kind": "recovery",
        "trigger": "service_restored",
        "severity": "info",
        "ts": "2026-05-15T16:10:00+00:00"
    }

]



live_incident = {
    "incident_id": "LIVE-CPU-001",
    "service": "payments-svc",
    "trigger": "cpu_usage_above_94",
    "severity": "critical",
    "ts": "2026-05-15T16:00:00+00:00"
}