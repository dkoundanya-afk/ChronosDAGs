"""
schema.py — Annex A TypedDicts.
These shapes are contractual — the benchmark harness checks them at runtime.
"""
from __future__ import annotations
from typing import Any, Dict, List, Literal, Optional
try:
    from typing import TypedDict
except ImportError:
    from typing_extensions import TypedDict


class Event(TypedDict, total=False):
    ts:         str
    kind:       str
    service:    str
    version:    str
    actor:      str
    level:      str
    msg:        str
    trace_id:   str
    name:       str
    value:      float
    change:     str
    incident_id: str
    trigger:    str
    action:     str
    target:     str
    outcome:    str
    spans:      List[Dict[str, Any]]
    provenance: str   # added by engine for reconstructed events


class CausalEdge(TypedDict):
    cause_event_id:  str
    effect_event_id: str
    evidence:        str
    confidence:      float


class IncidentMatch(TypedDict):
    incident_id: str
    similarity:  float
    rationale:   str


class Remediation(TypedDict):
    action:            str
    target:            str
    historical_outcome: str
    confidence:        float


class IncidentSignal(TypedDict, total=False):
    incident_id: str
    trigger:     str
    ts:          str
    service:     str


class Context(TypedDict):
    related_events:         List[Event]
    causal_chain:           List[CausalEdge]
    similar_past_incidents: List[IncidentMatch]
    suggested_remediations: List[Remediation]
    confidence:             float
    explain:                str
    # Internal/Extended fields (non-contractual)
    logical_id:             Optional[str]
    active_topology:        Optional[Dict[str, Any]]
