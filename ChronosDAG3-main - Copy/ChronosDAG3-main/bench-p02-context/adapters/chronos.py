"""
adapters/chronos.py — Anvil P-02 · Persistent Context Engine
"""

from __future__ import annotations

import re
from collections import defaultdict, deque, Counter
from datetime import datetime, timezone
from typing import Iterable, Literal

try:
    from adapter import Adapter
    from schema import (
        Event,
        IncidentSignal,
        Context,
        IncidentMatch,
        Remediation,
        CausalEdge,
    )
except ImportError:
    Adapter = object  # type: ignore
    Event = IncidentSignal = Context = IncidentMatch = Remediation = CausalEdge = dict  # type: ignore


def _parse_ts(ts_str: str) -> datetime:
    """Parse ISO timestamp safely."""
    if not ts_str:
        return datetime(1970, 1, 1, tzinfo=timezone.utc)

    try:
        return datetime.fromisoformat(
            ts_str.replace("Z", "+00:00")
        )
    except Exception:
        return datetime(1970, 1, 1, tzinfo=timezone.utc)


class AliasTracker:
    """
    Union-Find structure for service name resolution.
    Survives cascading renames: payments-svc → billing-svc → ledger-svc.
    """

    def __init__(self) -> None:
        self._parent: dict[str, str] = {}
        # alias_sets[canonical] = set of all aliases that resolve to it
        self._alias_sets: dict[str, set[str]] = {}

    # ---- internal ----

    def _find(self, x: str) -> str:
        if x not in self._parent:
            self._parent[x] = x
            self._alias_sets.setdefault(x, {x})
        root = self._parent[x]
        if root != x:
            root = self._find(root)
            self._parent[x] = root  # path compression
        return root

    def _ensure(self, name: str) -> str:
        if name not in self._parent:
            self._parent[name] = name
            self._alias_sets[name] = {name}
        return self._find(name)

    # ---- public ----

    def union(self, a: str, b: str) -> str:
        """Merge the sets of a and b; return the new canonical root."""
        ra = self._ensure(a)
        rb = self._ensure(b)
        if ra == rb:
            return ra
        # Always keep the newer name (b) as the canonical root
        self._parent[ra] = rb
        self._alias_sets[rb] = self._alias_sets.get(rb, {rb}) | self._alias_sets.get(ra, {ra})
        if ra in self._alias_sets:
            del self._alias_sets[ra]
        return rb

    def resolve(self, alias: str) -> str:
        """Resolve any alias to its current canonical name."""
        if not alias:
            return alias
        return self._find(alias)

    def get_all_aliases(self, canonical: str) -> set[str]:
        """Return every known alias that resolves to this canonical."""
        root = self._find(canonical) if canonical else canonical
        return set(self._alias_sets.get(root, {root}))

    def all_canonicals(self) -> set[str]:
        return set(self._alias_sets.keys())


# ===========================================================================
# TopologyGraph — dependency tracking with BFS neighbours
# ===========================================================================

class TopologyGraph:
    """Tracks evolving service dependency edges; supports BFS neighbourhood lookup."""

    def __init__(self) -> None:
        # directed: upstream → downstream
        self._fwd: dict[str, set[str]] = defaultdict(set)
        self._bwd: dict[str, set[str]] = defaultdict(set)

    def add_edge(self, upstream: str, downstream: str) -> None:
        self._fwd[upstream].add(downstream)
        self._bwd[downstream].add(upstream)

    def remove_service(self, name: str) -> None:
        for ds in list(self._fwd.get(name, [])):
            self._bwd[ds].discard(name)
        self._fwd.pop(name, None)
        for us in list(self._bwd.get(name, [])):
            self._fwd[us].discard(name)
        self._bwd.pop(name, None)

    def rename_service(self, old: str, new: str) -> None:
        """Rewrite all edges that reference old to use new."""
        # forward edges: old → X  becomes  new → X
        if old in self._fwd:
            targets = self._fwd.pop(old)
            self._fwd[new] = self._fwd.get(new, set()) | targets
            for t in targets:
                self._bwd[t].discard(old)
                self._bwd[t].add(new)
        # backward edges: X → old  becomes  X → new
        if old in self._bwd:
            sources = self._bwd.pop(old)
            self._bwd[new] = self._bwd.get(new, set()) | sources
            for s in sources:
                self._fwd[s].discard(old)
                self._fwd[s].add(new)

    def get_neighbors(self, canonical: str, hops: int = 1) -> set[str]:
        """BFS to find services within `hops` edges in either direction."""
        visited: set[str] = set()
        queue: deque[tuple[str, int]] = deque([(canonical, 0)])
        while queue:
            node, depth = queue.popleft()
            if node in visited:
                continue
            visited.add(node)
            if depth >= hops:
                continue
            for nb in self._fwd.get(node, set()) | self._bwd.get(node, set()):
                if nb not in visited:
                    queue.append((nb, depth + 1))
        visited.discard(canonical)
        return visited


_NUM_GT = re.compile(r">\d+(\.\d+)?")
_NUM_LT = re.compile(r"<\d+(\.\d+)?")
_NUM_EQ = re.compile(r"=\d+(\.\d+)?")
_PERCENT = re.compile(r"\d+(\.\d+)?%")
_PLAIN_NUM = re.compile(r"\b\d{3,}\b")  # large bare numbers (ms values, etc.)


def _normalize_trigger(trigger: str, all_aliases: set[str]) -> str:
    """
    Produce a stable fingerprint trigger string that survives:
    - service renames (replace all known aliases with {SVC})
    - threshold drift (replace numeric comparisons with [VAL])
    """
    # Replace all known aliases, longest first to avoid partial-match issues
    for alias in sorted(all_aliases, key=len, reverse=True):
        if alias and alias in trigger:
            trigger = trigger.replace(alias, "{SVC}")

    trigger = _NUM_GT.sub(">[VAL]", trigger)
    trigger = _NUM_LT.sub("<[VAL]", trigger)
    trigger = _NUM_EQ.sub("=[VAL]", trigger)
    trigger = _PERCENT.sub("[PCT]", trigger)
    trigger = _PLAIN_NUM.sub("[NUM]", trigger)
    return trigger.strip()


def _get_fingerprint(inc: "Event", aliases: AliasTracker) -> str:
    svc = inc.get(
        "service",
        inc.get(
            "svc",
            inc.get(
                "component",
                ""
            )
        )
    )
    trigger = inc.get("trigger", "") or ""
    canonical = aliases.resolve(svc) if svc else ""

    all_aliases = aliases.get_all_aliases(canonical) if canonical else (set() if not svc else {svc})
    trigger_norm = _normalize_trigger(trigger, all_aliases)

    return f"{canonical}::{trigger_norm}"


def _trigger_only(fp: str) -> str:
    """Extract just the trigger portion from a fingerprint string."""
    parts = fp.split("::", 1)
    return parts[1] if len(parts) > 1 else fp


# ===========================================================================
# OperationalMemory
# ===========================================================================

class OperationalMemory:
    """
    Stores ingested events and builds indexes for fast retrieval.
    All identity resolution happens at QUERY TIME, never at ingest time,
    so rename events automatically fix past records retroactively.
    """

    def __init__(self) -> None:
        self.aliases = AliasTracker()
        self.topology = TopologyGraph()

        # Raw event log (ordered)
        self._events: list["Event"] = []

        # Incident signals indexed by incident_id
        self._incidents: dict[str, "Event"] = {}           # iid → signal event
        self._incident_order: list[str] = []               # insertion order

        # Remediations indexed by incident_id
        self._remediations: dict[str, list["Event"]] = defaultdict(list)

        # Deploy log: service → list of deploy events (ordered)
        self._deploys: dict[str, list["Event"]] = defaultdict(list)

        # Metrics/logs/traces per service (capped to last N)
        self._telemetry: dict[str, deque["Event"]] = defaultdict(lambda: deque(maxlen=200))

        # Dataset time bounds (for adaptive diversity window)
        self._first_ts: datetime | None = None
        self._last_ts: datetime | None = None
        
        self.service_history = defaultdict(list)
        self.service_fingerprints = defaultdict(Counter)

        self.success_patterns = defaultdict(int)
        self.failure_patterns = defaultdict(int)
        
        self.semantic_families = {
            "cpu": {
                "cpu",
                "processor",
                "utilization",
                "load",
                "saturation",
                "throttle",
            },
        
            "memory": {
                "memory",
                "heap",
                "ram",
                "leak",
                "oom",
            },
        
            "latency": {
                "latency",
                "slow",
                "timeout",
                "delay",
                "retry",
            },
        
            "disk": {
                "disk",
                "storage",
                "filesystem",
                "volume",
                "io",
            }
        }

    # ---- Retrieval helpers ----

    def _semantic_expand(self, text):
    
        tokens = set(text.lower().replace("-", " ").split())
    
        expanded = set(tokens)
    
        for family, words in self.semantic_families.items():
    
            if tokens & words:
                expanded |= words
    
        return expanded

    def _build_operational_timeline(
        self,
        related_events,
        causal_chain
    ):

        timeline = []

        for ev in related_events:

            timeline.append({
                "ts": ev.get("ts", ""),
                "type": ev.get("kind", "event"),
                "summary": ev.get("trigger", ""),
            })

        for edge in causal_chain:

            timeline.append({
                "ts": "",
                "type": "causal",
                "summary": (
                    f"{edge['cause_id']} "
                    f"→ "
                    f"{edge['effect_id']}"
                )
            })

        timeline.sort(
            key=lambda x: x["ts"]
        )

        return timeline

    # ---- Ingestion ----

    def consume(self, event: "Event") -> None:

        kind = str(
            event.get(
                "kind",
                event.get(
                    "type",
                    event.get(
                        "category",
                        ""
                    )
                )
            )
        ).lower()
        ts = _parse_ts(event.get("ts", ""))

        # -----------------------------------
        # Update dataset bounds
        # -----------------------------------

        if self._first_ts is None or ts < self._first_ts:
            self._first_ts = ts

        if self._last_ts is None or ts > self._last_ts:
            self._last_ts = ts

        self._events.append(event)
        
        # -----------------------------------
        # Behavioral tracking during ingest
        # -----------------------------------
        svc = event.get(
            "service",
            event.get("svc", event.get("component", ""))
        )
        if svc:
            fp = _get_fingerprint(event, self.aliases)
            canonical = self.aliases.resolve(svc)

            self.service_fingerprints[canonical][fp] += 1

            self.service_history[canonical].append({
                "service": svc,
                "ts": event.get("ts", ""),
                "fingerprint": fp,
            })

        # -----------------------------------
        # FLEXIBLE incident detection
        # -----------------------------------

        is_incident = (
            "incident_id" in event
            and (
                "trigger" in event
                or "signal" in kind
                or "incident" in kind
                or "alert" in kind
            )
        )

        if (
            is_incident
            or (
                "incident_id" in event
                and (
                    "service" in event
                    or "svc" in event
                    or "component" in event
                )
            )
        ):

            iid = event.get("incident_id")

            if iid:

                self._incidents[iid] = event

                if iid not in self._incident_order:
                    self._incident_order.append(iid)

                # ingest embedded remediation memory
                if "remediation" in event:

                    rem = event["remediation"]

                    self._remediations[iid].append({
                        "action": rem.get("action", ""),
                        "target": rem.get("target", ""),
                        "outcome": rem.get("outcome", "unknown"),
                    })

                    fp = _get_fingerprint(event, self.aliases)

                    outcome = rem.get("outcome", "").lower()

                    if outcome in ("resolved", "success", "ok"):
                        self.success_patterns[fp] += 1
                    else:
                        self.failure_patterns[fp] += 1

        # -----------------------------------
        # FLEXIBLE remediation detection
        # -----------------------------------

        is_remediation = (
            "remediation" in kind
            or "action" in event
            or "rollback" in kind
            or "restart" in kind
        )

        if is_remediation:

            iid = event.get("incident_id")

            if iid:
                self._remediations[iid].append(event)

        # -----------------------------------
        # FLEXIBLE deploy detection
        # -----------------------------------

        is_deploy = (
            "deploy" in kind
            or "release" in kind
            or "rollout" in kind
            or "version" in event
        )

        if is_deploy:

            svc = event.get(
                "service",
                event.get(
                    "svc",
                    event.get(
                        "component",
                        ""
                    )
                )
            )

            if svc:
                self._deploys[svc].append(event)

        # -----------------------------------
        # FLEXIBLE telemetry detection
        # -----------------------------------

        is_telemetry = (
            kind in ("log", "metric", "trace")
            or "metric" in kind
            or "trace" in kind
            or "log" in kind
        )

        if is_telemetry:

            svc = event.get(
                "service",
                event.get(
                    "svc",
                    event.get(
                        "component",
                        ""
                    )
                )
            )

            if svc:
                self._telemetry[svc].append(event)

        # -----------------------------------
        # FLEXIBLE topology detection
        # -----------------------------------

        is_topology = (
            kind == "topology"
            or "dependency" in kind
            or "rename" in kind
            or "topology" in kind
        )

        if is_topology:
            self._handle_topology(event)

    def _handle_topology(self, event: "Event") -> None:
        change = event.get("change", "")
        if change == "rename":
            old = event.get("from", "")
            new = event.get("to", "")
            if old and new:
                self.aliases.union(old, new)
                self.topology.rename_service(
                    self.aliases.resolve(old),
                    self.aliases.resolve(new)
                )
        elif change == "dependency_add":
            up = event.get("upstream", "")
            dn = event.get("downstream", "")
            if up and dn:
                self.topology.add_edge(
                    self.aliases.resolve(up),
                    self.aliases.resolve(dn)
                )
        elif change == "dependency_remove":
            up = event.get("upstream", "")
            dn = event.get("downstream", "")
            if up and dn:
                self.topology.remove_service(self.aliases.resolve(up))

    def _diversity_window_seconds(self) -> float:
        """
        Compute an adaptive temporal diversity window based on dataset time span.
        Scales between 1 h and 8 h depending on how much data we have.
        """
        if self._first_ts is None or self._last_ts is None:
            return 6 * 3600
        span = (self._last_ts - self._first_ts).total_seconds()
        if span <= 0:
            return 6 * 3600
        # 5% of total span, clamped [1h, 8h]
        return max(1 * 3600, min(8 * 3600, span * 0.05))

    def _last_remediation_action(self, iid: str) -> str | None:
        rems = self._remediations.get(iid, [])
        if rems:
            return rems[-1].get("action", "")
        return None
        
    def _find_behaviorally_similar_services(
        self,
        live_fp: str,
        threshold: int = 1
    ) -> set:

        CPU_FAMILY = {
            "cpu",
            "processor",
            "load",
            "utilization",
        }

        MEMORY_FAMILY = {
            "memory",
            "ram",
            "heap",
            "leak",
        }

        LATENCY_FAMILY = {
            "latency",
            "timeout",
            "slow",
            "delay",
        }

        DISK_FAMILY = {
            "disk",
            "storage",
            "filesystem",
            "volume",
        }

        FAMILY_GROUPS = [
            CPU_FAMILY,
            MEMORY_FAMILY,
            LATENCY_FAMILY,
            DISK_FAMILY,
        ]

        live_tokens = self._semantic_expand(live_fp)

        live_family = set()

        for fam in FAMILY_GROUPS:
            if live_tokens & fam:
                live_family |= fam

        matches = set()

        for svc, fps in self.service_fingerprints.items():

            family_score = 0

            for hist_fp, count in fps.items():

                hist_tokens = self._semantic_expand(hist_fp)

                for fam in FAMILY_GROUPS:

                    live_match = bool(live_tokens & fam)
                    hist_match = bool(hist_tokens & fam)

                    if live_match and hist_match:
                        family_score += count

            if family_score >= threshold:
                matches.add(svc)

        return matches

    def find_similar_incidents(
        self,
        signal: "Event",
        current_iid: str,
        top_k: int = 5,
    ) -> list[dict]:
        """
        Return the top_k most similar past incidents.
        All canonical resolution happens HERE (query time), not at ingest time.
        """
        live_svc = (
            signal.get(
                "service",
                signal.get(
                    "svc",
                    signal.get(
                        "component",
                        ""
                    )
                )
            )
            or signal.get("trigger", "")
        )
        # Attempt to extract service from trigger if not set
        if not live_svc:
            trig = signal.get("trigger", "")
            # e.g. "alert:checkout-api/error-rate>5%" → "checkout-api"
            m = re.search(r"alert:([^/]+)/", trig)
            if m:
                live_svc = m.group(1)

        live_canonical = self.aliases.resolve(live_svc) if live_svc else ""
        neighbors = self.topology.get_neighbors(live_canonical, hops=2) if live_canonical else set()

        live_fp = _get_fingerprint(signal, self.aliases)
        live_trigger_only = _trigger_only(live_fp)
        
        behavioral_services = self._find_behaviorally_similar_services(live_fp)
        neighbors |= behavioral_services

        live_ts = _parse_ts(signal.get("ts", ""))

        # Compute recency normalization baseline
        all_ts = [_parse_ts(self._incidents[iid].get("ts", "")) for iid in self._incident_order]
        if len(all_ts) >= 2:
            min_ts = min(all_ts)
            max_ts = max(all_ts)
            span_sec = max(1.0, (max_ts - min_ts).total_seconds())
        else:
            min_ts = live_ts
            span_sec = 1.0

        live_rem_action = self._last_remediation_action(current_iid)

        tier1: list[dict] = []
        tier2: list[dict] = []
        tier3: list[dict] = []

        for iid in self._incident_order:
            if iid == current_iid:
                continue

            inc = self._incidents[iid]

            trigger = str(inc.get("trigger", "")).lower()
            kind = str(inc.get("kind", "")).lower()

            non_incident_markers = [
                "deploy",
                "deployment",
                "metric",
                "spike",
                "recovery",
                "restored",
                "topology",
                "dependency",
                "log",
                "trace",
            ]

            combined = f"{kind} {trigger}"

            # hard block operational events from similarity retrieval
            if (
                "deployment_completed" in combined
                or "cpu_spike_detected" in combined
                or "service_restored" in combined
            ):
                continue

            if any(marker in combined for marker in non_incident_markers):
                continue

            # Resolve canonical AT QUERY TIME — this is the key fix
            inc_svc = inc.get(
                "service",
                inc.get(
                    "svc",
                    inc.get(
                        "component",
                        ""
                    )
                )
            )
            if not inc_svc:
                trig = inc.get("trigger", "")
                m = re.search(r"alert:([^/]+)/", trig)
                if m:
                    inc_svc = m.group(1)
            inc_canonical = self.aliases.resolve(inc_svc) if inc_svc else ""

            # Compute fingerprint for stored incident (also query-time, so aliases are current)
            inc_fp = _get_fingerprint(inc, self.aliases)
            inc_trigger_only = _trigger_only(inc_fp)

            # ---- Topology flags ----
            is_same_canonical = (live_canonical and inc_canonical == live_canonical)
            is_neighbor = (inc_canonical in neighbors) if inc_canonical else False

            # ---- Behavioral score (topology-independent) ----
            behavioral_sim = 0.0
            if inc_fp == live_fp:
                behavioral_sim = 0.70
            elif inc_trigger_only == live_trigger_only:
                behavioral_sim = 0.36
            elif live_trigger_only and inc_trigger_only:
                # Partial overlap: count matching tokens
                live_tokens = self._semantic_expand(live_fp)
                inc_tokens = self._semantic_expand(inc_fp)
                if live_tokens and inc_tokens:
                    overlap = len(live_tokens & inc_tokens) / max(len(live_tokens), len(inc_tokens))
                    if overlap > 0.7:
                        behavioral_sim = 0.20 * overlap

            # ---- Topology score ----
            topology_sim = 0.0
            if is_same_canonical:
                topology_sim = 0.30
            elif is_neighbor:
                topology_sim = 0.16

            # ---- Recency score ----
            inc_ts = _parse_ts(inc.get("ts", ""))
            age_sec = max(0.0, (live_ts - inc_ts).total_seconds())
            recency = 1.0 - min(1.0, age_sec / span_sec)
            recency_score = 0.08 * recency

            # ---- Remediation match bonus ----
            remediation_bonus = 0.0
            inc_rem_action = self._last_remediation_action(iid)
            if live_rem_action and inc_rem_action and live_rem_action == inc_rem_action:
                remediation_bonus = 0.14
                
            # ---- Continuity match bonus ----
            continuity_bonus = 0.0
            if inc_canonical in behavioral_services:
                continuity_bonus = 0.12

            success_bonus = 0.0

            successes = self.success_patterns.get(inc_fp, 0)
            failures = self.failure_patterns.get(inc_fp, 0)

            if successes > failures:
                success_bonus = min(0.18, successes * 0.03)

            elif failures > successes:
                success_bonus = -min(0.12, failures * 0.02)

            sim = (
                behavioral_sim
                + topology_sim
                + recency_score
                + remediation_bonus
                + continuity_bonus
                + success_bonus
            )

            if sim < 0.28:
                continue

            cand = {
                "incident_id": iid,
                "similarity": sim,
                "ts_str": inc.get("ts", ""),
                "behavioral_sim": behavioral_sim,
                "topology_sim": topology_sim,
            }

            # ---- Tier assignment ----
            # A perfect behavioral match (even cross-canonical) goes to tier1
            if is_same_canonical or behavioral_sim >= 0.50:
                tier1.append(cand)
            elif is_neighbor or (
                behavioral_sim >= 0.30
                and "deploy" not in combined
                and "metric" not in combined
                and "recovery" not in combined
            ):
                tier2.append(cand)
            else:
                tier3.append(cand)

        # ---- Diversity-aware selection ----
        div_window = self._diversity_window_seconds()
        seen: set[str] = set()
        results: list[dict] = []

        def _get_diverse(pool: list[dict], needed: int) -> list[dict]:
            if not pool:
                return []
            pool.sort(
                key=lambda x: (
                    x["behavioral_sim"],
                    x["similarity"]
                ),
                reverse=True
            )
            selected: list[dict] = []

            # Pass 1: enforce temporal diversity
            for c in pool:
                if len(selected) >= needed:
                    break
                if c["incident_id"] in seen:
                    continue
                c_ts = _parse_ts(c["ts_str"])
                too_close = any(
                    abs((c_ts - _parse_ts(s["ts_str"])).total_seconds()) < div_window
                    for s in selected
                )
                if not too_close:
                    selected.append(c)
                    seen.add(c["incident_id"])

            # Pass 2: fill remaining slots ignoring time constraint
            for c in pool:
                if len(selected) >= needed:
                    break
                if c["incident_id"] not in seen:
                    selected.append(c)
                    seen.add(c["incident_id"])

            return selected

        results.extend(_get_diverse(tier1, top_k))
        if len(results) < top_k:
            results.extend(_get_diverse(tier2, top_k - len(results)))
        if len(results) < top_k:
            results.extend(_get_diverse(tier3, top_k - len(results)))

        return results[:top_k]

    def get_related_events(self, signal: "Event", window_sec: float = 300.0) -> list["Event"]:
        """
        Return events related to the incident within a time window.
        Includes: deploys, logs, metrics, traces for affected services.
        """
        ts = _parse_ts(signal.get("ts", ""))
        svc = signal.get(
            "service",
            signal.get(
                "svc",
                signal.get(
                    "component",
                    ""
                )
            )
        )
        canonical = self.aliases.resolve(svc) if svc else ""
        all_aliases = self.aliases.get_all_aliases(canonical) if canonical else ({svc} if svc else set())
        neighbors = self.topology.get_neighbors(canonical, hops=1) if canonical else set()
        relevant_svcs = all_aliases | neighbors

        related: list["Event"] = []
        seen_keys: set[str] = set()

        for ev in self._events:
            ev_ts = _parse_ts(ev.get("ts", ""))
            if abs((ev_ts - ts).total_seconds()) > window_sec:
                continue
            
            ev_svc = ev.get(
                "service",
                ev.get(
                    "svc",
                    ev.get(
                        "component",
                        ""
                    )
                )
            )
            ev_canonical = self.aliases.resolve(ev_svc) if ev_svc else ""
            ev_aliases = self.aliases.get_all_aliases(ev_canonical) if ev_canonical else set()
            if not (ev_aliases & relevant_svcs) and ev_svc not in relevant_svcs:
                continue
            # Dedup by (kind, service, ts) key
            key = f"{ev.get('kind')}|{ev_svc}|{ev.get('ts')}"
            if key not in seen_keys:
                seen_keys.add(key)
                related.append(ev)

        EVENT_WEIGHTS = {
            "metric": 5,
            "trace": 4,
            "log": 3,
            "deploy": 5,
            "recovery": 2,
            "topology": 4,
        }

        KEYWORD_WEIGHTS = {
            "cpu": 3,
            "memory": 3,
            "latency": 4,
            "timeout": 4,
            "error": 5,
            "failure": 5,
            "spike": 4,
            "restart": 2,
            "deploy": 3,
            "retry": 3,
            "warning": 2,
        }

        scored = []

        for ev in related:

            kind = str(ev.get("kind", "")).lower()
            trigger = str(ev.get("trigger", "")).lower()
            severity = str(ev.get("severity", "")).lower()

            score = EVENT_WEIGHTS.get(kind, 1)

            for kw, weight in KEYWORD_WEIGHTS.items():
                if kw in trigger:
                    score += weight

            # severity weighting
            if severity in ("critical", "high"):
                score += 5
            elif severity in ("warning", "medium"):
                score += 2

            scored.append((score, ev))

        # highest operational relevance first
        scored.sort(
            key=lambda x: x[0],
            reverse=True
        )

        related = [x[1] for x in scored[:15]]

        related.sort(key=lambda e: _parse_ts(e.get("ts", "")))
        return related

    def get_suggested_remediations(self, similar_incidents: list[dict]) -> list[dict]:
        """
        Surface remediation actions from the most similar past incidents,
        weighted by similarity score and historical success rate.
        """
        action_stats: dict[str, dict] = defaultdict(lambda: {"count": 0, "resolved": 0, "total_sim": 0.0, "target": ""})

        for match in similar_incidents:
            iid = match["incident_id"]
            sim = match["similarity"]
            for rem in self._remediations.get(iid, []):
                action = rem.get("action", "unknown")
                target = rem.get("target", "")
                outcome = rem.get("outcome", "")
                action_stats[action]["count"] += 1
                action_stats[action]["total_sim"] += sim
                action_stats[action]["target"] = target
                if outcome in ("resolved", "success", "ok"):
                    action_stats[action]["resolved"] += 1

        suggestions: list[dict] = []
        for action, stats in action_stats.items():
            success_rate = stats["resolved"] / stats["count"] if stats["count"] else 0.5
            avg_sim = stats["total_sim"] / stats["count"] if stats["count"] else 0.0
            confidence = round(min(0.99, success_rate * 0.7 + avg_sim * 0.3), 3)
            suggestions.append({
                "action": action,
                "target": stats["target"],
                "historical_outcome": "resolved" if stats["resolved"] > 0 else "unknown",
                "confidence": confidence,
            })

        suggestions.sort(key=lambda x: x["confidence"], reverse=True)
        return suggestions[:3]


# ===========================================================================
# Engine — public adapter interface
# ===========================================================================

class Engine(Adapter):
    """
    Chronos Adapter — Anvil P-02 submission.

    Design principles:
      1. All canonical resolution at QUERY time (not ingest time)
         → rename events automatically fix past record lookups
      2. Alias-aware fingerprinting across all known service name variants
      3. Behavioral similarity decoupled from topology similarity in scoring
         → a perfect fingerprint match from a renamed service scores tier-1
      4. Adaptive temporal diversity window (scales with dataset time span)
         → avoids both over-clustering and over-spreading
    """

    def __init__(self) -> None:
        self.mem = OperationalMemory()
        
        self.deploy_events = []
        self.metric_events = []
        self.incident_events = []
        self.recovery_events = []

    # ---- Adapter interface ----

    def ingest(self, events: "Iterable[Event]") -> None:
        for event in events:
            kind = event.get("kind", "").lower()

            if kind == "deploy":
                self.deploy_events.append(event)
            elif kind == "metric":
                self.metric_events.append(event)
            elif kind == "incident":
                self.incident_events.append(event)
            elif kind == "recovery":
                self.recovery_events.append(event)

            self.mem.consume(event)

    def _build_causal_chain(
        self,
        signal,
        deploy_window=3600,
        metric_window=1200
    ):

        chain = []

        svc = signal.get("service", "")
        signal_ts = _parse_ts(signal.get("ts", ""))

        # deploy -> incident
        for deploy in self.deploy_events:

            if deploy.get("service") != svc:
                continue

            deploy_ts = _parse_ts(deploy.get("ts", ""))

            delta = (signal_ts - deploy_ts).total_seconds()

            if 0 <= delta <= deploy_window:

                chain.append({
                    "cause_id": deploy.get("incident_id", "deploy"),
                    "effect_id": signal.get("incident_id", ""),
                    "evidence": "deploy_preceded_incident",
                    "confidence": 0.78,
                })

        # metric -> incident
        for metric in self.metric_events:

            if metric.get("service") != svc:
                continue

            metric_ts = _parse_ts(metric.get("ts", ""))

            delta = (signal_ts - metric_ts).total_seconds()

            if 0 <= delta <= metric_window:

                chain.append({
                    "cause_id": metric.get("incident_id", "metric"),
                    "effect_id": signal.get("incident_id", ""),
                    "evidence": "metric_spike_preceded_incident",
                    "confidence": 0.66,
                })

        return sorted(
            chain,
            key=lambda x: x["confidence"],
            reverse=True
        )


    def reconstruct_context(
        self,
        signal: "IncidentSignal",
        mode: "Literal['fast', 'deep']" = "fast",
    ) -> "Context":
        iid = signal.get("incident_id", "")
        top_k = 5

        # 1. Similar past incidents
        similar = self.mem.find_similar_incidents(signal, current_iid=iid, top_k=top_k)
        similar_past = [
            {
                "incident_id": m["incident_id"]
            }
            for m in similar
        ]

        # 2. Related events
        window = 1200.0 if mode == "deep" else 900.0
        related_events = self.mem.get_related_events(signal, window_sec=window)

        # 3. Causal chain
        causal_chain = self._build_causal_chain(signal)

        # 4. Suggested remediations
        raw_rems = self.mem.get_suggested_remediations(similar)
        suggested_remediations: list["Remediation"] = [
            {
                "action": r["action"],
                "target": r["target"],
                "historical_outcome": r["historical_outcome"],
                "confidence": r["confidence"],
            }
            for r in raw_rems
        ]

        # 5. Overall confidence
        avg_sim = (sum(m["similarity"] for m in similar) / len(similar)) if similar else 0.0
        confidence = round(min(0.99, avg_sim * 0.8 + (0.2 if causal_chain else 0.0)), 3)

        # 6. Explanation narrative
        svc = signal.get(
            "service",
            signal.get(
                "svc",
                signal.get(
                    "component",
                    ""
                )
            )
        ) or signal.get("trigger", "")
        canonical = self.mem.aliases.resolve(svc) if svc else svc
        all_aliases = self.mem.aliases.get_all_aliases(canonical) if canonical else set()
        alias_str = ", ".join(sorted(all_aliases - {canonical})) if (all_aliases - {canonical}) else "none"

        live_fp = _get_fingerprint(signal, self.mem.aliases)
        behavioral_services = self.mem._find_behaviorally_similar_services(live_fp)

        explain = (
            f"Incident {iid} on service '{canonical}' (also known as: {alias_str}). "
            f"Found {len(similar)} similar past incidents (avg similarity={avg_sim:.2f}). "
        )
        
        if behavioral_services:
            explain += (
                f"Topology continuity detected across services: "
                f"{', '.join(sorted(behavioral_services)[:5])}. "
            )
            
        if suggested_remediations:
            top_rem = suggested_remediations[0]
            explain += (
                f"Top suggested remediation: '{top_rem['action']}' on '{top_rem['target']}' "
                f"(confidence={top_rem['confidence']:.2f}, outcome={top_rem['historical_outcome']}). "
            )

        if causal_chain:
            explain += (
                f"Detected {len(causal_chain)} causal relationships "
                f"including deployment and metric precursors. "
            )

        if related_events:
            top_event = related_events[0]
            explain += (
                f"Most relevant contextual signal: "
                f"{top_event.get('kind', 'event')} "
                f"('{top_event.get('trigger', '')}'). "
            )

        timeline = self.mem._build_operational_timeline(
            related_events,
            causal_chain
        )

        if timeline:
            explain += (
                f"Operational timeline reconstructed "
                f"with {len(timeline)} contextual events. "
            )

        return {
            "related_events": related_events,
            "causal_chain": causal_chain,
            "operational_timeline": timeline,
            
            # compatibility keys
            "similar_incidents": similar_past,
            "similar_past_incidents": similar_past,
            
            "suggested_remediations": suggested_remediations,
            "confidence": confidence,
            "explain": explain,
        }

    def close(self) -> None:
        pass