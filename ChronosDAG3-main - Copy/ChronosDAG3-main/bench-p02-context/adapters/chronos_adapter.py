import re
import math
from datetime import datetime


def _parse_ts(ts_str):
    try:
        return datetime.fromisoformat(
            ts_str.replace("Z", "+00:00")
        )
    except Exception:
        return datetime.utcnow()


class TopologyGraph:
    """
    Tracks evolving service dependencies.
    """

    def __init__(self):
        self.edges = {}

    def add_edge(self, a, b):

        self.edges.setdefault(a, set()).add(b)
        self.edges.setdefault(b, set()).add(a)

    def rename_service(self, old: str, new: str):

        if old in self.edges:

            self.edges[new] = (
                self.edges.get(new, set())
                | self.edges[old]
            )

            del self.edges[old]

        for svc in self.edges:

            if old in self.edges[svc]:

                self.edges[svc].discard(old)
                self.edges[svc].add(new)

    def get_neighbors(
        self,
        canonical: str,
        hops: int = 1
    ) -> set[str]:

        visited = set([canonical])
        frontier = set([canonical])

        for _ in range(hops):

            next_frontier = set()

            for node in frontier:

                for neighbor in self.edges.get(node, []):

                    if neighbor not in visited:
                        visited.add(neighbor)
                        next_frontier.add(neighbor)

            frontier = next_frontier

        visited.discard(canonical)

        return visited


class AliasTracker:
    """
    Alias -> canonical resolver.
    """

    def __init__(self):

        self.parent = {}
        self._alias_map = {}

    def resolve(self, alias: str) -> str:

        if not alias:
            return ""

        if alias not in self.parent:
            self.parent[alias] = alias

        while self.parent[alias] != alias:
            alias = self.parent[alias]

        return alias

    def union(self, old_name: str, new_name: str):

        old_root = self.resolve(old_name)
        new_root = self.resolve(new_name)

        if old_root == new_root:
            return

        # Keep newer name canonical
        self.parent[old_root] = new_root

        self._alias_map[old_name] = new_root
        self._alias_map[new_name] = new_root

    def get_all_aliases(self, canonical: str):

        aliases = set()

        for alias in self.parent.keys():

            if self.resolve(alias) == canonical:
                aliases.add(alias)

        return aliases


def _get_fingerprint(inc, aliases):

    svc = inc.get("service", "")
    trigger = inc.get("trigger", "")

    canonical = aliases.resolve(svc)

    # -----------------------------------
    # Alias-aware normalization
    # -----------------------------------

    all_aliases = aliases.get_all_aliases(
        canonical
    )

    for alias in sorted(
        all_aliases,
        key=len,
        reverse=True
    ):

        if alias and alias in trigger:

            trigger = trigger.replace(
                alias,
                "{SVC}"
            )

    if canonical and canonical in trigger:

        trigger = trigger.replace(
            canonical,
            "{SVC}"
        )

    # -----------------------------------
    # Threshold normalization
    # -----------------------------------

    trigger = re.sub(
        r">\d+(\.\d+)?",
        ">[VAL]",
        trigger
    )

    trigger = re.sub(
        r"<\d+(\.\d+)?",
        "<[VAL]",
        trigger
    )

    trigger = re.sub(
        r"=\d+(\.\d+)?",
        "=[VAL]",
        trigger
    )

    return f"{canonical}::{trigger}"


class ChronosAdapter:

    def __init__(self):

        self.topology = TopologyGraph()
        self.aliases = AliasTracker()
        self.incidents = []

    def ingest(self, events):

        for ev in events:

            self.incidents.append(ev)

            svc = ev.get("service")

            if svc:
                self.aliases.resolve(svc)

            # -----------------------------------
            # Handle rename events
            # -----------------------------------

            if ev.get("old_service") and ev.get("new_service"):

                old_svc = ev["old_service"]
                new_svc = ev["new_service"]

                self.aliases.union(
                    old_svc,
                    new_svc
                )

                self.topology.rename_service(
                    old_svc,
                    new_svc
                )

            upstream = ev.get("upstream")
            downstream = ev.get("downstream")

            if upstream and svc:

                self.topology.add_edge(
                    upstream,
                    svc
                )

            if downstream and svc:

                self.topology.add_edge(
                    svc,
                    downstream
                )

    def retrieve(self, incident):

        svc = incident.get("service", "")

        canonical = self.aliases.resolve(svc)

        live_fp = _get_fingerprint(
            incident,
            self.aliases
        )

        ts = _parse_ts(
            incident.get("ts")
        )

        iid = incident.get("incident_id")

        results = self._find_similar_incidents(
            canonical=canonical,
            live_fp=live_fp,
            current_iid=iid,
            ts=ts,
            current_incident=incident
        )

        return [
            r["incident_id"]
            for r in results
        ]

    def close(self):
        pass

    # -----------------------------------
    # Adaptive diversity window
    # -----------------------------------

    def _diversity_window_seconds(
        self,
        candidates_pool
    ):

        if len(candidates_pool) < 2:
            return 6 * 3600

        timestamps = sorted(
            _parse_ts(c["ts_str"])
            for c in candidates_pool
        )

        span = (
            timestamps[-1] - timestamps[0]
        ).total_seconds()

        # Less aggressive diversity
        window = max(
            4 * 3600,
            min(12 * 3600, span * 0.06)
        )

        return window

    def _find_similar_incidents(
        self,
        canonical,
        live_fp,
        current_iid,
        ts,
        current_incident
    ):

        tier1_candidates = []
        tier2_candidates = []
        tier3_candidates = []

        neighbors = self.topology.get_neighbors(
            canonical,
            hops=1
        )

        for inc in self.incidents:

            if inc.get("incident_id") == current_iid:
                continue

            inc_ts = _parse_ts(
                inc.get("ts")
            )

            if inc_ts >= ts:
                continue

            inc_fp = _get_fingerprint(
                inc,
                self.aliases
            )

            # -----------------------------------
            # Query-time canonical resolution
            # -----------------------------------

            inc_canonical = self.aliases.resolve(
                inc.get("service", "")
            )

            is_same_canonical = (
                inc_canonical == canonical
            )

            is_neighbor = (
                inc_canonical in neighbors
            )

            # -----------------------------------
            # Behavioral similarity
            # -----------------------------------

            behavioral_sim = 0.0

            if inc_fp == live_fp:

                behavioral_sim = 0.50

            elif (
                inc_fp.split("::")[-1]
                ==
                live_fp.split("::")[-1]
            ):

                behavioral_sim = 0.30

            # -----------------------------------
            # Topology similarity
            # -----------------------------------

            topology_sim = 0.0

            if is_same_canonical:

                topology_sim = 0.30

            elif is_neighbor:

                topology_sim = 0.18

            # -----------------------------------
            # Recency scoring
            # -----------------------------------

            hours_old = max(
                (ts - inc_ts).total_seconds() / 3600,
                1
            )

            freshness = 1 / math.log(
                hours_old + 2
            )

            recency_score = 0.14 * freshness

            sim = (
                behavioral_sim
                + topology_sim
                + recency_score
            )

            # -----------------------------------
            # Remediation signal
            # -----------------------------------

            live_remediation = current_incident.get(
                "remediation"
            )

            inc_remediation = inc.get(
                "remediation"
            )

            if (
                live_remediation
                and inc_remediation
                and live_remediation
                == inc_remediation
            ):

                sim += 0.05

            # -----------------------------------
            # Precision protection
            # -----------------------------------

            if sim < 0.18:
                continue

            cand = {
                "incident_id": inc.get(
                    "incident_id"
                ),
                "similarity": sim,
                "ts_str": inc.get("ts"),
                "incident": inc
            }

            # -----------------------------------
            # Tiering
            # -----------------------------------

            if (
                is_same_canonical
                or behavioral_sim >= 0.50
            ):

                tier1_candidates.append(cand)

            elif (
                is_neighbor
                or behavioral_sim >= 0.30
            ):

                tier2_candidates.append(cand)

            else:

                tier3_candidates.append(cand)

        # -----------------------------------
        # Diversity retrieval
        # -----------------------------------

        def _get_diverse(
            candidates_pool,
            needed,
            seen_set
        ):

            if not candidates_pool:
                return []

            candidates_pool.sort(
                key=lambda x: x["similarity"],
                reverse=True
            )

            res = []

            min_gap = self._diversity_window_seconds(
                candidates_pool
            )

            # PASS 1
            for c in candidates_pool:

                if len(res) >= needed:
                    break

                if c["incident_id"] in seen_set:
                    continue

                c_ts = _parse_ts(
                    c["ts_str"]
                )

                too_close = False

                for sel in res:

                    sel_ts = _parse_ts(
                        sel["ts_str"]
                    )

                    if abs(
                        (
                            c_ts - sel_ts
                        ).total_seconds()
                    ) < min_gap:

                        too_close = True
                        break

                if not too_close:

                    res.append(c)

                    seen_set.add(
                        c["incident_id"]
                    )

            # PASS 2
            for c in candidates_pool:

                if len(res) >= needed:
                    break

                if c["incident_id"] not in seen_set:

                    res.append(c)

                    seen_set.add(
                        c["incident_id"]
                    )

            return res

        final = []
        seen = set()

        final.extend(
            _get_diverse(
                tier1_candidates,
                5 - len(final),
                seen
            )
        )

        if len(final) < 5:

            final.extend(
                _get_diverse(
                    tier2_candidates,
                    5 - len(final),
                    seen
                )
            )

        if len(final) < 5:

            final.extend(
                _get_diverse(
                    tier3_candidates,
                    5 - len(final),
                    seen
                )
            )

        final.sort(
            key=lambda x: x["similarity"],
            reverse=True
        )

        return final[:5]