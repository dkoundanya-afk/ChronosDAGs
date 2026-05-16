"""
adapters/myteam.py — Annex A adapter shim over ChronosDAG engine.

Drop this into the benchmark harness:
    python self_check.py --adapter adapters.myteam:Engine --quick
"""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from typing import Iterable, Literal

from engine import ContextEngine
from reconstruct import reconstruct_context
from schema import Context, Event, IncidentSignal

ContextEngine.reconstruct_context = reconstruct_context


class Engine:
    """Annex A compliant adapter — implements ingest / reconstruct_context / close."""

    def __init__(self):
        self._engine = ContextEngine()

    # ------------------------------------------------------------------ #
    def ingest(self, events: Iterable[Event]) -> None:
        self._engine.ingest(list(events))

    # ------------------------------------------------------------------ #
    def reconstruct_context(
        self,
        signal: IncidentSignal,
        mode: Literal["fast", "deep"] = "fast",
    ) -> Context:
        return reconstruct_context(self._engine, dict(signal), mode=mode)

    # ------------------------------------------------------------------ #
    def close(self) -> None:
        try:
            self._engine.db.conn.close()
        except Exception:
            pass
