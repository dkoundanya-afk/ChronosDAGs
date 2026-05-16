from adapters.chronos import Engine
from test_data import test_events, live_incident

engine = Engine()

# ingest historical incidents
engine.ingest(test_events)

# reconstruct context for live incident
ctx = engine.reconstruct_context(live_incident)

print("\n===== RESULT =====\n")
print(ctx)