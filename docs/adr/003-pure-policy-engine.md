# ADR 003: Pure Clock-Injectable Policy Engine for Live and Replay Parity

- **Status:** Accepted
- **Context:** Offline policy backtesting only predicts production impact accurately if the simulator evaluates the exact same rules and edge cases as the live gateway.
- **Decision:** Core policy primitives (`app/policy/models.py`, `app/policy/engine.py`) are pure functions accepting an explicit `now_ms` clock and zero I/O. Both the live request path and the discrete-event replay simulator share these rules, verified by property tests (`test_replay_equivalence.py`) and live-vs-sim differential tests (`test_phase5_replay.py`).
- **Consequences:** Policy changes can be safely backtested on redacted historical traces via `taurus replay` or the Replay Lab UI before rollout.
