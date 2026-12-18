# ADR 001: Trace Recording Redaction & Privacy

- **Status:** Accepted
- **Context:** Policy replay requires recording traffic shapes (`ts_ms`, caller tier, model, token counts, latencies, run IDs, and optional similarity scores) without leaking customer prompts, completions, or API credentials into JSONL files.
- **Decision:** `TraceRecorder` (`app/replay/trace.py`) never stores raw prompt text, assistant messages, or `Authorization` headers by default. Caller subjects are one-way hashed (`sha256:...` 16-hex prefix) via `hash_subject`. A `redact_trace_record(..., extra_hook=...)` hook strips sensitive keys (`prompt`, `messages`, `response`, `content`, `authorization`) and allows deployments to plug in custom field scrubbing. Recording is disabled by default (`TRACE_RECORDING=off`) and writes via a bounded async queue off the request hot path.
- **Consequences:** Replay backtests remain deterministic and realistic while trace artifacts can be safely shared for offline policy evaluation.
