 -  `Idempotency::ttl(expression, window)` and
    `Idempotency::until_run_ends(expression, fallback)`, `Workflow::idempotency`
    and `TaskBuilder::idempotency` for a standalone task
    (`CreateWorkflowVersionRequest.idempotency`, field 15): lets the engine
    compute a key from a run's input (CEL, e.g. `"input.order_id"`) and
    refuse a second run that computes the same one. There is no per-run
    idempotency key argument on a trigger call — the key is entirely a
    property of the declaration. `method` is always sent (`TTL` or
    `STATUS`), as the official Go and Python SDKs do; a blank expression or a
    window that rounds down to a zero-millisecond ttl is
    `Error::InvalidDeclaration` rather than a silent no-op.
    Standalone-only on a task inside a `Workflow`.
 -  Observed against `hatchet-lite`: idempotency is enforced on v0.107.0 (a
    second trigger with the same key fails, and the key is released once the
    window elapses) but **silently ignored on v0.80.0** — a second trigger
    with the same key just starts a new run. `ttl_ms = 0` and a blank or
    invalid CEL expression are rejected by v0.107.0 at registration; v0.80.0
    accepts everything, which is moot since it ignores idempotency
    altogether.
