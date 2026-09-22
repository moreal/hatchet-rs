 -  `Error::IdempotencyCollision(IdempotencyCollision)` and
    `Error::BulkIdempotencyCollision { started, collisions }`: a trigger
    refused because its idempotency key is already held by another run comes
    back as one of these rather than a plain `Error::Grpc(AlreadyExists)`.
    Detected by decoding the `google.rpc.Status` the engine sends in the
    `grpc-status-details-bin` trailer (a small hand-written prost message,
    since Hatchet's `api-contracts/` do not vendor
    `google/rpc/status.proto` and `tonic-types` has nothing for a
    Hatchet-specific `Any`), looking for a `v1.IdempotencyCollisionError` or
    `v1.BulkTriggerIdempotencyCollisionError` detail. An `AlreadyExists`
    without one of those details — the engine's *deduplication* answer for a
    reused child key — is left as `Error::Grpc`. `IdempotencyCollision` only
    carries `existing_run_id`: the engine's `colliding_run_external_id` field
    was observed to always arrive empty, so it is not exposed. Wired into
    every trigger path: `Task::run`/`run_no_wait`,
    `Workflow::run`/`run_no_wait`, `run_many` (bulk), and a handler's
    `Context::spawn`/`run`.
