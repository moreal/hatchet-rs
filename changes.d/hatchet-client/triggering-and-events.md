 -  `Task::run_no_wait`, `Task::run` and `Task::run_many` (and the `Workflow`
    equivalents), plus `RunHandle`, `WorkflowRunHandle` and `WorkflowResult`.
    Every wait on one client shares a single `SubscribeToWorkflowRuns` stream,
    opened when something waits and closed when nothing does.
 -  `RunOpts`: additional metadata, priority, per-run desired worker labels, and
    `child_key`.
 -  Bulk triggering chunked to the engine's limits (1000 requests or 3 MiB per
    call), returning already-started ids as `Error::PartialBulkTrigger` when a
    later chunk fails.
 -  `Client::events()` → `EventsClient::push` and `bulk_push`, with `PushOpts`
    (metadata, priority, scope) and `EventInput`.
