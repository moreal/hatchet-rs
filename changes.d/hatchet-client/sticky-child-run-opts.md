 -  `RunOpts::sticky()` and `RunOpts::desired_worker_id(id)`
    (`TriggerWorkflowRequest.desired_worker_id`, field 8): pin a child run
    (started with `Context::spawn`, `Context::spawn_workflow` or
    `Context::run`) to the worker running the parent task, or to a named
    worker. An explicit `desired_worker_id` wins over `sticky`, and is kept
    even alongside it (unlike the Python SDK, which drops it). `sticky`
    without a parent context (i.e. from a client rather than a handler) is
    `Error::InvalidArgument` rather than a silent no-op. Observed against
    `hatchet-lite`: the child workflow itself needs a sticky strategy
    (`Workflow::sticky`) for `desired_worker_id` to be honoured at all —
    without one, v0.80.0 silently drops the pin, and a worker that does not
    serve the pinned child at all is silently rerouted to one that does (both
    engine versions). No client-side guard against either case: neither one
    hangs.
