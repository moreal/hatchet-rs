 -  Durable child runs. A durable handler can start other runs through the
    engine's event log rather than over the workflow service:
    `DurableContext::spawn(&task, &input, opts)` starts one and
    `DurableContext::spawn_many(&task, &inputs, opts)` starts several in a
    single request. Both hand back a `DurableRunHandle<O>`, whose `run_id()` is
    readable straight away and whose `result()` waits for the child's output.

    What this buys over `Context::spawn` is replay: the engine records which
    runs a spawn started, so an attempt that reaches the same spawn again is
    handed **the same runs** instead of starting new ones. That is also why the
    result arrives on the handle rather than on a run subscription — a
    subscription belongs to this process, and the log belongs to the run.

     -  Determinism is positional, and measured to be: on a replay the engine
        answered the same spawn position with the same run ids even when the
        `child_index` was changed underneath it. So the rule is the one every
        durable operation keeps — reach the same durable calls, in the same
        order, with the same number of children each. The `child_index` is
        still claimed, from the same sequence `Context::spawn` draws on, as a
        second safety net; within one invocation the engine folds a repeated
        index back onto the run it first made.
     -  `result()` takes `self` rather than `&self`, unlike `RunHandle::result`:
        a log entry completes once, and the wait was registered when the child
        was spawned, so there would be nothing for a second call to wait for.
        Every handle from one `spawn_many` is already waiting when it is
        handed over, which is what makes awaiting them one at a time safe
        however long the first one takes.
     -  A child that failed is a `TaskError` carrying the engine's own message.
        A child that completed with an *empty* payload is an error too, rather
        than a panic or an invented output: a child that really returns nothing
        completes with `null`, so no bytes at all means something else went
        wrong.
     -  `spawn_many` refuses a `RunOpts::child_key`: the engine deduplicates
        children on `(parent run, parent task run, child key)`, so one key
        shared by several children would quietly fold them into a single run.
        Call `spawn` once per child when they need different options.

 -  `DURABLE_SPAWN_MIN_ENGINE_VERSION` (`v0.85.0`) gates durable child spawns,
    above the SDK's own `MIN_ENGINE_VERSION`, and a handler that calls `spawn`
    on an older engine gets a non-retryable `Error::UnsupportedFeature` with
    nothing put on the wire. This is a deliberate departure from the official
    Go SDK, which gates the same feature at v0.80.0: on v0.80.0 the engine
    accepts `trigger_runs`, really does start the child, and acknowledges it —
    but with `workflow_run_external_id` left **empty**, so the SDK cannot say
    which run it started. Refusing is better than that silent uselessness.
    v0.85.0 is the lowest version measured filling the id in; v0.81.0 through
    v0.84.0 were not measured, so the gate sits at the verified value, as
    `IDEMPOTENCY_MIN_ENGINE_VERSION` does. A worker that registers a durable
    task on an engine below the gate logs a warning at `build` rather than
    refusing to start: whether a handler ever spawns is not knowable from its
    declaration.

 -  Fixed: the engine re-delivers a completed durable log entry on **every**
    `worker_status` announcement that still lists it, once a second, and the
    re-delivered payload comes back normalised by Postgres rather than byte
    for byte. A consumed entry now drops out of the announcement at once and
    its copies are ignored, instead of filling the unclaimed-completion buffer
    with entries nobody will ever ask for.
