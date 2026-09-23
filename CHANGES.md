hatchet-rs changelog
====================

Version 0.2.0
-------------

To be released.


Version 0.1.0
-------------

Released on September 23, 2026.

### hatchet-client

 -  A worker runs each action inside a `tracing` span named
    `hatchet.start_step_run`, as the official Go SDK's middleware does: a
    consumer span with `instrumentor`, `hatchet.tenant_id`,
    `hatchet.worker_id`, `hatchet.workflow_run_id`, `hatchet.step_run_id`,
    `hatchet.step_id`, `hatchet.action_name`, `hatchet.step_name` and
    `hatchet.retry_count`, plus `hatchet.workflow_id`,
    `hatchet.workflow_version_id`, `hatchet.parent_workflow_run_id`,
    `hatchet.child_workflow_index` and `hatchet.child_workflow_key` when the
    action has them. Durable runs get the same span. The handler runs inside
    it, and it ends with an `Ok` status, or an error status carrying the
    message when the handler fails or panics; a cancelled run's status is
    left unset. A batch is one such span for the whole batch, with
    `hatchet.action_name`, `hatchet.batch_id` and `hatchet.batch_size` (the
    last two are this SDK's own; Go defines no batch attribute). An
    engine-sent cancellation opens `hatchet.cancel_step_run` with
    `hatchet.step_run_id`, as the official Python SDK does; Go opens no span
    there. No span records a run's input, output or metadata.

 -  With the `otel` feature, a worker makes `hatchet.start_step_run` a child
    of the `traceparent` in the action's additional metadata, so a trace
    started by a trigger continues in the run. A value that is not a valid
    W3C `traceparent` (missing, not a string, empty, the wrong length,
    uppercase hex, version `ff`, an all-zero id) is ignored and the run starts
    a trace of its own. Only `traceparent` is read; a `tracestate` is left in
    the metadata as it arrived. When a `traceparent` arrives and the
    subscriber has no `tracing-opentelemetry` 0.33 layer, the worker warns
    once per process.

 -  `Context::spawn`, `Context::spawn_workflow` and `Context::run` open
    `hatchet.run_workflow` (`Context::run` holds it until the child's result)
    and `DurableContext::spawn` and `DurableContext::spawn_many` open
    `hatchet.run_workflow` and `hatchet.run_workflows`, inside the run's span,
    with `hatchet.child_workflow_run_id` once the engine has answered. With
    the `otel` feature each child's trigger carries its span's
    `traceparent`, so the child continues the parent's trace. A durable spawn
    replayed after a restart sends a new `traceparent`.

 -  `EventsClient::push` opens `hatchet.push_event` (`hatchet.event_key`, the
    key as given, before the namespace) and `EventsClient::bulk_push` one
    `hatchet.bulk_push_event` (`hatchet.num_events`), both producer spans, as
    the official Go SDK does. With the `otel` feature every pushed event
    carries its span's `traceparent` in its additional metadata, replacing a
    value the caller put there.

 -  Batch tasks. `TaskBuilder::batch_handler(BatchConfig, handler)` declares a
    task whose concurrent runs the engine **buffers** and hands to one worker as
    a single action: the handler is called once with every buffered input
    (`BatchInput<I>`, keyed by `BatchMemberId`) and answers with one output per
    input (`BatchOutput<O>`), each of which is reported separately so the runs
    behind them complete or fail independently.
    `TaskBuilder::batch_broadcast_handler` is the other shape — one value for
    the whole batch, which every buffered run receives — and which of the two
    methods was called is what sets the registration's `broadcast_output`, so
    the handler's return type and the wire can never disagree.

    `BatchConfig::max_size(n)` is required; `max_interval`, `group_key` (a CEL
    expression over each run's input, such as `"input.tenant"`, which splits the
    buffer into independent per-value batches) and `group_max_runs` are
    optional. A config the engine would read as nothing — a zero size, an
    interval that rounds down to zero milliseconds, a zero group max, a blank
    group key — is an `Error::InvalidDeclaration` at registration.

     -  A member the handler leaves out of its `BatchOutput` is reported
        **failed**, and a member whose input does not deserialize into `I` fails
        on its own without ever reaching the handler. Neither costs the other
        members their outputs. Both official SDKs instead fail the whole batch
        when a member is missing, throwing away the outputs the handler did
        produce; this SDK keeps them. Reporting something for every member is
        not a nicety: a member that is never reported was measured to stay
        `Running` until the task times out, and is never assigned again.
     -  A batch task cannot set `retries`, and cannot be an `on_failure` or
        `on_success` hook — both are refused with `Error::InvalidDeclaration`
        rather than quietly changed. Engines do honour `retries` on a batch
        task, but both official SDKs force it to zero without a word; failing a
        member with a retryable `TaskError` has the engine re-batch that member
        on its own, which is what the option was reaching for. A batch task
        cannot be durable either, which the type system already sees to.
     -  Everything batch-specific is on the `BatchInput`, not on the `Context`:
        a `START_BATCH` carries no per-run identifiers at all, so
        `Context::task_run_id`, `workflow_run_id` and `retry_count` are empty
        inside a batch handler. Use `BatchInput::items` for each member's
        workflow run, `batch_id`/`batch_key` for logs, `expected_size` for the
        engine's count and `trigger_reason` for why it flushed now.
        `batch_index` and `batch_size` are `Option` because no engine measured
        has ever set them.

 -  A worker runs an assigned `START_BATCH` as **one** run of its own, however
    many task runs it answers for: one `default` slot, one handler call, and one
    place in its ledger of runs in flight. Reports go out on
    `Dispatcher/SendBatchActionEvent` — a STARTED naming every member before the
    handler is called, and then at most two more, since one event type covers a
    whole report: the members that succeeded, with each one's own output, and
    the members that failed, with each one's message and its own
    `should_not_retry`. Whatever the handler does, every member ends up in one
    of them.

     -  A handler that returns `Err`, panics, or is handed a payload whose items
        cannot be read at all fails **every** member: nothing is known about any
        one of them, and silence would leave them all running.
     -  A cancelled batch reports no outcome for any member, exactly as a
        cancelled ordinary run reports none — the engine owns it from then on. A
        batch is booked under its `batch_id` rather than a task run id, so the
        worker is asked to stop a batch as a whole (at shutdown); one member of
        a batch that is already running cannot be cancelled on its own.

 -  `BATCH_MIN_ENGINE_VERSION` (`v0.98.0`) gates batch tasks, and a worker
    registering one on an older engine is refused by `WorkerBuilder::build` with
    `Error::UnsupportedFeature` before anything is registered. The value is
    measured over eleven tags: every engine from v0.80.0 up **accepts** the
    `batch` registration field, but v0.80.0 through v0.97.0 then ignore it and
    assign each run singly, while v0.98.0 and up buffer them into one
    `START_BATCH`. The official Python SDK writes down `v0.88.1` instead, but no
    code in that SDK reads that constant and the measurement contradicts it.
    Refusing is the point: an engine below the gate does not fail, it succeeds
    differently — every run is handed to a handler that expects a whole batch.

 -  A runnable `examples/batch.rs` triggers five runs with one `run_many` call
    and shows the handler answering all of them in a single call, in
    `crates/hatchet-client/examples/` (see its `README.md`).

 -  `Client`, `Client::from_env()` and `Client::builder()`, resolving every
    setting from an explicit call first, then a `HATCHET_CLIENT_*` environment
    variable, then a claim inside the API token. The token's payload is
    base64-decoded without verifying the signature, as the official SDKs do,
    for `sub`, `server_url` and `grpc_broadcast_address`.

 -  Namespaces: normalised to `lowercase_` and applied to workflow names, event
    keys and triggers — never to cron expressions. A namespace that already ends
    in `_` is left alone.

 -  TLS strategies `none`, `tls` and `mtls`, with the crypto provider and root
    store behind the cargo features `tls-ring` (default), `tls-aws-lc`,
    `tls-native-roots` (default) and `tls-webpki-roots`. TLS material is loaded
    at `Client::new`, so misconfiguration fails at construction.

 -  A tonic channel with the `authorization: Bearer` header, 10-second
    keepalive, and gzip in both directions; unary calls retry
    `ResourceExhausted`, `DeadlineExceeded`, `Internal` and `Unavailable` up to
    five times with full jitter and a 30-second per-attempt deadline.

 -  `Client::engine_version()` and `Client::check_engine_version()`, against
    `MIN_ENGINE_VERSION` (`v0.80.0`).

 -  `Client::runs() -> RunsClient` (a new sub-client, in the shape of
    `Client::rate_limits()`): `.cancel(ids)`, `.replay(ids)`,
    `.cancel_matching(filter)`, `.replay_matching(filter)` and
    `.details(run_id)`, all over the already-generated `v1.AdminService`
    `CancelTasks`/`ReplayTasks`/`GetRunDetails` — no new dependency and no
    REST client, unlike the official Go and Python SDKs, which cancel and
    replay over REST instead. `cancel`/`replay` take
    `impl IntoIterator<Item = impl Into<String>>`, so a `Vec<String>`, a
    `&[&str]` or an iterator of either goes in directly. An empty id list, or
    one holding a blank id, is `Error::InvalidArgument` before any call — the
    engine's own handling of an empty `external_ids` with no filter was not
    going to be a safe default to fall back on silently. The ids the engine
    echoes back are not proof a run was actually stopped or re-run: both
    supported engine versions echo unknown ids and already-finished runs
    alike, and refuse only a malformed id.

 -  `TasksFilter::new()` with `.since(..)`, `.until(..)`, `.statuses(..)`,
    `.workflow_ids(..)` and `.additional_metadata(..)` (pairs, encoded on
    the wire as `"key:value"`, the same encoding the official Python SDK's
    REST filter uses), plus `RunStatus` (`#[non_exhaustive]`, since the set
    is the engine's to grow — it already grew once, with `EVICTED`, which
    the official Python SDK still cannot decode). `cancel_matching`/
    `replay_matching` refuse a filter that has no `statuses`, `workflow_ids`
    or `additional_metadata` at all: `since`/`until` alone still match every
    run of the whole tenant in the window, so a filter that narrow would
    have canceled or replayed everything rather than nothing.

 -  `RunsClient::details(run_id) -> RunDetails`, decoded from
    `GetRunDetailsResponse` (whose `input`, `output` and
    `additional_metadata` are `bytes`, unlike the `string` a trigger
    sends):
    `RunDetails::{status, is_done, is_evicted, input::<T>(), additional_metadata::<T>(), task(&task), task_by_name, tasks()}`
    and `TaskRunDetail::{id, name, status, error, is_evicted, output::<T>()}`.
    `RunDetails::tasks()` is keyed by each task's `readable_id` field rather
    than by the response's own map key — the proto comment calls that key the
    task run's external id, but both the official Go and Python SDKs read it as
    the readable id, so the map key on the wire is not trusted here either.
    `TaskRunDetail::error()` is `None` both when nothing was recorded and when
    the engine recorded an empty error string, which was observed even on a
    task that succeeded. A run status this SDK does not know is
    `Error::UnknownRunStatus` rather than being silently rounded to `Queued`,
    which is what the official Go SDK does. An engine without `GetRunDetails`
    (its `Unimplemented` is translated rather than gated by a version check
    before every lookup) answers
    `Error::UnsupportedFeature { feature: "run details (GetRunDetails)", .. }`.

 -  **Breaking (internal only):** the crate-private `Client::runs()`
    accessor for the run-result listener is renamed to
    `Client::run_listener()`, freeing the name for the public
    `RunsClient` above. It was never public, so no downstream code is
    affected.

 -  `ClientBuilder::gzip(bool)` (default on) and
    `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` — an SDK-specific environment
    variable; the official SDKs only have Go's `DisableGzipCompression`
    configuration field, with no environment variable at all. Turning it off
    stops the client *sending* gzip-compressed requests on all four gRPC
    clients (admin, events, workflows, dispatcher); it still advertises and
    accepts gzip-compressed responses, matching the Go SDK's behaviour.
    Precedence: explicit `.gzip(..)` over the environment over the default.

 -  `Context`: the task's input, its parents' outputs (`parent_output`,
    `parent_output_by_name`), additional metadata, retry count, and the run,
    task, action and worker ids.

 -  `Context::refresh_timeout`, `release_slot`, `log` (truncated at 10,000
    characters), `put_stream` (monotonically indexed) and `upsert_labels`.

 -  `Context::is_cancelled()` / `cancelled()`, and `Context::spawn`,
    `spawn_workflow` and `run` for child runs, with the engine's `child_index`
    and `child_key` deduplication.

 -  `Context::was_skipped(&Task)` / `was_skipped_by_name(name)`, and
    `WorkflowResult::was_skipped(&Task)` / `was_skipped_by_name(name)`: whether
    a parent, or a task in a finished run, was skipped by its `skip_if`
    conditions rather than run. A task is read as skipped when the engine
    recorded `{"skipped": true}` for it — the same marker the official Go and
    Python SDKs key on — which a task whose real output happens to be exactly
    that object is, by construction, indistinguishable from.

 -  Reading a skipped parent's or task's output — `Context::parent_output`,
    `parent_output_by_name`, `WorkflowResult::output`, `output_by_name` — now
    says plainly that it was skipped, instead of a confusing serde error about
    a missing field or a generic "no output" message.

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

 -  Durable tasks. `TaskBuilder::durable_handler` declares a task whose handler
    is given a `DurableContext` instead of a `Context`, and which may pause on
    the *engine* rather than on the worker: a worker that dies while a durable
    task is waiting does not lose the wait, because the engine keeps an event
    log per task run. The task is assigned again, the handler runs **from the
    top**, and every durable step it already got through is answered at once.
    Only `durable_handler` can produce a `DurableContext`, so an ordinary
    handler cannot reach any of this by accident.

     -  `DurableContext::sleep_for`, `sleep_until`, `wait_for_event`,
        `wait_for` and `wait_for_labeled` wait on the engine. Conditions are
        the same `Condition`/`any_of` as a task's gates, so
        `wait_for(any_of([Condition::on_event("approved"), Condition::sleep(Duration::from_secs(86_400))]))`
        is "whichever comes first". Unlike a task condition, a durable event
        wait hands back what was pushed: each satisfied condition arrives as a
        `DurableEvent { key, payload }`, keyed by the condition's readable key
        and ordered by it. `wait_for_labeled` follows the official Python SDK;
        the official Go SDK has no equivalent and always sends an empty label.
     -  `DurableContext::memo(key, f)` computes a value once per task run,
        however often the handler re-runs: the engine is asked about `key`
        first, and `f` is not called at all when a value is already recorded.
        `now()` is a memo under the reserved key `__now__`, so a deadline
        computed from it does not move between attempts, and `sleep_until`
        uses it as its clock.
     -  `WorkerBuilder::durable_slots` sizes the durable slot pool, which is
        separate from `slots` and defaults to 1000 — a durable run waiting on
        the engine is not doing any work, so parked runs cannot starve the
        worker of the slots it executes ordinary tasks with. The number only
        reaches the engine when a durable task is registered; registering one
        with `durable_slots(0)` is an `Error::Config` rather than a worker the
        engine would never assign anything to.
     -  Determinism is the bargain: the handler must reach the same durable
        operations in the same order on every attempt, or the engine answers
        `Error::Nondeterminism` and the run fails **without a retry**. Do not
        branch on `invocation_count` or `retry_count`, and do not cut a durable
        wait short with `tokio::time::timeout` or a `select!` arm that goes
        elsewhere — express the alternative as a condition of the wait. A
        durable wait does end early on one thing only: the run being
        cancelled, which suppresses its report anyway.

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

 -  `Error::UnsupportedFeature` and a version gate at `WorkerBuilder::build()`:
    registering a declaration with `idempotency` against an engine reporting
    a version below `IDEMPOTENCY_MIN_ENGINE_VERSION` (`v0.107.0`, the newest
    version this SDK verified idempotency is silently ignored below — the
    exact introduction point in between was not measured) now fails clearly
    at registration, instead of registering and letting the engine quietly
    ignore the field. No gate needed for sticky, dynamic rate limits or
    `PutRateLimit`: both supported engine versions behave the same for those.

 -  First release. `hatchet-client` and `hatchet-proto` share one version
    number and are released together.

 -  The minimum supported engine is Hatchet **v0.80.0**; a worker refuses to
    start against anything older. CI runs the end-to-end suite against
    `hatchet-lite` v0.80.0 and v0.107.0.

 -  The minimum supported Rust version is **1.88**, inherited from tonic 0.14.
    Raising it is a minor-version change while this crate is pre-1.0.

 -  Fixed: a wait for a run's result could hang for as long as another run
    waited for on the same client kept going. The engine does not answer a
    newly opened result subscription until it has a result to send, and a
    run waited for in that window was not sent to the engine until then.
    This is what made `Context::run` hang in a handler whose own run was
    being waited for on the worker's client (the parent cannot finish before
    its child is reported, and the child was never subscribed to); it
    equally held back a second `Task::run` on a client already waiting for a
    run still in progress. Every wait now goes out on the subscription as
    soon as it starts.

 -  Groundwork for durable tasks: the SDK can now hold the engine's
    `v1.V1Dispatcher/DurableTask` stream open, and `Error` has gained the two
    variants a durable run can fail with. Nothing reaches them yet — declaring
    a durable task comes next — and neither is a breaking change, because
    `Error` is `#[non_exhaustive]` and code matching on it already needs a
    catch-all arm.

     -  `Error::Nondeterminism { task_run_id, invocation_count, node_id, message }`
        is the engine refusing a durable request because this attempt did not
        repeat what the last one did. A durable handler runs from the top again
        on every attempt and the engine matches each durable step against its
        event log by position, so reaching a different step — or the same steps
        in a different order — ends the run, and **retrying cannot help**: it
        is reported with `should_not_retry`. The wording of `message` comes
        from the engine and differs between supported versions, so match on the
        variant rather than on the text.
     -  `Error::DurableEntryFailed { task_run_id, invocation_count, node_id, message }`
        is a durable wait the engine ended as a failure rather than with a
        value. It could have been turned into an empty success; it is not,
        because the engine is saying the thing that was waited for went wrong.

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

 -  New `rest` cargo feature, off by default: `Client::rest()` returns a
    `hatchet_rest::RestClient` for the REST management API, built from the
    client's own configuration — the same token, tenant, namespace, server
    URL and root CA file — and cached in the client. It returns a `Result`
    because a configuration the gRPC side accepts can still be unusable for
    REST (a server URL that is not `http://` or `https://`, say).
    `hatchet_client::hatchet_rest` re-exports the crate. The `tls-*`
    features are forwarded to it, so one TLS stack is linked. Without the
    feature, `hatchet-client` links no HTTP client.

 -  `RateLimitDuration` (`Second`..`Year`) and `RateLimit::dynamic(key_expr)`
    with `.units_expr(..)`, `.limit_expr(..)` and `.duration(..)`: a rate
    limit whose key (and optionally units and allowance) is computed per run
    from a CEL expression over the input, e.g. one limit per customer.
    `.units_expr`/`.duration` also work on the existing static
    `RateLimit::new(key, units)`. The wire shape for a dynamic limit follows
    the official Python SDK, not Go: `key` carries the key expression itself
    (in addition to `key_expr`), because both supported engine versions
    (`hatchet-lite` v0.107.0 and v0.80.0) reject the Go SDK's empty `key`
    with `InvalidArgument`. A dynamic limit without `limit_expr` is
    `Error::InvalidDeclaration` — there is no stored limit to look up for a
    key nobody registered, the same rule the official Python SDK enforces
    (`RateLimit.validate_rate_limit`); the official Go SDK does not check
    it. A dynamic limit without `units_expr` is rejected too: `hatchet-lite`
    v0.107.0 registered such a task and then failed every run of it with a
    CEL syntax error. An empty static key is also `Error::InvalidDeclaration`,
    and so is a blank dynamic key expression.

 -  Reading back what `Context::put_stream` publishes, which until now had no
    reader at all. Four ways in, all `async fn -> Result<OutputStream>`:
    `RunsClient::stream(run_id)`, `RunsClient::stream_by_metadata(key, value)`,
    `RunHandle::stream()` and `WorkflowRunHandle::stream()`. `OutputStream` is
    a named type (not `impl Stream`), so it can be stored in a struct and moved
    into a task: it is `Send`, `Unpin` and `'static`, implements
    `futures_core::Stream<Item = Result<StreamChunk>>` — through the
    `tokio_stream::Stream` re-export, so **no new dependency** — and has an
    inherent `next()` for callers who would rather not import a trait.
    Dropping it closes the subscription. Opening one waits up to five seconds
    for the engine to answer and then hands the stream back still opening —
    neither supported engine sends anything on a fresh subscription until it
    has an event — and the subscription that waited is the one the stream goes
    on with, so nothing published in the meantime is lost.

    ~~~~ rust
    let mut chunks = client.runs().stream(run.id()).await?;
    while let Some(chunk) = chunks.next().await {
        print!("{}", chunk?.payload);
    }
    ~~~~

 -  `StreamChunk { run_id, task_run_id, index: Option<i64>, payload: String }`.
    `run_id` is what splits a metadata subscription that covers several runs;
    `task_run_id` is what splits two tasks of one workflow run streaming at
    once, because `put_stream` numbers chunks per task run. `index` is
    `Option` because the wire field is `optional` — both supported engines do
    fill it, with exactly the 0-based numbers `put_stream` sent, so no version
    gate was needed.

 -  Chunks are put back into `event_index` order per task run, and a hole is
    reported rather than waited out:
    `Error::StreamGap { task_run_id, expected, got }` is yielded as **one item
    of the stream** — one item per missing stretch, in the place that stretch
    would have taken — and the stream then carries on from where the engine
    is. (Adding a variant is not a breaking change — `Error` is
    `#[non_exhaustive]`.) A sequence starts at the first index that
    subscription sees, so joining a run in progress is not reported as having
    lost everything before it; an index at or below the last one delivered is
    dropped rather than handed over twice, which is what makes reconnecting
    safe. None of the three official SDKs uses `event_index` at all, so the
    ordering rules here are this SDK's own — and they are needed: a v0.107.0
    engine was observed dropping chunks silently.

 -  The subscription reconnects under the SDK's existing stream backoff, which
    is a deliberate difference from the official Go SDK (it reconnects only
    metadata subscriptions, and lets a run-id stream end at EOF). `hangup`
    ends the stream cleanly and is never followed by a reconnect — reattaching
    to a finished run would loop for ever — and what is still held is released
    before the end. A failure reconnecting cannot fix is the stream's last
    item (`Error::ResultStream`) rather than silence, which would be
    indistinguishable from a run with no output. Only `event_type == STREAM`
    is treated as a chunk, as in the official Go SDK; `resource_type` is not
    looked at, so a chunk cannot disappear if the engine labels it
    differently.

 -  **Read the stream before you trigger, if you need the first chunk.** A run
    id does not exist until the run is triggered (the engine answers `NotFound`
    for one it does not know, which `stream` reports as `Error::Grpc`), so a
    run-id subscription is opened after the run has started and can miss what
    was published in between: against v0.80.0, a subscription opened four
    seconds after the trigger began at chunk 1 and chunk 0 never arrived. The
    race-free pattern is a metadata subscription opened *first*:

    ~~~~ rust
    let mut chunks = client.runs().stream_by_metadata("job", &tag).await?;
    let run = summarise
        .run_no_wait(&client, &input, RunOpts::default().metadata("job", tag.as_str()))
        .await?;
    ~~~~

    Both halves of the pair must be non-blank (`Error::InvalidArgument`, before
    the wire); neither is checked for `':'`, unlike `TasksFilter`'s metadata,
    because these are two separate proto fields with no encoding ambiguity.

 -  `Context::put_stream` now warns what it could not refuse: a chunk goes out
    as `bytes` and comes back as `string`, so a payload that is not UTF-8
    poisons that run's whole output stream — every subscriber is ended with
    `Internal: … string field contains invalid UTF-8`, and resubscribing
    breaks on the same event. A reader sees a few reconnects (that code is
    worth retrying in general) and then one `Error::ResultStream` carrying it,
    after which the stream ends — it does not hang. The signature takes
    `impl Into<Vec<u8>>` and cannot reject it at compile time; send text.

 -  `RunHandle::cancel()` and `WorkflowRunHandle::cancel()` stop the run the
    handle names. Each is one `CancelTasks` call carrying that run id and
    nothing else — measured on both supported engine versions: a workflow run
    id cancels every task of the run that exists when the call arrives, so no
    lookup of the run's tasks is needed first. A task the engine has not
    created yet is *not* covered and will still run, so a run that fans out
    over time may need cancelling more than once. Nothing is handed back,
    because there would be nothing to check: the engine echoes the ids it was
    given, and a run that is already over — or an id that names nothing at
    all — comes back as "cancelled" too. The run's handler sees the
    cancellation as `Context::cancelled`; a waiter sees
    `Error::RunCancelled`.

 -  **breaking (behaviour, not signatures):** a run handle now holds a clone
    of the `Client` it was started from, which is what lets it cancel and
    wait on its own. No signature changes, and a `Client` is one `Arc`, so
    the cost is a reference. What changes is lifetime: a handle used to
    *borrow* the client's subscription, so once the last `Client` clone was
    dropped, `result()` failed with `Error::ResultStream` however long you
    waited. That trap is gone — a handle stays usable after the client it
    came from goes out of scope. Code that relied on the old failure (there
    is no good reason to) would now wait for the run instead. Nothing leaks:
    the client's result listener holds no `Client`, so a handle cannot make a
    reference cycle.

    Before:

    ~~~~ rust
    let handle = {
        let client = Client::builder().build()?;
        task.run_no_wait(&client, &input, RunOpts::default()).await?
    };
    // Err(Error::ResultStream(..)): the subscription went with the client.
    let output = handle.result().await;
    ~~~~

    After:

    ~~~~ rust
    let handle = {
        let client = Client::builder().build()?;
        task.run_no_wait(&client, &input, RunOpts::default()).await?
    };
    // Waits for the run, and can stop it: the handle kept the client alive.
    let output = handle.result().await?;
    ~~~~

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

 -  `RunsClient::restore_evicted(task_run_id)` asks the engine to queue an
    evicted task run again now, rather than waiting for what it was parked on
    (`Dispatcher/RestoreEvictedTask`). On v0.107.0 the engine was measured
    re-assigning the task about a second later, even with a longer sleep
    still outstanding. It takes a **task run** id — a
    `TaskRunDetail::id` from `RunsClient::details` — not a workflow run id.

    Its `bool` is the engine's `requeued` flag and is **not proof of
    anything**: both versions answer `true` unconditionally, including for a
    random UUID naming no run at all. Read `RunsClient::details` to learn what
    actually happened; an evicted task run is the one whose
    `TaskRunDetail::is_evicted` is set, and whose status stays `Running`.

 -  `StickyStrategy` (`Soft`/`Hard`), `Workflow::sticky` and
    `TaskBuilder::sticky` for a standalone task: pins a run's tasks to the
    worker that ran its first task (`CreateWorkflowVersionRequest.sticky`).
    Standalone-only on a task inside a `Workflow`, like `on_events` and
    `default_priority`. Observed against `hatchet-lite` (both supported
    engine versions): with either strategy a run's tasks landed on the same
    worker 4/4 times, against 2/4 (v0.107.0) and 0/4 (v0.80.0) with no
    strategy. `Hard` strands a run when its worker disappears — a graceful
    shutdown of the pinned worker left the run's remaining tasks never
    running, even with another worker registered and serving the same
    action — so it never falls back to another worker the way `Soft` does.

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

 -  `TaskBuilder`/`Task` for standalone tasks, with retries, exponential
    backoff, execution and schedule timeouts, CEL concurrency keys, static rate
    limits, per-task desired worker labels (`DesiredLabel`), event and cron
    triggers, cron input, and a default priority.

 -  `Workflow` for DAGs: `Workflow::task` plus `Task::parent`, with duplicate
    names, unknown parents and misplaced trigger options reported as
    `Error::InvalidDeclaration` at registration.

 -  Registration through `v1.AdminService/PutWorkflow`, with action ids
    `lower(<namespace><workflow>:<task>)`.

 -  `TaskBuilder::wait_for`, `TaskBuilder::skip_if` and
    `TaskBuilder::cancel_if`: when a task may start, when it is skipped, and
    when it is cancelled. All three accumulate — everything given to one gate
    must be satisfied — and travel as the one `CreateTaskOpts.conditions`
    field, told apart by the engine's `Action` (`QUEUE`, `SKIP`, `CANCEL`).

 -  `Condition::sleep(Duration)`, `Condition::on_event(key)`,
    `Condition::parent(&Task)` and `Condition::parent_by_name(name)`, refined
    with `expression` (CEL), `readable_key`, and — for event conditions —
    `scope` and `since`. A parent condition's expression reads the parent's
    output as `output`; an event condition's reads the event payload as
    `input`. The engine does not check CEL at registration: a bad expression
    shows up as a task that never starts.

 -  A condition still waiting is weighed against every later push of the same
    event key, not only the first: a push its `expression` rejects leaves it
    pending, and a later push that satisfies it releases the task. A sleep
    condition counts from the moment the run was triggered, not from the
    moment the engine got round to the task.

 -  `any_of([..])` and `ConditionSet` (with `and`): conditions given
    separately are ANDed, the ones inside one `any_of` are ORed, which is what
    the wire's `or_group_id` means. The ids are fresh UUID v4s minted while the
    registration request is built, so a declaration stays comparable and
    testable. A condition's `readable_data_key` — what the engine tells one
    task's conditions apart by — defaults to `sleep:<duration>`, the event key
    before namespacing, or the parent's name plus `:<expression>` when there
    is one, so that two conditions reading the same parent through different
    expressions do not collide. (The official Python SDK folds the current
    time into that key as well; it is left out here so that the same
    declaration always maps to the same request.)

 -  An event condition's key is namespaced exactly as `EventsClient::push`
    namespaces it, so `Condition::on_event("go")` is satisfied by
    `push("go", ..)` from a client with the same namespace; a key that already
    carries the namespace is left alone. The official Go SDK does not namespace
    condition keys — this follows the official Python SDK, or a namespaced
    client could never satisfy its own condition.

 -  A sleep duration is sent as whole milliseconds (`"30000ms"`), as the
    official Go SDK does, rather than the official Python SDK's `"30s"`, so
    sub-second waits survive. Both engines accept either. Short sleeps are not
    dependable: a one-second sleep condition was observed never to fire on
    v0.80.0 or v0.107.0, while a five-second one fired as expected.

 -  `cancel_if` has no equivalent in the current official Go SDK, which
    exposes only `WithWaitFor` and `WithSkipIf` (a `CancelIf` field survives
    on the deprecated `pkg/client/create` task struct); this follows the
    official Python SDK. What was measured on both engines: the condition is
    weighed while the task waits to start, and when it fired the task was
    cancelled before its handler ever ran, so the handler's
    `Context::cancelled` token never triggered either; the caller waiting on
    the run got `Error::RunFailed` with an empty message for that task.
    Whether a `cancel_if` can interrupt a handler that is *already running*
    was not measured — neither answer should be relied on.

 -  A task skipped by `skip_if` runs nothing and produces no output of its
    own: the engine records `{"skipped": true}` for it, which
    `Context::was_skipped` and `WorkflowResult::was_skipped` read. Skipping
    cascades to everything declared below the skipped task, the `on_success`
    task included, and the run still succeeds — so a handler that wants to
    tell a skip apart sits *beside* the skipped task rather than below it.

 -  The payload of the event that released a task does not reach that task.
    The official Go and Python SDKs expose it (`Context.TriggerData`,
    `Context.trigger_data`), but on both supported engines the worker was
    handed nothing beyond what a run with no conditions gets, so this SDK has
    no accessor for it rather than one that is always empty.

 -  Misuse is `Error::InvalidDeclaration` at registration, never a panic: an
    option that does not fit its kind (an expression on a sleep, a scope on a
    parent condition, `since` without `scope`), a zero-length sleep, an empty
    `any_of`, two conditions on one task sharing a readable key, a parent
    condition naming a task that is not one of that task's parents, and
    conditions on an `on_failure` task (the engine is never sent them), and a
    blank string anywhere on a condition (an event key, a parent name, a
    `readable_key`, an `expression`, a `scope`), which the engine would match
    on verbatim. A sleep shorter than one millisecond is a zero-length sleep,
    since whole milliseconds are what goes on the wire. A sleep or event
    `skip_if`/`cancel_if` must be paired with a `wait_for` *that is itself a
    sleep or an event*: the engine weighs such a condition only while the task
    waits to be queued, and a task with a parent-condition `wait_for` and an
    event `skip_if` was measured, on both supported engines, never starting
    while an otherwise identical sibling ran — so having parents, or a
    `wait_for` made only of parent conditions, does not settle it. A parent
    `skip_if`/`cancel_if` needs no pairing at all, and the `on_success` task
    may carry conditions on the leaves it is parented on.

 -  `TaskBuilder::workflow_concurrency(Concurrency)`: a concurrency limit on
    *runs of a standalone task as a workflow*, mapped to
    `CreateWorkflowVersionRequest.concurrency_arr` rather than to
    `CreateTaskOpts.concurrency` (that is still what `TaskBuilder::concurrency`
    maps to). Inside a `Workflow`, the equivalent is `Workflow::concurrency`;
    calling `workflow_concurrency` on a task that is then added to a
    `Workflow` is an `Error::InvalidDeclaration` at registration, like the
    other standalone-only options.

 -  `Concurrency::name`, `Concurrency::tenant_scoped` and
    `Concurrency::max_runs_expression`, mapped to the proto's `name`,
    `is_tenant_scoped` and `max_runs_expression` fields. A tenant-scoped entry
    without a name is an `Error::InvalidDeclaration` at registration (the
    proto marks `name` "required when is\_tenant\_scoped").
    `max_runs_expression` may be set alongside `max_runs`, matching the engine
    and the Go SDK: the expression overrides `max_runs` per group, and
    `max_runs` stays the static default.

 -  `Concurrency` now documents what a real engine does with an entry that
    sets no `strategy`: it does not queue. Observed against `hatchet-lite`
    with `max_runs(1)` and two runs sharing a key, one of the two ended as
    `Error::RunFailed` with an empty message — cancelled rather than made to
    wait. Use `ConcurrencyLimitStrategy::GroupRoundRobin` for the second run
    to wait for the first.

 -  Triggering a run opens a `tracing` span named and attributed the way the
    official Go SDK names its own: `hatchet.run_workflow` around
    `Task::run_no_wait`/`run` and `Workflow::run_no_wait`/`run` (for `run`,
    held open until the result arrives), and a single `hatchet.run_workflows`
    around `Task::run_many`/`Workflow::run_many`. They are `INFO` spans with
    `instrumentor = "hatchet"`, `hatchet.workflow_name` (the name as
    declared), `hatchet.child_workflow_run_id` once the engine has answered,
    or `hatchet.num_workflows` for a bulk trigger, and they carry the
    `otel.kind`/`otel.status_code`/`otel.status_description` fields a
    `tracing-opentelemetry` layer reads, so they are exported as producer
    spans with an `Ok` or error status. No span records a run's input or
    metadata. They need no feature.

 -  A new `otel` feature (off by default) carries the trace across the engine:
    a trigger writes its span's W3C `traceparent` (version `00`) into the
    run's additional metadata under the key `"traceparent"`, the key the
    official SDKs use, and a `run_many` writes its one span's value into every
    run. This only happens when the application's subscriber has a
    `tracing-opentelemetry` 0.33 layer (the pair built on `opentelemetry`
    0.32, which is what the feature links) and the span is enabled by the
    subscriber's filter; otherwise the metadata goes out exactly as given.
    The feature links the OpenTelemetry API only, never its SDK or an
    exporter, and no OpenTelemetry type appears in this crate's API.

     -  Behaviour change with the feature and such a layer: a `traceparent`
        the caller put in `RunOpts::metadata` is replaced by the trigger's
        own, as the official Go and Python SDKs do, and the key is visible in
        the run's metadata (and in `Context::additional_metadata` on the
        worker that runs it).

 -  Worker-initiated eviction. A durable task can declare when a run of it that
    is merely *waiting* may be handed back to the engine, so the worker's
    `durable` slot it is holding can run something else:
    `TaskBuilder::eviction_policy(EvictionPolicy::ttl(..))`, with
    `.allow_capacity_eviction(bool)` and `.priority(i32)`. The defaults are the
    official Go SDK's — fifteen minutes, capacity eviction allowed, priority
    zero (lower goes first).

    The worker looks at its waiting runs once a second and hands back at most
    one at a time: it sends `evict_invocation`, waits for the engine's
    `eviction_ack`, and only then cancels the run locally. Cancelling it is
    what frees the slot, and it is the same cancellation an engine-sent
    eviction takes — the handler wakes out of its wait and **no terminal event
    is reported**, because a run handed back belongs to the engine. The engine
    assigns the task again when what it was waiting for happens (measured at
    0.7 to 1.5 seconds after the event, on both supported engines), with
    `invocation_count` one higher, and the handler replays its durable log
    from the top. Eviction is therefore safe exactly when a replay is.

     -  Which run goes is the Go SDK's rule, behaviour for behaviour: a wait
        past its TTL first; failing that, and only when as many runs are
        waiting as the worker has durable slots, one that has been waiting at
        least ten seconds and allows capacity eviction; and among equals the
        lowest priority, then the longest wait.
     -  The TTL is measured from **entering a wait**, not from the start of the
        run: a busy run is never evicted, and a handler that waits, works and
        waits again starts the clock over. Nested waits count once, dated from
        the outermost.
     -  A durable task with no policy is never handed back, but it does count
        towards capacity pressure — it occupies a slot just the same.
     -  Nothing about a policy reaches the engine: a task carrying one
        registers byte for byte as it would without.
     -  A policy on an ordinary (non-durable) handler, or one whose TTL is
        zero, is an `Error::InvalidDeclaration` at registration rather than a
        policy that quietly never fires.
     -  There is deliberately **no** eviction at shutdown, unlike the Go SDK's
        `EvictAllWaiting`: this SDK's graceful shutdown waits for the runs in
        flight, and throwing the waiting ones off the worker would take back
        the very time the drain is there to give them. The manager stops with
        the durable stream, after the drain.
     -  Eviction needs no version gate in practice: it works on every engine
        this SDK supports, v0.80.0 included. The check exists so that a lower
        floor one day would drop the policies with a warning rather than act on
        them.

 -  `WorkerBuilder`/`Worker`: `Register` with worker labels, slot config and
    runtime info; a `ListenV2` loop that reconnects with full-jitter backoff and
    classifies stream errors; a 4-second heartbeat measured from the end of each
    beat; a slot semaphore; a cancellation token per run; panic capture;
    STARTED/COMPLETED/FAILED reporting, with `should_not_retry` for
    non-retryable failures.

 -  Graceful shutdown that waits for the runs in flight (the Python SDK's
    behaviour, not Go's): stop listening, `Unsubscribe`, keep heartbeating, wait
    up to `WorkerBuilder::shutdown_grace` (default 30 s), then cancel the
    stragglers. `Worker::run_until_shutdown()` wires that to `SIGINT`/`SIGTERM`,
    and a second signal gives up on the drain immediately.

 -  `ShutdownHandle`, for stopping a worker from anywhere.

 -  `WorkerBuilder::stream_error_drain(Duration)`: how long `Worker::run`
    gives the runs in flight to report when the engine ends the action stream
    in a way reconnecting cannot fix. Defaults to 30 seconds, the same as
    `shutdown_grace`, because it is the drain of a graceful shutdown reached
    by another route. `Duration::ZERO` restores the old behaviour.

 -  **breaking (behaviour):** a fatal stream error no longer drops the runs in
    flight without reporting them. Only the credential codes still do:
    `Unauthenticated` and `PermissionDenied` mean nothing this worker says
    would be accepted over that connection, so its runs are dropped where
    they stand and no `Unsubscribe` is attempted. Every other fatal end —
    `InvalidArgument`, `FailedPrecondition`, `NotFound`, `Unimplemented`, or
    too many unclassified failures in a row — leaves a working connection:
    the worker unsubscribes at once, keeps heartbeating so the engine does
    not give it up for dead and hand its runs to someone else, waits up to
    `stream_error_drain` for the runs to report, asks the stragglers to stop,
    and only then returns the error. Work that could have been reported was
    being thrown away in four of the six fatal cases, which is the more
    expensive of the two mistakes.

    The *classification* of stream errors is unchanged and still matches the
    official Go SDK (`pkg/client/retry/stream.go:77-79`); what differs is
    what happens after a fatal one. The Go SDK's listen loop surfaces the
    error and drops what was in flight, so this is a deliberate difference,
    in the same spirit as the graceful-shutdown one already listed.

    ~~~~ rust
    let worker = client
        .worker("mac-studio-1")
        .register(&task)
        // Long runs: give them longer than the default half-minute.
        .stream_error_drain(Duration::from_secs(120))
        .build()
        .await?;
    ~~~~

 -  `Workflow::on_failure(&Task)`: runs a task once, with the workflow's own
    input, when the workflow fails. It is not one of the workflow's tasks — it
    cannot have parents, nothing depends on it, and it maps to
    `CreateWorkflowVersionRequest.on_failure_task` rather than to `tasks` —
    but its action is registered on the worker like any other. It keeps the
    name it was declared with, where the official Go SDK renames the task to
    `on-failure` and the official Python SDK appends `-on-failure` to the
    declared name. Only a `Workflow` declares one; a standalone task cannot,
    so wrap it in a one-task workflow. Declaring it twice, giving it a parent,
    reusing a task already in the workflow, or setting standalone-only options
    on it are all `Error::InvalidDeclaration` at registration.

 -  `Context::step_run_errors()`: the failure messages of the tasks that
    already failed in this run, by task name — populated only for a task
    declared with `Workflow::on_failure`. A message a real engine sends
    JSON-string-encoded is decoded to plain text; anything else is kept
    verbatim.

 -  `Workflow::on_success(&Task)`: runs a task once, after every other task
    in the workflow has succeeded. The engine has no dedicated field for
    this, so it is registered as an ordinary task in `tasks` whose parents
    are set automatically to every leaf of the workflow (the tasks nothing
    else depends on) — the same approach the official Python SDK uses, while
    the official Go SDK has no `on_success` at all. It keeps the name it was
    declared with, where Python appends `-on-success` to it.
    Because it is an ordinary task, it can read its parents' outputs with
    `Context::parent_output`, and `WorkflowResult::output` reads its output
    like any other task's. Declaring it twice, giving it parents of its own,
    reusing a task already in the workflow or the on-failure task (names are
    compared case-insensitively), or setting standalone-only options on it
    are all `Error::InvalidDeclaration` at registration.

 -  **breaking:** `Workflow::task` now borrows the task instead of consuming
    it, matching `Task::parent`. A task handle stays usable after it is added
    to a workflow, so reading a run's output no longer needs a clone made in
    advance.

    Before:

    ~~~~ rust
    let fetch_handle = fetch.clone();
    let workflow = Workflow::new("pipeline").task(fetch);
    let total: u32 = workflow.run(&client, &input, RunOpts::default()).await?.output(&fetch_handle)?;
    ~~~~

    After:

    ~~~~ rust
    let workflow = Workflow::new("pipeline").task(&fetch);
    let total: u32 = workflow.run(&client, &input, RunOpts::default()).await?.output(&fetch)?;
    ~~~~

 -  **breaking:** a run that was cancelled now arrives as
    `Error::RunCancelled { run_id, tasks }` instead of an
    `Error::RunFailed` whose messages were all empty. Every path that waits
    for a result can return it: `Task::run`, `RunHandle::result`,
    `Workflow::run`, `WorkflowRunHandle::result` and `Context::run`. Code
    that matches on the error has to name the new variant to keep telling a
    cancellation from a failure — retrying a cancellation would undo
    someone's decision to stop the run, which is why it is no longer spelled
    as a failure.

    Before:

    ~~~~ rust
    match task.run(&client, &input, RunOpts::default()).await {
        Ok(output) => Ok(output),
        // A cancellation landed here too, as a failure with an empty message.
        Err(Error::RunFailed { run_id, errors }) => retry(&run_id, &errors),
        Err(other) => Err(other),
    }
    ~~~~

    After:

    ~~~~ rust
    match task.run(&client, &input, RunOpts::default()).await {
        Ok(output) => Ok(output),
        Err(Error::RunCancelled { run_id, tasks }) => {
            // Someone stopped it on purpose; do not start it again.
            Err(Error::RunCancelled { run_id, tasks })
        }
        Err(Error::RunFailed { run_id, errors }) => retry(&run_id, &errors),
        Err(other) => Err(other),
    }
    ~~~~

    How the two are told apart, measured on both supported engine versions
    rather than guessed: the result stream offers nothing else to go on — it
    has a single event type (`FINISHED`) and its rows carry no status field —
    so the signal is the shape of a row. A cancelled task is recorded with an
    `error` the engine never filled in *and* no output. Both halves matter,
    because cancelling by workflow run id adds a blank-error row for a task
    that had already succeeded, right next to that task's own success row: on
    "blank error" alone, a run that finished would have been reported as
    cancelled. A run that holds both a real failure and a cancelled task is
    still `Error::RunFailed`, naming only the task that really failed — that
    is the part someone has to fix, and the cancellation is usually its
    consequence. This SDK's own worker cannot produce the cancelled shape by
    failing: it sends a failure message as a JSON string, so even an empty
    one goes out as `"\"\""`.

 -  The rustdoc for `Concurrency` and `TaskBuilder::cancel_if`, which said a
    cancellation surfaces as an empty-message `RunFailed`, is corrected, and
    two things it left open are now measured. A concurrency limit with no
    `strategy` cancels the run **already under way** and lets the newcomer
    through. A `cancel_if` condition is a queuing gate, not a stop button: a
    condition that becomes true after the handler has started does not
    interrupt it, and `Context::cancelled` does not fire — for a handler that
    has to be able to stop, cancel the run.

 -  `client.rate_limits().put(key, limit, duration)`: creates or raises a
    tenant's static rate-limit allowance (v0 `WorkflowService/PutRateLimit`),
    the same call the official Python SDK exposes as
    `rate_limits().put(..)`/`aio_put(..)`. Keys are **tenant-global and not
    namespaced** — matching Python, not applying the client's configured
    namespace. A task that declares a static `RateLimit::new(key, ..)` whose
    key was never `put` fails registration with a bare `Internal` error and
    no further detail (observed against both supported engine versions); the
    SDK cannot detect this ahead of time, so `rate_limits().put(..)` must run
    before registering a worker that uses the key. `put` itself rejects a
    blank key with `Error::InvalidArgument` before making any call.

### hatchet-proto

 -  Generated prost/tonic code for the Hatchet gRPC API at **v0.107.0**,
    committed to the repository, so building needs no `protoc`. The tag is
    available at runtime as `hatchet_proto::HATCHET_VERSION`.
 -  The `server` feature additionally compiles the generated tonic server
    traits, for standing up a mock engine in tests.
 -  The minimum supported Rust version is **1.88**, inherited from tonic 0.14.
    Raising it is a minor-version change while this crate is pre-1.0.
 -  `hatchet-proto` re-exports `prost`, `prost_types` and `tonic`, and its
    public API is made of their types: **a major-version bump of any of them is
    a breaking change here**, and will come with a major bump of this crate.

### hatchet-rest

 -  New crate `hatchet-rest`, a client for Hatchet's REST management API.
    It is built around the table of the 37 REST operations the
    official Go SDK's feature clients call — `Operation::ALL`, each with its
    `Route` (`Method`, path template, `operationId`, query parameter names,
    request and response schema names, success status) — checked against
    the OpenAPI spec of Hatchet v0.107.0.
 -  `RestClient` sends requests. `RestClient::from_env()` and
    `RestClient::builder()` resolve the token, server URL, tenant and
    namespace like `hatchet-client` does (explicit settings, then the
    `HATCHET_CLIENT_*` variables, then the token's claims). Every call sends
    `Authorization: Bearer`; only a bodiless `GET` is retried — on a
    transport error or 429/502/503/504, five attempts, full-jitter backoff
    from 250 ms to 5 s, as the official Go SDK does — and an answer outside
    2xx becomes `Error::Forbidden`, `NotFound`, `NotSupportedByEngine`,
    `Api` (the engine's `APIErrors`) or `Http`.
 -  `RestClient::crons()` and `RestClient::schedules()`: `create`, `list`,
    `get` and `delete`, with `TriggerOpts` for the runs' input, metadata and
    priority. The workflow is named as declared and gets the client's
    namespace, lowercased, as `hatchet-client` registers it (the official Go
    SDK leaves the namespace off a cron's workflow; this follows Python);
    the cron expression is sent as given. Deletes accept any 2xx (the engine
    answers `204`). A cron id the engine does not know is answered with
    `500` by both supported engines, so `crons().get` reports it as
    `Error::Http`, not `Error::NotFound`.
 -  `RestClient::workflows()`: `list`, `find` (the exact registered name,
    where the engine's own name search matches substrings) and `delete`.
 -  `RestClient::filters()`: `list`, `get`, `create(FilterSpec)`,
    `update(id, FilterUpdate)` and `delete`, which returns the deleted
    filter.
 -  `RestClient::webhooks()`: `list`, `get`, `create(WebhookSpec)`,
    `update(name, WebhookUpdate)` and `delete`, all addressed by the
    webhook's name. `WebhookAuth::{basic, api_key, hmac, svix}` builds
    exactly one of the three authentication shapes the engine accepts, and
    its `Debug` output never shows the secret.
 -  `RestClient::cel().debug(CelDebugRequest)` evaluates a CEL expression
    on the engine. An expression the engine cannot evaluate is an
    `Error::Api` with status 200, because the engine answers it with 200
    and an `error` message.
 -  `RestClient::runs()`: `get` (a run with its tasks, events and shape),
    `status`, `list` (`RunListQuery`: time window, statuses, workflow ids,
    worker, metadata pairs, parent task, triggering event, payloads,
    running filter, idempotency keys, paging; `since` is always sent and
    defaults to 1970-01-01, because v0.107.0 refuses a run list without it),
    `cancel` and `replay` by ids or by a `TaskFilter` (sent once, never
    retried; a filter that narrows by no status, workflow id or metadata is
    refused with `Error::InvalidArgument`, the same rule as
    `hatchet-client`'s `TasksFilter`), `restore` and
    `branch_durable_task`. Statuses are `TaskStatus`, which has no
    `EVICTED`; eviction shows as `TaskSummary::is_evicted`.
 -  `RestClient::logs().list(task_run_id, LogListQuery)`: a task run's log
    lines, by level, text, time window, attempt and direction.
 -  `RestClient::workers()`: `list(WorkerListQuery)`, `get(id)`, `pause(id)`
    and `unpause(id)`. A `WorkerListQuery` with nothing set sends no query
    at all, since none of `worker:list`'s parameters exists on v0.80.0.
    `Worker::runtime_info` and its `language` are optional: a
    `hatchet-client` worker reports no language. `pause`/`unpause` do turn a
    worker `PAUSED`/`ACTIVE`, verified against real engines.
 -  `RestClient::metrics()`: `workflow(id, WorkflowMetricsQuery)`,
    `queue(QueueMetricsQuery)` and `task_queue()`;
    `WorkflowMetricsQuery::status` takes a `WorkflowRunStatus`. Both supported
    engines refuse `queue` as deprecated (`Error::Api`, HTTP 400); `task_queue`
    is the one that answers.
 -  `SchedulesApi::create` opens a `tracing` span named
    `hatchet.schedule_workflow`, as the official Go SDK's schedules client
    does: `instrumentor`, `hatchet.workflow_name` (the name as the caller gave
    it) and `hatchet.trigger_at` (RFC 3339), with the fields a
    `tracing-opentelemetry` layer reads for a producer span and its `Ok` or
    error status. Like Go, it adds no trace context to the scheduled run's
    metadata, and the crate links no OpenTelemetry crate.
