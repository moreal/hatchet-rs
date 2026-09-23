# hatchet-rs

Rust SDK for [Hatchet](https://hatchet.run), the self-hosted task queue and
workflow engine: declare tasks and workflows, run them on a Rust worker, and
trigger runs from anywhere.

> **Status: 0.1.0 released on crates.io (2026-09-23); pre-1.0, breaking
> changes are listed in [`CHANGES.md`](CHANGES.md).** What is here works and
> is exercised against real `hatchet-lite` engines in CI; see
> [Supported scope](#supported-scope) for what is in and what is not.
> API documentation: [`hatchet-client`](https://docs.rs/hatchet-client),
> [`hatchet-rest`](https://docs.rs/hatchet-rest),
> [`hatchet-proto`](https://docs.rs/hatchet-proto).

## Crates

| Crate | Purpose |
|---|---|
| `hatchet-client` | The SDK: configuration, task/workflow declaration, worker runtime, triggering, events |
| `hatchet-proto` | Generated prost/tonic code for the Hatchet gRPC API (committed; no `protoc` needed) |
| `hatchet-rest` | A client for the REST management API: runs, logs, crons, scheduled runs, workers, workflows, metrics, rate limits, tenant, filters, webhooks, CEL |

Written from scratch against the official Hatchet repository at v0.107.0 (its
protos and its Go, Python and TypeScript SDKs). `hatchet-proto` re-exports
`prost`, `prost_types` and `tonic`, and its public API is made of their types,
so a major-version bump of any of them is a breaking change for it.

## Requirements

- Rust **1.88** or newer (edition 2024; the MSRV comes from tonic 0.14).
- A Hatchet engine at **v0.80.0 or newer**. The worker checks this at
  `WorkerBuilder::build` and refuses to start against anything older;
  `Client::check_engine_version()` asks on its own. **Engines older than
  v0.80.0 are not supported and support for them is not planned** — the
  older wire (`Listen` v1, the legacy `slots` field, `START_GET_GROUP_KEY`)
  is deliberately left out. Some features need a newer engine still:
  durable child spawn v0.85.0 (`DURABLE_SPAWN_MIN_ENGINE_VERSION`), batch
  tasks v0.98.0 (`BATCH_MIN_ENGINE_VERSION`), idempotency v0.107.0
  (`IDEMPOTENCY_MIN_ENGINE_VERSION`); each is refused with a clear error on
  an engine below its floor.
- CI runs the real-engine integration suite against **v0.80.0** (the minimum)
  and **v0.107.0** (the baseline the protos come from), both as `hatchet-lite`
  in Docker.

## Installation

```toml
[dependencies]
hatchet-client = "0.1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`hatchet-proto` comes along as a dependency and is re-exported as
`hatchet_client::hatchet_proto`, so you rarely need to add it yourself.

For the REST management API, either add `hatchet-rest` on its own:

```toml
[dependencies]
hatchet-rest = "0.1"
```

or turn on `hatchet-client`'s `rest` feature and reach it through
`Client::rest()` (see Configuration below):

```toml
[dependencies]
hatchet-client = { version = "0.1", features = ["rest"] }
```

To track `main` instead of a published release, depend on the git repository
directly (`hatchet-client = { git = "https://github.com/moreal/hatchet-rs" }`,
same for `hatchet-rest`).

## Quick start

The worker side and the trigger side of one task, in one process. This is
[`crates/hatchet-client/examples/standalone_task.rs`](crates/hatchet-client/examples/standalone_task.rs)
verbatim, and a test in this repository keeps the two identical:

```rust
use hatchet_client::{Client, Context, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Greeting {
    name: String,
}

#[derive(Deserialize, Serialize)]
struct Greeted {
    message: String,
}

async fn greet(_ctx: Context, input: Greeting) -> Result<Greeted, hatchet_client::TaskError> {
    Ok(Greeted {
        message: format!("Hello, {}!", input.name),
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;
    let greet_task = TaskBuilder::new("greet").handler(greet);

    let worker = client
        .worker("standalone-task-example")
        .register(&greet_task)
        .build()
        .await?;
    // Take the shutdown handle before `run`, which consumes the worker; run
    // it in the background so this process can trigger work against it.
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    let result = greet_task
        .run(
            &client,
            &Greeting {
                name: "Hatchet".to_string(),
            },
            RunOpts::default(),
        )
        .await;

    // Stop the worker whether the run succeeded or not, so this process
    // always terminates on its own.
    shutdown.shutdown();
    running.await??;

    let greeted = result?;
    println!("worker returned: {}", greeted.message);
    Ok(())
}
```

Four more runnable examples — a DAG, an event trigger, a long-running task
with timeout refreshes and cancellation, and worker-label routing — live in
`crates/hatchet-client/examples/`. Its
[README](crates/hatchet-client/examples/README.md) is a walkthrough that
starts a local `hatchet-lite` engine in Docker, runs every example against it,
and cleans up; each example's expected final line is written down there.

## Configuration

`Client::from_env()` and `Client::builder()` resolve every setting the same
way: **an explicit builder call wins over the environment variable, which wins
over the claim inside the API token.**

| Variable | Builder | Meaning |
|---|---|---|
| `HATCHET_CLIENT_TOKEN` | `.token(..)` | The API token. Required; there is no fallback. |
| `HATCHET_CLIENT_HOST_PORT` | `.host_port(..)` | The engine's gRPC `host:port`. Falls back to the token's `grpc_broadcast_address`. |
| `HATCHET_CLIENT_SERVER_URL` | `.server_url(..)` | The engine's REST/UI base URL. Falls back to the token's `server_url`. |
| `HATCHET_CLIENT_TENANT_ID` | `.tenant_id(..)` | The tenant. Falls back to the token's `sub`. |
| `HATCHET_CLIENT_NAMESPACE` | `.namespace(..)` | Prefix for workflow names, event keys and triggers. Normalised to `lowercase_`. |
| `HATCHET_CLIENT_TLS_STRATEGY` | `.tls(..)` | `none`, `tls` (the default) or `mtls`. |
| `HATCHET_CLIENT_TLS_CERT_FILE` | `.tls_cert_file(..)` | Client certificate, for `mtls`. |
| `HATCHET_CLIENT_TLS_KEY_FILE` | `.tls_key_file(..)` | Client key, for `mtls`. |
| `HATCHET_CLIENT_TLS_ROOT_CA_FILE` | `.tls_root_ca_file(..)` | Root CA to trust instead of the compiled-in root store. |
| `HATCHET_CLIENT_TLS_SERVER_NAME` | `.tls_server_name(..)` | Name the server certificate is verified against. Defaults to the host of `host_port`. |
| `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` | `.gzip(..)` (note the negation) | Stops this client *sending* gzip-compressed requests; it still accepts compressed answers. Accepts `true`/`false`/`1`/`0`/`yes`/`no`/`on`/`off`. **Not an official variable** — see Differences. |

The token is a JWT whose payload the SDK base64-decodes without verifying the
signature — the same thing the official SDKs do — to read those three claims.
An empty environment variable counts as unset.

`hatchet-rest` (directly, or through `Client::rest()`) resolves the same way
from a smaller set: `HATCHET_CLIENT_TOKEN`, `HATCHET_CLIENT_SERVER_URL`,
`HATCHET_CLIENT_TENANT_ID`, `HATCHET_CLIENT_NAMESPACE` and
`HATCHET_CLIENT_TLS_ROOT_CA_FILE`. `HATCHET_CLIENT_TLS_STRATEGY` and mTLS do
not apply to it — TLS is decided by the server URL's scheme instead, as it is
for the official Go SDK's REST client. The integration test harness maps the
engine's REST port (8888) alongside its gRPC port (7077) so both clients can
reach the same `hatchet-lite` container.

## TLS features

TLS is assembled from a rustls crypto provider and a root store, each behind a
cargo feature that forwards to tonic's feature of the same name:

| Feature | Default | What it does |
|---|---|---|
| `tls-ring` | yes | *ring* as the rustls crypto provider |
| `tls-aws-lc` | no | aws-lc-rs as the crypto provider (needs a C toolchain and cmake) |
| `tls-native-roots` | yes | verify the engine against the platform's trust store |
| `tls-webpki-roots` | no | verify it against the bundled webpki roots |

With no crypto provider compiled in the crate still builds and plaintext
(`HATCHET_CLIENT_TLS_STRATEGY=none`, which is what a local `hatchet-lite`
speaks) still works; `tls` and `mtls` then fail at `Client::new` with an
`Error::Config` that names the features to enable. Native roots win when both
root stores are compiled in, and `HATCHET_CLIENT_TLS_ROOT_CA_FILE` overrides
both. CI checks `--no-default-features`, `tls-ring` alone, and
`tls-aws-lc,tls-webpki-roots`.

`hatchet-rest` has the same four features, with the same meaning, and
`hatchet-client`'s `rest` feature forwards each one to it
(`hatchet-rest?/tls-ring`, and so on), so a single feature choice links one
TLS stack for both crates. The one difference: on the REST side, with both
root-store features compiled in, `reqwest` trusts the *union* of the two
stores, where the gRPC side above has native roots win.

## Tracing

Every trigger and every run is a [`tracing`](https://docs.rs/tracing) span,
named and attributed the way the official Go SDK names its OpenTelemetry
spans:

| Span | Kind | Opened by | Attributes |
|---|---|---|---|
| `hatchet.run_workflow` | producer | `Task`/`Workflow::run` and `run_no_wait`; `Context::spawn`, `spawn_workflow` and `run`; `DurableContext::spawn` | `instrumentor`, `hatchet.workflow_name` (as declared), `hatchet.child_workflow_run_id` |
| `hatchet.run_workflows` | producer | `run_many`; `DurableContext::spawn_many` | `instrumentor`, `hatchet.workflow_name`, `hatchet.num_workflows` |
| `hatchet.start_step_run` | consumer | a worker running an action (one per batch) | `instrumentor`, `hatchet.tenant_id`, `hatchet.worker_id`, `hatchet.workflow_run_id`, `hatchet.step_run_id`, `hatchet.step_id`, `hatchet.action_name`, `hatchet.step_name`, `hatchet.retry_count`; and, when the action has them, `hatchet.workflow_id`, `hatchet.workflow_version_id`, `hatchet.parent_workflow_run_id`, `hatchet.child_workflow_index`, `hatchet.child_workflow_key` |
| `hatchet.cancel_step_run` | consumer | an engine-sent cancellation (as in Python; Go opens none) | `instrumentor`, `hatchet.step_run_id` |
| `hatchet.push_event` / `hatchet.bulk_push_event` | producer | `EventsClient::push` / `bulk_push` | `instrumentor`, `hatchet.event_key` (as given) / `hatchet.num_events` |
| `hatchet.schedule_workflow` | producer | `hatchet-rest`'s `SchedulesApi::create` | `instrumentor`, `hatchet.workflow_name`, `hatchet.trigger_at` |

A failure sets the span's status to an error carrying the message. No span
carries a run's input, output or metadata. Kind and status are the
`otel.kind`, `otel.status_code` and `otel.status_description` fields that
`tracing-opentelemetry` reads; the spans are at `INFO`.

Without any feature these are ordinary `tracing` spans: a `fmt` subscriber
prints them, and a `tracing-opentelemetry` layer on your subscriber exports
them as OpenTelemetry spans. They just do not cross the engine.

### One trace across the engine: the `otel` feature

With `otel`, a trigger writes its span's W3C trace context into the run's
additional metadata under `traceparent` — the key and format the official Go
and Python SDKs use — and a worker makes the value it finds there the parent
of the run's `hatchet.start_step_run`. A trace started by a Rust client
continues in a Go or Python worker, and the other way round.
`examples/otel.rs` shows the whole chain, printing the trace id the caller's
span carries and the trace id the worker's handler continued from it.

```rust,ignore
use opentelemetry::trace::TracerProvider as _;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
    .with_batch_exporter(your_exporter)
    .build();
tracing_subscriber::registry()
    .with(tracing_subscriber::fmt::layer())
    .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("my-service")))
    .init();
```

- This crate is built on `opentelemetry` 0.32 and `tracing-opentelemetry`
  0.33, and links neither OpenTelemetry's SDK nor an exporter. **Your
  subscriber's layer must come from that same `tracing-opentelemetry` line**:
  a layer of another line is a different type to this crate, and the trace
  silently stops at the engine (a worker says so once, in a `warn`).
- Nothing is injected when there is nothing to carry: without the feature,
  without an OpenTelemetry layer, or with the span filtered out — a filter
  that turns `hatchet_client` below `INFO` off turns propagation off with it.
  A `traceparent` you put in `RunOpts::metadata` yourself then goes through
  untouched in every one of those cases.
- When a `tracing-opentelemetry` layer is active and there is a span to
  carry, its `traceparent` **replaces** one already in the metadata — a
  caller-supplied `traceparent` is only ever overwritten by this SDK when a
  layer is installed, as the Go and Python SDKs do unconditionally.
- Only `traceparent` crosses; `tracestate` does not (neither official SDK
  carries it on a trigger). A value that is not a valid version-00
  `traceparent` is ignored by this SDK's own parser, and the handler's span
  starts a trace of its own — unless the engine has already replaced that
  value with one of its own (see below), in which case the handler continues
  whatever trace the engine started.
- A handler runs inside its run's span: `opentelemetry::Context::current()`
  and `tracing::Span::current()` both name it, and a child run it triggers is
  traced under it. A task the handler starts with `tokio::spawn` is outside
  the span unless you `instrument` it.
- `Context::additional_metadata()` shows the `traceparent` a run arrived
  with.
- **Verified against both supported engines** (`hatchet-integration-tests`,
  `otel::a_trace_runs_from_the_trigger_through_the_run_to_its_child` and
  siblings): one trace runs from the caller, through the trigger, the
  worker's run and a child it spawns; a `traceparent` pushed with an event
  continues in the run that event triggers; an engine-sent cancellation opens
  a `hatchet.cancel_step_run` span (a root span, as in the Python SDK).
- **Verified, per engine version, for a run that arrives without a valid
  `traceparent`:** v0.107.0 adds an engine `traceparent` derived from the run
  id, so a worker's spans join the engine's own
  trace even when no client started one; v0.80.0 adds nothing, and the run's
  span starts a trace of its own. This holds both for a run with **no**
  `traceparent` in its metadata and for one with a **malformed** value (for
  example a plain string that is not the W3C shape at all): on v0.107.0 the
  engine replaces the malformed value with one of its own derivation and the
  run **continues that engine-derived trace** — it is not a fresh, isolated
  root there, even though the value the client sent could not be parsed; on
  v0.80.0 the malformed value reaches the handler exactly as sent, this SDK's
  parser rejects it, and the run is a root. Measured in the P10 spike, with
  no standing test: a version-`ff`, all-zero-id or uppercase-hex value is
  kept as sent by both engines (and rejected by this SDK's parser the same
  way), and v0.107.0's engine-derived value is stable across a replay.
  v0.81–v0.106 were not measured (see `docs/plans/carryover.md`).
- **Verified against v0.107.0 only** (the durable-spawn gate,
  `DURABLE_SPAWN_MIN_ENGINE_VERSION`, already excludes v0.80.0 from durable
  spawn): a replayed durable spawn sends a new `traceparent`, but the engine
  hands back the same child the first attempt started, which keeps that
  first attempt's `traceparent` — the engine's determinism check ignores the
  metadata.
- `tracestate` is never touched by this SDK; that both engines preserve it
  was measured in the P10 spike (no standing test).
- The SDK sets up no exporter and reads no `OTEL_*` variable — neither do the
  official SDKs; configure your OpenTelemetry SDK as you would for any
  service. The official instrumentors also export to the engine's own OTLP
  collector by default; this SDK does not (Differences #13), and pointing
  your own OTLP exporter at the engine has not been tried.

## Supported scope

| Area | What is there |
|---|---|
| Configuration and connection | Token claims, `HATCHET_CLIENT_*`, namespaces, TLS (`none`/`tls`/`mtls`), a tonic channel with keepalive, gzip (switchable off) and the auth header, unary retries |
| Declaration and registration | Standalone tasks and workflows (DAGs via task parents), `on_failure` and `on_success` handlers, retries and backoff, execution and schedule timeouts, CEL concurrency keys (per task, per workflow, and on a standalone task's own workflow; named, tenant-scoped or limited by an expression), static and dynamic (CEL) rate limits, sticky workers, idempotency keys computed from a run's input (v0.107.0 and newer), per-task desired worker labels, event and cron triggers, cron input, default priority, task conditions — `wait_for`, `skip_if` and `cancel_if` over a sleep, an event or a parent's output, ANDed by default and ORed with `any_of` |
| Worker runtime | `Register` with labels, slot config and runtime info; a reconnecting `ListenV2` loop with error classification; a 4-second heartbeat; a slot semaphore; per-run cancellation; panic capture; STARTED/COMPLETED/FAILED reporting; non-retryable failures; graceful shutdown; `WorkerBuilder::stream_error_drain` for a fatal (non-credential) stream error |
| Task context | Input, parent outputs, `was_skipped`, `step_run_errors` (in an on-failure handler), additional metadata, retry count, ids; `refresh_timeout`, `release_slot`, `log`, `put_stream` (read back with `Client::runs().stream`), `upsert_labels`; spawning child runs and awaiting them |
| Durable tasks | `TaskBuilder::durable_handler` and the `DurableContext` it hands the handler: `sleep_for`, `sleep_until`, `wait_for_event`, `wait_for`/`wait_for_labeled` over the same `Condition`/`any_of` as a task's gates, `memo` and `now`, `spawn`/`spawn_many` to start deterministic child runs and await their results (`DurableRunHandle`); a reconnecting `V1Dispatcher.DurableTask` stream with a 1 Hz `worker_status`; a `durable` slot pool of its own (`WorkerBuilder::durable_slots`, 1000 by default); a diverged run reported non-retryable (`Error::Nondeterminism`); an engine-sent eviction cancelling the invocation without reporting it; worker-initiated eviction of a waiting durable invocation (`TaskBuilder::eviction_policy`, `EvictionPolicy`) and `RunsClient::restore_evicted` to requeue one directly |
| Client | `push`/`bulk_push` events; `run_no_wait`, `run` (waits for the result) and `run_many`; per-run desired worker labels; sticky child runs (`RunOpts::sticky`); `rate_limits().put` to upsert a tenant-wide rate limit; `WorkflowResult::was_skipped`; `runs().cancel`/`replay`/`cancel_matching`/`replay_matching`/`details` and `RunHandle::cancel`/`WorkflowRunHandle::cancel`; `runs().stream`/`stream_by_metadata` and `RunHandle::stream`/`WorkflowRunHandle::stream` to read a run's output chunks in order |
| Tracing | `tracing` spans named and attributed as the official SDKs' OpenTelemetry spans — `hatchet.run_workflow`/`run_workflows` (triggers and spawns), `hatchet.start_step_run` (a worker's run), `hatchet.cancel_step_run`, `hatchet.push_event`/`bulk_push_event`, and `hatchet.schedule_workflow` in `hatchet-rest`; with the `otel` feature, W3C `traceparent` propagation through a run's additional metadata, so one trace runs from a trigger through the engine to the run and its children — the same key and format as the Go and Python SDKs |
| Batch tasks | `TaskBuilder::batch_handler`/`batch_broadcast_handler` with a `BatchConfig` (`max_size`, `max_interval`, `group_key`, `group_max_runs`); the engine buffers concurrent runs and hands them to one worker as a single `START_BATCH`, answered once with a `BatchInput`/`BatchOutput` pair reported per member over `SendBatchActionEvent`; needs an engine that batches (v0.98.0 and newer) — `WorkerBuilder::build` refuses an older one |
| REST management API | `hatchet-rest` (or `hatchet-client`'s `rest` feature and `Client::rest()`): all 37 operations the official Go SDK's feature clients call — runs (get, status, list, cancel, replay, restore, durable branch), logs, crons, scheduled runs, workers (list, get, pause), workflows (list, find, delete), metrics, rate limits, tenant, filters, webhooks, CEL debug |

### REST vs gRPC

Cancel, replay, a run's details/status and restoring an evicted task each
exist on both clients: `Client::runs()` reaches them over gRPC (`v1.AdminService`,
no REST credentials or extra client needed), and `hatchet-rest`'s `RunsApi`
reaches the same operations Go's `RunsClient` uses. `Client::rate_limits().put`
(gRPC) and `hatchet-rest`'s `RateLimitsApi::list` (REST) similarly cover the
one rate-limits operation each side has. Reach for `Client::runs()`/
`rate_limits()` when a worker process or a trigger already holds a gRPC
`Client`; reach for `hatchet-rest` (or `Client::rest()`) for anything gRPC
does not expose at all — logs, crons, scheduled runs, worker
administration, workflow listing, metrics, filters, webhooks, CEL — or for
a standalone admin tool that has no reason to open a gRPC connection.

### Not yet supported / roadmap

None of these exist today, and none of them are faked:

- Durable branching over gRPC (`AdminService.BranchDurableTask`). The REST
  call the Go SDK uses is available as `hatchet_rest::RunsApi::branch_durable_task`,
  and was only ever sent for a task that is not durable (see Known
  limitations). Durable tasks themselves, deterministic child spawn from a
  durable handler and worker-initiated eviction are all supported — see the
  table above.

Engines older than v0.80.0 are **not on the roadmap** (see Requirements).

## Differences from the official Go SDK

### Intentional design differences

Thirteen, recorded in [`AGENTS.md`](AGENTS.md):

1. **Graceful shutdown waits for the runs in flight.** Go does not; Python
   does, and this SDK follows Python. A worker asked to stop leaves the action
   stream, sends `Unsubscribe`, keeps heartbeating, and waits up to
   `WorkerBuilder::shutdown_grace` (default 30 s) for its runs to finish
   before cancelling the stragglers. Verified against real engines: the
   in-flight run completed and its result reached the caller after
   `Unsubscribe`.
2. **Per-task desired worker labels.** `TaskBuilder::worker_label` exists;
   the official Go SDK's v1 task options expose them only per run (its
   deprecated v0 API had per-step labels). Verified against real engines: with the
   label requirement, runs go to the matching worker in both directions.
3. **Registered workflow names are lowercased whole.** Go and Python lowercase
   only the action id (`workflow:task`) and register the workflow name as
   declared. Triggering therefore goes through the same name function, so a
   name declared as `Agent-Run` in namespace `dev` registers *and* triggers as
   `dev_agent-run`. Verified against real engines: **workflow names are
   case-sensitive to the engine.** Registering `ns_agent-run` and
   `ns_Agent-Run` produces two different workflows (two different
   `workflow_id`s) on v0.80.0 and on v0.107.0 alike. So a Rust worker and a Go
   or Python worker share one workflow only when the name declared there is
   already all-lowercase; anything else registers a second workflow that the
   Rust side will never trigger.
4. **`on_success` follows Python, because Go has none.** The engine has no
   `on_success_task` field — `CreateWorkflowVersionRequest` carries only
   `on_failure_task`. The official Python SDK implements `on_success` as an
   ordinary task parented on every leaf of the workflow, and this SDK does
   the same. The official Go SDK has no equivalent at all, so a workflow
   using `Workflow::on_success` looks, to a Go SDK reading the registration,
   like a workflow with one more task.
5. **A fatal stream error drains the runs in flight instead of dropping
   them.** The official Go SDK's listen loop surfaces a fatal stream error
   and returns immediately, with nothing draining what was in flight
   (`pkg/client/retry/stream.go:77-79` classifies `Unauthenticated`,
   `PermissionDenied`, `InvalidArgument`, `FailedPrecondition`, `NotFound`
   and `Unimplemented` alike as stream-ending, and
   `pkg/client/stream_listen.go`'s `verdictStopError` case just `return`s the
   error). This SDK keeps that same classification and changes only what
   happens after: the credential codes (`Unauthenticated`,
   `PermissionDenied`) still drop the runs immediately, because nothing this
   worker says would be accepted over that connection anyway, but every
   other fatal end unsubscribes, keeps heartbeating, and gives the runs in
   flight up to `WorkerBuilder::stream_error_drain` (30 s by default) to
   report before returning the error — the same spirit as the graceful-
   shutdown difference above, reached by a different route.
6. **A run's output stream is reordered, deduplicated and reconnected.**
   The official SDKs hand over `event_payload` in arrival order and nothing
   else: Go's `Stream` (`pkg/client/listener.go:402-430`) filters on the
   event type, drops the `event_index` the engine sends, does not
   reconnect, and ignores `hangup`; Python's listener reads `hangup` but
   also ignores the index. This SDK puts chunks back in `event_index`
   order per task run, drops a chunk it has already delivered, reports a
   chunk that never arrived as `Error::StreamGap` rather than hiding it,
   and resubscribes under the same stream backoff the rest of the SDK
   uses. Verified against real engines: both v0.80.0 and v0.107.0 send
   `event_index` exactly as `put_stream` claimed it (0-based, no gaps, no
   reversal within a task run's own sequence), which is why
   `REORDER_BUFFER` is 1 rather than a larger guess.
7. **A chunk carries its ids.** `StreamChunk` has `run_id`, `task_run_id`
   and `index` beside the payload, where the official SDKs' stream
   callbacks receive the payload alone — without them a subscription that
   covers several runs (`stream_by_metadata`) cannot say which run said
   what.
8. **`DurableContext::spawn`'s minimum engine version is higher than Go's.**
   The official Go SDK gates a durable child spawn on `DurableEvictionSupported()`,
   which is v0.80.0 (`sdks/go/durable_child.go:37-40`, `sdks/go/engine_version.go:17`)
   — but on v0.80.0 a `trigger_runs` request is answered with
   `workflow_run_external_id` left empty, so the SDK cannot say which run it
   started (measured; see `DURABLE_SPAWN_MIN_ENGINE_VERSION`'s rustdoc). Going
   by Go's gate value here would give a Go-compatible worker a spawn it
   cannot use. This SDK gates at the oldest version measured filling the id
   in, v0.85.0, and refuses to send the request at all below it.
9. **Graceful shutdown does not evict waiting durable runs.** The official Go
   SDK's `EvictAllWaiting` (`sdks/go/internal/eviction/manager.go:207-236`)
   throws every waiting durable run off the worker as the last step of
   shutting down, so the engine can reassign them elsewhere sooner. This SDK
   does not: it is one facet of intentional difference #1 above — graceful
   shutdown here waits for the runs in flight rather than cutting them loose,
   and evicting the waiting ones at that exact moment would take back the
   time the drain exists to give them. The worker-initiated eviction manager
   stops with the durable stream, after the drain, having evicted nothing
   itself.
10. **A missing batch member fails only itself, not the whole batch.** Both
    official SDKs fail every member when the handler's returned map omits
    one: Go's `NewStandaloneBatchTask` wrapper returns an error for the whole
    call the moment one id is missing (`sdks/go/workflow.go:813-821`,
    "handler result missing entry for batch member"), and Python's runner
    raises before sending anything back to the engine
    (`sdks/python/hatchet_sdk/worker/runner/runner.py:556-569`, "must return
    a dict of outputs" / "returned outputs for unknown step run ids") —
    either way the members the handler *did* answer for lose their outputs
    too. This SDK reports the answered members' outcomes and fails only the
    member left out, because a member that is never reported is left
    `Running` by the engine until it times out (see Known limitations), and
    throwing away good outputs to make that point is worse than reporting
    them.
11. **A batch task cannot declare `retries`.** Both official SDKs silently
    force `retries` to `0` on a batch task regardless of what was asked for
    (Go's `NewStandaloneBatchTask` hardcodes `Retries: 0` in the task options
    it builds, verified by `sdks/go/batch_task_test.go:75-87`
    (`TestNewStandaloneBatchTask_RetriesOverridesAreIgnored`); Python's
    `batch` decorator does the same via `ComputedTaskParameters(retries=0,
    ...)`, `sdks/python/hatchet_sdk/runnables/workflow.py:1650`). This SDK
    refuses the declaration instead (`Error::InvalidDeclaration`) — the
    engine itself does honour a nonzero `retries` on a batch task (a failed
    member came back as a new single-item `START_BATCH`, measured against
    v0.107.0), so silently overwriting it would hide a setting that quietly
    does nothing rather than one that never had a chance to.
12. **A cron is created for the namespaced workflow name.** The official Go
    SDK's `CronsClient.Create` sends the workflow name as given
    (`sdks/go/features/crons.go:71-110`) while its `SchedulesClient.Create`
    applies the namespace (`sdks/go/features/schedules.go:68`); Python
    applies it to both (`sdks/python/hatchet_sdk/features/cron.py:120`,
    `scheduled.py`). This SDK registers every workflow under its lowercased,
    namespaced name, so `crons().create`, `schedules().create` and the
    `workflow_name` filter of `crons().list` (which Go and Python send raw,
    `sdks/python/hatchet_sdk/features/cron.py:259`) all apply
    that same rule — anything else would point a namespaced client's cron at
    a workflow that does not exist.
13. **Tracing is `tracing`, and nothing is sent to the engine's collector.**
    The Go and Python SDKs make OpenTelemetry spans directly and, by
    default, export them to the engine's own OTLP collector with the tenant
    token (`sdks/go/opentelemetry/instrumentor.go:80-117`). This SDK opens
    `tracing` spans with the same names and attributes and leaves exporting
    to your subscriber; the `otel` feature adds only the `traceparent` that
    crosses the engine, in the same key and format as theirs.

### Other user-visible behavioural differences

These are implementation choices, not design goals:

14. **Cancelling, replaying and inspecting a run go over gRPC, not REST.**
   The official Go SDK's `RunsClient.Cancel` and `.Replay` call the REST API
   (`V1TaskCancelWithBodyWithResponse`/`V1TaskReplayWithBodyWithResponse`,
   `sdks/go/features/runs.go:129-152`), and only `.GetDetails` uses gRPC
   (`sdks/go/features/runs.go:76-88`). `Client::runs()` reaches `CancelTasks`,
   `ReplayTasks` and `GetRunDetails` over the same gRPC connection as
   everything else — one fewer credential and one fewer client to configure,
   at the cost of a `TasksFilter` that is this SDK's own encoding of a wire
   message neither official SDK's gRPC path fills in (see Known
   limitations); the REST calls Go uses are in `hatchet-rest`
   (`Client::rest().runs()`) for those who want them.
15. **A cancelled run is its own error, not an empty-message failure.** Both
   official SDKs report a cancelled run through the same path as a failed
   one, with nothing distinguishing the two beyond an empty message. This
   SDK reports it as `Error::RunCancelled` instead, matched against the wire
   shape described in Known limitations rather than a status field the
   result stream does not carry.
16. **`cancel_matching`/`replay_matching` refuse a filter with no narrowing
   criterion.** Neither official SDK does this in its own validation — the
   Python SDK's `BulkCancelReplayOpts` only checks that `ids` or `filters` is
   given, not that the filter itself narrows anything
   (`sdks/python/hatchet_sdk/features/runs.py`, `validate_model`). This SDK
   additionally requires at least one of `statuses`, `workflow_ids` or
   `additional_metadata`, because `since`/`until` alone still match every run
   of the whole tenant in the window — see Known limitations.
17. **A run handle keeps its `Client` alive.** `RunHandle` and
   `WorkflowRunHandle` now hold a clone of the `Client` they were started
   from (an `Arc`, so the cost is a reference) so they can cancel and wait on
   their own; the official SDKs' equivalents are not a design this SDK is
   diverging from so much as a consequence of adding `cancel()` to the
   handle itself.
18. **A namespace that already ends in `_` is not given another one.**
   `dev_` stays `dev_`; Go turns it into `dev__`. Python and TypeScript behave
   as this SDK does.
19. **`run_many` stops at the chunk that failed** and returns the ids it
   already started as `Error::PartialBulkTrigger` (or the plain error, when
   nothing was started). Go sends every remaining chunk and joins the errors,
   which costs the positional correspondence between ids and inputs. Verified
   against real engines: on success, `run_many` pairs results with inputs by
   position.
20. **`runtime_info.language` is not sent.** The proto's SDK enum has no Rust,
   and the engine *rejects* `Register` with `UNKNOWN` (`invalid sdk: UNKNOWN`)
   — observed against a real engine during development. The SDK sends `extra = "rust"` instead,
   and omits `language_version` too.
21. **The heartbeat interval starts when a beat completes**, not when it was
   due — 4 seconds either way, and the same as Python. Go measures start to
   start, which follows a slow beat with one right behind it.
22. **An engine below v0.80.0, or one whose version string will not parse, is
   an error at worker startup** (`Error::UnsupportedEngine` /
   `Error::InvalidEngineVersion`). Go treats a version it cannot parse as
   supported.
23. **No fallback to the v1 action stream.** Stream errors are classified as
    in Go (including `Unimplemented` as fatal), with one exception: Go's action
    listener answers `Unimplemented` on `ListenV2` by falling back to the older
    `Listen` stream, while this SDK requires `ListenV2` — every supported
    engine (v0.80.0 and later) has it — and surfaces the error.
24. **An on-failure or on-success task keeps the name it was declared with.**
    All three SDKs differ here: Go overwrites the on-failure task's readable id
    with `on-failure` and its action with `<workflow>:on-failure`, Python
    appends `-on-failure` / `-on-success` to the declared name, and this SDK
    sends the name as written. So the name in `Register.actions`, in the keys
    of `Context::step_run_errors`, and in the dashboard is the one in the
    source.
25. **On-failure handlers are declared on a workflow, not on a task.**
    `Workflow::on_failure` is the only way to declare one; Go additionally lets
    a standalone task carry one (`StandaloneTask.OnFailure`). A standalone task
    that needs one becomes a one-task `Workflow`.
26. **A condition's event key carries the namespace.** The official Go SDK
    sends it exactly as written (`pkg/worker/condition/condition.go:137`); the
    official Python SDK applies the namespace
    (`sdks/python/hatchet_sdk/conditions.py`,
    `user_event_key=config.apply_namespace(self.event_key)`), and so does this
    SDK — `EventsClient::push` namespaces the keys it pushes, so without the
    same treatment a namespaced client could never satisfy its own condition.
    A key that already starts with the namespace is left alone, so another
    namespace's events can still be waited on by their full key.
27. **`cancel_if` exists, because Python has it and the current Go SDK does
    not.** `sdks/go` exposes only `WithWaitFor` and `WithSkipIf`; there is no
    `WithCancelIf` anywhere in the official repository at v0.107.0, and the
    `CancelIf` field survives only on the deprecated `pkg/client/create` task
    struct. The official Python SDK exposes all three gates, and so does this
    SDK.
28. **A sleep or event `skip_if`/`cancel_if` with no sleep or event `wait_for`
    beside it is rejected** as an `Error::InvalidDeclaration`, where both
    official SDKs accept the declaration (Python's only check over the three
    gates is that their readable keys are unique). Verified against real
    engines: the engine weighs such a condition only while the task waits to
    be queued, so a task in that shape never starts and its run never
    finishes — no error, anywhere. Having parents does not help, and neither
    does a `wait_for` made only of parent conditions, which an integration
    test pins on both versions against a control task that does run.
29. **An or-group id is minted while the registration request is built**, not
    when the condition is declared. Go and Python give each condition a fresh
    UUID at construction and overwrite it when it joins an or-group; a
    `Condition` here carries no id at all, so two identical declarations
    compare equal and what a declaration maps to can be tested by value.
30. **A parent condition's default key includes its expression.** The engine
    tells one task's conditions apart by a `readable_data_key`: Go uses the
    bare parent name, so two conditions reading the same parent collide, and
    Python appends the expression *and* the current time, so the same
    declaration never maps twice to the same request. This SDK uses the
    parent's name, plus `:<expression>` when there is one.
31. **`HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` is this SDK's own name.** The
    official Go SDK has a configuration field `DisableGzipCompression`
    (`pkg/client/client.go:153`, v1 option `WithDisableGzipCompression`) and
    no environment variable at all; Python and TypeScript have neither.
    Turning it off stops sending compressed requests and keeps accepting
    compressed answers, which is exactly what Go does (it registers the gzip
    codec unconditionally with `grpc.UseCompressor("gzip")` only skipped when
    disabled, `pkg/client/client.go:354-357`).
32. **`RunOpts::desired_worker_id` is honoured on its own.** The official
    Python SDK drops a `desired_worker_id` unless `sticky` is also set
    (`sdks/python/hatchet_sdk/clients/admin.py:388-390`); the official Go SDK
    has no explicit id at all, only `WithRunSticky`. Naming a worker here
    sends it, because an option that is silently dropped is worse than one
    that fails.
33. **`RunOpts::sticky()` from a client is an error, not a no-op** — there is
    no worker to stick to.
34. **A static rate limit's wire is Go's, not Python's.** The official
    Python SDK always sends `limit_values_expr = "-1"` and
    `duration = MINUTE` for a static limit
    (`sdks/python/hatchet_sdk/types/rate_limit.py`, `to_proto`); this SDK
    leaves both unset for `RateLimit::new`, as Go does
    (`pkg/client/admin.go:882-916`), unless `.limit_expr(..)` or
    `.duration(..)` is called explicitly.
35. **`DurableContext::wait_for_labeled` exists, because Python has it and
    the current Go SDK does not.** The official Go SDK always sends an empty
    `label` on a durable `wait_for` (`pkg/worker/context.go:1207`); the
    official Python SDK lets the caller set one, and this SDK follows Python.
    Both supported engines accept a filled label; what the dashboard does
    with it was not measured from here.
36. **A durable wait ends when its run is cancelled.** Neither official SDK
    wakes a handler parked on a durable wait when the run is cancelled or
    evicted before the wait was registered — it stands there until the worker
    drops it. This SDK fails the wait instead, so the handler returns; the
    run's terminal event is suppressed either way, so nothing is reported
    that would not have been.
37. **REST errors say what went wrong.** Go's feature clients turn every
    non-200 into one error string (`sdks/go/features/utils.go:7-19`), and
    `CronsClient.List`/`Get` return nothing at all on one
    (`crons.go:136-166`). `hatchet-rest` reports `Forbidden` (401/403),
    `NotFound` (a 404 with the engine's error body), `NotSupportedByEngine`
    (a 404 from the engine's router, or 501) and `Http` for the rest.
38. **A REST delete succeeds on any 2xx.** The spec answers cron,
    scheduled-run and workflow deletes with 204; Go's check accepts only 200
    (`crons.go:128`, `schedules.go:120`, `workflows.go:116`) — verified
    against real engines, which answer 204 as the spec says.
39. **`workflows().find` wants the exact name.** Go's `WorkflowsClient.Get`
    takes the first row of a name search (`workflows.go:48-69`), which for
    `greet` can be `greeter`.
40. **A REST cancel/replay filter must narrow.** Same rule as `TasksFilter`
    (16 above); Go sends whatever it is given.
41. **Only a bodiless `GET` is retried over REST** — this is Go's policy
    (`pkg/client/retry/rest.go:143-169`); Python's tenacity wrapper also
    retries 404 and 5xx on writes (`clients/rest/tenacity_utils.py:39-47`).

### Known limitations

- **Tracing spans are at `INFO`, so a filter that turns them off also turns
  off propagation.** A `RUST_LOG`/`EnvFilter` setting that drops
  `hatchet_client` below `INFO` (or filters out the trigger/run spans by
  name) means the trigger has no span to read a context from, and a run
  goes out with no `traceparent` this SDK added, exactly as if the `otel`
  feature were off.
- **`otel` propagation needs your subscriber's `tracing-opentelemetry` layer
  to be the same 0.33 line this SDK is built on.** A layer from a different
  `tracing-opentelemetry` version compiles (it is still a `tracing::Layer`)
  but is a different Rust type to this crate's context calls, so nothing is
  injected or continued and the trace silently stops at the engine — a
  worker logs one `warn` for the whole process the first time this happens,
  not once per run.
- **Sticky pins a run's tasks to one worker, but does not fail over.**
  `SOFT` and `HARD` both kept every task of a run on the worker that ran its
  first task (4/4 across four runs, on both v0.80.0 and v0.107.0, against a
  control that split across workers). `HARD` additionally **strands the run**
  if that worker goes away: with the worker that ran the first task shut down
  gracefully, the remaining task never started and the run never finished, on
  both versions — observed for 40 seconds, not indefinitely. `SOFT`'s
  behaviour when its worker disappears was not measured.
- **`RunOpts::desired_worker_id` on a child pinned to a worker that does not
  serve that child workflow is silently rerouted**, not an error and not a
  hang: the engine ran the child on a different worker in both directions
  (both engine versions). Naming a worker the child is not registered on is a
  silent no-op from the engine's side, even though this SDK still sends it
  (see Differences #32).
- **Idempotency keys are only enforced on v0.107.0.** This SDK refuses to
  register a workflow that uses `Idempotency` against an older engine
  (`Error::UnsupportedFeature`, gated at `IDEMPOTENCY_MIN_ENGINE_VERSION`);
  the exact engine version that introduced enforcement, somewhere between
  v0.80.0 and v0.107.0, was not measured, so the gate gives the newest
  version this SDK verified rather than the oldest one that might work.
- **A collision error carries only the existing run's id.** The engine's
  `IdempotencyCollisionError` details also have a field for the *colliding*
  run id, but it arrives empty on every collision observed, so
  `Error::IdempotencyCollision` does not expose it.
- **An idempotency collision on an event-triggered run has nowhere to
  surface.** Two events that produce the same idempotency key still produce
  one run, silently — there is no caller waiting on a `trigger` to hand an
  error back to.
- **The idempotency CEL scope is `input` and `additional_metadata`.** Both
  can be read from the expression; on v0.80.0, where idempotency is ignored,
  neither has any effect.
- **Dynamic rate limits were only measured scoping by key, not bounding
  overall throughput against a registered cap.** A `RateLimit::dynamic`
  limit held the same key back on its second run within the window and let a
  different key through, without a matching `rate_limits().put` — the engine
  accepts `limit_values_expr` without a pre-registered key. Whether a dynamic
  limit also respects a cap registered for the key it evaluates to was not
  measured.
- **A static rate-limit key must be created with `rate_limits().put` before
  registering a task that uses it.** Registering with an unregistered static
  key fails `PutWorkflow` with a bare `Internal` error (no field name, no
  detail) on both engine versions. Rate-limit keys are tenant-global, not
  namespaced.
- **`Context::release_slot` frees only this process's slot.** The engine
  accepts `ReleaseSlot` with `OK`, but on `hatchet-lite` v0.80.0 and v0.107.0
  it goes on counting the run against the worker: a queued run that needs that
  worker's last slot is not assigned until the releasing run actually ends
  (observed unassigned after 90 seconds, then started 77 ms after the run
  finished). So the local half — this process stops holding a slot for a
  handler that is only waiting — is what you can count on. This differs from
  what the Go SDK's `manual-slot-release` example implies. The integration
  test `release_slot_is_accepted_but_does_not_free_the_worker` pins the
  behaviour (re-confirmed against v0.107.0) and will fail if a future engine
  starts honouring the release.
- **Without a label requirement, runs are not spread across workers.** With
  two equally free workers and no `worker_label`, the engine sends the run to
  one of them; the SDK does nothing to balance them.
- **A task declared without `execution_timeout` was not cut off within 5
  minutes.** 70-second and 5-minute runs of such a task both ran to
  completion on both supported engine versions, with `Context::cancelled`
  never firing — so there is no default execution timeout to plan around
  within that window. Longer boundaries were not measured; this is a bounded
  observation, not a documented default.
- **Cancelling by workflow run id cancels every task of the run that exists
  when the call arrives — tasks the engine creates afterward are not
  reached.** `RunsClient::cancel`/`RunHandle::cancel` take the id
  `Task::run_no_wait`/`Workflow::run_no_wait` hand back, which works either
  as a workflow run id (cancels the whole run) or, for a single-task run, as
  that task's own run id; a run that fans out over time may need cancelling
  more than once as new tasks appear. The ids a `cancel`/`replay` call hands
  back are not proof of effect: the engine echoes the ids it accepted,
  including one that names a run already finished or an id that names
  nothing at all — only a malformed id is rejected.
- **A cancelled run's result arrives on the same stream a successful one
  does, so `result()`/`RunHandle::result()` needs no special timeout for
  it.** The engine still sends a `FINISHED` event for a cancelled run
  (observed within 25 seconds on both engines); this SDK tells it apart from
  a real failure by the shape of the rows in that event — an `error` the
  engine left as the empty string and no output — rather than by any status
  field, since the stream carries none.
- **`GetRunDetails` has no version gate.** It answered on both v0.80.0 and
  v0.107.0, so `RunsClient::details` calls it directly; the `Unimplemented`→
  `Error::UnsupportedFeature` translation that exists in case an engine ever
  removes it has no engine left in the support matrix to exercise it. The
  response's `task_runs` map key does **not** mean what
  `api-contracts/v1/workflows.proto`'s comment says (the task run's external
  id) — on both engines it was the task's readable id, matching what the
  official Go and Python SDKs actually read it as, so `RunDetails` keys and
  looks tasks up by each entry's own `readable_id` field rather than trusting
  the map key.
- **`TasksFilter`'s `since`/`until` are optional, not required, and
  `additional_metadata` is encoded as `"key:value"` pairs.** Omitting `since`
  matches runs of any age — measured identical to sending `since =
  UNIX_EPOCH` — and a filter with `since`/`until` as its only narrowing
  still matches every run of the whole tenant in that window, cancelled or
  replayed ones included; `cancel_matching`/`replay_matching` refuse such a
  filter rather than send it (see Differences #16). `statuses` must be the
  engine's own enumerator names in upper case (`RunStatus::as_str`); anything
  else, including a lowercase name or a numeric code, comes back as a bare
  `Internal` error. A `statuses` filter also matches the engine's *own*
  run-status bookkeeping, which lags behind the handler: a handler that has
  visibly started does not prove the engine's internal status row has caught
  up to `RUNNING` yet, so narrowing by `additional_metadata` is the more
  dependable choice right after triggering a run.
- **`RunsClient::replay` keeps the run's id.** A replayed run is not handed
  a new one — the same id can be waited on again for the new attempt's
  result, measured on both supported engines by triggering a run designed to
  fail once, replaying it, and observing the handler run a second time
  before the run succeeds.
- **What conditions do was measured against hatchet-lite v0.80.0 and
  v0.107.0**, by the nine `conditions::…` integration tests and by the spike
  probes that preceded them — 21 registration probes and 12 behaviour probes,
  each against both versions. The two behaved identically throughout, down to
  the wording of what they rejected, so nothing here is gated on the engine
  version. A statement below that rests on a single sighting says *observed*.
  - **The payload of the event that released a task is not delivered to it.**
    The Go SDK exposes `Context.TriggerData` and Python a `trigger_data`
    property for exactly this, but on both supported engines the `triggers`
    map a worker receives held nothing but `{"filter_payload": null}` — the
    same as a run with no conditions at all — so this SDK has no accessor for
    it. A task that needs to know what arrived has to be given it another way.
  - **Skipping cascades.** Every task declared downstream of a skipped one is
    skipped too, including the `on_success` task, which is parented on every
    leaf. The run still *succeeds*. So `Context::was_skipped` is answered
    from a task *beside* the skipped one rather than below it — the map it
    reads carries tasks of the run that the reader never declared as parents.
  - **`cancel_if` is a queuing gate, not a stop button.** When it fires before
    the task starts, the handler never runs and its `Context::cancelled`
    token never triggers; the caller waiting on the run gets
    `Error::RunCancelled` for that task (an `Error::RunFailed` with an empty
    message before P4). A condition that becomes true *after* the handler
    started does not interrupt it: measured on both supported engines, a
    task that had reported itself started ran to completion, its run
    succeeded, and `Context::cancelled` never fired. A handler that has to be
    able to stop mid-run needs an explicit cancel instead — see below.
  - **CEL expressions are not checked when the workflow is registered.** The
    engine accepted `this is not cel ((` without complaint (observed), so a
    typo is a condition that never matches, which shows up as a task that
    never starts rather than as an error.
  - **Short sleep conditions are not dependable.** A one-second sleep
    condition was observed never to fire on either version, while five
    seconds and more fired as expected. The SDK rejects only a sleep that
    rounds to zero milliseconds, which is what it would put on the wire.
- **Everything verified against a real engine was verified against
  `hatchet-lite`**, at v0.80.0 and v0.107.0. Non-lite deployments were not
  tested; slot accounting and scheduling are engine-side decisions that a
  different deployment may make differently.
- **A run's output stream does not replay past chunks.** A subscription
  only ever sees what is published after the engine registers it, so a run
  id subscription opened after the trigger can miss a handler's first
  chunks — observed on v0.80.0: subscribing 4 s after the trigger began at
  chunk 1, and chunk 0 was never delivered. Subscribing by metadata
  (`RunsClient::stream_by_metadata`) *before* triggering is the only
  race-free pattern, because it does not need a run id that only exists
  once the run has started.
- **Metadata subscription works on both supported engines.** Both v0.80.0
  and v0.107.0 deliver chunks from every run whose additional metadata
  matches, opened before any of those runs is triggered, told apart by
  `StreamChunk::run_id` — despite the official Python SDK's warning that
  streaming by additional metadata "is currently not supported on the V1
  engine" (`sdks/python/hatchet_sdk/clients/listeners/run_event_listener.py:271`),
  which does not hold for `hatchet-lite`.
- **`event_index` arrives on both engines, 0-based and exact**, matching
  what `Context::put_stream` claimed — this is why `StreamChunk::index` is
  `Some` for every stream chunk observed and `REORDER_BUFFER` is 1 rather
  than a larger, unmeasured guess. It stays `Option<i64>` because the wire
  field is `optional` and a future engine could omit it.
- **A hang-up does not mean every chunk was delivered.** A multi-task
  workflow run on v0.80.0 was observed to mark its `WorkflowRun` `COMPLETED`
  and hang up the subscription before either of its tasks had streamed
  anything at all; re-subscribing afterward delivered the missed chunks.
  This SDK never auto-reconnects after a hang-up (a fresh subscription to an
  already-finished run gets nothing, so an automatic retry there would spin
  forever) — treat a hang-up as "the engine closed this subscription", not
  as "the output is complete".
- **The engine can silently drop chunks `put_stream` accepted.** Two
  ~64 KiB chunks pushed back-to-back with no gap between them were both
  silently dropped on v0.107.0 (`put_stream` returned `Ok(())` for both;
  the subscription saw neither) — a size sweep from 64 B to 128 KiB and a
  boundary sweep around 64 KiB found no size cap, so this looks like a
  size-and-rate interaction rather than a hard limit, but the exact
  mechanism was not determined. This is exactly what `Error::StreamGap`
  exists to surface rather than hide.
- **A non-UTF-8 `put_stream` payload poisons the run's output stream.** The
  engine's `WorkflowEvent.event_payload` is a `string`, not `bytes`, so
  bytes that are not valid UTF-8 marshal to an `Internal` error on the
  subscription side (`grpc: error while marshaling: string field contains
  invalid UTF-8`) — every valid chunk before it still arrives, but the
  engine ends the subscription there without a `hangup`, and on v0.80.0 a
  later `subscribe` call can fail outright with the same error if
  unmarshalled chunks are still queued. Because that code is worth retrying
  in general (a restarting engine sends it), the SDK resubscribes — and is
  met by the same chunk each time, so after ten such ends in a row that
  delivered nothing it gives up: the reader gets one
  `Error::ResultStream` carrying that status and the stream ends. The rest
  of that run's output is unreachable either way.
  `Context::put_stream` takes `impl Into<Vec<u8>>`, so this cannot be
  refused at compile time; see its rustdoc.
- **A metadata subscription hangs up once the runs it has matched *so far*
  are all finished**, even though later runs could still match — observed
  identically on both engines. A long-lived `stream_by_metadata` therefore
  needs to re-subscribe after a hang-up to keep watching for new runs,
  rather than treating one hang-up as permanent.
- **A durable handler runs from the top on every attempt.** The engine keeps
  a log of the durable operations the previous attempt reached and matches
  this attempt's against it by position, answering the ones already recorded
  at once; reaching a different durable operation at the same position is
  `Error::Nondeterminism`, reported non-retryable. See `DurableContext`'s
  rustdoc for the full rule (never race a durable wait against `select!` or
  `tokio::time::timeout`; put anything unrepeatable behind `memo`/`now`).
- **A durable task's `sleep_for(6s)` completed, worker restart included, but
  re-assignment after a worker goes away took roughly 30 seconds** on both
  supported engines (`invocation_count` 1 → 2) — plan a restart-recovery
  budget accordingly; `Unsubscribe` (a graceful shutdown) did not bring it
  forward.
- **An evicted task run's status stays `Running`; only `is_evicted` says it
  was handed back.** The proto's own comment on `TaskRunDetail.is_evicted`
  says so (`api-contracts/v1/workflows.proto:225`, "status will be RUNNING"),
  and it holds on both supported engines — there is no `Evicted` status to
  poll for. Re-assignment after what the run was waiting for arrives was
  measured at 0.7 to 1.5 seconds on both engines; a capacity eviction (no
  wait is past its TTL, but as many runs are waiting as the worker has
  durable slots) instead waits out a 10-second floor before a candidate is
  even eligible, so the slot changes hands roughly 11.5 to 12.3 seconds after
  the run started waiting, on both engines.
- **`RunsClient::restore_evicted`'s `requeued` answer is not proof of
  anything.** Both supported engines were measured returning `true`
  unconditionally, including for a random id naming no run at all; read
  `RunsClient::details`'s `is_evicted` to learn what actually happened.
- **`DURABLE_SPAWN_MIN_ENGINE_VERSION` is the lowest version measured, not
  the lowest that could work.** v0.85.0 fills in the child run id;
  v0.81.0 through v0.84.0 were never tried, so an engine in that range is
  gated out even though it may behave the same as v0.85.0 — narrowing that
  range is left for whoever next has one of those versions to test against.
- **On v0.80.0 a failed child arrives at the parent as a success with an
  empty payload, not as a failure.** `DurableRunHandle::result` cannot tell
  that shape apart from a child that legitimately returned nothing, so it
  reports an error rather than guessing — deserialising an empty payload
  into the caller's `O` fails, which is the same outcome a real empty
  success would have to trigger anyway. `DURABLE_SPAWN_MIN_ENGINE_VERSION`
  gates spawn away from v0.80.0 for the id-emptiness reason above; this is a
  second, independent reason not to rely on failure reporting there even if
  that gate were lowered.
- **`server_evict` was never observed against a real engine**, on either
  version, across both P6's and P7's probes. The SDK handles it (it runs the
  invocation's cancellation path), but what triggers it on a real engine is
  unknown; treat `DurableContext`'s eviction handling of a server-sent
  eviction as implemented against the proto and the mock, not as measured.
- **A memo key is sent as the user's string, unhashed, and is unique per task
  run, not per workflow.** Asking for the same key twice within one attempt
  is answered from an in-process cache rather than a second request — the
  engine makes a fresh log entry per request with no dedup of its own, so a
  second request for the same key would leave the next attempt unable to
  match it.
- **`DurableContext`'s methods return `TaskError`, not `Result<T, Error>`.**
  They can only be called from inside a durable handler, whose own return
  type is already `Result<O, TaskError>`, so `?` composes directly; a
  diverged run's `Error::Nondeterminism` becomes a non-retryable `TaskError`
  and everything else (a stream that ended, an eviction, an ack that never
  arrived) becomes a retryable one.
- **A `START_BATCH` carries no per-run identifiers.** Measured on every
  engine that batches (v0.98.0 through v0.107.0): `task_run_external_id`,
  `workflow_run_id`, `job_id`, `job_run_id`, `job_name`, `task_id` and
  `task_name` all arrive as empty strings, and `retry_count` is `0`. Inside a
  batch handler, `Context::task_run_id`, `Context::workflow_run_id` and
  `Context::retry_count` are therefore always empty rather than naming some
  arbitrary member — use `BatchInput::items` for a member's own
  `workflow_run_id`. `Context::log`, `put_stream`, `refresh_timeout` and
  `release_slot` are meaningless there for the same reason (there is no
  single run behind the call) and are not refused, only documented.
- **A batch flushes on a ~1-second default even when `max_interval` is left
  unset.** Measured against v0.107.0: a batch below its `max_size` was still
  handed to the worker after about a second, with `trigger_reason` naming
  that default interval rather than the configured size. Do not read an
  unset `max_interval` as "waits until full."
- **A member omitted from a batch handler's answer is reported failed, not
  left pending.** Measured against v0.107.0: a run behind a member the
  handler never reports on stays `Running` for as long as the task's timeout
  allows (observed 148 seconds, never reassigned) rather than being retried
  or reassigned on its own — this is why the SDK reports it failed instead
  of leaving it to the engine.
- **One member of a batch cannot be cancelled on its own while the batch is
  in flight.** The worker books a whole `START_BATCH` under one ledger key
  (`batch:<batch_id>`), not one key per member, so a cancellation naming a
  single member's run id matches nothing; only cancelling the batch's own
  run (or shutting the worker down) reaches it.
- **A batch task cannot declare `retries`.** Declaring one is
  `Error::InvalidDeclaration` at registration — see Differences #11.
- **`RunsApi::branch_durable_task` was never sent for a durable task or a
  real branch/node id.** It was only observed against a non-durable task,
  where both supported engines answer `500` (`Error::Http`); the engine
  defect table below has the same finding for `v1-durable-task:branch`.
- **`RunsApi::restore` was only called on a task that was never evicted.**
  It answered `Ok(true)` on both engines there; restoring an actually
  evicted task over REST was not exercised (the gRPC equivalent,
  `RunsClient::restore_evicted`, was — see above).
- **Engine defects, identical on both supported versions.**
  `crons().get` on a missing or deleted cron id answers `500`
  (`Error::Http`) rather than `404` — `Error::NotFound` is never reached
  for a cron this way. `metrics().queue()` answers `400` "deprecated"
  (`Error::Api`) rather than the metrics it names. `metrics().workflow`
  answered `500` on every fixture tried; a successful answer from it was
  not observed. A CEL syntax error answers HTTP `200` with an error body,
  which this crate reports as `Error::Api { status: 200, .. }` rather than
  a distinct status.
- **`429` is real, and comes without `Retry-After`.** A burst of 60 back-to-
  back calls in the curl spike drew `429` for 37 of them on both supported
  `hatchet-lite` versions, never with a `Retry-After` header; the integration
  tests, which poll every 500 ms, never drew one. The retry-then-succeed path
  (`429`/`502`/`503`/`504`, `Retry-After`) is therefore verified against
  `hatchet-testkit`'s mock server only, not against a real engine.
- **`worker:list`'s `labels` query's `"key:value"` shape was not confirmed
  against a real engine.** It is sent that way by analogy with every other
  `key:value` metadata query this crate sends, but no integration test
  filtered a worker list by label.
- **REST support was only measured on v0.80.0 and v0.107.0.** Versions in
  between (v0.81.0 through v0.106.x) were not tried against any REST
  operation.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
```

The end-to-end tests in `crates/hatchet-integration-tests` drive the SDK
against a real `hatchet-lite` engine: the test binary starts `hatchet-lite`
and Postgres in Docker itself and removes them when it exits. They are all
`#[ignore = "needs Docker"]`, so the commands above need no Docker. Run them
on their own, once per supported engine:

```sh
HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
```

### End-to-end (Docker Compose)

The containerised end-to-end check in `e2e/` tests the SDK the way a user
ships it: it builds a worker made with this SDK into its own release-built
image, runs it next to `hatchet-lite` and Postgres under Docker Compose, and
checks it from a second container — over gRPC and REST, from outside the
worker process entirely. It needs Docker (Compose v2, BuildKit) and publishes
no host port, so two engine versions can run side by side. Run it once per
supported engine:

```sh
bash e2e/run.sh --engine v0.107.0
bash e2e/run.sh --engine v0.80.0
```

Each run drives eleven scenarios in order and prints a PASS/FAIL/SKIP table,
exiting non-zero on any failure:

- `worker-registered` — the worker shows up over REST as `ACTIVE` with every
  registered action, batch task included or not depending on the engine.
- `standalone-grpc` — a standalone task triggered over gRPC, awaited on its
  result handle.
- `task-log-rest` — a run's `ctx.log` line, read back over REST.
- `schedule-rest` — a run started via REST `schedules().create`.
- `dag-success` — a two-task DAG, checked by each task's own output.
- `dag-on-failure` — a DAG whose first task fails, and its `on_failure` task
  runs and sees the failure.
- `event-trigger` — a workflow started by pushing an event.
- `durable-event` — a durable task that `memo`s, then waits on an event
  pushed from the check.
- `batch` — a `max_size(3)` batch task; `SKIP`s on engines below
  `BATCH_MIN_ENGINE_VERSION` (v0.98.0), since the SDK itself refuses to
  register it there.
- `output-stream` — a task's `put_stream` chunks, read back through
  `runs().stream`.
- `cancel` — a run cancelled mid-flight, checked for `Error::RunCancelled`.

After the check, `run.sh` stops the worker with `SIGTERM` and requires a
clean shutdown before it tears the stack down. Useful flags: `--no-build`
(reuse an already-built image), `--keep` (leave the stack up for inspection),
and `E2E_FORCE_FAIL=<scenario>` (force one scenario to report failure, to
exercise the failure path). Logs from every service land in `e2e/logs/`.

Before a release, also:

```sh
cargo build -p hatchet-client --examples --locked
cargo publish --dry-run --workspace --locked
```

Repository tasks run through `cargo xtask`:

- `cargo xtask vendor-protos <tag>` — copy the protos from the official
  Hatchet repository into `api-contracts/` (never edit them by hand).
- `cargo xtask codegen` — regenerate `crates/hatchet-proto/src/gen/` from
  `api-contracts/` (never edit it by hand; a test fails if it is stale).
- `cargo xtask sync-package-files` — refresh the licence copies each
  publishable crate must carry (cargo packages only files under a crate
  root); a test fails if a copy drifts.

The design is in
[`docs/2026-09-19-hatchet-rs-design.md`](docs/2026-09-19-hatchet-rs-design.md)
and the milestone plan in
[`docs/2026-09-19-hatchet-rs-mvp.md`](docs/2026-09-19-hatchet-rs-mvp.md);
[`AGENTS.md`](AGENTS.md) is the contributor guide.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

`hatchet-proto`'s generated code is a derivative of Hatchet's protos, which
are MIT-licensed by Hatchet Technologies Inc.; the upstream notice travels
with them as `api-contracts/LICENSE`, and is packaged with that crate as
`crates/hatchet-proto/LICENSE-HATCHET`.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in this work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
