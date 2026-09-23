# AGENTS.md

Rust SDK for Hatchet (`hatchet-client`, `hatchet-proto`, and the REST
management client `hatchet-rest`, which depends on neither). Design:
`docs/2026-09-19-hatchet-rs-design.md`. Milestones: `docs/2026-09-19-hatchet-rs-mvp.md`.
Per-milestone code-level plans live in `docs/plans/`; what is deferred is in
`docs/plans/carryover.md`. User-facing docs: `README.md`, `CHANGES.md`, and
each crate's own README.

## Constraints

- Rust edition 2024, tokio, tonic + prost (same major line), `tracing`, `thiserror`, `serde`/`serde_json`.
- **Never copy code from the community Rust SDKs** (eswolinsky3241/hatchet-rust-sdk,
  jakubadamw/hatchet-rust-sdk). Reference only the official Hatchet repository at
  v0.107.0: its protos and the Go, Python, and TypeScript SDKs.
- Protos and the OpenAPI spec (`api-contracts/openapi/`) are copied unmodified
  from v0.107.0 `api-contracts/`. Generated code is committed; users must not
  need `protoc`.
- Minimum supported engine is v0.80.0; older engines get a clear error at connect time.
- Wire behaviour follows design doc §5. Intentional differences from the Go SDK:
  graceful shutdown waits for in-flight tasks (Python behaviour); per-task
  desired worker labels are supported (Go's v1 task options have them only per run); registered workflow names are
  lowercased (Go and Python lowercase only the action id), so triggers must go
  through the same name function; `Workflow::on_success` follows Python
  (an ordinary task parented on every leaf), because the wire has no
  `on_success_task` field and Go has no equivalent; a non-credential fatal
  stream error drains the runs in flight (`WorkerBuilder::stream_error_drain`,
  default 30 s) instead of dropping them, which is what Go does; a run's
  output stream (`RunsClient::stream`/`stream_by_metadata`) is reordered by
  `event_index`, deduplicated and reconnected on transient errors, where Go's
  `Stream` (`pkg/client/listener.go:402-430`) hands over arrival order as-is,
  drops the index, never reconnects and ignores `hangup`; each
  `StreamChunk` carries `run_id`/`task_run_id`/`index`, which the official
  SDKs' stream callbacks do not; `DurableContext::spawn`'s minimum engine
  version (`DURABLE_SPAWN_MIN_ENGINE_VERSION`, v0.85.0) is higher than Go's
  gate (v0.80.0), because on v0.80.0 the engine acks `trigger_runs` with the
  child's `workflow_run_external_id` left empty rather than refusing it, so
  Go's own gate value would leave a Go-compatible worker unable to use what
  it started; and graceful shutdown does not evict waiting durable runs the
  way Go's `EvictAllWaiting` does (`sdks/go/internal/eviction/manager.go:207-236`)
  — one more facet of the graceful-shutdown difference above, since evicting
  the waiting ones at that exact moment would undo what the drain is there
  to give in-flight runs; a batch handler's missing member fails only that
  member, where Go (`sdks/go/workflow.go:813-821`) and Python
  (`sdks/python/hatchet_sdk/worker/runner/runner.py:556-569`) fail the whole
  batch and throw away the outputs the handler did produce; and a batch task
  cannot declare `retries` (`Error::InvalidDeclaration`), where both official
  SDKs silently force it to `0` (`sdks/go/batch_task_test.go:75-87`,
  `sdks/python/hatchet_sdk/runnables/workflow.py:1650`); and `hatchet-rest`'s
  `crons().create` namespaces the workflow name the way Python does, where
  Go's `CronsClient.Create` does not (its `SchedulesClient.Create` does) —
  this SDK registers every workflow under its lowercased, namespaced name,
  so leaving the cron path unnamespaced would point it at a workflow that
  does not exist; and tracing is `tracing` spans named as the official SDKs'
  OpenTelemetry spans, with only the `traceparent` behind the `otel`
  feature — nothing is exported to the engine's OTLP collector, which both
  official instrumentors do by default.
- Testing note: the eviction integration tests bring up their own worker
  (separate from the other durable tests') and budget at least 30 seconds —
  capacity eviction waits out a 10-second floor before a candidate is even
  eligible, plus the manager's 1 Hz tick and the engine's own dispatch.
- Testing note: batch tasks need an engine that batches
  (`BATCH_MIN_ENGINE_VERSION`, v0.98.0) — run those integration tests only
  against v0.98.0 and newer, and trigger the runs meant to land in one batch
  with a single `Task::run_many` call, not a loop of individual triggers,
  so they actually arrive together.
- Documentation states only what the code does. Anything called "verified
  against a real engine" must have an integration test behind it; say so
  explicitly where something was *not* verified.
- License: MIT OR Apache-2.0.
- Do not publish to crates.io, change GitHub visibility, or push tags without the
  owner's approval.

## Checks (must pass at every milestone and before every commit)

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo test -p hatchet-client --test otel --locked
cargo check --workspace --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked
cargo build -p hatchet-client --examples --locked
cargo build -p hatchet-client --examples --features otel --locked
cargo build -p hatchet-rest --examples --locked
```

The examples are a separate gate on purpose: the publish dry-run below builds
only the libraries, so a broken example passes it. `hatchet-rest`'s own
example (`rest_admin`) is built the same way, alongside `hatchet-client`'s.
`examples/otel.rs` needs its feature (`required-features = ["otel"]` in
`Cargo.toml`), so the first `--examples` build skips it and the examples are
built a second time with `--features otel` to cover it.

When touching TLS, `Cargo.toml` features, or `transport.rs`, also check the
feature combinations CI checks — the one with no TLS at all included — for
both crates that have the four `tls-*` features:

```sh
for p in hatchet-client hatchet-rest; do
  for f in "--no-default-features" \
           "--no-default-features --features tls-ring" \
           "--no-default-features --features tls-aws-lc,tls-webpki-roots"; do
    cargo check -p $p $f --locked || break 2
  done
done
```

`cargo test -p hatchet-client --test otel` runs without the `otel` feature on
purpose: `--all-features` only ever runs that file with it. When touching the
`otel` feature or `src/otel/`, also check it on the default TLS, on none, and
beside `rest`, as CI does:

```sh
for f in "--features otel" \
         "--no-default-features --features otel" \
         "--features otel,rest"; do
  cargo check -p hatchet-client $f --locked || break
done
```

Release readiness (nothing is published without the owner's approval; the dry
run must end with `aborting upload due to dry run`):

```sh
cargo publish --dry-run --workspace --locked
```

`hatchet-rest` depends on no other crate of the workspace, so it can be
published before or after `hatchet-proto` and `hatchet-client`; `--workspace`
orders the other two itself.

The end-to-end tests in `crates/hatchet-integration-tests` run against a real
`hatchet-lite` engine and are all `#[ignore = "needs Docker"]`, so the commands
above need no Docker. Run them separately, once per supported engine:

```sh
HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
```

They need Docker and pull `postgres:15` and
`ghcr.io/hatchet-dev/hatchet/hatchet-lite:$HATCHET_LITE_VERSION`
(default `v0.107.0`). The whole binary shares one engine, started on the first
test and removed when the process exits; two runs may go on at once, since each
one only ever sweeps containers left by a process that is gone, or, past the
30-minute pid-recycling window, by a still-live owner (its pid may since have
been reused by an unrelated process). CI runs both versions in the
`integration` matrix job. `hatchet-integration-tests` is Unix-only (it shells
out to `libc::kill` to check whether an owner is still alive).

The containerised end-to-end check (`e2e/`, crate `hatchet-e2e`,
`publish = false`) is a third, separate gate: it builds `e2e-worker` and
`e2e-check` into one image and runs them against `hatchet-lite` under Docker
Compose. `hatchet-e2e` is never published — `cargo publish --dry-run` skips
it the same way it skips `hatchet-integration-tests` and `xtask`. Run it once
per supported engine before a release and whenever `e2e/` changes: (needs
Docker; not part of the pre-commit gate)

```sh
bash e2e/run.sh --engine v0.107.0
bash e2e/run.sh --engine v0.80.0
```

It needs Docker (Compose v2, BuildKit), publishes no host port (so it can run
beside the integration suite, and the two engine versions beside each other),
and removes its stack on exit. CI runs it in the `e2e` matrix job.
`E2E_FORCE_FAIL=<scenario>` shows the failure path. `e2e/token.sh` mints the
worker's credential file from `hatchet-admin token create`'s output: the JWT
is the line starting with `ey`, but not necessarily the *last* line —
v0.80.0 logs `cleaning up server config` after it — so a script reading
that output greps for the `ey`-prefixed line rather than taking the tail.

## Testing rules (learned the hard way — breaking one of these is how tests flake)

- **A test that pauses tokio's clock *and* talks to `MockEngine` must hold a
  `hatchet_testkit::pin_paused_clock()` guard.** Under `start_paused = true`
  the runtime jumps the fake clock to the next timer whenever it parks — which
  includes parking on a real socket — so a microsecond round trip can burn
  through the SDK's 30-second deadline and turn one RPC into a retried one.
- **A pure-timer test (no socket) must *not* hold the pin.** It only makes the
  test slow: the point of a paused clock there is that time costs nothing.
- **Wait for a condition, never for a duration.** Engine-side state:
  `MockEngine::wait_for_calls` / `wait_for_listeners` /
  `wait_for_run_subscribers` / `wait_until`. Handler-side state (the handler
  started, saw a cancellation, reached iteration 3): the handler tells the test
  over a channel it was given. `sleep` as a synchronisation device is a flake.
- **Bound every await in a test** — `tokio::time::timeout`, or a testkit
  `wait_*`, which panics after five seconds of real time. An unbounded await
  turns a bug into a hung CI job with no message.
- **Never assert on an exact id the mock invented.** The mock hands out ids and
  forgets them; assert on what the SDK *sent* (`requests_to`, `Call::message`)
  instead. See the "What the mock does not model" section of
  `hatchet-testkit`'s crate docs before concluding anything from a mock
  answer.
- **A test that needs a `tracing-opentelemetry` layer installs it with
  `tracing::subscriber::set_default`, never a global subscriber
  (`tracing_subscriber::…::init()`).** A global subscriber is process-wide
  and outlives the test; the per-thread default in `tests/otel.rs`'s
  `Recording::install()` is scoped to the current-thread `#[tokio::test]`
  that installs it, so one test's spans never leak into another's recording.
- **Integration tests take a lowercase, unique namespace per test**
  (`harness::namespace("my_test")` → `it-my-test-k3f9qz`) and their own worker
  name, because they share one engine. Uppercase would not match: the SDK
  lowercases the whole registered workflow name.
- **A sleep condition in a test is never shorter than five seconds**, and how
  long it held a task back is measured from the *trigger*, never from another
  task's arrival. A one-second sleep condition was observed never to fire on
  either supported engine, and a sibling's start is at the engine's mercy
  (0.4 s to 12 s into the same run), so a gap between two arrivals says
  nothing.
- **REST integration tests narrow every list to their own namespace, names
  or metadata tag**; the engine's crons, filters, webhooks and runs are
  shared by every test, both `hatchet-rest`'s own and every other
  integration test's.
- **A `TasksFilter::statuses` narrowing races the engine's own run-status
  bookkeeping**, which lags behind the handler: a handler that has visibly
  started (mpsc-observed) does not prove the engine's own status row has
  caught up to `RUNNING` yet. A test that needs to narrow a filter to one run
  it just triggered should use `additional_metadata` (a unique tag per test),
  not `statuses`.
- **Durable tests: sleeps and waits are never shorter than five seconds**, the
  same rule as a sleep condition above and for the same reason (a one-second
  duration was observed never to fire). **A test that needs the engine to
  re-assign a durable task gives it a restart budget of at least 120 seconds**
  — re-assignment after a worker goes away was measured at roughly 30 s on
  both supported engines, and that is a floor, not a guarantee. **Stop a
  worker under test gracefully** (`shutdown_handle().shutdown()` with a short
  `shutdown_grace`, or drop the whole `Worker`) **rather than aborting the
  task `Worker::run` runs on.** An abort leaves the durable stream alive —
  still sending `worker_status` at 1 Hz — and the handler task still parked on
  its wait, which can complete the very attempt the test means to abandon.
  Graceful shutdown drains the run, the durable wait ends with an error, and
  the terminal event is suppressed because the run was cancelled, reaching
  the engine's "task run still `RUNNING` on a worker that is gone" situation
  deterministically, in the same ~30 s the engine takes after a connection is
  simply killed.
- **The e2e check (`e2e/src/checks.rs`) follows the same rules from
  outside the worker**: every wait goes through `hatchet_e2e::wait`
  (bounded, on a condition), a durable wait's event is re-pushed no more
  often than every five seconds until the run ends (it is only seen once
  the wait is registered), and REST lists are narrowed by a tag or a
  workflow id, never by `statuses`. A scenario that does not apply to an
  engine reports `SKIP` with the reason — it never passes vacuously.

## gRPC streams

A newly opened bidirectional stream (`ListenV2`, `DurableTask`) sends no
response headers until the server has something to say — so `await`ing the
call itself can hang if nothing is queued on the request side first. Queue
the first request (`register_worker` for `DurableTask`) on the request
`mpsc` **before** awaiting the call that opens the stream, never after.

## Changelog

The changelog is managed with [Sacho](https://sacho.dev) (pinned in `mise.toml`;
config in `sacho.toml`). Never edit the unreleased region of `CHANGES.md` by
hand — it is generated from the fragments in `changes.d/`.

- A user-visible change comes with a fragment, in the same commit:
  `sacho add --section hatchet-client <topic>` (or `hatchet-proto`, or
  `hatchet-rest`), named after the change, not an issue number. Write prose
  for users, one top-level list.
- Then `sacho fmt` (formats fragments and refreshes `CHANGES.md`; if it reports
  a stale region, `sacho sync --force` first) and `sacho check`.
- A commit that touches the checked paths but changes nothing users see carries
  the trailer `Changelog: none`.
- Releasing (owner only): `sacho release --next <next-version>`, commit, tag.

## Repo tasks

Repo tasks run through `cargo xtask <subcommand>`:

- `cargo xtask vendor-protos <tag>` copies the protos and the OpenAPI spec from the official repository into `api-contracts/` (never edit them by hand); `--from <checkout>` copies from a local clone that has `<tag>` checked out instead of cloning.
- `cargo xtask codegen` regenerates `crates/hatchet-proto/src/gen/` (never edit it by hand; a test fails if it is stale).
- `cargo xtask check-rest` checks every row of `hatchet-rest`'s operation table
  (`crates/hatchet-rest/src/routes.rs`, which the xtask compiles in with
  `#[path]`, so that file must stay self-contained) against
  `api-contracts/openapi/`: method, path, operationId, query names (and that
  every required one is listed), body and response schema names, success
  status; it also follows every `$ref` in the spec. A test runs the same check,
  so `cargo test --workspace` fails on drift. When they disagree, fix the table,
  never the spec.
- `cargo xtask sync-package-files` refreshes the licence copies each publishable crate must carry
  (cargo packages only files under a crate root), from the root `LICENSE-*` and `api-contracts/LICENSE`;
  a test fails if a copy drifts.

`cargo xtask` tests also pin two documentation invariants: the quick start in
the root `README.md` and in `crates/hatchet-client/README.md` must both be
`crates/hatchet-client/examples/standalone_task.rs` minus its `//!` header, so
the code users copy is the code CI compiles.

Proto update procedure: `vendor-protos <tag>` → `codegen` → `check-rest` → all tests → commit.
When the proto tag changes, `hatchet_proto::HATCHET_VERSION` must change with it — a test checks it
against `api-contracts/VERSION`.
