//! P10 acceptance criterion 6 on a real engine: one trace from a trigger,
//! through the engine, to the run's span on a worker, and on to a child the
//! run spawned — carried across the engine only by the `traceparent` in each
//! run's additional metadata. Beside it, what the engine does when nobody
//! sends a `traceparent`, or sends a broken one, which differs per version
//! (P10 spike, conclusions (b) and (c)).
//!
//! # Why these tests are current-thread
//!
//! The spans are recorded by an in-memory exporter behind a subscriber set
//! with `tracing::subscriber::set_default`, which holds for one *thread*.
//! Every other test in this binary triggers runs on the same engine, and a
//! process-wide subscriber would put a traceparent into their metadata too.
//! So these use the default current-thread `#[tokio::test]`: the worker, the
//! client and the handlers all run on the thread the subscriber is on, and
//! nothing else in the process is traced.
//!
//! # How a trigger is kept untraced
//!
//! With the recording subscriber in place every trigger opens a
//! `hatchet.run_workflow` span and writes *its* `traceparent` into the run's
//! metadata, overwriting whatever the caller put there. The tests about an
//! engine that receives no `traceparent`, or a malformed one, therefore poll
//! the trigger under a [`NoSubscriber`] (`WithSubscriber::with_subscriber`):
//! no span, nothing written, the metadata reaches the engine exactly as the
//! caller built it — while the worker, on the same thread, still records.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use hatchet_client::{PushOpts, RunOpts, TaskBuilder, WorkerBuilder};
use opentelemetry::trace::{
    SpanId, SpanKind, Status, TraceContextExt, TraceId, TracerProvider as _,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use tracing::Instrument;
use tracing::instrument::WithSubscriber;
use tracing::subscriber::NoSubscriber;
use tracing_subscriber::layer::SubscriberExt;

use crate::harness;

/// How long the spans of a run that has already finished are given to be
/// exported. A span ends right after its run's terminal report, so this is
/// generous.
const SPAN_LIMIT: Duration = Duration::from_secs(30);
/// How long a durable task is given to start (v0.80.0 can take a dozen
/// seconds to place a first task).
const START_LIMIT: Duration = Duration::from_secs(90);
/// Re-assignment after a worker goes away (P6: ~30 s on both engines, a
/// floor rather than a guarantee).
const REASSIGN_LIMIT: Duration = Duration::from_secs(150);
/// A replayed durable parent, end to end.
const RESTART_LIMIT: Duration = Duration::from_secs(240);
/// The durable sleep the restart lands in. Never shorter than five seconds.
const SLEEP: Duration = Duration::from_secs(6);
/// Graceful shutdown grace for a worker taken down under a durable run.
const GRACE: Duration = Duration::from_secs(1);
/// Durable tests' tasks must outlive a re-assignment.
const EXECUTION_TIMEOUT: Duration = Duration::from_secs(300);
/// How long a cancellable handler waits for its cancellation at most.
const CANCEL_LIMIT: Duration = Duration::from_secs(60);

/// An OpenTelemetry pipeline on this thread, exporting into memory.
struct Recording {
    exporter: InMemorySpanExporter,
    // Held so the pipeline outlives every span the test makes.
    _provider: SdkTracerProvider,
    _guard: tracing::subscriber::DefaultGuard,
}

impl Recording {
    fn install() -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("hatchet-it"))),
        );
        Self {
            exporter,
            _provider: provider,
            _guard: guard,
        }
    }

    fn finished(&self) -> Vec<SpanData> {
        self.exporter
            .get_finished_spans()
            .expect("the in-memory exporter can be read")
    }

    fn named(&self, name: &str) -> Vec<SpanData> {
        self.finished()
            .into_iter()
            .filter(|span| span.name == name)
            .collect()
    }

    /// The finished spans named `name`, once there are at least `count`.
    async fn wait_for(&self, name: &str, count: usize) -> Vec<SpanData> {
        let found = tokio::time::timeout(SPAN_LIMIT, async {
            loop {
                let named = self.named(name);
                if named.len() >= count {
                    return named;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        found.unwrap_or_else(|_| {
            let names: Vec<String> = self.finished().iter().map(|s| s.name.to_string()).collect();
            panic!("fewer than {count} finished `{name}` spans; finished: {names:?}")
        })
    }
}

/// What a handler saw of its own trace: the OpenTelemetry context it runs
/// in, and the metadata the engine handed it.
#[derive(Debug)]
struct Seen {
    who: &'static str,
    trace_id: TraceId,
    span_id: SpanId,
    run_id: String,
    metadata: Map<String, Value>,
}

impl Seen {
    fn of(who: &'static str, ctx: &hatchet_client::Context) -> Self {
        let current = opentelemetry::Context::current();
        let span = current.span();
        let context = span.span_context();
        Self {
            who,
            trace_id: context.trace_id(),
            span_id: context.span_id(),
            run_id: ctx.workflow_run_id().to_string(),
            metadata: ctx.additional_metadata().clone(),
        }
    }

    fn traceparent(&self) -> Option<&Value> {
        self.metadata.get("traceparent")
    }
}

fn text(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|pair| pair.key.as_str() == key)
        .map(|pair| pair.value.as_str().into_owned())
}

/// The one span in `spans` whose `key` attribute is `value`.
fn only<'a>(spans: &'a [SpanData], key: &str, value: &str) -> &'a SpanData {
    let found: Vec<&SpanData> = spans
        .iter()
        .filter(|span| text(span, key).as_deref() == Some(value))
        .collect();
    assert_eq!(found.len(), 1, "exactly one span with {key} = {value}");
    found[0]
}

/// The `traceparent` a span is carried as.
fn traceparent_of(span: &SpanData) -> String {
    format!(
        "00-{}-{}-{:02x}",
        span.span_context.trace_id(),
        span.span_context.span_id(),
        span.span_context.trace_flags().to_u8()
    )
}

/// A W3C version-00 `traceparent` as the worker accepts one: four fields,
/// lowercase hex of the right lengths, neither id all zeros.
fn parse(value: &Value) -> Option<(TraceId, SpanId)> {
    let value = value.as_str()?;
    let fields: Vec<&str> = value.split('-').collect();
    let [version, trace, span, flags] = fields.as_slice() else {
        return None;
    };
    let hex = |field: &str, len: usize| {
        field.len() == len
            && field
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
    };
    if *version != "00" || !hex(trace, 32) || !hex(span, 16) || !hex(flags, 2) {
        return None;
    }
    let trace = TraceId::from_hex(trace).ok()?;
    let span = SpanId::from_hex(span).ok()?;
    (trace != TraceId::INVALID && span != SpanId::INVALID).then_some((trace, span))
}

/// `"v0.107.0"` → `(0, 107, 0)`, as `durable_extensions.rs` compares them.
fn numeric(version: &str) -> (u64, u64, u64) {
    let core = version.strip_prefix('v').unwrap_or(version);
    let core = core.split_once('-').map_or(core, |(core, _)| core);
    let mut parts = core
        .split('.')
        .map(|part| part.parse::<u64>().unwrap_or_default());
    (
        parts.next().unwrap_or_default(),
        parts.next().unwrap_or_default(),
        parts.next().unwrap_or_default(),
    )
}

/// Whether this engine writes a `traceparent` of its own into a run that
/// arrives without a valid one: v0.107.0 does, v0.80.0 does not (P10 spike,
/// conclusion (b)); the versions in between were never measured, so they
/// get `None` and only the version-independent assertions.
fn engine_adds_traceparent(engine: &harness::Engine) -> Option<bool> {
    let version = numeric(engine.version());
    if version >= (0, 107, 0) {
        Some(true)
    } else if version <= (0, 80, 0) {
        Some(false)
    } else {
        eprintln!(
            "{}: whether the engine adds a traceparent was never measured",
            engine.version()
        );
        None
    }
}

/// The run's span continues the `traceparent` the handler was handed when
/// that is a valid one, and is a new root otherwise — and either way the
/// handler runs inside the run's span.
fn assert_run_follows_its_metadata(run: &SpanData, seen: &Seen) {
    match seen.traceparent().and_then(parse) {
        Some((trace, span)) => {
            assert_eq!(run.span_context.trace_id(), trace, "the run continues it");
            assert_eq!(run.parent_span_id, span, "its parent is the one named");
            assert!(run.parent_span_is_remote);
        }
        None => {
            assert_eq!(run.parent_span_id, SpanId::INVALID, "the run is a new root");
        }
    }
    assert_eq!(seen.trace_id, run.span_context.trace_id());
    assert_eq!(
        seen.span_id,
        run.span_context.span_id(),
        "the handler is in the run's span"
    );
}

async fn started(builder: WorkerBuilder) -> harness::Running {
    let worker = harness::within(
        "registering the worker",
        builder.shutdown_grace(GRACE).build(),
    )
    .await
    .expect("the worker registers with the engine");
    harness::spawn(worker)
}

async fn next<T>(what: &str, observations: &mut mpsc::UnboundedReceiver<T>) -> T {
    harness::within(what, observations.recv())
        .await
        .expect("the handlers outlive the channel")
}

/// Criterion 6: caller → trigger → (engine) → run → child's trigger →
/// (engine) → child's run, one trace, every span the parent of the next.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_trace_runs_from_the_trigger_through_the_run_to_its_child() {
    let recording = Recording::install();
    let engine = harness::engine().await;
    let namespace = harness::namespace("otel-trace");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel::<Seen>();

    let child = TaskBuilder::<Value, Value>::new("child").handler({
        let observed = observed.clone();
        move |ctx, input: Value| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::of("child", &ctx));
                Ok(input)
            }
        }
    });
    let parent = TaskBuilder::<Value, Value>::new("parent").handler({
        let child = child.clone();
        move |ctx, _input: Value| {
            let (observed, child) = (observed.clone(), child.clone());
            async move {
                let _ = observed.send(Seen::of("parent", &ctx));
                let spawned = ctx
                    .spawn(&child, &json!({"n": 1}), RunOpts::default())
                    .await?;
                Ok(json!({"child": spawned}))
            }
        }
    });
    let running = started(
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&parent)
            .register(&child),
    )
    .await;

    let caller = tracing::info_span!("caller");
    let output = harness::within(
        "the traced parent",
        parent
            .run(&client, &json!({}), RunOpts::default())
            .instrument(caller.clone()),
    )
    .await
    .expect("the parent completes");
    drop(caller);
    let spawned = output["child"]
        .as_str()
        .expect("the parent returns its child's run id")
        .to_string();
    let first = next("a handler reporting", &mut observations).await;
    let second = next("a handler reporting", &mut observations).await;
    let (parent_seen, child_seen) = if first.who == "parent" {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(
        child_seen.run_id, spawned,
        "the child that reported is the one spawned"
    );

    let caller = recording.wait_for("caller", 1).await.remove(0);
    let triggers = recording.wait_for("hatchet.run_workflow", 2).await;
    let runs = recording.wait_for("hatchet.start_step_run", 2).await;
    let trigger = only(&triggers, "hatchet.workflow_name", "parent");
    let spawn = only(&triggers, "hatchet.workflow_name", "child");
    let parent_run = only(&runs, "hatchet.workflow_run_id", &parent_seen.run_id);
    let child_run = only(&runs, "hatchet.workflow_run_id", &spawned);

    let trace = caller.span_context.trace_id();
    assert_eq!(
        caller.parent_span_id,
        SpanId::INVALID,
        "the caller starts the trace"
    );
    for span in [trigger, spawn, parent_run, child_run] {
        assert_eq!(
            span.span_context.trace_id(),
            trace,
            "{} is in the trace",
            span.name
        );
    }
    assert_eq!(trigger.span_kind, SpanKind::Producer);
    assert_eq!(spawn.span_kind, SpanKind::Producer);
    assert_eq!(parent_run.span_kind, SpanKind::Consumer);
    assert_eq!(child_run.span_kind, SpanKind::Consumer);
    assert_eq!(
        trigger.parent_span_id,
        caller.span_context.span_id(),
        "the trigger is inside the caller's span"
    );
    assert_eq!(
        text(trigger, "hatchet.child_workflow_run_id").as_deref(),
        Some(parent_seen.run_id.as_str()),
        "the trigger names the run it started"
    );
    assert_eq!(
        parent_run.parent_span_id,
        trigger.span_context.span_id(),
        "across the engine: the run's parent is the trigger"
    );
    assert!(parent_run.parent_span_is_remote);
    assert_eq!(
        parent_seen.traceparent(),
        Some(&json!(traceparent_of(trigger))),
        "the engine handed the run the trigger's traceparent byte for byte"
    );
    assert_eq!(
        spawn.parent_span_id,
        parent_run.span_context.span_id(),
        "in process: the child's trigger is inside the run"
    );
    assert_eq!(
        text(spawn, "hatchet.child_workflow_run_id").as_deref(),
        Some(spawned.as_str())
    );
    assert_eq!(
        child_run.parent_span_id,
        spawn.span_context.span_id(),
        "across the engine again: the child's run's parent is that trigger"
    );
    assert!(child_run.parent_span_is_remote);
    assert_eq!(
        child_seen.traceparent(),
        Some(&json!(traceparent_of(spawn))),
        "the child was handed the spawn's traceparent, not its parent's"
    );
    assert_run_follows_its_metadata(parent_run, &parent_seen);
    assert_run_follows_its_metadata(child_run, &child_seen);

    running.stop().await;
}

/// A trigger that carries no `traceparent`: v0.107.0 writes one of its own
/// (derived from the run id) and the run continues *that* trace; v0.80.0
/// writes nothing and the run is a new root.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_run_triggered_without_a_traceparent_follows_the_engine() {
    let recording = Recording::install();
    let engine = harness::engine().await;
    let namespace = harness::namespace("otel-untraced");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel::<Seen>();
    let task = TaskBuilder::<Value, Value>::new("untraced").handler(move |ctx, _input: Value| {
        let observed = observed.clone();
        async move {
            let _ = observed.send(Seen::of("untraced", &ctx));
            Ok(json!(null))
        }
    });
    let running = started(
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&task),
    )
    .await;

    let handle = harness::within(
        "the untraced trigger",
        task.run_no_wait(
            &client,
            &json!({}),
            RunOpts::default().metadata("case", "untraced"),
        )
        .with_subscriber(NoSubscriber::default()),
    )
    .await
    .expect("the trigger succeeds");
    harness::within("the untraced run", handle.result())
        .await
        .expect("the run completes");
    let seen = next("the handler reporting", &mut observations).await;
    let run = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);

    assert!(
        recording.named("hatchet.run_workflow").is_empty(),
        "the trigger itself was not traced"
    );
    assert_eq!(seen.metadata.get("case"), Some(&json!("untraced")));
    match engine_adds_traceparent(engine) {
        Some(true) => {
            let value = seen
                .traceparent()
                .unwrap_or_else(|| panic!("{} adds a traceparent", engine.version()));
            assert!(
                parse(value).is_some(),
                "the engine's traceparent is valid: {value}"
            );
        }
        Some(false) => assert_eq!(
            seen.traceparent(),
            None,
            "{} adds nothing",
            engine.version()
        ),
        None => {}
    }
    eprintln!(
        "{}: an untraced trigger's run was handed {:?}",
        engine.version(),
        seen.traceparent()
    );
    assert_run_follows_its_metadata(&run, &seen);

    running.stop().await;
}

/// A malformed `traceparent` the caller put in the metadata itself: the run
/// still completes and the worker does not continue the value. v0.107.0
/// replaces it with one of its own, which the run then continues; v0.80.0
/// hands it on as sent, and the run is a new root.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_malformed_traceparent_does_not_stop_the_run() {
    let recording = Recording::install();
    let engine = harness::engine().await;
    let namespace = harness::namespace("otel-malformed");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel::<Seen>();
    let task = TaskBuilder::<Value, Value>::new("malformed").handler(move |ctx, _input: Value| {
        let observed = observed.clone();
        async move {
            let _ = observed.send(Seen::of("malformed", &ctx));
            Ok(json!({"ok": true}))
        }
    });
    let running = started(
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&task),
    )
    .await;

    let handle = harness::within(
        "the trigger with a malformed traceparent",
        task.run_no_wait(
            &client,
            &json!({}),
            RunOpts::default().metadata("traceparent", "garbage"),
        )
        .with_subscriber(NoSubscriber::default()),
    )
    .await
    .expect("the trigger is not refused");
    let output: Value = harness::within("the run", handle.result())
        .await
        .expect("the run completes");
    assert_eq!(output, json!({"ok": true}));
    let seen = next("the handler reporting", &mut observations).await;
    let run = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);

    assert!(recording.named("hatchet.run_workflow").is_empty());
    eprintln!(
        "{}: \"garbage\" reached the handler as {:?}",
        engine.version(),
        seen.traceparent()
    );
    match engine_adds_traceparent(engine) {
        Some(true) => {
            let value = seen.traceparent().expect("the engine's replacement");
            assert_ne!(value, &json!("garbage"), "the engine replaced it");
            assert!(parse(value).is_some(), "with a valid one: {value}");
        }
        Some(false) => {
            assert_eq!(
                seen.traceparent(),
                Some(&json!("garbage")),
                "handed on as sent"
            );
            assert_eq!(run.parent_span_id, SpanId::INVALID, "and ignored");
        }
        None => {}
    }
    assert_run_follows_its_metadata(&run, &seen);

    running.stop().await;
}

/// An event pushed inside a trace starts a run in that trace (spike (e)).
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_event_pushed_in_a_trace_starts_a_run_in_it() {
    let recording = Recording::install();
    let engine = harness::engine().await;
    let namespace = harness::namespace("otel-event");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel::<Seen>();
    let listener = TaskBuilder::<Value, Value>::new("listener")
        .on_events(["otel.event"])
        .handler(move |ctx, _input: Value| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::of("listener", &ctx));
                Ok(json!(null))
            }
        });
    let running = started(
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&listener),
    )
    .await;

    let caller = tracing::info_span!("caller");
    harness::within(
        "pushing the event",
        client
            .events()
            .push("otel.event", &json!({}), PushOpts::default())
            .instrument(caller.clone()),
    )
    .await
    .expect("the push succeeds");
    drop(caller);
    let seen = next("the event-triggered run", &mut observations).await;

    let caller = recording.wait_for("caller", 1).await.remove(0);
    let push = recording.wait_for("hatchet.push_event", 1).await.remove(0);
    let run = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);
    let trace = caller.span_context.trace_id();
    assert_eq!(push.span_kind, SpanKind::Producer);
    assert_eq!(push.span_context.trace_id(), trace);
    assert_eq!(push.parent_span_id, caller.span_context.span_id());
    assert_eq!(
        text(&push, "hatchet.event_key").as_deref(),
        Some("otel.event")
    );
    assert_eq!(
        run.span_context.trace_id(),
        trace,
        "the run is in the caller's trace"
    );
    assert_eq!(
        run.parent_span_id,
        push.span_context.span_id(),
        "under the push"
    );
    assert!(run.parent_span_is_remote);
    assert_eq!(seen.traceparent(), Some(&json!(traceparent_of(&push))));
    assert_run_follows_its_metadata(&run, &seen);

    running.stop().await;
}

/// An engine-sent cancellation of a running task opens
/// `hatchet.cancel_step_run` on the worker, naming the task run.
#[tokio::test]
#[ignore = "needs Docker"]
async fn cancelling_a_running_task_opens_a_cancel_span() {
    let recording = Recording::install();
    let engine = harness::engine().await;
    let namespace = harness::namespace("otel-cancel");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel::<(String, bool)>();
    let task =
        TaskBuilder::<Value, Value>::new("cancellable").handler(move |ctx, _input: Value| {
            let observed = observed.clone();
            async move {
                let _ = observed.send((ctx.task_run_id().to_string(), false));
                let cancelled = tokio::time::timeout(CANCEL_LIMIT, ctx.cancelled())
                    .await
                    .is_ok();
                let _ = observed.send((ctx.task_run_id().to_string(), cancelled));
                Ok(json!(null))
            }
        });
    let running = started(
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&task),
    )
    .await;

    let handle = harness::within(
        "triggering the task",
        task.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");
    let (task_run, _) = next("the handler starting", &mut observations).await;
    harness::within("cancelling the run", handle.cancel())
        .await
        .expect("the cancel is accepted");
    let (_, cancelled) = harness::within_for(
        "the handler seeing its cancellation",
        CANCEL_LIMIT + Duration::from_secs(5),
        observations.recv(),
    )
    .await
    .expect("the handler outlives the channel");
    assert!(cancelled, "the handler was told to stop");

    let cancel = recording
        .wait_for("hatchet.cancel_step_run", 1)
        .await
        .remove(0);
    assert_eq!(cancel.span_kind, SpanKind::Consumer);
    assert_eq!(text(&cancel, "instrumentor").as_deref(), Some("hatchet"));
    assert_eq!(
        text(&cancel, "hatchet.step_run_id").as_deref(),
        Some(task_run.as_str())
    );
    let run = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);
    assert_eq!(
        text(&run, "hatchet.step_run_id").as_deref(),
        Some(task_run.as_str())
    );
    assert_eq!(
        run.status,
        Status::Unset,
        "a cancelled run is neither Ok nor Error"
    );

    running.stop().await;
}

/// Spike (f): a replayed durable spawn opens a spawn span of its own and so
/// sends a `traceparent` of its own, yet is handed the child the first
/// attempt started — and that child keeps the *first* attempt's
/// `traceparent`, so its run span hangs under the first attempt's spawn.
/// Engines below `DURABLE_SPAWN_MIN_ENGINE_VERSION` cannot spawn from a
/// durable task at all (v0.80.0 among them) and skip this test.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replayed_durable_spawn_keeps_the_first_attempts_trace_in_the_child() {
    let recording = Recording::install();
    let engine = harness::engine().await;
    if numeric(engine.version()) < numeric(hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION) {
        eprintln!("skipping the traced durable replay on {}", engine.version());
        return;
    }
    let namespace = harness::namespace("otel-durable-replay");
    let client = engine.client(&namespace);
    let (spawns_seen, mut spawn_observations) = mpsc::unbounded_channel::<(i32, String)>();
    let (child_seen, mut child_observations) = mpsc::unbounded_channel::<Seen>();
    let ran = Arc::new(AtomicUsize::new(0));

    let child = TaskBuilder::<Value, Value>::new("child")
        .execution_timeout(EXECUTION_TIMEOUT)
        .handler({
            let ran = Arc::clone(&ran);
            move |ctx, input: Value| {
                ran.fetch_add(1, Ordering::SeqCst);
                let child_seen = child_seen.clone();
                async move {
                    let _ = child_seen.send(Seen::of("child", &ctx));
                    Ok(input)
                }
            }
        });
    let parent = TaskBuilder::<Value, Value>::new("parent")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler({
            let child = child.clone();
            move |ctx, _input| {
                let (child, spawns_seen) = (child.clone(), spawns_seen.clone());
                async move {
                    let invocation = ctx.invocation_count();
                    let handle = ctx
                        .spawn(&child, &json!({"n": 7}), RunOpts::default())
                        .await?;
                    let _ = spawns_seen.send((invocation, handle.run_id().to_string()));
                    ctx.sleep_for(SLEEP).await?;
                    let output: Value = handle.result().await?;
                    Ok(json!({"child": output, "invocation": invocation}))
                }
            }
        });

    let first = started(
        client
            .worker(format!("first-{namespace}"))
            .slots(8)
            .register(&parent)
            .register(&child),
    )
    .await;
    let handle = harness::within(
        "triggering the durable parent",
        parent.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");
    let (invocation, spawned) =
        harness::within_for("the first spawn", START_LIMIT, spawn_observations.recv())
            .await
            .expect("the handler outlives the channel");
    assert_eq!(invocation, 1);

    // Down it goes while the sleep is pending, so the next attempt replays
    // through the spawn.
    first.stop().await;
    let second = started(
        client
            .worker(format!("second-{namespace}"))
            .slots(8)
            .register(&parent)
            .register(&child),
    )
    .await;
    let (invocation, replayed) = harness::within_for(
        "the replayed spawn",
        REASSIGN_LIMIT,
        spawn_observations.recv(),
    )
    .await
    .expect("the handler outlives the channel");
    assert_eq!(invocation, 2, "a re-assignment is the next invocation");
    assert_eq!(
        replayed, spawned,
        "the replay was handed the same child run"
    );

    let output: Value = harness::within_for("the replayed parent", RESTART_LIMIT, handle.result())
        .await
        .expect("the replayed parent completes — no nondeterminism");
    assert_eq!(output["child"], json!({"n": 7}));
    assert_eq!(output["invocation"], json!(2));
    assert_eq!(
        ran.load(Ordering::SeqCst),
        1,
        "the child ran once across both attempts"
    );
    let child_run_seen = next("the child reporting", &mut child_observations).await;
    assert_eq!(child_run_seen.run_id, spawned);

    let mut spawns: Vec<SpanData> = recording
        .wait_for("hatchet.run_workflow", 3)
        .await
        .into_iter()
        .filter(|span| text(span, "hatchet.workflow_name").as_deref() == Some("child"))
        .collect();
    assert_eq!(spawns.len(), 2, "one spawn span per attempt");
    spawns.sort_by_key(|span| span.start_time);
    let (first_spawn, replay_spawn) = (&spawns[0], &spawns[1]);
    assert_ne!(
        first_spawn.span_context.span_id(),
        replay_spawn.span_context.span_id(),
        "each attempt sent a traceparent of its own"
    );
    assert_eq!(
        first_spawn.span_context.trace_id(),
        replay_spawn.span_context.trace_id(),
        "both attempts are in the parent's one trace"
    );
    for span in &spawns {
        assert_eq!(
            text(span, "hatchet.child_workflow_run_id").as_deref(),
            Some(spawned.as_str())
        );
    }
    assert_eq!(
        child_run_seen.traceparent(),
        Some(&json!(traceparent_of(first_spawn))),
        "the child keeps the first attempt's traceparent"
    );
    let runs = recording.wait_for("hatchet.start_step_run", 3).await;
    let child_run = only(&runs, "hatchet.workflow_run_id", &spawned);
    assert_eq!(child_run.parent_span_id, first_spawn.span_context.span_id());
    assert_run_follows_its_metadata(child_run, &child_run_seen);

    second.stop().await;
}
