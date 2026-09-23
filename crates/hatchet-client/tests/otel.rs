//! Spans and trace propagation against the mock engine: triggers, the
//! worker's runs, the children a run spawns, and pushed events.
//!
//! What a user's OpenTelemetry pipeline would receive is recorded by an
//! in-memory exporter behind a `tracing-opentelemetry` layer — the layer a
//! user adds to their own subscriber. It is installed with
//! `tracing::subscriber::set_default`, which holds for the current *thread*
//! only: every test here is a current-thread `#[tokio::test]`, so the client
//! and the mock engine run where the subscriber is, and no test sees
//! another's spans.
//!
//! The file runs with and without the `otel` feature (`cargo test -p
//! hatchet-client --test otel` is the second): without it the spans are all
//! there and nothing crosses the engine, which `cfg!(feature = "otel")`
//! branches assert side by side.

use std::time::Duration;

use hatchet_client::hatchet_proto::root::{
    ActionType, AssignedAction, BatchStartPayload, BulkPushEventRequest,
    BulkTriggerWorkflowRequest, PushEventRequest, StepActionEvent, StepActionEventType,
};
use hatchet_client::hatchet_proto::v1;
use hatchet_client::hatchet_proto::v1::{DurableTaskTriggerRunsRequest, durable_task_request};
use hatchet_client::tonic::Status;
use hatchet_client::{
    BatchConfig, Client, Context, EventInput, PushOpts, Register, RunOpts, TaskBuilder, TaskError,
    TlsStrategy, Workflow,
};
use hatchet_testkit::MockEngine;
use opentelemetry::trace::{
    SpanId, SpanKind, Status as SpanStatus, TraceContextExt, TracerProvider as _,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tracing::Instrument;
use tracing_subscriber::layer::SubscriberExt;

/// Nothing here may block for ever. Far past anything a passing test waits.
const NEVER: Duration = Duration::from_secs(10);

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

/// An OpenTelemetry pipeline on this thread: a `tracing-opentelemetry` layer
/// over an SDK tracer that exports every span into memory as it ends.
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
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("hatchet-client-tests")),
        );
        let guard = tracing::subscriber::set_default(subscriber);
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

    /// The finished spans named `name`, once there are at least `count`.
    async fn wait_for(&self, name: &str, count: usize) -> Vec<SpanData> {
        let found = tokio::time::timeout(NEVER, async {
            loop {
                let named: Vec<SpanData> = self
                    .finished()
                    .into_iter()
                    .filter(|span| span.name == name)
                    .collect();
                if named.len() >= count {
                    return named;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        found.unwrap_or_else(|_| {
            let names: Vec<String> = self.finished().iter().map(|s| s.name.to_string()).collect();
            panic!("fewer than {count} finished `{name}` spans; finished: {names:?}")
        })
    }
}

fn attribute(span: &SpanData, key: &str) -> Option<opentelemetry::Value> {
    span.attributes
        .iter()
        .find(|pair| pair.key.as_str() == key)
        .map(|pair| pair.value.clone())
}

fn text(span: &SpanData, key: &str) -> Option<String> {
    attribute(span, key).map(|value| value.as_str().into_owned())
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

fn metadata(raw: Option<&str>) -> Value {
    raw.map_or(Value::Null, |raw| {
        serde_json::from_str(raw).expect("metadata is JSON")
    })
}

fn echo(name: &str) -> hatchet_client::Task<Value, Value> {
    TaskBuilder::new(name).handler(|_ctx, input: Value| async move { Ok(input) })
}

/// Go's trigger span: its name, kind, status and attributes — and none of
/// the extra ones Python adds.
#[tokio::test]
async fn run_no_wait_opens_a_producer_span_named_and_attributed_as_go() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let handle = echo("Agent-Run")
        .run_no_wait(&client, &json!({}), RunOpts::default())
        .await
        .expect("the mock takes the trigger");

    let span = recording
        .wait_for("hatchet.run_workflow", 1)
        .await
        .remove(0);
    assert_eq!(span.span_kind, SpanKind::Producer);
    assert_eq!(span.status, SpanStatus::Ok);
    assert_eq!(text(&span, "instrumentor").as_deref(), Some("hatchet"));
    // As declared: Go records `w.declaration.Name()`, not the wire name.
    assert_eq!(
        text(&span, "hatchet.workflow_name").as_deref(),
        Some("Agent-Run")
    );
    assert_eq!(
        text(&span, "hatchet.child_workflow_run_id").as_deref(),
        Some(handle.id())
    );
    for absent in [
        "hatchet.namespace",
        "hatchet.priority",
        "hatchet.payload",
        "hatchet.additional_metadata",
    ] {
        assert_eq!(
            attribute(&span, absent),
            None,
            "{absent} is not a Go trigger attribute"
        );
    }
}

/// The trigger carries its own span's traceparent, beside the caller's
/// metadata — and only with the feature. The trigger span is a child of the
/// caller's, so the traceparent names the caller's trace.
#[tokio::test]
async fn the_trigger_carries_its_spans_traceparent_only_with_the_feature() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let _handle = echo("agent-run")
        .run_no_wait(
            &client,
            &json!({}),
            RunOpts::default().metadata("customer", "acme"),
        )
        .instrument(tracing::info_span!("caller"))
        .await
        .expect("the mock takes the trigger");

    let span = recording
        .wait_for("hatchet.run_workflow", 1)
        .await
        .remove(0);
    let caller = recording.wait_for("caller", 1).await.remove(0);
    assert_eq!(span.parent_span_id, caller.span_context.span_id());
    assert_eq!(span.span_context.trace_id(), caller.span_context.trace_id());

    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(requests.len(), 1);
    let sent = metadata(requests[0].additional_metadata.as_deref());
    if cfg!(feature = "otel") {
        assert_eq!(
            sent,
            json!({"customer": "acme", "traceparent": traceparent_of(&span)})
        );
        let value = sent["traceparent"].as_str().expect("a string");
        let parts: Vec<&str> = value.split('-').collect();
        let lengths: Vec<usize> = parts.iter().map(|part| part.len()).collect();
        assert_eq!(lengths, [2, 32, 16, 2], "W3C version 00: {value}");
        assert_eq!(parts[0], "00");
        assert_eq!(parts[1], caller.span_context.trace_id().to_string());
        assert!(
            value
                .bytes()
                .all(|b| b == b'-' || b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "lowercase hex: {value}"
        );
    } else {
        assert_eq!(
            sent,
            json!({"customer": "acme"}),
            "nothing crosses the engine"
        );
    }
}

/// `run` holds one span from the trigger to the result, as Go's `Run` does.
#[tokio::test]
async fn run_holds_one_span_until_the_result() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.fail_next(
        "TriggerWorkflow",
        Status::invalid_argument("no such workflow"),
    );

    let refused = tokio::time::timeout(
        NEVER,
        echo("agent-run").run(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("a refused trigger answers at once");
    assert!(refused.is_err(), "the refusal reaches the caller");

    let spans = recording.wait_for("hatchet.run_workflow", 1).await;
    assert_eq!(spans.len(), 1, "one span for trigger and wait");
    assert!(matches!(spans[0].status, SpanStatus::Error { .. }));
}

/// A caller's own `traceparent` gives way to the trigger's span, as in Go
/// and Python — when there is a span to carry. Without the feature it goes
/// through untouched: that is manual propagation.
#[tokio::test]
async fn a_callers_own_traceparent_gives_way_to_the_triggers_span() {
    const OWN: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let _handle = echo("agent-run")
        .run_no_wait(
            &client,
            &json!({}),
            RunOpts::default().metadata("traceparent", OWN),
        )
        .await
        .expect("the mock takes the trigger");

    let span = recording
        .wait_for("hatchet.run_workflow", 1)
        .await
        .remove(0);
    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    let sent = metadata(requests[0].additional_metadata.as_deref());
    let expected = if cfg!(feature = "otel") {
        traceparent_of(&span)
    } else {
        OWN.to_string()
    };
    assert_eq!(sent, json!({"traceparent": expected}));
}

/// No OpenTelemetry layer on the subscriber — the default for anyone who
/// has not set one up — and the metadata is exactly what the caller gave.
#[tokio::test]
async fn without_an_opentelemetry_layer_nothing_is_injected() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = echo("agent-run");

    let _first = task
        .run_no_wait(
            &client,
            &json!({}),
            RunOpts::default().metadata("customer", "acme"),
        )
        .await
        .expect("the mock takes the trigger");
    let _second = task
        .run_no_wait(&client, &json!({}), RunOpts::default())
        .await
        .expect("the mock takes the trigger");

    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(
        metadata(requests[0].additional_metadata.as_deref()),
        json!({"customer": "acme"})
    );
    assert_eq!(
        requests[1].additional_metadata, None,
        "no metadata stays no metadata"
    );
}

/// One `hatchet.run_workflows` for the batch — not one span per item — and
/// every item carries that one span's traceparent (`workflow.go:1151`).
#[tokio::test]
async fn run_many_opens_one_span_and_every_item_carries_it() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let workflow = Workflow::new("Nightly").task(&echo("step"));

    let handles = workflow
        .run_many(
            &client,
            (0..3).map(|n| (json!({"n": n}), RunOpts::default())),
        )
        .await
        .expect("the mock takes the bulk trigger");
    assert_eq!(handles.len(), 3);

    let span = recording
        .wait_for("hatchet.run_workflows", 1)
        .await
        .remove(0);
    assert_eq!(span.span_kind, SpanKind::Producer);
    assert_eq!(span.status, SpanStatus::Ok);
    assert_eq!(text(&span, "instrumentor").as_deref(), Some("hatchet"));
    assert_eq!(
        text(&span, "hatchet.workflow_name").as_deref(),
        Some("Nightly")
    );
    assert_eq!(
        attribute(&span, "hatchet.num_workflows"),
        Some(opentelemetry::Value::I64(3))
    );
    assert!(
        recording
            .finished()
            .iter()
            .all(|s| s.name != "hatchet.run_workflow"),
        "one span for the batch, as Go's RunMany opens"
    );

    let bulk = engine.requests_to::<BulkTriggerWorkflowRequest>("BulkTriggerWorkflow");
    assert_eq!(bulk.len(), 1);
    assert_eq!(bulk[0].workflows.len(), 3);
    for item in &bulk[0].workflows {
        let sent = metadata(item.additional_metadata.as_deref());
        if cfg!(feature = "otel") {
            assert_eq!(sent, json!({"traceparent": traceparent_of(&span)}));
        } else {
            assert_eq!(sent, Value::Null);
        }
    }
}

/// `Task::run_many` opens the same one span as `Workflow::run_many`.
#[tokio::test]
async fn task_run_many_opens_one_run_workflows_span() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    echo("fan-out")
        .run_many(
            &client,
            (0..2).map(|n| (json!({"n": n}), RunOpts::default())),
        )
        .await
        .expect("the mock takes the bulk trigger");

    let span = recording
        .wait_for("hatchet.run_workflows", 1)
        .await
        .remove(0);
    assert_eq!(
        text(&span, "hatchet.workflow_name").as_deref(),
        Some("fan-out")
    );
    assert_eq!(
        attribute(&span, "hatchet.num_workflows"),
        Some(opentelemetry::Value::I64(2))
    );
}

/// A trigger the engine refused marks its span as an error carrying the
/// reason, and names no run.
#[tokio::test]
async fn a_refused_trigger_marks_its_span_as_an_error() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.fail_next(
        "TriggerWorkflow",
        Status::invalid_argument("no such workflow"),
    );

    let refused = echo("agent-run")
        .run_no_wait(&client, &json!({}), RunOpts::default())
        .await;
    assert!(refused.is_err(), "the refusal reaches the caller");

    let span = recording
        .wait_for("hatchet.run_workflow", 1)
        .await
        .remove(0);
    match &span.status {
        SpanStatus::Error { description } => {
            assert!(description.contains("no such workflow"), "{description}");
        }
        other => panic!("a refused trigger is an error span, not {other:?}"),
    }
    assert_eq!(attribute(&span, "hatchet.child_workflow_run_id"), None);
}

/// An upstream caller's traceparent, and its parts.
const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const PARENT_TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_SPAN: &str = "00f067aa0ba902b7";

/// A `StartStepRun` for `action_id`, with the identifying fields a run's
/// span reads, and `metadata` as the action's additional metadata.
fn start(run_id: &str, action_id: &str, metadata: Option<Value>) -> AssignedAction {
    AssignedAction {
        tenant_id: MockEngine::TENANT_ID.to_string(),
        job_id: "job-1".to_string(),
        job_run_id: "job-run-1".to_string(),
        task_id: "task-1".to_string(),
        task_name: "traced".to_string(),
        workflow_run_id: "wf-run-1".to_string(),
        task_run_external_id: run_id.to_string(),
        action_id: action_id.to_string(),
        action_type: ActionType::StartStepRun as i32,
        action_payload: json!({"input": {}}).to_string(),
        retry_count: 2,
        additional_metadata: metadata.map(|metadata| metadata.to_string()),
        ..AssignedAction::default()
    }
}

/// Builds a worker for `declaration`, starts it and waits until it listens.
/// Returns the id the engine gave it and its running task.
async fn worker_running(
    engine: &MockEngine,
    declaration: &impl Register,
) -> (String, tokio::task::JoinHandle<hatchet_client::Result<()>>) {
    let worker = client_for(engine)
        .worker("w")
        .slots(4)
        .register(declaration)
        .build()
        .await
        .expect("the mock engine registers the worker");
    let id = worker.id().to_string();
    let running = tokio::spawn(worker.run());
    engine.wait_for_listeners(1).await;
    (id, running)
}

async fn wait_for_event(engine: &MockEngine, run_id: &str, kind: StepActionEventType) {
    engine
        .wait_until(&format!("{kind:?} for {run_id}"), |engine| {
            engine.requests::<StepActionEvent>().iter().any(|event| {
                event.task_run_external_id == run_id && event.event_type == kind as i32
            })
        })
        .await;
}

async fn recv<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(NEVER, rx.recv())
        .await
        .expect("timed out waiting for the handler to report back")
        .expect("the handler was dropped without reporting back")
}

fn run_span<'a>(spans: &'a [SpanData], run_id: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| text(span, "hatchet.step_run_id").as_deref() == Some(run_id))
        .unwrap_or_else(|| panic!("no run span for {run_id}"))
}

/// Go's attribute set on a run: what is always there, what is there only
/// when the action has it, and what is never there.
#[tokio::test]
async fn a_run_opens_a_consumer_span_with_the_attributes_go_sets() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let task = echo("traced");
    let (worker_id, _running) = worker_running(&engine, &task).await;

    engine.push_action(AssignedAction {
        workflow_id: Some("wf-1".to_string()),
        workflow_version_id: Some("wfv-1".to_string()),
        parent_workflow_run_id: Some("parent-run".to_string()),
        child_workflow_index: Some(3),
        child_workflow_key: Some("k".to_string()),
        ..start("run-full", "dev_traced:traced", None)
    });
    engine.push_action(start("run-bare", "dev_traced:traced", None));
    wait_for_event(
        &engine,
        "run-full",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;
    wait_for_event(
        &engine,
        "run-bare",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let spans = recording.wait_for("hatchet.start_step_run", 2).await;
    let full = run_span(&spans, "run-full");
    assert_eq!(full.span_kind, SpanKind::Consumer);
    assert_eq!(full.status, SpanStatus::Ok);
    for (key, value) in [
        ("instrumentor", "hatchet"),
        ("hatchet.tenant_id", MockEngine::TENANT_ID),
        ("hatchet.worker_id", worker_id.as_str()),
        ("hatchet.workflow_run_id", "wf-run-1"),
        ("hatchet.step_run_id", "run-full"),
        ("hatchet.step_id", "task-1"),
        ("hatchet.action_name", "dev_traced:traced"),
        ("hatchet.step_name", "traced"),
        ("hatchet.workflow_id", "wf-1"),
        ("hatchet.workflow_version_id", "wfv-1"),
        ("hatchet.parent_workflow_run_id", "parent-run"),
        ("hatchet.child_workflow_key", "k"),
    ] {
        assert_eq!(text(full, key).as_deref(), Some(value), "{key}");
    }
    assert_eq!(
        attribute(full, "hatchet.retry_count"),
        Some(opentelemetry::Value::I64(2))
    );
    assert_eq!(
        attribute(full, "hatchet.child_workflow_index"),
        Some(opentelemetry::Value::I64(3))
    );

    let bare = run_span(&spans, "run-bare");
    for key in [
        "hatchet.workflow_id",
        "hatchet.workflow_version_id",
        "hatchet.parent_workflow_run_id",
        "hatchet.child_workflow_index",
        "hatchet.child_workflow_key",
    ] {
        assert_eq!(
            attribute(bare, key),
            None,
            "{key} only when the action has it"
        );
    }
    for span in [full, bare] {
        for never in [
            "hatchet.payload",
            "hatchet.additional_metadata",
            "hatchet.workflow_name",
        ] {
            assert_eq!(
                attribute(span, never),
                None,
                "Go never sets {never} on a run"
            );
        }
    }
}

/// A traceparent in the action's metadata is the run's parent, and the
/// handler — running inside the run's span — sees that trace. Without the
/// feature the run is a root, and the handler still sees the run's own span.
#[tokio::test]
async fn a_traceparent_in_the_actions_metadata_parents_the_run() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let (tx, mut seen) = mpsc::unbounded_channel();
    let task = TaskBuilder::<Value, Value>::new("traced").handler(move |ctx, _input| {
        let tx = tx.clone();
        async move {
            let current = opentelemetry::Context::current();
            let _ = tx.send((
                current.span().span_context().trace_id().to_string(),
                Value::Object(ctx.additional_metadata().clone()),
            ));
            Ok(json!(null))
        }
    });
    let (_worker_id, _running) = worker_running(&engine, &task).await;

    let arrived = json!({"traceparent": PARENT, "tracestate": "vendor=1", "customer": "acme"});
    engine.push_action(start("run-1", "dev_traced:traced", Some(arrived.clone())));
    let (seen_by_handler, metadata_seen) = recv(&mut seen).await;
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let span = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);
    let own_trace = span.span_context.trace_id().to_string();
    assert_eq!(
        seen_by_handler, own_trace,
        "the handler runs inside the run's span"
    );
    assert_eq!(
        metadata_seen, arrived,
        "the handler sees the metadata as it arrived, tracestate included"
    );
    if cfg!(feature = "otel") {
        assert_eq!(
            own_trace, PARENT_TRACE,
            "the run continues the caller's trace"
        );
        assert_eq!(span.parent_span_id.to_string(), PARENT_SPAN);
        assert!(
            span.parent_span_is_remote,
            "its parent is in another process"
        );
    } else {
        assert_ne!(
            own_trace, PARENT_TRACE,
            "without the feature nothing crosses the engine"
        );
        assert_eq!(span.parent_span_id, SpanId::INVALID);
    }
}

/// Every traceparent Task 0 saw an engine deliver that is not a valid one —
/// v0.80.0 passes on anything its trigger sent — is ignored: the run is a
/// root of its own, and nothing fails.
#[tokio::test]
async fn a_malformed_traceparent_leaves_the_run_a_root() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let (_worker_id, _running) = worker_running(&engine, &echo("traced")).await;

    let malformed = [
        ("run-junk", json!("not-a-traceparent")),
        ("run-empty", json!("")),
        ("run-number", json!(7)),
        (
            "run-short",
            json!("00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01"),
        ),
        (
            "run-ff",
            json!("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        ),
        (
            "run-zero",
            json!("00-00000000000000000000000000000000-0000000000000000-01"),
        ),
        (
            "run-upper",
            json!("00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01"),
        ),
    ];
    for (run, value) in &malformed {
        engine.push_action(start(
            run,
            "dev_traced:traced",
            Some(json!({"traceparent": value})),
        ));
        wait_for_event(&engine, run, StepActionEventType::StepEventTypeCompleted).await;
    }

    let spans = recording
        .wait_for("hatchet.start_step_run", malformed.len())
        .await;
    for span in &spans {
        let run = text(span, "hatchet.step_run_id");
        assert_eq!(span.parent_span_id, SpanId::INVALID, "{run:?}");
        assert_ne!(
            span.span_context.trace_id().to_string(),
            PARENT_TRACE,
            "{run:?}"
        );
        assert_eq!(
            span.status,
            SpanStatus::Ok,
            "{run:?}: the run itself is fine"
        );
    }
}

/// A handler that fails, and one that panics, both mark the run's span as
/// an error carrying the message (`middleware.go:60-63`).
#[tokio::test]
async fn a_failed_or_panicking_run_is_an_error_span() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let task =
        TaskBuilder::<Value, Value>::new("traced").handler(|_ctx, input: Value| async move {
            if input["panic"] == json!(true) {
                panic!("kaboom");
            }
            Err::<Value, _>(TaskError::non_retryable("boom"))
        });
    let (_worker_id, _running) = worker_running(&engine, &task).await;

    engine.push_action(start("run-fail", "dev_traced:traced", None));
    engine.push_action(AssignedAction {
        action_payload: json!({"input": {"panic": true}}).to_string(),
        ..start("run-panic", "dev_traced:traced", None)
    });
    wait_for_event(
        &engine,
        "run-fail",
        StepActionEventType::StepEventTypeFailed,
    )
    .await;
    wait_for_event(
        &engine,
        "run-panic",
        StepActionEventType::StepEventTypeFailed,
    )
    .await;

    let spans = recording.wait_for("hatchet.start_step_run", 2).await;
    for (run, message) in [("run-fail", "boom"), ("run-panic", "kaboom")] {
        match &run_span(&spans, run).status {
            SpanStatus::Error { description } => {
                assert!(description.contains(message), "{run}: {description}");
            }
            other => panic!("{run} is an error span, not {other:?}"),
        }
    }
}

/// An engine-sent cancellation opens Python's `hatchet.cancel_step_run`.
#[tokio::test]
async fn a_cancellation_opens_a_cancel_step_run_span() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let (_worker_id, _running) = worker_running(&engine, &echo("traced")).await;

    engine.push_action(AssignedAction {
        task_run_external_id: "run-9".to_string(),
        action_type: ActionType::CancelStepRun as i32,
        ..AssignedAction::default()
    });

    let span = recording
        .wait_for("hatchet.cancel_step_run", 1)
        .await
        .remove(0);
    assert_eq!(span.span_kind, SpanKind::Consumer);
    assert_eq!(text(&span, "instrumentor").as_deref(), Some("hatchet"));
    assert_eq!(text(&span, "hatchet.step_run_id").as_deref(), Some("run-9"));
}

/// A batch is one run to the worker, and so one `hatchet.start_step_run` —
/// the span Go's middleware opens around a batch (`pkg/worker/worker.go:911`).
#[tokio::test]
async fn a_batch_opens_one_run_span() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<Value, Value>::new("t")
        .batch_broadcast_handler(BatchConfig::max_size(3), |_ctx, batch| async move {
            Ok(json!({"for": batch.len()}))
        });
    let (worker_id, _running) = worker_running(&engine, &task).await;

    let batch_id = engine.push_batch_action(
        "dev_t:t",
        [
            ("run-a", "wf-a", json!(1)),
            ("run-b", "wf-b", json!(2)),
            ("run-c", "wf-c", json!(3)),
        ],
        BatchStartPayload {
            trigger_reason: "batch_size".to_string(),
            trigger_time: None,
            expected_size: 3,
        },
        None,
    );
    engine.wait_for_calls("SendBatchActionEvent", 2).await;

    let spans = recording.wait_for("hatchet.start_step_run", 1).await;
    assert_eq!(spans.len(), 1, "one span for the batch, not one per member");
    let span = &spans[0];
    assert_eq!(span.span_kind, SpanKind::Consumer);
    assert_eq!(span.status, SpanStatus::Ok);
    assert_eq!(
        text(span, "hatchet.action_name").as_deref(),
        Some("dev_t:t")
    );
    assert_eq!(
        text(span, "hatchet.worker_id").as_deref(),
        Some(worker_id.as_str())
    );
    assert_eq!(
        text(span, "hatchet.batch_id").as_deref(),
        Some(batch_id.as_str())
    );
    assert_eq!(
        attribute(span, "hatchet.batch_size"),
        Some(opentelemetry::Value::I64(3))
    );
}

/// Children spawned from a run are triggered under the run's span, and —
/// with the feature — carry their own trigger span's traceparent, which is
/// in the caller's trace.
#[tokio::test]
async fn a_child_spawned_from_a_run_continues_its_trace() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let child = echo("child");
    let family = Workflow::new("family").task(&echo("member"));
    let (tx, mut spawned) = mpsc::unbounded_channel();
    let parent = TaskBuilder::<Value, Value>::new("traced").handler(move |ctx: Context, _input| {
        let (tx, child, family) = (tx.clone(), child.clone(), family.clone());
        async move {
            let to_task = ctx
                .spawn(
                    &child,
                    &json!({}),
                    RunOpts::default().metadata("customer", "acme"),
                )
                .await?;
            let to_workflow = ctx
                .spawn_workflow(&family, &json!({}), RunOpts::default())
                .await?;
            let _ = tx.send((to_task, to_workflow));
            Ok(json!(null))
        }
    });
    let (_worker_id, _running) = worker_running(&engine, &parent).await;

    engine.push_action(start(
        "run-1",
        "dev_traced:traced",
        Some(json!({"traceparent": PARENT})),
    ));
    let (to_task, to_workflow) = recv(&mut spawned).await;
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let run = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);
    let triggers = recording.wait_for("hatchet.run_workflow", 2).await;
    let named = |name: &str| {
        triggers
            .iter()
            .find(|span| text(span, "hatchet.workflow_name").as_deref() == Some(name))
            .unwrap_or_else(|| panic!("no trigger span for {name}"))
    };
    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(requests.len(), 2);
    for (name, wire, run_id, own) in [
        ("child", "dev_child", &to_task, json!({"customer": "acme"})),
        ("family", "dev_family", &to_workflow, Value::Null),
    ] {
        let span = named(name);
        assert_eq!(span.span_kind, SpanKind::Producer);
        assert_eq!(span.status, SpanStatus::Ok);
        assert_eq!(
            span.parent_span_id,
            run.span_context.span_id(),
            "{name}: triggered inside the run"
        );
        assert_eq!(span.span_context.trace_id(), run.span_context.trace_id());
        assert_eq!(
            text(span, "hatchet.child_workflow_run_id").as_deref(),
            Some(run_id.as_str())
        );

        let request = requests
            .iter()
            .find(|request| request.name == wire)
            .unwrap_or_else(|| panic!("no trigger for {wire}"));
        let sent = metadata(request.additional_metadata.as_deref());
        if cfg!(feature = "otel") {
            assert_eq!(span.span_context.trace_id().to_string(), PARENT_TRACE);
            let mut expected = if own.is_null() { json!({}) } else { own };
            expected["traceparent"] = json!(traceparent_of(span));
            assert_eq!(sent, expected, "{name}");
        } else {
            assert_eq!(sent, own, "{name}: nothing crosses the engine");
        }
    }
}

/// `Context::run` holds one `hatchet.run_workflow` over trigger and wait, as
/// Go's `Run` does, and its trigger carries that span's traceparent.
#[tokio::test]
async fn a_child_run_and_waited_for_is_one_span() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    engine.fail_next(
        "TriggerWorkflow",
        Status::invalid_argument("no such workflow"),
    );
    let child = echo("child");
    let (tx, mut outcome) = mpsc::unbounded_channel();
    let parent = TaskBuilder::<Value, Value>::new("traced").handler(move |ctx: Context, _input| {
        let (tx, child) = (tx.clone(), child.clone());
        async move {
            let result = ctx.run(&child, &json!({}), RunOpts::default()).await;
            let _ = tx.send(result.is_err());
            Ok(json!(null))
        }
    });
    let (_worker_id, _running) = worker_running(&engine, &parent).await;

    engine.push_action(start(
        "run-1",
        "dev_traced:traced",
        Some(json!({"traceparent": PARENT})),
    ));
    assert!(recv(&mut outcome).await, "the refusal reaches the handler");

    let run = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);
    let spans = recording.wait_for("hatchet.run_workflow", 1).await;
    assert_eq!(spans.len(), 1, "one span for trigger and wait");
    let span = &spans[0];
    assert!(matches!(span.status, SpanStatus::Error { .. }));
    assert_eq!(span.parent_span_id, run.span_context.span_id());
    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert!(!requests.is_empty());
    let sent = metadata(requests[0].additional_metadata.as_deref());
    if cfg!(feature = "otel") {
        assert_eq!(sent, json!({"traceparent": traceparent_of(span)}));
    } else {
        assert_eq!(sent, Value::Null);
    }
}

/// Every `trigger_runs` the SDK has sent on the durable stream.
fn trigger_runs(engine: &MockEngine) -> Vec<DurableTaskTriggerRunsRequest> {
    engine
        .durable_requests()
        .into_iter()
        .filter_map(|request| match request.message {
            Some(durable_task_request::Message::TriggerRuns(trigger)) => Some(trigger),
            _ => None,
        })
        .collect()
}

/// A durable run gets the same run span as an ordinary one; a durable spawn
/// opens `hatchet.run_workflow`, a durable `spawn_many` one
/// `hatchet.run_workflows` (Go's `RunMany` — `workflow.go:1070`), both
/// under the durable run's span; with the feature every child's trigger
/// carries its span's traceparent.
#[tokio::test]
async fn durable_spawns_are_traced_like_any_other_trigger() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    engine.durable_trigger_run_ids(["child-a", "child-b", "child-c"]);
    let (tx, mut spawned) = mpsc::unbounded_channel();
    let child = echo("child");
    let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
        let child = child.clone();
        move |ctx, _input| {
            let (tx, child) = (tx.clone(), child.clone());
            async move {
                let one = ctx
                    .spawn(&child, &json!({"n": 0}), RunOpts::default())
                    .await?;
                let many = ctx
                    .spawn_many(
                        &child,
                        &[json!({"n": 1}), json!({"n": 2})],
                        RunOpts::default(),
                    )
                    .await?;
                let _ = tx.send((one.run_id().to_string(), many.len()));
                Ok(json!({}))
            }
        }
    });
    let worker = client_for(&engine)
        .worker("spawner")
        .register(&parent)
        .register(&child)
        .build()
        .await
        .expect("the mock accepts the registration");
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());
    engine.wait_for_durable_streams(1).await;

    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(1),
        task_name: "parent".to_string(),
        ..start(
            "run-1",
            "dev_parent:parent",
            Some(json!({"traceparent": PARENT})),
        )
    });
    let (one, many) = recv(&mut spawned).await;
    assert_eq!(many, 2);
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let run = recording
        .wait_for("hatchet.start_step_run", 1)
        .await
        .remove(0);
    assert_eq!(run.span_kind, SpanKind::Consumer);
    assert_eq!(run.status, SpanStatus::Ok);
    assert_eq!(text(&run, "hatchet.step_name").as_deref(), Some("parent"));
    let single = recording
        .wait_for("hatchet.run_workflow", 1)
        .await
        .remove(0);
    let batch = recording
        .wait_for("hatchet.run_workflows", 1)
        .await
        .remove(0);
    assert_eq!(
        text(&single, "hatchet.child_workflow_run_id").as_deref(),
        Some(one.as_str())
    );
    assert_eq!(
        attribute(&batch, "hatchet.num_workflows"),
        Some(opentelemetry::Value::I64(2))
    );
    for span in [&single, &batch] {
        assert_eq!(span.span_kind, SpanKind::Producer);
        assert_eq!(span.status, SpanStatus::Ok);
        assert_eq!(
            span.parent_span_id,
            run.span_context.span_id(),
            "triggered from inside the durable run"
        );
    }

    let sent = trigger_runs(&engine);
    assert_eq!(sent.len(), 2, "one request per call");
    assert_eq!(sent[0].trigger_opts.len(), 1);
    assert_eq!(sent[1].trigger_opts.len(), 2);
    for (request, span) in [(&sent[0], &single), (&sent[1], &batch)] {
        for trigger in &request.trigger_opts {
            let metadata = metadata(trigger.additional_metadata.as_deref());
            if cfg!(feature = "otel") {
                assert_eq!(metadata, json!({"traceparent": traceparent_of(span)}));
                assert_eq!(span.span_context.trace_id().to_string(), PARENT_TRACE);
            } else {
                assert_eq!(metadata, Value::Null);
            }
        }
    }

    shutdown.shutdown();
    tokio::time::timeout(NEVER, running)
        .await
        .expect("the worker stops")
        .expect("the worker's task did not panic")
        .expect("the worker stops cleanly");
}

/// Pushing is a producer span named after the key as given (before the
/// namespace, as Go records it — `pkg/client/event.go:166-176`), a bulk push
/// one span for the lot (`:234-245`); with the feature every event carries
/// its span's traceparent beside the caller's metadata, a `tracestate` of the
/// caller's included.
#[tokio::test]
async fn pushed_events_are_producer_spans_and_carry_the_traceparent() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    client
        .events()
        .push(
            "order.created",
            &json!({"n": 1}),
            PushOpts::default()
                .metadata("customer", "acme")
                .metadata("tracestate", "vendor=1"),
        )
        .await
        .expect("the mock takes the push");
    client
        .events()
        .bulk_push([
            EventInput::new("order.created", &json!({"n": 2})).unwrap(),
            EventInput::new("order.paid", &json!({"n": 3}))
                .unwrap()
                .opts(PushOpts::default().metadata("customer", "acme")),
        ])
        .await
        .expect("the mock takes the bulk push");

    let push = recording.wait_for("hatchet.push_event", 1).await.remove(0);
    assert_eq!(push.span_kind, SpanKind::Producer);
    assert_eq!(push.status, SpanStatus::Ok);
    assert_eq!(text(&push, "instrumentor").as_deref(), Some("hatchet"));
    assert_eq!(
        text(&push, "hatchet.event_key").as_deref(),
        Some("order.created")
    );
    let bulk = recording
        .wait_for("hatchet.bulk_push_event", 1)
        .await
        .remove(0);
    assert_eq!(bulk.span_kind, SpanKind::Producer);
    assert_eq!(bulk.status, SpanStatus::Ok);
    assert_eq!(text(&bulk, "instrumentor").as_deref(), Some("hatchet"));
    assert_eq!(
        attribute(&bulk, "hatchet.num_events"),
        Some(opentelemetry::Value::I64(2))
    );

    let pushed = engine.requests_to::<PushEventRequest>("Push");
    let bulk_pushed = engine.requests_to::<BulkPushEventRequest>("BulkPush");
    assert_eq!(
        pushed[0].key, "dev_order.created",
        "the wire key is namespaced"
    );
    let sent = [
        (
            metadata(pushed[0].additional_metadata.as_deref()),
            &push,
            json!({"customer": "acme", "tracestate": "vendor=1"}),
        ),
        (
            metadata(bulk_pushed[0].events[0].additional_metadata.as_deref()),
            &bulk,
            json!({}),
        ),
        (
            metadata(bulk_pushed[0].events[1].additional_metadata.as_deref()),
            &bulk,
            json!({"customer": "acme"}),
        ),
    ];
    for (sent, span, mut own) in sent {
        if cfg!(feature = "otel") {
            own["traceparent"] = json!(traceparent_of(span));
            assert_eq!(sent, own);
        } else if own == json!({}) {
            assert_eq!(sent, Value::Null, "no metadata stays no metadata");
        } else {
            assert_eq!(sent, own);
        }
    }
}

/// A push the engine refused marks its span as an error carrying the reason.
#[tokio::test]
async fn a_refused_push_marks_its_span_as_an_error() {
    let recording = Recording::install();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.fail_next("Push", Status::invalid_argument("bad event"));

    let refused = client
        .events()
        .push("order.created", &json!({}), PushOpts::default())
        .await;
    assert!(refused.is_err(), "the refusal reaches the caller");

    let span = recording.wait_for("hatchet.push_event", 1).await.remove(0);
    match &span.status {
        SpanStatus::Error { description } => {
            assert!(description.contains("bad event"), "{description}");
        }
        other => panic!("a refused push is an error span, not {other:?}"),
    }
}
