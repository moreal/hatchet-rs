//! Trigger-side spans and trace propagation against the mock engine.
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

use hatchet_client::hatchet_proto::root::BulkTriggerWorkflowRequest;
use hatchet_client::hatchet_proto::v1;
use hatchet_client::tonic::Status;
use hatchet_client::{Client, RunOpts, TaskBuilder, TlsStrategy, Workflow};
use hatchet_testkit::MockEngine;
use opentelemetry::trace::{SpanKind, Status as SpanStatus, TracerProvider as _};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde_json::{Value, json};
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
