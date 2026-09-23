//! `hatchet.schedule_workflow`, the one span this crate opens: named and
//! attributed as the official Go SDK's schedules client opens it
//! (`sdks/go/features/schedules.go:57-64`). Go puts no trace context into
//! the scheduled run's metadata, and neither does this crate.
//!
//! The span is recorded by an in-memory exporter behind a
//! `tracing-opentelemetry` layer installed with `set_default` — this thread
//! only, and every test here runs on a current-thread runtime.

use std::time::{Duration, UNIX_EPOCH};

use hatchet_rest::{RestClient, TriggerOpts};
use hatchet_testkit::{MockResponse, MockRest};
use opentelemetry::trace::{SpanKind, Status, TracerProvider as _};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde_json::{Value, json};
use tracing_subscriber::layer::SubscriberExt;

/// `scheduled-workflow-run:create` on v0.107.0 (P9 spike 13-sched-create),
/// verbatim — the same body `crons_schedules.rs` answers with.
const SCHEDULE_107: &str = r#"{"additionalMetadata":{"p9":"spike"},"input":{"name":"sched"},"metadata":{"createdAt":"2026-09-23T02:12:38.538Z","id":"8a1c8b58-975e-4564-9571-77976e506326","updatedAt":"2026-09-23T02:12:38.538Z"},"method":"API","priority":1,"tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","triggerAt":"2026-09-23T03:12:37Z","workflowId":"1d7e72d2-2bf7-47ab-bb99-46023c94549a","workflowName":"greet","workflowRunCreatedAt":"0001-01-01T00:00:00Z","workflowRunName":"","workflowVersionId":"15171b49-a161-4cbc-a96f-29b3d8ce8cab"}"#;

/// An OpenTelemetry pipeline on this thread, exporting into memory.
struct Recording {
    exporter: InMemorySpanExporter,
    _provider: SdkTracerProvider,
    _guard: tracing::subscriber::DefaultGuard,
}

impl Recording {
    fn install() -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("hatchet-rest-tests")),
        ));
        Self {
            exporter,
            _provider: provider,
            _guard: guard,
        }
    }

    /// The one finished `hatchet.schedule_workflow` span. The span ends when
    /// `create` returns, and the simple exporter exports it as it ends.
    fn schedule_span(&self) -> SpanData {
        let spans = self
            .exporter
            .get_finished_spans()
            .expect("the exporter can be read");
        let names: Vec<String> = spans.iter().map(|span| span.name.to_string()).collect();
        let mut named: Vec<SpanData> = spans
            .into_iter()
            .filter(|span| span.name == "hatchet.schedule_workflow")
            .collect();
        assert_eq!(named.len(), 1, "one schedule span among {names:?}");
        named.remove(0)
    }
}

fn text(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|pair| pair.key.as_str() == key)
        .map(|pair| pair.value.as_str().into_owned())
}

fn client(mock: &MockRest) -> RestClient {
    RestClient::builder()
        .token(mock.token())
        .namespace("Dev")
        .build()
        .unwrap()
}

/// 2026-09-23T03:12:37Z.
fn at() -> std::time::SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_790_133_157)
}

#[tokio::test]
async fn scheduling_a_run_is_a_producer_span_and_carries_no_trace_context() {
    let recording = Recording::install();
    let mock = MockRest::start().await;
    let path = format!(
        "/api/v1/tenants/{}/workflows/dev_nightly/scheduled",
        MockRest::TENANT_ID
    );
    mock.respond(
        "POST",
        &path,
        MockResponse::json(200, serde_json::from_str::<Value>(SCHEDULE_107).unwrap()),
    );

    tokio::time::timeout(
        Duration::from_secs(60),
        client(&mock).schedules().create(
            "NIGHTLY",
            at(),
            TriggerOpts::new().additional_metadata([("tag", "t1")]),
        ),
    )
    .await
    .expect("the call finished within a minute")
    .expect("the mock takes the schedule");

    let span = recording.schedule_span();
    assert_eq!(span.span_kind, SpanKind::Producer);
    assert_eq!(span.status, Status::Ok);
    assert_eq!(text(&span, "instrumentor").as_deref(), Some("hatchet"));
    assert_eq!(
        text(&span, "hatchet.workflow_name").as_deref(),
        Some("NIGHTLY"),
        "as the caller named it"
    );
    assert_eq!(
        text(&span, "hatchet.trigger_at").as_deref(),
        Some("2026-09-23T03:12:37Z")
    );
    assert_eq!(
        mock.requests()[0].json()["additionalMetadata"],
        json!({"tag": "t1"}),
        "no traceparent, as in Go"
    );
}

/// A schedule refused before anything is sent is an error span too.
#[tokio::test]
async fn a_refused_schedule_is_an_error_span() {
    let recording = Recording::install();
    let mock = MockRest::start().await;

    let refused = tokio::time::timeout(
        Duration::from_secs(60),
        client(&mock)
            .schedules()
            .create("", at(), TriggerOpts::new()),
    )
    .await
    .expect("the call finished within a minute");
    assert!(refused.is_err(), "an empty workflow is refused");

    match recording.schedule_span().status {
        Status::Error { description } => {
            assert!(description.contains("workflow"), "{description}");
        }
        other => panic!("a refused schedule is an error span, not {other:?}"),
    }
    assert!(mock.requests().is_empty(), "nothing was sent");
}
