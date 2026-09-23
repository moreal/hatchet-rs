//! The spans this SDK opens, and — with the `otel` feature — the trace
//! context it carries between runs.
//!
//! Every span is an ordinary `tracing` span named and attributed the way the
//! official Go SDK names its own (`sdks/go/opentelemetry/otel_attributes.go:6-46`),
//! with the fields `tracing-opentelemetry` reads for a span's kind and
//! status (`otel.kind`, `otel.status_code`, `otel.status_description`). A
//! subscriber without an OpenTelemetry layer sees plain spans; one with a
//! `tracing-opentelemetry` layer exports them as OpenTelemetry spans — with
//! or without the feature. All of them are at `INFO`, and no span records a
//! run's input, output or metadata.
//!
//! What the feature adds is what crosses the engine: a trigger writes its
//! span's W3C `traceparent` into the run's additional metadata ([`inject`]).
//! That needs the OpenTelemetry context API, so it is the only part behind
//! the feature.

use tracing::Span;
use tracing::field::Empty;

#[cfg(feature = "otel")]
mod traceparent;

#[cfg(feature = "otel")]
pub(crate) use traceparent::inject;

/// Without the `otel` feature nothing crosses the engine: `metadata` is sent
/// exactly as the caller built it.
#[cfg(not(feature = "otel"))]
pub(crate) fn inject(_span: &Span, _metadata: &mut Option<String>) {}

/// The `instrumentor` attribute every span carries
/// (`otel_attributes.go:8-11`).
const INSTRUMENTOR: &str = "hatchet";

/// A count as the `i64` attribute Go records (`attribute.Int`):
/// `tracing-opentelemetry` would write a `u64` as a string.
fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// Triggering one run: `hatchet.run_workflow`, a producer span naming the
/// workflow as it was declared — before the namespace and lowercasing, as
/// Go records `w.declaration.Name()` (`sdks/go/workflow.go:940-946`). The
/// run's id is recorded as `hatchet.child_workflow_run_id` once the engine
/// has given one (`:1057`).
pub(crate) fn run_workflow(name: &str) -> Span {
    tracing::info_span!(
        "hatchet.run_workflow",
        otel.kind = "producer",
        otel.status_code = Empty,
        otel.status_description = Empty,
        instrumentor = INSTRUMENTOR,
        hatchet.workflow_name = name,
        hatchet.child_workflow_run_id = Empty,
    )
}

/// Triggering many runs of one workflow: one `hatchet.run_workflows` span,
/// whose traceparent every item carries (`sdks/go/workflow.go:1070-1077,
/// 1151`).
pub(crate) fn run_workflows(name: &str, runs: usize) -> Span {
    tracing::info_span!(
        "hatchet.run_workflows",
        otel.kind = "producer",
        otel.status_code = Empty,
        otel.status_description = Empty,
        instrumentor = INSTRUMENTOR,
        hatchet.workflow_name = name,
        hatchet.num_workflows = count(runs),
    )
}

/// Marks `span` as having succeeded (`SetStatus(codes.Ok, "")`).
fn record_ok(span: &Span) {
    span.record("otel.status_code", "ok");
}

/// Marks `span` as having failed with `message`
/// (`SetStatus(codes.Error, err.Error())`).
fn record_error(span: &Span, message: &str) {
    span.record("otel.status_description", message);
}

/// [`record_ok`] or [`record_error`], from how `result` came out.
pub(crate) fn record_result<T, E: std::fmt::Display>(span: &Span, result: &Result<T, E>) {
    match result {
        Ok(_) => record_ok(span),
        Err(error) => record_error(span, &error.to_string()),
    }
}
