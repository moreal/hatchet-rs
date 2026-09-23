//! The W3C trace context a run carries in its additional metadata: its
//! `traceparent`, under the key the official SDKs write and read
//! (`sdks/go/workflow.go:29-48`,
//! `sdks/python/hatchet_sdk/opentelemetry/instrumentor.py:143`), so a trace
//! started here can continue in a Go or Python worker.
//!
//! `tracestate` is not carried: Go's trigger path keeps only `traceparent`
//! (`workflow.go:36-46`) and its worker reads only `traceparent`
//! (`sdks/go/opentelemetry/middleware.go:31-38`). The value is built here
//! rather than through a `TextMapPropagator`: the W3C one lives in
//! `opentelemetry_sdk`, which this crate does not link.

use opentelemetry::trace::{SpanContext, TraceContextExt};
use serde_json::{Map, Value};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The additional-metadata key the trace context travels under.
const KEY: &str = "traceparent";

/// `context` as a version-00 `traceparent`
/// (`00-<32 hex trace id>-<16 hex span id>-<2 hex flags>`, lowercase, W3C
/// Trace Context §3.2), or `None` for a context that names no span — an
/// all-zero trace or span id, which the format does not allow.
fn format(context: &SpanContext) -> Option<String> {
    context.is_valid().then(|| {
        format!(
            "00-{}-{}-{:02x}",
            context.trace_id(),
            context.span_id(),
            context.trace_flags().to_u8()
        )
    })
}

/// Writes `span`'s `traceparent` into `metadata` — a run's additional
/// metadata, the JSON object `trigger::request` serializes — replacing a
/// value already there, as the official SDKs do (`sdks/go/workflow.go:46`,
/// `instrumentor.py:261-264`).
///
/// Leaves `metadata` alone when `span` has no valid OpenTelemetry context:
/// no `tracing-opentelemetry` layer (of the version this crate is built
/// against) on the subscriber, or `span` disabled by a filter. Then a value
/// the caller put there — manual propagation — goes through as it was.
pub(crate) fn inject(span: &Span, metadata: &mut Option<String>) {
    let context = span.context();
    let Some(value) = format(context.span().span_context()) else {
        return;
    };
    let mut object = match metadata.as_deref() {
        None => Map::new(),
        Some(raw) => match serde_json::from_str::<Map<String, Value>>(raw) {
            Ok(object) => object,
            // Not an object, so not something this SDK wrote: not ours to
            // rewrite either.
            Err(_) => return,
        },
    };
    if let Some(previous) = object.get(KEY).and_then(Value::as_str)
        && previous != value
    {
        tracing::debug!(
            previous,
            "replacing a run's `traceparent` with this trigger's own, as the official SDKs do"
        );
    }
    object.insert(KEY.to_string(), Value::String(value));
    if let Ok(raw) = serde_json::to_string(&object) {
        *metadata = Some(raw);
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::{SpanId, TraceFlags, TraceId, TraceState, TracerProvider as _};
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use serde_json::json;
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    fn context(trace: &str, span: &str, flags: TraceFlags) -> SpanContext {
        SpanContext::new(
            TraceId::from_hex(trace).unwrap(),
            SpanId::from_hex(span).unwrap(),
            flags,
            false,
            TraceState::NONE,
        )
    }

    /// Runs `f` with an OpenTelemetry layer on this thread's subscriber.
    fn traced<R>(f: impl FnOnce() -> R) -> R {
        let provider = SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("unit")));
        tracing::subscriber::with_default(subscriber, f)
    }

    fn object(raw: Option<&str>) -> Value {
        serde_json::from_str(raw.expect("metadata was written")).expect("metadata is JSON")
    }

    #[test]
    fn a_sampled_context_is_a_version_00_traceparent() {
        let sampled = context(
            "4bf92f3577b34da6a3ce929d0e0e4736",
            "00f067aa0ba902b7",
            TraceFlags::SAMPLED,
        );
        assert_eq!(
            format(&sampled).as_deref(),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );
    }

    #[test]
    fn an_unsampled_context_keeps_its_flags_and_leading_zeros() {
        let unsampled = context(
            "000000000000000000000000000000ab",
            "00000000000000cd",
            TraceFlags::NOT_SAMPLED,
        );
        assert_eq!(
            format(&unsampled).as_deref(),
            Some("00-000000000000000000000000000000ab-00000000000000cd-00")
        );
    }

    #[test]
    fn upper_case_hex_comes_out_lower_case() {
        let upper = context(
            "4BF92F3577B34DA6A3CE929D0E0E4736",
            "00F067AA0BA902B7",
            TraceFlags::SAMPLED,
        );
        assert_eq!(
            format(&upper).as_deref(),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );
    }

    /// W3C Trace Context §3.2.2.3–4: an all-zero trace id or span id is
    /// invalid, so there is nothing to carry.
    #[test]
    fn an_invalid_context_is_no_traceparent() {
        assert_eq!(format(&SpanContext::NONE), None);
        let zero_trace = context(
            "00000000000000000000000000000000",
            "00f067aa0ba902b7",
            TraceFlags::SAMPLED,
        );
        assert_eq!(format(&zero_trace), None);
        let zero_span = context(
            "4bf92f3577b34da6a3ce929d0e0e4736",
            "0000000000000000",
            TraceFlags::SAMPLED,
        );
        assert_eq!(format(&zero_span), None);
    }

    #[test]
    fn inject_writes_the_spans_traceparent_beside_every_other_key() {
        traced(|| {
            let span = tracing::info_span!("trigger");
            let mut metadata = Some(r#"{"customer":"acme","n":1}"#.to_string());
            inject(&span, &mut metadata);
            let expected = format(span.context().span().span_context())
                .expect("the layer gave the span a valid context");
            assert_eq!(
                object(metadata.as_deref()),
                json!({"customer": "acme", "n": 1, "traceparent": expected})
            );
        });
    }

    #[test]
    fn inject_makes_an_object_when_there_was_no_metadata() {
        traced(|| {
            let span = tracing::info_span!("trigger");
            let mut metadata = None;
            inject(&span, &mut metadata);
            let expected = format(span.context().span().span_context()).unwrap();
            assert_eq!(
                object(metadata.as_deref()),
                json!({"traceparent": expected})
            );
        });
    }

    /// As Go (`sdks/go/workflow.go:46`) and Python (`instrumentor.py:261-264`)
    /// do: the trigger's own span is the more precise parent.
    #[test]
    fn inject_replaces_a_traceparent_already_there() {
        traced(|| {
            let span = tracing::info_span!("trigger");
            let mut metadata = Some(
                r#"{"traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}"#
                    .to_string(),
            );
            inject(&span, &mut metadata);
            let expected = format(span.context().span().span_context()).unwrap();
            assert_eq!(
                object(metadata.as_deref()),
                json!({"traceparent": expected})
            );
        });
    }

    /// No OpenTelemetry layer: nothing to carry, and a caller's own value —
    /// manual propagation — goes through untouched.
    #[test]
    fn inject_leaves_metadata_alone_without_a_layer() {
        let span = tracing::info_span!("no layer here");
        let original =
            r#"{"traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}"#;
        let mut metadata = Some(original.to_string());
        inject(&span, &mut metadata);
        assert_eq!(metadata.as_deref(), Some(original));

        let mut none = None;
        inject(&span, &mut none);
        assert_eq!(none, None);
    }

    #[test]
    fn inject_leaves_metadata_that_is_not_an_object_alone() {
        traced(|| {
            let span = tracing::info_span!("trigger");
            let mut metadata = Some("[1,2]".to_string());
            inject(&span, &mut metadata);
            assert_eq!(metadata.as_deref(), Some("[1,2]"));
        });
    }
}
