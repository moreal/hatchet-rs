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

use std::sync::Once;

use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use serde_json::{Map, Value};
use tracing::Span;
use tracing_opentelemetry::{OpenTelemetrySpanExt, SetParentError};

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

/// The trace context a run's additional metadata names: its `traceparent`,
/// as a remote parent — the one key Go's middleware extracts
/// (`sdks/go/opentelemetry/middleware.go:30-38`). `None` when there is no
/// metadata, no such key, or a value that does not parse; then the run
/// starts a trace of its own.
///
/// Only `traceparent` is read. A `tracestate` beside it is neither read nor
/// touched: the metadata the handler sees is the metadata that arrived.
pub(crate) fn extract(metadata: Option<&str>) -> Option<opentelemetry::Context> {
    let parent = from_metadata(metadata?)?;
    Some(opentelemetry::Context::new().with_remote_span_context(parent))
}

/// Makes the run `span` stands for a child of the trace [`extract`] finds in
/// the action's additional metadata. Nothing to extract: `span` stays a root.
///
/// Must be called before `span` is first entered: an OpenTelemetry span's
/// parent is fixed when it starts.
pub(crate) fn continue_from(span: &Span, metadata: Option<&str>) {
    let Some(parent) = extract(metadata) else {
        return;
    };
    if let Err(SetParentError::LayerNotFound) = span.set_parent(parent) {
        warn_once_without_a_layer();
    }
}

/// The `traceparent` in a run's additional metadata (a JSON object), if
/// there is one that parses. Anything else there — a number, an object, a
/// key spelled another way — is ignored: v0.80.0 hands a run whatever its
/// trigger put under the key.
fn from_metadata(raw: &str) -> Option<SpanContext> {
    let object: Map<String, Value> = serde_json::from_str(raw).ok()?;
    parse(object.get(KEY)?.as_str()?)
}

/// Reads a `traceparent` as W3C Trace Context §3.2 defines it: lowercase hex
/// fields `version-trace_id-parent_id-flags`, version `ff` forbidden, an
/// all-zero trace or span id invalid, and only a version other than `00`
/// allowed to carry more fields after the fourth. Anything else is `None` —
/// ignored, as Go's propagator ignores it. Only the `sampled` flag is kept,
/// the one flag the specification defines.
fn parse(value: &str) -> Option<SpanContext> {
    let mut fields = value.split('-');
    let version = fields.next()?;
    let trace_id = fields.next()?;
    let span_id = fields.next()?;
    let flags = fields.next()?;
    if !is_lower_hex(version, 2) || version == "ff" {
        return None;
    }
    if version == "00" && fields.next().is_some() {
        return None;
    }
    if !is_lower_hex(trace_id, 32) || !is_lower_hex(span_id, 16) || !is_lower_hex(flags, 2) {
        return None;
    }
    let flags = u8::from_str_radix(flags, 16).ok()?;
    let context = SpanContext::new(
        TraceId::from_hex(trace_id).ok()?,
        SpanId::from_hex(span_id).ok()?,
        TraceFlags::new(flags) & TraceFlags::SAMPLED,
        true,
        TraceState::NONE,
    );
    context.is_valid().then_some(context)
}

/// `field` is exactly `len` lowercase hex digits. `from_hex` alone would take
/// uppercase and a leading `+`, which the specification does not.
fn is_lower_hex(field: &str, len: usize) -> bool {
    field.len() == len
        && field
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A trace that should have continued and could not: `otel` is on, a run
/// arrived with a `traceparent`, and the subscriber has no layer this crate
/// can reach — none at all, or one of another `tracing-opentelemetry` line
/// than the 0.33 this crate is built on. A setup mistake rather than an
/// event, so it is said once per process.
fn warn_once_without_a_layer() {
    static WARNED: Once = Once::new();
    WARNED.call_once(|| {
        tracing::warn!(
            "a run arrived with a `traceparent`, but the subscriber has no \
             tracing-opentelemetry 0.33 layer this SDK can reach, so the trace does not \
             continue here; see the `otel` feature in hatchet-client's README"
        );
    });
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::TracerProvider as _;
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

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const SPAN: &str = "00f067aa0ba902b7";
    const VALID: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn a_version_00_traceparent_is_a_remote_sampled_context() {
        let parsed = parse(VALID).expect("a valid traceparent");
        assert_eq!(parsed.trace_id(), TraceId::from_hex(TRACE).unwrap());
        assert_eq!(parsed.span_id(), SpanId::from_hex(SPAN).unwrap());
        assert!(parsed.is_sampled());
        assert!(parsed.is_remote(), "it came from another process");
    }

    #[test]
    fn parse_and_format_round_trip() {
        for value in [
            VALID,
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
        ] {
            assert_eq!(format(&parse(value).unwrap()).as_deref(), Some(value));
        }
    }

    /// W3C Trace Context §3.2.4: a later version may append fields.
    #[test]
    fn a_later_version_may_carry_more_fields() {
        let later = "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-what-comes-next";
        assert!(parse(later).is_some());
    }

    /// Only `sampled` is defined; unknown bits are not passed on.
    #[test]
    fn only_the_sampled_flag_is_kept() {
        let parsed = parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-ff").unwrap();
        assert_eq!(parsed.trace_flags(), TraceFlags::SAMPLED);
    }

    /// Everything Task 0 saw an engine hand a worker that is not a valid
    /// traceparent (v0.80.0 keeps all of it; v0.107.0 keeps version `ff`,
    /// all-zero ids and uppercase): quietly nothing.
    #[test]
    fn malformed_traceparents_are_ignored() {
        for value in [
            "",
            "not-a-traceparent",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
            "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
            "00-+bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1",
            "0-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        ] {
            assert!(parse(value).is_none(), "{value:?} must not parse");
        }
    }

    #[test]
    fn from_metadata_reads_that_one_key() {
        assert!(from_metadata(&format!(r#"{{"traceparent":"{VALID}","other":1}}"#)).is_some());
        assert!(from_metadata(&format!(r#"{{"Traceparent":"{VALID}"}}"#)).is_none());
        assert!(from_metadata(r#"{"traceparent":7}"#).is_none());
        assert!(from_metadata(r#"{"traceparent":""}"#).is_none());
        assert!(from_metadata(r#"{"traceparent":null}"#).is_none());
        assert!(from_metadata("not json").is_none());
        assert!(from_metadata("[]").is_none());
    }

    #[test]
    fn extract_names_the_remote_parent_or_nothing() {
        let tracestate = format!(r#"{{"traceparent":"{VALID}","tracestate":"vendor=1"}}"#);
        let context = extract(Some(&tracestate)).expect("a parent");
        let parent = context.span().span_context().clone();
        assert_eq!(parent.trace_id(), TraceId::from_hex(TRACE).unwrap());
        assert!(parent.is_remote());
        assert!(extract(None).is_none());
        assert!(extract(Some(r#"{"customer":"acme"}"#)).is_none());
    }

    #[test]
    fn continue_from_puts_the_span_under_the_remote_parent() {
        traced(|| {
            let span = tracing::info_span!("run");
            continue_from(&span, Some(&format!(r#"{{"traceparent":"{VALID}"}}"#)));
            let context = span.context();
            let own = context.span().span_context().clone();
            assert_eq!(own.trace_id(), TraceId::from_hex(TRACE).unwrap());
            assert_ne!(
                own.span_id(),
                SpanId::from_hex(SPAN).unwrap(),
                "a span of its own"
            );
        });
    }

    #[test]
    fn continue_from_without_a_traceparent_leaves_a_root() {
        traced(|| {
            let span = tracing::info_span!("run");
            continue_from(&span, Some(r#"{"customer":"acme"}"#));
            continue_from(&span, None);
            let context = span.context();
            assert_ne!(
                context.span().span_context().trace_id(),
                TraceId::from_hex(TRACE).unwrap()
            );
        });
    }
}
