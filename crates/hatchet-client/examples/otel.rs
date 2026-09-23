//! One trace from a trigger, through the worker's run, to a child run it
//! starts.
//!
//! Needs the `otel` feature, which carries the trace across the engine in
//! each run's `traceparent`. The spans are this SDK's own `tracing` spans;
//! a `tracing-opentelemetry` layer hands them to OpenTelemetry, and any
//! exporter works the same way from there (OTLP to a collector, above all).
//! This example uses `opentelemetry_sdk`'s in-memory exporter (a
//! dev-dependency of this crate) and prints the trace ids by hand, so it
//! needs no exporter crate beyond that.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example otel --features otel

use std::collections::BTreeSet;
use std::time::Duration;

use hatchet_client::{Client, Context, RunOpts, TaskBuilder};
use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use serde_json::{Value, json};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Every span is exported as it ends: right for an example, where the
    // process is about to exit. A service would batch, and export over OTLP.
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    // At `INFO` and above only: this SDK's own spans are all `INFO`, but
    // tonic/h2/tower log a great deal below that, and none of it belongs to
    // one of this example's traces — each such span would otherwise show up
    // as a trace of its own below.
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_filter(LevelFilter::INFO))
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("otel-example"))
                .with_filter(LevelFilter::INFO),
        )
        .init();

    let client = Client::from_env()?;

    let shout =
        TaskBuilder::<Value, Value>::new("shout").handler(|_ctx, input: Value| async move {
            let word = input["word"].as_str().unwrap_or_default().to_uppercase();
            Ok(json!({"word": word}))
        });
    let greet = TaskBuilder::<Value, Value>::new("greet").handler({
        let shout = shout.clone();
        move |ctx: Context, input: Value| {
            let shout = shout.clone();
            async move {
                // The handler runs inside its run's span: this reads the
                // trace it continued from the `traceparent` the trigger
                // below wrote into the run's metadata.
                let current = opentelemetry::Context::current();
                println!(
                    "worker continued trace {}",
                    current.span().span_context().trace_id()
                );
                // Spawned from inside the handler, this child's trigger —
                // and the child run it starts across the engine — join the
                // same trace; `main` waits for it below, outside this span,
                // once `greet` itself has reported.
                let child_run_id = ctx.spawn(&shout, &input, RunOpts::default()).await?;
                Ok(json!({"child_run_id": child_run_id}))
            }
        }
    });

    let worker = client
        .worker("otel-example")
        .slots(2)
        .register(&greet)
        .register(&shout)
        .build()
        .await?;
    // Take the shutdown handle before `run`, which consumes the worker; run
    // it in the background so this process can trigger work against it.
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    // The caller's own span: `greet.run` below opens its
    // `hatchet.run_workflow` span as a child of whatever is current, so
    // triggering inside this one makes the whole run part of this trace.
    let caller_span = tracing::info_span!("caller");
    let caller_trace = caller_span.context().span().span_context().trace_id();
    println!("caller trace {caller_trace}");

    let result = greet
        .run(&client, &json!({"word": "hatchet"}), RunOpts::default())
        .instrument(caller_span)
        .await;

    // The child's own output, fetched once `greet` (its parent) has already
    // reported: `shout` runs concurrently with `greet`'s own reporting, so
    // by now the engine has usually already finished it too.
    let greeting = match &result {
        Ok(greeted) => {
            let child_run_id = greeted["child_run_id"].as_str().unwrap_or_default();
            let mut word = None;
            for _ in 0..20 {
                let details = client.runs().details(child_run_id).await?;
                if let Ok(output) = details.output_of::<Value, Value>(&shout) {
                    word = output["word"].as_str().map(str::to_string);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            word.map(|word| format!("hello, {word}"))
        }
        Err(_) => None,
    };

    // Stop the worker whether the run succeeded or not, so this process
    // always terminates on its own.
    shutdown.shutdown();
    running.await??;

    // Read before `shutdown`, which some exporters clear their buffer on.
    let spans = exporter.get_finished_spans()?;
    let trace_ids: BTreeSet<_> = spans
        .iter()
        .map(|span| span.span_context.trace_id().to_string())
        .collect();
    println!(
        "{} span(s) exported, {} distinct trace id(s): {trace_ids:?}",
        spans.len(),
        trace_ids.len()
    );
    provider.shutdown()?;

    result?;
    println!(
        "worker returned: {}",
        greeting.unwrap_or_else(|| "<child did not report in time>".to_string())
    );
    Ok(())
}
