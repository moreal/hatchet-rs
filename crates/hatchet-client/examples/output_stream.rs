//! Reading a run's output while it runs: the handler publishes progress
//! with `Context::put_stream`, and the client side reads it back with
//! `Client::runs().stream_by_metadata(..)`.
//!
//!     cargo run -p hatchet-client --example output_stream
//!
//! The subscription is opened **before** the run is triggered, and that is
//! the point of the example. Chunks are not stored: the engine sends each
//! one to whoever is subscribed at that moment, so a subscription opened
//! after the trigger can miss the first chunks of a handler that starts
//! publishing straight away. A run id does not exist until the run is
//! triggered, so "subscribe first" is only possible by metadata — a tag
//! this process puts on the run and subscribes to.
//!
//! Each chunk carries the run it belongs to (`run_id`), the task run that
//! published it (`task_run_id`) and its place in that task's sequence
//! (`index`), so one subscription can cover several runs and still say
//! which said what.

use std::time::Duration;

use hatchet_client::{Client, Context, Error, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
struct Document {
    title: String,
    words: usize,
}

#[derive(Debug, Deserialize, Serialize)]
struct Summary {
    words: usize,
}

#[tokio::main]
async fn main() -> hatchet_client::Result<()> {
    tracing_subscriber::fmt::init();
    let client = Client::from_env()?;

    let summarise = TaskBuilder::<Document, Summary>::new("summarise").handler(
        |ctx: Context, input: Document| async move {
            for word in 0..input.words {
                // Whatever the run has before it has an answer. A chunk
                // that does not reach the engine is not worth failing the
                // whole task over, so no `?`.
                if let Err(error) = ctx
                    .put_stream(format!("word {word} of {}", input.words))
                    .await
                {
                    tracing::warn!(%error, "a chunk was not published");
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            Ok(Summary { words: input.words })
        },
    );

    let worker = client
        .worker("output-stream-example")
        .register(&summarise)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    // A tag this process invents, so the subscription matches this run and
    // nothing else on the tenant.
    let tag = format!("example-{}", std::process::id());

    // Subscribe first. Nothing can be published before the engine knows we
    // are here.
    let mut chunks = client
        .runs()
        .stream_by_metadata("job", tag.as_str())
        .await?;

    let run = summarise
        .run_no_wait(
            &client,
            &Document {
                title: "the report".to_string(),
                words: 5,
            },
            RunOpts::default().metadata("job", tag.as_str()),
        )
        .await?;
    println!("started run {}", run.id());

    let mut seen = 0;
    while seen < 5 {
        // The stream covers runs that do not exist yet, so nothing ends it
        // on its own: the time limit is this caller's own.
        let chunk = tokio::time::timeout(Duration::from_secs(60), chunks.next())
            .await
            .expect("the run produced no chunk for a minute");
        match chunk {
            Some(Ok(chunk)) if chunk.run_id == run.id() => {
                println!("  [{:?}] {}", chunk.index, chunk.payload);
                seen += 1;
            }
            // Another run with the same tag; not ours to print.
            Some(Ok(_)) => {}
            // One chunk did not make it. The rest still will.
            Some(Err(Error::StreamGap { expected, got, .. })) => {
                println!("  (missed chunks {expected}..{got})");
            }
            Some(Err(error)) => return Err(error),
            None => break,
        }
    }
    // Dropping the stream closes the subscription.
    drop(chunks);

    let summary = run.result().await?;
    shutdown.shutdown();
    running.await.expect("the worker task panicked")?;
    println!(
        "read {seen} chunk(s) of run {} while it worked; it summarised {} word(s)",
        run.id(),
        summary.words,
    );
    Ok(())
}
