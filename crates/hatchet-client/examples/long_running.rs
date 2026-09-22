//! A long-running handler: it periodically extends its own timeout with
//! `Context::refresh_timeout`, reports progress with `Context::log` and
//! `Context::put_stream`, and watches `Context::cancelled()` in a `select!`
//! so it stops promptly if the run is cancelled.
//!
//! Run it the normal way and it sits there, registered and waiting, until you
//! stop it with Ctrl-C:
//!
//!     cargo run -p hatchet-client --example long_running
//!
//! While it is up, trigger a run of the `crunch` task from another terminal
//! (or the Hatchet dashboard) and watch its logs and progress stream appear
//! there; cancelling that run — from another process via
//! `client.runs().cancel([run_id])` or `handle.cancel()`, or from the
//! dashboard — is what proves `ctx.cancelled()` fires. A handler has no other
//! way to learn a cancellation happened.
//!
//! For a bounded demonstration that needs no dashboard, set
//! `LONG_RUNNING_ONE_SHOT=1`: the example then triggers a longer run itself,
//! waits for it to complete two iterations, and cancels it from the client
//! side with `handle.cancel()` — the public API this crate gives an
//! application, rather than the generated `AdminServiceClient` an
//! integration test would reach for. The run then ends as
//! `Error::RunCancelled`, **not a failure**: the engine records a cancelled
//! task with an error it never filled in and no output, and this SDK reports
//! that shape as its own error variant precisely so a caller can tell "someone
//! stopped this on purpose" apart from "this task failed" — retrying a
//! cancellation would undo the very thing that was asked for.
//!
//!     LONG_RUNNING_ONE_SHOT=1 cargo run -p hatchet-client --example long_running

use std::time::Duration;

use hatchet_client::{Client, Context, RunOpts, TaskBuilder, TaskError};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Job {
    iterations: u32,
}

#[derive(Deserialize, Serialize)]
struct Progress {
    completed: u32,
}

/// How long each iteration sleeps, and how far ahead each timeout refresh
/// reaches.
const STEP: Duration = Duration::from_secs(2);

async fn crunch(ctx: Context, input: Job) -> Result<Progress, TaskError> {
    for iteration in 0..input.iterations {
        // A log line or a stream chunk that does not reach the engine is not
        // worth failing — and retrying — the whole task over.
        if let Err(error) = ctx
            .log(format!(
                "working on iteration {iteration} of {}",
                input.iterations
            ))
            .await
        {
            tracing::warn!(%error, "the log line was not delivered");
        }
        if let Err(error) = ctx.put_stream(iteration.to_string().into_bytes()).await {
            tracing::warn!(%error, "the progress chunk was not delivered");
        }

        // Ask for more time before the next step. The margin is four times
        // the step so one refresh covers the coming sleep several times over:
        // a slow log, stream or refresh round trip then still cannot let the
        // deadline lapse in the middle of an iteration.
        ctx.refresh_timeout(STEP * 4).await?;

        tokio::select! {
            () = ctx.cancelled() => {
                return Err(TaskError::new("cancelled"));
            }
            () = tokio::time::sleep(STEP) => {}
        }
    }
    Ok(Progress {
        completed: input.iterations,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;
    let crunch_task = TaskBuilder::new("crunch")
        .execution_timeout(Duration::from_secs(10 * 60))
        .handler(crunch);

    let worker = client
        .worker("long-running-example")
        .register(&crunch_task)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();

    if std::env::var("LONG_RUNNING_ONE_SHOT").is_ok() {
        let running = tokio::spawn(worker.run());

        // Ten iterations so there is plenty of run left when the cancel
        // lands; `run_no_wait` hands back a handle instead of waiting, which
        // is what lets this process cancel the run instead of just watching
        // it finish.
        let handle = crunch_task
            .run_no_wait(&client, &Job { iterations: 10 }, RunOpts::default())
            .await?;

        // Let it report two iterations of progress, then stop it — the
        // public API for that, not the generated `AdminServiceClient` an
        // integration test reaches for.
        tokio::time::sleep(STEP * 3).await;
        handle.cancel().await?;
        let result = handle.result().await;

        shutdown.shutdown();
        running.await??;

        match result {
            Err(hatchet_client::Error::RunCancelled { run_id, .. }) => {
                println!(
                    "one-shot run {run_id} ended as Error::RunCancelled: cancelled from \
                     the client side, not a failure"
                );
            }
            Ok(progress) => {
                println!(
                    "one-shot run somehow completed {} iteration(s) before the cancel landed",
                    progress.completed
                );
            }
            Err(other) => return Err(other.into()),
        }
    } else {
        println!(
            "waiting for work; trigger a run of `crunch` (by name, or from the dashboard), \
             then Ctrl-C — or cancel the run itself from the dashboard — when you are done"
        );
        worker.run_until_shutdown().await?;
        println!("worker shut down");
    }
    Ok(())
}
