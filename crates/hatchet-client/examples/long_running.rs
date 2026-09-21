//! A long-running handler: it periodically extends its own timeout with
//! `Context::refresh_timeout`, reports progress with `Context::log` and
//! `Context::put_stream`, and watches `Context::cancelled()` in a `select!`
//! so it stops promptly if the engine cancels the run.
//!
//! Run it the normal way and it sits there, registered and waiting, until you
//! stop it with Ctrl-C:
//!
//!     cargo run -p hatchet-client --example long_running
//!
//! While it is up, trigger a run of the `crunch` task from another terminal
//! (or the Hatchet dashboard) and watch its logs and progress stream appear
//! there; cancelling that run from the dashboard is what proves
//! `ctx.cancelled()` fires — a handler has no other way to learn it happened.
//!
//! For a bounded demonstration that needs no dashboard, set
//! `LONG_RUNNING_ONE_SHOT=1`: the example then also triggers one short run
//! itself, waits for it to finish, and exits.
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
                return Err(TaskError::new("cancelled from the dashboard"));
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
        let result = crunch_task
            .run(&client, &Job { iterations: 3 }, RunOpts::default())
            .await;

        shutdown.shutdown();
        running.await??;

        let progress = result?;
        println!("one-shot run completed {} iteration(s)", progress.completed);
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
