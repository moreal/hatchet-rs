//! Routing a task to a specific worker by label: two workers register the
//! same task, one labelled `os=linux` and the other `os=macos`, and the task
//! requires `os=linux` — so the engine only ever hands it to the first one.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example worker_labels

use hatchet_client::{Client, Context, DesiredLabel, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct RanOn {
    worker_id: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;

    let picky = TaskBuilder::<(), RanOn>::new("picky-task")
        .worker_label("os", DesiredLabel::eq("linux").required())
        .handler(|ctx: Context, _input: ()| async move {
            Ok(RanOn {
                worker_id: ctx.worker_id().to_string(),
            })
        });

    // Both workers register the task, so the engine really has a choice —
    // and picks the one whose label the task requires.
    let linux_worker = client
        .worker("worker-labels-example-linux")
        .label("os", "linux")
        .register(&picky)
        .build()
        .await?;
    let macos_worker = client
        .worker("worker-labels-example-macos")
        .label("os", "macos")
        .register(&picky)
        .build()
        .await?;
    let linux_worker_id = linux_worker.id().to_string();

    let linux_shutdown = linux_worker.shutdown_handle();
    let macos_shutdown = macos_worker.shutdown_handle();
    let linux_running = tokio::spawn(linux_worker.run());
    let macos_running = tokio::spawn(macos_worker.run());

    let result = picky.run(&client, &(), RunOpts::default()).await;

    linux_shutdown.shutdown();
    macos_shutdown.shutdown();
    linux_running.await??;
    macos_running.await??;

    let ran_on = result?;
    println!(
        "ran on worker {} (the linux-labelled worker is {}); matched: {}",
        ran_on.worker_id,
        linux_worker_id,
        ran_on.worker_id == linux_worker_id
    );
    Ok(())
}
