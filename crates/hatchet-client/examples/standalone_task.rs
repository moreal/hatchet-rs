//! The smallest useful shape of this SDK: declare one task, register it on a
//! worker, trigger a run from the same process, and print what came back.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md` for how
//! to start one and set `HATCHET_CLIENT_TOKEN`, `HATCHET_CLIENT_HOST_PORT`,
//! and `HATCHET_CLIENT_TLS_STRATEGY`):
//!
//!     cargo run -p hatchet-client --example standalone_task

use hatchet_client::{Client, Context, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Greeting {
    name: String,
}

#[derive(Deserialize, Serialize)]
struct Greeted {
    message: String,
}

async fn greet(_ctx: Context, input: Greeting) -> Result<Greeted, hatchet_client::TaskError> {
    Ok(Greeted {
        message: format!("Hello, {}!", input.name),
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;
    let greet_task = TaskBuilder::new("greet").handler(greet);

    let worker = client
        .worker("standalone-task-example")
        .register(&greet_task)
        .build()
        .await?;
    // Take the shutdown handle before `run`, which consumes the worker; run
    // it in the background so this process can trigger work against it.
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    let result = greet_task
        .run(
            &client,
            &Greeting {
                name: "Hatchet".to_string(),
            },
            RunOpts::default(),
        )
        .await;

    // Stop the worker whether the run succeeded or not, so this process
    // always terminates on its own.
    shutdown.shutdown();
    running.await??;

    let greeted = result?;
    println!("worker returned: {}", greeted.message);
    Ok(())
}
