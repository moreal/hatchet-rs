//! A two-task DAG: `fetch` runs first, and `summarize` runs after it and
//! reads what `fetch` produced with `Context::parent_output`.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example dag_workflow

use hatchet_client::{Client, Context, RunOpts, TaskBuilder, Workflow};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Order {
    id: String,
    items: u32,
}

#[derive(Clone, Deserialize, Serialize)]
struct Fetched {
    total: u32,
}

#[derive(Deserialize, Serialize)]
struct Summary {
    message: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;

    let fetch =
        TaskBuilder::<Order, Fetched>::new("fetch").handler(|_ctx, order: Order| async move {
            // Pretend to look the order's price up somewhere.
            Ok(Fetched {
                total: order.items * 7,
            })
        });

    // `Context::parent_output` is typed by the parent's own declaration, so
    // `summarize`'s handler keeps a clone of `fetch` — the original is moved
    // into the workflow below. Attaching `.parent(&fetch)` also has to happen
    // before that move.
    let fetch_for_handler = fetch.clone();
    let summarize = TaskBuilder::<Order, Summary>::new("summarize")
        .handler(move |ctx: Context, order: Order| {
            let fetch = fetch_for_handler.clone();
            async move {
                let fetched: Fetched = ctx.parent_output(&fetch)?;
                Ok(Summary {
                    message: format!(
                        "order {} has {} item(s) worth {}",
                        order.id, order.items, fetched.total
                    ),
                })
            }
        })
        .parent(&fetch);

    // Kept for reading the run's output by task handle after both tasks are
    // moved into the workflow.
    let fetch_handle = fetch.clone();
    let summarize_handle = summarize.clone();
    let workflow = Workflow::new("dag-workflow-example")
        .task(fetch)
        .task(summarize);

    let worker = client
        .worker("dag-workflow-example")
        .register(&workflow)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    let result = workflow
        .run(
            &client,
            &Order {
                id: "ord-42".to_string(),
                items: 3,
            },
            RunOpts::default(),
        )
        .await;

    shutdown.shutdown();
    running.await??;

    let workflow_result = result?;
    let fetched = workflow_result.output(&fetch_handle)?;
    let summary = workflow_result.output(&summarize_handle)?;
    println!(
        "fetch produced a total of {}; summarize said: {}",
        fetched.total, summary.message
    );
    Ok(())
}
