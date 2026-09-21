//! A two-task DAG: `fetch` runs first, and `summarize` runs after it and
//! reads what `fetch` produced with `Context::parent_output`.
//!
//! The workflow also declares an on-failure task: a task that is not part of
//! the DAG and runs once, only when something in the workflow failed, to see
//! what went wrong through `Context::step_run_errors`. This run succeeds, so
//! it stays quiet.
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
    // `summarize`'s handler keeps a clone of `fetch`.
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

    // Runs once if anything in the workflow fails, with the workflow's own
    // input, and can see what went wrong. Its own output is discarded.
    let cleanup =
        TaskBuilder::<Order, ()>::new("cleanup").handler(|ctx: Context, order: Order| async move {
            for (task, error) in ctx.step_run_errors() {
                eprintln!("order {}: task {task} failed: {error}", order.id);
            }
            Ok(())
        });

    let workflow = Workflow::new("dag-workflow-example")
        .task(&fetch)
        .task(&summarize)
        .on_failure(&cleanup);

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
    let fetched = workflow_result.output(&fetch)?;
    let summary = workflow_result.output(&summarize)?;
    println!(
        "fetch produced a total of {}; summarize said: {}",
        fetched.total, summary.message
    );
    Ok(())
}
