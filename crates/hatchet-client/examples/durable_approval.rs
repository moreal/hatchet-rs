//! A durable approval: the task memoises its quote, then waits up to an hour
//! for an `approved` event — expressed as a *condition* of the wait, not a
//! `select!` race, because cutting a durable wait short with `select!` or
//! `tokio::time::timeout` would make the next attempt take a different path
//! and fail as non-deterministic (see `DurableContext`'s "Determinism"
//! section). Kill the worker while it waits and start it again — the run
//! picks up where the engine left it, without quoting twice.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example durable_approval

use std::time::Duration;

use hatchet_client::{Client, Condition, EvictionPolicy, PushOpts, RunOpts, TaskBuilder, any_of};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Clone, Deserialize, Serialize)]
struct Order {
    id: String,
}

#[derive(Deserialize, Serialize)]
struct Outcome {
    quote_id: String,
    approved: bool,
}

/// How long the task waits for the `approved` event before giving up and
/// treating the order as declined. An hour in a real deployment; this
/// example pushes the event itself long before that, so the deadline is only
/// ever the fallback.
const APPROVAL_DEADLINE: Duration = Duration::from_secs(3600);

/// How long this example waits for its own signals before giving up.
const WAIT_LIMIT: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;

    // Reports once the task has memoised its quote and started waiting, so
    // this process knows the `approved` event will actually be waited for
    // rather than arriving before anyone is listening.
    let (quoted, mut quoted_rx) = mpsc::unbounded_channel();

    let approve = TaskBuilder::<Order, Outcome>::new("approve")
        // Let the worker hand this run back while it merely waits, freeing
        // the durable slot it would otherwise hold for up to an hour; the
        // engine assigns it again — from the top, memoised quote included —
        // as soon as the `approved` event or the deadline arrives.
        .eviction_policy(EvictionPolicy::ttl(Duration::from_secs(15 * 60)))
        .durable_handler(move |ctx, order: Order| {
            let quoted = quoted.clone();
            async move {
                // Computed once per task run, however many times the engine
                // replays this handler: a worker that dies mid-wait comes back
                // to the *same* quote id rather than a fresh one.
                let quote_id: String = ctx
                    .memo(&format!("quote-{}", order.id), || async {
                        Ok(format!("Q-{}", order.id))
                    })
                    .await?;
                let _ = quoted.send(());

                // Whichever comes first: the approval, or the deadline. Both are
                // conditions of the *same* wait, so a replay after a worker
                // restart reaches this exact request again instead of racing a
                // timeout future that could resolve differently each time.
                let matched = ctx
                    .wait_for(any_of([
                        Condition::on_event("approved"),
                        Condition::sleep(APPROVAL_DEADLINE),
                    ]))
                    .await?;
                let approved = matched.iter().any(|event| event.key == "approved");

                Ok(Outcome { quote_id, approved })
            }
        });

    let worker = client
        .worker("durable-approval-example")
        .register(&approve)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    let order = Order {
        id: "ord-durable-1".to_string(),
    };
    let outcome: Result<Outcome, Box<dyn std::error::Error>> = async {
        let handle = approve
            .run_no_wait(&client, &order, RunOpts::default())
            .await?;
        let finished = tokio::spawn(async move { handle.result().await });

        // Only push the event once the handler has reached the wait — the
        // engine weighs a pending event condition against pushes that
        // follow it, not ones that already happened.
        match tokio::time::timeout(WAIT_LIMIT, quoted_rx.recv()).await {
            Ok(Some(())) => {}
            Ok(None) => return Err("the worker's channel closed before quoting".into()),
            Err(elapsed) => return Err(elapsed.into()),
        }

        let pushed = client
            .events()
            .push(
                "approved",
                &serde_json::json!({ "by": "ops" }),
                PushOpts::default(),
            )
            .await?;
        println!("pushed event {} under key {}", pushed.id, pushed.key);

        let finished = tokio::time::timeout(WAIT_LIMIT, finished).await?;
        Ok(finished??)
    }
    .await;

    shutdown.shutdown();
    running.await??;

    let outcome = outcome?;
    println!(
        "order {} settled on quote {}; approved: {}",
        order.id, outcome.quote_id, outcome.approved
    );
    Ok(())
}
