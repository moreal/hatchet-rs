//! A task triggered by an event rather than by name: `on_events` registers
//! the task against an event key, and `Client::events().push` fires it.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example event_trigger

use std::time::Duration;

use hatchet_client::{Client, PushOpts, TaskBuilder};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Clone, Deserialize, Serialize)]
struct OrderCreated {
    order_id: String,
}

#[derive(Deserialize, Serialize)]
struct Acknowledged {
    order_id: String,
}

/// How long the example waits for the event-triggered run to report back
/// before giving up.
///
/// The wait is bounded because pushing an event hands back no run to wait on:
/// if no registered task matches the key, or the engine never dispatches one,
/// nothing else would ever end this wait and the example would hang. Thirty
/// seconds is far more than a local engine needs to dispatch a run, so
/// hitting it means something is wrong, not that the engine was slow.
const WAIT_LIMIT: Duration = Duration::from_secs(30);

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;

    // The handler tells this process it ran over a channel, since pushing an
    // event (unlike triggering a task by name) hands back no run to wait on.
    let (seen, mut arrivals) = mpsc::unbounded_channel();
    let acknowledge = TaskBuilder::<OrderCreated, Acknowledged>::new("acknowledge-order")
        .on_events(["order.created"])
        .handler(move |ctx, input: OrderCreated| {
            let seen = seen.clone();
            async move {
                // A log line that does not reach the engine is not worth
                // failing — and retrying — the whole task over.
                if let Err(error) = ctx
                    .log(format!("acknowledging order {}", input.order_id))
                    .await
                {
                    tracing::warn!(%error, "the log line was not delivered");
                }
                let order_id = input.order_id.clone();
                let _ = seen.send(order_id.clone());
                Ok(Acknowledged { order_id })
            }
        });

    let worker = client
        .worker("event-trigger-example")
        .register(&acknowledge)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    let pushed = OrderCreated {
        order_id: "ord-1001".to_string(),
    };
    let event = client
        .events()
        .push("order.created", &pushed, PushOpts::default())
        .await;

    let outcome: Result<String, Box<dyn std::error::Error>> = match event {
        Ok(event) => {
            println!("pushed event {} under key {}", event.id, event.key);
            match tokio::time::timeout(WAIT_LIMIT, arrivals.recv()).await {
                Ok(Some(order_id)) => Ok(order_id),
                Ok(None) => Err("the worker's channel closed before it reported back".into()),
                Err(elapsed) => Err(Box::new(elapsed)),
            }
        }
        Err(error) => Err(Box::new(error)),
    };

    shutdown.shutdown();
    running.await??;

    let order_id = outcome?;
    println!("the event-triggered task acknowledged order {order_id}");
    Ok(())
}
