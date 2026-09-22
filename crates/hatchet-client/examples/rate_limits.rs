//! Raising a static rate limit before a task that spends it, then triggering
//! two runs against a 1-per-second allowance so the second one has to wait
//! behind the engine's rate limiter instead of failing.
//!
//! A static [`RateLimit`](hatchet_client::RateLimit)'s key has to exist
//! before a worker registers a task that uses it — otherwise the engine
//! rejects `PutWorkflow` with a bare `Internal` error and no further detail
//! (see the README's Known limitations). `client.rate_limits().put(..)`
//! creates or raises the allowance; only then is it safe to register the
//! task.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example rate_limits

use hatchet_client::{Client, Context, RateLimit, RateLimitDuration, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Item {
    n: u32,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;

    // 1. Create the allowance before registering anything that spends it.
    client
        .rate_limits()
        .put("rate-limits-example", 1, RateLimitDuration::Second)
        .await?;

    // 2. Register a task that spends one unit of it per run.
    let limited = TaskBuilder::<Item, Item>::new("limited-task")
        .rate_limit(RateLimit::new("rate-limits-example", 1))
        .handler(|_ctx: Context, item: Item| async move { Ok(item) });

    let worker = client
        .worker("rate-limits-example")
        .register(&limited)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    // 3. Trigger two runs at once against the 1-per-second allowance; the
    // engine queues the second one until the next window rather than
    // failing it, so both complete without either side retrying.
    let (first, second) = tokio::join!(
        limited.run(&client, &Item { n: 1 }, RunOpts::default()),
        limited.run(&client, &Item { n: 2 }, RunOpts::default()),
    );

    shutdown.shutdown();
    running.await??;

    let first = first?;
    let second = second?;
    println!(
        "both rate-limited runs completed: {}, {}",
        first.n, second.n
    );
    Ok(())
}
