//! A durable fan-out: the parent spawns three children in one request,
//! collects their outputs, and survives being restarted in the middle —
//! the engine hands the replayed spawn the same three runs instead of
//! starting three more.
//!
//! Needs an engine that can take `trigger_runs`; older ones refuse the
//! spawn rather than losing the worker's durable stream.
//!
//! Run against a local hatchet-lite engine (see `examples/README.md`):
//!
//!     cargo run -p hatchet-client --example durable_fanout

use hatchet_client::{Client, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Batch {
    n: u32,
}

#[derive(Deserialize, Serialize)]
struct Square {
    n: u32,
}

#[derive(Deserialize, Serialize)]
struct Total {
    sum: u32,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let client = Client::from_env()?;

    let square =
        TaskBuilder::<Batch, Square>::new("square").handler(|_ctx, batch: Batch| async move {
            Ok(Square {
                n: batch.n * batch.n,
            })
        });

    let fanout = TaskBuilder::<Batch, Total>::new("fanout").durable_handler({
        let square = square.clone();
        move |ctx, batch: Batch| {
            let square = square.clone();
            async move {
                // One request, three children — the engine records which
                // runs it started, so a replay of this exact spawn (same
                // position in the log, same order) is handed the same three
                // runs rather than starting three more.
                let handles = ctx
                    .spawn_many(
                        &square,
                        &[
                            Batch { n: batch.n },
                            Batch { n: batch.n + 1 },
                            Batch { n: batch.n + 2 },
                        ],
                        RunOpts::default(),
                    )
                    .await?;
                for handle in &handles {
                    // Readable straight away, before any child has finished.
                    println!("fanout spawned {}", handle.run_id());
                }

                // Awaited one at a time, in order — never with
                // `tokio::time::timeout` around a child, which would make a
                // replay race a timer that could resolve differently on the
                // next attempt. Every handle is already waiting for its
                // result the moment `spawn_many` returned it, so awaiting the
                // first one for as long as it takes does not cost the second
                // or third their completion.
                let mut sum = 0;
                for handle in handles {
                    let output: Square = handle.result().await?;
                    sum += output.n;
                }
                Ok(Total { sum })
            }
        }
    });

    let worker = client
        .worker("durable-fanout-example")
        .register(&square)
        .register(&fanout)
        .build()
        .await?;
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());

    let result = fanout
        .run(&client, &Batch { n: 1 }, RunOpts::default())
        .await;

    shutdown.shutdown();
    running.await??;

    let total = result?;
    println!("fanout of squares(1, 2, 3) summed to {}", total.sum);
    Ok(())
}
