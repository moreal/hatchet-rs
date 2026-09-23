//! The e2e worker: registers every declaration in `hatchet_e2e::declare`
//! and works until SIGTERM (or SIGINT), then shuts down gracefully.
//!
//! Configured entirely from the environment, as a deployed worker would be:
//! `HATCHET_CLIENT_TOKEN` (the image's entrypoint reads it from
//! `E2E_TOKEN_FILE`), `HATCHET_CLIENT_HOST_PORT`, `HATCHET_CLIENT_SERVER_URL`,
//! `HATCHET_CLIENT_TLS_STRATEGY`, `HATCHET_CLIENT_NAMESPACE`.
//!
//! The batch task needs an engine that batches. Whether this one does is
//! for the SDK to say: the worker is built with it first, and rebuilt
//! without it if `WorkerBuilder::build` refuses with
//! `Error::UnsupportedFeature` — which it does before registering
//! anything, so the second attempt starts clean.

use std::process::ExitCode;
use std::time::Duration;

use hatchet_client::{Client, Error, WorkerBuilder};
use hatchet_e2e::declare::{self, Declarations};

/// How long the worker waits for the engine to answer before giving up.
const ENGINE_LIMIT: Duration = Duration::from_secs(120);

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_ansi(false)
        .init();
    match run().await {
        Ok(()) => {
            // run.sh looks for this exact line after `docker compose stop`.
            println!("e2e-worker: shut down cleanly");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("e2e-worker: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::from_env()?;
    let version = hatchet_e2e::wait::engine_version(&client, ENGINE_LIMIT).await?;
    println!("e2e-worker: engine {version}");

    let declarations = declare::declarations();
    let worker = match builder(&client, &declarations, true).build().await {
        Ok(worker) => {
            println!("e2e-worker: registered with the batch task");
            worker
        }
        Err(Error::UnsupportedFeature {
            feature, minimum, ..
        }) => {
            println!(
                "e2e-worker: engine {version} is below {minimum} for {feature}; \
                 registering without the batch task"
            );
            builder(&client, &declarations, false).build().await?
        }
        Err(error) => return Err(error.into()),
    };
    println!("e2e-worker: worker {} is up", worker.id());

    worker.run_until_shutdown().await?;
    Ok(())
}

fn builder(client: &Client, d: &Declarations, with_batch: bool) -> WorkerBuilder {
    let builder = client
        .worker(declare::WORKER_NAME)
        .slots(20)
        .durable_slots(5)
        // Long enough for any run of these declarations still in flight;
        // run.sh gives the container 30 s before SIGKILL.
        .shutdown_grace(Duration::from_secs(20))
        .register(&d.greet)
        .register(&d.order_flow)
        .register(&d.acknowledge)
        .register(&d.approve)
        .register(&d.stream)
        .register(&d.hold);
    if with_batch {
        builder.register(&d.word_lengths)
    } else {
        builder
    }
}
