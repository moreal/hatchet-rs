//! Rust SDK for [Hatchet](https://hatchet.run): run workers and trigger tasks.
//!
//! Pre-alpha: configuration, connection, task/workflow declaration, and the
//! worker that runs them. Triggering runs from the client side comes later.
//!
//! Declare a task, register it on a worker, and let the engine hand it work:
//!
//! ```no_run
//! use hatchet_client::{Client, Context, TaskError, TaskBuilder};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Deserialize)]
//! struct Review {
//!     repo: String,
//! }
//!
//! #[derive(Serialize)]
//! struct Verdict {
//!     approved: bool,
//! }
//!
//! async fn review(ctx: Context, input: Review) -> Result<Verdict, TaskError> {
//!     if ctx.is_cancelled() {
//!         return Err(TaskError::new("asked to stop"));
//!     }
//!     Ok(Verdict {
//!         approved: input.repo == "hatchet-rs",
//!     })
//! }
//!
//! # async fn example() -> hatchet_client::Result<()> {
//! let client = Client::from_env()?;
//! let worker = client
//!     .worker("mac-studio-1")
//!     .slots(8)
//!     .register(&TaskBuilder::new("review").handler(review))
//!     .build()
//!     .await?;
//!
//! // Runs until SIGINT or SIGTERM, then waits for the runs in flight.
//! worker.run_until_shutdown().await
//! # }
//! ```

#![warn(missing_docs)]

mod client;
mod config;
mod context;
mod declare;
mod error;
mod retry;
mod task_error;
mod transport;
mod trigger;
mod version;
mod worker;

pub use client::Client;
pub use config::{ClientBuilder, ClientConfig, TlsStrategy};
pub use context::Context;
pub use declare::{
    Concurrency, ConcurrencyLimitStrategy, DesiredLabel, LabelValue, Priority, RateLimit, Register,
    Task, TaskBuilder, Workflow,
};
pub use error::{Error, Result};
/// Re-exported so users can name the generated gRPC types that appear in
/// [`Error`].
pub use hatchet_proto;
/// Re-exported so users can name tonic's types (e.g. `tonic::Status`,
/// `tonic::Code`) that appear in [`Error`].
pub use hatchet_proto::tonic;
pub use task_error::TaskError;
pub use trigger::RunOpts;
pub use version::MIN_ENGINE_VERSION;
pub use worker::{ShutdownHandle, Worker, WorkerBuilder};
