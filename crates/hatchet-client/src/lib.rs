//! Rust SDK for [Hatchet](https://hatchet.run): run workers and trigger tasks.
//!
//! Pre-alpha: configuration and connection only.
//!
//! ```no_run
//! # async fn example() -> hatchet_client::Result<()> {
//! let client = hatchet_client::Client::from_env()?;
//! client.check_engine_version().await?;
//! # Ok(())
//! # }
//! ```

mod client;
mod config;
mod error;
// Used by the worker (H5) and the run/event clients (H7); remove the allow then.
#[allow(dead_code)]
mod retry;
mod transport;
mod version;

pub use client::Client;
pub use config::{ClientBuilder, ClientConfig, TlsStrategy};
pub use error::{Error, Result};
pub use version::MIN_ENGINE_VERSION;
