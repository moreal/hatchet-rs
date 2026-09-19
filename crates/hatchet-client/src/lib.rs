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

#![warn(missing_docs)]

mod client;
mod config;
mod error;
mod retry;
mod transport;
mod version;

pub use client::Client;
pub use config::{ClientBuilder, ClientConfig, TlsStrategy};
pub use error::{Error, Result};
/// Re-exported so users can name the generated gRPC types that appear in
/// [`Error`].
pub use hatchet_proto;
/// Re-exported so users can name tonic's types (e.g. `tonic::Status`,
/// `tonic::Code`) that appear in [`Error`].
pub use hatchet_proto::tonic;
pub use version::MIN_ENGINE_VERSION;
