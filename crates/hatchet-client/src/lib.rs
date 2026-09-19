//! Rust SDK for [Hatchet](https://hatchet.run): run workers and trigger tasks.
//!
//! Pre-alpha: configuration and connection only.

mod config;
mod error;

pub use config::{ClientBuilder, ClientConfig, TlsStrategy};
pub use error::{Error, Result};
