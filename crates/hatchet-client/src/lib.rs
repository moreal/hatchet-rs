//! Rust SDK for [Hatchet](https://hatchet.run): run workers and trigger tasks.
//!
//! Pre-alpha: configuration and connection only.

mod config;
mod error;
// Used by the worker (H5) and the run/event clients (H7); remove the allow then.
#[allow(dead_code)]
mod retry;

pub use config::{ClientBuilder, ClientConfig, TlsStrategy};
pub use error::{Error, Result};
