//! A client for the [Hatchet](https://hatchet.run) REST management API.
//!
//! `hatchet-client` runs workers and triggers runs over gRPC; this crate is
//! the other half of what the official SDKs offer: listing and inspecting
//! runs, managing crons and scheduled runs, workers, workflows, filters and
//! webhooks, and reading logs, metrics, rate limits and the tenant. It is
//! built to call exactly the 37 REST operations the official Go SDK's feature
//! clients call.
//!
//! This release holds only the table of those operations,
//! [`Operation::ALL`]; the client that sends them is not written yet.

#![warn(missing_docs)]

mod routes;

pub use routes::{Method, Operation, Route};
