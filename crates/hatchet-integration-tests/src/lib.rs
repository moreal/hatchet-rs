//! End-to-end tests for [`hatchet-client`](../hatchet_client/index.html)
//! against a real Hatchet engine.
//!
//! This crate is never published and has no library code of its own: the tests
//! live in `tests/engine.rs`, which starts Postgres and `hatchet-lite` in
//! Docker once per test binary and runs the SDK against them.
//!
//! Every test that needs Docker is marked `#[ignore = "needs Docker"]`, so
//! `cargo test --workspace` passes on a machine without Docker. To run them:
//!
//! ```sh
//! HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests -- --ignored
//! ```
//!
//! `HATCHET_LITE_VERSION` picks the engine image tag (default `v0.107.0`); the
//! oldest supported engine is `v0.80.0`.

#![warn(missing_docs)]
