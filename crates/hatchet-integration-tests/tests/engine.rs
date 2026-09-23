//! Every test in this binary shares one `hatchet-lite` and one Postgres,
//! started on the first call to [`harness::engine`] and removed when the
//! process exits.
//!
//! The tests that need Docker are all `#[ignore = "needs Docker"]`, so
//! `cargo test --workspace` passes without it. Run them with:
//!
//! ```sh
//! HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests -- --ignored
//! ```

// The modules live beside this file rather than under it, because a crate
// root resolves `mod` against its own directory and `tests/*.rs` is where
// cargo looks for test binaries.
#[path = "engine/basics.rs"]
mod basics;
#[path = "engine/batch.rs"]
mod batch;
#[path = "engine/child_run.rs"]
mod child_run;
#[path = "engine/conditions.rs"]
mod conditions;
#[path = "engine/declaration.rs"]
mod declaration;
#[path = "engine/durable.rs"]
mod durable;
#[path = "engine/durable_extensions.rs"]
mod durable_extensions;
#[path = "engine/harness.rs"]
mod harness;
#[path = "engine/idempotency.rs"]
mod idempotency;
#[path = "engine/lifecycle.rs"]
mod lifecycle;
#[path = "engine/otel.rs"]
mod otel;
#[path = "engine/output_stream.rs"]
mod output_stream;
#[path = "engine/rate_limits.rs"]
mod rate_limits;
#[path = "engine/rest.rs"]
mod rest;
#[path = "engine/run_control.rs"]
mod run_control;
#[path = "engine/scheduling.rs"]
mod scheduling;
#[path = "engine/sticky.rs"]
mod sticky;
