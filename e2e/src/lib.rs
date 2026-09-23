//! The hatchet-rs end-to-end suite: a worker built on `hatchet-client`, run
//! from its own container image against `hatchet-lite` under Docker Compose,
//! and a driver that checks it from a second container.
//!
//! Not published. Run it with `bash e2e/run.sh --engine <version>`; the plan
//! is `docs/plans/2026-09-27-e1-e2e-compose.md`.
//!
//! Both binaries share [`declare`], so a task name or an input type cannot
//! differ between the container that runs a task and the one that triggers
//! it.

pub mod checks;
pub mod declare;
pub mod report;
pub mod version;
pub mod wait;
