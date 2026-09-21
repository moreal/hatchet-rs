//! Generated prost/tonic code for the [Hatchet](https://hatchet.run) gRPC API.
//!
//! The code under `src/gen/` is generated from the protos in `api-contracts/`
//! (copied unmodified from the official Hatchet repository) by
//! `cargo xtask codegen`, and committed, so building this crate never needs
//! `protoc`.
//!
//! # Layout
//!
//! Three Hatchet protos (`dispatcher`, `events`, `workflows`) declare no
//! `package`, and `workflows` refers to `v1` types by relative path. The
//! [`v1`] module is therefore nested inside [`root`], and re-exported at the
//! crate root for convenience:
//!
//! | gRPC service | Module |
//! |---|---|
//! | `/Dispatcher/…`, `/EventsService/…`, `/WorkflowService/…` | [`root`] |
//! | `/v1.AdminService/…`, `/v1.V1Dispatcher/…` | [`v1`] |
//!
//! # Features
//!
//! - `server`: also compile the generated tonic server traits, which is
//!   useful for building a mock engine in tests.

pub use prost;
pub use prost_types;
pub use tonic;

/// The Hatchet release whose protos this crate was generated from, as the git
/// tag of the official repository — for example `"v0.107.0"`.
///
/// This is not the version of the engine you are talking to, and not this
/// crate's own version: it says which `api-contracts/` snapshot the code under
/// `src/gen/` came from. The exact commit is recorded in `api-contracts/VERSION`
/// in the repository. For the oldest engine the SDK supports, see
/// `hatchet_client::MIN_ENGINE_VERSION`.
pub const HATCHET_VERSION: &str = "v0.107.0";

/// Messages and services from the protos that declare no `package`.
#[allow(missing_docs, clippy::all, rustdoc::all)]
pub mod root {
    include!("gen/_.rs");

    /// Messages and services from the `v1` proto package.
    pub mod v1 {
        include!("gen/v1.rs");
    }
}

pub use root::v1;
