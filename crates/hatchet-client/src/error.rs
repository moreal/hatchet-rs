//! The SDK's error type.

/// Errors returned by `hatchet-client`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The API token is not a JWT carrying the claims the SDK needs.
    /// The message never contains the token itself.
    #[error("invalid token: {0}")]
    InvalidToken(String),

    /// The configuration is incomplete or contradictory.
    #[error("invalid configuration: {0}")]
    Config(String),

    /// The gRPC channel could not be set up.
    #[error("could not set up the connection to {address}: {source}")]
    Transport {
        /// The `host:port` being connected to.
        address: String,
        /// The underlying transport error.
        #[source]
        source: tonic::transport::Error,
    },

    /// The engine answered a gRPC call with an error status.
    #[error("gRPC call failed: {0}")]
    Grpc(Box<tonic::Status>),

    /// The engine reported a version string that is not `vMAJOR.MINOR.PATCH`.
    #[error("the engine reported an unparseable version {0:?}")]
    InvalidEngineVersion(String),

    /// The engine is older than the SDK supports.
    #[error("Hatchet engine {found} is older than the minimum supported version {minimum}")]
    UnsupportedEngine {
        /// The version the engine reported.
        found: String,
        /// The oldest version this SDK works with.
        minimum: String,
    },
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        Self::Grpc(Box::new(status))
    }
}

/// `Result` with the SDK's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
