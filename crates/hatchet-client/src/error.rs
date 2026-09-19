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
    #[error("could not set up the connection to {address}: {}", source_chain(.source))]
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

    /// A task or workflow declaration is invalid (duplicate task names, an
    /// unknown parent, …). Reported when the declaration is registered.
    #[error("invalid declaration: {0}")]
    InvalidDeclaration(String),
}

/// Joins an error's message with the messages of its whole `source()` chain,
/// separated by `": "`, so the underlying cause is not lost behind a generic
/// top-level message (e.g. tonic's "transport error").
fn source_chain(mut error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    while let Some(source) = error.source() {
        message.push_str(": ");
        message.push_str(&source.to_string());
        error = source;
    }
    message
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        Self::Grpc(Box::new(status))
    }
}

/// `Result` with the SDK's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_error_display_includes_the_cause_chain() {
        let source = tonic::transport::Endpoint::from_shared("not a uri").unwrap_err();
        let error = Error::Transport {
            address: "example.com:7077".to_string(),
            source,
        };
        let message = error.to_string();
        assert!(
            message.starts_with("could not set up the connection to example.com:7077: "),
            "{message}"
        );
        assert!(message != "could not set up the connection to example.com:7077: transport error");
        assert!(
            message.len()
                > "could not set up the connection to example.com:7077: transport error".len(),
            "{message}: expected more than just the generic transport error message"
        );
    }

    #[test]
    fn source_chain_joins_nested_causes() {
        #[derive(Debug)]
        struct Inner;
        impl std::fmt::Display for Inner {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "inner cause")
            }
        }
        impl std::error::Error for Inner {}

        #[derive(Debug)]
        struct Outer(Inner);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "outer cause")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        let outer = Outer(Inner);
        assert_eq!(source_chain(&outer), "outer cause: inner cause");
    }
}
