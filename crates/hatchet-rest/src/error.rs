//! The crate's error type.

use crate::Operation;

/// A `Result` whose error is this crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// One entry of the `APIErrors` body (`{"errors": [..]}`) the engine sends
/// when it rejects a request's input.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[non_exhaustive]
pub struct ApiError {
    /// What went wrong, in the engine's words.
    #[serde(default)]
    pub description: String,
    /// The request field it is about, if any.
    #[serde(default)]
    pub field: Option<String>,
    /// The engine's error code, if any.
    #[serde(default)]
    pub code: Option<u64>,
    /// A documentation link, if any.
    #[serde(default)]
    pub docs_link: Option<String>,
}

/// Errors returned by `hatchet-rest`. None of them ever contains the API
/// token.
///
/// How an answer outside 2xx becomes an error follows what v0.80.0 and
/// v0.107.0 engines were observed to send:
///
/// | Answer | Error |
/// |---|---|
/// | `401` or `403` | [`Forbidden`](Error::Forbidden) |
/// | `404` with a `{"message": ..}` body | [`NotFound`](Error::NotFound) |
/// | `404` with any other body, or `501` | [`NotSupportedByEngine`](Error::NotSupportedByEngine) |
/// | anything else with an `APIErrors` body | [`Api`](Error::Api) |
/// | anything else | [`Http`](Error::Http) |
///
/// Both engines answer a bad or missing token *and* a path they do not
/// route with `403` and no useful body, so a `403` cannot tell the two
/// apart; neither was observed to send `401`. The exception to the `404`
/// row is the body `{"message":"Not Found"}` with that capitalisation — the
/// web framework's own answer for an unrouted path, which is reported as
/// [`NotSupportedByEngine`](Error::NotSupportedByEngine).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The configuration is incomplete or contradictory, or the HTTP client
    /// could not be built from it.
    #[error("invalid configuration: {0}")]
    Config(String),

    /// The API token is not a JWT carrying the claims this crate needs.
    #[error("invalid token: {0}")]
    InvalidToken(String),

    /// An argument is not valid (an empty id, …). Reported before anything
    /// is sent.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// The engine refused the request with `403` (or `401`): the token is
    /// missing, malformed, expired or for another tenant — or the engine
    /// does not route this path at all, which it answers the same way.
    #[error("{} was refused with HTTP {status}: {}", .operation.route().operation_id, excerpt(.body))]
    Forbidden {
        /// The operation that was refused.
        operation: Operation,
        /// `403`, or `401`.
        status: u16,
        /// The raw body.
        body: String,
    },

    /// The route exists but the thing it names does not: a `404` whose
    /// body is `{"message": ".."}`.
    #[error("{} found nothing: {message}", .operation.route().operation_id)]
    NotFound {
        /// The operation that found nothing.
        operation: Operation,
        /// The engine's message, e.g. `"not found"`.
        message: String,
        /// The raw body.
        body: String,
    },

    /// The engine does not serve this operation: a `501`, or a `404` that
    /// did not come from the operation itself. REST has no version
    /// negotiation, so this is how an engine that lacks an operation shows.
    #[error(
        "this engine does not serve {} {} ({}; HTTP {status})",
        .operation.route().method.as_str(),
        .operation.route().path,
        .operation.route().operation_id
    )]
    NotSupportedByEngine {
        /// The operation the engine does not serve.
        operation: Operation,
        /// `404` or `501`.
        status: u16,
        /// The raw body.
        body: String,
    },

    /// The engine rejected the request and said why in an `APIErrors` body
    /// (`{"errors": [{"description": ..}]}`) — typically a validation
    /// error, with status `400`.
    #[error("{} was rejected with HTTP {status}: {}", .operation.route().operation_id, describe(.errors))]
    Api {
        /// The operation that was rejected.
        operation: Operation,
        /// The HTTP status.
        status: u16,
        /// The engine's errors; never empty.
        errors: Vec<ApiError>,
    },

    /// Any other answer outside 2xx.
    #[error("{} failed with HTTP {status}: {}", .operation.route().operation_id, excerpt(.body))]
    Http {
        /// The operation that failed.
        operation: Operation,
        /// The HTTP status.
        status: u16,
        /// The raw body.
        body: String,
    },

    /// No answer: the connection failed or an attempt timed out (after the
    /// retries a bodiless `GET` gets).
    #[error("{} could not reach the engine: {message}", .operation.route().operation_id)]
    Transport {
        /// The operation that could not be sent.
        operation: Operation,
        /// What went wrong.
        message: String,
        /// The underlying error.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A request body could not be encoded, or a 2xx answer could not be
    /// decoded into the type this crate expects.
    #[error("{}: unexpected JSON: {source}", .operation.route().operation_id)]
    Json {
        /// The operation whose body failed.
        operation: Operation,
        /// Why it failed.
        #[source]
        source: serde_json::Error,
    },
}

impl Error {
    /// The HTTP status the engine answered with, when there was an answer.
    #[must_use]
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Forbidden { status, .. }
            | Self::NotSupportedByEngine { status, .. }
            | Self::Api { status, .. }
            | Self::Http { status, .. } => Some(*status),
            Self::NotFound { .. } => Some(404),
            _ => None,
        }
    }

    /// The operation this error came from, when it came from one.
    #[must_use]
    pub fn operation(&self) -> Option<Operation> {
        match self {
            Self::Forbidden { operation, .. }
            | Self::NotFound { operation, .. }
            | Self::NotSupportedByEngine { operation, .. }
            | Self::Api { operation, .. }
            | Self::Http { operation, .. }
            | Self::Transport { operation, .. }
            | Self::Json { operation, .. } => Some(*operation),
            _ => None,
        }
    }
}

/// Every `APIErrors` description, joined.
fn describe(errors: &[ApiError]) -> String {
    errors
        .iter()
        .map(|error| match &error.field {
            Some(field) => format!("{field}: {}", error.description),
            None => error.description.clone(),
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// The start of a body, for a message.
fn excerpt(body: &str) -> String {
    const MAX: usize = 200;
    if body.is_empty() {
        return "(empty body)".to_string();
    }
    let mut end = body.len().min(MAX);
    while !body.is_char_boundary(end) {
        end -= 1;
    }
    if end < body.len() {
        format!("{}…", &body[..end])
    } else {
        body.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_body_is_cut_on_a_char_boundary() {
        let body = "é".repeat(150);
        let short = excerpt(&body);
        assert!(short.ends_with('…'));
        assert!(short.len() <= 200 + '…'.len_utf8());
        assert_eq!(excerpt(""), "(empty body)");
    }

    #[test]
    fn api_errors_are_all_described() {
        let errors = vec![
            ApiError {
                description: "workflow not found".into(),
                ..ApiError::default()
            },
            ApiError {
                description: "must be positive".into(),
                field: Some("limit".into()),
                ..ApiError::default()
            },
        ];
        assert_eq!(
            describe(&errors),
            "workflow not found; limit: must be positive"
        );
    }
}
