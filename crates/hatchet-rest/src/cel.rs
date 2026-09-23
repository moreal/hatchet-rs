//! Evaluating a CEL expression on the engine, the way filters and webhooks
//! would, to check an expression before relying on it (`v1-cel:debug`).

use serde::{Deserialize, Serialize};

use crate::error::ApiError;
use crate::types::{string_enum, to_object};
use crate::{Error, JsonObject, Operation, RestClient, Result};

string_enum! {
    /// Whether the expression evaluated (`V1CELDebugResponseStatus`).
    CelDebugStatus {
        /// It evaluated.
        Success => "SUCCESS",
        /// It did not.
        Error => "ERROR",
    }
}

/// What an expression evaluated to (`V1CELDebugResponse` with no error).
#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct CelDebugOutput {
    /// The engine's verdict, `SUCCESS` when present.
    #[serde(default)]
    pub status: Option<CelDebugStatus>,
    /// The expression's value.
    #[serde(default)]
    pub output: Option<bool>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// The whole answer, error included.
#[derive(Deserialize)]
struct DebugAnswer {
    #[serde(default)]
    error: Option<String>,
    #[serde(flatten)]
    output: CelDebugOutput,
}

/// An expression and what to evaluate it against; for [`CelApi::debug`].
#[derive(Clone, Debug)]
#[must_use]
pub struct CelDebugRequest {
    expression: String,
    input: std::result::Result<JsonObject, String>,
    filter_payload: Option<std::result::Result<JsonObject, String>>,
    additional_metadata: JsonObject,
}

impl CelDebugRequest {
    /// `expression` over `input`, which stands in for a run's input and
    /// must serialize to a JSON object ([`CelApi::debug`] refuses anything
    /// else).
    pub fn new(expression: impl Into<String>, input: &impl Serialize) -> Self {
        Self {
            expression: expression.into(),
            input: to_object(input, "the input"),
            filter_payload: None,
            additional_metadata: JsonObject::new(),
        }
    }

    /// A filter payload for the expression to see (as `payload`); must
    /// serialize to a JSON object.
    pub fn filter_payload(mut self, payload: &impl Serialize) -> Self {
        self.filter_payload = Some(to_object(payload, "the filter payload"));
        self
    }

    /// Additional metadata for the expression to see, as an event or run
    /// would carry it.
    pub fn additional_metadata<K: Into<String>, V: Into<String>>(
        mut self,
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        for (key, value) in pairs {
            self.additional_metadata
                .insert(key.into(), serde_json::Value::String(value.into()));
        }
        self
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DebugBody<'a> {
    expression: &'a str,
    input: JsonObject,
    #[serde(skip_serializing_if = "Option::is_none")]
    filter_payload: Option<JsonObject>,
    #[serde(skip_serializing_if = "JsonObject::is_empty")]
    additional_metadata: &'a JsonObject,
}

/// CEL debugging; from [`RestClient::cel`].
#[derive(Clone, Copy, Debug)]
pub struct CelApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl RestClient {
    /// CEL debugging (`v1-cel:debug`).
    pub fn cel(&self) -> CelApi<'_> {
        CelApi { client: self }
    }
}

impl CelApi<'_> {
    /// Evaluates an expression on the engine (`v1-cel:debug`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::CelDebugRequest;
    ///
    /// let request = CelDebugRequest::new("input.amount > 100", &serde_json::json!({"amount": 250}))
    ///     .additional_metadata([("customer", "42")]);
    /// let verdict = rest.cel().debug(request).await?;
    /// assert_eq!(verdict.output, Some(true));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// An expression the engine cannot evaluate is an `Err`, although the
    /// engine answers it with `200`: both supported engines answer a syntax
    /// error such as `input.(` with `200`
    /// `{"error":"failed to compile expression: ..."}`. That answer (or
    /// any answer with an `error`, or with `status` `ERROR`) becomes
    /// [`Error::Api`] with `status: 200` and the engine's message as the
    /// one [`ApiError::description`](crate::ApiError::description).
    ///
    /// [`Error::InvalidArgument`] for an input or filter payload that is
    /// not a JSON object, before anything is sent; otherwise as for any
    /// call. Sent once, never retried.
    pub async fn debug(&self, request: CelDebugRequest) -> Result<CelDebugOutput> {
        let input = request.input.clone().map_err(Error::InvalidArgument)?;
        let filter_payload = request
            .filter_payload
            .clone()
            .transpose()
            .map_err(Error::InvalidArgument)?;
        let body = DebugBody {
            expression: &request.expression,
            input,
            filter_payload,
            additional_metadata: &request.additional_metadata,
        };
        let answer: DebugAnswer = self
            .client
            .inner
            .call_json(Operation::V1CelDebug, &[], &body)
            .await?;
        let failed = answer.output.status == Some(CelDebugStatus::Error);
        match answer.error.filter(|error| !error.is_empty()) {
            Some(description) => Err(evaluation_failed(description)),
            None if failed => Err(evaluation_failed(
                "the engine reported status ERROR without a message".into(),
            )),
            None => Ok(answer.output),
        }
    }
}

fn evaluation_failed(description: String) -> Error {
    Error::Api {
        operation: Operation::V1CelDebug,
        status: 200,
        errors: vec![ApiError {
            description,
            ..ApiError::default()
        }],
    }
}
