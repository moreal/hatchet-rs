//! Event filters: CEL expressions that decide, per scope, whether an event
//! triggers a workflow (`v1-filter:*`).

use serde::{Deserialize, Serialize};

use crate::transport::Query;
use crate::workers::send_json;
use crate::{Error, JsonObject, Operation, Page, ResourceMeta, RestClient, Result};

/// `value` as a JSON object, or why it is not one. Shared by the filter
/// payload, the webhook static payload and the CEL input.
pub(crate) fn to_object(
    value: &impl Serialize,
    what: &str,
) -> std::result::Result<JsonObject, String> {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::Object(object)) => Ok(object),
        Ok(other) => Err(format!("{what} must be a JSON object, not {other}")),
        Err(error) => Err(format!("{what} could not be serialized: {error}")),
    }
}

/// A filter (`V1Filter`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Filter {
    /// Id and timestamps; `metadata.id` is the filter id.
    pub metadata: ResourceMeta,
    /// The tenant.
    pub tenant_id: String,
    /// The workflow it applies to (by id).
    pub workflow_id: String,
    /// The scope it applies in.
    pub scope: String,
    /// The CEL expression.
    pub expression: String,
    /// The payload handed to the runs it lets through.
    #[serde(default)]
    pub payload: Option<JsonObject>,
    /// Whether it was declared with the workflow rather than created
    /// through the API.
    #[serde(default)]
    pub is_declarative: Option<bool>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// A filter to create; for [`FiltersApi::create`].
#[derive(Clone, Debug)]
#[must_use]
pub struct FilterSpec {
    workflow_id: String,
    scope: String,
    expression: String,
    payload: Option<std::result::Result<JsonObject, String>>,
}

impl FilterSpec {
    /// A filter on `workflow_id` (the workflow's id, not its name) in
    /// `scope`, letting through the events for which the CEL `expression`
    /// is true.
    pub fn new(
        workflow_id: impl Into<String>,
        scope: impl Into<String>,
        expression: impl Into<String>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            scope: scope.into(),
            expression: expression.into(),
            payload: None,
        }
    }

    /// A payload for the runs it lets through; must serialize to a JSON
    /// object ([`FiltersApi::create`] refuses anything else).
    pub fn payload(mut self, payload: &impl Serialize) -> Self {
        self.payload = Some(to_object(payload, "the payload"));
        self
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateBody<'a> {
    workflow_id: &'a str,
    scope: &'a str,
    expression: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<JsonObject>,
}

/// What to change in a filter; for [`FiltersApi::update`]. Only the fields
/// given a value are sent, and at least one is required.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
#[must_use]
pub struct FilterUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    expression: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<JsonObject>,
    #[serde(skip)]
    error: Option<String>,
}

impl FilterUpdate {
    /// No change yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// A new CEL expression.
    pub fn expression(mut self, expression: impl Into<String>) -> Self {
        self.expression = Some(expression.into());
        self
    }

    /// A new scope.
    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    /// A new payload; must serialize to a JSON object.
    pub fn payload(mut self, payload: &impl Serialize) -> Self {
        match to_object(payload, "the payload") {
            Ok(object) => self.payload = Some(object),
            Err(message) => self.error = Some(message),
        }
        self
    }
}

/// Which filters [`FiltersApi::list`] returns. Only the settings given a
/// value are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct FilterListQuery {
    offset: Option<i64>,
    limit: Option<i64>,
    workflow_ids: Vec<String>,
    scopes: Vec<String>,
}

impl FilterListQuery {
    /// Every filter, in the engine's default page size.
    pub fn new() -> Self {
        Self::default()
    }

    /// Skip this many.
    pub fn offset(mut self, offset: i64) -> Self {
        self.offset = Some(offset);
        self
    }

    /// At most this many.
    pub fn limit(mut self, limit: i64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Only these workflows' filters (by id).
    pub fn workflow_ids(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.workflow_ids.extend(ids.into_iter().map(Into::into));
        self
    }

    /// Only these scopes.
    pub fn scopes(mut self, scopes: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.scopes.extend(scopes.into_iter().map(Into::into));
        self
    }

    fn query(&self) -> Query {
        let mut query = Query::new();
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        for id in &self.workflow_ids {
            query.push("workflowIds", id);
        }
        for scope in &self.scopes {
            query.push("scopes", scope);
        }
        query
    }
}

/// Event filters; from [`RestClient::filters`].
#[derive(Clone, Copy, Debug)]
pub struct FiltersApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl RestClient {
    /// Event filters (`v1-filter:list`, `:get`, `:create`, `:update`,
    /// `:delete`).
    pub fn filters(&self) -> FiltersApi<'_> {
        FiltersApi { client: self }
    }
}

impl FiltersApi<'_> {
    /// Lists filters (`v1-filter:list`).
    ///
    /// # Errors
    ///
    /// As for any call; see [`Error`].
    pub async fn list(&self, query: FilterListQuery) -> Result<Page<Filter>> {
        self.client
            .inner
            .call(Operation::V1FilterList, &[], query.query())
            .await
    }

    /// One filter, by id (`v1-filter:get`).
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for an id the engine does not know (both
    /// supported engines answer `404` `{"message":"not found"}`);
    /// [`Error::InvalidArgument`] for an empty id; otherwise as for any
    /// call.
    pub async fn get(&self, filter_id: &str) -> Result<Filter> {
        self.client
            .inner
            .call(Operation::V1FilterGet, &[filter_id], Query::new())
            .await
    }

    /// Creates a filter (`v1-filter:create`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, workflow_id: &str) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::FilterSpec;
    ///
    /// let filter = rest
    ///     .filters()
    ///     .create(
    ///         FilterSpec::new(workflow_id, "customer-42", "input.amount > 100")
    ///             .payload(&serde_json::json!({"tier": "gold"})),
    ///     )
    ///     .await?;
    /// println!("created filter {}", filter.metadata.id);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for a payload that is not a JSON object,
    /// before anything is sent; otherwise as for any call. Sent once, never
    /// retried.
    pub async fn create(&self, spec: FilterSpec) -> Result<Filter> {
        let payload = spec
            .payload
            .clone()
            .transpose()
            .map_err(Error::InvalidArgument)?;
        let body = CreateBody {
            workflow_id: &spec.workflow_id,
            scope: &spec.scope,
            expression: &spec.expression,
            payload,
        };
        send_json(self.client, Operation::V1FilterCreate, &[], &body).await
    }

    /// Changes a filter (`v1-filter:update`) and returns it as it now is.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an update that changes nothing or a
    /// payload that is not a JSON object, before anything is sent;
    /// otherwise as for [`get`](Self::get). Sent once, never retried.
    pub async fn update(&self, filter_id: &str, update: FilterUpdate) -> Result<Filter> {
        if let Some(message) = &update.error {
            return Err(Error::InvalidArgument(message.clone()));
        }
        if update.expression.is_none() && update.scope.is_none() && update.payload.is_none() {
            return Err(Error::InvalidArgument(
                "a filter update must change something".into(),
            ));
        }
        send_json(
            self.client,
            Operation::V1FilterUpdate,
            &[filter_id],
            &update,
        )
        .await
    }

    /// Deletes a filter and returns what was deleted (`v1-filter:delete`):
    /// unlike the cron, scheduled-run and workflow deletes, which answer
    /// `204`, both supported engines answer this one `200` with the filter.
    ///
    /// # Errors
    ///
    /// As for [`get`](Self::get). Sent once, never retried.
    pub async fn delete(&self, filter_id: &str) -> Result<Filter> {
        self.client
            .inner
            .call(Operation::V1FilterDelete, &[filter_id], Query::new())
            .await
    }
}
