//! Cron triggers created through the API (`cron-workflow-trigger:create`,
//! `cron-workflow:list`, `workflow-cron:get`, `workflow-cron:delete`), and
//! the trigger options crons and scheduled runs share.
//!
//! Creating a cron is REST-only: the official Go SDK has no gRPC path for
//! it either. The workflow is named as declared and the client applies its
//! namespace, as `hatchet-client` does when it registers the workflow; the
//! cron expression is sent as given — namespaces apply to workflow names,
//! never to cron expressions.

use serde::{Deserialize, Serialize};

use crate::runs::{call_json, call_unit, metadata_pairs, push_all};
use crate::transport::Query;
use crate::types::string_enum;
use crate::{Error, JsonObject, Operation, Page, ResourceMeta, RestClient, Result, SortDirection};

string_enum! {
    /// Who made a cron or a scheduled run (`CronWorkflowsMethod`,
    /// `ScheduledWorkflowsMethod`).
    TriggerOrigin {
        /// Declared with the workflow when a worker registered it.
        Declared => "DEFAULT",
        /// Created through the API.
        Api => "API",
    }
}

/// What a cron or a scheduled run triggers the workflow with. Every setter
/// is optional; the API requires `input` and `additionalMetadata` in the
/// body, so an unset one is sent as `{}`, as the official Go SDK does.
///
/// ```
/// use hatchet_rest::TriggerOpts;
/// use serde_json::json;
///
/// let opts = TriggerOpts::new()
///     .input(&json!({"full": true}))
///     .additional_metadata([("team", "reports")])
///     .priority(2);
/// # let _ = opts;
/// ```
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct TriggerOpts {
    input: Option<std::result::Result<JsonObject, String>>,
    additional_metadata: JsonObject,
    priority: Option<u8>,
}

impl TriggerOpts {
    /// Nothing set.
    pub fn new() -> Self {
        Self::default()
    }

    /// The run's input. It must serialize to a JSON object; anything else
    /// is reported by the call that sends it, as
    /// [`Error::InvalidArgument`].
    pub fn input(mut self, input: &impl Serialize) -> Self {
        self.input = Some(match serde_json::to_value(input) {
            Ok(serde_json::Value::Object(object)) => Ok(object),
            Ok(other) => Err(format!("the input must be a JSON object, not {other}")),
            Err(error) => Err(format!("the input could not be serialized: {error}")),
        });
        self
    }

    /// Additional metadata for the run. Setting the same key twice keeps
    /// the last value.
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

    /// The run's priority, 1 (low) to 3 (high), as in the official SDKs.
    /// Unset, the body carries none and the engine applies its default.
    pub fn priority(mut self, priority: u8) -> Self {
        self.priority = Some(priority);
        self
    }

    /// `(input, additionalMetadata, priority)` ready for a request body.
    pub(crate) fn parts(&self) -> Result<(JsonObject, JsonObject, Option<i32>)> {
        let input = match &self.input {
            None => JsonObject::new(),
            Some(Ok(object)) => object.clone(),
            Some(Err(message)) => return Err(Error::InvalidArgument(message.clone())),
        };
        if let Some(priority) = self.priority
            && !(1..=3).contains(&priority)
        {
            return Err(Error::InvalidArgument(format!(
                "priority must be 1, 2 or 3, not {priority}"
            )));
        }
        Ok((
            input,
            self.additional_metadata.clone(),
            self.priority.map(i32::from),
        ))
    }
}

string_enum! {
    /// What [`CronListQuery::order_by`] sorts on (`CronWorkflowsOrderByField`).
    CronOrderBy {
        /// The cron's name.
        Name => "name",
        /// When it was created.
        CreatedAt => "createdAt",
    }
}

/// A cron trigger (`CronWorkflows`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Cron {
    /// Id and timestamps; `metadata.id` is what [`CronsApi::get`] and
    /// [`CronsApi::delete`] take.
    pub metadata: ResourceMeta,
    /// The tenant.
    pub tenant_id: String,
    /// The workflow it triggers.
    pub workflow_id: String,
    /// That workflow's version.
    pub workflow_version_id: String,
    /// That workflow's name as registered (lowercased, namespaced).
    pub workflow_name: String,
    /// The cron expression, as it was given — the engine does not validate
    /// it.
    pub cron: String,
    /// Whether it fires.
    pub enabled: bool,
    /// Declared with the workflow or created through the API.
    pub method: TriggerOrigin,
    /// Its name, for one created through the API.
    #[serde(default)]
    pub name: Option<String>,
    /// The input its runs get.
    #[serde(default)]
    pub input: Option<JsonObject>,
    /// The metadata its runs get.
    #[serde(default)]
    pub additional_metadata: Option<JsonObject>,
    /// Its runs' priority.
    #[serde(default)]
    pub priority: Option<i32>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Which crons [`CronsApi::list`] returns. Only the settings given a value
/// are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct CronListQuery {
    offset: Option<i64>,
    limit: Option<i64>,
    workflow_id: Option<String>,
    workflow_name: Option<String>,
    cron_name: Option<String>,
    additional_metadata: Vec<String>,
    order_by: Option<(CronOrderBy, SortDirection)>,
}

impl CronListQuery {
    /// Every cron, in the engine's default order and page size.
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

    /// Only this workflow's crons, by workflow id.
    pub fn workflow_id(mut self, id: impl Into<String>) -> Self {
        self.workflow_id = Some(id.into());
        self
    }

    /// Only this workflow's crons, by the name as declared (the client
    /// applies its namespace, see [`RestClient::workflow_name`]).
    pub fn workflow_name(mut self, name: impl Into<String>) -> Self {
        self.workflow_name = Some(name.into());
        self
    }

    /// Only crons with this name.
    pub fn cron_name(mut self, name: impl Into<String>) -> Self {
        self.cron_name = Some(name.into());
        self
    }

    /// Only crons whose runs carry these metadata pairs, sent as
    /// `"key:value"`.
    pub fn additional_metadata<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        self.additional_metadata.extend(metadata_pairs(pairs));
        self
    }

    /// Sort order.
    pub fn order_by(mut self, field: CronOrderBy, direction: SortDirection) -> Self {
        self.order_by = Some((field, direction));
        self
    }

    fn query(&self, client: &RestClient) -> Query {
        let mut query = Query::new();
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        query.push_opt("workflowId", self.workflow_id.as_deref());
        query.push_opt(
            "workflowName",
            self.workflow_name
                .as_deref()
                .map(|name| client.workflow_name(name)),
        );
        query.push_opt("cronName", self.cron_name.as_deref());
        push_all(&mut query, "additionalMetadata", &self.additional_metadata);
        if let Some((field, direction)) = &self.order_by {
            query.push("orderByField", field);
            query.push("orderByDirection", direction);
        }
        query
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateBody<'a> {
    cron_name: &'a str,
    cron_expression: &'a str,
    input: JsonObject,
    additional_metadata: JsonObject,
    #[serde(skip_serializing_if = "Option::is_none")]
    priority: Option<i32>,
}

/// Cron triggers; from [`RestClient::crons`].
#[derive(Clone, Copy, Debug)]
pub struct CronsApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl CronsApi<'_> {
    /// Creates a cron trigger named `name` that runs `workflow` on
    /// `expression` (`cron-workflow-trigger:create`). Sent once, never
    /// retried.
    ///
    /// `workflow` is the name as declared; the client lowercases it and
    /// applies its namespace ([`RestClient::workflow_name`]), which is what
    /// `hatchet-client` registers — unlike the official Go SDK, which sends
    /// a cron's workflow name without the namespace (this follows Python).
    /// `expression` is sent as given. The engine does not validate it:
    /// both supported engines store `"not a cron"` without complaint.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::TriggerOpts;
    /// use serde_json::json;
    ///
    /// let cron = rest
    ///     .crons()
    ///     .create(
    ///         "nightly-report",
    ///         "nightly",
    ///         "0 3 * * *",
    ///         TriggerOpts::new().input(&json!({"full": true})),
    ///     )
    ///     .await?;
    /// println!("created {}", cron.metadata.id);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty workflow, name or
    /// expression, or bad [`TriggerOpts`], before anything is sent. A
    /// workflow the engine does not know is [`Error::Api`] (`400`, "workflow
    /// not found"). Otherwise as for any call (see [`Error`]).
    pub async fn create(
        &self,
        workflow: &str,
        name: &str,
        expression: &str,
        opts: TriggerOpts,
    ) -> Result<Cron> {
        if workflow.is_empty() || name.is_empty() || expression.is_empty() {
            return Err(Error::InvalidArgument(
                "a cron needs a workflow, a name and an expression".into(),
            ));
        }
        let (input, additional_metadata, priority) = opts.parts()?;
        let body = CreateBody {
            cron_name: name,
            cron_expression: expression,
            input,
            additional_metadata,
            priority,
        };
        let workflow = self.client.workflow_name(workflow);
        call_json(
            &self.client.inner,
            Operation::CronWorkflowTriggerCreate,
            &[&workflow],
            &body,
        )
        .await
    }

    /// Lists crons (`cron-workflow:list`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::{CronListQuery, CronOrderBy, SortDirection};
    ///
    /// let page = rest
    ///     .crons()
    ///     .list(
    ///         CronListQuery::new()
    ///             .workflow_name("nightly-report")
    ///             .order_by(CronOrderBy::CreatedAt, SortDirection::Desc),
    ///     )
    ///     .await?;
    /// for cron in &page.rows {
    ///     println!("{:?}: {}", cron.name, cron.cron);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call (see [`Error`]).
    pub async fn list(&self, query: CronListQuery) -> Result<Page<Cron>> {
        self.client
            .inner
            .call(Operation::CronWorkflowList, &[], query.query(self.client))
            .await
    }

    /// One cron, by id (`workflow-cron:get`).
    ///
    /// # Errors
    ///
    /// **An id the engine does not know is [`Error::Http`] with status
    /// `500`, not [`Error::NotFound`]** — both supported engines answer a
    /// cron that does not exist (or was deleted) with
    /// `500 Internal Server Error`. An id that is not a UUID is
    /// [`Error::Http`] with status `400`. [`Error::InvalidArgument`] for an
    /// empty id, before anything is sent. Otherwise as for any call (see
    /// [`Error`]).
    pub async fn get(&self, cron_id: &str) -> Result<Cron> {
        self.client
            .inner
            .call(Operation::WorkflowCronGet, &[cron_id], Query::new())
            .await
    }

    /// Deletes a cron (`workflow-cron:delete`). Both supported engines
    /// answer `204`; any 2xx is success (the official Go SDK treats only
    /// `200` as success, so it reports every delete as failed). Sent once,
    /// never retried.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty id, before anything is sent;
    /// otherwise as for any call (see [`Error`]).
    pub async fn delete(&self, cron_id: &str) -> Result<()> {
        call_unit(
            &self.client.inner,
            Operation::WorkflowCronDelete,
            &[cron_id],
        )
        .await
    }
}

impl RestClient {
    /// Cron triggers: `create`, `list`, `get`, `delete`.
    pub fn crons(&self) -> CronsApi<'_> {
        CronsApi { client: self }
    }
}
