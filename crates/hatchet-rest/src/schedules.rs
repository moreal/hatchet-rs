//! Scheduled runs: one run of a workflow at an instant
//! (`scheduled-workflow-run:create`, `workflow-scheduled:list`,
//! `workflow-scheduled:get`, `workflow-scheduled:delete`).
//!
//! The engine also has a v0 gRPC call for this
//! (`WorkflowService/ScheduleWorkflow`), but the official Go SDK schedules
//! over REST, and so does this crate.

use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use tracing::Instrument;

use crate::time::{deserialize, deserialize_option, format_rfc3339};
use crate::transport::{Query, metadata_pairs};
use crate::types::{SortDirection, string_enum};
use crate::{
    Error, JsonObject, Operation, Page, ResourceMeta, RestClient, Result, TriggerOpts,
    TriggerOrigin,
};

string_enum! {
    /// The status of a workflow run in the older, v0 vocabulary the
    /// scheduled-run endpoints use (`WorkflowRunStatus`).
    WorkflowRunStatus {
        /// Pending.
        Pending => "PENDING",
        /// Running.
        Running => "RUNNING",
        /// Succeeded.
        Succeeded => "SUCCEEDED",
        /// Failed.
        Failed => "FAILED",
        /// Cancelled.
        Cancelled => "CANCELLED",
        /// Queued.
        Queued => "QUEUED",
        /// Backing off before a retry.
        Backoff => "BACKOFF",
    }
}

string_enum! {
    /// A scheduled run's status, for [`ScheduleListQuery::statuses`]
    /// (`ScheduledRunStatus`).
    ScheduledRunStatus {
        /// Pending.
        Pending => "PENDING",
        /// Running.
        Running => "RUNNING",
        /// Succeeded.
        Succeeded => "SUCCEEDED",
        /// Failed.
        Failed => "FAILED",
        /// Cancelled.
        Cancelled => "CANCELLED",
        /// Queued.
        Queued => "QUEUED",
        /// Not triggered yet.
        Scheduled => "SCHEDULED",
    }
}

string_enum! {
    /// What [`ScheduleListQuery::order_by`] sorts on
    /// (`ScheduledWorkflowsOrderByField`).
    ScheduleOrderBy {
        /// When it fires.
        TriggerAt => "triggerAt",
        /// When it was created.
        CreatedAt => "createdAt",
    }
}

/// A scheduled run (`ScheduledWorkflows`).
///
/// Before it fires, the engine sends Go's zero time for
/// `workflowRunCreatedAt` (read as `None`) and `""` for `workflowRunName`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ScheduledRun {
    /// Id and timestamps; `metadata.id` is what [`SchedulesApi::get`] and
    /// [`SchedulesApi::delete`] take.
    pub metadata: ResourceMeta,
    /// The tenant.
    pub tenant_id: String,
    /// The workflow it runs.
    pub workflow_id: String,
    /// That workflow's version.
    pub workflow_version_id: String,
    /// That workflow's name as registered (lowercased, namespaced).
    pub workflow_name: String,
    /// When it fires.
    #[serde(deserialize_with = "deserialize")]
    pub trigger_at: SystemTime,
    /// Declared with the workflow or created through the API.
    pub method: TriggerOrigin,
    /// The run's input.
    #[serde(default)]
    pub input: Option<JsonObject>,
    /// The run's metadata.
    #[serde(default)]
    pub additional_metadata: Option<JsonObject>,
    /// The run it started, once it fired.
    #[serde(default)]
    pub workflow_run_id: Option<String>,
    /// That run's status.
    #[serde(default)]
    pub workflow_run_status: Option<WorkflowRunStatus>,
    /// That run's name.
    #[serde(default)]
    pub workflow_run_name: Option<String>,
    /// When that run was created.
    #[serde(default, deserialize_with = "deserialize_option")]
    pub workflow_run_created_at: Option<SystemTime>,
    /// The run's priority.
    #[serde(default)]
    pub priority: Option<i32>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Which scheduled runs [`SchedulesApi::list`] returns. Only the settings
/// given a value are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct ScheduleListQuery {
    offset: Option<i64>,
    limit: Option<i64>,
    order_by: Option<(ScheduleOrderBy, SortDirection)>,
    workflow_id: Option<String>,
    parent_workflow_run_id: Option<String>,
    parent_step_run_id: Option<String>,
    additional_metadata: Vec<String>,
    statuses: Vec<ScheduledRunStatus>,
}

impl ScheduleListQuery {
    /// Every scheduled run, in the engine's default order and page size.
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

    /// Sort order.
    pub fn order_by(mut self, field: ScheduleOrderBy, direction: SortDirection) -> Self {
        self.order_by = Some((field, direction));
        self
    }

    /// Only this workflow's, by workflow id.
    pub fn workflow_id(mut self, id: impl Into<String>) -> Self {
        self.workflow_id = Some(id.into());
        self
    }

    /// Only those this workflow run scheduled.
    pub fn parent_workflow_run_id(mut self, id: impl Into<String>) -> Self {
        self.parent_workflow_run_id = Some(id.into());
        self
    }

    /// Only those this task run scheduled.
    pub fn parent_step_run_id(mut self, id: impl Into<String>) -> Self {
        self.parent_step_run_id = Some(id.into());
        self
    }

    /// Only those whose runs carry these metadata pairs, sent as
    /// `"key:value"`.
    pub fn additional_metadata<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        self.additional_metadata.extend(metadata_pairs(pairs));
        self
    }

    /// Only these statuses.
    pub fn statuses(mut self, statuses: impl IntoIterator<Item = ScheduledRunStatus>) -> Self {
        self.statuses.extend(statuses);
        self
    }

    fn query(&self) -> Query {
        let mut query = Query::new();
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        if let Some((field, direction)) = &self.order_by {
            query.push("orderByField", field);
            query.push("orderByDirection", direction);
        }
        query.push_opt("workflowId", self.workflow_id.as_deref());
        query.push_opt(
            "parentWorkflowRunId",
            self.parent_workflow_run_id.as_deref(),
        );
        query.push_opt("parentStepRunId", self.parent_step_run_id.as_deref());
        query.push_all("additionalMetadata", &self.additional_metadata);
        query.push_all("statuses", &self.statuses);
        query
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateBody {
    trigger_at: String,
    input: JsonObject,
    additional_metadata: JsonObject,
    #[serde(skip_serializing_if = "Option::is_none")]
    priority: Option<i32>,
}

/// Scheduled runs; from [`RestClient::schedules`].
#[derive(Clone, Copy, Debug)]
pub struct SchedulesApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl SchedulesApi<'_> {
    /// Schedules one run of `workflow` at `at`
    /// (`scheduled-workflow-run:create`). Sent once, never retried.
    ///
    /// `workflow` is the name as declared; the client lowercases it and
    /// applies its namespace ([`RestClient::workflow_name`]), as the
    /// official SDKs do. `at` is sent in RFC 3339 (UTC); an instant in the
    /// past is not refused — both supported engines accept it.
    ///
    /// Runs inside a `hatchet.schedule_workflow` span, and adds no trace
    /// context to the run's metadata (see [Tracing](crate#tracing)).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use std::time::{Duration, SystemTime};
    /// use hatchet_rest::TriggerOpts;
    ///
    /// let in_an_hour = SystemTime::now() + Duration::from_secs(3600);
    /// let scheduled = rest
    ///     .schedules()
    ///     .create("nightly-report", in_an_hour, TriggerOpts::new())
    ///     .await?;
    /// println!("scheduled {}", scheduled.metadata.id);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty workflow or bad
    /// [`TriggerOpts`], before anything is sent. Otherwise as for any call
    /// (see [`Error`]).
    pub async fn create(
        &self,
        workflow: &str,
        at: SystemTime,
        opts: TriggerOpts,
    ) -> Result<ScheduledRun> {
        // The span Go's schedules client opens (`sdks/go/features/schedules.go:57-64`):
        // the workflow as the caller named it, and the instant. Go puts no
        // trace context into the scheduled run's metadata; neither does this.
        let trigger_at = format_rfc3339(at);
        let span = tracing::info_span!(
            "hatchet.schedule_workflow",
            otel.kind = "producer",
            otel.status_code = tracing::field::Empty,
            otel.status_description = tracing::field::Empty,
            instrumentor = "hatchet",
            hatchet.workflow_name = workflow,
            hatchet.trigger_at = trigger_at.as_str(),
        );
        let created = async {
            if workflow.is_empty() {
                return Err(Error::InvalidArgument(
                    "a scheduled run needs a workflow".into(),
                ));
            }
            let (input, additional_metadata, priority) = opts.parts()?;
            let body = CreateBody {
                trigger_at,
                input,
                additional_metadata,
                priority,
            };
            let workflow = self.client.workflow_name(workflow);
            self.client
                .inner
                .call_json(Operation::ScheduledWorkflowRunCreate, &[&workflow], &body)
                .await
        }
        .instrument(span.clone())
        .await;
        match &created {
            Ok(_) => {
                span.record("otel.status_code", "ok");
            }
            Err(error) => {
                span.record("otel.status_description", error.to_string().as_str());
            }
        }
        created
    }

    /// Lists scheduled runs (`workflow-scheduled:list`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::{ScheduleListQuery, ScheduledRunStatus};
    ///
    /// let page = rest
    ///     .schedules()
    ///     .list(ScheduleListQuery::new().statuses([ScheduledRunStatus::Scheduled]))
    ///     .await?;
    /// println!("{} pending", page.rows.len());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call (see [`Error`]).
    pub async fn list(&self, query: ScheduleListQuery) -> Result<Page<ScheduledRun>> {
        self.client
            .inner
            .call(Operation::WorkflowScheduledList, &[], query.query())
            .await
    }

    /// One scheduled run, by id (`workflow-scheduled:get`).
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for an id the engine does not know (both
    /// supported engines answer `404` "scheduled workflow run not found");
    /// [`Error::InvalidArgument`] for an empty id, before anything is sent;
    /// otherwise as for any call (see [`Error`]).
    pub async fn get(&self, id: &str) -> Result<ScheduledRun> {
        self.client
            .inner
            .call(Operation::WorkflowScheduledGet, &[id], Query::new())
            .await
    }

    /// Deletes a scheduled run (`workflow-scheduled:delete`). Both
    /// supported engines answer `204`; any 2xx is success (the official Go
    /// SDK treats only `200` as success). Sent once, never retried.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty id, before anything is sent;
    /// otherwise as for any call (see [`Error`]).
    pub async fn delete(&self, id: &str) -> Result<()> {
        self.client
            .inner
            .call_unit(Operation::WorkflowScheduledDelete, &[id])
            .await
    }
}

impl RestClient {
    /// Scheduled runs: `create`, `list`, `get`, `delete`.
    pub fn schedules(&self) -> SchedulesApi<'_> {
        SchedulesApi { client: self }
    }
}
