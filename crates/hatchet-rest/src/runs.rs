//! Workflow runs and the tasks in them: read (`get`, `status`, `list`),
//! act on (`cancel`, `replay`, `restore`) and branch a durable task.
//!
//! `hatchet-client` reaches cancel, replay, restore and a run's details
//! over gRPC as well (`RunsClient`). Both work; the REST calls here are the
//! ones the official Go SDK's `RunsClient` makes
//! (`sdks/go/features/runs.go`), and listing, the status alone, logs and
//! durable branching exist only here. A process that only runs workers and
//! triggers runs needs no REST client.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::time::{deserialize, deserialize_option, format_rfc3339};
use crate::transport::{Inner, Query};
use crate::types::string_enum;
use crate::{Error, JsonObject, Operation, Page, ResourceMeta, RestClient, Result};

// ---------------------------------------------------------------------------
// Helpers the runs, logs, crons, schedules and workflows bundles share.

string_enum! {
    /// Sort direction of the log, cron and scheduled-run lists.
    SortDirection {
        /// Ascending.
        Asc => "ASC",
        /// Descending.
        Desc => "DESC",
    }
}

/// Adds `name=value` once per value: arrays go on the wire as repeated
/// keys (`statuses=A&statuses=B`), which both supported engines accept.
pub(crate) fn push_all<T: std::fmt::Display>(query: &mut Query, name: &'static str, values: &[T]) {
    for value in values {
        query.push(name, value);
    }
}

/// Metadata pairs as the list filters take them: `"key:value"`.
pub(crate) fn metadata_pairs<K: AsRef<str>, V: AsRef<str>>(
    pairs: impl IntoIterator<Item = (K, V)>,
) -> impl Iterator<Item = String> {
    pairs
        .into_iter()
        .map(|(key, value)| format!("{}:{}", key.as_ref(), value.as_ref()))
}

/// Sends `operation` with `body` as its JSON body and decodes the answer;
/// an empty answer reads as `null`.
pub(crate) async fn call_json<T: DeserializeOwned>(
    inner: &Inner,
    operation: Operation,
    args: &[&str],
    body: &impl Serialize,
) -> Result<T> {
    let body = serde_json::to_vec(body).map_err(|source| Error::Json { operation, source })?;
    let bytes = inner
        .send(operation, args, Query::new(), Some(body))
        .await?;
    decode(operation, &bytes)
}

/// Sends a bodiless request whose success answer carries no body (`204`),
/// ignoring whatever body a 2xx does carry.
pub(crate) async fn call_unit(inner: &Inner, operation: Operation, args: &[&str]) -> Result<()> {
    inner.send(operation, args, Query::new(), None).await?;
    Ok(())
}

fn decode<T: DeserializeOwned>(operation: Operation, bytes: &[u8]) -> Result<T> {
    let bytes = if bytes.iter().all(u8::is_ascii_whitespace) {
        b"null".as_slice()
    } else {
        bytes
    };
    serde_json::from_slice(bytes).map_err(|source| Error::Json { operation, source })
}

// ---------------------------------------------------------------------------
// Types.

string_enum! {
    /// A run's or task's status (`V1TaskStatus`). Unlike `hatchet-client`'s
    /// gRPC `RunStatus` there is no `EVICTED` here — see
    /// [`TaskSummary::is_evicted`].
    TaskStatus {
        /// Waiting for a worker.
        Queued => "QUEUED",
        /// On a worker.
        Running => "RUNNING",
        /// Finished with output.
        Completed => "COMPLETED",
        /// Stopped before it finished.
        Cancelled => "CANCELLED",
        /// Finished with an error.
        Failed => "FAILED",
    }
}

impl TaskStatus {
    /// Whether the status is final (completed, cancelled or failed).
    #[must_use]
    pub fn is_done(&self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}

string_enum! {
    /// Whether a listed row is a whole DAG or a single task
    /// (`V1WorkflowType`).
    RunKind {
        /// A workflow of several tasks.
        Dag => "DAG",
        /// A task.
        Task => "TASK",
    }
}

string_enum! {
    /// How several metadata pairs combine in a run list
    /// (`V1AdditionalMetadataOperator`; not in the v0.80.0 spec).
    MetadataOperator {
        /// Runs carrying any of the pairs.
        Or => "OR",
        /// Runs carrying all of them.
        And => "AND",
    }
}

string_enum! {
    /// Which running tasks a run list returns (`V1RunningFilter`).
    RunningFilter {
        /// On a worker or evicted.
        All => "ALL",
        /// Evicted only.
        Evicted => "EVICTED",
        /// On a worker only.
        OnWorker => "ON_WORKER",
    }
}

/// A task run (or a DAG run, in a list) as a list shows it
/// (`V1TaskSummary`).
///
/// Optional timestamps the engine leaves unset arrive as Go's zero time and
/// read as `None`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct TaskSummary {
    /// Id and timestamps of the row.
    pub metadata: ResourceMeta,
    /// The task run's id — what [`RunsApi::cancel`], [`RunsApi::replay`],
    /// [`RunsApi::restore`] and [`LogsApi::list`](crate::LogsApi::list)
    /// take. For a DAG row it is the workflow run's id.
    pub task_external_id: String,
    /// The engine's internal task id.
    pub task_id: i64,
    /// The workflow run it belongs to.
    pub workflow_run_external_id: String,
    /// The workflow's id.
    pub workflow_id: String,
    /// The name the dashboard shows.
    pub display_name: String,
    /// Its status.
    pub status: TaskStatus,
    /// A DAG row or a task row.
    #[serde(rename = "type")]
    pub kind: RunKind,
    /// The tenant.
    pub tenant_id: String,
    /// When it was created. The spec calls it required, but both supported
    /// engines send Go's zero time for the tasks of
    /// [`RunsApi::get`], which reads as `None`.
    #[serde(default, deserialize_with = "deserialize_option")]
    pub created_at: Option<SystemTime>,
    /// When the task row was inserted.
    #[serde(deserialize_with = "deserialize")]
    pub task_inserted_at: SystemTime,
    /// How many children it spawned.
    #[serde(default)]
    pub num_spawned_children: i64,
    /// Its input (`{}` in a run list's rows unless payloads are included).
    #[serde(default)]
    pub input: Value,
    /// Its output (`{}` until it has one).
    #[serde(default)]
    pub output: Value,
    /// Additional metadata.
    #[serde(default)]
    pub additional_metadata: Option<JsonObject>,
    /// The action id (`workflow:task`; empty on a DAG row).
    #[serde(default)]
    pub action_id: Option<String>,
    /// Retries so far.
    #[serde(default)]
    pub retry_count: Option<i64>,
    /// The attempt number.
    #[serde(default)]
    pub attempt: Option<i64>,
    /// Child rows (a DAG's tasks), when the engine includes them.
    #[serde(default)]
    pub children: Vec<TaskSummary>,
    /// Run time in milliseconds.
    #[serde(default)]
    pub duration: Option<i64>,
    /// Whether it is a durable task (not sent by v0.80.0).
    #[serde(default)]
    pub is_durable: Option<bool>,
    /// Whether it is evicted — the one way to see eviction over REST.
    #[serde(default)]
    pub is_evicted: Option<bool>,
    /// The error, for a failed task; the engine sends `""` otherwise.
    #[serde(default)]
    pub error_message: Option<String>,
    /// When it started.
    #[serde(default, deserialize_with = "deserialize_option")]
    pub started_at: Option<SystemTime>,
    /// When it finished.
    #[serde(default, deserialize_with = "deserialize_option")]
    pub finished_at: Option<SystemTime>,
    /// The step id.
    #[serde(default)]
    pub step_id: Option<String>,
    /// The workflow's name.
    #[serde(default)]
    pub workflow_name: Option<String>,
    /// The workflow version.
    #[serde(default)]
    pub workflow_version_id: Option<String>,
    /// The parent task run, for a child.
    #[serde(default)]
    pub parent_task_external_id: Option<String>,
    /// The idempotency key, when one applied (not sent by v0.80.0).
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// Fields this crate does not model (`workflowConfig`,
    /// `payloadsRestricted`, …), as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// A workflow run (`V1WorkflowRun`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WorkflowRun {
    /// Id and timestamps; `metadata.id` is the run id.
    pub metadata: ResourceMeta,
    /// Its status.
    pub status: TaskStatus,
    /// The tenant.
    pub tenant_id: String,
    /// The name the dashboard shows.
    pub display_name: String,
    /// The workflow's id.
    pub workflow_id: String,
    /// Its input.
    #[serde(default)]
    pub input: Value,
    /// Its output.
    #[serde(default)]
    pub output: Value,
    /// Additional metadata.
    #[serde(default)]
    pub additional_metadata: Option<JsonObject>,
    /// The error, for a failed run; the engine sends `""` otherwise.
    #[serde(default)]
    pub error_message: Option<String>,
    /// When it was created.
    #[serde(default, deserialize_with = "deserialize_option")]
    pub created_at: Option<SystemTime>,
    /// When it started.
    #[serde(default, deserialize_with = "deserialize_option")]
    pub started_at: Option<SystemTime>,
    /// When it finished.
    #[serde(default, deserialize_with = "deserialize_option")]
    pub finished_at: Option<SystemTime>,
    /// Run time in milliseconds.
    #[serde(default)]
    pub duration: Option<i64>,
    /// The workflow version.
    #[serde(default)]
    pub workflow_version_id: Option<String>,
    /// The parent task run, for a child run.
    #[serde(default)]
    pub parent_task_external_id: Option<String>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// One event in a task run's history (`V1TaskEvent`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct TaskEvent {
    /// The event's id.
    pub id: i64,
    /// The task run it is about.
    pub task_id: String,
    /// When it happened.
    #[serde(deserialize_with = "deserialize")]
    pub timestamp: SystemTime,
    /// What happened, as the spec's `V1TaskEventType` spells it
    /// (`"STARTED"`, `"FINISHED"`, `"FAILED"`, …). The set grows between
    /// engine versions, so it is kept as text.
    pub event_type: String,
    /// The engine's message.
    #[serde(default)]
    pub message: String,
    /// The error, for a failure.
    #[serde(default)]
    pub error_message: Option<String>,
    /// The output, as text.
    #[serde(default)]
    pub output: Option<String>,
    /// The worker, when one was involved.
    #[serde(default)]
    pub worker_id: Option<String>,
    /// The task's display name.
    #[serde(default)]
    pub task_display_name: Option<String>,
    /// The retry it belongs to.
    #[serde(default)]
    pub retry_count: Option<i64>,
    /// The attempt it belongs to.
    #[serde(default)]
    pub attempt: Option<i64>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// A workflow run with its tasks and history (`V1WorkflowRunDetails`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WorkflowRunDetails {
    /// The run.
    pub run: WorkflowRun,
    /// Its tasks.
    #[serde(default)]
    pub tasks: Vec<TaskSummary>,
    /// The events of its tasks.
    #[serde(default)]
    pub task_events: Vec<TaskEvent>,
    /// The DAG's shape as the engine sends it: a list of task nodes
    /// (`taskExternalId`, `stepId`, `taskName`, `childrenStepIds`).
    #[serde(default)]
    pub shape: Value,
    /// Fields this crate does not model (`workflowConfig`, …), as the
    /// engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// The answer to [`RunsApi::branch_durable_task`]
/// (`V1BranchDurableTaskResponse`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct DurableBranch {
    /// The durable task run.
    pub task_external_id: String,
    /// The node the branch replays from.
    pub node_id: i64,
    /// The branch.
    pub branch_id: i64,
}

// ---------------------------------------------------------------------------
// Requests.

/// Which runs [`RunsApi::list`] returns. Only the settings given a value
/// are sent, except `since` and `only_tasks`, which are always sent.
///
/// ```
/// use std::time::{Duration, SystemTime};
/// use hatchet_rest::{RunListQuery, TaskStatus};
///
/// let query = RunListQuery::new()
///     .since(SystemTime::now() - Duration::from_secs(3600))
///     .statuses([TaskStatus::Failed])
///     .additional_metadata([("customer", "acme")])
///     .limit(20);
/// # let _ = query;
/// ```
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct RunListQuery {
    since: Option<SystemTime>,
    until: Option<SystemTime>,
    statuses: Vec<TaskStatus>,
    workflow_ids: Vec<String>,
    worker_id: Option<String>,
    only_tasks: bool,
    parent_task_external_id: Option<String>,
    triggering_event_external_id: Option<String>,
    additional_metadata: Vec<String>,
    metadata_operator: Option<MetadataOperator>,
    include_payloads: Option<bool>,
    running_filter: Option<RunningFilter>,
    idempotency_keys: Vec<String>,
    offset: Option<i64>,
    limit: Option<i64>,
}

impl RunListQuery {
    /// Every run, DAG rows and task rows alike (`only_tasks=false`, as in
    /// the official Python SDK).
    ///
    /// Without [`since`](Self::since) the query asks for runs since
    /// 1970-01-01 — v0.107.0 refuses a run list without `since` (`400`),
    /// so it is always sent.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs created at or after `since`.
    pub fn since(mut self, since: SystemTime) -> Self {
        self.since = Some(since);
        self
    }

    /// Runs created before `until`.
    pub fn until(mut self, until: SystemTime) -> Self {
        self.until = Some(until);
        self
    }

    /// Only these statuses.
    pub fn statuses(mut self, statuses: impl IntoIterator<Item = TaskStatus>) -> Self {
        self.statuses.extend(statuses);
        self
    }

    /// Only these workflows (by id).
    pub fn workflow_ids(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.workflow_ids.extend(ids.into_iter().map(Into::into));
        self
    }

    /// Only runs on this worker.
    pub fn worker_id(mut self, id: impl Into<String>) -> Self {
        self.worker_id = Some(id.into());
        self
    }

    /// Task rows only, no DAG rows.
    pub fn only_tasks(mut self, only_tasks: bool) -> Self {
        self.only_tasks = only_tasks;
        self
    }

    /// Only children of this task run.
    pub fn parent_task_external_id(mut self, id: impl Into<String>) -> Self {
        self.parent_task_external_id = Some(id.into());
        self
    }

    /// Only runs this event triggered.
    pub fn triggering_event_external_id(mut self, id: impl Into<String>) -> Self {
        self.triggering_event_external_id = Some(id.into());
        self
    }

    /// Only runs carrying these metadata pairs, sent as `"key:value"`.
    /// How several pairs combine is the engine's default unless
    /// [`metadata_operator`](Self::metadata_operator) says otherwise.
    pub fn additional_metadata<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        self.additional_metadata.extend(metadata_pairs(pairs));
        self
    }

    /// How several metadata pairs combine. Not in the v0.80.0 spec.
    pub fn metadata_operator(mut self, operator: MetadataOperator) -> Self {
        self.metadata_operator = Some(operator);
        self
    }

    /// Whether rows carry inputs and outputs.
    pub fn include_payloads(mut self, include: bool) -> Self {
        self.include_payloads = Some(include);
        self
    }

    /// Which running tasks to return.
    pub fn running_filter(mut self, filter: RunningFilter) -> Self {
        self.running_filter = Some(filter);
        self
    }

    /// Only runs with these idempotency keys. Not in the v0.80.0 spec, and
    /// a v0.80.0 engine was observed to ignore it (every run is listed).
    pub fn idempotency_keys(mut self, keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.idempotency_keys
            .extend(keys.into_iter().map(Into::into));
        self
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

    fn query(&self) -> Query {
        let mut query = Query::new();
        query.push("since", format_rfc3339(self.since.unwrap_or(UNIX_EPOCH)));
        query.push_opt("until", self.until.map(format_rfc3339));
        query.push("only_tasks", self.only_tasks);
        push_all(&mut query, "statuses", &self.statuses);
        push_all(&mut query, "workflow_ids", &self.workflow_ids);
        query.push_opt("worker_id", self.worker_id.as_deref());
        query.push_opt(
            "parent_task_external_id",
            self.parent_task_external_id.as_deref(),
        );
        query.push_opt(
            "triggering_event_external_id",
            self.triggering_event_external_id.as_deref(),
        );
        push_all(&mut query, "additional_metadata", &self.additional_metadata);
        query.push_opt(
            "additional_metadata_operator",
            self.metadata_operator.as_ref(),
        );
        query.push_opt("include_payloads", self.include_payloads);
        query.push_opt("running_filter", self.running_filter.as_ref());
        push_all(&mut query, "idempotency_keys", &self.idempotency_keys);
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        query
    }
}

/// The filter half of a [`RunSelector`] (`V1TaskFilter`). Every condition
/// set here has to hold.
///
/// **A filter that narrows nothing is refused.** With no statuses, no
/// workflow ids and no metadata, the filter matches every run of the
/// tenant in its time window; [`RunsApi::cancel`] and [`RunsApi::replay`]
/// return [`Error::InvalidArgument`] instead of sending it. `since` and
/// `until` alone do not count as narrowing. This is the SDK's rule, not the
/// engine's — the same one `hatchet-client`'s `TasksFilter` applies.
///
/// ```
/// use std::time::{Duration, SystemTime};
/// use hatchet_rest::{TaskFilter, TaskStatus};
///
/// let filter = TaskFilter::new()
///     .since(SystemTime::now() - Duration::from_secs(3600))
///     .statuses([TaskStatus::Failed])
///     .additional_metadata([("customer", "acme")]);
/// # let _ = filter;
/// ```
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct TaskFilter {
    since: Option<SystemTime>,
    until: Option<SystemTime>,
    statuses: Vec<TaskStatus>,
    workflow_ids: Vec<String>,
    additional_metadata: Vec<String>,
}

impl TaskFilter {
    /// A filter with no conditions yet. The API requires `since`; without
    /// [`since`](Self::since) the filter is sent with 1970-01-01.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs created at or after `since`.
    pub fn since(mut self, since: SystemTime) -> Self {
        self.since = Some(since);
        self
    }

    /// Runs created before `until`.
    pub fn until(mut self, until: SystemTime) -> Self {
        self.until = Some(until);
        self
    }

    /// Only these statuses.
    pub fn statuses(mut self, statuses: impl IntoIterator<Item = TaskStatus>) -> Self {
        self.statuses.extend(statuses);
        self
    }

    /// Only these workflows (by id).
    pub fn workflow_ids(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.workflow_ids.extend(ids.into_iter().map(Into::into));
        self
    }

    /// Only runs carrying these metadata pairs, sent as `"key:value"`.
    pub fn additional_metadata<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        self.additional_metadata.extend(metadata_pairs(pairs));
        self
    }
}

/// Which task runs [`RunsApi::cancel`] and [`RunsApi::replay`] act on:
/// named ones, or the ones a [`TaskFilter`] matches — never both.
#[derive(Clone, Debug)]
#[must_use]
pub struct RunSelector {
    ids: Vec<String>,
    filter: Option<TaskFilter>,
}

impl RunSelector {
    /// These runs, by id. The engine takes a task run's id
    /// ([`TaskSummary::task_external_id`]) or a workflow run's id (the
    /// whole run).
    pub fn ids(ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            ids: ids.into_iter().map(Into::into).collect(),
            filter: None,
        }
    }

    /// The task runs `filter` matches.
    pub fn filter(filter: TaskFilter) -> Self {
        Self {
            ids: Vec::new(),
            filter: Some(filter),
        }
    }

    fn body(&self) -> Result<SelectorBody<'_>> {
        let Some(filter) = &self.filter else {
            if self.ids.is_empty() {
                return Err(Error::InvalidArgument(
                    "a run selector needs at least one id".into(),
                ));
            }
            if self.ids.iter().any(String::is_empty) {
                return Err(Error::InvalidArgument(
                    "a run selector's ids must not be empty".into(),
                ));
            }
            return Ok(SelectorBody {
                external_ids: &self.ids,
                filter: None,
            });
        };
        if filter.statuses.is_empty()
            && filter.workflow_ids.is_empty()
            && filter.additional_metadata.is_empty()
        {
            return Err(Error::InvalidArgument(
                "a run filter must narrow by statuses, workflow ids or metadata; `since` and \
                 `until` alone would act on every run of the tenant in that window"
                    .into(),
            ));
        }
        Ok(SelectorBody {
            external_ids: &[],
            filter: Some(FilterBody {
                since: format_rfc3339(filter.since.unwrap_or(UNIX_EPOCH)),
                until: filter.until.map(format_rfc3339),
                statuses: &filter.statuses,
                workflow_ids: &filter.workflow_ids,
                additional_metadata: &filter.additional_metadata,
            }),
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SelectorBody<'a> {
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    external_ids: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    filter: Option<FilterBody<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FilterBody<'a> {
    since: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    until: Option<String>,
    #[serde(skip_serializing_if = "<[TaskStatus]>::is_empty")]
    statuses: &'a [TaskStatus],
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    workflow_ids: &'a [String],
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    additional_metadata: &'a [String],
}

#[derive(Deserialize)]
struct Ids {
    #[serde(default)]
    ids: Vec<String>,
}

#[derive(Deserialize)]
struct Requeued {
    requeued: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BranchBody<'a> {
    task_external_id: &'a str,
    node_id: i64,
    branch_id: i64,
}

// ---------------------------------------------------------------------------
// The endpoint.

/// Workflow runs and task runs; from [`RestClient::runs`].
#[derive(Clone, Copy, Debug)]
pub struct RunsApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl RunsApi<'_> {
    /// A workflow run with its tasks and events (`v1-workflow-run:get`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, run_id: &str) -> hatchet_rest::Result<()> {
    /// let details = rest.runs().get(run_id).await?;
    /// println!("{}: {}", details.run.display_name, details.run.status);
    /// for task in &details.tasks {
    ///     println!("  {} {}", task.display_name, task.status);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for a run the engine does not know;
    /// [`Error::InvalidArgument`] for an empty id, before anything is sent;
    /// otherwise as for any call (see [`Error`]).
    pub async fn get(&self, run_id: &str) -> Result<WorkflowRunDetails> {
        self.client
            .inner
            .call(Operation::V1WorkflowRunGet, &[run_id], Query::new())
            .await
    }

    /// Just a workflow run's status (`v1-workflow-run:get-status`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, run_id: &str) -> hatchet_rest::Result<()> {
    /// if rest.runs().status(run_id).await?.is_done() {
    ///     println!("finished");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`get`](Self::get).
    pub async fn status(&self, run_id: &str) -> Result<TaskStatus> {
        self.client
            .inner
            .call(Operation::V1WorkflowRunGetStatus, &[run_id], Query::new())
            .await
    }

    /// Lists runs, newest first (`v1-workflow-run:list`).
    ///
    /// The engine's own status bookkeeping trails what a handler has
    /// already done, so a run that just finished may still list as
    /// `RUNNING` for a moment; to find one run you just triggered, narrow
    /// by a metadata tag rather than by status.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::{RunListQuery, TaskStatus};
    ///
    /// let page = rest
    ///     .runs()
    ///     .list(RunListQuery::new().statuses([TaskStatus::Failed]).limit(20))
    ///     .await?;
    /// for run in &page.rows {
    ///     println!("{} {:?}", run.display_name, run.error_message);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call (see [`Error`]).
    pub async fn list(&self, query: RunListQuery) -> Result<Page<TaskSummary>> {
        self.client
            .inner
            .call(Operation::V1WorkflowRunList, &[], query.query())
            .await
    }

    /// Cancels runs (`v1-task:cancel`) and returns the ids the engine
    /// reports as cancelled. Sent once, never retried. The engine answers
    /// with the ids it accepted — including a run that had already
    /// finished — so an id in the answer does not prove the run was still
    /// going.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, run_id: &str) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::RunSelector;
    ///
    /// let cancelled = rest.runs().cancel(RunSelector::ids([run_id])).await?;
    /// println!("cancelled {cancelled:?}");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for a selector with no ids, an empty id,
    /// or a [`TaskFilter`] that narrows nothing, before anything is sent;
    /// otherwise as for any call (see [`Error`]).
    pub async fn cancel(&self, selector: RunSelector) -> Result<Vec<String>> {
        let body = selector.body()?;
        let ids: Ids = call_json(&self.client.inner, Operation::V1TaskCancel, &[], &body).await?;
        Ok(ids.ids)
    }

    /// Replays runs (`v1-task:replay`) and returns the ids the engine
    /// reports as replayed. Sent once, never retried.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::{RunSelector, TaskFilter, TaskStatus};
    ///
    /// let filter = TaskFilter::new()
    ///     .statuses([TaskStatus::Failed])
    ///     .additional_metadata([("batch", "2026-09-26")]);
    /// let replayed = rest.runs().replay(RunSelector::filter(filter)).await?;
    /// println!("replayed {}", replayed.len());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`cancel`](Self::cancel).
    pub async fn replay(&self, selector: RunSelector) -> Result<Vec<String>> {
        let body = selector.body()?;
        let ids: Ids = call_json(&self.client.inner, Operation::V1TaskReplay, &[], &body).await?;
        Ok(ids.ids)
    }

    /// Requeues an evicted durable task run (`v1-task:restore`); `true`
    /// when the engine reports it requeued. Sent once, never retried. Both
    /// supported engines answer `true` for a task run that was not evicted
    /// at all (one that had completed, say), so `true` is not proof that
    /// anything was requeued.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, task_run_id: &str) -> hatchet_rest::Result<()> {
    /// let requeued = rest.runs().restore(task_run_id).await?;
    /// # let _ = requeued;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for a task run the engine does not know;
    /// otherwise as for [`get`](Self::get).
    pub async fn restore(&self, task_run_id: &str) -> Result<bool> {
        let answer: Requeued = self
            .client
            .inner
            .call(Operation::V1TaskRestore, &[task_run_id], Query::new())
            .await?;
        Ok(answer.requeued)
    }

    /// Branches a durable task run: replays it from `node_id` of branch
    /// `branch_id` (`v1-durable-task:branch`). Sent once, never retried.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, task_run_id: &str) -> hatchet_rest::Result<()> {
    /// let branch = rest.runs().branch_durable_task(task_run_id, 3, 1).await?;
    /// println!("branch {} from node {}", branch.branch_id, branch.node_id);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Both supported engines answer a task run that is not durable (or a
    /// node or branch that does not exist) with `500`, which is
    /// [`Error::Http`], not [`Error::InvalidArgument`] or
    /// [`Error::NotFound`]; retrying does not help. [`Error::InvalidArgument`]
    /// for an empty task run id, before anything is sent. Otherwise as for
    /// any call (see [`Error`]).
    pub async fn branch_durable_task(
        &self,
        task_run_id: &str,
        node_id: i64,
        branch_id: i64,
    ) -> Result<DurableBranch> {
        if task_run_id.is_empty() {
            return Err(Error::InvalidArgument(
                "branching a durable task needs a non-empty task run id".into(),
            ));
        }
        let body = BranchBody {
            task_external_id: task_run_id,
            node_id,
            branch_id,
        };
        call_json(
            &self.client.inner,
            Operation::V1DurableTaskBranch,
            &[],
            &body,
        )
        .await
    }
}

impl RestClient {
    /// Workflow runs and task runs: `get`, `status`, `list`, `cancel`,
    /// `replay`, `restore`, `branch_durable_task`.
    pub fn runs(&self) -> RunsApi<'_> {
        RunsApi { client: self }
    }
}
