//! Metrics: a workflow's concurrency groups and the tenant's queues
//! (`workflow:get:metrics`, `tenant:get:queue-metrics`,
//! `tenant:get:step-run-queue-metrics`).

use std::collections::BTreeMap;
use std::fmt;

use serde::Deserialize;

use crate::transport::Query;
use crate::{JsonObject, Operation, RestClient, Result};

/// A workflow's concurrency-group counts (`WorkflowMetrics`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WorkflowMetrics {
    /// Runs in the group asked about.
    #[serde(default)]
    pub group_key_runs_count: Option<i64>,
    /// Distinct group keys.
    #[serde(default)]
    pub group_key_count: Option<i64>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Which runs [`MetricsApi::workflow`] counts. Only the settings given a
/// value are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct WorkflowMetricsQuery {
    status: Option<String>,
    group_key: Option<String>,
}

impl WorkflowMetricsQuery {
    /// All of them.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only runs in this status — a `WorkflowRunStatus` of the spec
    /// (`PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `QUEUED`,
    /// `BACKOFF`), sent as its [`Display`](fmt::Display) text.
    pub fn status(mut self, status: impl fmt::Display) -> Self {
        self.status = Some(status.to_string());
        self
    }

    /// Only this concurrency group.
    pub fn group_key(mut self, key: impl Into<String>) -> Self {
        self.group_key = Some(key.into());
        self
    }
}

/// Counts of one queue (`QueueMetrics`).
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct QueueMetrics {
    /// Queued.
    pub num_queued: i64,
    /// Running.
    pub num_running: i64,
    /// Pending.
    pub num_pending: i64,
}

/// The tenant's queue counts (`TenantQueueMetrics`).
#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct TenantQueueMetrics {
    /// Across the tenant.
    #[serde(default)]
    pub total: Option<QueueMetrics>,
    /// Per workflow.
    #[serde(default)]
    pub workflow: BTreeMap<String, QueueMetrics>,
    /// Per queue.
    #[serde(default)]
    pub queues: BTreeMap<String, i64>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Which queues [`MetricsApi::queue`] counts. Only the settings given a
/// value are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct QueueMetricsQuery {
    workflows: Vec<String>,
    additional_metadata: Vec<String>,
}

impl QueueMetricsQuery {
    /// All of them.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only these workflows (by id).
    pub fn workflows(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.workflows.extend(ids.into_iter().map(Into::into));
        self
    }

    /// Only runs carrying these metadata pairs, sent as `key:value`.
    pub fn additional_metadata<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        self.additional_metadata.extend(
            pairs
                .into_iter()
                .map(|(key, value)| format!("{}:{}", key.as_ref(), value.as_ref())),
        );
        self
    }
}

/// The tenant's task queue counts (`TenantStepRunQueueMetrics`), e.g.
/// `{"queues": {"greet:greet": 1}}` as both supported engines answer. The
/// spec gives `queues` no value schema, so it stays JSON.
#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct TaskQueueMetrics {
    /// Per queue (a task's action id), as the engine sends it.
    #[serde(default)]
    pub queues: JsonObject,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Metrics; from [`RestClient::metrics`].
#[derive(Clone, Copy, Debug)]
pub struct MetricsApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl RestClient {
    /// Metrics (`workflow:get:metrics`, `tenant:get:queue-metrics`,
    /// `tenant:get:step-run-queue-metrics`).
    pub fn metrics(&self) -> MetricsApi<'_> {
        MetricsApi { client: self }
    }
}

impl MetricsApi<'_> {
    /// A workflow's concurrency-group counts (`workflow:get:metrics`).
    /// Takes the workflow's **id**, not its name.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) for an
    /// empty id; otherwise as for any call. Both supported engines
    /// answered `500` `{"message":"Internal Server Error"}` (an
    /// [`Error::Http`](crate::Error::Http)) for the workflow probed while
    /// planning, so a successful answer has **not been verified against a
    /// real engine**.
    pub async fn workflow(
        &self,
        workflow_id: &str,
        query: WorkflowMetricsQuery,
    ) -> Result<WorkflowMetrics> {
        let mut params = Query::new();
        params.push_opt("status", query.status.as_deref());
        params.push_opt("groupKey", query.group_key.as_deref());
        self.client
            .inner
            .call(Operation::WorkflowGetMetrics, &[workflow_id], params)
            .await
    }

    /// The tenant's queue counts (`tenant:get:queue-metrics`).
    ///
    /// # Errors
    ///
    /// Both supported engines (v0.80.0 and v0.107.0) refuse this
    /// deprecated operation with `400`
    /// `{"errors":[{"description":"TenantGetQueueMetrics is deprecated"}]}`,
    /// which is an [`Error::Api`](crate::Error::Api). It is here because the
    /// official Go SDK still calls it; [`task_queue`](Self::task_queue) is
    /// the one that answers. Otherwise as for any call.
    pub async fn queue(&self, query: QueueMetricsQuery) -> Result<TenantQueueMetrics> {
        let mut params = Query::new();
        for workflow in &query.workflows {
            params.push("workflows", workflow);
        }
        for pair in &query.additional_metadata {
            params.push("additionalMetadata", pair);
        }
        self.client
            .inner
            .call(Operation::TenantGetQueueMetrics, &[], params)
            .await
    }

    /// The tenant's task queue counts (`tenant:get:step-run-queue-metrics`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// let metrics = rest.metrics().task_queue().await?;
    /// for (queue, count) in &metrics.queues {
    ///     println!("{queue}: {count}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call; see [`Error`](crate::Error).
    pub async fn task_queue(&self) -> Result<TaskQueueMetrics> {
        self.client
            .inner
            .call(Operation::TenantGetStepRunQueueMetrics, &[], Query::new())
            .await
    }
}
