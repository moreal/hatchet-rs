//! A client for the [Hatchet](https://hatchet.run) REST management API.
//!
//! `hatchet-client` runs workers and triggers runs over gRPC; this crate is
//! the other half of what the official SDKs offer: listing and inspecting
//! runs, managing crons and scheduled runs, workers, workflows, filters and
//! webhooks, and reading logs, metrics, rate limits and the tenant. It is
//! built to call exactly the 37 REST operations the official Go SDK's feature
//! clients call; [`Operation::ALL`] lists them.
//!
//! Each one is sent by a method of a bundle [`RestClient`] hands out —
//! [`runs`](RestClient::runs), [`logs`](RestClient::logs),
//! [`crons`](RestClient::crons), [`schedules`](RestClient::schedules),
//! [`workflows`](RestClient::workflows), [`workers`](RestClient::workers),
//! [`metrics`](RestClient::metrics), [`rate_limits`](RestClient::rate_limits),
//! [`tenant`](RestClient::tenant), [`filters`](RestClient::filters),
//! [`webhooks`](RestClient::webhooks) and [`cel`](RestClient::cel).
//!
//! ```no_run
//! # async fn example() -> hatchet_rest::Result<()> {
//! // HATCHET_CLIENT_TOKEN, and optionally HATCHET_CLIENT_SERVER_URL /
//! // HATCHET_CLIENT_TENANT_ID (otherwise taken from the token's claims).
//! let rest = hatchet_rest::RestClient::from_env()?;
//! let tenant = rest.tenant().get().await?;
//! println!("{} ({})", tenant.name, tenant.metadata.id);
//! # Ok(())
//! # }
//! ```
//!
//! # Requests
//!
//! Every request carries `Authorization: Bearer <token>` and
//! `Accept: application/json`. Only a bodiless `GET` is retried — on a
//! transport error or a `429`/`502`/`503`/`504`, five attempts in all, with
//! full-jitter backoff from 250 ms up to 5 s (or a `Retry-After` of at most
//! 5 s) — which is the official Go SDK's REST policy. A `POST`, `PATCH` or
//! `DELETE` is sent once. Each attempt may take 30 s
//! ([`RestClientBuilder::timeout`]). What an answer outside 2xx becomes is
//! tabled on [`Error`].
//!
//! ## Configuration
//!
//! [`RestClient::from_env`] resolves five settings — token, server URL,
//! tenant id, namespace, TLS root CA file — each an explicit builder value,
//! then a `HATCHET_CLIENT_*` environment variable, then (for server URL and
//! tenant id) a claim of the token. See [`RestClientBuilder`] for the full
//! table. `HATCHET_CLIENT_TLS_STRATEGY` and mTLS, which `hatchet-client`'s
//! gRPC side reads, do not apply here — the server URL's scheme decides TLS.
//!
//! ## Errors
//!
//! See [`Error`] for the full table from HTTP status to error variant. None
//! of them ever contain the API token or a webhook secret.
//!
//! ## Retries
//!
//! Covered under Requests above; a `GET` that exhausts its five attempts, or
//! any request whose connection fails outright, becomes
//! [`Error::Transport`]. A real engine was not observed to answer `429` in
//! this crate's integration tests, so the retry-then-succeed path is
//! verified against `hatchet-testkit`'s mock server only.
//!
//! ## Tracing
//!
//! [`SchedulesApi::create`] opens a `tracing` span, `hatchet.schedule_workflow`,
//! named and attributed as the official Go SDK's schedules client opens it:
//! `instrumentor`, `hatchet.workflow_name` (as the caller named it) and
//! `hatchet.trigger_at` (RFC 3339), with the `otel.kind`/`otel.status_*`
//! fields a `tracing-opentelemetry` layer turns into a producer span and its
//! status. Like Go, it puts no trace context into the scheduled run's
//! metadata, and this crate links no OpenTelemetry crate. No other call opens
//! a span.
//!
//! ## Engine versions
//!
//! v0.80.0 and v0.107.0 were both observed to serve all 37 operations, with
//! no per-operation version gate; smaller differences (an optional vs.
//! required `since`, ignored filters, absent response fields) are noted on
//! the affected types and methods.
//!
//! ## Relationship to `hatchet-client`
//!
//! `hatchet-client`'s `rest` feature builds a cached [`RestClient`] from the
//! same configuration as its gRPC `Client` (`Client::rest()`). Cancel,
//! replay, a run's details and status, and restoring an evicted task are
//! available over gRPC too; everything else this crate sends has no gRPC
//! equivalent.

#![warn(missing_docs)]

mod cel;
mod config;
mod crons;
mod error;
mod filters;
mod logs;
mod metrics;
mod rate_limits;
mod retry;
mod routes;
mod runs;
mod schedules;
mod tenant;
mod time;
mod tls;
mod token;
mod transport;
mod types;
mod webhooks;
mod workers;
mod workflows;

use std::fmt;
use std::sync::Arc;

pub use cel::{CelApi, CelDebugOutput, CelDebugRequest, CelDebugStatus};
pub use config::RestClientBuilder;
pub use crons::{Cron, CronListQuery, CronOrderBy, CronsApi, TriggerOpts, TriggerOrigin};
pub use error::{ApiError, Error, Result};
pub use filters::{Filter, FilterListQuery, FilterSpec, FilterUpdate, FiltersApi};
pub use logs::{LogLevel, LogLine, LogListQuery, LogsApi};
pub use metrics::{
    MetricsApi, QueueMetrics, QueueMetricsQuery, TaskQueueMetrics, TenantQueueMetrics,
    WorkflowMetrics, WorkflowMetricsQuery,
};
pub use rate_limits::{
    RateLimit, RateLimitListQuery, RateLimitOrderBy, RateLimitOrderDirection, RateLimitsApi,
};
pub use routes::{Method, Operation, Route};
pub use runs::{
    DurableBranch, MetadataOperator, RunKind, RunListQuery, RunSelector, RunningFilter, RunsApi,
    TaskEvent, TaskFilter, TaskStatus, TaskSummary, WorkflowRun, WorkflowRunDetails,
};
pub use schedules::{
    ScheduleListQuery, ScheduleOrderBy, ScheduledRun, ScheduledRunStatus, SchedulesApi,
    WorkflowRunStatus,
};
pub use tenant::{Tenant, TenantApi, TenantEnvironment, TenantVersion};
pub use types::{JsonObject, Page, Pagination, ResourceMeta, SortDirection};
pub use webhooks::{
    HmacAlgorithm, HmacEncoding, Webhook, WebhookAuth, WebhookAuthType, WebhookListQuery,
    WebhookSource, WebhookSpec, WebhookUpdate, WebhooksApi,
};
pub use workers::{
    RegisteredWorkflow, SlotCapacity, Worker, WorkerKind, WorkerLabel, WorkerListQuery,
    WorkerRuntime, WorkerStatus, WorkersApi,
};
pub use workflows::{Workflow, WorkflowListQuery, WorkflowTag, WorkflowsApi};

/// A client for the Hatchet REST API. Cheap to clone; clones share one
/// connection pool. Its `Debug` output never shows the token.
///
/// ```no_run
/// # async fn example() -> hatchet_rest::Result<()> {
/// let rest = hatchet_rest::RestClient::from_env()?;
/// let tenant = rest.tenant().get().await?;
/// println!("{} ({})", tenant.name, tenant.metadata.id);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct RestClient {
    inner: Arc<transport::Inner>,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient")
            .field("base_url", &self.inner.base.as_str())
            .field("tenant_id", &self.inner.tenant_id)
            .field("namespace", &self.inner.namespace)
            .finish_non_exhaustive()
    }
}

impl RestClient {
    /// Starts configuring a client.
    pub fn builder() -> RestClientBuilder {
        RestClientBuilder::default()
    }

    /// A client configured from the `HATCHET_CLIENT_*` variables and the
    /// token's claims.
    ///
    /// # Errors
    ///
    /// Those of [`RestClientBuilder::build`].
    pub fn from_env() -> Result<Self> {
        Self::builder().build()
    }

    pub(crate) fn from_resolved(resolved: config::Resolved) -> Result<Self> {
        Ok(Self {
            inner: Arc::new(transport::Inner::new(resolved)?),
        })
    }

    /// The REST base URL requests go to, e.g. `http://localhost:8888/`.
    #[must_use]
    pub fn base_url(&self) -> &str {
        self.inner.base.as_str()
    }

    /// The tenant every call acts for.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        &self.inner.tenant_id
    }

    /// The normalised namespace (`"dev_"`), or `""`.
    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.inner.namespace
    }

    /// The name the engine knows a workflow by: lowercased, then prefixed
    /// with the namespace — the same rule `hatchet-client` registers
    /// workflows under.
    #[must_use]
    pub fn workflow_name(&self, declared: &str) -> String {
        config::workflow_name(&self.inner.namespace, declared)
    }

    /// The tenant (`tenant:get`).
    pub fn tenant(&self) -> TenantApi<'_> {
        TenantApi { client: self }
    }

    /// Rate limits (`rate-limit:list`).
    pub fn rate_limits(&self) -> RateLimitsApi<'_> {
        RateLimitsApi { client: self }
    }
}

#[cfg(test)]
mod tests {
    use super::Operation;

    /// Every bundle's source, without its tests.
    const BUNDLES: &[(&str, &str)] = &[
        ("runs", include_str!("runs.rs")),
        ("logs", include_str!("logs.rs")),
        ("crons", include_str!("crons.rs")),
        ("schedules", include_str!("schedules.rs")),
        ("workflows", include_str!("workflows.rs")),
        ("workers", include_str!("workers.rs")),
        ("metrics", include_str!("metrics.rs")),
        ("rate_limits", include_str!("rate_limits.rs")),
        ("tenant", include_str!("tenant.rs")),
        ("filters", include_str!("filters.rs")),
        ("webhooks", include_str!("webhooks.rs")),
        ("cel", include_str!("cel.rs")),
    ];

    /// The bundle and the public method(s) that send each operation.
    /// Exhaustive, so an operation added to the table without an entry
    /// fails to compile.
    fn methods_for(operation: Operation) -> (&'static str, &'static [&'static str]) {
        match operation {
            Operation::V1WorkflowRunGet => ("runs", &["get"]),
            Operation::V1WorkflowRunGetStatus => ("runs", &["status"]),
            Operation::V1WorkflowRunList => ("runs", &["list"]),
            Operation::V1TaskCancel => ("runs", &["cancel"]),
            Operation::V1TaskReplay => ("runs", &["replay"]),
            Operation::V1TaskRestore => ("runs", &["restore"]),
            Operation::V1DurableTaskBranch => ("runs", &["branch_durable_task"]),
            Operation::V1LogLineList => ("logs", &["list"]),
            Operation::CronWorkflowTriggerCreate => ("crons", &["create"]),
            Operation::CronWorkflowList => ("crons", &["list"]),
            Operation::WorkflowCronGet => ("crons", &["get"]),
            Operation::WorkflowCronDelete => ("crons", &["delete"]),
            Operation::ScheduledWorkflowRunCreate => ("schedules", &["create"]),
            Operation::WorkflowScheduledList => ("schedules", &["list"]),
            Operation::WorkflowScheduledGet => ("schedules", &["get"]),
            Operation::WorkflowScheduledDelete => ("schedules", &["delete"]),
            Operation::WorkerList => ("workers", &["list"]),
            Operation::WorkerGet => ("workers", &["get"]),
            Operation::WorkerUpdate => ("workers", &["pause", "unpause"]),
            Operation::WorkflowList => ("workflows", &["list", "find"]),
            Operation::WorkflowDelete => ("workflows", &["delete"]),
            Operation::WorkflowGetMetrics => ("metrics", &["workflow"]),
            Operation::TenantGetQueueMetrics => ("metrics", &["queue"]),
            Operation::TenantGetStepRunQueueMetrics => ("metrics", &["task_queue"]),
            Operation::RateLimitList => ("rate_limits", &["list"]),
            Operation::TenantGet => ("tenant", &["get"]),
            Operation::V1FilterList => ("filters", &["list"]),
            Operation::V1FilterGet => ("filters", &["get"]),
            Operation::V1FilterCreate => ("filters", &["create"]),
            Operation::V1FilterUpdate => ("filters", &["update"]),
            Operation::V1FilterDelete => ("filters", &["delete"]),
            Operation::V1WebhookList => ("webhooks", &["list"]),
            Operation::V1WebhookGet => ("webhooks", &["get"]),
            Operation::V1WebhookCreate => ("webhooks", &["create"]),
            Operation::V1WebhookUpdate => ("webhooks", &["update"]),
            Operation::V1WebhookDelete => ("webhooks", &["delete"]),
            Operation::V1CelDebug => ("cel", &["debug"]),
        }
    }

    /// `source` up to its test module, without comment lines.
    fn code(source: &str) -> String {
        let library = source.split("#[cfg(test)]").next().unwrap_or(source);
        library
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn every_operation_has_a_public_method() {
        let lib = code(include_str!("lib.rs"));
        let mut claimed = std::collections::HashSet::new();
        for &operation in Operation::ALL {
            let (bundle, methods) = methods_for(operation);
            let variant = format!("Operation::{operation:?}");
            // Sent from its own bundle, and from no other.
            let senders: Vec<&str> = BUNDLES
                .iter()
                .filter(|(_, source)| {
                    code(source)
                        .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == ':'))
                        .any(|word| word == variant)
                })
                .map(|(name, _)| *name)
                .collect();
            assert_eq!(
                senders,
                [bundle],
                "{variant} is referenced by these bundles"
            );
            // The bundle and its public methods exist.
            let source = code(BUNDLES.iter().find(|(name, _)| *name == bundle).unwrap().1);
            let accessor = format!("pub fn {bundle}(&self)");
            assert!(
                source.contains(&accessor) || lib.contains(&accessor),
                "RestClient::{bundle} is missing"
            );
            for method in methods {
                assert!(
                    source.contains(&format!("pub async fn {method}(")),
                    "{bundle}().{method} (for {variant}) is missing"
                );
                assert!(
                    claimed.insert((bundle, *method)),
                    "{bundle}().{method} is listed for two operations"
                );
            }
        }
    }
}
