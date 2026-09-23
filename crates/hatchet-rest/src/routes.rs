//! Every REST operation this crate is built to call, in one table.
//!
//! Each row names the method, path template, query parameter names, request
//! and response schema names and success status of one operation.
//! `cargo xtask check-rest` compiles this same file and checks every row
//! against the OpenAPI spec vendored from Hatchet v0.107.0
//! (`api-contracts/openapi/` in the repository).
//!
//! The operations are the 37 that the official Go SDK's feature clients
//! (`sdks/go/features/*.go`) call; the names of the variants are the method
//! names Go's generated client gives them.

// This file must stay self-contained — no `crate::` paths, nothing the
// xtask does not use — because `xtask/src/check_rest.rs` includes it with
// `#[path]`.

/// An HTTP method used by one of the [`Operation`]s.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Method {
    /// `GET`
    Get,
    /// `POST`
    Post,
    /// `PATCH`
    Patch,
    /// `DELETE`
    Delete,
}

impl Method {
    /// The method as it goes on the wire: `"GET"`, `"POST"`, …
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
        }
    }

    /// The key the spec files this method's operation under: `"get"`, …
    #[must_use]
    pub fn spec_key(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Post => "post",
            Self::Patch => "patch",
            Self::Delete => "delete",
        }
    }
}

/// What an [`Operation`] sends and expects, as the spec names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Route {
    /// The HTTP method.
    pub method: Method,
    /// The path template, with `{placeholders}` spelled as in the spec.
    pub path: &'static str,
    /// The spec's `operationId`, e.g. `"v1-workflow-run:list"`.
    pub operation_id: &'static str,
    /// Every query parameter this crate may send. Only the ones given a
    /// value by the caller are sent.
    pub query: &'static [&'static str],
    /// The schema name of the JSON request body, if there is one.
    pub body: Option<&'static str>,
    /// The status code the spec gives for success, which is also the one
    /// v0.80.0 and v0.107.0 engines were observed to answer with. This is
    /// what `check-rest` checks the spec against.
    pub success: u16,
    /// The schema name of the success response's JSON body, if it has one.
    pub response: Option<&'static str>,
}

macro_rules! operations {
    ($(
        $variant:ident => $method:ident $path:literal, $op_id:literal,
            query [$($query:literal),* $(,)?], body $body:expr, $status:literal $response:expr;
    )*) => {
        /// One of the REST operations this crate calls. See
        /// [`Operation::ALL`] for the table and [`Operation::route`] for a
        /// row of it.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[non_exhaustive]
        pub enum Operation {
            $(
                #[doc = concat!("`", $op_id, "`: `", stringify!($method), " ", $path, "`")]
                $variant,
            )*
        }

        impl Operation {
            /// Every operation, in the order of the table.
            pub const ALL: &'static [Operation] = &[$(Operation::$variant,)*];

            /// The method, path, query names and schemas of this operation.
            #[must_use]
            pub const fn route(self) -> Route {
                match self {
                    $(
                        Operation::$variant => Route {
                            method: Method::$method,
                            path: $path,
                            operation_id: $op_id,
                            query: &[$($query),*],
                            body: $body,
                            success: $status,
                            response: $response,
                        },
                    )*
                }
            }
        }
    };
}

operations! {
    // runs
    V1WorkflowRunGet => Get "/api/v1/stable/workflow-runs/{v1-workflow-run}", "v1-workflow-run:get",
        query [], body None, 200 Some("V1WorkflowRunDetails");
    V1WorkflowRunGetStatus => Get "/api/v1/stable/workflow-runs/{v1-workflow-run}/status", "v1-workflow-run:get-status",
        query [], body None, 200 Some("V1TaskStatus");
    V1WorkflowRunList => Get "/api/v1/stable/tenants/{tenant}/workflow-runs", "v1-workflow-run:list",
        query ["offset", "limit", "statuses", "since", "until", "additional_metadata",
               "additional_metadata_operator", "workflow_ids", "worker_id", "only_tasks",
               "parent_task_external_id", "triggering_event_external_id", "include_payloads",
               "running_filter", "idempotency_keys"],
        body None, 200 Some("V1TaskSummaryList");
    V1TaskCancel => Post "/api/v1/stable/tenants/{tenant}/tasks/cancel", "v1-task:cancel",
        query [], body Some("V1CancelTaskRequest"), 200 Some("V1CancelledTasks");
    V1TaskReplay => Post "/api/v1/stable/tenants/{tenant}/tasks/replay", "v1-task:replay",
        query [], body Some("V1ReplayTaskRequest"), 200 Some("V1ReplayedTasks");
    V1TaskRestore => Post "/api/v1/stable/tasks/{task}/restore", "v1-task:restore",
        query [], body None, 200 Some("V1RestoreTaskResponse");
    V1DurableTaskBranch => Post "/api/v1/stable/tenants/{tenant}/durable-tasks/branch", "v1-durable-task:branch",
        query [], body Some("V1BranchDurableTaskRequest"), 200 Some("V1BranchDurableTaskResponse");
    // logs
    V1LogLineList => Get "/api/v1/stable/tasks/{task}/logs", "v1-log-line:list",
        query ["limit", "since", "until", "search", "levels", "order_by_direction", "attempt"],
        body None, 200 Some("V1LogLineList");
    // crons
    CronWorkflowTriggerCreate => Post "/api/v1/tenants/{tenant}/workflows/{workflow}/crons", "cron-workflow-trigger:create",
        query [], body Some("CreateCronWorkflowTriggerRequest"), 200 Some("CronWorkflows");
    CronWorkflowList => Get "/api/v1/tenants/{tenant}/workflows/crons", "cron-workflow:list",
        query ["offset", "limit", "workflowId", "workflowName", "cronName", "additionalMetadata",
               "orderByField", "orderByDirection"],
        body None, 200 Some("CronWorkflowsList");
    WorkflowCronGet => Get "/api/v1/tenants/{tenant}/workflows/crons/{cron-workflow}", "workflow-cron:get",
        query [], body None, 200 Some("CronWorkflows");
    // The deletes of crons, scheduled runs and workflows answer 204 with no
    // body; the filter and webhook deletes answer 200 with the resource.
    WorkflowCronDelete => Delete "/api/v1/tenants/{tenant}/workflows/crons/{cron-workflow}", "workflow-cron:delete",
        query [], body None, 204 None;
    // schedules
    ScheduledWorkflowRunCreate => Post "/api/v1/tenants/{tenant}/workflows/{workflow}/scheduled", "scheduled-workflow-run:create",
        query [], body Some("ScheduleWorkflowRunRequest"), 200 Some("ScheduledWorkflows");
    WorkflowScheduledList => Get "/api/v1/tenants/{tenant}/workflows/scheduled", "workflow-scheduled:list",
        query ["offset", "limit", "orderByField", "orderByDirection", "workflowId",
               "parentWorkflowRunId", "parentStepRunId", "additionalMetadata", "statuses"],
        body None, 200 Some("ScheduledWorkflowsList");
    WorkflowScheduledGet => Get "/api/v1/tenants/{tenant}/workflows/scheduled/{scheduled-workflow-run}", "workflow-scheduled:get",
        query [], body None, 200 Some("ScheduledWorkflows");
    WorkflowScheduledDelete => Delete "/api/v1/tenants/{tenant}/workflows/scheduled/{scheduled-workflow-run}", "workflow-scheduled:delete",
        query [], body None, 204 None;
    // workers
    WorkerList => Get "/api/v1/tenants/{tenant}/worker", "worker:list",
        query ["offset", "limit", "statuses", "labels", "includeOperators"],
        body None, 200 Some("WorkerList");
    WorkerGet => Get "/api/v1/workers/{worker}", "worker:get",
        query [], body None, 200 Some("Worker");
    WorkerUpdate => Patch "/api/v1/workers/{worker}", "worker:update",
        query [], body Some("UpdateWorkerRequest"), 200 Some("Worker");
    // workflows
    WorkflowList => Get "/api/v1/tenants/{tenant}/workflows", "workflow:list",
        query ["offset", "limit", "name"], body None, 200 Some("WorkflowList");
    WorkflowDelete => Delete "/api/v1/workflows/{workflow}", "workflow:delete",
        query [], body None, 204 None;
    // metrics
    WorkflowGetMetrics => Get "/api/v1/workflows/{workflow}/metrics", "workflow:get:metrics",
        query ["status", "groupKey"], body None, 200 Some("WorkflowMetrics");
    TenantGetQueueMetrics => Get "/api/v1/tenants/{tenant}/queue-metrics", "tenant:get:queue-metrics",
        query ["workflows", "additionalMetadata"], body None, 200 Some("TenantQueueMetrics");
    TenantGetStepRunQueueMetrics => Get "/api/v1/tenants/{tenant}/step-run-queue-metrics", "tenant:get:step-run-queue-metrics",
        query [], body None, 200 Some("TenantStepRunQueueMetrics");
    // rate limits
    RateLimitList => Get "/api/v1/tenants/{tenant}/rate-limits", "rate-limit:list",
        query ["offset", "limit", "search", "orderByField", "orderByDirection"],
        body None, 200 Some("RateLimitList");
    // tenant
    TenantGet => Get "/api/v1/tenants/{tenant}", "tenant:get",
        query [], body None, 200 Some("Tenant");
    // filters
    V1FilterList => Get "/api/v1/stable/tenants/{tenant}/filters", "v1-filter:list",
        query ["offset", "limit", "workflowIds", "scopes"], body None, 200 Some("V1FilterList");
    V1FilterGet => Get "/api/v1/stable/tenants/{tenant}/filters/{v1-filter}", "v1-filter:get",
        query [], body None, 200 Some("V1Filter");
    V1FilterCreate => Post "/api/v1/stable/tenants/{tenant}/filters", "v1-filter:create",
        query [], body Some("V1CreateFilterRequest"), 200 Some("V1Filter");
    V1FilterUpdate => Patch "/api/v1/stable/tenants/{tenant}/filters/{v1-filter}", "v1-filter:update",
        query [], body Some("V1UpdateFilterRequest"), 200 Some("V1Filter");
    V1FilterDelete => Delete "/api/v1/stable/tenants/{tenant}/filters/{v1-filter}", "v1-filter:delete",
        query [], body None, 200 Some("V1Filter");
    // webhooks
    V1WebhookList => Get "/api/v1/stable/tenants/{tenant}/webhooks", "v1-webhook:list",
        query ["offset", "limit", "sourceNames", "webhookNames"], body None, 200 Some("V1WebhookList");
    V1WebhookGet => Get "/api/v1/stable/tenants/{tenant}/webhooks/{v1-webhook}", "v1-webhook:get",
        query [], body None, 200 Some("V1Webhook");
    V1WebhookCreate => Post "/api/v1/stable/tenants/{tenant}/webhooks", "v1-webhook:create",
        query [], body Some("V1CreateWebhookRequest"), 200 Some("V1Webhook");
    V1WebhookUpdate => Patch "/api/v1/stable/tenants/{tenant}/webhooks/{v1-webhook}", "v1-webhook:update",
        query [], body Some("V1UpdateWebhookRequest"), 200 Some("V1Webhook");
    V1WebhookDelete => Delete "/api/v1/stable/tenants/{tenant}/webhooks/{v1-webhook}", "v1-webhook:delete",
        query [], body None, 200 Some("V1Webhook");
    // CEL
    V1CelDebug => Post "/api/v1/stable/tenants/{tenant}/cel/debug", "v1-cel:debug",
        query [], body Some("V1CELDebugRequest"), 200 Some("V1CELDebugResponse");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn the_table_has_the_thirty_seven_operations_go_calls() {
        assert_eq!(Operation::ALL.len(), 37);
    }

    #[test]
    fn operation_ids_and_method_path_pairs_are_unique() {
        let ids: HashSet<_> = Operation::ALL
            .iter()
            .map(|op| op.route().operation_id)
            .collect();
        assert_eq!(ids.len(), Operation::ALL.len());
        let pairs: HashSet<_> = Operation::ALL
            .iter()
            .map(|op| (op.route().method, op.route().path))
            .collect();
        assert_eq!(pairs.len(), Operation::ALL.len());
    }

    #[test]
    fn every_path_is_absolute_under_the_api_prefix_with_balanced_placeholders() {
        for op in Operation::ALL {
            let path = op.route().path;
            assert!(path.starts_with("/api/v1/"), "{op:?}: {path}");
            for segment in path.split('/') {
                let opens = segment.matches('{').count();
                let closes = segment.matches('}').count();
                assert!(
                    opens == closes
                        && opens <= 1
                        && (opens == 0 || (segment.starts_with('{') && segment.ends_with('}'))),
                    "{op:?}: a placeholder must be a whole segment: {path}"
                );
            }
        }
    }

    #[test]
    fn only_post_and_patch_carry_a_body() {
        for op in Operation::ALL {
            let route = op.route();
            let may_have_body = matches!(route.method, Method::Post | Method::Patch);
            assert!(route.body.is_none() || may_have_body, "{op:?}");
        }
    }
}
