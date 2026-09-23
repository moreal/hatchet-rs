//! Workers and metrics against `MockRest`: what is sent, and what the
//! answers the planning spike recorded decode to.

use std::future::Future;
use std::time::Duration;

use hatchet_rest::{
    Error, Operation, QueueMetricsQuery, RestClient, WorkerKind, WorkerListQuery, WorkerStatus,
    WorkflowMetricsQuery, WorkflowRunStatus,
};
use hatchet_testkit::{MockResponse, MockRest};
use serde_json::json;

const WORKER: &str = "77777777-7777-4777-8777-777777777777";
const WORKFLOW: &str = "33333333-3333-4333-8333-333333333333";

/// Bounds every await: a hung call fails the test instead of the CI job.
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("the call finished within a minute")
}

fn client(mock: &MockRest) -> RestClient {
    RestClient::builder().token(mock.token()).build().unwrap()
}

fn worker_json(status: &str) -> serde_json::Value {
    json!({
        "metadata": {"id": WORKER, "createdAt": "2026-09-23T02:12:29.8364Z", "updatedAt": "2026-09-23T02:12:29.171789Z"},
        "name": "rest-it-worker", "type": "SELFHOSTED", "status": status,
        "lastHeartbeatAt": "2026-09-23T02:13:00.123Z",
        "lastListenerEstablished": "0001-01-01T00:00:00Z",
        "actions": ["greet:greet"],
        "registeredWorkflows": [{"id": WORKFLOW, "name": "greet"}],
        "slotConfig": {"default": {"available": 99, "limit": 100}},
        "labels": [{"metadata": {"id": "l", "createdAt": "2026-09-23T00:00:00Z", "updatedAt": "2026-09-23T00:00:00Z"}, "key": "zone", "value": "a"}],
        // What a hatchet-client worker sends: no `language` at all.
        "runtimeInfo": {"languageVersion": "", "os": "macos", "runtimeExtra": "rust", "sdkVersion": "0.1.0"},
        "webhookUrl": "http://example.invalid"
    })
}

fn worker_list_path() -> String {
    format!("/api/v1/tenants/{}/worker", MockRest::TENANT_ID)
}

#[tokio::test]
async fn a_bare_worker_list_sends_no_query_and_reads_the_v0_80_0_shape() {
    let mock = MockRest::start().await;
    // v0.80.0 answers with `rows` only: no `pagination` key.
    mock.respond(
        "GET",
        &worker_list_path(),
        MockResponse::json(200, json!({"rows": [worker_json("ACTIVE")]})),
    );

    let page = within(client(&mock).workers().list(WorkerListQuery::new()))
        .await
        .unwrap();

    assert!(page.pagination.is_none());
    assert!(!page.has_next());
    let worker = &page.rows[0];
    assert_eq!(worker.metadata.id, WORKER);
    assert_eq!(worker.name, "rest-it-worker");
    assert_eq!(worker.kind, WorkerKind::SelfHosted);
    assert_eq!(worker.status, Some(WorkerStatus::Active));
    assert!(worker.last_heartbeat_at.is_some());
    assert_eq!(worker.last_listener_established, None, "Go's zero time");
    assert_eq!(worker.actions, ["greet:greet"]);
    assert_eq!(worker.registered_workflows[0].name, "greet");
    let default = worker.slot_config["default"];
    assert_eq!((default.limit, default.available), (100, Some(99)));
    assert_eq!(worker.labels[0].key, "zone");
    assert_eq!(worker.labels[0].value.as_deref(), Some("a"));
    let runtime = worker.runtime_info.as_ref().unwrap();
    assert_eq!(runtime.language, None);
    assert_eq!(runtime.runtime_extra.as_deref(), Some("rust"));
    assert_eq!(worker.other["webhookUrl"], "http://example.invalid");

    let requests = mock.requests();
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path, worker_list_path());
    assert!(
        requests[0].query.is_empty(),
        "v0.80.0's spec has none of worker:list's query parameters: {:?}",
        requests[0].query
    );
}

#[tokio::test]
async fn worker_list_filters_are_sent_when_given_and_pagination_read_when_present() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &worker_list_path(),
        MockResponse::json(
            200,
            json!({"rows": [], "pagination": {"current_page": 1, "next_page": 2, "num_pages": 2}}),
        ),
    );

    let page = within(
        client(&mock).workers().list(
            WorkerListQuery::new()
                .statuses([WorkerStatus::Paused, WorkerStatus::Active])
                .labels([("zone", "a"), ("gpu", "yes")])
                .offset(10)
                .limit(5)
                .include_operators(true),
        ),
    )
    .await
    .unwrap();

    assert!(page.has_next());
    let request = &mock.requests()[0];
    assert_eq!(request.query_all("statuses"), ["PAUSED", "ACTIVE"]);
    assert_eq!(request.query_all("labels"), ["zone:a", "gpu:yes"]);
    assert_eq!(request.query_one("offset"), Some("10"));
    assert_eq!(request.query_one("limit"), Some("5"));
    assert_eq!(request.query_one("includeOperators"), Some("true"));
}

#[tokio::test]
async fn pause_and_unpause_patch_is_paused_and_get_reads_one_worker() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/workers/{WORKER}");
    mock.respond(
        "PATCH",
        &path,
        MockResponse::json(200, worker_json("PAUSED")),
    );
    mock.respond(
        "PATCH",
        &path,
        MockResponse::json(200, worker_json("ACTIVE")),
    );
    mock.respond(
        "GET",
        &path,
        MockResponse::json(200, worker_json("INACTIVE")),
    );
    let rest = client(&mock);

    let paused = within(rest.workers().pause(WORKER)).await.unwrap();
    assert_eq!(paused.status, Some(WorkerStatus::Paused));
    let active = within(rest.workers().unpause(WORKER)).await.unwrap();
    assert_eq!(active.status, Some(WorkerStatus::Active));
    let got = within(rest.workers().get(WORKER)).await.unwrap();
    assert_eq!(got.status, Some(WorkerStatus::Inactive));

    let requests = mock.requests();
    assert_eq!(requests.len(), 3);
    for request in &requests[..2] {
        assert_eq!(request.method, "PATCH");
        assert_eq!(request.path, path);
        assert!(request.query.is_empty());
        assert_eq!(request.header("content-type"), Some("application/json"));
    }
    assert_eq!(requests[0].json(), json!({"isPaused": true}));
    assert_eq!(requests[1].json(), json!({"isPaused": false}));
    assert_eq!(requests[2].method, "GET");
    assert!(requests[2].body.is_empty());
}

#[tokio::test]
async fn a_missing_worker_is_not_found() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &format!("/api/v1/workers/{WORKER}"),
        MockResponse::json(404, json!({"message": "not found"})),
    );

    let err = within(client(&mock).workers().get(WORKER))
        .await
        .unwrap_err();

    assert!(
        matches!(
            err,
            Error::NotFound {
                operation: Operation::WorkerGet,
                ..
            }
        ),
        "{err:?}"
    );
    let err = within(client(&mock).workers().get("")).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
}

#[tokio::test]
async fn the_three_metrics() {
    let mock = MockRest::start().await;
    let tenant = MockRest::TENANT_ID;
    mock.respond(
        "GET",
        &format!("/api/v1/workflows/{WORKFLOW}/metrics"),
        MockResponse::json(200, json!({"groupKeyRunsCount": 4, "groupKeyCount": 2})),
    );
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{tenant}/queue-metrics"),
        MockResponse::json(
            200,
            json!({
                "total": {"numQueued": 1, "numRunning": 2, "numPending": 3},
                "workflow": {"greet": {"numQueued": 1, "numRunning": 0, "numPending": 0}},
                "queues": {"default": 5}
            }),
        ),
    );
    // Verbatim from both supported engines.
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{tenant}/step-run-queue-metrics"),
        MockResponse::json(200, json!({"queues": {"greet:greet": 1}})),
    );
    let rest = client(&mock);

    let workflow = within(
        rest.metrics().workflow(
            WORKFLOW,
            WorkflowMetricsQuery::new()
                .status(WorkflowRunStatus::Running)
                .group_key("acme"),
        ),
    )
    .await
    .unwrap();
    assert_eq!(workflow.group_key_runs_count, Some(4));
    assert_eq!(workflow.group_key_count, Some(2));
    let queue = within(
        rest.metrics().queue(
            QueueMetricsQuery::new()
                .workflows([WORKFLOW])
                .additional_metadata([("tag", "t1")]),
        ),
    )
    .await
    .unwrap();
    assert_eq!(queue.total.unwrap().num_pending, 3);
    assert_eq!(queue.workflow["greet"].num_queued, 1);
    assert_eq!(queue.queues["default"], 5);
    let tasks = within(rest.metrics().task_queue()).await.unwrap();
    assert_eq!(tasks.queues["greet:greet"], 1);

    let requests = mock.requests();
    assert_eq!(requests[0].query_one("status"), Some("RUNNING"));
    assert_eq!(requests[0].query_one("groupKey"), Some("acme"));
    assert_eq!(requests[1].query_all("workflows"), [WORKFLOW]);
    assert_eq!(requests[1].query_all("additionalMetadata"), ["tag:t1"]);
    assert!(requests[2].query.is_empty());
    let bare = within(
        rest.metrics()
            .workflow(WORKFLOW, WorkflowMetricsQuery::new()),
    )
    .await
    .unwrap();
    assert_eq!(bare.group_key_count, Some(2));
    assert!(mock.requests()[3].query.is_empty());
}

#[tokio::test]
async fn the_engine_defects_surface_as_errors() {
    let mock = MockRest::start().await;
    let tenant = MockRest::TENANT_ID;
    // Both verbatim from v0.80.0 and v0.107.0.
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{tenant}/queue-metrics"),
        MockResponse::json(
            400,
            json!({"errors": [{"description": "TenantGetQueueMetrics is deprecated"}]}),
        ),
    );
    mock.respond(
        "GET",
        &format!("/api/v1/workflows/{WORKFLOW}/metrics"),
        MockResponse::json(500, json!({"message": "Internal Server Error"})),
    );
    let rest = client(&mock);

    let err = within(rest.metrics().queue(QueueMetricsQuery::new()))
        .await
        .unwrap_err();
    match &err {
        Error::Api {
            status: 400,
            errors,
            ..
        } => {
            assert_eq!(errors[0].description, "TenantGetQueueMetrics is deprecated");
        }
        other => panic!("{other:?}"),
    }
    let err = within(
        rest.metrics()
            .workflow(WORKFLOW, WorkflowMetricsQuery::new()),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Http { status: 500, .. }), "{err:?}");
}
