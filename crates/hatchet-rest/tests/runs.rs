//! Runs and logs against the mock: what each call sends and how it reads
//! the answer. The answers are the bodies v0.107.0 and v0.80.0 engines sent
//! in the P9 spike, verbatim.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hatchet_rest::{
    Error, LogLevel, LogListQuery, MetadataOperator, RestClient, RunKind, RunListQuery,
    RunSelector, RunningFilter, SortDirection, TaskFilter, TaskStatus,
};
use hatchet_testkit::{MockResponse, MockRest, pin_paused_clock};
use serde_json::{Value, json};

const RUN: &str = "b1e01692-30e4-40da-9f28-a2e303a202df";
const TASK: &str = "fa492200-f862-4399-a92a-619c37b24de5";

/// `v1-workflow-run:get` on v0.107.0 (spike 01-run-get), verbatim.
const RUN_GET_107: &str = r#"{"run":{"additionalMetadata":{"traceparent":"00-60b9e07616bf8065d5eeb60dfe7c3ca0-364ce47beff3f964-01"},"createdAt":"2026-09-23T02:12:29.86356Z","displayName":"greet-1790129549839","duration":26,"errorMessage":"","finishedAt":"2026-09-23T02:12:32.807406Z","input":{"input":{"name":"Hatchet"},"overrides":null,"parents":{},"triggered_by":"manual","triggers":{"filter_payload":null},"user_data":null},"metadata":{"createdAt":"2026-09-23T02:12:29.8364Z","id":"b1e01692-30e4-40da-9f28-a2e303a202df","updatedAt":"2026-09-23T02:12:29.8364Z"},"output":{"message":"Hello, Hatchet!"},"startedAt":"2026-09-23T02:12:32.780985Z","status":"COMPLETED","tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","workflowId":"1d7e72d2-2bf7-47ab-bb99-46023c94549a","workflowVersionId":"15171b49-a161-4cbc-a96f-29b3d8ce8cab"},"shape":[{"childrenStepIds":[],"stepId":"5686463e-3452-4125-b2f3-622b469ae1da","taskExternalId":"b1e01692-30e4-40da-9f28-a2e303a202df","taskName":"greet"}],"taskEvents":[],"tasks":[{"actionId":"greet:greet","additionalMetadata":{"traceparent":"00-60b9e07616bf8065d5eeb60dfe7c3ca0-364ce47beff3f964-01"},"attempt":1,"createdAt":"0001-01-01T00:00:00Z","displayName":"greet-1790129549839","duration":4,"errorMessage":"","finishedAt":"2026-09-23T02:12:32.786609Z","input":{"input":{"name":"Hatchet"},"overrides":null,"parents":{},"triggered_by":"manual","triggers":{"filter_payload":null},"user_data":null},"isDurable":false,"isEvicted":false,"metadata":{"createdAt":"2026-09-23T02:12:29.8364Z","id":"b1e01692-30e4-40da-9f28-a2e303a202df","updatedAt":"2026-09-23T02:12:29.8364Z"},"numSpawnedChildren":0,"output":{"message":"Hello, Hatchet!"},"retryCount":0,"startedAt":"2026-09-23T02:12:32.781736Z","status":"COMPLETED","stepId":"5686463e-3452-4125-b2f3-622b469ae1da","taskExternalId":"b1e01692-30e4-40da-9f28-a2e303a202df","taskId":1,"taskInsertedAt":"2026-09-23T02:12:29.8364Z","tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","type":"TASK","workflowId":"1d7e72d2-2bf7-47ab-bb99-46023c94549a","workflowRunExternalId":"b1e01692-30e4-40da-9f28-a2e303a202df","workflowVersionId":"15171b49-a161-4cbc-a96f-29b3d8ce8cab"}],"workflowConfig":{"CronInput":null,"CronTriggers":null,"DefaultPriority":null,"EventTriggers":null,"Name":"greet","Sticky":null,"Tasks":[{"Action":"greet:greet","DesiredWorkerLabels":null,"Parents":[],"RateLimits":[],"ReadableId":"greet","Retries":0,"RetryBackoffFactor":null,"RetryBackoffMaxSeconds":null,"ScheduleTimeout":null,"Timeout":null,"TriggerConditions":[]}],"description":""}}"#;

/// `v1-workflow-run:list?limit=2&offset=0` on v0.80.0 (spike 03-run-list):
/// DAG rows, no `isDurable`, verbatim.
const RUN_LIST_080: &str = r#"{"pagination":{"current_page":1,"next_page":2,"num_pages":2},"rows":[{"actionId":"","additionalMetadata":{"hatchet__event_id":"0bcca51e-71d0-4927-abe1-cb39468b2ef0","hatchet__event_key":"order.created"},"attempt":1,"createdAt":"2026-09-23T02:12:47.918297Z","displayName":"acknowledge-order-1790129567920","duration":7,"errorMessage":"","finishedAt":"2026-09-23T02:12:47.957568Z","input":{},"metadata":{"createdAt":"2026-09-23T02:12:47.918297Z","id":"d935152e-7e3d-4816-8af5-f85bc20b853e","updatedAt":"2026-09-23T02:12:47.918297Z"},"numSpawnedChildren":0,"output":{},"retryCount":0,"startedAt":"2026-09-23T02:12:47.950143Z","status":"QUEUED","stepId":"78a4a14a-5abe-45f8-be0b-bb785289e9ec","taskExternalId":"d935152e-7e3d-4816-8af5-f85bc20b853e","taskId":4,"taskInsertedAt":"2026-09-23T02:12:47.918297Z","tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","type":"DAG","workflowId":"9ed07bc5-9a5a-4906-bf65-ffeec1154e18","workflowName":"acknowledge-order","workflowRunExternalId":"d935152e-7e3d-4816-8af5-f85bc20b853e","workflowVersionId":"67930867-3d81-4cb2-80a6-064424bccbee"},{"actionId":"","additionalMetadata":{},"attempt":1,"createdAt":"2026-09-23T02:12:40.91266Z","displayName":"limited-task-1790129560915","duration":2,"errorMessage":"","finishedAt":"2026-09-23T02:12:47.866592Z","input":{},"metadata":{"createdAt":"2026-09-23T02:12:40.91266Z","id":"3dd36e94-2d52-42f2-8a50-193a48430387","updatedAt":"2026-09-23T02:12:40.91266Z"},"numSpawnedChildren":0,"output":{},"retryCount":0,"startedAt":"2026-09-23T02:12:47.864281Z","status":"QUEUED","stepId":"5916ccf2-31da-4034-a3f4-c67c07592492","taskExternalId":"3dd36e94-2d52-42f2-8a50-193a48430387","taskId":3,"taskInsertedAt":"2026-09-23T02:12:40.91266Z","tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","type":"DAG","workflowId":"8ce673e5-fdf9-46d7-911a-29da742f22ab","workflowName":"limited-task","workflowRunExternalId":"3dd36e94-2d52-42f2-8a50-193a48430387","workflowVersionId":"44ba41c4-e687-425c-9aae-de8674549698"}]}"#;

/// `v1-log-line:list` on v0.107.0 (spike 08-log-list), verbatim.
const LOG_LIST_107: &str = r#"{"pagination":{"current_page":0,"next_page":0,"num_pages":0},"rows":[{"attempt":1,"createdAt":"2026-09-23T02:12:37.533323Z","level":"INFO","message":"acknowledging order ord-1001","metadata":{},"retryCount":0,"taskDisplayName":"acknowledge-order-1790129557496","taskExternalId":"fa492200-f862-4399-a92a-619c37b24de5"}]}"#;

/// `v1-log-line:list` on v0.80.0 (spike 08-log-list): no task fields.
const LOG_LIST_080: &str = r#"{"pagination":{"current_page":0,"next_page":0,"num_pages":0},"rows":[{"attempt":1,"createdAt":"2026-09-23T02:12:47.952448Z","level":"INFO","message":"acknowledging order ord-1001","metadata":{},"retryCount":0}]}"#;

/// The resource-missing body both engines send for runs and restore.
const NOT_FOUND: &str = r#"{"message":"not found"}"#;

/// Bounds every await: a hung call fails the test instead of the CI job.
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("the call finished within a minute")
}

fn client(mock: &MockRest) -> RestClient {
    RestClient::builder().token(mock.token()).build().unwrap()
}

fn raw(body: &str) -> Value {
    serde_json::from_str(body).unwrap()
}

fn tenant() -> &'static str {
    MockRest::TENANT_ID
}

/// 2026-09-23T00:00:00Z plus `seconds` and `micros`.
fn sept_23(seconds: u64, micros: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_790_121_600 + seconds) + Duration::from_micros(micros)
}

/// 2026-09-26T00:00:00Z
fn midnight() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_790_380_800)
}

#[tokio::test]
async fn get_reads_the_details_the_engine_sends() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &format!("/api/v1/stable/workflow-runs/{RUN}"),
        MockResponse::json(200, raw(RUN_GET_107)),
    );

    let details = within(client(&mock).runs().get(RUN)).await.unwrap();

    let request = &mock.requests()[0];
    assert_eq!(request.method, "GET");
    assert!(request.query.is_empty(), "{:?}", request.query);
    let run = &details.run;
    assert_eq!(run.metadata.id, RUN);
    assert_eq!(run.status, TaskStatus::Completed);
    assert_eq!(run.output["message"], "Hello, Hatchet!");
    assert_eq!(run.input["input"]["name"], "Hatchet");
    assert_eq!(run.duration, Some(26));
    assert_eq!(
        run.started_at,
        Some(sept_23(2 * 3600 + 12 * 60 + 32, 780_985))
    );
    assert!(details.task_events.is_empty());
    assert_eq!(details.shape[0]["taskName"], "greet");
    assert_eq!(details.other["workflowConfig"]["Name"], "greet");
    let task = &details.tasks[0];
    assert_eq!(task.task_external_id, RUN);
    assert_eq!(task.kind, RunKind::Task);
    assert_eq!(task.action_id.as_deref(), Some("greet:greet"));
    assert_eq!(task.created_at, None, "Go's zero time is no time");
    assert_eq!(
        task.finished_at,
        Some(sept_23(2 * 3600 + 12 * 60 + 32, 786_609))
    );
    assert_eq!(task.is_durable, Some(false));
    assert_eq!(task.is_evicted, Some(false));
    assert_eq!(
        task.additional_metadata.as_ref().unwrap()["traceparent"],
        "00-60b9e07616bf8065d5eeb60dfe7c3ca0-364ce47beff3f964-01"
    );
}

#[tokio::test]
async fn task_events_are_read_with_their_type_as_text() {
    let mock = MockRest::start().await;
    let mut body = raw(RUN_GET_107);
    body["taskEvents"] = json!([{
        "id": 1, "taskId": RUN, "timestamp": "2026-09-26T00:00:00Z",
        "eventType": "WAITING_FOR_BATCH", "message": "", "workerId": "w1", "attempt": 1
    }]);
    mock.respond(
        "GET",
        &format!("/api/v1/stable/workflow-runs/{RUN}"),
        MockResponse::json(200, body),
    );
    let details = within(client(&mock).runs().get(RUN)).await.unwrap();
    let event = &details.task_events[0];
    assert_eq!(event.event_type, "WAITING_FOR_BATCH");
    assert_eq!(event.timestamp, midnight());
    assert_eq!(event.worker_id.as_deref(), Some("w1"));
}

#[tokio::test]
async fn status_reads_a_bare_json_string_and_keeps_unknown_values() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/workflow-runs/{RUN}/status");
    // Verbatim (spike 02-run-status): the body is a JSON string.
    mock.respond("GET", &path, MockResponse::text(200, "\"COMPLETED\"\n"));
    mock.respond(
        "GET",
        &path,
        MockResponse::json(200, json!("PAUSED_FOREVER")),
    );
    let rest = client(&mock);
    let status = within(rest.runs().status(RUN)).await.unwrap();
    assert_eq!(status, TaskStatus::Completed);
    assert!(status.is_done());
    assert_eq!(
        within(rest.runs().status(RUN)).await.unwrap(),
        TaskStatus::Other("PAUSED_FOREVER".into())
    );
}

#[tokio::test]
async fn a_missing_run_is_not_found() {
    let mock = MockRest::start().await;
    for path in [
        format!("/api/v1/stable/workflow-runs/{RUN}"),
        format!("/api/v1/stable/workflow-runs/{RUN}/status"),
    ] {
        mock.respond("GET", &path, MockResponse::json(404, raw(NOT_FOUND)));
    }
    let rest = client(&mock);
    let err = within(rest.runs().get(RUN)).await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
    let err = within(rest.runs().status(RUN)).await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
}

#[tokio::test]
async fn an_empty_run_id_is_refused_before_sending() {
    let mock = MockRest::start().await;
    let rest = client(&mock);
    let err = within(rest.runs().get("")).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(rest.logs().list("", LogListQuery::new()))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn list_sends_since_only_tasks_and_just_the_filters_given() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tenants/{}/workflow-runs", tenant());
    mock.respond("GET", &path, MockResponse::json(200, raw(RUN_LIST_080)));

    let page = within(
        client(&mock).runs().list(
            RunListQuery::new()
                .since(midnight())
                .statuses([TaskStatus::Completed, TaskStatus::Failed])
                .additional_metadata([("tag", "t1"), ("team", "a")])
                .limit(10),
        ),
    )
    .await
    .unwrap();

    assert_eq!(page.rows.len(), 2);
    assert!(page.has_next());
    let row = &page.rows[0];
    assert_eq!(row.kind, RunKind::Dag);
    assert_eq!(row.status, TaskStatus::Queued);
    assert_eq!(row.workflow_name.as_deref(), Some("acknowledge-order"));
    assert_eq!(row.is_durable, None, "not sent by v0.80.0");
    assert_eq!(
        row.created_at,
        Some(sept_23(2 * 3600 + 12 * 60 + 47, 918_297))
    );

    let request = &mock.requests()[0];
    assert_eq!(request.method, "GET");
    assert_eq!(request.query_all("since"), ["2026-09-26T00:00:00Z"]);
    assert_eq!(
        request.query_all("only_tasks"),
        ["false"],
        "required by the spec, so always sent"
    );
    assert_eq!(request.query_all("statuses"), ["COMPLETED", "FAILED"]);
    assert_eq!(
        request.query_all("additional_metadata"),
        ["tag:t1", "team:a"]
    );
    assert_eq!(request.query_one("limit"), Some("10"));
    for unset in [
        "until",
        "offset",
        "workflow_ids",
        "worker_id",
        "parent_task_external_id",
        "triggering_event_external_id",
        "include_payloads",
        "idempotency_keys",
        "additional_metadata_operator",
        "running_filter",
    ] {
        assert_eq!(request.query_one(unset), None, "{unset} was sent unset");
    }
}

#[tokio::test]
async fn list_sends_every_setting_and_defaults_since_to_1970() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tenants/{}/workflow-runs", tenant());
    mock.respond("GET", &path, MockResponse::json(200, json!({"rows": []})));
    let rest = client(&mock);

    within(rest.runs().list(RunListQuery::new())).await.unwrap();
    within(
        rest.runs().list(
            RunListQuery::new()
                .until(midnight())
                .workflow_ids(["w1", "w2"])
                .worker_id("wk")
                .only_tasks(true)
                .parent_task_external_id("p")
                .triggering_event_external_id("e")
                .metadata_operator(MetadataOperator::And)
                .include_payloads(false)
                .running_filter(RunningFilter::OnWorker)
                .idempotency_keys(["k"])
                .offset(20),
        ),
    )
    .await
    .unwrap();

    let requests = mock.requests();
    assert_eq!(requests[0].query_all("since"), ["1970-01-01T00:00:00Z"]);
    assert_eq!(requests[0].query_all("only_tasks"), ["false"]);
    assert_eq!(requests[0].query.len(), 2, "{:?}", requests[0].query);
    let all = &requests[1];
    assert_eq!(all.query_all("since"), ["1970-01-01T00:00:00Z"]);
    assert_eq!(all.query_one("until"), Some("2026-09-26T00:00:00Z"));
    assert_eq!(all.query_all("workflow_ids"), ["w1", "w2"]);
    assert_eq!(all.query_one("worker_id"), Some("wk"));
    assert_eq!(all.query_one("only_tasks"), Some("true"));
    assert_eq!(all.query_one("parent_task_external_id"), Some("p"));
    assert_eq!(all.query_one("triggering_event_external_id"), Some("e"));
    assert_eq!(all.query_one("additional_metadata_operator"), Some("AND"));
    assert_eq!(all.query_one("include_payloads"), Some("false"));
    assert_eq!(all.query_one("running_filter"), Some("ON_WORKER"));
    assert_eq!(all.query_all("idempotency_keys"), ["k"]);
    assert_eq!(all.query_one("offset"), Some("20"));
}

#[tokio::test]
async fn cancel_by_ids_sends_external_ids_only() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tenants/{}/tasks/cancel", tenant());
    // Verbatim (spike 04-task-cancel).
    mock.respond(
        "POST",
        &path,
        MockResponse::json(
            200,
            raw(r#"{"ids":["b1e01692-30e4-40da-9f28-a2e303a202df"]}"#),
        ),
    );

    let cancelled = within(client(&mock).runs().cancel(RunSelector::ids([RUN])))
        .await
        .unwrap();

    assert_eq!(cancelled, [RUN]);
    let request = &mock.requests()[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.header("content-type"), Some("application/json"));
    assert_eq!(request.json(), json!({"externalIds": [RUN]}));
}

#[tokio::test]
async fn replay_by_filter_sends_the_filter_only() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tenants/{}/tasks/replay", tenant());
    mock.respond("POST", &path, MockResponse::json(200, json!({})));

    let replayed = within(
        client(&mock).runs().replay(RunSelector::filter(
            TaskFilter::new()
                .since(midnight())
                .until(midnight() + Duration::from_secs(60))
                .statuses([TaskStatus::Failed])
                .workflow_ids(["w1"])
                .additional_metadata([("tag", "t1")]),
        )),
    )
    .await
    .unwrap();

    assert!(replayed.is_empty(), "an answer without `ids` is no ids");
    assert_eq!(
        mock.requests()[0].json(),
        json!({"filter": {
            "since": "2026-09-26T00:00:00Z", "until": "2026-09-26T00:01:00Z",
            "statuses": ["FAILED"], "workflowIds": ["w1"], "additionalMetadata": ["tag:t1"]
        }})
    );
}

#[tokio::test]
async fn a_filter_without_since_is_sent_with_1970() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tenants/{}/tasks/cancel", tenant());
    mock.respond("POST", &path, MockResponse::json(200, json!({"ids": []})));
    within(
        client(&mock)
            .runs()
            .cancel(RunSelector::filter(TaskFilter::new().workflow_ids(["w1"]))),
    )
    .await
    .unwrap();
    assert_eq!(
        mock.requests()[0].json(),
        json!({"filter": {"since": "1970-01-01T00:00:00Z", "workflowIds": ["w1"]}})
    );
}

#[tokio::test]
async fn a_selector_that_selects_nothing_or_everything_is_refused_before_sending() {
    let mock = MockRest::start().await;
    let rest = client(&mock);
    let empty = within(rest.runs().cancel(RunSelector::ids(Vec::<String>::new())))
        .await
        .unwrap_err();
    assert!(matches!(empty, Error::InvalidArgument(_)), "{empty:?}");
    let blank = within(rest.runs().replay(RunSelector::ids([""])))
        .await
        .unwrap_err();
    assert!(matches!(blank, Error::InvalidArgument(_)), "{blank:?}");
    for filter in [
        TaskFilter::new(),
        TaskFilter::new()
            .since(midnight())
            .until(midnight() + Duration::from_secs(1)),
    ] {
        let everything = within(rest.runs().cancel(RunSelector::filter(filter.clone())))
            .await
            .unwrap_err();
        assert!(
            matches!(&everything, Error::InvalidArgument(message) if message.contains("narrow")),
            "{everything:?}"
        );
        let everything = within(rest.runs().replay(RunSelector::filter(filter)))
            .await
            .unwrap_err();
        assert!(matches!(everything, Error::InvalidArgument(_)));
    }
    assert!(mock.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_post_is_sent_once_even_on_503_while_a_get_is_retried() {
    let _pin = pin_paused_clock();
    let mock = MockRest::start().await;
    mock.respond(
        "POST",
        &format!("/api/v1/stable/tenants/{}/tasks/cancel", tenant()),
        MockResponse::empty(503),
    );
    let status = format!("/api/v1/stable/workflow-runs/{RUN}/status");
    mock.respond("GET", &status, MockResponse::empty(503));
    mock.respond("GET", &status, MockResponse::json(200, json!("QUEUED")));
    let rest = client(&mock);

    let err = within(rest.runs().cancel(RunSelector::ids([TASK])))
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert_eq!(mock.requests().len(), 1, "the POST went out exactly once");

    // The control, in the same test: the same status on a GET is retried.
    assert_eq!(
        within(rest.runs().status(RUN)).await.unwrap(),
        TaskStatus::Queued
    );
    assert_eq!(
        mock.requests().iter().filter(|r| r.method == "GET").count(),
        2
    );
}

#[tokio::test]
async fn restore_posts_without_a_body_and_reads_requeued() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tasks/{TASK}/restore");
    // Verbatim (spike 06-task-restore).
    mock.respond(
        "POST",
        &path,
        MockResponse::json(200, raw(r#"{"requeued":true}"#)),
    );
    mock.respond("POST", &path, MockResponse::json(404, raw(NOT_FOUND)));
    let rest = client(&mock);
    assert!(within(rest.runs().restore(TASK)).await.unwrap());
    let request = &mock.requests()[0];
    assert_eq!(request.method, "POST");
    assert!(request.body.is_empty());

    let err = within(rest.runs().restore(TASK)).await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
}

#[tokio::test]
async fn branch_sends_the_task_node_and_branch() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tenants/{}/durable-tasks/branch", tenant());
    mock.respond(
        "POST",
        &path,
        MockResponse::json(
            200,
            json!({"taskExternalId": TASK, "nodeId": 3, "branchId": 2}),
        ),
    );
    // What both engines answer for a task that is not durable (spike 07).
    mock.respond(
        "POST",
        &path,
        MockResponse::json(500, json!({"message": "Internal Server Error"})),
    );
    let rest = client(&mock);
    let branch = within(rest.runs().branch_durable_task(TASK, 3, 1))
        .await
        .unwrap();
    assert_eq!(branch.task_external_id, TASK);
    assert_eq!((branch.node_id, branch.branch_id), (3, 2));
    assert_eq!(
        mock.requests()[0].json(),
        json!({"taskExternalId": TASK, "nodeId": 3, "branchId": 1})
    );

    let err = within(rest.runs().branch_durable_task(TASK, 3, 1))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Http { status: 500, .. }), "{err:?}");
    assert_eq!(mock.requests().len(), 2, "a POST is not retried");

    let err = within(rest.runs().branch_durable_task("", 3, 1))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test]
async fn logs_are_listed_per_task_run_with_levels_repeated() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/stable/tasks/{TASK}/logs");
    mock.respond("GET", &path, MockResponse::json(200, raw(LOG_LIST_107)));
    mock.respond("GET", &path, MockResponse::json(200, raw(LOG_LIST_080)));
    let rest = client(&mock);

    let page = within(
        rest.logs().list(
            TASK,
            LogListQuery::new()
                .levels([LogLevel::Info, LogLevel::Error])
                .direction(SortDirection::Asc)
                .since(midnight())
                .until(midnight() + Duration::from_secs(1))
                .search("order")
                .attempt(1)
                .limit(50),
        ),
    )
    .await
    .unwrap();

    assert!(!page.has_next(), "the log list reports all-zero pagination");
    let line = &page.rows[0];
    assert_eq!(line.message, "acknowledging order ord-1001");
    assert_eq!(line.level, Some(LogLevel::Info));
    assert_eq!(line.attempt, Some(1));
    assert_eq!(line.task_external_id.as_deref(), Some(TASK));
    assert_eq!(line.created_at, sept_23(2 * 3600 + 12 * 60 + 37, 533_323));
    let request = &mock.requests()[0];
    assert_eq!(request.query_all("levels"), ["INFO", "ERROR"]);
    assert_eq!(request.query_one("order_by_direction"), Some("ASC"));
    assert_eq!(request.query_all("since"), ["2026-09-26T00:00:00Z"]);
    assert_eq!(request.query_one("until"), Some("2026-09-26T00:00:01Z"));
    assert_eq!(request.query_one("search"), Some("order"));
    assert_eq!(request.query_one("attempt"), Some("1"));
    assert_eq!(request.query_one("limit"), Some("50"));
    assert_eq!(request.query_one("offset"), None, "logs have no offset");

    let page = within(rest.logs().list(TASK, LogListQuery::new()))
        .await
        .unwrap();
    assert_eq!(page.rows[0].task_external_id, None, "not sent by v0.80.0");
    let request = &mock.requests()[1];
    assert_eq!(request.query_all("since"), ["1970-01-01T00:00:00Z"]);
    assert_eq!(request.query.len(), 1, "{:?}", request.query);
}
