//! Crons, scheduled runs and workflows against the mock: what each call
//! sends and how it reads the answer. The answers are the bodies v0.107.0
//! and v0.80.0 engines sent in the P9 spike, verbatim.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hatchet_rest::{
    CronListQuery, CronOrderBy, Error, RestClient, ScheduleListQuery, ScheduleOrderBy,
    ScheduledRunStatus, SortDirection, TriggerOpts, TriggerOrigin, WorkflowListQuery,
    WorkflowRunStatus,
};
use hatchet_testkit::{MockResponse, MockRest};
use serde_json::{Value, json};

const CRON: &str = "f5456a72-81e5-4ad4-a507-e7b9262de65d";
const SCHEDULE: &str = "8a1c8b58-975e-4564-9571-77976e506326";
const WORKFLOW: &str = "1d7e72d2-2bf7-47ab-bb99-46023c94549a";

/// `cron-workflow-trigger:create` / `workflow-cron:get` on v0.107.0 (spike
/// 09-cron-create, 11-cron-get), verbatim.
const CRON_107: &str = r#"{"additionalMetadata":{"p9":"spike"},"cron":"*/5 * * * *","enabled":true,"input":{"name":"cron"},"metadata":{"createdAt":"2026-09-23T02:12:38.388Z","id":"f5456a72-81e5-4ad4-a507-e7b9262de65d","updatedAt":"2026-09-23T02:12:38.388Z"},"method":"API","name":"p9-spike","priority":1,"tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","workflowId":"1d7e72d2-2bf7-47ab-bb99-46023c94549a","workflowName":"greet","workflowVersionId":"15171b49-a161-4cbc-a96f-29b3d8ce8cab"}"#;

/// `cron-workflow:list` on v0.80.0 (spike 10-cron-list), verbatim.
const CRON_LIST_080: &str = r#"{"pagination":{"current_page":1,"next_page":1,"num_pages":1},"rows":[{"additionalMetadata":{"p9":"spike"},"cron":"*/5 * * * *","enabled":true,"input":{"name":"cron"},"metadata":{"createdAt":"2026-09-23T02:12:48.88Z","id":"dd247329-31ff-4ff3-bc22-4ded565a492d","updatedAt":"2026-09-23T02:12:48.88Z"},"method":"API","name":"p9-spike","priority":1,"tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","workflowId":"47d3ddfc-16b7-40da-bdb5-3e5e3a8a75f9","workflowName":"greet","workflowVersionId":"fd7e8372-8934-488e-ab10-b481fab138b5"}]}"#;

/// `scheduled-workflow-run:create` / `workflow-scheduled:get` on v0.107.0
/// (spike 13-sched-create, 15-sched-get), verbatim: not fired yet, so
/// `workflowRunCreatedAt` is Go's zero time and `workflowRunName` is `""`.
const SCHEDULE_107: &str = r#"{"additionalMetadata":{"p9":"spike"},"input":{"name":"sched"},"metadata":{"createdAt":"2026-09-23T02:12:38.538Z","id":"8a1c8b58-975e-4564-9571-77976e506326","updatedAt":"2026-09-23T02:12:38.538Z"},"method":"API","priority":1,"tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","triggerAt":"2026-09-23T03:12:37Z","workflowId":"1d7e72d2-2bf7-47ab-bb99-46023c94549a","workflowName":"greet","workflowRunCreatedAt":"0001-01-01T00:00:00Z","workflowRunName":"","workflowVersionId":"15171b49-a161-4cbc-a96f-29b3d8ce8cab"}"#;

/// `workflow-scheduled:list` on v0.80.0 (spike 14-sched-list), verbatim.
const SCHEDULE_LIST_080: &str = r#"{"pagination":{"current_page":1,"next_page":1,"num_pages":1},"rows":[{"additionalMetadata":{"p9":"spike"},"input":{"name":"sched"},"metadata":{"createdAt":"2026-09-23T02:12:49.049Z","id":"932f47f3-bc4f-41e1-875d-40874c94f571","updatedAt":"2026-09-23T02:12:49.049Z"},"method":"API","priority":1,"tenantId":"707d0855-80ab-4e1f-a156-f1c4546cbf52","triggerAt":"2026-09-23T03:12:48Z","workflowId":"47d3ddfc-16b7-40da-bdb5-3e5e3a8a75f9","workflowName":"greet","workflowRunCreatedAt":"0001-01-01T00:00:00Z","workflowRunName":"","workflowVersionId":"fd7e8372-8934-488e-ab10-b481fab138b5"}]}"#;

/// `workflow:list?name=gre` on v0.107.0 (spike 20-workflow-list), verbatim:
/// `tenantId` is `""`.
const WORKFLOW_LIST_107: &str = r#"{"pagination":{"current_page":1,"next_page":1,"num_pages":1},"rows":[{"description":"","isPaused":false,"metadata":{"createdAt":"2026-09-23T02:12:29.811Z","id":"1d7e72d2-2bf7-47ab-bb99-46023c94549a","updatedAt":"2026-09-23T02:12:29.811Z"},"name":"greet","tenantId":""}]}"#;

/// Bounds every await: a hung call fails the test instead of the CI job.
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("the call finished within a minute")
}

/// A client with the namespace `Dev` (normalised to `dev_`).
fn client(mock: &MockRest) -> RestClient {
    RestClient::builder()
        .token(mock.token())
        .namespace("Dev")
        .build()
        .unwrap()
}

fn raw(body: &str) -> Value {
    serde_json::from_str(body).unwrap()
}

fn tenant() -> &'static str {
    MockRest::TENANT_ID
}

/// 2026-09-23T00:00:00Z plus `seconds` and `millis`.
fn sept_23(seconds: u64, millis: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_790_121_600 + seconds) + Duration::from_millis(millis)
}

#[tokio::test]
async fn a_cron_is_created_for_the_namespaced_lowercased_workflow_with_the_expression_as_is() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/tenants/{}/workflows/dev_nightly/crons", tenant());
    mock.respond("POST", &path, MockResponse::json(200, raw(CRON_107)));

    let cron = within(
        client(&mock).crons().create(
            "Nightly",
            "nightly-report",
            "0 3 * * *",
            TriggerOpts::new()
                .input(&json!({"full": true}))
                .additional_metadata([("team", "a"), ("team", "b")])
                .priority(2),
        ),
    )
    .await
    .unwrap();

    assert_eq!(cron.metadata.id, CRON);
    assert_eq!(cron.method, TriggerOrigin::Api);
    assert_eq!(cron.cron, "*/5 * * * *");
    assert!(cron.enabled);
    assert_eq!(cron.name.as_deref(), Some("p9-spike"));
    assert_eq!(cron.priority, Some(1));
    assert_eq!(cron.input.as_ref().unwrap()["name"], "cron");
    assert_eq!(
        cron.metadata.created_at,
        sept_23(2 * 3600 + 12 * 60 + 38, 388)
    );
    let request = &mock.requests()[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.header("content-type"), Some("application/json"));
    assert_eq!(
        request.json(),
        json!({"cronName": "nightly-report", "cronExpression": "0 3 * * *",
               "input": {"full": true}, "additionalMetadata": {"team": "b"}, "priority": 2})
    );
}

#[tokio::test]
async fn unset_trigger_options_are_sent_as_empty_objects_and_no_priority() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/tenants/{}/workflows/dev_nightly/crons", tenant());
    mock.respond("POST", &path, MockResponse::json(200, raw(CRON_107)));
    within(
        client(&mock)
            .crons()
            .create("nightly", "c", "* * * * *", TriggerOpts::new()),
    )
    .await
    .unwrap();
    assert_eq!(
        mock.requests()[0].json(),
        json!({"cronName": "c", "cronExpression": "* * * * *", "input": {}, "additionalMetadata": {}})
    );
}

#[tokio::test]
async fn bad_trigger_options_are_refused_before_sending() {
    let mock = MockRest::start().await;
    let rest = client(&mock);
    for priority in [0, 4] {
        let err = within(rest.crons().create(
            "w",
            "c",
            "* * * * *",
            TriggerOpts::new().priority(priority),
        ))
        .await
        .unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    }
    let err = within(rest.schedules().create(
        "w",
        UNIX_EPOCH,
        TriggerOpts::new().input(&"not an object"),
    ))
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::InvalidArgument(message) if message.contains("JSON object")),
        "{err:?}"
    );
    for (workflow, name, expression) in [
        ("w", "", "* * * * *"),
        ("w", "c", ""),
        ("", "c", "* * * * *"),
    ] {
        let err = within(
            rest.crons()
                .create(workflow, name, expression, TriggerOpts::new()),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    }
    let err = within(rest.schedules().create("", UNIX_EPOCH, TriggerOpts::new()))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let id = "";
    let err = within(rest.crons().get(id)).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(rest.crons().delete(id)).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(rest.schedules().get(id)).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(rest.schedules().delete(id)).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(rest.workflows().delete(id)).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn a_cron_for_a_workflow_the_engine_does_not_know_is_an_api_error() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/tenants/{}/workflows/dev_nope/crons", tenant());
    // Verbatim, both engines (spike e-cron-no-wf).
    mock.respond(
        "POST",
        &path,
        MockResponse::json(
            400,
            raw(r#"{"errors":[{"description":"workflow not found"}]}"#),
        ),
    );
    let err = within(
        client(&mock)
            .crons()
            .create("nope", "c", "* * * * *", TriggerOpts::new()),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::Api { status: 400, errors, .. } if errors[0].description == "workflow not found"),
        "{err:?}"
    );
}

#[tokio::test]
async fn crons_are_listed_by_namespaced_workflow_name_read_back_and_deleted() {
    let mock = MockRest::start().await;
    let t = tenant();
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{t}/workflows/crons"),
        MockResponse::json(200, raw(CRON_LIST_080)),
    );
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{t}/workflows/crons/{CRON}"),
        MockResponse::json(200, raw(CRON_107)),
    );
    // Verbatim, both engines (spike 12-cron-delete): 204, no body.
    mock.respond(
        "DELETE",
        &format!("/api/v1/tenants/{t}/workflows/crons/{CRON}"),
        MockResponse::empty(204),
    );
    let rest = client(&mock);

    let page = within(
        rest.crons().list(
            CronListQuery::new()
                .workflow_name("Nightly")
                .workflow_id(WORKFLOW)
                .cron_name("nightly-report")
                .additional_metadata([("tag", "t1"), ("team", "a")])
                .order_by(CronOrderBy::CreatedAt, SortDirection::Desc)
                .offset(3)
                .limit(3),
        ),
    )
    .await
    .unwrap();
    assert_eq!(page.rows[0].cron, "*/5 * * * *");
    assert!(!page.has_next());
    let list = &mock.requests()[0];
    assert_eq!(list.query_one("workflowName"), Some("dev_nightly"));
    assert_eq!(list.query_one("workflowId"), Some(WORKFLOW));
    assert_eq!(list.query_one("cronName"), Some("nightly-report"));
    assert_eq!(list.query_all("additionalMetadata"), ["tag:t1", "team:a"]);
    assert_eq!(list.query_one("orderByField"), Some("createdAt"));
    assert_eq!(list.query_one("orderByDirection"), Some("DESC"));
    assert_eq!(list.query_one("offset"), Some("3"));
    assert_eq!(list.query_one("limit"), Some("3"));

    let cron = within(rest.crons().get(CRON)).await.unwrap();
    assert_eq!(cron.name.as_deref(), Some("p9-spike"));
    within(rest.crons().delete(CRON)).await.unwrap();
    let delete = &mock.requests()[2];
    assert_eq!(delete.method, "DELETE");
    assert!(delete.body.is_empty());

    // An unfiltered list sends no query at all.
    within(rest.crons().list(CronListQuery::new()))
        .await
        .unwrap();
    assert!(mock.requests()[3].query.is_empty());
}

#[tokio::test]
async fn a_deleted_cron_is_a_500_not_not_found() {
    // Verbatim, both engines (spike 12b-cron-get-gone): an engine defect.
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{}/workflows/crons/{CRON}", tenant()),
        MockResponse::json(500, raw(r#"{"message":"Internal Server Error"}"#)),
    );
    let err = within(client(&mock).crons().get(CRON)).await.unwrap_err();
    assert!(matches!(err, Error::Http { status: 500, .. }), "{err:?}");
    assert_eq!(mock.requests().len(), 1, "a 500 is not retried");
}

#[tokio::test]
async fn a_scheduled_run_is_created_at_an_rfc3339_instant() {
    let mock = MockRest::start().await;
    let path = format!(
        "/api/v1/tenants/{}/workflows/dev_nightly/scheduled",
        tenant()
    );
    mock.respond("POST", &path, MockResponse::json(200, raw(SCHEDULE_107)));
    let at = sept_23(3 * 3600 + 12 * 60 + 37, 0);

    let scheduled = within(
        client(&mock).schedules().create(
            "NIGHTLY",
            at,
            TriggerOpts::new()
                .additional_metadata([("tag", "t1")])
                .priority(3),
        ),
    )
    .await
    .unwrap();

    assert_eq!(scheduled.metadata.id, SCHEDULE);
    assert_eq!(scheduled.trigger_at, at);
    assert_eq!(scheduled.method, TriggerOrigin::Api);
    assert_eq!(scheduled.workflow_run_created_at, None, "Go's zero time");
    assert_eq!(scheduled.workflow_run_name.as_deref(), Some(""));
    assert_eq!(scheduled.workflow_run_status, None);
    assert_eq!(
        mock.requests()[0].json(),
        json!({"triggerAt": "2026-09-23T03:12:37Z", "input": {},
               "additionalMetadata": {"tag": "t1"}, "priority": 3})
    );
}

#[tokio::test]
async fn scheduled_runs_are_listed_read_and_deleted() {
    let mock = MockRest::start().await;
    let t = tenant();
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{t}/workflows/scheduled"),
        MockResponse::json(200, raw(SCHEDULE_LIST_080)),
    );
    let mut fired = raw(SCHEDULE_107);
    fired["workflowRunStatus"] = json!("SUCCEEDED");
    fired["workflowRunId"] = json!("66666666-6666-4666-8666-666666666666");
    fired["workflowRunCreatedAt"] = json!("2026-09-23T03:12:37.5Z");
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{t}/workflows/scheduled/{SCHEDULE}"),
        MockResponse::json(200, fired),
    );
    // Verbatim, both engines (spike 16-sched-delete): 204, no body.
    mock.respond(
        "DELETE",
        &format!("/api/v1/tenants/{t}/workflows/scheduled/{SCHEDULE}"),
        MockResponse::empty(204),
    );
    let rest = client(&mock);

    let page = within(
        rest.schedules().list(
            ScheduleListQuery::new()
                .workflow_id(WORKFLOW)
                .parent_workflow_run_id("pw")
                .parent_step_run_id("ps")
                .statuses([ScheduledRunStatus::Scheduled, ScheduledRunStatus::Failed])
                .additional_metadata([("tag", "t1")])
                .order_by(ScheduleOrderBy::TriggerAt, SortDirection::Asc)
                .offset(0)
                .limit(5),
        ),
    )
    .await
    .unwrap();
    assert_eq!(page.rows[0].trigger_at, sept_23(3 * 3600 + 12 * 60 + 48, 0));
    let list = &mock.requests()[0];
    assert_eq!(list.query_one("workflowId"), Some(WORKFLOW));
    assert_eq!(list.query_one("parentWorkflowRunId"), Some("pw"));
    assert_eq!(list.query_one("parentStepRunId"), Some("ps"));
    assert_eq!(list.query_all("statuses"), ["SCHEDULED", "FAILED"]);
    assert_eq!(list.query_all("additionalMetadata"), ["tag:t1"]);
    assert_eq!(list.query_one("orderByField"), Some("triggerAt"));
    assert_eq!(list.query_one("orderByDirection"), Some("ASC"));
    assert_eq!(list.query_one("offset"), Some("0"));
    assert_eq!(list.query_one("limit"), Some("5"));

    let scheduled = within(rest.schedules().get(SCHEDULE)).await.unwrap();
    assert_eq!(scheduled.metadata.id, SCHEDULE);
    assert_eq!(
        scheduled.workflow_run_status,
        Some(WorkflowRunStatus::Succeeded)
    );
    assert_eq!(
        scheduled.workflow_run_created_at,
        Some(sept_23(3 * 3600 + 12 * 60 + 37, 500))
    );
    within(rest.schedules().delete(SCHEDULE)).await.unwrap();
    assert_eq!(mock.requests()[2].method, "DELETE");
}

#[tokio::test]
async fn a_deleted_scheduled_run_is_not_found() {
    // Verbatim, both engines (spike 16b-sched-get-gone).
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &format!(
            "/api/v1/tenants/{}/workflows/scheduled/{SCHEDULE}",
            tenant()
        ),
        MockResponse::json(
            404,
            raw(r#"{"message":"scheduled workflow run not found"}"#),
        ),
    );
    let err = within(client(&mock).schedules().get(SCHEDULE))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::NotFound { message, .. } if message == "scheduled workflow run not found"),
        "{err:?}"
    );
}

#[tokio::test]
async fn workflows_are_listed_with_the_namespaced_name() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{}/workflows", tenant()),
        MockResponse::json(200, raw(WORKFLOW_LIST_107)),
    );
    let rest = client(&mock);

    let page = within(
        rest.workflows()
            .list(WorkflowListQuery::new().name("Gre").offset(0).limit(10)),
    )
    .await
    .unwrap();

    let workflow = &page.rows[0];
    assert_eq!(workflow.metadata.id, WORKFLOW);
    assert_eq!(workflow.name, "greet");
    assert_eq!(workflow.tenant_id, "");
    assert_eq!(workflow.is_paused, Some(false));
    assert!(workflow.tags.is_empty());
    assert!(workflow.jobs.is_null());
    let request = &mock.requests()[0];
    assert_eq!(request.query_one("name"), Some("dev_gre"));
    assert_eq!(request.query_one("offset"), Some("0"));
    assert_eq!(request.query_one("limit"), Some("10"));

    within(rest.workflows().list(WorkflowListQuery::new()))
        .await
        .unwrap();
    assert!(mock.requests()[1].query.is_empty());
}

#[tokio::test]
async fn find_picks_the_exact_namespaced_name_out_of_a_substring_search() {
    let mock = MockRest::start().await;
    let row = |id: &str, name: &str| {
        let mut row = raw(WORKFLOW_LIST_107)["rows"][0].clone();
        row["metadata"]["id"] = json!(id);
        row["name"] = json!(name);
        row
    };
    let path = format!("/api/v1/tenants/{}/workflows", tenant());
    mock.respond(
        "GET",
        &path,
        MockResponse::json(
            200,
            json!({"rows": [row("a", "dev_nightly-extra"), row(WORKFLOW, "dev_nightly")]}),
        ),
    );
    mock.respond(
        "GET",
        &path,
        MockResponse::json(200, json!({"rows": [row("a", "dev_nightly-extra")]})),
    );
    let rest = client(&mock);

    let found = within(rest.workflows().find("Nightly"))
        .await
        .unwrap()
        .expect("found");
    assert_eq!(found.metadata.id, WORKFLOW);
    assert_eq!(mock.requests()[0].query_one("name"), Some("dev_nightly"));

    let missing = within(rest.workflows().find("Nightly")).await.unwrap();
    assert!(missing.is_none(), "a longer name is not a match");
}

#[tokio::test]
async fn a_workflow_is_deleted_by_id() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/workflows/{WORKFLOW}");
    // Verbatim, both engines (spike 21-workflow-delete): 204, no body.
    mock.respond("DELETE", &path, MockResponse::empty(204));
    // Any 2xx is success, a body or not.
    mock.respond("DELETE", &path, MockResponse::json(200, json!({})));
    let rest = client(&mock);
    within(rest.workflows().delete(WORKFLOW)).await.unwrap();
    within(rest.workflows().delete(WORKFLOW)).await.unwrap();
    let requests = mock.requests();
    assert_eq!(requests[0].method, "DELETE");
    assert_eq!(requests[0].path, path);
    assert_eq!(requests.len(), 2);
}
