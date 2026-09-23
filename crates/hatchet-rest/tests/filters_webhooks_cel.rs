//! Filters, webhooks and CEL debugging against `MockRest`: what is sent,
//! and what the answers the planning spike recorded decode to.

use std::future::Future;
use std::time::Duration;

use hatchet_rest::{
    CelDebugRequest, CelDebugStatus, Error, FilterListQuery, FilterSpec, FilterUpdate,
    HmacAlgorithm, HmacEncoding, Operation, RestClient, WebhookAuth, WebhookAuthType,
    WebhookListQuery, WebhookSource, WebhookSpec, WebhookUpdate,
};
use hatchet_testkit::{MockResponse, MockRest};
use serde_json::json;

const FILTER: &str = "88888888-8888-4888-8888-888888888888";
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

fn meta(id: &str) -> serde_json::Value {
    json!({"id": id, "createdAt": "2026-09-23T02:12:29.8364Z", "updatedAt": "2026-09-23T02:12:29.171789Z"})
}

fn filter_json(expression: &str) -> serde_json::Value {
    json!({"metadata": meta(FILTER), "tenantId": MockRest::TENANT_ID, "workflowId": WORKFLOW,
           "scope": "p9-spike", "expression": expression, "payload": {"k": 1}, "isDeclarative": false})
}

fn webhook_json(name: &str) -> serde_json::Value {
    // The shape both engines answer with: no `auth`, and (v0.80.0) no
    // `returnEventAsResponsePayload`.
    json!({"metadata": meta("99999999-9999-4999-8999-999999999999"), "tenantId": MockRest::TENANT_ID,
           "name": name, "sourceName": "GENERIC", "eventKeyExpression": "input.type",
           "authType": "BASIC"})
}

fn filters_path() -> String {
    format!("/api/v1/stable/tenants/{}/filters", MockRest::TENANT_ID)
}

fn webhooks_path() -> String {
    format!("/api/v1/stable/tenants/{}/webhooks", MockRest::TENANT_ID)
}

fn cel_path() -> String {
    format!("/api/v1/stable/tenants/{}/cel/debug", MockRest::TENANT_ID)
}

#[tokio::test]
async fn filters_round_trip_and_delete_answers_with_the_filter() {
    let mock = MockRest::start().await;
    let base = filters_path();
    let one = format!("{base}/{FILTER}");
    mock.respond(
        "POST",
        &base,
        MockResponse::json(200, filter_json("input.x == 1")),
    );
    mock.respond(
        "GET",
        &base,
        MockResponse::json(
            200,
            json!({"rows": [filter_json("input.x == 1")],
                   "pagination": {"current_page": 1, "next_page": 2, "num_pages": 1}}),
        ),
    );
    mock.respond(
        "GET",
        &one,
        MockResponse::json(200, filter_json("input.x == 1")),
    );
    mock.respond(
        "PATCH",
        &one,
        MockResponse::json(200, filter_json("input.x == 2")),
    );
    mock.respond(
        "DELETE",
        &one,
        MockResponse::json(200, filter_json("input.x == 2")),
    );
    let rest = client(&mock);

    let created =
        within(rest.filters().create(
            FilterSpec::new(WORKFLOW, "p9-spike", "input.x == 1").payload(&json!({"k": 1})),
        ))
        .await
        .unwrap();
    assert_eq!(created.metadata.id, FILTER);
    assert_eq!(created.workflow_id, WORKFLOW);
    assert_eq!(created.payload.unwrap()["k"], 1);
    assert_eq!(created.is_declarative, Some(false));
    let page = within(
        rest.filters().list(
            FilterListQuery::new()
                .workflow_ids([WORKFLOW])
                .scopes(["p9-spike", "globex"])
                .limit(5)
                .offset(0),
        ),
    )
    .await
    .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert!(!page.has_next());
    let got = within(rest.filters().get(FILTER)).await.unwrap();
    assert_eq!(got.scope, "p9-spike");
    let updated = within(
        rest.filters()
            .update(FILTER, FilterUpdate::new().expression("input.x == 2")),
    )
    .await
    .unwrap();
    assert_eq!(updated.expression, "input.x == 2");
    let deleted = within(rest.filters().delete(FILTER)).await.unwrap();
    assert_eq!(
        deleted.metadata.id, FILTER,
        "delete answers 200 with the filter"
    );

    let requests = mock.requests();
    let shape: Vec<_> = requests
        .iter()
        .map(|r| (r.method.as_str(), r.path.as_str()))
        .collect();
    assert_eq!(
        shape,
        [
            ("POST", base.as_str()),
            ("GET", base.as_str()),
            ("GET", one.as_str()),
            ("PATCH", one.as_str()),
            ("DELETE", one.as_str()),
        ]
    );
    assert_eq!(
        requests[0].json(),
        json!({"workflowId": WORKFLOW, "scope": "p9-spike", "expression": "input.x == 1", "payload": {"k": 1}})
    );
    assert_eq!(requests[1].query_all("workflowIds"), [WORKFLOW]);
    assert_eq!(requests[1].query_all("scopes"), ["p9-spike", "globex"]);
    assert_eq!(requests[1].query_one("limit"), Some("5"));
    assert_eq!(requests[1].query_one("offset"), Some("0"));
    assert!(requests[2].query.is_empty() && requests[2].body.is_empty());
    assert_eq!(
        requests[3].json(),
        json!({"expression": "input.x == 2"}),
        "unset fields are not sent"
    );
    assert!(requests[4].body.is_empty());
}

#[tokio::test]
async fn a_filter_without_payload_decodes_and_create_sends_none() {
    let mock = MockRest::start().await;
    let mut answer = filter_json("true");
    answer.as_object_mut().unwrap().remove("payload");
    answer.as_object_mut().unwrap().remove("isDeclarative");
    mock.respond("POST", &filters_path(), MockResponse::json(200, answer));

    let filter = within(
        client(&mock)
            .filters()
            .create(FilterSpec::new(WORKFLOW, "s", "true")),
    )
    .await
    .unwrap();

    assert_eq!(filter.payload, None);
    assert_eq!(filter.is_declarative, None);
    assert_eq!(
        mock.requests()[0].json(),
        json!({"workflowId": WORKFLOW, "scope": "s", "expression": "true"})
    );
}

#[tokio::test]
async fn bad_filter_requests_are_refused_before_sending() {
    let mock = MockRest::start().await;
    let rest = client(&mock);

    let err = within(rest.filters().update(FILTER, FilterUpdate::new()))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(
        rest.filters()
            .update(FILTER, FilterUpdate::new().payload(&[1, 2])),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::InvalidArgument(m) if m.contains("JSON object")),
        "{err:?}"
    );
    let err = within(
        rest.filters()
            .create(FilterSpec::new(WORKFLOW, "s", "true").payload(&"text")),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(rest.filters().get("")).await.unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn a_missing_filter_is_not_found() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &format!("{}/{FILTER}", filters_path()),
        MockResponse::json(404, json!({"message": "not found"})),
    );
    let err = within(client(&mock).filters().get(FILTER))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::NotFound {
                operation: Operation::V1FilterGet,
                ..
            }
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_webhook_is_created_with_exactly_one_auth_shape() {
    let mock = MockRest::start().await;
    mock.respond(
        "POST",
        &webhooks_path(),
        MockResponse::json(200, webhook_json("gh")),
    );
    let rest = client(&mock);

    let created = within(
        rest.webhooks().create(
            WebhookSpec::new(
                "gh",
                WebhookSource::Github,
                "input.action",
                WebhookAuth::hmac(
                    HmacAlgorithm::Sha256,
                    HmacEncoding::Hex,
                    "X-Hub-Signature-256",
                    "s3cret",
                ),
            )
            .scope_expression("input.repository.name")
            .static_payload(&json!({"team": "core"}))
            .return_event_as_response_payload(true),
        ),
    )
    .await
    .unwrap();
    assert_eq!(created.auth_type, WebhookAuthType::Basic);
    assert_eq!(
        created.return_event_as_response_payload, None,
        "absent on v0.80.0"
    );
    for (name, source, auth) in [
        (
            "basic",
            WebhookSource::Generic,
            WebhookAuth::basic("u", "p"),
        ),
        (
            "key",
            WebhookSource::Stripe,
            WebhookAuth::api_key("X-Key", "k"),
        ),
        ("svix", WebhookSource::Svix, WebhookAuth::svix("whsec_x")),
    ] {
        within(
            rest.webhooks()
                .create(WebhookSpec::new(name, source, "input.type", auth)),
        )
        .await
        .unwrap();
    }

    let requests = mock.requests();
    assert!(
        requests
            .iter()
            .all(|r| r.method == "POST" && r.path == webhooks_path())
    );
    assert_eq!(
        requests[0].json(),
        json!({"name": "gh", "sourceName": "GITHUB", "eventKeyExpression": "input.action",
               "scopeExpression": "input.repository.name", "staticPayload": {"team": "core"},
               "returnEventAsResponsePayload": true, "authType": "HMAC",
               "auth": {"algorithm": "SHA256", "encoding": "HEX",
                        "signatureHeaderName": "X-Hub-Signature-256", "signingSecret": "s3cret"}})
    );
    assert_eq!(
        requests[1].json(),
        json!({"name": "basic", "sourceName": "GENERIC", "eventKeyExpression": "input.type",
               "authType": "BASIC", "auth": {"username": "u", "password": "p"}})
    );
    assert_eq!(
        requests[2].json(),
        json!({"name": "key", "sourceName": "STRIPE", "eventKeyExpression": "input.type",
               "authType": "API_KEY", "auth": {"headerName": "X-Key", "apiKey": "k"}})
    );
    assert_eq!(
        requests[3].json(),
        json!({"name": "svix", "sourceName": "SVIX", "eventKeyExpression": "input.type",
               "authType": "HMAC",
               "auth": {"algorithm": "SHA256", "encoding": "BASE64",
                        "signatureHeaderName": "svix-signature", "signingSecret": "whsec_x"}})
    );
}

#[test]
fn webhook_secrets_never_show_in_debug() {
    let auths = [
        WebhookAuth::basic("u", "hunter2"),
        WebhookAuth::api_key("X-Key", "hunter2"),
        WebhookAuth::hmac(
            HmacAlgorithm::Sha1,
            HmacEncoding::Base64,
            "X-Sig",
            "hunter2",
        ),
        WebhookAuth::svix("hunter2"),
    ];
    for auth in auths {
        let spec = WebhookSpec::new("n", WebhookSource::Generic, "e", auth.clone());
        let shown = format!("{auth:?} {spec:?}");
        assert!(!shown.contains("hunter2"), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");
    }
}

#[tokio::test]
async fn webhooks_are_addressed_by_percent_encoded_name() {
    let mock = MockRest::start().await;
    let one = format!("{}/my%20hook", webhooks_path());
    mock.respond(
        "GET",
        &one,
        MockResponse::json(200, webhook_json("my hook")),
    );
    mock.respond(
        "PATCH",
        &one,
        MockResponse::json(200, webhook_json("my hook")),
    );
    mock.respond(
        "DELETE",
        &one,
        MockResponse::json(200, webhook_json("my hook")),
    );
    // Both engines answer the list with `rows` only: no `pagination` key.
    mock.respond(
        "GET",
        &webhooks_path(),
        MockResponse::json(200, json!({"rows": [webhook_json("my hook")]})),
    );
    let rest = client(&mock);

    let got = within(rest.webhooks().get("my hook")).await.unwrap();
    assert_eq!(got.name, "my hook");
    assert_eq!(got.source_name, WebhookSource::Generic);
    assert_eq!(got.scope_expression, None);
    within(
        rest.webhooks().update(
            "my hook",
            WebhookUpdate::new()
                .event_key_expression("input.kind")
                .return_event_as_response_payload(true),
        ),
    )
    .await
    .unwrap();
    let deleted = within(rest.webhooks().delete("my hook")).await.unwrap();
    assert_eq!(
        deleted.name, "my hook",
        "delete answers 200 with the webhook"
    );
    let page = within(
        rest.webhooks().list(
            WebhookListQuery::new()
                .source_names([WebhookSource::Github, WebhookSource::Linear])
                .webhook_names(["my hook"])
                .limit(3),
        ),
    )
    .await
    .unwrap();
    assert!(page.pagination.is_none());
    assert_eq!(page.rows[0].name, "my hook");

    let requests = mock.requests();
    assert_eq!(
        (requests[1].method.as_str(), requests[2].method.as_str()),
        ("PATCH", "DELETE")
    );
    assert_eq!(
        requests[1].json(),
        json!({"eventKeyExpression": "input.kind", "returnEventAsResponsePayload": true})
    );
    assert_eq!(requests[3].query_all("sourceNames"), ["GITHUB", "LINEAR"]);
    assert_eq!(requests[3].query_all("webhookNames"), ["my hook"]);
    assert_eq!(requests[3].query_one("limit"), Some("3"));
}

#[tokio::test]
async fn bad_webhook_requests_are_refused_before_sending() {
    let mock = MockRest::start().await;
    let rest = client(&mock);

    let err = within(rest.webhooks().update("n", WebhookUpdate::new()))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(
        rest.webhooks()
            .update("n", WebhookUpdate::new().static_payload(&42)),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let err = within(
        rest.webhooks().create(
            WebhookSpec::new(
                "n",
                WebhookSource::Generic,
                "e",
                WebhookAuth::basic("u", "p"),
            )
            .static_payload(&[1]),
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn cel_debug_sends_the_expression_and_reads_the_verdict() {
    let mock = MockRest::start().await;
    // Verbatim from both supported engines.
    mock.respond(
        "POST",
        &cel_path(),
        MockResponse::json(200, json!({"output": true, "status": "SUCCESS"})),
    );
    let rest = client(&mock);

    let ok = within(
        rest.cel()
            .debug(CelDebugRequest::new("input.x == 1", &json!({"x": 1}))),
    )
    .await
    .unwrap();
    assert_eq!(ok.status, Some(CelDebugStatus::Success));
    assert_eq!(ok.output, Some(true));
    within(
        rest.cel().debug(
            CelDebugRequest::new("payload.k == 1", &json!({}))
                .filter_payload(&json!({"k": 1}))
                .additional_metadata([("k", "v")]),
        ),
    )
    .await
    .unwrap();

    let requests = mock.requests();
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, cel_path());
    assert_eq!(
        requests[0].json(),
        json!({"expression": "input.x == 1", "input": {"x": 1}}),
        "no empty metadata or payload is sent"
    );
    assert_eq!(
        requests[1].json(),
        json!({"expression": "payload.k == 1", "input": {},
               "filterPayload": {"k": 1}, "additionalMetadata": {"k": "v"}})
    );
}

#[tokio::test]
async fn a_cel_error_answered_with_200_is_an_err() {
    let mock = MockRest::start().await;
    // Verbatim shape from both supported engines for `input.(`: a 200 with
    // only `error`.
    mock.respond(
        "POST",
        &cel_path(),
        MockResponse::json(
            200,
            json!({"error": "failed to compile expression: Syntax error: mismatched input"}),
        ),
    );
    mock.respond(
        "POST",
        &cel_path(),
        MockResponse::json(200, json!({"status": "ERROR"})),
    );
    let rest = client(&mock);

    let err = within(
        rest.cel()
            .debug(CelDebugRequest::new("input.(", &json!({}))),
    )
    .await
    .unwrap_err();
    match &err {
        Error::Api {
            operation: Operation::V1CelDebug,
            status: 200,
            errors,
        } => assert!(
            errors[0]
                .description
                .starts_with("failed to compile expression")
        ),
        other => panic!("{other:?}"),
    }
    assert_eq!(err.status(), Some(200));
    let err = within(rest.cel().debug(CelDebugRequest::new("x", &json!({}))))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Api { status: 200, .. }), "{err:?}");

    let err = within(
        rest.cel()
            .debug(CelDebugRequest::new("x", &"not an object")),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert_eq!(mock.requests().len(), 2, "the bad input was never sent");
}
