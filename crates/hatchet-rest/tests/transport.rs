//! The request path every operation shares, seen through the public API:
//! `tenant().get()` and `rate_limits().list(..)` against `MockRest`.

use std::future::Future;
use std::time::Duration;

use hatchet_rest::{
    Error, Operation, RateLimitListQuery, RateLimitOrderBy, RateLimitOrderDirection, RestClient,
    TenantEnvironment, TenantVersion,
};
use hatchet_testkit::{MockResponse, MockRest};
use serde_json::json;

/// Bounds every await: a hung call fails the test instead of the CI job.
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("the call finished within a minute")
}

fn tenant_json() -> serde_json::Value {
    json!({
        "metadata": {
            "id": MockRest::TENANT_ID,
            "createdAt": "2026-09-01T00:00:00Z",
            "updatedAt": "2026-09-02T03:04:05.123456Z"
        },
        "name": "Default", "slug": "default", "version": "V1", "environment": "local",
        "somethingNew": 7
    })
}

fn tenant_path() -> String {
    format!("/api/v1/tenants/{}", MockRest::TENANT_ID)
}

fn client(mock: &MockRest) -> RestClient {
    RestClient::builder().token(mock.token()).build().unwrap()
}

#[tokio::test]
async fn a_call_carries_the_bearer_token_and_asks_for_json() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &tenant_path(),
        MockResponse::json(200, tenant_json()),
    );
    let rest = client(&mock);

    let tenant = within(rest.tenant().get()).await.unwrap();

    assert_eq!(tenant.metadata.id, MockRest::TENANT_ID);
    assert_eq!(tenant.name, "Default");
    assert_eq!(tenant.version, TenantVersion::V1);
    assert_eq!(tenant.environment, Some(TenantEnvironment::Local));
    assert_eq!(tenant.server_url, None, "absent on v0.80.0: optional");
    assert_eq!(tenant.other["somethingNew"], 7);
    let requests = mock.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "GET");
    assert_eq!(
        request.header("authorization"),
        Some(format!("Bearer {}", mock.token()).as_str())
    );
    assert_eq!(request.header("accept"), Some("application/json"));
    assert!(request.body.is_empty());
}

#[tokio::test]
async fn the_token_s_claims_configure_the_client_and_explicit_settings_win() {
    let mock = MockRest::start().await;
    let rest = client(&mock);
    assert_eq!(rest.base_url(), format!("{}/", mock.base_url()));
    assert_eq!(rest.tenant_id(), MockRest::TENANT_ID);

    let rest = RestClient::builder()
        .token(mock.token())
        .tenant_id("other-tenant")
        .build()
        .unwrap();
    assert_eq!(rest.tenant_id(), "other-tenant");
    let _ = within(rest.tenant().get()).await;
    assert_eq!(mock.requests()[0].path, "/api/v1/tenants/other-tenant");
}

#[tokio::test]
async fn a_refused_token_is_forbidden_and_does_not_leak() {
    let mock = MockRest::start().await;
    // What both engines send for a missing or malformed token (Task 0 (a)).
    mock.respond(
        "GET",
        &tenant_path(),
        MockResponse::json(403, json!({"message": "Please provide valid credentials"})),
    );
    let rest = client(&mock);
    let err = within(rest.tenant().get()).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Forbidden {
                status: 403,
                operation: Operation::TenantGet,
                ..
            }
        ),
        "{err:?}"
    );
    assert!(err.to_string().contains("valid credentials"), "{err}");
    let token = mock.token();
    let payload = token.split('.').nth(1).unwrap();
    for shown in [err.to_string(), format!("{err:?}"), format!("{rest:?}")] {
        assert!(!shown.contains(payload), "{shown}");
    }
    assert_eq!(mock.requests().len(), 1, "a 403 is not retried");
}

#[tokio::test]
async fn a_missing_resource_is_not_found() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &tenant_path(),
        MockResponse::json(404, json!({"message": "not found"})),
    );
    let err = within(client(&mock).tenant().get()).await.unwrap_err();
    assert!(
        matches!(&err, Error::NotFound { message, .. } if message == "not found"),
        "{err:?}"
    );
    assert_eq!(err.status(), Some(404));
    assert_eq!(err.operation(), Some(Operation::TenantGet));
}

#[tokio::test]
async fn an_unserved_route_is_not_supported_by_the_engine() {
    let mock = MockRest::start().await; // nothing scripted: the router's 404
    let err = within(client(&mock).tenant().get()).await.unwrap_err();
    assert!(
        matches!(err, Error::NotSupportedByEngine { status: 404, .. }),
        "{err:?}"
    );
    assert!(
        err.to_string().contains("/api/v1/tenants/{tenant}"),
        "{err}"
    );

    mock.respond("GET", &tenant_path(), MockResponse::empty(501));
    let err = within(client(&mock).tenant().get()).await.unwrap_err();
    assert!(
        matches!(err, Error::NotSupportedByEngine { status: 501, .. }),
        "{err:?}"
    );
}

#[tokio::test]
async fn an_api_errors_body_is_an_api_error() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &tenant_path(),
        MockResponse::json(
            400,
            json!({"errors": [{"description": "TenantGetQueueMetrics is deprecated"}]}),
        ),
    );
    let err = within(client(&mock).tenant().get()).await.unwrap_err();
    let Error::Api { status, errors, .. } = &err else {
        panic!("{err:?}");
    };
    assert_eq!(*status, 400);
    assert_eq!(errors[0].description, "TenantGetQueueMetrics is deprecated");
}

#[tokio::test]
async fn a_2xx_that_is_not_the_expected_json_is_a_json_error() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &tenant_path(),
        MockResponse::text(200, "<html>the UI</html>"),
    );
    let err = within(client(&mock).tenant().get()).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Json {
                operation: Operation::TenantGet,
                ..
            }
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn an_engine_that_is_not_there_is_a_transport_error_after_five_attempts() {
    // Real clock on purpose: a refused connection is immediate, and the
    // backoff between the five attempts (at most 3.75 s) is real time.
    let mock = MockRest::start().await;
    let token = mock.token();
    drop(mock);
    let rest = RestClient::builder()
        .token(token)
        .server_url("http://127.0.0.1:9") // discard port: refused
        .build()
        .unwrap();
    let err = within(rest.tenant().get()).await.unwrap_err();
    assert!(matches!(err, Error::Transport { .. }), "{err:?}");
    assert_eq!(err.status(), None);
}

#[tokio::test]
async fn a_list_sends_only_the_query_values_given_and_reads_the_page() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/tenants/{}/rate-limits", MockRest::TENANT_ID);
    mock.respond(
        "GET",
        &path,
        MockResponse::json(
            200,
            json!({
                "pagination": {"current_page": 1, "next_page": 2, "num_pages": 1},
                "rows": [{"key": "k", "tenantId": MockRest::TENANT_ID, "limitValue": 10, "value": 3,
                          "window": "1 second", "lastRefill": "2026-09-26T00:00:00.8364Z"}]
            }),
        ),
    );
    let rest = client(&mock);

    let page = within(
        rest.rate_limits().list(
            RateLimitListQuery::new()
                .limit(5)
                .order_by(RateLimitOrderBy::LimitValue, RateLimitOrderDirection::Desc),
        ),
    )
    .await
    .unwrap();

    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].key, "k");
    assert_eq!(page.rows[0].limit_value, 10);
    assert_eq!(page.rows[0].value, 3);
    assert!(!page.has_next(), "page 1 of 1, whatever next_page says");
    let request = &mock.requests()[0];
    assert_eq!(request.query_one("limit"), Some("5"));
    assert_eq!(request.query_one("orderByField"), Some("limitValue"));
    assert_eq!(request.query_one("orderByDirection"), Some("desc"));
    assert_eq!(
        request.query_one("offset"),
        None,
        "unset values are not sent"
    );
    assert_eq!(request.query_one("search"), None);
    assert_eq!(request.query.len(), 3, "{:?}", request.query);
}

#[tokio::test]
async fn a_list_without_pagination_still_reads() {
    let mock = MockRest::start().await;
    let path = format!("/api/v1/tenants/{}/rate-limits", MockRest::TENANT_ID);
    mock.respond("GET", &path, MockResponse::json(200, json!({"rows": []})));
    let page = within(
        client(&mock)
            .rate_limits()
            .list(RateLimitListQuery::new().search("a b").offset(10)),
    )
    .await
    .unwrap();
    assert!(page.rows.is_empty());
    assert!(page.pagination.is_none());
    let request = &mock.requests()[0];
    assert_eq!(request.query_one("search"), Some("a b"));
    assert_eq!(request.query_one("offset"), Some("10"));
}
