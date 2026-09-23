//! The `rest` feature: `Client::rest()` is a REST client built from the
//! same configuration as the gRPC side.
#![cfg(feature = "rest")]

use std::time::Duration;

use hatchet_client::hatchet_proto::v1::CreateWorkflowVersionRequest;
use hatchet_client::hatchet_rest;
use hatchet_client::{Client, TaskBuilder, TlsStrategy};
use hatchet_testkit::{MockEngine, MockResponse, MockRest};
use serde_json::{Value, json};

/// Nothing here may hang: a regression fails the test rather than the suite.
async fn within<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("finished in time")
}

#[tokio::test]
async fn rest_uses_the_client_s_token_tenant_and_server_url() {
    let mock = MockRest::start().await;
    mock.respond(
        "GET",
        &format!("/api/v1/tenants/{}", MockRest::TENANT_ID),
        MockResponse::json(
            200,
            json!({
                "metadata": {
                    "id": MockRest::TENANT_ID,
                    "createdAt": "2026-09-26T00:00:00Z",
                    "updatedAt": "2026-09-26T00:00:00Z"
                },
                "name": "Default", "slug": "default", "version": "V1"
            }),
        ),
    );
    let client = Client::builder()
        .token(mock.token()) // its server_url claim is the mock
        .host_port("127.0.0.1:1") // gRPC is never dialled here
        .namespace("Dev")
        .tls(TlsStrategy::None)
        .build()
        .unwrap();

    let rest = client.rest().unwrap();
    let tenant = within(rest.tenant().get()).await.unwrap();

    assert_eq!(tenant.metadata.id, MockRest::TENANT_ID);
    assert_eq!(rest.tenant_id(), MockRest::TENANT_ID);
    assert_eq!(rest.namespace(), "dev_");
    let requests = mock.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].header("authorization"),
        Some(format!("Bearer {}", mock.token()).as_str())
    );
    // Later calls, and clones of the client, hand out the cached one.
    assert_eq!(client.rest().unwrap().base_url(), rest.base_url());
    assert_eq!(client.clone().rest().unwrap().base_url(), rest.base_url());
}

#[tokio::test]
async fn rest_names_a_workflow_exactly_as_the_worker_registers_it() {
    let engine = MockEngine::start().await;
    let client = Client::builder()
        .token(engine.token())
        .namespace("Dev")
        .tls(TlsStrategy::None)
        .build()
        .unwrap();
    let task = TaskBuilder::<Value, Value>::new("Nightly_Report")
        .handler(|_ctx, input: Value| async move { Ok(input) });

    let _worker = within(client.worker("w").register(&task).build())
        .await
        .unwrap();

    let registered = engine
        .requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")
        .pop()
        .expect("one PutWorkflow")
        .name;
    assert_eq!(
        client.rest().unwrap().workflow_name("Nightly_Report"),
        registered
    );
}

#[tokio::test]
async fn a_server_url_rest_cannot_use_fails_rest_but_not_the_client() {
    let engine = MockEngine::start().await;
    let client = Client::builder()
        .token(engine.token())
        .server_url("ftp://hatchet.example.com")
        .tls(TlsStrategy::None)
        .build()
        .expect("the gRPC side does not need the server URL");

    for _ in 0..2 {
        // A failed build is not cached: the second call fails the same way.
        let err = client.rest().unwrap_err();
        assert!(matches!(err, hatchet_rest::Error::Config(_)), "{err:?}");
    }
}
