//! Pushing events against the mock engine: the H7 events acceptance
//! criteria.

use std::time::Duration;

use hatchet_client::hatchet_proto::root::PushEventRequest;
use hatchet_client::{Client, EventInput, Priority, PushOpts, TlsStrategy};
use hatchet_testkit::MockEngine;
use serde_json::json;

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

#[tokio::test]
async fn push_sends_the_namespaced_key_payload_and_metadata() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let opts = PushOpts::default()
        .metadata("customer", "acme")
        .priority(Priority::High)
        .scope("acme");
    let pushed = client
        .events()
        .push("approval.granted", &json!({"issue": "BLOG-12"}), opts)
        .await
        .unwrap();

    assert!(!pushed.id.is_empty());
    assert_eq!(pushed.key, "dev_approval.granted");

    let requests = engine.requests_to::<PushEventRequest>("Push");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.key, "dev_approval.granted");
    assert_eq!(request.payload, r#"{"issue":"BLOG-12"}"#);
    assert!(request.event_timestamp.is_some());
    let metadata: serde_json::Value =
        serde_json::from_str(request.additional_metadata.as_ref().unwrap()).unwrap();
    assert_eq!(metadata, json!({"customer": "acme"}));
    assert_eq!(request.priority, Some(3));
    assert_eq!(request.scope.as_deref(), Some("acme"));

    let calls = engine.calls_to("Push");
    assert_eq!(calls.len(), 1);
    assert!(calls[0].metadata.get("grpc-timeout").is_some());
}

#[tokio::test]
async fn bulk_push_sends_every_event_in_one_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let events = vec![
        EventInput::new("a", &json!({"n": 1})).unwrap(),
        EventInput::new("b", &json!({"n": 2})).unwrap(),
        EventInput::new("c", &json!({"n": 3})).unwrap(),
    ];
    let pushed = client.events().bulk_push(events).await.unwrap();

    assert_eq!(pushed.len(), 3);
    assert_eq!(pushed[0].key, "dev_a");
    assert_eq!(pushed[1].key, "dev_b");
    assert_eq!(pushed[2].key, "dev_c");
    let ids: std::collections::HashSet<_> = pushed.iter().map(|event| &event.id).collect();
    assert_eq!(ids.len(), 3, "each pushed event got a distinct id");

    assert_eq!(engine.calls_to("BulkPush").len(), 1);
    let requests =
        engine.requests_to::<hatchet_client::hatchet_proto::root::BulkPushEventRequest>("BulkPush");
    assert_eq!(requests.len(), 1);
    let sent = &requests[0].events;
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[0].key, "dev_a");
    assert_eq!(sent[0].payload, r#"{"n":1}"#);
    assert_eq!(sent[1].key, "dev_b");
    assert_eq!(sent[1].payload, r#"{"n":2}"#);
    assert_eq!(sent[2].key, "dev_c");
    assert_eq!(sent[2].payload, r#"{"n":3}"#);
}

#[tokio::test(start_paused = true)]
async fn push_retries_a_transient_failure() {
    // The clock is paused so the backoff between the two attempts costs no
    // real time; the pin is what keeps it from also jumping over the round
    // trip and firing the per-attempt deadline, which would show up here as a
    // third call.
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    engine.fail_next(
        "Push",
        hatchet_client::tonic::Status::unavailable("engine restarting"),
    );
    let client = client_for(&engine);

    let pushed = client
        .events()
        .push("approval.granted", &json!({}), PushOpts::default())
        .await
        .unwrap();

    assert!(!pushed.id.is_empty());
    assert_eq!(engine.calls_to("Push").len(), 2);
}

/// `{"sub":"t","server_url":"http://localhost:8888","grpc_broadcast_address":"localhost:7077"}`
const TOKEN: &str = "e30.eyJzdWIiOiJ0Iiwic2VydmVyX3VybCI6Imh0dHA6Ly9sb2NhbGhvc3Q6ODg4OCIsImdycGNfYnJvYWRjYXN0X2FkZHJlc3MiOiJsb2NhbGhvc3Q6NzA3NyJ9.sig";

#[tokio::test(start_paused = true)]
async fn a_connect_stall_is_bounded() {
    // A non-routable address: the connect attempt neither succeeds nor fails
    // outright, so it stalls until `connect_timeout` gives up on it.
    // `127.0.0.1:1` is not used here because a closed local port answers with
    // ECONNREFUSED immediately, never exercising the timeout.
    let client = Client::builder()
        .token(TOKEN)
        .host_port("10.255.255.1:7077")
        .tls(TlsStrategy::None)
        .build()
        .unwrap();

    // 300 s of *virtual* time is above the retry policy's own worst case, so
    // only a missing bound can trip it: five attempts of at most the 10 s
    // connect timeout, with full-jitter backoffs capped at 5 + 10 + 20 + 40 s
    // between them, come to 125 s at the very most. Wrapping the await is
    // what turns a regression that removes `connect_timeout` into a failing
    // test instead of a hang — under `start_paused` with no other timer
    // pending, nothing would otherwise advance the clock.
    let error = tokio::time::timeout(
        Duration::from_secs(300),
        client
            .events()
            .push("approval.granted", &json!({}), PushOpts::default()),
    )
    .await
    .expect("connect_timeout did not bound the connect attempt")
    .unwrap_err();

    assert!(matches!(error, hatchet_client::Error::Grpc(_)), "{error:?}");
}

#[tokio::test]
async fn bulk_push_with_no_events_makes_no_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let pushed = client.events().bulk_push(Vec::new()).await.unwrap();

    assert!(pushed.is_empty());
    assert!(engine.calls_to("BulkPush").is_empty());
}
