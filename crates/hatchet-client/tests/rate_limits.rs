//! `client.rate_limits().put(..)` against the mock engine (Task 5).

use hatchet_client::hatchet_proto::root::{PutRateLimitRequest, RateLimitDuration as WireDuration};
use hatchet_client::{Client, RateLimitDuration, TlsStrategy};
use hatchet_testkit::MockEngine;

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

fn client_without_namespace(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

#[tokio::test]
async fn put_rate_limit_sends_the_key_limit_and_duration() {
    let engine = MockEngine::start().await;
    let client = client_without_namespace(&engine);

    client
        .rate_limits()
        .put("github-api", 100, RateLimitDuration::Minute)
        .await
        .unwrap();

    let requests = engine.requests_to::<PutRateLimitRequest>("PutRateLimit");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.key, "github-api");
    assert_eq!(request.limit, 100);
    assert_eq!(request.duration, WireDuration::Minute as i32);
}

/// Rate limit keys are tenant-global: the official Python SDK does not
/// namespace them either, and a namespaced key would not match what a task
/// declares with `RateLimit::new`.
#[tokio::test]
async fn put_rate_limit_does_not_apply_the_namespace() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    client
        .rate_limits()
        .put("github-api", 1, RateLimitDuration::Second)
        .await
        .unwrap();

    assert_eq!(
        engine.requests_to::<PutRateLimitRequest>("PutRateLimit")[0].key,
        "github-api"
    );
}

#[tokio::test]
async fn put_rate_limit_rejects_a_blank_key_before_any_rpc() {
    let engine = MockEngine::start().await;
    let client = client_without_namespace(&engine);

    let error = client
        .rate_limits()
        .put("   ", 1, RateLimitDuration::Second)
        .await
        .unwrap_err();

    assert!(
        matches!(error, hatchet_client::Error::InvalidArgument(_)),
        "{error:?}"
    );
    assert!(
        engine
            .requests_to::<PutRateLimitRequest>("PutRateLimit")
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn put_rate_limit_retries_a_retryable_failure() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_without_namespace(&engine);
    engine.fail_next(
        "PutRateLimit",
        hatchet_client::tonic::Status::unavailable("try again"),
    );

    client
        .rate_limits()
        .put("k", 1, RateLimitDuration::Second)
        .await
        .unwrap();

    assert_eq!(engine.calls_to("PutRateLimit").len(), 2);
}
