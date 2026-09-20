//! The engine version check over a real gRPC round trip.

use hatchet_client::{Client, Error, MIN_ENGINE_VERSION, TlsStrategy};
use hatchet_testkit::MockEngine;

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .tls(TlsStrategy::None)
        .build()
        .unwrap()
}

#[tokio::test]
async fn a_supported_engine_passes_the_check() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    assert_eq!(client.engine_version().await.unwrap(), "v0.107.0");
    client.check_engine_version().await.unwrap();
}

#[tokio::test]
async fn an_engine_older_than_the_minimum_is_rejected_by_name() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.79.9");

    let error = client_for(&engine)
        .check_engine_version()
        .await
        .unwrap_err();

    let Error::UnsupportedEngine { found, minimum } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(found, "v0.79.9");
    assert_eq!(minimum, MIN_ENGINE_VERSION);
}

#[tokio::test]
async fn the_token_claims_are_enough_to_find_the_engine() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    assert_eq!(client.config().host_port(), engine.host_port());
    assert_eq!(client.config().tenant_id(), MockEngine::TENANT_ID);
}

#[tokio::test]
async fn every_call_carries_the_bearer_token() {
    let engine = MockEngine::start().await;
    client_for(&engine).engine_version().await.unwrap();

    let calls = engine.calls_to("GetVersion");
    let authorization = calls[0]
        .metadata
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(authorization, format!("Bearer {}", engine.token()));
}

#[tokio::test]
async fn calls_negotiate_gzip() {
    let engine = MockEngine::start().await;
    client_for(&engine).engine_version().await.unwrap();

    let metadata = &engine.calls_to("GetVersion")[0].metadata;
    assert_eq!(metadata.get("grpc-encoding").unwrap(), "gzip");
    let accepted = metadata
        .get("grpc-accept-encoding")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(accepted.contains("gzip"), "{accepted}");
}

#[tokio::test(start_paused = true)]
async fn a_transient_failure_is_retried_transparently() {
    // The clock is paused so the backoff between the two attempts costs no
    // real time; the pin is what keeps it from also jumping over the round
    // trips and firing the 30-second per-attempt deadline, which would show up
    // here as a third call.
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    engine.fail_next(
        "GetVersion",
        hatchet_client::tonic::Status::unavailable("restarting"),
    );

    client_for(&engine).check_engine_version().await.unwrap();

    assert_eq!(engine.calls_to("GetVersion").len(), 2);
}

#[tokio::test]
async fn a_permanent_failure_is_not_retried() {
    let engine = MockEngine::start().await;
    engine.fail_next(
        "GetVersion",
        hatchet_client::tonic::Status::unauthenticated("bad token"),
    );

    let error = client_for(&engine)
        .check_engine_version()
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        Error::Grpc(status) if status.code() == hatchet_client::tonic::Code::Unauthenticated
    ));
    assert_eq!(engine.calls_to("GetVersion").len(), 1);
}
