//! What the engine sees of a client's compression setting.

use hatchet_client::{Client, TaskBuilder, TlsStrategy};
use hatchet_testkit::MockEngine;

async fn register(client: &Client) {
    let task = TaskBuilder::<(), ()>::new("t").handler(|_ctx, _input| async { Ok(()) });
    let _worker = client.worker("w").register(&task).build().await.unwrap();
}

#[tokio::test]
async fn by_default_requests_are_gzip_encoded() {
    let engine = MockEngine::start().await;
    let client = Client::builder()
        .token(engine.token())
        .host_port(engine.host_port())
        .tls(TlsStrategy::None)
        .build()
        .unwrap();
    register(&client).await;

    let call = &engine.calls_to("PutWorkflow")[0];
    assert_eq!(call.metadata.get("grpc-encoding").unwrap(), "gzip");
}

#[tokio::test]
async fn gzip_off_sends_uncompressed_but_still_accepts_compressed_answers() {
    let engine = MockEngine::start().await;
    let client = Client::builder()
        .token(engine.token())
        .host_port(engine.host_port())
        .tls(TlsStrategy::None)
        .gzip(false)
        .build()
        .unwrap();
    register(&client).await;

    for rpc in ["PutWorkflow", "Register"] {
        let call = &engine.calls_to(rpc)[0];
        assert_eq!(call.metadata.get("grpc-encoding"), None, "{rpc}");
        let accepted = call
            .metadata
            .get("grpc-accept-encoding")
            .expect("the client still advertises what it can read")
            .to_str()
            .unwrap()
            .to_string();
        assert!(accepted.contains("gzip"), "{rpc}: {accepted}");
    }
}
