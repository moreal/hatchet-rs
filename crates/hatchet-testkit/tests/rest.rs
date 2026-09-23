//! `MockRest` over a raw socket: what it records and what it answers.
#![cfg(feature = "http")]

use hatchet_testkit::{MockResponse, MockRest};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Sends one request and returns (status, headers block, body).
async fn send(mock: &MockRest, request: &str) -> (u16, String, String) {
    let address = mock.base_url().trim_start_matches("http://").to_string();
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stream.read_to_string(&mut raw),
    )
    .await
    .expect("the mock answers within five seconds")
    .unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, head.to_string(), body.to_string())
}

#[tokio::test]
async fn records_method_path_query_headers_and_body() {
    let mock = MockRest::start().await;
    mock.respond(
        "POST",
        "/api/v1/x",
        MockResponse::json(200, json!({"ok": true})),
    );

    let body = r#"{"a":1}"#;
    let request = format!(
        "POST /api/v1/x?s=A&s=B&since=2026-09-26T00%3A00%3A00Z HTTP/1.1\r\nHost: m\r\n\
         Authorization: Bearer t0k\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let (status, _, answer) = send(&mock, &request).await;
    assert_eq!(status, 200);
    assert_eq!(answer, r#"{"ok":true}"#);

    let seen = mock.wait_for_requests(1).await;
    let request = &seen[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/api/v1/x");
    assert_eq!(request.query_all("s"), ["A", "B"]);
    assert_eq!(request.query_one("since"), Some("2026-09-26T00:00:00Z"));
    assert_eq!(request.header("authorization"), Some("Bearer t0k"));
    assert_eq!(request.json(), json!({"a": 1}));
}

#[tokio::test]
async fn queued_responses_are_served_in_order_and_the_last_one_sticks() {
    let mock = MockRest::start().await;
    mock.respond("GET", "/r", MockResponse::empty(503));
    mock.respond(
        "GET",
        "/r",
        MockResponse::json(200, json!(1)).header("x-n", "last"),
    );

    let get = "GET /r HTTP/1.1\r\nHost: m\r\nConnection: close\r\n\r\n";
    assert_eq!(send(&mock, get).await.0, 503);
    let (status, head, _) = send(&mock, get).await;
    assert_eq!(status, 200);
    assert!(head.to_ascii_lowercase().contains("x-n: last"), "{head}");
    assert_eq!(send(&mock, get).await.0, 200);
}

#[tokio::test]
async fn an_unknown_route_gets_the_router_not_found() {
    let mock = MockRest::start().await;
    let (status, _, body) = send(
        &mock,
        "GET /nope HTTP/1.1\r\nHost: m\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(status, 404);
    assert_eq!(body, r#"{"message":"Not Found"}"#);
}

#[test]
fn the_token_names_the_tenant_and_the_mock_as_server_url() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mock = MockRest::start().await;
        let token = mock.token();
        let payload = token.split('.').nth(1).unwrap();
        use base64::Engine as _;
        let claims: serde_json::Value = serde_json::from_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(payload)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(claims["sub"], MockRest::TENANT_ID);
        assert_eq!(claims["server_url"], mock.base_url());
    });
}

#[tokio::test]
async fn dropping_the_mock_stops_the_server() {
    let mock = MockRest::start().await;
    let address = mock.base_url().trim_start_matches("http://").to_string();
    drop(mock);

    // Give the aborted task's accept loop a moment to actually unwind.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let connected = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        TcpStream::connect(&address),
    )
    .await;
    if let Ok(Ok(_)) = connected {
        panic!("connected to a mock that should have been dropped");
    }
}
