//! A fake of the engine's REST API, for testing `hatchet-rest` over a real
//! HTTP connection.
//!
//! Like `MockEngine` it is a wire double, not an engine. It models no
//! resources and no routing rules: it is a table from `(method, path)` to
//! canned responses, and a log of what it was sent.
//!
//! - **The query plays no part in matching.** `GET /a?x=1` and `GET /a`
//!   get the same answer; assert on [`RecordedRequest::query`] instead.
//! - **No ids are invented.** A response is exactly the JSON a test gave
//!   [`MockRest::respond`] — assert on what the client *sent*, and on how
//!   it read the answer, never on an id this mock "created".
//! - **An unscripted route gets Echo's router `404`** (`{"message":"Not
//!   Found"}`) — the case `hatchet-rest` reports as `NotSupportedByEngine`.
//!   A real `hatchet-lite` behind its auth middleware answers an unknown
//!   path with `403` instead; script that explicitly when a test needs it.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::Notify;

use crate::WAIT_TIMEOUT;

/// What [`MockRest`] answers one request with.
#[derive(Clone, Debug)]
pub struct MockResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl MockResponse {
    /// `status` with `body` as JSON.
    pub fn json(status: u16, body: serde_json::Value) -> Self {
        Self {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body: body.to_string().into_bytes(),
        }
    }

    /// `status` with no body (e.g. `204`).
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// `status` with a plain-text body.
    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            headers: vec![("content-type".into(), "text/plain".into())],
            body: body.into().into_bytes(),
        }
    }

    /// Adds a response header.
    #[must_use]
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
}

/// One request [`MockRest`] received.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct RecordedRequest {
    /// `GET`, `POST`, …
    pub method: String,
    /// The path as received (still percent-encoded), without the query.
    pub path: String,
    /// The query, decoded, in order, repeated keys kept.
    pub query: Vec<(String, String)>,
    /// The headers, names lower-cased.
    pub headers: Vec<(String, String)>,
    /// The raw body.
    pub body: Vec<u8>,
}

impl RecordedRequest {
    /// The first value of header `name` (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }

    /// Every value of query parameter `name`, in order.
    pub fn query_all(&self, name: &str) -> Vec<&str> {
        self.query
            .iter()
            .filter(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
            .collect()
    }

    /// The only value of query parameter `name`.
    ///
    /// # Panics
    ///
    /// If it was sent more than once.
    pub fn query_one(&self, name: &str) -> Option<&str> {
        let all = self.query_all(name);
        assert!(
            all.len() <= 1,
            "query parameter {name} was sent {} times",
            all.len()
        );
        all.first().copied()
    }

    /// The body as JSON.
    ///
    /// # Panics
    ///
    /// If the body is not JSON.
    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "the request body is not JSON ({e}): {:?}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

#[derive(Default)]
struct State {
    routes: HashMap<(String, String), Vec<MockResponse>>,
    requests: Vec<RecordedRequest>,
}

/// A fake REST API on `127.0.0.1`, served until dropped. See the module
/// documentation for what it does not model.
pub struct MockRest {
    address: SocketAddr,
    state: Arc<Mutex<State>>,
    arrived: Arc<Notify>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for MockRest {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl MockRest {
    /// The tenant every token this mock issues belongs to (the same one
    /// `hatchet-lite` seeds).
    pub const TENANT_ID: &'static str = "707d0855-80ab-4e1f-a156-f1c4546cbf52";

    /// Binds `127.0.0.1:0` and starts serving.
    ///
    /// # Panics
    ///
    /// If no local port can be bound, or outside a tokio runtime.
    pub async fn start() -> MockRest {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local port");
        let address = listener.local_addr().expect("a bound address");
        let state = Arc::new(Mutex::new(State::default()));
        let arrived = Arc::new(Notify::new());
        let server = tokio::spawn(serve(listener, state.clone(), arrived.clone()));
        MockRest {
            address,
            state,
            arrived,
            server,
        }
    }

    /// `http://127.0.0.1:<port>`.
    pub fn base_url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// An unsigned JWT with `sub` = [`TENANT_ID`](Self::TENANT_ID) and
    /// `server_url` = [`base_url`](Self::base_url).
    pub fn token(&self) -> String {
        let claims = serde_json::json!({
            "sub": Self::TENANT_ID,
            "server_url": self.base_url(),
        });
        let header = URL_SAFE_NO_PAD.encode("{}");
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
        format!("{header}.{payload}.signature")
    }

    /// Queues `response` for `method path` (the path without a query).
    /// Queued responses are served in order, and the last one keeps being
    /// served once it is the only one left.
    ///
    /// Queuing more than one response is how to script a retry sequence,
    /// e.g. `respond("GET", "/r", empty(503))` followed by
    /// `respond("GET", "/r", json(200, ...))`.
    pub fn respond(&self, method: &str, path: &str, response: MockResponse) {
        self.lock()
            .routes
            .entry((method.to_string(), path.to_string()))
            .or_default()
            .push(response);
    }

    /// Every request so far, in arrival order.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.lock().requests.clone()
    }

    /// Waits until at least `count` requests have arrived and returns them.
    ///
    /// # Panics
    ///
    /// If that has not happened within five seconds of real time.
    pub async fn wait_for_requests(&self, count: usize) -> Vec<RecordedRequest> {
        let started = Instant::now();
        loop {
            let arrived = self.arrived.notified();
            tokio::pin!(arrived);
            arrived.as_mut().enable();
            let requests = self.requests();
            if requests.len() >= count {
                return requests;
            }
            if started.elapsed() >= WAIT_TIMEOUT {
                let seen: Vec<String> = requests
                    .iter()
                    .map(|r| format!("{} {}", r.method, r.path))
                    .collect();
                panic!("timed out waiting for {count} request(s); got {seen:?}");
            }
            // Bounded so a paused clock cannot hold this wait forever.
            let _ = tokio::time::timeout(WAIT_TIMEOUT, arrived).await;
            tokio::task::yield_now().await;
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

async fn serve(listener: TcpListener, state: Arc<Mutex<State>>, arrived: Arc<Notify>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let state = state.clone();
        let arrived = arrived.clone();
        tokio::spawn(async move {
            let service =
                service_fn(move |request| answer(request, state.clone(), arrived.clone()));
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

async fn answer(
    request: Request<Incoming>,
    state: Arc<Mutex<State>>,
    arrived: Arc<Notify>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = request.method().as_str().to_string();
    let path = request.uri().path().to_string();
    let query = request
        .uri()
        .query()
        .map(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default();
    let headers = request
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            )
        })
        .collect();
    let body = request
        .into_body()
        .collect()
        .await
        .map(|collected| collected.to_bytes().to_vec())
        .unwrap_or_default();

    let response = {
        let mut state = state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.requests.push(RecordedRequest {
            method: method.clone(),
            path: path.clone(),
            query,
            headers,
            body,
        });
        match state.routes.get_mut(&(method, path)) {
            Some(queue) if queue.len() > 1 => queue.remove(0),
            Some(queue) if !queue.is_empty() => queue[0].clone(),
            _ => MockResponse::json(404, serde_json::json!({"message": "Not Found"})),
        }
    };
    arrived.notify_waiters();

    let mut builder = Response::builder().status(response.status);
    for (name, value) in &response.headers {
        builder = builder.header(name, value);
    }
    Ok(builder
        .body(Full::new(Bytes::from(response.body)))
        .expect("a canned response is a valid HTTP response"))
}
