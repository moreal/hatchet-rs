//! One request, start to finish: the URL (tenant filled in, path segments
//! percent-encoded, query appended), the bearer header, the attempts the
//! retry policy allows, and what the status code means.

use std::time::{Duration, UNIX_EPOCH};

use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use serde::Serialize;
use serde::de::DeserializeOwned;
use url::Url;

use crate::error::ApiError;
use crate::{Error, Method, Operation, Result, retry};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The query parameter v0.107.0 requires on the run list (and rejects its
/// absence with a `400`) while v0.80.0 does not; sent on every operation
/// that declares it.
const SINCE: &str = "since";

/// The query of one request: only the parameters given a value.
#[derive(Debug, Default)]
pub(crate) struct Query(Vec<(&'static str, String)>);

impl Query {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn push(&mut self, name: &'static str, value: impl ToString) {
        self.0.push((name, value.to_string()));
    }

    pub(crate) fn push_opt(&mut self, name: &'static str, value: Option<impl ToString>) {
        if let Some(value) = value {
            self.push(name, value);
        }
    }

    /// Adds `name=value` once per value: arrays go on the wire as repeated
    /// keys (`statuses=A&statuses=B`), which both supported engines accept.
    pub(crate) fn push_all<T: std::fmt::Display>(
        &mut self,
        name: &'static str,
        values: impl IntoIterator<Item = T>,
    ) {
        for value in values {
            self.push(name, value);
        }
    }

    fn contains(&self, name: &str) -> bool {
        self.0.iter().any(|(key, _)| *key == name)
    }
}

/// Metadata pairs as the list filters take them: `"key:value"`.
pub(crate) fn metadata_pairs<K: AsRef<str>, V: AsRef<str>>(
    pairs: impl IntoIterator<Item = (K, V)>,
) -> impl Iterator<Item = String> {
    pairs
        .into_iter()
        .map(|(key, value)| format!("{}:{}", key.as_ref(), value.as_ref()))
}

/// Everything a request needs besides its arguments.
pub(crate) struct Inner {
    pub(crate) http: reqwest::Client,
    pub(crate) base: Url,
    pub(crate) authorization: HeaderValue,
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) timeout: Duration,
}

impl Inner {
    pub(crate) fn new(resolved: crate::config::Resolved) -> Result<Self> {
        let mut authorization = HeaderValue::from_str(&format!("Bearer {}", resolved.token))
            .map_err(|_| {
                Error::Config(
                    "the API token contains characters that cannot be sent in a header".into(),
                )
            })?;
        authorization.set_sensitive(true);
        let builder = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .user_agent(concat!("hatchet-rest/", env!("CARGO_PKG_VERSION")));
        let builder = crate::tls::configure(
            builder,
            &resolved.server_url,
            resolved.tls_root_ca_file.as_deref(),
        )?;
        let http = builder
            .build()
            .map_err(|e| Error::Config(format!("could not build the HTTP client: {e}")))?;
        Ok(Self {
            http,
            base: resolved.server_url,
            authorization,
            tenant_id: resolved.tenant_id,
            namespace: resolved.namespace,
            timeout: resolved.timeout,
        })
    }

    /// The URL of `operation`: `{tenant}` is this client's tenant, and every
    /// other placeholder takes the next of `args`, in order, as one
    /// percent-encoded path segment.
    pub(crate) fn url(&self, operation: Operation, args: &[&str], query: &Query) -> Result<Url> {
        let route = operation.route();
        let mut url = self.base.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|()| Error::Config("the server URL cannot take a path".into()))?;
            segments.pop_if_empty();
            let mut args = args.iter();
            for segment in route.path.split('/').filter(|segment| !segment.is_empty()) {
                if segment == "{tenant}" {
                    segments.push(&self.tenant_id);
                } else if let Some(name) = segment
                    .strip_prefix('{')
                    .and_then(|rest| rest.strip_suffix('}'))
                {
                    let value = args.next().copied().unwrap_or_default();
                    if value.is_empty() {
                        return Err(Error::InvalidArgument(format!(
                            "{} needs a non-empty `{name}`",
                            route.operation_id
                        )));
                    }
                    segments.push(value);
                } else {
                    segments.push(segment);
                }
            }
            debug_assert!(args.next().is_none(), "more arguments than placeholders");
        }
        if !query.0.is_empty() {
            url.query_pairs_mut()
                .extend_pairs(query.0.iter().map(|(k, v)| (*k, v.as_str())));
        }
        Ok(url)
    }

    /// Sends `operation` with `body` (already JSON) and returns the body of
    /// its 2xx answer. Retries as [`retry`] allows.
    pub(crate) async fn send(
        &self,
        operation: Operation,
        args: &[&str],
        mut query: Query,
        body: Option<Vec<u8>>,
    ) -> Result<Vec<u8>> {
        let route = operation.route();
        if route.query.contains(&SINCE) && !query.contains(SINCE) {
            // "A long time ago": the earliest time every engine accepts.
            query.push(SINCE, crate::time::format_rfc3339(UNIX_EPOCH));
        }
        let url = self.url(operation, args, &query)?;
        let method = match route.method {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
            Method::Patch => reqwest::Method::PATCH,
            Method::Delete => reqwest::Method::DELETE,
        };
        let may_retry = retry::may_retry(route.method, body.is_some());
        let mut retry = 0;
        loop {
            let last = !may_retry || retry + 1 >= retry::MAX_ATTEMPTS;
            let mut request = self
                .http
                .request(method.clone(), url.clone())
                .header(AUTHORIZATION, self.authorization.clone())
                .header(ACCEPT, "application/json")
                .timeout(self.timeout);
            if let Some(body) = &body {
                request = request
                    .header(CONTENT_TYPE, "application/json")
                    .body(body.clone());
            }
            let delay = match request.send().await {
                Err(error) if last => {
                    return Err(Error::Transport {
                        operation,
                        message: error.to_string(),
                        source: Box::new(error),
                    });
                }
                Err(error) => {
                    tracing::debug!(
                        operation = route.operation_id,
                        retry,
                        %error,
                        "retrying a REST call after a transport error"
                    );
                    retry::delay_before(retry, None, None)
                }
                Ok(response) => {
                    let status = response.status().as_u16();
                    if last || !retry::is_retryable_status(status) {
                        let bytes = response.bytes().await.map_err(|error| Error::Transport {
                            operation,
                            message: error.to_string(),
                            source: Box::new(error),
                        })?;
                        classify(operation, status, &bytes)?;
                        return Ok(bytes.to_vec());
                    }
                    let retry_after = response
                        .headers()
                        .get(RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_string);
                    tracing::debug!(
                        operation = route.operation_id,
                        retry,
                        status,
                        "retrying a REST call"
                    );
                    retry::delay_before(retry, Some(status), retry_after.as_deref())
                }
            };
            tokio::time::sleep(delay).await;
            retry += 1;
        }
    }

    /// Sends a bodiless request and decodes the answer. `T = ()` reads an
    /// empty (`204`) answer.
    pub(crate) async fn call<T: DeserializeOwned>(
        &self,
        operation: Operation,
        args: &[&str],
        query: Query,
    ) -> Result<T> {
        let bytes = self.send(operation, args, query, None).await?;
        decode(operation, &bytes)
    }

    /// Sends `operation` with `body` as its JSON body and decodes the
    /// answer; an empty answer reads as `null`.
    pub(crate) async fn call_json<T: DeserializeOwned>(
        &self,
        operation: Operation,
        args: &[&str],
        body: &impl Serialize,
    ) -> Result<T> {
        let body = serde_json::to_vec(body).map_err(|source| Error::Json { operation, source })?;
        let bytes = self.send(operation, args, Query::new(), Some(body)).await?;
        decode(operation, &bytes)
    }

    /// Sends a bodiless request whose success answer carries no body
    /// (`204`), ignoring whatever body a 2xx does carry.
    pub(crate) async fn call_unit(&self, operation: Operation, args: &[&str]) -> Result<()> {
        self.send(operation, args, Query::new(), None).await?;
        Ok(())
    }
}

/// Decodes a 2xx body; an empty one reads as JSON `null`, which is what
/// `()` and `Option<_>` expect.
fn decode<T: DeserializeOwned>(operation: Operation, bytes: &[u8]) -> Result<T> {
    let bytes = if bytes.iter().all(u8::is_ascii_whitespace) {
        b"null".as_slice()
    } else {
        bytes
    };
    serde_json::from_slice(bytes).map_err(|source| Error::Json { operation, source })
}

/// The body `echo` answers an unrouted path with. Both supported engines
/// actually answer those with `403` and `null`, but a proxy or a future
/// engine may not.
const ROUTER_NOT_FOUND: &str = "Not Found";

/// What a status code means — see the table on [`Error`], grounded in
/// Task 0 (a) and (d) of the P9 plan (both supported engines).
pub(crate) fn classify(operation: Operation, status: u16, body: &[u8]) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct ApiErrors {
        #[serde(default)]
        errors: Vec<ApiError>,
    }
    #[derive(serde::Deserialize)]
    struct Message {
        message: String,
    }

    if (200..300).contains(&status) {
        return Ok(());
    }
    let errors = serde_json::from_slice::<ApiErrors>(body)
        .map(|parsed| parsed.errors)
        .unwrap_or_default();
    let message = serde_json::from_slice::<Message>(body)
        .ok()
        .map(|parsed| parsed.message);
    let body = String::from_utf8_lossy(body).into_owned();
    Err(match status {
        401 | 403 => Error::Forbidden {
            operation,
            status,
            body,
        },
        501 => Error::NotSupportedByEngine {
            operation,
            status,
            body,
        },
        _ if !errors.is_empty() => Error::Api {
            operation,
            status,
            errors,
        },
        404 => match message {
            Some(message) if message != ROUTER_NOT_FOUND => Error::NotFound {
                operation,
                message,
                body,
            },
            _ => Error::NotSupportedByEngine {
                operation,
                status,
                body,
            },
        },
        _ => Error::Http {
            operation,
            status,
            body,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RestClient;
    use hatchet_testkit::{MockResponse, MockRest, pin_paused_clock};
    use serde_json::{Value, json};

    /// Bounds a test's await: generous in (possibly paused) tokio time.
    async fn within<F: std::future::Future>(future: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(120), future)
            .await
            .expect("the call finished in time")
    }

    fn client(mock: &MockRest) -> RestClient {
        RestClient::builder().token(mock.token()).build().unwrap()
    }

    fn tenant_path() -> String {
        format!("/api/v1/tenants/{}", MockRest::TENANT_ID)
    }

    #[tokio::test]
    async fn the_url_fills_the_tenant_encodes_segments_and_keeps_only_given_query_values() {
        let mock = MockRest::start().await;
        let rest = client(&mock);
        let mut query = Query::new();
        query.push("limit", 5);
        query.push_opt("search", None::<&str>);
        query.push_opt("offset", Some(0));
        let url = rest
            .inner
            .url(Operation::V1WebhookGet, &["a b/c?d"], &query)
            .unwrap();
        assert_eq!(
            url.as_str(),
            format!(
                "{}/api/v1/stable/tenants/{}/webhooks/a%20b%2Fc%3Fd?limit=5&offset=0",
                mock.base_url(),
                MockRest::TENANT_ID
            )
        );
    }

    #[tokio::test]
    async fn a_server_url_with_a_path_keeps_it_as_a_prefix() {
        let mock = MockRest::start().await;
        let rest = RestClient::builder()
            .token(mock.token())
            .server_url(format!("{}/hatchet/", mock.base_url()))
            .build()
            .unwrap();
        let url = rest
            .inner
            .url(Operation::TenantGet, &[], &Query::new())
            .unwrap();
        assert_eq!(
            url.path(),
            format!("/hatchet/api/v1/tenants/{}", MockRest::TENANT_ID)
        );
    }

    #[tokio::test]
    async fn an_empty_or_missing_path_argument_is_refused_before_sending() {
        let mock = MockRest::start().await;
        let rest = client(&mock);
        for args in [&[""][..], &[][..]] {
            let err = within(
                rest.inner
                    .call::<Value>(Operation::WorkerGet, args, Query::new()),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
        }
        assert!(mock.requests().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_post_is_sent_once_even_on_503_while_a_get_is_retried() {
        let _pin = pin_paused_clock();
        let mock = MockRest::start().await;
        let tenant = MockRest::TENANT_ID;
        mock.respond(
            "POST",
            &format!("/api/v1/stable/tenants/{tenant}/tasks/cancel"),
            MockResponse::empty(503),
        );
        mock.respond("GET", &tenant_path(), MockResponse::empty(503));
        mock.respond(
            "GET",
            &tenant_path(),
            MockResponse::json(200, json!({"x": 1})),
        );
        let rest = client(&mock);

        let body = serde_json::to_vec(&json!({"externalIds": []})).unwrap();
        let err = within(
            rest.inner
                .send(Operation::V1TaskCancel, &[], Query::new(), Some(body)),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Http { status: 503, .. }), "{err:?}");
        assert_eq!(mock.requests().len(), 1, "the POST went out exactly once");
        assert_eq!(
            mock.requests()[0].header("content-type"),
            Some("application/json")
        );
        assert_eq!(mock.requests()[0].json(), json!({"externalIds": []}));

        // The control, in the same test: the same status on a GET is retried.
        let value: Value = within(rest.inner.call(Operation::TenantGet, &[], Query::new()))
            .await
            .unwrap();
        assert_eq!(value, json!({"x": 1}));
        let gets = mock
            .requests()
            .into_iter()
            .filter(|r| r.method == "GET")
            .count();
        assert_eq!(gets, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_bodiless_post_is_not_retried_either() {
        let _pin = pin_paused_clock();
        let mock = MockRest::start().await;
        mock.respond(
            "POST",
            "/api/v1/stable/tasks/t1/restore",
            MockResponse::empty(429),
        );
        let err = within(client(&mock).inner.call::<Value>(
            Operation::V1TaskRestore,
            &["t1"],
            Query::new(),
        ))
        .await
        .unwrap_err();
        assert_eq!(err.status(), Some(429));
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_get_gives_up_after_five_attempts() {
        let _pin = pin_paused_clock();
        let mock = MockRest::start().await;
        mock.respond("GET", &tenant_path(), MockResponse::empty(502));
        let err = within(client(&mock).inner.call::<Value>(
            Operation::TenantGet,
            &[],
            Query::new(),
        ))
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Http { status: 502, .. }), "{err:?}");
        assert_eq!(mock.requests().len(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn a_500_is_not_retried() {
        let _pin = pin_paused_clock();
        let mock = MockRest::start().await;
        mock.respond(
            "GET",
            &tenant_path(),
            MockResponse::json(500, json!({"message": "Internal Server Error"})),
        );
        let err = within(client(&mock).inner.call::<Value>(
            Operation::TenantGet,
            &[],
            Query::new(),
        ))
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Http { status: 500, .. }), "{err:?}");
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_429_without_retry_after_is_retried_with_backoff() {
        // What both engines actually send (Task 0 (h)): no Retry-After.
        let _pin = pin_paused_clock();
        let mock = MockRest::start().await;
        mock.respond(
            "GET",
            &tenant_path(),
            MockResponse::json(429, json!({"message": "rate limited"})),
        );
        mock.respond("GET", &tenant_path(), MockResponse::json(200, json!({})));
        let _: Value = within(
            client(&mock)
                .inner
                .call(Operation::TenantGet, &[], Query::new()),
        )
        .await
        .unwrap();
        assert_eq!(mock.requests().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_429_waits_out_its_retry_after() {
        let _pin = pin_paused_clock();
        let mock = MockRest::start().await;
        mock.respond(
            "GET",
            &tenant_path(),
            MockResponse::empty(429).header("retry-after", "2"),
        );
        mock.respond("GET", &tenant_path(), MockResponse::json(200, json!({})));
        let started = tokio::time::Instant::now();
        let _: Value = within(
            client(&mock)
                .inner
                .call(Operation::TenantGet, &[], Query::new()),
        )
        .await
        .unwrap();
        assert!(
            started.elapsed() >= Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(mock.requests().len(), 2);
    }

    #[tokio::test]
    async fn since_is_always_sent_where_the_operation_declares_it() {
        let mock = MockRest::start().await;
        let path = format!(
            "/api/v1/stable/tenants/{}/workflow-runs",
            MockRest::TENANT_ID
        );
        mock.respond("GET", &path, MockResponse::json(200, json!({"rows": []})));
        let rest = client(&mock);

        let _: Value = within(
            rest.inner
                .call(Operation::V1WorkflowRunList, &[], Query::new()),
        )
        .await
        .unwrap();
        let mut query = Query::new();
        query.push("since", "2026-09-26T00:00:00Z");
        let _: Value = within(rest.inner.call(Operation::V1WorkflowRunList, &[], query))
            .await
            .unwrap();
        // The control: an operation without `since` does not get one.
        let _ = within(
            rest.inner
                .call::<Value>(Operation::TenantGet, &[], Query::new()),
        )
        .await;

        let requests = mock.requests();
        assert_eq!(
            requests[0].query_all("since"),
            ["1970-01-01T00:00:00Z"],
            "defaulted"
        );
        assert_eq!(
            requests[1].query_all("since"),
            ["2026-09-26T00:00:00Z"],
            "the caller's"
        );
        assert!(requests[2].query_all("since").is_empty());
    }

    #[tokio::test]
    async fn a_204_reads_as_unit() {
        let mock = MockRest::start().await;
        let path = format!("/api/v1/tenants/{}/workflows/crons/c1", MockRest::TENANT_ID);
        mock.respond("DELETE", &path, MockResponse::empty(204));
        within(client(&mock).inner.call::<()>(
            Operation::WorkflowCronDelete,
            &["c1"],
            Query::new(),
        ))
        .await
        .unwrap();
        assert_eq!(mock.requests()[0].method, "DELETE");
    }

    #[test]
    fn status_codes_map_to_their_errors() {
        let op = Operation::WorkflowScheduledGet;
        // Raw bodies observed on v0.80.0 and v0.107.0 (Task 0 (a), (d), P2).
        let credentials = br#"{"message":"Please provide valid credentials"}"#;
        let validation = br#"{"errors":[{"description":"workflow not found"}]}"#;
        let not_found = br#"{"message":"not found"}"#;

        assert!(classify(op, 200, b"{}").is_ok());
        assert!(classify(op, 204, b"").is_ok());
        assert!(matches!(
            classify(op, 403, credentials),
            Err(Error::Forbidden { status: 403, .. })
        ));
        assert!(matches!(
            classify(op, 403, b"null"),
            Err(Error::Forbidden { status: 403, .. })
        ));
        assert!(matches!(
            classify(op, 401, b""),
            Err(Error::Forbidden { status: 401, .. })
        ));

        let err = classify(op, 404, not_found).unwrap_err();
        assert!(
            matches!(&err, Error::NotFound { message, .. } if message == "not found"),
            "{err:?}"
        );
        let err = classify(
            op,
            404,
            br#"{"message":"scheduled workflow run not found"}"#,
        )
        .unwrap_err();
        assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
        assert!(
            err.to_string().contains("scheduled workflow run not found"),
            "{err}"
        );

        for body in [
            &br#"{"message":"Not Found"}"#[..],
            b"null",
            b"",
            b"<html>404</html>",
        ] {
            assert!(
                matches!(
                    classify(op, 404, body),
                    Err(Error::NotSupportedByEngine { status: 404, .. })
                ),
                "{}",
                String::from_utf8_lossy(body)
            );
        }
        assert!(matches!(
            classify(op, 501, not_found),
            Err(Error::NotSupportedByEngine { status: 501, .. })
        ));

        let err = classify(op, 400, validation).unwrap_err();
        assert!(
            matches!(&err, Error::Api { status: 400, errors, .. } if errors[0].description == "workflow not found"),
            "{err:?}"
        );
        assert!(err.to_string().contains("workflow not found"), "{err}");
        assert!(matches!(
            classify(op, 400, br#"{"message":"invalid cron workflow id"}"#),
            Err(Error::Http { status: 400, .. })
        ));
        assert!(matches!(
            classify(op, 400, br#"{"errors":[]}"#),
            Err(Error::Http { status: 400, .. })
        ));
        assert!(matches!(
            classify(op, 500, br#"{"message":"Internal Server Error"}"#),
            Err(Error::Http { status: 500, .. })
        ));
    }

    #[test]
    fn an_empty_2xx_body_decodes_as_unit_and_a_wrong_one_is_a_json_error() {
        let op = Operation::TenantGet;
        decode::<()>(op, b"").unwrap();
        assert_eq!(decode::<Option<u8>>(op, b" ").unwrap(), None);
        let err = decode::<u8>(op, b"<html>").unwrap_err();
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
}
