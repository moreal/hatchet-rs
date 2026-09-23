//! Where the engine is and who is asking: explicit settings win over the
//! `HATCHET_CLIENT_*` environment variables, which win over the claims in
//! the API token — the same order as `hatchet-client` and the official Go
//! SDK (`pkg/client/loader/loader.go:69-98`).

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use url::Url;

use crate::token::decode_claims;
use crate::{Error, RestClient, Result};

const ENV_TOKEN: &str = "HATCHET_CLIENT_TOKEN";
const ENV_SERVER_URL: &str = "HATCHET_CLIENT_SERVER_URL";
const ENV_TENANT_ID: &str = "HATCHET_CLIENT_TENANT_ID";
const ENV_NAMESPACE: &str = "HATCHET_CLIENT_NAMESPACE";
const ENV_TLS_ROOT_CA_FILE: &str = "HATCHET_CLIENT_TLS_ROOT_CA_FILE";
/// Go treats the nil UUID as "no tenant set" (`loader.go:96`).
const NIL_TENANT: &str = "00000000-0000-0000-0000-000000000000";

/// Builds a [`RestClient`]. Anything not set here falls back to the
/// `HATCHET_CLIENT_*` environment variable, then to the token's claims.
/// An environment variable set to the empty string counts as unset.
///
/// | Setting | Variable | Claim |
/// |---|---|---|
/// | [`token`](Self::token) | `HATCHET_CLIENT_TOKEN` | — |
/// | [`server_url`](Self::server_url) | `HATCHET_CLIENT_SERVER_URL` | `server_url` |
/// | [`tenant_id`](Self::tenant_id) | `HATCHET_CLIENT_TENANT_ID` | `sub` |
/// | [`namespace`](Self::namespace) | `HATCHET_CLIENT_NAMESPACE` | — |
/// | [`tls_root_ca_file`](Self::tls_root_ca_file) | `HATCHET_CLIENT_TLS_ROOT_CA_FILE` | — |
///
/// ```no_run
/// # fn example(token: String) -> hatchet_rest::Result<()> {
/// let rest = hatchet_rest::RestClient::builder()
///     .token(token)
///     .server_url("http://localhost:8888")
///     .namespace("dev")
///     .build()?;
/// assert_eq!(rest.workflow_name("Greet"), "dev_greet");
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Default)]
#[must_use = "a builder configures nothing until `build` is called"]
pub struct RestClientBuilder {
    token: Option<String>,
    server_url: Option<String>,
    tenant_id: Option<String>,
    namespace: Option<String>,
    tls_root_ca_file: Option<PathBuf>,
    timeout: Option<Duration>,
}

impl fmt::Debug for RestClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClientBuilder")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("server_url", &self.server_url)
            .field("tenant_id", &self.tenant_id)
            .field("namespace", &self.namespace)
            .field("tls_root_ca_file", &self.tls_root_ca_file)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl RestClientBuilder {
    /// The API token (`HATCHET_CLIENT_TOKEN`).
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// The engine's REST base URL (`HATCHET_CLIENT_SERVER_URL`; falls back
    /// to the token's `server_url`). Its scheme decides between plain HTTP
    /// and TLS; a path in it is kept as a prefix of every request's path.
    pub fn server_url(mut self, server_url: impl Into<String>) -> Self {
        self.server_url = Some(server_url.into());
        self
    }

    /// The tenant (`HATCHET_CLIENT_TENANT_ID`; falls back to the token's
    /// `sub`). The nil UUID counts as unset, as it does in the Go SDK.
    pub fn tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    /// The namespace workflow names are prefixed with
    /// (`HATCHET_CLIENT_NAMESPACE`), normalised to `lowercase_` exactly as
    /// `hatchet-client` does.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    /// A PEM root certificate to trust instead of the compiled-in root
    /// store (`HATCHET_CLIENT_TLS_ROOT_CA_FILE`). Used only for an
    /// `https://` server URL.
    pub fn tls_root_ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls_root_ca_file = Some(path.into());
        self
    }

    /// How long one attempt of a request may take, answer included
    /// (default 30 s, as in the Go SDK). A bodiless `GET` that times out
    /// is retried like any transport error.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Resolves the settings and builds the client.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when there is no token, the server URL is not an
    /// `http`/`https` URL, the build has no TLS for an `https` URL, or the
    /// root CA file cannot be read; [`Error::InvalidToken`] when the token
    /// does not decode, or when the server URL or tenant has neither a
    /// value, a variable, nor the claim it falls back to.
    pub fn build(self) -> Result<RestClient> {
        RestClient::from_resolved(self.resolve(&|key| std::env::var(key).ok())?)
    }

    /// Resolves with an injected environment lookup (tests pass a map).
    pub(crate) fn resolve(self, env: &dyn Fn(&str) -> Option<String>) -> Result<Resolved> {
        let env = |key: &str| env(key).filter(|value| !value.is_empty());
        let token = self.token.or_else(|| env(ENV_TOKEN)).ok_or_else(|| {
            Error::Config(format!(
                "an API token is required; set {ENV_TOKEN} or call `.token(..)`"
            ))
        })?;
        let claims = decode_claims(&token)?;
        let missing = |claim: &str, variable: &str| {
            Error::InvalidToken(format!("the token has no `{claim}` claim; set {variable}"))
        };

        let server_url = self
            .server_url
            .or_else(|| env(ENV_SERVER_URL))
            .or(claims.server_url)
            .ok_or_else(|| missing("server_url", ENV_SERVER_URL))?;
        let server_url = Url::parse(&server_url)
            .ok()
            .filter(|url| matches!(url.scheme(), "http" | "https") && !url.cannot_be_a_base())
            .ok_or_else(|| {
                Error::Config(format!(
                    "the server URL {server_url:?} is not an http:// or https:// URL"
                ))
            })?;

        let tenant_id = self
            .tenant_id
            .or_else(|| env(ENV_TENANT_ID))
            .filter(|tenant| tenant != NIL_TENANT)
            .or(claims.sub)
            .ok_or_else(|| missing("sub", ENV_TENANT_ID))?;

        let namespace = self
            .namespace
            .or_else(|| env(ENV_NAMESPACE))
            .unwrap_or_default();
        Ok(Resolved {
            token,
            server_url,
            tenant_id,
            namespace: normalize_namespace(&namespace),
            tls_root_ca_file: self
                .tls_root_ca_file
                .or_else(|| env(ENV_TLS_ROOT_CA_FILE).map(PathBuf::from)),
            timeout: self.timeout.unwrap_or(crate::retry::ATTEMPT_TIMEOUT),
        })
    }
}

/// The settings after resolution.
pub(crate) struct Resolved {
    pub(crate) token: String,
    pub(crate) server_url: Url,
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) tls_root_ca_file: Option<PathBuf>,
    pub(crate) timeout: Duration,
}

impl fmt::Debug for Resolved {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Resolved")
            .field("token", &"<redacted>")
            .field("server_url", &self.server_url.as_str())
            .field("tenant_id", &self.tenant_id)
            .field("namespace", &self.namespace)
            .field("tls_root_ca_file", &self.tls_root_ca_file)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// `"Dev"` → `"dev_"`; empty stays empty. Same rule as `hatchet-client`'s
/// `config::namespace::normalize`.
pub(crate) fn normalize_namespace(namespace: &str) -> String {
    if namespace.is_empty() {
        return String::new();
    }
    let lower = namespace.to_lowercase();
    if lower.ends_with('_') {
        lower
    } else {
        format!("{lower}_")
    }
}

/// The workflow name the engine knows: lowercased, then prefixed with the
/// namespace unless it already carries it — `hatchet-client`'s
/// `declare::wire_name`, which every registered workflow goes through.
pub(crate) fn workflow_name(namespace: &str, name: &str) -> String {
    let lower = name.to_lowercase();
    if namespace.is_empty() || lower.starts_with(namespace) {
        lower
    } else {
        format!("{namespace}{lower}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::token::tests::token_with;
    use serde_json::json;

    fn full_token() -> String {
        token_with(json!({"sub": "tenant-from-token", "server_url": "https://from-token.example"}))
    }

    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key| pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone())
    }

    #[test]
    fn the_token_s_claims_are_the_last_resort() {
        let resolved = RestClientBuilder::default()
            .token(full_token())
            .resolve(&env_of(&[]))
            .unwrap();
        assert_eq!(resolved.server_url.as_str(), "https://from-token.example/");
        assert_eq!(resolved.tenant_id, "tenant-from-token");
        assert_eq!(resolved.namespace, "");
        assert_eq!(resolved.tls_root_ca_file, None);
        assert_eq!(resolved.timeout, crate::retry::ATTEMPT_TIMEOUT);
    }

    #[test]
    fn the_environment_beats_the_token_and_explicit_beats_both() {
        let env = env_of(&[
            (ENV_TOKEN, &full_token()),
            (ENV_SERVER_URL, "http://from-env:8888"),
            (ENV_TENANT_ID, "tenant-from-env"),
            (ENV_NAMESPACE, "Env"),
            (ENV_TLS_ROOT_CA_FILE, "/env/ca.pem"),
        ]);
        let from_env = RestClientBuilder::default().resolve(&env).unwrap();
        assert_eq!(from_env.token, full_token());
        assert_eq!(from_env.server_url.as_str(), "http://from-env:8888/");
        assert_eq!(from_env.tenant_id, "tenant-from-env");
        assert_eq!(from_env.namespace, "env_");
        assert_eq!(
            from_env.tls_root_ca_file,
            Some(PathBuf::from("/env/ca.pem"))
        );

        let explicit_token = token_with(json!({"sub": "other", "server_url": "http://other"}));
        let explicit = RestClientBuilder::default()
            .token(explicit_token.clone())
            .server_url("http://explicit:1")
            .tenant_id("tenant-explicit")
            .namespace("Mine")
            .tls_root_ca_file("/explicit/ca.pem")
            .timeout(Duration::from_secs(3))
            .resolve(&env)
            .unwrap();
        assert_eq!(explicit.token, explicit_token);
        assert_eq!(explicit.server_url.as_str(), "http://explicit:1/");
        assert_eq!(explicit.tenant_id, "tenant-explicit");
        assert_eq!(explicit.namespace, "mine_");
        assert_eq!(
            explicit.tls_root_ca_file,
            Some(PathBuf::from("/explicit/ca.pem"))
        );
        assert_eq!(explicit.timeout, Duration::from_secs(3));
    }

    #[test]
    fn an_empty_variable_and_the_nil_tenant_count_as_unset() {
        let env = env_of(&[(ENV_SERVER_URL, ""), (ENV_TENANT_ID, NIL_TENANT)]);
        let resolved = RestClientBuilder::default()
            .token(full_token())
            .resolve(&env)
            .unwrap();
        assert_eq!(resolved.server_url.as_str(), "https://from-token.example/");
        assert_eq!(resolved.tenant_id, "tenant-from-token");
    }

    #[test]
    fn a_missing_server_url_names_the_variable_to_set() {
        let token = token_with(json!({"sub": "t"}));
        let err = RestClientBuilder::default()
            .token(token)
            .resolve(&env_of(&[]))
            .unwrap_err();
        assert!(matches!(err, Error::InvalidToken(_)), "{err:?}");
        assert!(err.to_string().contains(ENV_SERVER_URL), "{err}");
    }

    #[test]
    fn a_missing_tenant_names_the_variable_to_set() {
        let token = token_with(json!({"server_url": "http://x"}));
        let err = RestClientBuilder::default()
            .token(token)
            .resolve(&env_of(&[]))
            .unwrap_err();
        assert!(matches!(err, Error::InvalidToken(_)), "{err:?}");
        assert!(err.to_string().contains(ENV_TENANT_ID), "{err}");
    }

    #[test]
    fn no_token_is_a_config_error() {
        let err = RestClientBuilder::default()
            .resolve(&env_of(&[]))
            .unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(err.to_string().contains(ENV_TOKEN), "{err}");
    }

    #[test]
    fn only_http_and_https_server_urls_are_accepted() {
        for bad in ["localhost:8888", "grpc://x:7077", "mailto:a@b", "not a url"] {
            let err = RestClientBuilder::default()
                .token(full_token())
                .server_url(bad)
                .resolve(&env_of(&[]))
                .unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{bad}: {err:?}");
        }
    }

    #[test]
    fn workflow_names_follow_hatchet_client_s_rule() {
        assert_eq!(workflow_name("", "Greet"), "greet");
        assert_eq!(workflow_name("dev_", "Greet"), "dev_greet");
        assert_eq!(workflow_name("dev_", "DEV_Greet"), "dev_greet");
        assert_eq!(normalize_namespace("Dev"), "dev_");
        assert_eq!(normalize_namespace("dev_"), "dev_");
        assert_eq!(normalize_namespace(""), "");
    }

    #[test]
    fn the_builder_s_debug_hides_the_token() {
        let debug = format!(
            "{:?}",
            RestClientBuilder::default().token("secret.token.value")
        );
        assert!(!debug.contains("secret"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
    }
}
