//! The gRPC channel: TLS, keepalive, and the bearer-token interceptor.

use std::path::Path;
use std::time::Duration;

use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use crate::config::strip_scheme;
use crate::{ClientConfig, Error, Result, TlsStrategy};

const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long [`connect`] waits for the initial TCP/TLS handshake before giving
/// up. Without this, connecting to an address that never answers (a stalled
/// network, a routable-but-silent host) could hang indefinitely.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Every generated client is built over this service.
pub(crate) type GrpcService = InterceptedService<Channel, AuthInterceptor>;

/// Adds `authorization: Bearer <token>` to every call.
///
/// `Debug` is safe: the header value is marked sensitive, so its `Debug`
/// impl prints `Sensitive` instead of the token.
#[derive(Clone, Debug)]
pub(crate) struct AuthInterceptor {
    header: MetadataValue<Ascii>,
}

impl AuthInterceptor {
    pub(crate) fn new(token: &str) -> Result<Self> {
        let mut header: MetadataValue<Ascii> = format!("Bearer {token}").parse().map_err(|_| {
            Error::Config(
                "the API token contains characters that cannot be sent in a header".to_string(),
            )
        })?;
        header.set_sensitive(true);
        Ok(Self { header })
    }
}

impl tonic::service::Interceptor for AuthInterceptor {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> std::result::Result<tonic::Request<()>, tonic::Status> {
        request
            .metadata_mut()
            .insert("authorization", self.header.clone());
        Ok(request)
    }
}

/// Builds the lazily-connecting channel. Must be called inside a tokio runtime.
pub(crate) fn connect(config: &ClientConfig) -> Result<GrpcService> {
    let transport_error = |source| Error::Transport {
        address: config.host_port().to_string(),
        source,
    };

    warn_on_scheme_mismatch(config);

    let mut endpoint = Endpoint::from_shared(endpoint_uri(config))
        .map_err(transport_error)?
        .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
        .keep_alive_timeout(KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .connect_timeout(CONNECT_TIMEOUT);
    if let Some(tls) = tls_config(config)? {
        endpoint = endpoint.tls_config(tls).map_err(transport_error)?;
    }

    let interceptor = AuthInterceptor::new(config.token())?;
    Ok(InterceptedService::new(
        endpoint.connect_lazy(),
        interceptor,
    ))
}

fn endpoint_uri(config: &ClientConfig) -> String {
    let authority = strip_scheme(config.host_port());
    let scheme = match config.tls_strategy() {
        TlsStrategy::None => "http",
        TlsStrategy::Tls | TlsStrategy::Mtls => "https",
    };
    format!("{scheme}://{authority}")
}

/// Warns (without ever including the token) when `host_port` carries an
/// explicit scheme that contradicts the resolved TLS strategy, since that
/// scheme is silently overridden by [`endpoint_uri`].
fn warn_on_scheme_mismatch(config: &ClientConfig) {
    let host_port = config.host_port();
    let Some((scheme, _)) = host_port.split_once("://") else {
        return;
    };
    let contradicts = match config.tls_strategy() {
        TlsStrategy::None => scheme.eq_ignore_ascii_case("https"),
        TlsStrategy::Tls | TlsStrategy::Mtls => scheme.eq_ignore_ascii_case("http"),
    };
    if contradicts {
        tracing::warn!(
            scheme,
            tls_strategy = ?config.tls_strategy(),
            "host_port's scheme contradicts the TLS strategy; the scheme is ignored"
        );
    }
}

fn tls_config(config: &ClientConfig) -> Result<Option<ClientTlsConfig>> {
    if config.tls_strategy() == TlsStrategy::None {
        return Ok(None);
    }

    let mut tls = ClientTlsConfig::new().domain_name(config.tls_server_name());
    tls = match config.tls_root_ca_file() {
        Some(path) => tls.ca_certificate(Certificate::from_pem(read(path)?)),
        None => tls.with_native_roots(),
    };

    if config.tls_strategy() == TlsStrategy::Mtls {
        let (Some(cert), Some(key)) = (config.tls_cert_file(), config.tls_key_file()) else {
            return Err(Error::Config(
                "mTLS needs a client certificate and key; set HATCHET_CLIENT_TLS_CERT_FILE and HATCHET_CLIENT_TLS_KEY_FILE".to_string(),
            ));
        };
        tls = tls.identity(Identity::from_pem(read(cert)?, read(key)?));
    }
    Ok(Some(tls))
}

fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| Error::Config(format!("reading {}: {e}", path.display())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TlsStrategy;
    use tonic::service::Interceptor;

    /// `{"sub":"t","server_url":"http://localhost:8888","grpc_broadcast_address":"localhost:7077"}`
    const TOKEN: &str = "e30.eyJzdWIiOiJ0Iiwic2VydmVyX3VybCI6Imh0dHA6Ly9sb2NhbGhvc3Q6ODg4OCIsImdycGNfYnJvYWRjYXN0X2FkZHJlc3MiOiJsb2NhbGhvc3Q6NzA3NyJ9.sig";

    fn config(strategy: TlsStrategy) -> crate::ClientBuilder {
        ClientConfig::builder().token(TOKEN).tls(strategy)
    }

    fn resolve(builder: crate::ClientBuilder) -> ClientConfig {
        builder.resolve(&|_| None).unwrap()
    }

    #[test]
    fn interceptor_adds_the_bearer_token() {
        let mut interceptor = AuthInterceptor::new("abc.def.ghi").unwrap();
        let request = interceptor.call(tonic::Request::new(())).unwrap();
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer abc.def.ghi"
        );
    }

    #[test]
    fn a_token_that_cannot_be_a_header_is_a_config_error_without_the_token() {
        let err = AuthInterceptor::new("bad\ntoken").unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(!err.to_string().contains("bad"), "{err}");
    }

    #[test]
    fn scheme_follows_the_tls_strategy() {
        assert_eq!(
            endpoint_uri(&resolve(config(TlsStrategy::None))),
            "http://localhost:7077"
        );
        assert_eq!(
            endpoint_uri(&resolve(config(TlsStrategy::Tls))),
            "https://localhost:7077"
        );
        assert_eq!(
            endpoint_uri(&resolve(config(TlsStrategy::Mtls))),
            "https://localhost:7077"
        );
    }

    #[test]
    fn an_explicit_scheme_in_host_port_is_replaced() {
        let config = resolve(config(TlsStrategy::None).host_port("https://engine:7077"));
        assert_eq!(endpoint_uri(&config), "http://engine:7077");
    }

    #[test]
    fn no_tls_config_for_plaintext() {
        assert!(
            tls_config(&resolve(config(TlsStrategy::None)))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn tls_uses_system_roots_when_no_ca_is_given() {
        let tls = tls_config(&resolve(config(TlsStrategy::Tls)))
            .unwrap()
            .unwrap();
        let debug = format!("{tls:?}");
        assert!(debug.contains("with_native_roots: true"), "{debug}");
        assert!(debug.contains(r#"domain: Some("localhost")"#), "{debug}");
    }

    #[test]
    fn mtls_without_a_client_certificate_is_a_config_error() {
        let err = tls_config(&resolve(config(TlsStrategy::Mtls))).unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(
            err.to_string().contains("HATCHET_CLIENT_TLS_CERT_FILE"),
            "{err}"
        );
    }

    #[test]
    fn an_unreadable_ca_file_is_a_config_error_naming_the_file() {
        let config = resolve(config(TlsStrategy::Tls).tls_root_ca_file("/nonexistent/ca.pem"));
        let err = tls_config(&config).unwrap_err();
        assert!(err.to_string().contains("/nonexistent/ca.pem"), "{err}");
    }

    #[tokio::test]
    async fn connect_is_lazy_and_succeeds_without_an_engine() {
        connect(&resolve(config(TlsStrategy::None))).unwrap();
    }
}
