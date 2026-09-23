//! TLS for the HTTP client, assembled from the same cargo features as
//! `hatchet-client`'s: a crypto provider (`tls-ring`/`tls-aws-lc`) and a
//! root store (`tls-native-roots`/`tls-webpki-roots`), or a root CA file.

#[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
use std::path::Path;

use url::Url;

use crate::{Error, Result};

/// Applies TLS settings to `builder` for `server_url`.
#[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
pub(crate) fn configure(
    builder: reqwest::ClientBuilder,
    server_url: &Url,
    root_ca_file: Option<&Path>,
) -> Result<reqwest::ClientBuilder> {
    // reqwest builds its rustls config even for plain http://, and without
    // ring it takes the process's default provider — or panics.
    #[cfg(all(feature = "tls-aws-lc", not(feature = "tls-ring")))]
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // Losing a race to another thread installing one is fine.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }

    if server_url.scheme() != "https" {
        return Ok(builder);
    }
    match root_ca_file {
        Some(path) => {
            let pem = std::fs::read(path)
                .map_err(|e| Error::Config(format!("reading {}: {e}", path.display())))?;
            let certificate = reqwest::Certificate::from_pem(&pem).map_err(|e| {
                Error::Config(format!("{} is not a PEM certificate: {e}", path.display()))
            })?;
            // The file replaces the compiled-in roots, as it does in
            // hatchet-client.
            Ok(builder
                .tls_built_in_root_certs(false)
                .add_root_certificate(certificate))
        }
        None if cfg!(any(
            feature = "tls-native-roots",
            feature = "tls-webpki-roots"
        )) =>
        {
            Ok(builder)
        }
        None => Err(Error::Config(
            "this hatchet-rest was built without a TLS root store; enable the \
             `tls-native-roots` or `tls-webpki-roots` feature, or set \
             HATCHET_CLIENT_TLS_ROOT_CA_FILE"
                .to_string(),
        )),
    }
}

/// Without a crypto provider only plain `http://` works.
#[cfg(not(any(feature = "tls-ring", feature = "tls-aws-lc")))]
pub(crate) fn configure(
    builder: reqwest::ClientBuilder,
    server_url: &Url,
    _root_ca_file: Option<&std::path::Path>,
) -> Result<reqwest::ClientBuilder> {
    if server_url.scheme() == "https" {
        return Err(Error::Config(
            "this hatchet-rest was built without a TLS feature; enable `tls-ring` or \
             `tls-aws-lc`, or use an http:// server URL"
                .to_string(),
        ));
    }
    Ok(builder)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_http_needs_nothing() {
        let url = Url::parse("http://localhost:8888").unwrap();
        assert!(configure(reqwest::Client::builder(), &url, None).is_ok());
    }

    #[cfg(not(any(feature = "tls-ring", feature = "tls-aws-lc")))]
    #[test]
    fn https_without_a_provider_names_the_features() {
        let url = Url::parse("https://engine.example").unwrap();
        let err = configure(reqwest::Client::builder(), &url, None).unwrap_err();
        assert!(err.to_string().contains("tls-ring"), "{err}");
    }

    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    #[test]
    fn an_unreadable_root_ca_file_is_named() {
        let url = Url::parse("https://engine.example").unwrap();
        let path = Path::new("/definitely/not/here.pem");
        let err = configure(reqwest::Client::builder(), &url, Some(path)).unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(
            err.to_string().contains("/definitely/not/here.pem"),
            "{err}"
        );
    }

    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    #[test]
    fn a_root_ca_file_is_not_read_for_plain_http() {
        let url = Url::parse("http://engine.example").unwrap();
        let path = Path::new("/definitely/not/here.pem");
        assert!(configure(reqwest::Client::builder(), &url, Some(path)).is_ok());
    }
}
