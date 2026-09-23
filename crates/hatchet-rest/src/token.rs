//! Reads the claims this crate needs out of a Hatchet API token: the tenant
//! (`sub`) and the REST base URL (`server_url`). Like the official SDKs it
//! only base64-decodes the payload; the engine verifies the signature.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;

use crate::{Error, Result};

#[derive(Debug, Deserialize)]
pub(crate) struct TokenClaims {
    /// The tenant id.
    pub(crate) sub: Option<String>,
    pub(crate) server_url: Option<String>,
}

pub(crate) fn decode_claims(token: &str) -> Result<TokenClaims> {
    let parts: Vec<&str> = token.split('.').collect();
    let [_, payload, _] = parts.as_slice() else {
        return Err(Error::InvalidToken(format!(
            "expected three dot-separated parts, found {}",
            parts.len()
        )));
    };
    let bytes = URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .map_err(|e| Error::InvalidToken(format!("payload is not base64url: {e}")))?;
    serde_json::from_slice(&bytes)
        .map_err(|e| Error::InvalidToken(format!("payload is not a JSON object of claims: {e}")))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Builds an unsigned JWT-shaped token around `claims`.
    pub(crate) fn token_with(claims: serde_json::Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
        format!("{header}.{payload}.signature")
    }

    #[test]
    fn reads_sub_and_server_url() {
        let claims = decode_claims(&token_with(serde_json::json!({
            "sub": "707d0855-80ab-4e1f-a156-f1c4546cbf52",
            "server_url": "https://hatchet.example.com",
            "grpc_broadcast_address": "grpc.example.com:443",
        })))
        .unwrap();
        assert_eq!(
            claims.sub.as_deref(),
            Some("707d0855-80ab-4e1f-a156-f1c4546cbf52")
        );
        assert_eq!(
            claims.server_url.as_deref(),
            Some("https://hatchet.example.com")
        );
    }

    #[test]
    fn missing_claims_are_none() {
        let claims = decode_claims(&token_with(serde_json::json!({}))).unwrap();
        assert!(claims.sub.is_none() && claims.server_url.is_none());
    }

    #[test]
    fn accepts_padded_base64() {
        let payload = base64::engine::general_purpose::URL_SAFE.encode(r#"{"sub":"t"}"#);
        assert!(payload.ends_with('='), "the test needs a payload that pads");
        assert_eq!(
            decode_claims(&format!("h.{payload}.s"))
                .unwrap()
                .sub
                .as_deref(),
            Some("t")
        );
    }

    #[test]
    fn a_malformed_token_is_an_error_that_does_not_leak_it() {
        let err = decode_claims("only.two").unwrap_err();
        assert!(matches!(err, Error::InvalidToken(_)), "{err:?}");
        let err = decode_claims("aaaa.!!!secret!!!.cccc").unwrap_err();
        assert!(!err.to_string().contains("secret"), "{err}");
    }
}
