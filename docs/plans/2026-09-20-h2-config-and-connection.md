# H2 설정과 연결 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `hatchet-client`에 설정 해석(토큰 클레임·환경변수·명시 설정·네임스페이스·TLS 전략), 재시도·백오프·스트림 오류 분류 순수 함수, tonic 채널(TLS·keepalive·gzip·Bearer 인증), `GetVersion` 최소 버전 확인을 만든다.

**Architecture:** 설정은 단일 빌더 `ClientBuilder`가 "명시 > 환경변수 > 토큰 클레임" 순으로 해석해 불변 `ClientConfig`를 만든다. 환경변수 조회는 클로저로 주입해 테스트가 프로세스 환경을 건드리지 않는다. `retry`는 부작용 없는 함수(상한 계산·full jitter·코드 분류)와 그것을 조합한 `unary()` 재시도 도우미로 나눈다. `Client`는 `connect_lazy` 채널 하나와 인증 인터셉터를 공유하고, 서비스별 생성 클라이언트를 gzip 설정과 함께 만들어 준다.

**Tech Stack:** tokio 1, tonic 0.14 (`channel`, `gzip`, `tls-ring`, `tls-native-roots`), thiserror 2, serde/serde_json 1, base64 0.22, rand 0.9, tracing 0.1.

**Spec:** `docs/2026-09-19-hatchet-rs-design.md` §4, §5.1, §5.2, §5.4. 단계 정의: `docs/2026-09-19-hatchet-rs-mvp.md` H2.

**사전 검증(컨트롤러 스파이크):** 아래 `transport.rs`의 tonic API(`Endpoint::from_shared`, `http2_keep_alive_interval`, `keep_alive_timeout`, `keep_alive_while_idle`, `ClientTlsConfig::{with_native_roots, domain_name, ca_certificate, identity}`, `connect_lazy`, `InterceptedService`, `send_compressed/accept_compressed(CompressionEncoding::Gzip)`)는 tonic 0.14.6에서 컴파일됨. rand 0.9의 `StdRng::seed_from_u64`, `Rng::random_range(0..=n)` 컴파일됨.

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. 의존성 버전은 루트 `[workspace.dependencies]`에 한 번만 선언.
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다.** 참고는 공식 Hatchet v0.107.0(Go·Python·TypeScript SDK)만. 공식 SDK도 코드를 옮겨 적지 말고 동작만 맞춘다.
- 와이어 동작은 설계 §5: 토큰은 서명 검증 없이 payload만 디코딩; 우선순위 명시 > 환경변수 > 클레임; 네임스페이스는 소문자 + `_`; 모든 호출에 `authorization: Bearer <token>`; keepalive 10초 / timeout 60초 / 유휴 중 ping; gzip 송수신; 단항 재시도는 `ResourceExhausted·DeadlineExceeded·Internal·Unavailable`에 최대 5회 시도·시도당 30초·full jitter `5s·2ⁿ` 상한 80초; 스트림 백오프 full jitter `1s·2ⁿ` 상한 30초; 최소 엔진 v0.80.0.
- 토큰은 비밀이다. `Debug` 출력·오류 메시지·로그에 토큰 원문을 넣지 않는다.
- 테스트는 `std::env::set_var`를 쓰지 않는다(edition 2024에서 unsafe, 병렬 테스트와 레이스).
- 공개 항목에는 rustdoc을 단다. 비공개 도우미는 `pub(crate)`.
- `git push`, `cargo publish`, 태그 생성 금지.
- 커밋 전: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`, `cargo test --workspace --all-features --locked`, `cargo check --workspace --locked`. (`Cargo.lock`이 바뀌면 먼저 `cargo check --workspace --all-features`.)
- 커밋 메시지 끝에 `Co-Authored-By: Claude Fable 5.1 <noreply@anthropic.com>`.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이므로 무시.

## File Structure

| 파일 | 책임 |
|---|---|
| `crates/hatchet-client/src/lib.rs` | 모듈 선언과 공개 재노출 |
| `crates/hatchet-client/src/error.rs` | `Error`, `Result` |
| `crates/hatchet-client/src/config/mod.rs` | `ClientConfig`, `ClientBuilder`, `TlsStrategy`, 환경변수 이름, 우선순위 해석 |
| `crates/hatchet-client/src/config/token.rs` | JWT payload → `TokenClaims` |
| `crates/hatchet-client/src/config/namespace.rs` | 네임스페이스 정규화·적용 |
| `crates/hatchet-client/src/retry.rs` | 백오프 상한, full jitter, 코드 분류, `unary()` |
| `crates/hatchet-client/src/version.rs` | 엔진 버전 파싱·최소 버전 확인 |
| `crates/hatchet-client/src/transport.rs` | 채널, TLS 로딩, 인증 인터셉터 |
| `crates/hatchet-client/src/client.rs` | `Client`: 채널 공유, 서비스 클라이언트 생성, `check_engine_version` |

---

### Task 1: 오류 타입과 설정 (`error`, `config`)

**Files:**
- Modify: `Cargo.toml`(루트), `crates/hatchet-client/Cargo.toml`, `crates/hatchet-client/src/lib.rs`, `crates/hatchet-proto/Cargo.toml`
- Create: `crates/hatchet-client/src/error.rs`, `crates/hatchet-client/src/config/{mod.rs,token.rs,namespace.rs}`

**Interfaces:**
- Consumes: 없음.
- Produces:
  - `hatchet_client::{Error, Result}`; `Error` 변형: `InvalidToken(String)`, `Config(String)`, `Transport { address: String, source: tonic::transport::Error }`, `Grpc(Box<tonic::Status>)`(+ `From<tonic::Status>`), `InvalidEngineVersion(String)`, `UnsupportedEngine { found: String, minimum: String }`.
  - `hatchet_client::{ClientConfig, ClientBuilder, TlsStrategy}`.
  - `ClientBuilder` 세터(모두 `self -> Self`): `token`, `host_port`, `server_url`, `tenant_id`, `namespace`, `tls(TlsStrategy)`, `tls_cert_file`, `tls_key_file`, `tls_root_ca_file`, `tls_server_name`; `build_config(self) -> Result<ClientConfig>`; `pub(crate) fn resolve(self, env: &dyn Fn(&str) -> Option<String>) -> Result<ClientConfig>`.
  - `ClientConfig` 접근자: `token() -> &str`, `tenant_id() -> &str`, `host_port() -> &str`, `server_url() -> &str`, `namespace() -> &str`(정규화된 값, 없으면 `""`), `tls_strategy() -> TlsStrategy`, `tls_cert_file()/tls_key_file()/tls_root_ca_file() -> Option<&Path>`, `tls_server_name() -> &str`, `apply_namespace(&self, name: &str) -> String`; `ClientConfig::builder() -> ClientBuilder`; `ClientConfig::from_env() -> Result<ClientConfig>`.

- [ ] **Step 1: 의존성**

루트 `Cargo.toml`의 `[workspace.dependencies]`에서 `tonic = "0.14"` 줄을 바꾸고 항목을 추가한다(알파벳 순 유지는 선택):

```toml
tonic = { version = "0.14", default-features = false }
base64 = "0.22"
rand = "0.9"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
thiserror = "2"
tokio = "1"
tracing = "0.1"
```

`crates/hatchet-proto/Cargo.toml` — 클라이언트 전용 사용자가 서버 스택을 컴파일하지 않게:

```toml
[features]
# Generated tonic server traits, for building mock engines in tests.
server = ["tonic/server", "tonic/router"]

[dependencies]
prost.workspace = true
prost-types.workspace = true
tonic = { workspace = true, features = ["codegen", "channel"] }
tonic-prost.workspace = true
```

`xtask/Cargo.toml`은 tonic을 직접 쓰지 않으므로 바꿀 것이 없다.

`crates/hatchet-client/Cargo.toml`에 추가:

```toml
[dependencies]
base64.workspace = true
hatchet-proto = { path = "../hatchet-proto", version = "0.1.0" }
rand.workspace = true
serde.workspace = true
serde_json.workspace = true
thiserror.workspace = true
tokio = { workspace = true, features = ["time"] }
tonic = { workspace = true, features = ["channel", "codegen", "gzip", "tls-ring", "tls-native-roots"] }
tracing.workspace = true

[dev-dependencies]
tokio = { workspace = true, features = ["macros", "rt", "test-util", "time"] }
```

Run: `cargo check --workspace --all-features && cargo test -p hatchet-proto --all-features --locked`
Expected: 성공 (hatchet-proto 테스트 7개 그대로 통과 — feature 축소가 아무것도 깨지 않음).

- [ ] **Step 2: `error.rs`** (테스트 없이 타입만; 이후 단계의 테스트가 사용)

```rust
//! The SDK's error type.

/// Errors returned by `hatchet-client`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The API token is not a JWT carrying the claims the SDK needs.
    /// The message never contains the token itself.
    #[error("invalid token: {0}")]
    InvalidToken(String),

    /// The configuration is incomplete or contradictory.
    #[error("invalid configuration: {0}")]
    Config(String),

    /// The gRPC channel could not be set up.
    #[error("could not set up the connection to {address}: {source}")]
    Transport {
        /// The `host:port` being connected to.
        address: String,
        /// The underlying transport error.
        #[source]
        source: tonic::transport::Error,
    },

    /// The engine answered a gRPC call with an error status.
    #[error("gRPC call failed: {0}")]
    Grpc(Box<tonic::Status>),

    /// The engine reported a version string that is not `vMAJOR.MINOR.PATCH`.
    #[error("the engine reported an unparseable version {0:?}")]
    InvalidEngineVersion(String),

    /// The engine is older than the SDK supports.
    #[error("Hatchet engine {found} is older than the minimum supported version {minimum}")]
    UnsupportedEngine {
        /// The version the engine reported.
        found: String,
        /// The oldest version this SDK works with.
        minimum: String,
    },
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        Self::Grpc(Box::new(status))
    }
}

/// `Result` with the SDK's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
```

`lib.rs`:

```rust
//! Rust SDK for [Hatchet](https://hatchet.run): run workers and trigger tasks.
//!
//! Pre-alpha: configuration and connection only.

mod config;
mod error;

pub use config::{ClientBuilder, ClientConfig, TlsStrategy};
pub use error::{Error, Result};
```

- [ ] **Step 3: 실패하는 테스트 — `config/token.rs`**

```rust
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    /// Builds an unsigned JWT-shaped token around `claims`.
    pub(crate) fn token_with(claims: serde_json::Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
        format!("{header}.{payload}.signature")
    }

    pub(crate) fn full_token() -> String {
        token_with(serde_json::json!({
            "sub": "707d0855-80ab-4e1f-a156-f1c4546cbf52",
            "server_url": "https://hatchet.example.com",
            "grpc_broadcast_address": "grpc.example.com:443",
            "exp": 1_900_000_000,
        }))
    }

    #[test]
    fn reads_the_three_claims() {
        let claims = decode_claims(&full_token()).unwrap();
        assert_eq!(claims.sub.as_deref(), Some("707d0855-80ab-4e1f-a156-f1c4546cbf52"));
        assert_eq!(claims.server_url.as_deref(), Some("https://hatchet.example.com"));
        assert_eq!(claims.grpc_broadcast_address.as_deref(), Some("grpc.example.com:443"));
    }

    #[test]
    fn accepts_padded_base64() {
        let payload = base64::engine::general_purpose::URL_SAFE.encode(r#"{"sub":"t"}"#);
        assert!(payload.ends_with('='), "test needs a payload that pads");
        let claims = decode_claims(&format!("h.{payload}.s")).unwrap();
        assert_eq!(claims.sub.as_deref(), Some("t"));
    }

    #[test]
    fn missing_claims_decode_as_none() {
        let claims = decode_claims(&token_with(serde_json::json!({"sub": "t"}))).unwrap();
        assert_eq!(claims.server_url, None);
        assert_eq!(claims.grpc_broadcast_address, None);
    }

    #[test]
    fn truncated_token_is_an_error() {
        let token = full_token();
        let truncated = &token[..token.rfind('.').unwrap()];
        let err = decode_claims(truncated).unwrap_err();
        assert!(matches!(err, Error::InvalidToken(_)), "{err:?}");
        assert!(err.to_string().contains("three"), "{err}");
    }

    #[test]
    fn garbage_payload_is_an_error_that_does_not_leak_the_token() {
        let token = "aaaa.!!!not-base64!!!.cccc";
        let err = decode_claims(token).unwrap_err();
        assert!(matches!(err, Error::InvalidToken(_)), "{err:?}");
        assert!(!err.to_string().contains("not-base64"), "{err}");

        let not_json = format!("h.{}.s", URL_SAFE_NO_PAD.encode("plain text"));
        assert!(matches!(decode_claims(&not_json), Err(Error::InvalidToken(_))));
    }
}
```

- [ ] **Step 4: 실패하는 테스트 — `config/namespace.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizing_lowercases_and_appends_an_underscore() {
        assert_eq!(normalize("Dev"), "dev_");
    }

    #[test]
    fn normalizing_does_not_double_the_underscore() {
        assert_eq!(normalize("dev_"), "dev_");
        assert_eq!(normalize("DEV_"), "dev_");
    }

    #[test]
    fn empty_namespace_stays_empty() {
        assert_eq!(normalize(""), "");
        assert_eq!(apply("", "agent-run"), "agent-run");
    }

    #[test]
    fn applying_prefixes_the_name() {
        assert_eq!(apply("dev_", "agent-run"), "dev_agent-run");
    }

    #[test]
    fn applying_does_not_prefix_twice() {
        assert_eq!(apply("dev_", "dev_agent-run"), "dev_agent-run");
    }
}
```

- [ ] **Step 5: 실패하는 테스트 — `config/mod.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::token::tests::{full_token, token_with};
    use super::*;
    use std::collections::HashMap;

    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> =
            pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |key| map.get(key).cloned()
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn token_claims_fill_tenant_server_url_and_grpc_address() {
        let config = ClientConfig::builder().token(full_token()).resolve(&no_env).unwrap();
        assert_eq!(config.tenant_id(), "707d0855-80ab-4e1f-a156-f1c4546cbf52");
        assert_eq!(config.server_url(), "https://hatchet.example.com");
        assert_eq!(config.host_port(), "grpc.example.com:443");
        assert_eq!(config.namespace(), "");
        assert_eq!(config.tls_strategy(), TlsStrategy::Tls);
        assert_eq!(config.tls_server_name(), "grpc.example.com");
    }

    #[test]
    fn token_comes_from_the_environment_when_not_explicit() {
        let token = full_token();
        let env = env_of(&[("HATCHET_CLIENT_TOKEN", &token)]);
        let config = ClientConfig::builder().resolve(&env).unwrap();
        assert_eq!(config.token(), token);
    }

    #[test]
    fn environment_overrides_claims() {
        let env = env_of(&[
            ("HATCHET_CLIENT_HOST_PORT", "localhost:7077"),
            ("HATCHET_CLIENT_SERVER_URL", "http://localhost:8888"),
            ("HATCHET_CLIENT_TENANT_ID", "env-tenant"),
            ("HATCHET_CLIENT_NAMESPACE", "Dev"),
            ("HATCHET_CLIENT_TLS_STRATEGY", "none"),
            ("HATCHET_CLIENT_TLS_SERVER_NAME", "engine.internal"),
        ]);
        let config = ClientConfig::builder().token(full_token()).resolve(&env).unwrap();
        assert_eq!(config.host_port(), "localhost:7077");
        assert_eq!(config.server_url(), "http://localhost:8888");
        assert_eq!(config.tenant_id(), "env-tenant");
        assert_eq!(config.namespace(), "dev_");
        assert_eq!(config.tls_strategy(), TlsStrategy::None);
        assert_eq!(config.tls_server_name(), "engine.internal");
    }

    #[test]
    fn explicit_settings_override_the_environment() {
        let env = env_of(&[
            ("HATCHET_CLIENT_TOKEN", "env.token.ignored"),
            ("HATCHET_CLIENT_HOST_PORT", "env-host:1"),
            ("HATCHET_CLIENT_NAMESPACE", "env"),
            ("HATCHET_CLIENT_TLS_STRATEGY", "mtls"),
        ]);
        let config = ClientConfig::builder()
            .token(full_token())
            .host_port("explicit-host:2")
            .namespace("Explicit")
            .tls(TlsStrategy::None)
            .resolve(&env)
            .unwrap();
        assert_eq!(config.host_port(), "explicit-host:2");
        assert_eq!(config.namespace(), "explicit_");
        assert_eq!(config.tls_strategy(), TlsStrategy::None);
        assert_eq!(config.tls_server_name(), "explicit-host");
    }

    #[test]
    fn empty_environment_values_count_as_unset() {
        let env = env_of(&[("HATCHET_CLIENT_HOST_PORT", ""), ("HATCHET_CLIENT_NAMESPACE", "")]);
        let config = ClientConfig::builder().token(full_token()).resolve(&env).unwrap();
        assert_eq!(config.host_port(), "grpc.example.com:443");
        assert_eq!(config.namespace(), "");
    }

    #[test]
    fn a_missing_token_is_a_config_error_naming_the_variable() {
        let err = ClientConfig::builder().resolve(&no_env).unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(err.to_string().contains("HATCHET_CLIENT_TOKEN"), "{err}");
    }

    #[test]
    fn a_claim_missing_everywhere_is_an_error_naming_it() {
        let token = token_with(serde_json::json!({"sub": "tenant"}));
        let err = ClientConfig::builder().token(token).resolve(&no_env).unwrap_err();
        assert!(matches!(err, Error::InvalidToken(_)), "{err:?}");
        assert!(err.to_string().contains("grpc_broadcast_address"), "{err}");
        assert!(err.to_string().contains("HATCHET_CLIENT_HOST_PORT"), "{err}");
    }

    #[test]
    fn a_missing_claim_is_fine_when_supplied_another_way() {
        let token = token_with(serde_json::json!({"sub": "tenant"}));
        let config = ClientConfig::builder()
            .token(token)
            .host_port("localhost:7077")
            .server_url("http://localhost:8888")
            .resolve(&no_env)
            .unwrap();
        assert_eq!(config.tenant_id(), "tenant");
    }

    #[test]
    fn unknown_tls_strategy_is_a_config_error() {
        let env = env_of(&[("HATCHET_CLIENT_TLS_STRATEGY", "ssl")]);
        let err = ClientConfig::builder().token(full_token()).resolve(&env).unwrap_err();
        assert!(err.to_string().contains("ssl"), "{err}");
    }

    #[test]
    fn tls_files_come_from_the_environment() {
        let env = env_of(&[
            ("HATCHET_CLIENT_TLS_CERT_FILE", "/certs/client.pem"),
            ("HATCHET_CLIENT_TLS_KEY_FILE", "/certs/client.key"),
            ("HATCHET_CLIENT_TLS_ROOT_CA_FILE", "/certs/ca.pem"),
        ]);
        let config = ClientConfig::builder().token(full_token()).resolve(&env).unwrap();
        assert_eq!(config.tls_cert_file(), Some(Path::new("/certs/client.pem")));
        assert_eq!(config.tls_key_file(), Some(Path::new("/certs/client.key")));
        assert_eq!(config.tls_root_ca_file(), Some(Path::new("/certs/ca.pem")));
    }

    #[test]
    fn server_name_defaults_to_the_host_without_port_or_scheme() {
        let config = ClientConfig::builder()
            .token(full_token())
            .host_port("https://engine.example.com:7077")
            .resolve(&no_env)
            .unwrap();
        assert_eq!(config.tls_server_name(), "engine.example.com");
    }

    #[test]
    fn apply_namespace_uses_the_configured_namespace() {
        let config = ClientConfig::builder()
            .token(full_token())
            .namespace("Dev")
            .resolve(&no_env)
            .unwrap();
        assert_eq!(config.apply_namespace("agent-run"), "dev_agent-run");
        assert_eq!(config.apply_namespace("dev_agent-run"), "dev_agent-run");
    }

    #[test]
    fn debug_output_redacts_the_token() {
        let token = full_token();
        let config = ClientConfig::builder().token(token.clone()).resolve(&no_env).unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains(&token), "{debug}");
        assert!(debug.contains("redacted"), "{debug}");
    }
}
```

- [ ] **Step 6: 실패 확인**

Run: `cargo test -p hatchet-client`
Expected: 컴파일 오류 — `decode_claims`, `normalize`, `apply`, `ClientConfig` 등 없음.

- [ ] **Step 7: 구현 — `config/token.rs`** (테스트 모듈 위)

```rust
//! Reads the claims the SDK needs out of a Hatchet API token.
//!
//! The token is a JWT, but the SDK is not the party that verifies it: like
//! the official SDKs, it only base64-decodes the payload to learn where the
//! engine lives. The engine verifies the signature on every call.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;

use crate::{Error, Result};

#[derive(Debug, Deserialize)]
pub(crate) struct TokenClaims {
    /// Tenant ID.
    pub(crate) sub: Option<String>,
    pub(crate) server_url: Option<String>,
    pub(crate) grpc_broadcast_address: Option<String>,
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
```

주의: `base64`의 `DecodeError`와 `serde_json::Error`의 `Display`는 입력 원문을 담지 않는다(오프셋·바이트 값만). 테스트 `garbage_payload_is_an_error_that_does_not_leak_the_token`이 이를 지킨다.

- [ ] **Step 8: 구현 — `config/namespace.rs`**

```rust
//! Namespace normalisation: a lowercase prefix ending in `_`, applied to
//! workflow names, event keys, and triggered run names — never to cron
//! expressions.

/// `"Dev"` → `"dev_"`; an empty namespace stays empty.
pub(crate) fn normalize(namespace: &str) -> String {
    if namespace.is_empty() {
        return String::new();
    }
    let lower = namespace.to_lowercase();
    if lower.ends_with('_') { lower } else { format!("{lower}_") }
}

/// Prefixes `name` with the already-normalised `namespace` unless it is
/// already there.
pub(crate) fn apply(namespace: &str, name: &str) -> String {
    if namespace.is_empty() || name.starts_with(namespace) {
        name.to_string()
    } else {
        format!("{namespace}{name}")
    }
}
```

- [ ] **Step 9: 구현 — `config/mod.rs`** (테스트 모듈 위)

```rust
//! Client configuration: explicit settings > `HATCHET_CLIENT_*` environment
//! variables > claims inside the API token.

mod namespace;
mod token;

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use crate::{Error, Result};

const ENV_TOKEN: &str = "HATCHET_CLIENT_TOKEN";
const ENV_HOST_PORT: &str = "HATCHET_CLIENT_HOST_PORT";
const ENV_SERVER_URL: &str = "HATCHET_CLIENT_SERVER_URL";
const ENV_TENANT_ID: &str = "HATCHET_CLIENT_TENANT_ID";
const ENV_NAMESPACE: &str = "HATCHET_CLIENT_NAMESPACE";
const ENV_TLS_STRATEGY: &str = "HATCHET_CLIENT_TLS_STRATEGY";
const ENV_TLS_CERT_FILE: &str = "HATCHET_CLIENT_TLS_CERT_FILE";
const ENV_TLS_KEY_FILE: &str = "HATCHET_CLIENT_TLS_KEY_FILE";
const ENV_TLS_ROOT_CA_FILE: &str = "HATCHET_CLIENT_TLS_ROOT_CA_FILE";
const ENV_TLS_SERVER_NAME: &str = "HATCHET_CLIENT_TLS_SERVER_NAME";

/// How the gRPC connection is secured.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TlsStrategy {
    /// Plaintext. For local development against `hatchet-lite`.
    None,
    /// TLS with server verification (the default).
    #[default]
    Tls,
    /// TLS with a client certificate.
    Mtls,
}

impl FromStr for TlsStrategy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "tls" => Ok(Self::Tls),
            "mtls" => Ok(Self::Mtls),
            _ => Err(Error::Config(format!(
                "unknown TLS strategy {value:?}; expected none, tls, or mtls"
            ))),
        }
    }
}

/// Resolved, immutable client configuration.
#[derive(Clone)]
pub struct ClientConfig {
    token: String,
    tenant_id: String,
    host_port: String,
    server_url: String,
    namespace: String,
    tls_strategy: TlsStrategy,
    tls_cert_file: Option<PathBuf>,
    tls_key_file: Option<PathBuf>,
    tls_root_ca_file: Option<PathBuf>,
    tls_server_name: String,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig")
            .field("token", &"<redacted>")
            .field("tenant_id", &self.tenant_id)
            .field("host_port", &self.host_port)
            .field("server_url", &self.server_url)
            .field("namespace", &self.namespace)
            .field("tls_strategy", &self.tls_strategy)
            .field("tls_cert_file", &self.tls_cert_file)
            .field("tls_key_file", &self.tls_key_file)
            .field("tls_root_ca_file", &self.tls_root_ca_file)
            .field("tls_server_name", &self.tls_server_name)
            .finish()
    }
}

impl ClientConfig {
    /// Starts a configuration with nothing set explicitly.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// Resolves the configuration from `HATCHET_CLIENT_*` variables alone.
    pub fn from_env() -> Result<Self> {
        Self::builder().build_config()
    }

    /// The API token. Treat it as a secret.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// The tenant the token belongs to.
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// The engine's gRPC address, `host:port`.
    pub fn host_port(&self) -> &str {
        &self.host_port
    }

    /// The engine's REST/UI base URL.
    pub fn server_url(&self) -> &str {
        &self.server_url
    }

    /// The normalised namespace prefix (`"dev_"`), or `""` when unset.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// How the connection is secured.
    pub fn tls_strategy(&self) -> TlsStrategy {
        self.tls_strategy
    }

    /// Client certificate for mTLS.
    pub fn tls_cert_file(&self) -> Option<&Path> {
        self.tls_cert_file.as_deref()
    }

    /// Client key for mTLS.
    pub fn tls_key_file(&self) -> Option<&Path> {
        self.tls_key_file.as_deref()
    }

    /// Root CA to trust instead of the system roots.
    pub fn tls_root_ca_file(&self) -> Option<&Path> {
        self.tls_root_ca_file.as_deref()
    }

    /// The name the server certificate is verified against.
    pub fn tls_server_name(&self) -> &str {
        &self.tls_server_name
    }

    /// Prefixes a workflow name, event key, or run name with the namespace,
    /// unless it already carries it. Never apply this to cron expressions.
    pub fn apply_namespace(&self, name: &str) -> String {
        namespace::apply(&self.namespace, name)
    }
}

/// Builds a [`ClientConfig`]. Anything not set here falls back to the
/// `HATCHET_CLIENT_*` environment variable, then to the token's claims.
#[derive(Clone, Default)]
pub struct ClientBuilder {
    token: Option<String>,
    host_port: Option<String>,
    server_url: Option<String>,
    tenant_id: Option<String>,
    namespace: Option<String>,
    tls_strategy: Option<TlsStrategy>,
    tls_cert_file: Option<PathBuf>,
    tls_key_file: Option<PathBuf>,
    tls_root_ca_file: Option<PathBuf>,
    tls_server_name: Option<String>,
}

impl ClientBuilder {
    /// The API token (`HATCHET_CLIENT_TOKEN`).
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// The engine's gRPC `host:port` (`HATCHET_CLIENT_HOST_PORT`).
    pub fn host_port(mut self, host_port: impl Into<String>) -> Self {
        self.host_port = Some(host_port.into());
        self
    }

    /// The engine's REST base URL (`HATCHET_CLIENT_SERVER_URL`).
    pub fn server_url(mut self, server_url: impl Into<String>) -> Self {
        self.server_url = Some(server_url.into());
        self
    }

    /// The tenant ID (`HATCHET_CLIENT_TENANT_ID`).
    pub fn tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    /// The namespace (`HATCHET_CLIENT_NAMESPACE`); normalised to `lowercase_`.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    /// The TLS strategy (`HATCHET_CLIENT_TLS_STRATEGY`, default `tls`).
    pub fn tls(mut self, strategy: TlsStrategy) -> Self {
        self.tls_strategy = Some(strategy);
        self
    }

    /// Client certificate for mTLS (`HATCHET_CLIENT_TLS_CERT_FILE`).
    pub fn tls_cert_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls_cert_file = Some(path.into());
        self
    }

    /// Client key for mTLS (`HATCHET_CLIENT_TLS_KEY_FILE`).
    pub fn tls_key_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls_key_file = Some(path.into());
        self
    }

    /// Root CA to trust (`HATCHET_CLIENT_TLS_ROOT_CA_FILE`).
    pub fn tls_root_ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls_root_ca_file = Some(path.into());
        self
    }

    /// Name to verify the server certificate against
    /// (`HATCHET_CLIENT_TLS_SERVER_NAME`, default: the host of `host_port`).
    pub fn tls_server_name(mut self, name: impl Into<String>) -> Self {
        self.tls_server_name = Some(name.into());
        self
    }

    /// Resolves the configuration against the process environment.
    pub fn build_config(self) -> Result<ClientConfig> {
        self.resolve(&|key| std::env::var(key).ok())
    }

    /// Resolves with an injected environment lookup (tests pass a map).
    pub(crate) fn resolve(self, env: &dyn Fn(&str) -> Option<String>) -> Result<ClientConfig> {
        let env = |key: &str| env(key).filter(|value| !value.is_empty());

        let token = self.token.or_else(|| env(ENV_TOKEN)).ok_or_else(|| {
            Error::Config(format!("an API token is required; set {ENV_TOKEN} or call `.token(..)`"))
        })?;
        let claims = token::decode_claims(&token)?;

        let missing = |claim: &str, variable: &str| {
            Error::InvalidToken(format!("the token has no `{claim}` claim; set {variable}"))
        };
        let host_port = self
            .host_port
            .or_else(|| env(ENV_HOST_PORT))
            .or(claims.grpc_broadcast_address)
            .ok_or_else(|| missing("grpc_broadcast_address", ENV_HOST_PORT))?;
        let server_url = self
            .server_url
            .or_else(|| env(ENV_SERVER_URL))
            .or(claims.server_url)
            .ok_or_else(|| missing("server_url", ENV_SERVER_URL))?;
        let tenant_id = self
            .tenant_id
            .or_else(|| env(ENV_TENANT_ID))
            .or(claims.sub)
            .ok_or_else(|| missing("sub", ENV_TENANT_ID))?;

        let tls_strategy = match self.tls_strategy {
            Some(strategy) => strategy,
            None => env(ENV_TLS_STRATEGY).map(|s| s.parse()).transpose()?.unwrap_or_default(),
        };
        let tls_server_name = self
            .tls_server_name
            .or_else(|| env(ENV_TLS_SERVER_NAME))
            .unwrap_or_else(|| host_of(&host_port).to_string());
        let path = |explicit: Option<PathBuf>, variable: &str| {
            explicit.or_else(|| env(variable).map(PathBuf::from))
        };

        Ok(ClientConfig {
            namespace: namespace::normalize(
                &self.namespace.or_else(|| env(ENV_NAMESPACE)).unwrap_or_default(),
            ),
            tls_cert_file: path(self.tls_cert_file, ENV_TLS_CERT_FILE),
            tls_key_file: path(self.tls_key_file, ENV_TLS_KEY_FILE),
            tls_root_ca_file: path(self.tls_root_ca_file, ENV_TLS_ROOT_CA_FILE),
            token,
            tenant_id,
            host_port,
            server_url,
            tls_strategy,
            tls_server_name,
        })
    }
}

/// `"https://engine.example.com:7077"` → `"engine.example.com"`.
fn host_of(host_port: &str) -> &str {
    let without_scheme = host_port.split_once("://").map_or(host_port, |(_, rest)| rest);
    without_scheme.rsplit_once(':').map_or(without_scheme, |(host, _)| host)
}
```

(`ClientBuilder`가 `Debug`를 파생하지 않는 것은 의도다 — 토큰을 담는다. borrow checker가 `env` 섀도잉·클로저 캡처를 거부하면 동작을 유지하는 선에서 고친다.)

- [ ] **Step 10: 통과 확인**

Run: `cargo test -p hatchet-client`
Expected: token 5 + namespace 5 + config 13 = 23개 PASS.

- [ ] **Step 11: 전체 검사 후 커밋**

```bash
git add Cargo.toml Cargo.lock crates
git commit -m "feat(client): configuration from token claims, environment, and explicit settings"
```

---

### Task 2: 재시도 정책 (`retry`)

**Files:**
- Create: `crates/hatchet-client/src/retry.rs`
- Modify: `crates/hatchet-client/src/lib.rs` (`mod retry;`)

**Interfaces:**
- Consumes: 없음 (`tonic::{Code, Status}`만).
- Produces (모두 `pub(crate)`):
  - `const UNARY_MAX_ATTEMPTS: u32 = 5`, `const UNARY_ATTEMPT_TIMEOUT: Duration = 30s`, `const STREAM_MAX_CONSECUTIVE_OTHER_FAILURES: u32 = 10`
  - `fn unary_backoff_cap(retry: u32) -> Duration` — `min(80s, 5s·2ⁿ)`
  - `fn stream_backoff_cap(attempt: u32) -> Duration` — `min(30s, 1s·2ⁿ)`
  - `fn full_jitter(cap: Duration, rng: &mut impl rand::Rng) -> Duration` — `[0, cap]` 균등
  - `fn is_unary_retryable(code: Code) -> bool`
  - `enum StreamErrorClass { Transient, Fatal, Other }`, `fn classify_stream_end(status: Option<&Status>) -> StreamErrorClass` (`None` = 서버가 스트림을 정상 종료 = EOF)
  - `async fn unary<T, F, Fut>(call: F) -> Result<T, Status> where F: FnMut() -> Fut, Fut: Future<Output = Result<T, Status>>`

이 모듈의 항목은 H5·H7에서야 쓰이므로 `lib.rs`의 선언은 `#[allow(dead_code)] mod retry;`로 하고, 주석으로 "H5(worker)·H7(client)에서 사용; 그때 allow 제거"를 남긴다.

**Ruling(설계 §5.4 표 보완):** `Unimplemented`는 Fatal로 분류한다 — 설계가 근거로 든 Go `retry/stream.go`가 그렇게 하고, `ListenV2`가 없는 엔진은 재시도로 회복되지 않는다. `Cancelled`는 "그 밖"(워커 자체 종료는 H5에서 취소 토큰으로 따로 처리).

- [ ] **Step 1: 실패하는 테스트 — `retry.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[test]
    fn stream_backoff_cap_doubles_from_one_second_up_to_thirty() {
        let caps: Vec<u64> = (0..7).map(|n| stream_backoff_cap(n).as_secs()).collect();
        assert_eq!(caps, [1, 2, 4, 8, 16, 30, 30]);
        assert_eq!(stream_backoff_cap(u32::MAX), Duration::from_secs(30));
    }

    #[test]
    fn unary_backoff_cap_doubles_from_five_seconds_up_to_eighty() {
        let caps: Vec<u64> = (0..6).map(|n| unary_backoff_cap(n).as_secs()).collect();
        assert_eq!(caps, [5, 10, 20, 40, 80, 80]);
        assert_eq!(unary_backoff_cap(u32::MAX), Duration::from_secs(80));
    }

    #[test]
    fn full_jitter_stays_within_the_cap_and_actually_varies() {
        let mut rng = StdRng::seed_from_u64(42);
        for attempt in 0..8 {
            let cap = stream_backoff_cap(attempt);
            let delays: Vec<Duration> = (0..200).map(|_| full_jitter(cap, &mut rng)).collect();
            assert!(delays.iter().all(|d| *d <= cap), "attempt {attempt}");
            assert!(delays.iter().any(|d| *d < cap / 2), "attempt {attempt}: never low");
            assert!(delays.iter().any(|d| *d > cap / 2), "attempt {attempt}: never high");
        }
    }

    #[test]
    fn full_jitter_is_reproducible_for_a_seed() {
        let cap = Duration::from_secs(30);
        let a = full_jitter(cap, &mut StdRng::seed_from_u64(7));
        let b = full_jitter(cap, &mut StdRng::seed_from_u64(7));
        assert_eq!(a, b);
        assert_eq!(full_jitter(Duration::ZERO, &mut StdRng::seed_from_u64(7)), Duration::ZERO);
    }

    #[test]
    fn unary_retryable_codes() {
        for code in [Code::ResourceExhausted, Code::DeadlineExceeded, Code::Internal, Code::Unavailable] {
            assert!(is_unary_retryable(code), "{code:?}");
        }
        for code in [Code::InvalidArgument, Code::NotFound, Code::Unauthenticated, Code::Cancelled, Code::Unknown] {
            assert!(!is_unary_retryable(code), "{code:?}");
        }
    }

    #[test]
    fn stream_end_classification_follows_the_design_table() {
        use StreamErrorClass::*;
        assert_eq!(classify_stream_end(None), Transient, "EOF");
        let table = [
            (Code::Unavailable, Transient),
            (Code::Internal, Transient),
            (Code::DeadlineExceeded, Transient),
            (Code::ResourceExhausted, Transient),
            (Code::Unauthenticated, Fatal),
            (Code::PermissionDenied, Fatal),
            (Code::InvalidArgument, Fatal),
            (Code::FailedPrecondition, Fatal),
            (Code::NotFound, Fatal),
            (Code::Unimplemented, Fatal),
            (Code::Unknown, Other),
            (Code::Cancelled, Other),
            (Code::Aborted, Other),
            (Code::AlreadyExists, Other),
            (Code::OutOfRange, Other),
            (Code::DataLoss, Other),
        ];
        for (code, expected) in table {
            let status = Status::new(code, "x");
            assert_eq!(classify_stream_end(Some(&status)), expected, "{code:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unary_returns_the_first_success_without_retrying() {
        let calls = AtomicU32::new(0);
        let result = unary(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Status>(7)
        })
        .await;
        assert_eq!(result.unwrap(), 7);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn unary_retries_retryable_codes_until_success() {
        let calls = AtomicU32::new(0);
        let result = unary(|| async {
            if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                Err(Status::unavailable("engine restarting"))
            } else {
                Ok("done")
            }
        })
        .await;
        assert_eq!(result.unwrap(), "done");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn unary_gives_up_after_five_attempts_with_the_last_status() {
        let calls = AtomicU32::new(0);
        let result: Result<(), Status> = unary(|| async {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            Err(Status::unavailable(format!("attempt {n}")))
        })
        .await;
        let status = result.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(status.message(), "attempt 4");
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn unary_does_not_retry_other_codes() {
        let calls = AtomicU32::new(0);
        let result: Result<(), Status> = unary(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(Status::invalid_argument("bad"))
        })
        .await;
        assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn unary_times_out_an_attempt_after_thirty_seconds_and_retries() {
        let calls = AtomicU32::new(0);
        let started = tokio::time::Instant::now();
        let result = unary(|| async {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                std::future::pending::<()>().await;
            }
            Ok::<_, Status>("second attempt")
        })
        .await;
        assert_eq!(result.unwrap(), "second attempt");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_secs(30), "{elapsed:?}");
        assert!(elapsed <= Duration::from_secs(35), "{elapsed:?}: 30s timeout + at most 5s backoff");
    }
}
```

- [ ] **Step 2: 실패 확인**

Run: `cargo test -p hatchet-client retry`
Expected: 컴파일 오류.

- [ ] **Step 3: 구현** (테스트 모듈 위)

```rust
//! Retry policy: backoff bounds, full jitter, and gRPC status classification,
//! kept as pure functions, plus the unary retry loop built from them.

use std::time::Duration;

use rand::Rng;
use tonic::{Code, Status};

/// A unary call is attempted at most this many times in total.
pub(crate) const UNARY_MAX_ATTEMPTS: u32 = 5;
/// Each unary attempt is abandoned after this long.
pub(crate) const UNARY_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
/// A stream that keeps ending with unclassified errors is given up on after
/// this many consecutive failures.
pub(crate) const STREAM_MAX_CONSECUTIVE_OTHER_FAILURES: u32 = 10;

const UNARY_BASE: Duration = Duration::from_secs(5);
const UNARY_MAX: Duration = Duration::from_secs(80);
const STREAM_BASE: Duration = Duration::from_secs(1);
const STREAM_MAX: Duration = Duration::from_secs(30);

/// Upper bound of the delay before unary retry number `retry` (0-based).
pub(crate) fn unary_backoff_cap(retry: u32) -> Duration {
    exponential_cap(UNARY_BASE, UNARY_MAX, retry)
}

/// Upper bound of the delay before stream reconnect number `attempt` (0-based).
pub(crate) fn stream_backoff_cap(attempt: u32) -> Duration {
    exponential_cap(STREAM_BASE, STREAM_MAX, attempt)
}

fn exponential_cap(base: Duration, max: Duration, exponent: u32) -> Duration {
    base.saturating_mul(2u32.saturating_pow(exponent)).min(max)
}

/// Full jitter: a uniformly random delay in `[0, cap]`.
pub(crate) fn full_jitter(cap: Duration, rng: &mut impl Rng) -> Duration {
    let cap_nanos = u64::try_from(cap.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(rng.random_range(0..=cap_nanos))
}

/// Whether a failed unary call is worth repeating.
pub(crate) fn is_unary_retryable(code: Code) -> bool {
    matches!(
        code,
        Code::ResourceExhausted | Code::DeadlineExceeded | Code::Internal | Code::Unavailable
    )
}

/// What to do after a server stream ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamErrorClass {
    /// Reconnect, indefinitely.
    Transient,
    /// Reconnecting cannot help; stop and surface the error.
    Fatal,
    /// Reconnect, but give up after
    /// [`STREAM_MAX_CONSECUTIVE_OTHER_FAILURES`] in a row.
    Other,
}

/// Classifies how a stream ended; `None` means the server closed it cleanly.
pub(crate) fn classify_stream_end(status: Option<&Status>) -> StreamErrorClass {
    let Some(status) = status else {
        return StreamErrorClass::Transient;
    };
    match status.code() {
        Code::Unavailable | Code::Internal | Code::DeadlineExceeded | Code::ResourceExhausted => {
            StreamErrorClass::Transient
        }
        Code::Unauthenticated
        | Code::PermissionDenied
        | Code::InvalidArgument
        | Code::FailedPrecondition
        | Code::NotFound
        | Code::Unimplemented => StreamErrorClass::Fatal,
        _ => StreamErrorClass::Other,
    }
}

/// Runs a unary call under the SDK's retry policy: up to
/// [`UNARY_MAX_ATTEMPTS`] attempts, [`UNARY_ATTEMPT_TIMEOUT`] each, full-jitter
/// backoff between them, retrying only [`is_unary_retryable`] codes.
pub(crate) async fn unary<T, F, Fut>(mut call: F) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    let mut retry = 0;
    loop {
        let status = match tokio::time::timeout(UNARY_ATTEMPT_TIMEOUT, call()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(status)) => status,
            Err(_) => Status::deadline_exceeded("the attempt timed out"),
        };
        if !is_unary_retryable(status.code()) || retry + 1 >= UNARY_MAX_ATTEMPTS {
            return Err(status);
        }
        let delay = full_jitter(unary_backoff_cap(retry), &mut rand::rng());
        tracing::debug!(code = ?status.code(), retry, ?delay, "retrying gRPC call");
        tokio::time::sleep(delay).await;
        retry += 1;
    }
}
```

- [ ] **Step 4: 통과 확인**

Run: `cargo test -p hatchet-client retry`
Expected: 11개 PASS, 1초 안에 끝남(가짜 시계).

- [ ] **Step 5: 전체 검사 후 커밋**

```bash
git add crates/hatchet-client
git commit -m "feat(client): retry policy, backoff, and stream error classification"
```

---

### Task 3: 엔진 버전, 전송 계층, `Client`

**Files:**
- Create: `crates/hatchet-client/src/version.rs`, `crates/hatchet-client/src/transport.rs`, `crates/hatchet-client/src/client.rs`
- Modify: `crates/hatchet-client/src/lib.rs`, `crates/hatchet-client/src/config/mod.rs`(`ClientBuilder::build`), `docs/plans/carryover.md`

**Interfaces:**
- Consumes: Task 1의 `ClientConfig`(접근자), `ClientBuilder`, `Error`; Task 2의 `retry::unary`.
- Produces:
  - `version`: `pub const MIN_ENGINE_VERSION: &str = "v0.80.0"`, `pub(crate) fn ensure_supported(reported: &str) -> Result<()>`.
  - `transport`: `pub(crate) struct AuthInterceptor`, `pub(crate) type GrpcService = InterceptedService<Channel, AuthInterceptor>`, `pub(crate) fn connect(config: &ClientConfig) -> Result<GrpcService>`.
  - `hatchet_client::Client`(`Clone`): `Client::new(ClientConfig) -> Result<Client>`, `Client::from_env() -> Result<Client>`, `Client::builder() -> ClientBuilder`, `ClientBuilder::build(self) -> Result<Client>`, `config(&self) -> &ClientConfig`, `async fn engine_version(&self) -> Result<String>`, `async fn check_engine_version(&self) -> Result<()>`; `pub(crate) fn dispatcher(&self) -> DispatcherClient<GrpcService>` (H5·H7이 같은 모양으로 `admin`, `events`, `workflows`를 추가).

- [ ] **Step 1: 실패하는 테스트 — `version.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_at_or_above_the_minimum_are_accepted() {
        for version in ["v0.80.0", "v0.80.1", "v0.107.0", "v1.0.0", "0.80.0", "v0.80.0-alpha.1"] {
            ensure_supported(version).unwrap_or_else(|e| panic!("{version}: {e}"));
        }
    }

    #[test]
    fn versions_below_the_minimum_are_rejected_with_both_versions_named() {
        for version in ["v0.79.9", "v0.78.23", "v0.9.200"] {
            let err = ensure_supported(version).unwrap_err();
            assert!(matches!(err, Error::UnsupportedEngine { .. }), "{version}: {err:?}");
            assert!(err.to_string().contains(version), "{err}");
            assert!(err.to_string().contains("v0.80.0"), "{err}");
        }
    }

    #[test]
    fn unparseable_versions_are_errors() {
        for version in ["", "latest", "v0.80", "v0.x.1", "v1.2.3.4", "v-1.0.0"] {
            let err = ensure_supported(version).unwrap_err();
            assert!(matches!(err, Error::InvalidEngineVersion(_)), "{version:?}: {err:?}");
        }
    }
}
```

- [ ] **Step 2: 실패하는 테스트 — `transport.rs`**

```rust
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
        assert_eq!(request.metadata().get("authorization").unwrap(), "Bearer abc.def.ghi");
    }

    #[test]
    fn a_token_that_cannot_be_a_header_is_a_config_error_without_the_token() {
        let err = AuthInterceptor::new("bad\ntoken").unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(!err.to_string().contains("bad"), "{err}");
    }

    #[test]
    fn scheme_follows_the_tls_strategy() {
        assert_eq!(endpoint_uri(&resolve(config(TlsStrategy::None))), "http://localhost:7077");
        assert_eq!(endpoint_uri(&resolve(config(TlsStrategy::Tls))), "https://localhost:7077");
        assert_eq!(endpoint_uri(&resolve(config(TlsStrategy::Mtls))), "https://localhost:7077");
    }

    #[test]
    fn an_explicit_scheme_in_host_port_is_replaced() {
        let config = resolve(config(TlsStrategy::None).host_port("https://engine:7077"));
        assert_eq!(endpoint_uri(&config), "http://engine:7077");
    }

    #[test]
    fn no_tls_config_for_plaintext() {
        assert!(tls_config(&resolve(config(TlsStrategy::None))).unwrap().is_none());
    }

    #[test]
    fn tls_uses_system_roots_when_no_ca_is_given() {
        assert!(tls_config(&resolve(config(TlsStrategy::Tls))).unwrap().is_some());
    }

    #[test]
    fn mtls_without_a_client_certificate_is_a_config_error() {
        let err = tls_config(&resolve(config(TlsStrategy::Mtls))).unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(err.to_string().contains("HATCHET_CLIENT_TLS_CERT_FILE"), "{err}");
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
```

(먼저 `TOKEN` 상수의 payload가 주석의 JSON을 base64url(패딩 없음)로 인코딩한 것과 같은지 확인한다: `printf '%s' '{"sub":"t","server_url":"http://localhost:8888","grpc_broadcast_address":"localhost:7077"}' | base64 | tr '+/' '-_' | tr -d '='`. 다르면 명령의 출력으로 상수를 고친다.)

- [ ] **Step 3: 실패하는 테스트 — `client.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::TlsStrategy;

    const TOKEN: &str = "e30.eyJzdWIiOiJ0Iiwic2VydmVyX3VybCI6Imh0dHA6Ly9sb2NhbGhvc3Q6ODg4OCIsImdycGNfYnJvYWRjYXN0X2FkZHJlc3MiOiJsb2NhbGhvc3Q6NzA3NyJ9.sig";

    #[tokio::test]
    async fn builder_builds_a_client_exposing_its_config() {
        let client = Client::builder()
            .token(TOKEN)
            .namespace("dev")
            .tls(TlsStrategy::None)
            .build()
            .unwrap();
        assert_eq!(client.config().host_port(), "localhost:7077");
        assert_eq!(client.config().namespace(), "dev_");
        let _cheap_clone = client.clone();
    }

    #[tokio::test]
    async fn debug_output_does_not_contain_the_token() {
        let client = Client::builder().token(TOKEN).tls(TlsStrategy::None).build().unwrap();
        assert!(!format!("{client:?}").contains(TOKEN));
    }

    #[tokio::test(start_paused = true)]
    async fn engine_version_surfaces_a_grpc_error_when_nothing_listens() {
        let client = Client::builder()
            .token(TOKEN)
            .host_port("127.0.0.1:1")
            .tls(TlsStrategy::None)
            .build()
            .unwrap();
        let err = client.check_engine_version().await.unwrap_err();
        assert!(matches!(err, Error::Grpc(_)), "{err:?}");
    }
}
```

(마지막 테스트: 포트 1에는 아무것도 없으므로 `Unavailable` → 재시도 5회 후 `Error::Grpc`. 시계가 멈춰 있어 백오프 sleep은 즉시 지나간다. 만약 paused 시계가 실제 TCP connect와 맞물려 테스트가 멈추거나 불안정하면, `start_paused`를 떼지 말고 이 테스트만 지우고 보고서에 사유를 쓴다 — 실제 RPC 경로는 H4 testkit이 검증한다.)

- [ ] **Step 4: 실패 확인**

Run: `cargo test -p hatchet-client`
Expected: 컴파일 오류.

- [ ] **Step 5: 구현 — `version.rs`**

```rust
//! Engine version check.

use crate::{Error, Result};

/// The oldest Hatchet engine this SDK works with.
pub const MIN_ENGINE_VERSION: &str = "v0.80.0";

/// Fails unless `reported` (as returned by `Dispatcher/GetVersion`, e.g.
/// `"v0.107.0"`) is at least [`MIN_ENGINE_VERSION`].
pub(crate) fn ensure_supported(reported: &str) -> Result<()> {
    let found = parse(reported)?;
    let minimum = parse(MIN_ENGINE_VERSION).expect("MIN_ENGINE_VERSION is valid");
    if found < minimum {
        return Err(Error::UnsupportedEngine {
            found: reported.to_string(),
            minimum: MIN_ENGINE_VERSION.to_string(),
        });
    }
    Ok(())
}

/// `"v0.80.0-alpha.1"` → `(0, 80, 0)`. Pre-release tags are ignored.
fn parse(version: &str) -> Result<(u64, u64, u64)> {
    let invalid = || Error::InvalidEngineVersion(version.to_string());
    let core = version.strip_prefix('v').unwrap_or(version);
    let core = core.split_once('-').map_or(core, |(core, _)| core);
    let mut parts = core.split('.').map(|part| part.parse::<u64>().ok());
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(Some(major)), Some(Some(minor)), Some(Some(patch)), None) => Ok((major, minor, patch)),
        _ => Err(invalid()),
    }
}
```

- [ ] **Step 6: 구현 — `transport.rs`**

```rust
//! The gRPC channel: TLS, keepalive, and the bearer-token interceptor.

use std::path::Path;
use std::time::Duration;

use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use crate::{ClientConfig, Error, Result, TlsStrategy};

const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(60);

/// Every generated client is built over this service.
pub(crate) type GrpcService = InterceptedService<Channel, AuthInterceptor>;

/// Adds `authorization: Bearer <token>` to every call.
#[derive(Clone)]
pub(crate) struct AuthInterceptor {
    header: MetadataValue<Ascii>,
}

impl AuthInterceptor {
    pub(crate) fn new(token: &str) -> Result<Self> {
        let mut header: MetadataValue<Ascii> = format!("Bearer {token}")
            .parse()
            .map_err(|_| Error::Config("the API token contains characters that cannot be sent in a header".to_string()))?;
        header.set_sensitive(true);
        Ok(Self { header })
    }
}

impl tonic::service::Interceptor for AuthInterceptor {
    fn call(&mut self, mut request: tonic::Request<()>) -> std::result::Result<tonic::Request<()>, tonic::Status> {
        request.metadata_mut().insert("authorization", self.header.clone());
        Ok(request)
    }
}

/// Builds the lazily-connecting channel. Must be called inside a tokio runtime.
pub(crate) fn connect(config: &ClientConfig) -> Result<GrpcService> {
    let transport_error = |source| Error::Transport { address: config.host_port().to_string(), source };

    let mut endpoint = Endpoint::from_shared(endpoint_uri(config))
        .map_err(transport_error)?
        .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
        .keep_alive_timeout(KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true);
    if let Some(tls) = tls_config(config)? {
        endpoint = endpoint.tls_config(tls).map_err(transport_error)?;
    }

    let interceptor = AuthInterceptor::new(config.token())?;
    Ok(InterceptedService::new(endpoint.connect_lazy(), interceptor))
}

fn endpoint_uri(config: &ClientConfig) -> String {
    let host_port = config.host_port();
    let authority = host_port.split_once("://").map_or(host_port, |(_, rest)| rest);
    let scheme = match config.tls_strategy() {
        TlsStrategy::None => "http",
        TlsStrategy::Tls | TlsStrategy::Mtls => "https",
    };
    format!("{scheme}://{authority}")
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
```

(`transport_error` 클로저가 두 번 쓰여 move 문제가 나면 `fn`으로 바꾸거나 `&`로 캡처한다. `set_sensitive`가 `Debug`에서 값을 가리는지 여부와 무관하게 `Client`의 `Debug`는 아래처럼 수동 구현한다.)

- [ ] **Step 7: 구현 — `client.rs`와 `ClientBuilder::build`**

```rust
//! The entry point: one shared connection, handed to every generated client.

use std::fmt;
use std::sync::Arc;

use hatchet_proto::root::GetVersionRequest;
use hatchet_proto::root::dispatcher_client::DispatcherClient;
use tonic::codec::CompressionEncoding;

use crate::transport::{self, GrpcService};
use crate::{ClientBuilder, ClientConfig, Result, retry, version};

/// A connection to a Hatchet engine. Cheap to clone; clones share the
/// underlying gRPC channel.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    config: ClientConfig,
    service: GrpcService,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").field("config", &self.inner.config).finish_non_exhaustive()
    }
}

impl Client {
    /// Starts configuring a client. Equivalent to [`ClientConfig::builder`].
    pub fn builder() -> ClientBuilder {
        ClientConfig::builder()
    }

    /// Configures a client from `HATCHET_CLIENT_*` environment variables.
    ///
    /// Must be called inside a tokio runtime.
    pub fn from_env() -> Result<Self> {
        Self::new(ClientConfig::from_env()?)
    }

    /// Creates a client. The connection is established lazily, on the first
    /// call, so this succeeds even while the engine is unreachable.
    ///
    /// Must be called inside a tokio runtime.
    pub fn new(config: ClientConfig) -> Result<Self> {
        let service = transport::connect(&config)?;
        Ok(Self { inner: Arc::new(Inner { config, service }) })
    }

    /// The resolved configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.inner.config
    }

    /// The engine's version string, e.g. `"v0.107.0"`.
    pub async fn engine_version(&self) -> Result<String> {
        let response = retry::unary(|| {
            let mut dispatcher = self.dispatcher();
            async move { dispatcher.get_version(GetVersionRequest {}).await }
        })
        .await?;
        Ok(response.into_inner().version)
    }

    /// Fails with [`Error::UnsupportedEngine`](crate::Error::UnsupportedEngine)
    /// when the engine is older than [`MIN_ENGINE_VERSION`](crate::MIN_ENGINE_VERSION).
    pub async fn check_engine_version(&self) -> Result<()> {
        version::ensure_supported(&self.engine_version().await?)
    }

    pub(crate) fn dispatcher(&self) -> DispatcherClient<GrpcService> {
        DispatcherClient::new(self.inner.service.clone())
            .send_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Gzip)
    }
}
```

`config/mod.rs`의 `impl ClientBuilder`에 추가:

```rust
    /// Resolves the configuration and creates a [`Client`](crate::Client).
    ///
    /// Must be called inside a tokio runtime.
    pub fn build(self) -> Result<crate::Client> {
        crate::Client::new(self.build_config()?)
    }
```

`lib.rs` 최종:

```rust
//! Rust SDK for [Hatchet](https://hatchet.run): run workers and trigger tasks.
//!
//! Pre-alpha: configuration and connection only.
//!
//! ```no_run
//! # async fn example() -> hatchet_client::Result<()> {
//! let client = hatchet_client::Client::from_env()?;
//! client.check_engine_version().await?;
//! # Ok(())
//! # }
//! ```

mod client;
mod config;
mod error;
// Used by the worker (H5) and the run/event clients (H7); remove the allow then.
#[allow(dead_code)]
mod retry;
mod transport;
mod version;

pub use client::Client;
pub use config::{ClientBuilder, ClientConfig, TlsStrategy};
pub use error::{Error, Result};
pub use version::MIN_ENGINE_VERSION;
```

(Task 3에서 `retry::unary`가 쓰이기 시작하므로, dead_code 경고가 남는 항목에 한해서만 `allow`가 필요하다. 모듈 단위 `allow`를 유지해도 된다.)

- [ ] **Step 8: 통과 확인**

Run: `cargo test -p hatchet-client`
Expected: 모든 단위 테스트 + doctest(`no_run` 컴파일) PASS.

Run: `RUSTDOCFLAGS="-D warnings" cargo doc -p hatchet-client --no-deps`
Expected: 경고 없음.

- [ ] **Step 9: `docs/plans/carryover.md` 갱신**

`## H2에서` 절을 통째로 지우고, 그 자리에 아래를 넣는다:

```markdown
## H4에서
- testkit 자체 테스트에 `Client::check_engine_version`을 포함한다: 목 서버 버전 `v0.79.9` → `Error::UnsupportedEngine`, `v0.107.0` → 성공, 요청에 `authorization: Bearer <token>` 메타데이터가 실림. (H2에서는 서버가 없어 RPC 경로를 검증하지 못했다.)
```

- [ ] **Step 10: 전체 검사 후 커밋**

```bash
git add crates docs/plans/carryover.md
git commit -m "feat(client): gRPC transport, Client, and minimum engine version check"
```

---

## H2 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] 세 클레임 토큰 → 테넌트·서버 URL·gRPC 주소; 잘린 토큰·클레임 누락 → 명확한 오류 (`config::token`, `config` 테스트).
- [ ] 환경변수·명시 설정이 클레임을 덮어씀.
- [ ] 네임스페이스 `Dev` → `dev_`, 중복 접두 없음. (cron 미적용은 H3의 매핑 테스트에서 검증 — `apply_namespace`의 rustdoc에 명시.)
- [ ] 스트림 오류 분류 표의 각 코드 매핑.
- [ ] 백오프 상한 `min(30s, 1s·2ⁿ)`, 결과가 `[0, 상한]` (시드 고정).
- [ ] 버전 비교: `v0.79.9` 거부, `v0.80.0`·`v0.107.0` 허용, 파싱 불가 오류.
- [ ] fmt·clippy·test·기본 feature check 통과, `cargo doc` 경고 없음.
