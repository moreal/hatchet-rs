# H1 `hatchet-proto` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Hatchet v0.107.0의 proto 7개를 수정 없이 저장소에 복사하고, 커밋되는 prost·tonic 생성 코드(클라이언트 + feature `server`의 서버)를 가진 `hatchet-proto` 크레이트를 만든다.

**Architecture:** `xtask vendor-protos <tag>`는 `git` CLI로 공식 저장소를 sparse·shallow clone해 `api-contracts/`에 복사하고 `VERSION`을 쓴다. `xtask codegen`은 `protoc-bin-vendored` + `tonic-prost-build`로 `crates/hatchet-proto/src/gen/{_.rs,v1.rs}`를 만든다. 패키지 없는 proto가 `v1::…` 상대 경로로 v1 타입을 참조하므로 `lib.rs`는 `root` 모듈 안에 `v1`을 중첩한다. 결정성은 xtask의 테스트(임시 디렉터리에 다시 생성 → 커밋된 파일과 바이트 비교)로 `cargo test --workspace`에서 상시 검증한다.

**Tech Stack:** tonic 0.14, prost 0.14, tonic-prost 0.14, tonic-prost-build 0.14, protoc-bin-vendored 3, tempfile 3 (테스트).

**Spec:** `docs/2026-09-19-hatchet-rs-design.md` §2, §3.1. 단계 정의: `docs/2026-09-19-hatchet-rs-mvp.md` H1.

**사전 검증(컨트롤러가 스크래치 스파이크로 확인한 사실):** v0.107.0 태그 = 커밋 `22e6fc995227011818c676e04a97ff535fb73887`; `api-contracts/`의 `.proto`는 정확히 아래 7개; 아래 codegen 설정은 두 번 돌려 바이트 동일; 생성 코드는 `clippy -D warnings`·`RUSTDOCFLAGS=-D warnings cargo doc`에 경고 없음(tonic 기본 feature 필요 — 생성된 `connect()`가 `tonic::transport`를 씀); tonic 0.14.6의 MSRV는 1.88; 아래 경로 테스트 기법은 동작함.

## Global Constraints

- Rust edition 2024. tonic·prost는 같은 메이저 버전 계열(0.14)로 `[workspace.dependencies]`에서 한 번만 선언.
- proto는 v0.107.0의 `api-contracts/`를 **수정 없이** 복사한다. 생성 코드는 커밋하고, `hatchet-proto`에는 `build.rs`가 없으며 사용자 빌드에 `protoc`를 요구하지 않는다.
- 생성 파일(`crates/hatchet-proto/src/gen/*`)은 절대 손으로 고치지 않는다. lint 예외가 필요하면 `lib.rs`에서.
- 커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다. 참고는 공식 Hatchet 저장소만.
- `git push`, `cargo publish`, 태그 생성을 하지 않는다.
- 커밋 전 `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`, `cargo test --workspace --all-features --locked` 통과.
- 커밋 메시지 끝에 `Co-Authored-By: Claude Fable 5.1 <noreply@anthropic.com>`.
- 빌드 중 macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이므로 무시한다.

## File Structure

| 파일 | 책임 |
|---|---|
| `Cargo.toml` | `[workspace.dependencies]`, `rust-version = "1.88"` |
| `xtask/src/main.rs` | 하위 명령 분기, 워크스페이스 루트 계산 |
| `xtask/src/vendor.rs` | `vendor-protos`: clone → 복사 → `VERSION` |
| `xtask/src/codegen.rs` | `codegen`: proto → `src/gen`, 결정성 테스트 |
| `api-contracts/**` | 복사된 proto 7개, 상위 `LICENSE`, `VERSION` |
| `crates/hatchet-proto/src/lib.rs` | 모듈 배치와 재노출 |
| `crates/hatchet-proto/src/gen/{_.rs,v1.rs}` | 생성 코드(커밋) |
| `crates/hatchet-proto/tests/grpc_paths.rs` | gRPC 경로 5개 |
| `crates/hatchet-proto/tests/roundtrip.rs` | v1 타입을 참조하는 요청의 인코딩 왕복 |
| `.github/workflows/ci.yml` | `--locked`, `--all-features`, 동시성 취소, MSRV 잡 |

---

### Task 1: `xtask vendor-protos`와 proto 복사

**Files:**
- Modify: `Cargo.toml`, `xtask/Cargo.toml`, `xtask/src/main.rs`
- Create: `xtask/src/vendor.rs`
- Create (명령 실행 결과): `api-contracts/` 아래 proto 7개, `api-contracts/LICENSE`, `api-contracts/VERSION`

**Interfaces:**
- Consumes: H0의 `xtask` (`fn run(args: &[String]) -> Result<(), String>`).
- Produces:
  - `xtask/src/main.rs`: `fn workspace_root() -> PathBuf`, `fn run(args: &[String]) -> Result<(), String>` (하위 명령 `vendor-protos`; Task 2가 `codegen`을 같은 `match`에 추가).
  - `xtask/src/vendor.rs`: `pub const PROTO_FILES: [&str; 7]` (api-contracts 기준 상대 경로 — Task 2의 codegen이 그대로 사용), `pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String>`.
  - `api-contracts/VERSION` 형식: `tag: <tag>\ncommit: <40자 sha>\nsource: <url>\n`.

- [ ] **Step 1: 루트 `Cargo.toml`을 아래로 교체**

```toml
[workspace]
resolver = "3"
members = ["crates/*", "xtask"]

[workspace.package]
version = "0.1.0"
edition = "2024"
# tonic 0.14 requires Rust 1.88.
rust-version = "1.88"
license = "MIT OR Apache-2.0"
repository = "https://github.com/moreal/hatchet-rs"

[workspace.dependencies]
prost = "0.14"
prost-types = "0.14"
tonic = "0.14"
tonic-prost = "0.14"
tonic-prost-build = "0.14"
protoc-bin-vendored = "3"
tempfile = "3"
```

- [ ] **Step 2: `xtask/Cargo.toml`을 아래로 교체**

```toml
[package]
name = "xtask"
version = "0.0.0"
edition.workspace = true
rust-version.workspace = true
license.workspace = true
publish = false

[dev-dependencies]
tempfile.workspace = true
```

- [ ] **Step 3: 실패하는 테스트 — `xtask/src/vendor.rs`를 테스트만으로 생성**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Builds a fake upstream checkout containing every expected proto, the
    /// upstream LICENSE, and one file that must not be copied.
    fn fake_checkout() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for file in PROTO_FILES {
            let path = dir.path().join("api-contracts").join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, format!("// {file}\n")).unwrap();
        }
        let openapi = dir.path().join("api-contracts/openapi/openapi.yaml");
        fs::create_dir_all(openapi.parent().unwrap()).unwrap();
        fs::write(openapi, "openapi: 3.1.0\n").unwrap();
        fs::write(dir.path().join("LICENSE"), "MIT upstream\n").unwrap();
        dir
    }

    #[test]
    fn install_copies_exactly_the_protos_license_and_version() {
        let checkout = fake_checkout();
        let dest_parent = tempfile::tempdir().unwrap();
        let dest = dest_parent.path().join("api-contracts");

        install(checkout.path(), &dest, "v0.107.0", "22e6fc9").unwrap();

        for file in PROTO_FILES {
            assert_eq!(
                fs::read_to_string(dest.join(file)).unwrap(),
                format!("// {file}\n")
            );
        }
        assert_eq!(fs::read_to_string(dest.join("LICENSE")).unwrap(), "MIT upstream\n");
        assert_eq!(
            fs::read_to_string(dest.join("VERSION")).unwrap(),
            "tag: v0.107.0\ncommit: 22e6fc9\nsource: https://github.com/hatchet-dev/hatchet.git\n"
        );
        assert!(!dest.join("openapi").exists());
    }

    #[test]
    fn install_removes_files_left_over_from_a_previous_version() {
        let checkout = fake_checkout();
        let dest_parent = tempfile::tempdir().unwrap();
        let dest = dest_parent.path().join("api-contracts");
        fs::create_dir_all(dest.join("old")).unwrap();
        fs::write(dest.join("old/removed.proto"), "stale").unwrap();

        install(checkout.path(), &dest, "v0.107.0", "22e6fc9").unwrap();

        assert!(!dest.join("old").exists());
    }

    #[test]
    fn install_names_the_missing_proto() {
        let checkout = fake_checkout();
        fs::remove_file(checkout.path().join("api-contracts/v1/dispatcher.proto")).unwrap();
        let dest_parent = tempfile::tempdir().unwrap();

        let err = install(
            checkout.path(),
            &dest_parent.path().join("api-contracts"),
            "v0.107.0",
            "22e6fc9",
        )
        .unwrap_err();

        assert!(err.contains("v1/dispatcher.proto"), "{err}");
    }

    #[test]
    fn run_requires_a_tag() {
        let root = tempfile::tempdir().unwrap();
        let err = run(&[], root.path()).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }
}
```

`xtask/src/main.rs` 맨 위에 `mod vendor;` 추가.

- [ ] **Step 4: 실패 확인**

Run: `cargo test -p xtask`
Expected: 컴파일 오류 — `PROTO_FILES`, `install`, `run`을 찾을 수 없음.

- [ ] **Step 5: 구현 — `xtask/src/vendor.rs`의 테스트 모듈 위에 추가**

```rust
//! `cargo xtask vendor-protos <tag>`: copy the Hatchet protos, unmodified,
//! from the official repository at `<tag>` into `api-contracts/`.

use std::fs;
use std::path::Path;
use std::process::Command;

pub const UPSTREAM: &str = "https://github.com/hatchet-dev/hatchet.git";

/// Every proto the SDK compiles, relative to `api-contracts/`.
pub const PROTO_FILES: [&str; 7] = [
    "dispatcher/dispatcher.proto",
    "events/events.proto",
    "workflows/workflows.proto",
    "v1/workflows.proto",
    "v1/dispatcher.proto",
    "v1/shared/condition.proto",
    "v1/shared/trigger.proto",
];

pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String> {
    let [tag] = args else {
        return Err("usage: cargo xtask vendor-protos <tag>".to_string());
    };

    let checkout = std::env::temp_dir().join(format!("hatchet-vendor-{}", std::process::id()));
    if checkout.exists() {
        fs::remove_dir_all(&checkout).map_err(|e| format!("clearing {}: {e}", checkout.display()))?;
    }

    let result = clone_at(tag, &checkout).and_then(|commit| {
        install(&checkout, &workspace_root.join("api-contracts"), tag, &commit)?;
        println!("vendored {tag} ({commit}) into api-contracts/");
        Ok(())
    });
    let _ = fs::remove_dir_all(&checkout);
    result
}

/// Sparse, shallow clone of `tag`; returns the commit it points at.
fn clone_at(tag: &str, checkout: &Path) -> Result<String, String> {
    git(&[
        "clone", "--quiet", "--depth", "1", "--branch", tag, "--filter=blob:none", "--sparse",
        UPSTREAM, &checkout.to_string_lossy(),
    ])?;
    let dir = checkout.to_string_lossy();
    git(&["-C", &dir, "sparse-checkout", "set", "api-contracts"])?;
    Ok(git(&["-C", &dir, "rev-parse", "HEAD"])?.trim().to_string())
}

fn git(args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(args)
        .output()
        .map_err(|e| format!("running git: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Replaces `dest` with the protos and LICENSE from `checkout`, plus a
/// `VERSION` file recording where they came from.
fn install(checkout: &Path, dest: &Path, tag: &str, commit: &str) -> Result<(), String> {
    if dest.exists() {
        fs::remove_dir_all(dest).map_err(|e| format!("clearing {}: {e}", dest.display()))?;
    }
    for file in PROTO_FILES {
        copy(&checkout.join("api-contracts").join(file), &dest.join(file))?;
    }
    copy(&checkout.join("LICENSE"), &dest.join("LICENSE"))?;
    let version = format!("tag: {tag}\ncommit: {commit}\nsource: {UPSTREAM}\n");
    fs::write(dest.join("VERSION"), version).map_err(|e| format!("writing VERSION: {e}"))
}

fn copy(from: &Path, to: &Path) -> Result<(), String> {
    let parent = to.parent().expect("destination has a parent");
    fs::create_dir_all(parent).map_err(|e| format!("creating {}: {e}", parent.display()))?;
    fs::copy(from, to)
        .map(drop)
        .map_err(|e| format!("copying {}: {e}", from.display()))
}
```

(`cargo fmt`가 `git(&[...])` 인자 배열을 다시 줄바꿈할 수 있다 — fmt 결과를 따른다.)

- [ ] **Step 6: `xtask/src/main.rs`의 `USAGE`와 `run`을 교체하고 `workspace_root` 추가** (기존 테스트 2개와 `main`은 그대로)

```rust
mod vendor;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "usage: cargo xtask <subcommand>

subcommands:
  vendor-protos <tag>   copy api-contracts/ protos from the official Hatchet repository";

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask lives one level below the workspace root")
        .to_path_buf()
}

fn run(args: &[String]) -> Result<(), String> {
    match args.split_first() {
        None => Err(USAGE.to_string()),
        Some((subcommand, rest)) => match subcommand.as_str() {
            "vendor-protos" => vendor::run(rest, &workspace_root()),
            other => Err(format!("unknown subcommand `{other}`\n\n{USAGE}")),
        },
    }
}
```

- [ ] **Step 7: 통과 확인**

Run: `cargo test -p xtask`
Expected: 6개 PASS (기존 2 + 신규 4).

- [ ] **Step 8: 실제로 proto를 복사**

Run: `cargo xtask vendor-protos v0.107.0`
Expected: `vendored v0.107.0 (22e6fc995227011818c676e04a97ff535fb73887) into api-contracts/`

Run: `find api-contracts -type f | sort && cat api-contracts/VERSION`
Expected: proto 7개 + `LICENSE` + `VERSION`, 커밋이 `22e6fc995227011818c676e04a97ff535fb73887`. 다르면 멈추고 BLOCKED로 보고한다.

- [ ] **Step 9: 검사 후 커밋**

Run: `cargo fmt --all --check && cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && cargo test --workspace --all-features --locked`
(`Cargo.lock`이 바뀌었으므로 `--locked`가 실패하면 먼저 `cargo check --workspace`로 lock을 갱신한 뒤 다시 실행.)

```bash
git add Cargo.toml Cargo.lock xtask api-contracts
git commit -m "feat(xtask): vendor-protos and Hatchet v0.107.0 api-contracts"
```

---

### Task 2: `xtask codegen`, 생성 코드, `hatchet-proto` 공개 모듈과 테스트, CI

**Files:**
- Create: `xtask/src/codegen.rs`
- Modify: `xtask/Cargo.toml`, `xtask/src/main.rs`
- Modify: `crates/hatchet-proto/Cargo.toml`, `crates/hatchet-proto/src/lib.rs`
- Create (명령 실행 결과): `crates/hatchet-proto/src/gen/_.rs`, `crates/hatchet-proto/src/gen/v1.rs`
- Create: `crates/hatchet-proto/tests/grpc_paths.rs`, `crates/hatchet-proto/tests/roundtrip.rs`
- Modify: `.github/workflows/ci.yml`, `AGENTS.md`, `README.md`

**Interfaces:**
- Consumes: Task 1의 `vendor::PROTO_FILES`, `workspace_root()`, `api-contracts/`.
- Produces:
  - `xtask/src/codegen.rs`: `pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String>`, `fn generate(api_contracts: &Path, out_dir: &Path) -> Result<(), String>`.
  - `hatchet_proto::root` (패키지 없는 proto: `Dispatcher`, `EventsService`, `WorkflowService`), `hatchet_proto::root::v1` = `hatchet_proto::v1` (`AdminService`, `V1Dispatcher`, 공유 타입), 재노출 `hatchet_proto::{prost, prost_types, tonic}`, feature `server`(서버 트레이트·`*_server` 모듈).

- [ ] **Step 1: `xtask/Cargo.toml`에 의존성 추가** (`[dev-dependencies]` 위에)

```toml
[dependencies]
protoc-bin-vendored.workspace = true
tonic-prost-build.workspace = true
```

- [ ] **Step 2: 실패하는 테스트 — `xtask/src/codegen.rs`를 테스트만으로 생성**, `main.rs`에 `mod codegen;` 추가

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn workspace_root() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf()
    }

    /// Determinism and freshness in one: regenerating from the vendored
    /// protos must reproduce the committed files byte for byte.
    #[test]
    fn committed_code_matches_a_fresh_generation() {
        let root = workspace_root();
        let fresh = tempfile::tempdir().unwrap();

        generate(&root.join("api-contracts"), fresh.path()).unwrap();

        let committed = root.join(GEN_DIR);
        let mut names: Vec<_> = fs::read_dir(fresh.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["_.rs", "v1.rs"]);
        for name in names {
            assert!(
                fs::read(fresh.path().join(&name)).unwrap()
                    == fs::read(committed.join(&name)).unwrap(),
                "{} is stale; run `cargo xtask codegen`",
                name.to_string_lossy()
            );
        }
    }

    #[test]
    fn run_rejects_arguments() {
        let err = run(&["extra".to_string()], &workspace_root()).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }
}
```

- [ ] **Step 3: 실패 확인**

Run: `cargo test -p xtask codegen`
Expected: 컴파일 오류 — `generate`, `GEN_DIR`, `run` 없음.

- [ ] **Step 4: 구현 — 테스트 모듈 위에 추가**

```rust
//! `cargo xtask codegen`: generate the committed prost/tonic code in
//! `crates/hatchet-proto/src/gen/` from `api-contracts/`.

use std::fs;
use std::path::Path;

use crate::vendor::PROTO_FILES;

const GEN_DIR: &str = "crates/hatchet-proto/src/gen";

pub fn run(args: &[String], workspace_root: &Path) -> Result<(), String> {
    if !args.is_empty() {
        return Err("usage: cargo xtask codegen".to_string());
    }
    let out_dir = workspace_root.join(GEN_DIR);
    if out_dir.exists() {
        fs::remove_dir_all(&out_dir).map_err(|e| format!("clearing {}: {e}", out_dir.display()))?;
    }
    fs::create_dir_all(&out_dir).map_err(|e| format!("creating {}: {e}", out_dir.display()))?;
    generate(&workspace_root.join("api-contracts"), &out_dir)?;
    println!("generated {GEN_DIR}/");
    Ok(())
}

/// Compiles every proto in one pass with `api_contracts` as the include root.
/// Server code is generated too, behind the `server` feature (mock servers).
fn generate(api_contracts: &Path, out_dir: &Path) -> Result<(), String> {
    let protoc = protoc_bin_vendored::protoc_bin_path().map_err(|e| format!("locating protoc: {e}"))?;
    // SAFETY: xtask is single-threaded here; nothing reads the environment concurrently.
    unsafe { std::env::set_var("PROTOC", protoc) };

    let protos = PROTO_FILES.map(|file| api_contracts.join(file));
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .server_mod_attribute(".", "#[cfg(feature = \"server\")]")
        .out_dir(out_dir)
        .compile_protos(&protos, &[api_contracts.to_path_buf()])
        .map_err(|e| format!("compiling protos: {e}"))
}
```

주의: `cargo test`는 테스트를 스레드로 병렬 실행하므로 SAFETY 주석이 테스트 문맥에서도 참이어야 한다. 이 크레이트에서 환경변수를 읽거나 쓰는 테스트는 `committed_code_matches_a_fresh_generation` 하나뿐이고, 설정 값도 항상 같다. 주석을 이 사실에 맞게 다듬는다: `// SAFETY: the only environment access in this binary; always the same value.`

`main.rs`의 `run`에 `"codegen" => codegen::run(rest, &workspace_root()),` 를 추가하고 `USAGE`에 한 줄 추가:

```
  codegen               regenerate crates/hatchet-proto/src/gen/ from api-contracts/
```

- [ ] **Step 5: 코드 생성**

Run: `cargo xtask codegen && ls crates/hatchet-proto/src/gen`
Expected: `_.rs  v1.rs`

- [ ] **Step 6: xtask 테스트 통과 확인**

Run: `cargo test -p xtask`
Expected: 8개 PASS.

- [ ] **Step 7: `crates/hatchet-proto/Cargo.toml`을 아래로 교체**

```toml
[package]
name = "hatchet-proto"
description = "Generated prost/tonic code for the Hatchet gRPC API"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
repository.workspace = true

[features]
# Generated tonic server traits, for building mock engines in tests.
server = []

[dependencies]
prost.workspace = true
prost-types.workspace = true
tonic.workspace = true
tonic-prost.workspace = true

[dev-dependencies]
http = "1"
tokio = { version = "1", features = ["macros", "rt"] }
tower = "0.5"
```

- [ ] **Step 8: 실패하는 테스트 — `crates/hatchet-proto/tests/grpc_paths.rs`**

```rust
//! The generated clients must call the exact gRPC paths the engine serves.

use std::convert::Infallible;
use std::future::{Ready, ready};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use hatchet_proto::root::dispatcher_client::DispatcherClient;
use hatchet_proto::root::events_service_client::EventsServiceClient;
use hatchet_proto::root::workflow_service_client::WorkflowServiceClient;
use hatchet_proto::tonic::body::Body;
use hatchet_proto::v1::admin_service_client::AdminServiceClient;
use hatchet_proto::{root, v1};

/// A transport that records the requested path and answers UNIMPLEMENTED.
#[derive(Clone, Default)]
struct PathRecorder {
    seen: Arc<Mutex<Option<String>>>,
}

impl PathRecorder {
    fn path(&self) -> String {
        self.seen.lock().unwrap().clone().expect("no request was sent")
    }
}

impl tower::Service<http::Request<Body>> for PathRecorder {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        *self.seen.lock().unwrap() = Some(request.uri().path().to_string());
        let response = http::Response::builder()
            .header("content-type", "application/grpc")
            .header("grpc-status", "12")
            .body(Body::empty())
            .unwrap();
        ready(Ok(response))
    }
}

#[tokio::test]
async fn dispatcher_register() {
    let recorder = PathRecorder::default();
    let mut client = DispatcherClient::new(recorder.clone());
    let _ = client.register(root::WorkerRegisterRequest::default()).await;
    assert_eq!(recorder.path(), "/Dispatcher/Register");
}

#[tokio::test]
async fn dispatcher_listen_v2() {
    let recorder = PathRecorder::default();
    let mut client = DispatcherClient::new(recorder.clone());
    let _ = client.listen_v2(root::WorkerListenRequest::default()).await;
    assert_eq!(recorder.path(), "/Dispatcher/ListenV2");
}

#[tokio::test]
async fn events_push() {
    let recorder = PathRecorder::default();
    let mut client = EventsServiceClient::new(recorder.clone());
    let _ = client.push(root::PushEventRequest::default()).await;
    assert_eq!(recorder.path(), "/EventsService/Push");
}

#[tokio::test]
async fn workflow_service_trigger_workflow() {
    let recorder = PathRecorder::default();
    let mut client = WorkflowServiceClient::new(recorder.clone());
    let _ = client.trigger_workflow(v1::TriggerWorkflowRequest::default()).await;
    assert_eq!(recorder.path(), "/WorkflowService/TriggerWorkflow");
}

#[tokio::test]
async fn v1_admin_put_workflow() {
    let recorder = PathRecorder::default();
    let mut client = AdminServiceClient::new(recorder.clone());
    let _ = client.put_workflow(v1::CreateWorkflowVersionRequest::default()).await;
    assert_eq!(recorder.path(), "/v1.AdminService/PutWorkflow");
}
```

- [ ] **Step 9: 실패하는 테스트 — `crates/hatchet-proto/tests/roundtrip.rs`**

```rust
//! `WorkflowService` requests are declared without a proto package but are
//! built from `v1` types; both halves must compile together and round-trip.

use std::collections::HashMap;

use hatchet_proto::prost::Message;
use hatchet_proto::{root, v1};

#[test]
fn bulk_trigger_request_round_trips_with_its_v1_types() {
    let request = root::BulkTriggerWorkflowRequest {
        workflows: vec![v1::TriggerWorkflowRequest {
            name: "dev_agent-run".to_string(),
            input: r#"{"repo":"hatchet-rs"}"#.to_string(),
            child_index: Some(2),
            priority: Some(3),
            desired_worker_labels: HashMap::from([(
                "os".to_string(),
                v1::DesiredWorkerLabels {
                    str_value: Some("macos".to_string()),
                    required: Some(true),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }],
    };

    let bytes = request.encode_to_vec();
    let decoded = root::BulkTriggerWorkflowRequest::decode(bytes.as_slice()).unwrap();

    assert_eq!(decoded, request);
    assert!(!bytes.is_empty());
}

#[cfg(feature = "server")]
#[test]
fn server_traits_exist_behind_the_server_feature() {
    fn assert_trait<T: ?Sized>() {}
    assert_trait::<dyn root::dispatcher_server::Dispatcher>();
    assert_trait::<dyn root::events_service_server::EventsService>();
    assert_trait::<dyn root::workflow_service_server::WorkflowService>();
    assert_trait::<dyn v1::admin_service_server::AdminService>();
}
```

(`dyn Trait`이 dyn-호환이 아니라는 컴파일 오류가 나면 — 스트림 연관 타입 때문에 그럴 수 있다 — 해당 테스트를 아래로 바꾼다. 모듈·타입 존재만 확인하는 것이 목적이다.)

```rust
#[cfg(feature = "server")]
#[test]
fn server_modules_exist_behind_the_server_feature() {
    use std::any::type_name;
    struct Nothing;
    assert!(type_name::<root::dispatcher_server::DispatcherServer<Nothing>>().contains("DispatcherServer"));
    assert!(type_name::<root::events_service_server::EventsServiceServer<Nothing>>().contains("EventsServiceServer"));
    assert!(type_name::<root::workflow_service_server::WorkflowServiceServer<Nothing>>().contains("WorkflowServiceServer"));
    assert!(type_name::<v1::admin_service_server::AdminServiceServer<Nothing>>().contains("AdminServiceServer"));
}
```

- [ ] **Step 10: 실패 확인**

Run: `cargo test -p hatchet-proto --all-features`
Expected: 컴파일 오류 — `hatchet_proto::root` 없음.

- [ ] **Step 11: `crates/hatchet-proto/src/lib.rs`를 아래로 교체**

```rust
//! Generated prost/tonic code for the [Hatchet](https://hatchet.run) gRPC API.
//!
//! The code under `src/gen/` is generated from the protos in `api-contracts/`
//! (copied unmodified from the official Hatchet repository) by
//! `cargo xtask codegen`, and committed, so building this crate never needs
//! `protoc`.
//!
//! # Layout
//!
//! Three Hatchet protos (`dispatcher`, `events`, `workflows`) declare no
//! `package`, and `workflows` refers to `v1` types by relative path. The
//! [`v1`] module is therefore nested inside [`root`], and re-exported at the
//! crate root for convenience:
//!
//! | gRPC service | Module |
//! |---|---|
//! | `/Dispatcher/…`, `/EventsService/…`, `/WorkflowService/…` | [`root`] |
//! | `/v1.AdminService/…`, `/v1.V1Dispatcher/…` | [`v1`] |
//!
//! # Features
//!
//! - `server`: also compile the generated tonic server traits, which is
//!   useful for building a mock engine in tests.

pub use prost;
pub use prost_types;
pub use tonic;

/// Messages and services from the protos that declare no `package`.
#[allow(missing_docs, clippy::all, rustdoc::all)]
pub mod root {
    include!("gen/_.rs");

    /// Messages and services from the `v1` proto package.
    pub mod v1 {
        include!("gen/v1.rs");
    }
}

pub use root::v1;
```

(스파이크에서는 `#[allow]` 없이도 clippy·rustdoc 경고가 없었다. 이 `allow`는 새 툴체인의 lint로 생성 코드가 CI를 깨지 않게 하는 안전망이며, 생성 파일을 고치지 않는다는 제약을 지킨다. `clippy::all`/`rustdoc::all` 자체가 경고를 내면 그 항목만 뺀다.)

- [ ] **Step 12: 통과 확인**

Run: `cargo test -p hatchet-proto --all-features`
Expected: `grpc_paths` 5개, `roundtrip` 2개 PASS.

Run: `cargo test -p hatchet-proto`
Expected: `roundtrip` 1개(서버 테스트 제외), `grpc_paths` 5개 PASS.

Run: `RUSTDOCFLAGS="-D warnings" cargo doc -p hatchet-proto --no-deps --all-features`
Expected: 경고 없음.

- [ ] **Step 13: `.github/workflows/ci.yml`을 아래로 교체**

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:

permissions:
  contents: read

concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: true

env:
  CARGO_TERM_COLOR: always

jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with:
          components: rustfmt, clippy
      - uses: Swatinem/rust-cache@v2
      - run: cargo fmt --all --check
      - run: cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
      - run: cargo test --workspace --all-features --locked

  msrv:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@master
        with:
          toolchain: "1.88"
      - uses: Swatinem/rust-cache@v2
      - run: cargo check --workspace --all-features --locked
```

- [ ] **Step 14: 문서 갱신**

`AGENTS.md`와 `README.md`의 세 검사 명령 블록을 아래로 교체:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
```

`AGENTS.md`의 마지막 줄 `Repo tasks run through ...`를 아래로 교체:

```markdown
Repo tasks run through `cargo xtask <subcommand>`:

- `cargo xtask vendor-protos <tag>` copies the protos from the official repository into `api-contracts/` (never edit them by hand).
- `cargo xtask codegen` regenerates `crates/hatchet-proto/src/gen/` (never edit it by hand; a test fails if it is stale).

Proto update procedure: `vendor-protos <tag>` → `codegen` → all tests → commit.
```

- [ ] **Step 15: 전체 검사, MSRV 확인, 커밋**

Run: `cargo fmt --all --check && cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && cargo test --workspace --all-features --locked`
Expected: 모두 성공.

Run: `cargo xtask codegen && git status --short crates/hatchet-proto/src/gen`
Expected: 변경 없음(결정성).

Run (가능하면): `rustup toolchain install 1.88 --profile minimal && cargo +1.88 check --workspace --all-features --locked`
Expected: 성공. 툴체인을 설치할 수 없으면 건너뛰고 보고서에 "MSRV 미검증"이라고 쓴다. 의존성의 MSRV 때문에 실패하면 고치지 말고 DONE_WITH_CONCERNS로 오류 원문을 보고한다.

```bash
git add Cargo.lock xtask crates/hatchet-proto .github AGENTS.md README.md
git commit -m "feat(proto): generate and commit prost/tonic code for Hatchet v0.107.0"
```

---

## H1 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] `cargo xtask codegen` 재실행 후 `git status --short`가 비어 있음.
- [ ] `grpc_paths` 테스트 5개 경로 통과: `/Dispatcher/Register`, `/Dispatcher/ListenV2`, `/EventsService/Push`, `/WorkflowService/TriggerWorkflow`, `/v1.AdminService/PutWorkflow`.
- [ ] `roundtrip` 테스트 통과.
- [ ] `api-contracts/`의 proto 7개가 상위 v0.107.0과 바이트 동일, `VERSION`에 태그·커밋 기록.
- [ ] fmt·clippy·test 3종 통과. `hatchet-proto`에 `build.rs` 없음.
- [ ] `docs/plans/carryover.md`의 H1 항목 제거.
