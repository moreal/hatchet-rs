# H0 저장소 준비 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 빈 크레이트 두 개(`hatchet-proto`, `hatchet-client`)와 `xtask`를 가진 Cargo 워크스페이스, 라이선스·README·AGENTS.md·CI·`.gitignore`를 만들어 CI 명령 3종이 통과하게 한다.

**Architecture:** 루트 `Cargo.toml`은 가상 워크스페이스(members `crates/*`, `xtask`)이고 공통 패키지 메타데이터는 `[workspace.package]`로 상속한다. H0에서는 외부 의존성을 추가하지 않는다(의존성은 필요한 단계에서 추가, YAGNI). `xtask`는 게시하지 않는 바이너리이며 `cargo xtask` 별칭으로 실행한다.

**Tech Stack:** Rust 1.98 (edition 2024, resolver 3), GitHub Actions.

**Spec:** `docs/2026-09-19-hatchet-rs-design.md` §3, 단계 정의는 `docs/2026-09-19-hatchet-rs-mvp.md` H0.

## Global Constraints

- Rust edition 2024. 라이선스 `MIT OR Apache-2.0`.
- 커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 복사하지 않는다.
- crates.io 게시, 원격 저장소 푸시, 태그 푸시를 하지 않는다. `git push`·`cargo publish`를 실행하지 않는다.
- 모든 커밋 전에 `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` 통과.
- 커밋 메시지 끝에 `Co-Authored-By: Claude Fable 5.1 <noreply@anthropic.com>`.

## File Structure

| 파일 | 책임 |
|---|---|
| `Cargo.toml` | 가상 워크스페이스, 공통 패키지 메타데이터 |
| `.cargo/config.toml` | `cargo xtask` 별칭 |
| `crates/hatchet-proto/{Cargo.toml,src/lib.rs}` | 빈 라이브러리 (H1에서 생성 코드) |
| `crates/hatchet-client/{Cargo.toml,src/lib.rs}` | 빈 라이브러리 (공개 SDK) |
| `xtask/{Cargo.toml,src/main.rs}` | 하위 명령 분기만 있는 바이너리 (H1에서 `vendor-protos`, `codegen`) |
| `.gitignore`, `LICENSE-MIT`, `LICENSE-APACHE`, `README.md`, `AGENTS.md` | 저장소 메타 |
| `.github/workflows/ci.yml` | fmt·clippy·test |

---

### Task 1: Cargo 워크스페이스와 빈 크레이트

**Files:**
- Create: `Cargo.toml`, `.cargo/config.toml`, `.gitignore`
- Create: `crates/hatchet-proto/Cargo.toml`, `crates/hatchet-proto/src/lib.rs`
- Create: `crates/hatchet-client/Cargo.toml`, `crates/hatchet-client/src/lib.rs`
- Create: `xtask/Cargo.toml`, `xtask/src/main.rs`

**Interfaces:**
- Consumes: 없음.
- Produces: 패키지 이름 `hatchet-proto`, `hatchet-client`, `xtask`; 별칭 `cargo xtask <subcommand>`; `xtask`의 `fn run(args: &[String]) -> Result<(), String>` (H1에서 하위 명령을 여기에 추가).

- [ ] **Step 1: 루트 `Cargo.toml`**

```toml
[workspace]
resolver = "3"
members = ["crates/*", "xtask"]

[workspace.package]
version = "0.1.0"
edition = "2024"
rust-version = "1.85"
license = "MIT OR Apache-2.0"
repository = "https://github.com/moreal/hatchet-rs"
```

- [ ] **Step 2: `.cargo/config.toml`**

```toml
[alias]
xtask = "run --package xtask --"
```

- [ ] **Step 3: `.gitignore`**

```gitignore
/target
.DS_Store
.env
```

(`Cargo.lock`은 커밋한다 — 워크스페이스에 바이너리 `xtask`가 있고 CI 재현성을 위해.)

- [ ] **Step 4: `crates/hatchet-proto`**

`crates/hatchet-proto/Cargo.toml`:

```toml
[package]
name = "hatchet-proto"
description = "Generated prost/tonic code for the Hatchet gRPC API"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
repository.workspace = true
```

`crates/hatchet-proto/src/lib.rs`:

```rust
//! Generated prost/tonic code for the Hatchet gRPC API.
//!
//! Pre-alpha: the generated modules are added in a later milestone.
```

- [ ] **Step 5: `crates/hatchet-client`**

`crates/hatchet-client/Cargo.toml`:

```toml
[package]
name = "hatchet-client"
description = "Rust SDK for Hatchet: run workers and trigger tasks"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
repository.workspace = true
```

`crates/hatchet-client/src/lib.rs`:

```rust
//! Rust SDK for [Hatchet](https://hatchet.run): run workers and trigger tasks.
//!
//! Pre-alpha: no public API yet.
```

- [ ] **Step 6: `xtask` — 실패하는 테스트부터**

`xtask/Cargo.toml`:

```toml
[package]
name = "xtask"
version = "0.0.0"
edition.workspace = true
license.workspace = true
publish = false
```

`xtask/src/main.rs` (테스트만 먼저, `run`은 아직 없음):

```rust
#[cfg(test)]
mod tests {
    use super::run;

    #[test]
    fn no_subcommand_is_an_error_listing_usage() {
        let err = run(&[]).unwrap_err();
        assert!(err.contains("usage"), "{err}");
    }

    #[test]
    fn unknown_subcommand_is_an_error_naming_it() {
        let err = run(&["bogus".to_string()]).unwrap_err();
        assert!(err.contains("bogus"), "{err}");
    }
}
```

- [ ] **Step 7: 실패 확인**

Run: `cargo test -p xtask`
Expected: 컴파일 오류 — `run`을 찾을 수 없음 (그리고 `main` 없음).

- [ ] **Step 8: 최소 구현** — 테스트 모듈 위에 추가:

```rust
use std::process::ExitCode;

const USAGE: &str = "usage: cargo xtask <subcommand>\n\nNo subcommands are available yet.";

fn run(args: &[String]) -> Result<(), String> {
    match args.first().map(String::as_str) {
        None => Err(USAGE.to_string()),
        Some(other) => Err(format!("unknown subcommand `{other}`\n\n{USAGE}")),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}
```

- [ ] **Step 9: 통과 확인**

Run: `cargo test --workspace`
Expected: xtask 테스트 2개 PASS, 나머지 크레이트 0개.

Run: `cargo xtask; echo "exit=$?"`
Expected: usage 출력, `exit=1`.

- [ ] **Step 10: 세 가지 검사 후 커밋**

Run: `cargo fmt --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace`
Expected: 모두 성공.

```bash
git add Cargo.toml Cargo.lock .cargo .gitignore crates xtask
git commit -m "chore: scaffold workspace with hatchet-proto, hatchet-client, xtask"
```

---

### Task 2: 라이선스·README·AGENTS.md·CI

**Files:**
- Create: `LICENSE-MIT`, `LICENSE-APACHE`, `README.md`, `AGENTS.md`, `.github/workflows/ci.yml`

**Interfaces:**
- Consumes: Task 1의 워크스페이스(CI 명령이 돌 대상).
- Produces: CI 잡 이름 `check` (H8에서 통합 테스트 잡을 같은 파일에 추가).

- [ ] **Step 1: `LICENSE-MIT`**

```text
MIT License

Copyright (c) 2026 Lee Dogeon

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

- [ ] **Step 2: `LICENSE-APACHE`** — 표준 전문을 그대로 내려받는다(직접 타이핑하지 않는다).

Run: `curl -fsSL https://www.apache.org/licenses/LICENSE-2.0.txt -o LICENSE-APACHE && head -3 LICENSE-APACHE && wc -l LICENSE-APACHE`
Expected: "Apache License / Version 2.0, January 2004" 헤더, 약 202줄.

- [ ] **Step 3: `README.md`**

```markdown
# hatchet-rs

Rust SDK for [Hatchet](https://hatchet.run), the self-hosted task queue and
workflow engine: attach Rust workers to a Hatchet engine and trigger tasks.

> **Status: pre-alpha.** Nothing is published yet and there is no usable API.
> The design is in [`docs/2026-09-19-hatchet-rs-design.md`](docs/2026-09-19-hatchet-rs-design.md)
> and the milestone plan in [`docs/2026-09-19-hatchet-rs-mvp.md`](docs/2026-09-19-hatchet-rs-mvp.md).

## Crates

| Crate | Purpose |
|---|---|
| `hatchet-client` | Public SDK: configuration, task/workflow declaration, worker runtime, triggering |
| `hatchet-proto` | Generated prost/tonic code for the Hatchet gRPC API (committed; no `protoc` needed) |

Written from scratch against the official Hatchet repository (v0.107.0 protos
and the Go/Python/TypeScript SDKs). Minimum supported engine: v0.80.0.

## Development

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.
```

- [ ] **Step 4: `AGENTS.md`**

```markdown
# AGENTS.md

Rust SDK for Hatchet (`hatchet-client`, `hatchet-proto`). Design:
`docs/2026-09-19-hatchet-rs-design.md`. Milestones: `docs/2026-09-19-hatchet-rs-mvp.md`.
Per-milestone code-level plans live in `docs/plans/`.

## Constraints

- Rust edition 2024, tokio, tonic + prost (same major line), `tracing`, `thiserror`, `serde`/`serde_json`.
- **Never copy code from the community Rust SDKs** (eswolinsky3241/hatchet-rust-sdk,
  jakubadamw/hatchet-rust-sdk). Reference only the official Hatchet repository at
  v0.107.0: its protos and the Go, Python, and TypeScript SDKs.
- Protos are copied unmodified from v0.107.0 `api-contracts/`. Generated code is
  committed; users must not need `protoc`.
- Minimum supported engine is v0.80.0; older engines get a clear error at connect time.
- Wire behaviour follows design doc §5. Intentional differences from the Go SDK:
  graceful shutdown waits for in-flight tasks (Python behaviour), and per-task
  desired worker labels are supported.
- License: MIT OR Apache-2.0.
- Do not publish to crates.io, change GitHub visibility, or push tags without the
  owner's approval.

## Checks (must pass at every milestone and before every commit)

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Repo tasks run through `cargo xtask <subcommand>`.
```

- [ ] **Step 5: `.github/workflows/ci.yml`**

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:

permissions:
  contents: read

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
      - run: cargo fmt --check
      - run: cargo clippy --workspace --all-targets -- -D warnings
      - run: cargo test --workspace
```

- [ ] **Step 6: 검증 후 커밋**

Run: `cargo fmt --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace`
Expected: 모두 성공.

Run: `ruby -ryaml -e 'YAML.load_file(".github/workflows/ci.yml"); puts "ok"'`
Expected: `ok`.

```bash
git add LICENSE-MIT LICENSE-APACHE README.md AGENTS.md .github
git commit -m "docs: add licenses, README, AGENTS.md, and CI workflow"
```

---

## H0 합격 기준 확인 (두 작업 후 컨트롤러가 직접 실행)

- [ ] `cargo build --workspace` 성공 — `hatchet-proto`, `hatchet-client`, `xtask` 빌드.
- [ ] `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` 통과.
- [ ] 산출물 존재: `Cargo.toml`, `LICENSE-MIT`, `LICENSE-APACHE`, `README.md`, `AGENTS.md`, `docs/` 두 문서, `.github/workflows/ci.yml`, `.gitignore`.
