# H9 예제·문서·출시 준비 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 사용자가 읽고 따라 할 수 있는 예제·README·CHANGELOG와, crates.io에 올릴 수 있는 상태의 패키지 메타데이터를 갖춘다. **실제 게시는 하지 않는다.**

**Architecture:** 예제는 `crates/hatchet-client/examples/`의 cargo 예제(별도 멤버 크레이트가 아니라)로 둔다 — `cargo run -p hatchet-client --example <name>`로 실행되고, `cargo build --examples`로 CI에서 컴파일이 보장되며, 게시 패키지에 함께 들어간다. 다섯 예제는 환경변수(`HATCHET_CLIENT_TOKEN` 등)로 실제 엔진에 붙는다. 패키지에는 각 크레이트 디렉터리 안에 라이선스·README가 있어야 하므로(cargo는 패키지 루트 밖의 파일을 담지 못한다) 루트의 파일을 크레이트로 복사하고, 복사본이 어긋나지 않게 `xtask`의 테스트로 동일성을 검사한다. TLS 백엔드는 feature로 노출한다.

**Tech Stack:** 기존 의존성. 예제용 dev-dependency로 `tracing-subscriber`.

**Spec:** `docs/2026-09-19-hatchet-rs-design.md` §3, §4. 단계 정의: `docs/2026-09-19-hatchet-rs-mvp.md` H9. 이월: `docs/plans/carryover.md`의 `## H9에서`.

## Global Constraints

- **`cargo publish`(드라이런이 아닌 것), `git push`, 태그 생성, GitHub 공개 설정 변경을 하지 않는다.** `cargo publish --dry-run`만 허용.
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드·문서를 보거나 복사하지 않는다.**
- 라이선스 `MIT OR Apache-2.0`. `hatchet-proto`는 상위 Hatchet(MIT)의 proto에서 생성한 파생물이므로 상위 MIT 고지(`api-contracts/LICENSE`)를 패키지에 포함한다.
- 공개 API의 동작을 바꾸지 않는다(문서·메타데이터·feature 노출만). TLS feature 작업에서 **기본 feature 집합의 동작은 지금과 동일**해야 한다(`tls-ring` + 시스템 루트).
- `hatchet-client`의 `hatchet-testkit` dev-의존성은 **version 없는 path 의존성으로 유지**한다(그래야 게시 때 cargo가 제거한다). `hatchet-integration-tests`·`hatchet-testkit`·`xtask`는 `publish = false` 유지.
- README·rustdoc·CHANGELOG는 영어. 계획·보고서는 한국어 가능.
- 문서에 거짓을 쓰지 않는다: 지원 범위는 실제로 구현·테스트된 것만, "Go SDK와의 차이"는 `AGENTS.md`와 이월 메모에 기록된 사실만. 실제 엔진에서 확인된 사실은 H8 보고서를 근거로 한다.
- **구현자는 커밋하지 않는다**(스테이징까지만). `git commit`/`stash`/`reset`/`checkout` 금지. 5분 넘게 출력 없는 명령 금지.
- 검사: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`, `cargo test --workspace --all-features --locked`, `cargo check --workspace --locked`, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked`, `cargo build -p hatchet-client --examples --locked`, `cargo publish --dry-run --workspace --locked --allow-dirty`(cargo ≥ 1.90: 워크스페이스 내부 의존성을 로컬 오버레이로 해결하므로 `hatchet-proto`가 아직 crates.io에 없어도 `hatchet-client`의 드라이런이 된다; `publish = false` 크레이트는 자동 제외).
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음.

## 사전 점검 반영 (H8 최종 리뷰어가 cargo 1.98·tonic 0.14.6 소스와 실험으로 확인 — 구현 전에 읽을 것)

- **드라이런은 오늘도 통과한다.** `cargo publish --dry-run --workspace --locked --allow-dirty`는 cargo 1.98에서 `hatchet-proto`(미게시)를 로컬 오버레이 레지스트리로 해결해 두 크레이트를 패키징·컴파일 검증하고 `aborting upload due to dry run`으로 끝난다. `hatchet-client`의 path 의존성에는 이미 `version = "0.1.0"`이 있다(이월 항목 완료).
- **드라이런이 검증하지 않는 것:** 패키지 검증은 **lib만** 빌드한다 — 예제·테스트·doctest는 보지 않는다(깨진 예제를 넣어도 통과함을 실험으로 확인). 예제의 관문은 `cargo build -p hatchet-client --examples --locked`다.
- `src/gen/**`는 이미 패키지에 들어간다. `include` 허용 목록으로 바꾸지 말고 `exclude`만 쓴다. version 없는 `hatchet-testkit` dev-dep은 게시 매니페스트에서 제거된다(확인됨). 그런데 지금 게시 매니페스트에는 testkit에 의존하는 `[[test]]` 대상 5개가 남는다 → `exclude = ["tests/**"]`가 **필요하다**; 추가 후 `cargo package --list`와 생성된 매니페스트에서 `[[test]]`가 사라졌는지 확인.
- **TLS cfg 분기는 선택이 아니라 필수이고, 두 겹이다.** tonic 0.14.6에서 `ClientTlsConfig`·`Certificate`·`Identity`는 `#[cfg(feature = "_tls-any")]` 뒤에 있어 TLS feature가 없으면 `src/transport.rs`의 `use`부터 컴파일되지 않는다. 또 `with_native_roots()`는 `tls-native-roots`, `with_webpki_roots()`는 `tls-webpki-roots` feature 뒤에 있다 — 지금 코드는 `with_native_roots()`를 무조건 부르므로 `--no-default-features --features tls-aws-lc,tls-webpki-roots`는 **그대로는 컴파일되지 않는다**. 루트 선택도 cfg로 나눈다(둘 다 켜지면 native 우선, 둘 다 없고 `tls_root_ca_file`도 없으면 `Error::Config`). `tls-ring`만 켜고 루트 feature가 없는 조합의 동작도 정한다(= 위 `Error::Config`). `transport.rs`의 TLS 단위 테스트 5개도 cfg로 게이트한다.
- **`--all-features`는 `tls-ring`과 `tls-aws-lc`를 동시에 켠다.** 컴파일은 되지만 aws-lc-rs(cmake/C 빌드)가 매 CI 실행과 docs.rs에 끌려오고, rustls는 둘 다 있으면 aws-lc-rs를 고른다. → `hatchet-client`의 docs.rs는 `all-features = true` 대신 **명시적 `features = ["tls-ring", "tls-native-roots"]`**(기본값과 동일)로 두고, CI의 `--all-features` 비용은 감수하되 보고서에 빌드 시간 변화를 적는다. 감당이 안 되면 `tls-aws-lc`를 CI의 별도 `cargo check` 조합으로만 검증하고 `--all-features` 대신 명시적 feature 목록을 쓴다 — 그 경우 AGENTS.md의 검사 명령도 함께 고친다. `hatchet-proto`의 docs.rs는 `all-features = true`(= `server` 문서화)로 둔다.
- **crates.io 카테고리 슬러그는 드라이런이 검증하지 않는다**(서버가 경고 후 버린다). 다음 중에서만 고른다: `api-bindings`, `asynchronous`, `network-programming`, `concurrency`. 키워드 예: `hatchet`, `workflow`, `task-queue`, `grpc`, `worker`(≤5개, 각 ≤20자).
- **README 빠른 시작 ↔ 예제 동기화 방식은 하나로 정한다:** 크레이트 README(`crates/hatchet-client/README.md`)를 `#![doc = include_str!("../README.md")]`로 끌어오지 **않는다**(크레이트 문서는 지금의 손으로 쓴 `lib.rs` 문서를 유지). 대신 README의 빠른 시작 코드 블록과 `examples/standalone_task.rs`가 같은지 xtask 테스트로 검사한다(README에서 첫 ```rust 블록을 뽑아 예제 파일의 본문과 비교; 주석·공백 차이는 정규화).
- **예제의 dev-dependency:** `tracing-subscriber`를 **version과 함께** dev-dependency로 추가하고(루트 `[workspace.dependencies]`에), tokio dev-dep feature에 `signal`을 추가한다(`run_until_shutdown`). 빠뜨려도 드라이런은 잡지 못한다 — `cargo build --examples`만 잡는다.
- **이월 메모에서 빠뜨리면 안 되는 것:** `## H9에서` 절을 지울 때 그 안의 "gzip 끄기 옵션(Go의 `DisableGzipCompression`)은 MVP 이후"를 `## MVP 이후`로 옮긴다.

## File Structure

| 파일 | 책임 |
|---|---|
| `crates/hatchet-client/examples/{standalone_task,dag_workflow,event_trigger,long_running,worker_labels}.rs` | 다섯 예제 |
| `crates/hatchet-client/examples/README.md` | hatchet-lite 상대 수동 실행 절차 |
| `crates/*/Cargo.toml` | crates.io 메타데이터, docs.rs 설정, TLS feature, `exclude` |
| `crates/hatchet-{client,proto}/{LICENSE-MIT,LICENSE-APACHE,README.md}` (+ proto의 `LICENSE-HATCHET`) | 패키지에 담길 사본 |
| `xtask/src/…` | 사본 동일성 테스트(`cargo xtask sync-package-files` + 신선도 테스트) |
| `README.md`, `CHANGELOG.md`, `AGENTS.md` | 설치·빠른 시작·지원 범위·최소 엔진 버전·Go SDK와의 차이 |
| `.github/workflows/ci.yml` | docs 잡, 예제 빌드, 드라이런 |

---

### Task 1: 예제 다섯 개와 실행 절차

- [ ] `standalone_task`: 작업 하나 등록 → 워커 실행 → `run`으로 트리거 → 출력 인쇄 → 정상 종료. (README 빠른 시작과 같은 코드.)
- [ ] `dag_workflow`: `fetch → summarize` 두 작업, `ctx.parent_output(&fetch)`, `Workflow::run` → `WorkflowResult::output(&summarize)`.
- [ ] `event_trigger`: `on_events(["order.created"])` 작업 + `client.events().push(..)`.
- [ ] `long_running`: 긴 작업이 주기적으로 `ctx.refresh_timeout(..)`을 부르고 `ctx.cancelled()`를 `select!`로 관찰; `ctx.log`, `ctx.put_stream`. 실행 방법 주석에 "UI에서 취소해 보라".
- [ ] `worker_labels`: 라벨이 다른 워커 둘(`os=linux`, `os=macos`)과 `worker_label("os", DesiredLabel::eq(..).required())` 작업.
- [ ] 모든 예제: `Client::from_env()`, `tracing_subscriber::fmt::init()`, `worker.run_until_shutdown()` 또는 명시적 `ShutdownHandle`, 파일 머리 주석에 목적과 실행 명령. `#![allow]` 금지, `unwrap` 대신 `?`.
- [ ] `examples/README.md`: hatchet-lite를 Docker로 띄우는 절차(H8에서 검증된 환경변수 그대로), 토큰 발급, `HATCHET_CLIENT_TOKEN`/`HATCHET_CLIENT_HOST_PORT`/`HATCHET_CLIENT_TLS_STRATEGY=none` 설정, 각 예제 실행 명령과 기대 출력.
- [ ] **실제로 실행해 확인**: hatchet-lite v0.107.0을 띄우고(H8 하네스가 아니라 README의 절차 그대로 — 절차 자체를 검증하는 것이다) 다섯 예제를 각각 돌려 기대 출력이 나오는지 확인, 결과를 보고서에 붙인다. 끝나면 컨테이너 정리.
- [ ] 전체 검사 + `cargo build -p hatchet-client --examples --locked`. 스테이징.

커밋 메시지(컨트롤러용): `docs(examples): five runnable examples and a hatchet-lite walkthrough`

### Task 2: 패키지 메타데이터, TLS feature, 드라이런

- [ ] 두 게시 크레이트의 `Cargo.toml`: `readme`, `keywords`(≤5), `categories`(crates.io의 유효 슬러그), `documentation`, `homepage`(저장소), `[package.metadata.docs.rs] all-features = true`, `rustdoc-args = ["--cfg", "docsrs"]`는 **쓰지 않는다**(필요 없음). `hatchet-client`에 `exclude = ["tests/**"]`(통합 테스트는 게시 시 제거되는 testkit에 의존). `hatchet-proto`는 `src/gen/**`이 반드시 포함되는지 `cargo package --list`로 확인.
- [ ] 패키지에 담길 파일: 루트 `LICENSE-MIT`·`LICENSE-APACHE`를 두 크레이트에, `api-contracts/LICENSE`를 `crates/hatchet-proto/LICENSE-HATCHET`으로 복사; 크레이트별 `README.md`(client: 루트 README의 사용자용 부분; proto: 무엇에서 생성됐는지·버전·`server` feature·"prost/tonic 재노출이므로 그 메이저 변경은 breaking"). `cargo xtask sync-package-files`가 복사를 수행하고, xtask 테스트가 사본이 원본과 바이트 동일함을 검사한다(codegen 신선도 테스트와 같은 패턴).
- [ ] `hatchet-proto`에 `pub const HATCHET_VERSION: &str`(= `api-contracts/VERSION`의 tag)을 추가하고, xtask 테스트로 `VERSION` 파일과 일치함을 검사한다.
- [ ] TLS feature(`hatchet-client`): `default = ["tls-ring", "tls-native-roots"]`, 선택 `tls-aws-lc`, `tls-webpki-roots` — 각각 tonic의 같은 이름 feature로 전달. TLS feature가 하나도 없을 때 `TlsStrategy::Tls`/`Mtls`는 컴파일은 되되 `Client::new`에서 `Error::Config("… built without a TLS feature …")`를 돌려준다(cfg 분기). `cargo check -p hatchet-client --no-default-features`, `--no-default-features --features tls-aws-lc,tls-webpki-roots`가 통과하는지 확인하고 CI에 추가. 기본 feature에서의 동작·테스트는 그대로.
- [ ] `cargo publish --dry-run --workspace --locked --allow-dirty` 통과. 패키지 크기와 `cargo package --list -p <crate>` 출력(포함 파일)을 보고서에 붙인다. 드라이런이 실제 업로드를 하지 않는다는 것을 명령 출력("aborting upload due to dry run")으로 확인한다.
- [ ] CI: `docs` 잡(`RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked`), `check` 잡에 `cargo build -p hatchet-client --examples --locked`, feature 조합 check, `package` 잡(`cargo publish --dry-run --workspace --locked`). YAML 파싱 확인.
- [ ] 전체 검사. 스테이징.

커밋 메시지(컨트롤러용): `chore(release): crates.io metadata, packaged licenses, TLS features, publish dry-run in CI`

### Task 3: README, CHANGELOG, AGENTS.md, rustdoc 마무리

- [ ] 루트 `README.md` 재작성(영어): 한 줄 소개, 상태(pre-release, 미게시), 설치(`cargo add` — 게시 전이므로 git 의존성 표기도), 빠른 시작(`standalone_task` 예제와 동일한 코드 — doctest 또는 예제 파일 include로 어긋남 방지), 지원 범위 표(설계 §1의 MVP 포함/이후), 최소 엔진 버전 v0.80.0과 CI가 검증하는 두 버전, 설정(환경변수 표), **"Differences from the official Go SDK"**(사용자에게 보이는 동작 차이 목록 — "의도적 설계 차이"는 `AGENTS.md`의 세 가지이고 나머지는 구현상의 선택임을 구분해서 쓴다): ① 정상 종료가 진행 중 작업을 기다림(Python 방식; 실제 엔진에서 검증됨) ② 작업 단위 워커 라벨 ③ 등록하는 워크플로 이름을 소문자화(트리거도 같은 규칙; **Go/Python이 등록한 대소문자 다른 이름과의 상호 운용은 검증하지 않았다**고 명시) ④ 네임스페이스가 이미 `_`로 끝나면 덧붙이지 않음 ⑤ `run_many`는 실패한 묶음에서 멈추고 `PartialBulkTrigger`로 시작된 ID를 돌려줌(아무것도 시작되지 않았으면 원래 오류 그대로) ⑥ `runtime_info.language`를 보내지 않음(엔진이 `SDKS_UNKNOWN`을 `invalid sdk: UNKNOWN`으로 **거부**한다) ⑦ heartbeat는 전송 완료 후 4초(Python과 같음) ⑧ 엔진 버전이 최소(v0.80.0) 미만이거나 파싱되지 않으면 워커 시작 시 **오류**(Go는 파싱 실패를 "지원함"으로 취급) ⑨ 스트림 오류 정책: `Unimplemented`는 치명적, 워커 수신 스트림의 `Cancelled`는 오류 없는 종료, 결과 구독 스트림의 `Cancelled`는 일시적(재구독). 별도 "Known limitations": `ctx.release_slot()` — SDK는 로컬 슬롯을 풀지만 hatchet-lite v0.80.0/v0.107.0은 해제한 실행이 끝날 때까지 그 워커에 추가 작업을 배정하지 않는다(Go 예제 `manual-slot-release`의 의도와 다름; 실제 엔진에서 관찰). 개발(검사 명령, 통합 테스트, xtask), 라이선스.
- [ ] `CHANGELOG.md`(Keep a Changelog 형식): `## [Unreleased]` 아래 `0.1.0` 범위의 기능 목록, "`hatchet-proto` re-exports prost/tonic; a major bump of either is a breaking change".
- [ ] `AGENTS.md`: Checks에 예제 빌드·드라이런·통합 테스트 명령, 테스트 규칙(`start_paused` + `MockEngine`은 `pin_paused_clock()`; 순수 타이머 테스트는 핀 없음; 엔진 밖 상태는 채널로 대기; 모든 await에 시간 제한), xtask 하위 명령 목록 갱신.
- [ ] rustdoc 점검: `cargo doc --no-deps --all-features` 경고 없음은 이미 CI가 본다. 추가로 공개 항목 전수 확인 — 각 공개 타입에 한 문단 이상의 설명, 실패하는 메서드에 `# Errors`, 패닉 가능성에 `# Panics`, 주요 진입점(`Client`, `TaskBuilder`, `Workflow`, `WorkerBuilder`, `Context`, `EventsClient`, `RunHandle`)에 컴파일되는 예제. `Error`의 각 변형이 "언제 나는지"를 말하는지. 설계 문서에 남은 `ctx.log("building").await?` 예시는 "로그 실패로 작업을 실패시키지 않으려면 `?`를 쓰지 말 것"이라는 각주를 단다.
- [ ] `docs/plans/carryover.md`: `## H9에서` 절 삭제. 남은 절(`MVP 이후`, `언제든`)은 유지하고, H8·H9에서 새로 나온 MVP 이후 항목을 옮겨 적는다.
- [ ] 전체 검사(드라이런 포함). 스테이징.

커밋 메시지(컨트롤러용): `docs: README, CHANGELOG, contributor guide, and rustdoc pass for 0.1.0`

---

## H9 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] `cargo doc --no-deps` 경고 없음.
- [ ] 예제가 hatchet-lite 상대로 실행됨(Task 1 보고서의 실행 기록 + 컨트롤러가 한 예제를 직접 재실행), 수동 확인 절차가 README(`examples/README.md`, 루트 README에서 링크)에 있음.
- [ ] `cargo publish --dry-run` 통과(두 크레이트). **실제 게시는 대표 승인 후.**
