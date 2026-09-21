# H8 통합 테스트 (실제 엔진) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 실제 Hatchet 엔진(hatchet-lite + Postgres 15, Docker)에 SDK를 붙여 MVP의 핵심 동작 9가지를 왕복으로 검증하고, 최소 지원 버전(v0.80.x)과 기준 버전(v0.107.0) 두 가지로 CI에서 돌린다.

**Architecture:** 게시하지 않는 새 크레이트 `crates/hatchet-integration-tests`. 테스트는 모두 **하나의 테스트 바이너리**(`tests/engine.rs` + 모듈)에 모아 컨테이너 한 쌍을 공유한다: `tokio::sync::OnceCell`로 최초 1회 Postgres와 hatchet-lite를 testcontainers로 띄우고, 컨테이너 안에서 토큰을 발급받고, 매핑된 포트로 `host_port`를 덮어쓴 `Client`를 만들어 준다. 엔진을 공유하므로 **테스트마다 고유한 네임스페이스**를 써서 워크플로·이벤트 이름이 섞이지 않게 한다. Docker가 필요한 테스트는 전부 `#[ignore = "needs Docker"]`로 표시해 `cargo test --workspace`(CI `check` 잡 포함)는 Docker 없이 통과하고, 통합 잡만 `-- --ignored`로 돌린다.

**Tech Stack:** testcontainers(최신 0.x, `GenericImage` + 컨테이너 내 `exec`), tokio, hatchet-client, hatchet-proto(취소용 `v1.AdminService/CancelTasks` 직접 호출).

**Spec:** `docs/2026-09-19-hatchet-rs-design.md` §6. 단계 정의: `docs/2026-09-19-hatchet-rs-mvp.md` H8. 이월: `docs/plans/carryover.md`의 `## H8에서`.

**컨트롤러가 스파이크로 확인한 사실 (2026-09-21, OrbStack Docker 29.4, arm64):**
- 이미지 `ghcr.io/hatchet-dev/hatchet/hatchet-lite:v0.107.0`과 `:v0.80.0` 모두 존재한다(v0.80 계열 태그: v0.80.0 … v0.80.10).
- 아래 환경변수로 v0.107.0이 뜬다: `DATABASE_URL=postgresql://hatchet:hatchet@<pg 호스트>:5432/hatchet?sslmode=disable`, `SERVER_AUTH_COOKIE_DOMAIN=localhost`, `SERVER_AUTH_COOKIE_INSECURE=t`, `SERVER_GRPC_BIND_ADDRESS=0.0.0.0`, `SERVER_GRPC_INSECURE=t`, `SERVER_GRPC_BROADCAST_ADDRESS=localhost:7077`, `SERVER_GRPC_PORT=7077`, `SERVER_URL=http://localhost:8888`, `SERVER_AUTH_SET_EMAIL_VERIFIED=t`, `SERVER_INTERNAL_CLIENT_INTERNAL_GRPC_BROADCAST_ADDRESS=localhost:7077`, `SERVER_SECURITY_CHECK_ENABLED=false`. Postgres는 `postgres:15`(`POSTGRES_USER/PASSWORD/DB=hatchet`), 두 컨테이너는 같은 Docker 네트워크에 있어야 한다.
- 준비 신호: 로그(ANSI 색 코드 포함, stderr일 수 있음)에 `created tenant`. 기본 테넌트 `707d0855-80ab-4e1f-a156-f1c4546cbf52`. 그 뒤에도 gRPC가 받기 시작할 때까지 잠깐 걸릴 수 있으므로 `client.engine_version()`이 성공할 때까지 재시도한다.
- 토큰: 컨테이너 안에서 `/hatchet-admin token create --config /config --tenant-id <테넌트>` — 표준 출력 **마지막 줄**이 JWT. 토큰의 `grpc_broadcast_address`는 `localhost:7077`이므로 `host_port("127.0.0.1:<매핑된 7077 포트>")`로 덮어써야 한다. `TlsStrategy::None`.
- **`Register`의 `runtime_info.language = UNKNOWN`은 엔진이 거부한다**(`invalid sdk: UNKNOWN`). H7 수정 웨이브에서 `language: None`으로 바꿨고, 그 상태로 "버전 확인 → 등록 → Register → `run` → 결과 → 정상 종료" 전체 왕복이 v0.107.0에서 성공했다.

## Global Constraints

- Rust edition 2024. 새 의존성은 루트 `[workspace.dependencies]`에. `hatchet-integration-tests`는 `publish = false`.
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다**(테스트 코드도). 참고는 공식 Hatchet 저장소와 위 "확인한 사실"만.
- Docker가 필요한 모든 테스트는 `#[ignore = "needs Docker"]`. `cargo test --workspace --all-features --locked`는 Docker 없이 통과해야 한다.
- 테스트는 엔진을 공유한다 → 테스트마다 고유 네임스페이스(예: `it-<테스트 이름>-<짧은 난수>`), 고유 워커 이름. 테스트끼리 순서·상태에 의존하지 않는다. 병렬 실행(`--test-threads` 기본값)에서 통과해야 한다.
- 모든 대기는 시간 제한으로 감싼다(엔진 기동 120초, 개별 실행 60초). 실제 엔진이라 실제 시간이 흐른다 — 가짜 시계·`pin_paused_clock`을 쓰지 않는다. 폴링이 필요하면 짧은 간격(≤250ms)과 상한을 둔다.
- 테스트 프로세스가 정상 종료하면 컨테이너가 남지 않아야 한다(실행 후 `docker ps -a`로 확인). 비정상 종료로 남은 컨테이너는 다음 실행 시작 시 라벨(`hatchet-rs-it=1`)로 찾아 지운다.
- SDK의 버그를 테스트에서 우회하지 않는다. 실제 엔진에서 SDK 동작이 틀린 것이 드러나면 **SDK를 고치고**(최소 변경, 단위/목 테스트 포함) 보고서에 "실제 엔진에서 발견" 항목으로 적는다. 설계 문서의 가정이 틀린 것으로 드러나면 그 사실도 적는다.
- `git push`, `cargo publish`, 태그 생성 금지. **구현자는 커밋하지 않는다**(스테이징까지만). `git commit`/`stash`/`reset`/`checkout` 금지. 5분 넘게 출력 없는 명령 금지(컨테이너 기동·이미지 pull은 백그라운드 + 주기적 확인).
- 검사: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`, `cargo test --workspace --all-features --locked`, `cargo check --workspace --locked`, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked`, 그리고 `HATCHET_LITE_VERSION=<v> cargo test -p hatchet-integration-tests --locked -- --ignored`를 두 버전으로.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음.

## 사전 점검 반영 (H7 최종 리뷰어가 코드·proto와 대조한 결과 — 구현 전에 읽을 것)

**하네스 구조**
- `#[tokio::test]`는 테스트마다 **새 current-thread 런타임**을 만들고 끝나면 버린다. 컨테이너와 Docker 클라이언트(hyper 연결)를 테스트 A의 런타임에서 만들어 `static`에 두면, A가 끝난 뒤 다른 테스트에서의 `exec`·포트 조회·정지가 "reactor gone"으로 실패한다. → 하네스가 **전용 `static RUNTIME: OnceLock<tokio::runtime::Runtime>`(multi-thread)** 을 소유하고 Docker 작업은 전부 `RUNTIME.block_on(..)`(테스트의 async 문맥에서는 `spawn_blocking`/전용 스레드를 거쳐)으로 수행한 뒤 **평범한 데이터(매핑 포트, 토큰, 버전)** 만 돌려준다. `hatchet_client::Client`는 각 테스트가 자기 런타임에서 만든다(`Client::new`는 런타임 밖에서 패닉).
- `static`은 프로세스 종료 때 drop되지 않아 컨테이너가 남는다. testcontainers가 제공하는 정리 수단(버전에 따라 reaper 또는 `watchdog` feature)을 확인해 쓰고, `libc::atexit`/`ctor::dtor`에서 `RUNTIME.block_on(stop)`을 추가하며, 시작 시 **우리가 `.with_labels`로 붙인** 라벨(`hatchet-rs-it=1`) 기준 잔여물 스윕을 백스톱으로 둔다. 실행 후 `docker ps -a --filter label=hatchet-rs-it=1`로 검증.
- 두 컨테이너는 **세션마다 무작위 이름의 사용자 정의 네트워크**에 두고 Postgres에 명시적 **네트워크 별칭**을 준다(기본 bridge에는 DNS가 없고, CI 행렬의 두 잡이 같은 호스트에 뜰 수 있다).
- 준비 계약: "`created tenant` 로그 **또는** `engine_version()` 성공, 120초 이내" — 권위는 버전 폴링이다(로그는 stderr + ANSI 코드라 버전에 따라 깨지기 쉽다). 이미지 pull은 이 예산에서 뺀다(CI에서는 별도 단계로 미리 pull).
- 토큰: `exec`의 stdout·stderr를 모두 읽고 ANSI를 벗긴 뒤 **JWT처럼 생긴 마지막 줄**(`ey`로 시작, `.` 두 개)을 고른다. 곧바로 `Client::builder().token(..)`에 넣어 `Error::InvalidToken`으로 조기 검증.
- 포트는 컨테이너 시작 **후** `get_host_port_ipv4(7077)`로 읽고 `127.0.0.1:<포트>`를 쓴다(`localhost`는 IPv6로 풀릴 수 있다).

**API 주의**
- `Worker::run(self)`는 워커를 소비한다 — `shutdown_handle()`을 **먼저** 받는다.
- `WorkerBuilder::build()`는 맨 먼저 `check_engine_version()`을 부른다. v0.80.0의 버전 문자열이 파서를 통과하지 못하면 그 버전의 **모든** 워커 테스트가 `build()`에서 실패한다 — 첫 테스트(버전)가 관문이다.
- 원시 생성 클라이언트(취소용)는 **`hatchet_client::tonic`과 `hatchet_client::hatchet_proto`의 재노출**로 만든다(별도 버전의 tonic을 의존성에 추가하면 `Channel` 타입이 맞지 않는다): `Channel::from_shared(format!("http://{host_port}"))?.connect().await?` → `AdminServiceClient::new(channel)`, 호출마다 `request.metadata_mut().insert("authorization", format!("Bearer {token}").parse()?)`. 토큰은 `client.config().token()`(공개).
- `CancelTasksRequest { repeated string external_ids = 1; optional TasksFilter filter = 2; }` → `CancelTasksResponse { repeated string cancelled_tasks }` — v0.80.0과 v0.107.0에서 동일.

**엔진 공유와 격리**
- action id는 `lower("<네임스페이스 포함 워크플로>:<작업>")`이라 테스트별 네임스페이스면 워커가 서로의 실행을 가져가지 않는다. 이벤트 키는 push·등록 양쪽에서 네임스페이스가 붙고, 동시성 키는 워크플로 범위다 → 격리됨. **네임스페이스는 반드시 소문자**(난수 접미사 포함) — `wire_name`은 이름만 소문자화하고 네임스페이스는 그대로 두는데 action id는 전체를 소문자화하므로 대문자가 섞이면 어긋난다. 속도 제한 키는 테넌트 전역이므로 쓴다면 무작위화.
- CI 러너(2 vCPU)에서 기본 병렬도는 지연을 키운다 → `--test-threads=4`로 고정.

**v0.80.0 호환성(리뷰어가 두 태그의 proto를 diff)**: SDK가 쓰는 모든 RPC와 `PutWorkflow` 필드(`slot_requests`, `concurrency_arr`, `worker_labels`, `GROUP_ROUND_ROBIN` 등)가 v0.80.0에 존재한다. `events.proto`·`workflows.proto`는 바이트 동일. v0.107에서 새로 생긴 것(배치, `STEP_EVENT_TYPE_CANCELLED`, 테넌트 범위 동시성, 멱등성 등)은 SDK가 쓰지 않는다. `invalid sdk: UNKNOWN` 거부는 v0.80에도 해당할 가능성이 높다 — `language: None` 수정(H7)이 두 버전 모두의 전제다.

**엔진이 떠 있는 김에 확인할 것(거의 공짜)**: `Push` 응답의 `key`가 네임스페이스 포함인지; `cron_input` 없는 cron 워크플로 등록은 **자기만의 작은 테스트**로(거부되면 `PutWorkflow` 전체가 실패하므로 다른 테스트에 섞지 않는다); 취소된 실행에 대한 워커의 보고를 엔진이 어떻게 다루는지; 실제 엔진이 `SubscribeToWorkflowRuns`를 `Cancelled`로 끝내는 일이 있는지.

## File Structure

| 파일 | 책임 |
|---|---|
| `crates/hatchet-integration-tests/Cargo.toml` | `publish = false`, dev-dependencies |
| `crates/hatchet-integration-tests/src/lib.rs` | (비어 있거나 크레이트 설명만) |
| `crates/hatchet-integration-tests/tests/engine.rs` | 테스트 바이너리 진입점: `mod harness; mod basics; mod scheduling; mod lifecycle;` |
| `…/tests/engine/harness.rs` | 컨테이너 기동·준비 대기·토큰·`Client` 공장·정리 |
| `…/tests/engine/basics.rs` | 기준 1–4 |
| `…/tests/engine/scheduling.rs` | 기준 5–8 |
| `…/tests/engine/lifecycle.rs` | 기준 9 + 이월 확인 항목 |
| `.github/workflows/ci.yml` | `integration` 잡(버전 행렬) |
| `AGENTS.md`, `README.md` | 통합 테스트 실행법 |

---

### Task 1: 하네스와 첫 왕복

**Produces:** `harness::engine() -> &'static Engine`(최초 1회 기동), `Engine::client(namespace: &str) -> hatchet_client::Client`, `Engine::grpc_host_port()`, `Engine::version()`, `harness::namespace(test: &str) -> String`, `harness::within<T>(what, future) -> T`(시간 제한 + 설명 있는 패닉), 버전 선택 `HATCHET_LITE_VERSION`(기본 `v0.107.0`).

- [ ] 크레이트와 하네스. 정리 전략을 정하고(예: `ctor::dtor` 또는 `libc::atexit`로 컨테이너 정지 + 시작 시 라벨 기반 잔여물 제거) 실행 전후 `docker ps -a --filter label=hatchet-rs-it=1`로 검증한다.
- [ ] 테스트(모두 `#[ignore = "needs Docker"]`):
  - `the_engine_reports_a_supported_version`: `engine_version()`이 `HATCHET_LITE_VERSION`과 같고 `check_engine_version()` 통과(이월: 실제 버전 문자열이 파서를 통과하는지).
  - **기준 1** `a_standalone_task_runs_and_returns_its_output`: 등록 → 워커 → `run` → 출력 일치 → 정상 종료.
  - `run_no_wait_then_result_works_when_the_run_already_finished`(이월: 트리거 후 구독 순서로 결과를 놓치지 않는지): `run_no_wait` → 3초 기다려 실행이 끝난 뒤 `result()` → 출력.
- [ ] 두 버전(`v0.107.0`, `v0.80.0`)으로 실행. v0.80.0에서 환경변수·토큰 명령·준비 로그가 다르면 하네스가 버전에 맞게 처리한다. **v0.80.0에서 SDK가 동작하지 않으면** 원인을 보고서에 적고(어느 RPC·어떤 오류), v0.80.x의 다른 패치(v0.80.10)도 시도한다. 최소 지원 버전 주장(v0.80.0)을 유지할 수 없으면 BLOCKED가 아니라 DONE_WITH_CONCERNS로 증거와 함께 보고한다 — 컨트롤러가 판단한다.
- [ ] 전체 검사(통합 테스트는 ignored 상태로 통과), `git add Cargo.toml Cargo.lock crates`.

커밋 메시지(컨트롤러용): `test(integration): hatchet-lite harness and the first end-to-end run`

### Task 2: 기준 2–5

- [ ] **기준 2** `a_dag_child_reads_its_parent_output`: `fetch → report` 워크플로; `report`가 `ctx.parent_output(&fetch)`를 읽어 출력에 반영; `Workflow::run`의 `WorkflowResult::output(&report)`로 확인. (이월: `StepRunResult.task_name`이 선언한 작업 이름과 같은지 — 다르면 SDK의 결과 선택 규칙을 고친다.)
- [ ] **기준 3** `an_event_triggers_its_workflow`: `on_events(["order.created"])` 작업 등록 → `client.events().push("order.created", …)` → 핸들러가 payload를 받아 채널로 알림.
- [ ] **기준 4** `a_failing_task_is_retried_as_configured`: `retries(1)` + 항상 실패 → 시도 횟수 2(핸들러가 `ctx.retry_count()`를 기록: 0, 1), `run`은 `Error::RunFailed`. `a_non_retryable_failure_is_not_retried`: `retries(3)` + `TaskError::non_retryable` → 시도 1회.
- [ ] **기준 5** `a_cancelled_run_signals_its_handler`: `run_no_wait`로 시작(취소된 실행은 FINISHED 이벤트가 오지 않을 수 있으므로 **`result()`를 기다리지 않는다**); 핸들러가 `ctx.task_run_id()`를 채널로 테스트에 알리고 `ctx.cancelled()`를 기다림 → 테스트가 **그 task run의 external id**(워크플로 run id가 아니다 — `CancelTasksRequest.external_ids`는 task 외부 ID다)로 `v1.AdminService/CancelTasks`(proto에서 요청 모양 확인: 외부 ID 목록 또는 필터)로 그 실행을 취소 → 핸들러가 취소를 관찰. `hatchet-client`에 공개 취소 API를 새로 만들지 않는다(MVP 범위 밖) — 테스트가 `hatchet_proto`의 생성 클라이언트를 직접 쓴다(인증 헤더는 테스트가 붙인다).
- [ ] 두 버전으로 실행, 전체 검사, 스테이징.

커밋 메시지(컨트롤러용): `test(integration): DAGs, event triggers, retries, and cancellation`

### Task 3: 기준 6–9, 이월 확인, CI

- [ ] **기준 6** `desired_labels_route_runs_to_the_matching_worker`: 워커 둘(`os=linux`, `os=macos`), 작업은 `worker_label("os", DesiredLabel::eq("linux").required())`; 실행 6회의 `ctx.worker_id()`가 모두 linux 워커.
- [ ] **기준 7** `a_concurrency_key_serialises_runs`(워커는 `slots(4)` 이상 — 슬롯 1이면 겹치지 않는 것이 세마포어 때문인지 동시성 키 때문인지 구분되지 않는다): `Concurrency::expr("input.device").max_runs(1).strategy(GroupRoundRobin)`; 같은 키로 2회 실행; 핸들러가 (시작, 끝) 시각을 기록; 두 구간이 겹치지 않음. 다른 키는 동시에 돈다(선택).
- [ ] **기준 8** `refresh_timeout_extends_a_long_run`: 엔진의 제한 시간 집행은 주기적 스윕이라 여유가 필요하다 — `execution_timeout(15s)`; 핸들러가 8초 자고 `refresh_timeout(30s)` 후 12초 더 자고 완료 → `run` 성공(총 20초 > 15초). 대조군(선택): 연장 없이 20초 → 실패. 단, 시간 초과된 실행이 `Error::RunFailed`로 올지 `Error::RunOutput`으로 올지는 엔진이 `error` 문자열을 채우는지에 달렸다 — 먼저 관찰하고 그 변형을 단언한 뒤 보고서에 적는다.
- [ ] **기준 9** `graceful_shutdown_reports_the_in_flight_run`: 실행 중에 `shutdown()` → 워커의 `run()`이 그 실행이 끝난 뒤 반환 → 호출자의 `run`이 출력을 받음. (이월: `Unsubscribe` → 드레인 순서에서 엔진이 진행 중 실행을 재배정하지 않는지 — 이 테스트가 통과하면 확인된 것으로 기록.)
- [ ] 이월 확인(각각 짧은 테스트 또는 보고서 기록): (a) `execution_timeout` 없이 등록한 작업이 실행됨(빈 `timeout` 허용), (b) `cron("0 0 1 1 *")`만 있고 `cron_input` 없는 워크플로 등록이 받아들여짐, (c) 같은 부모에서 같은 `child_key`로 두 번 `spawn` → 같은 run id(엔진의 중복 제거), (d) `run_many` 5건의 ID가 입력 순서대로 각자 자기 입력의 결과를 돌려줌, (e) `release_slot` 뒤 `slots(1)` 워커가 두 번째 실행을 받음, (f) 치명적 오류 범위 축소 결정은 **하지 않는다** — 관찰만 기록.
- [ ] CI: `.github/workflows/ci.yml`에 `integration` 잡 — `runs-on: ubuntu-latest`, `strategy.matrix.hatchet: [v0.80.0, v0.107.0]`(Task 1에서 다른 최소 패치로 결론났으면 그 값), `env: HATCHET_LITE_VERSION: ${{ matrix.hatchet }}`, `cargo test -p hatchet-integration-tests --locked -- --ignored`, `timeout-minutes: 20`, `fail-fast: false`. YAML 파싱 확인.
- [ ] 문서: `AGENTS.md`의 Checks에 통합 테스트 명령과 "Docker 필요, `HATCHET_LITE_VERSION`" 설명; `README.md` Development 절에 한 단락. `docs/plans/carryover.md`의 `## H8에서` 절을 지우고, 결정이 필요한 관찰(치명적 오류 범위 등)은 `## MVP 이후`로 옮긴다.
- [ ] 안정성: 두 버전 각각 통합 테스트 전체를 3회 연속 통과. 실행 후 남은 컨테이너 없음.
- [ ] 전체 검사, 스테이징.

커밋 메시지(컨트롤러용): `test(integration): labels, concurrency, timeouts, graceful shutdown; CI matrix`

---

## H8 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] 기준 1–9의 테스트가 `HATCHET_LITE_VERSION=v0.107.0`과 최소 지원 버전에서 모두 통과.
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과(통합 테스트는 ignored).
- [ ] CI에 두 버전 행렬의 통합 잡.
- [ ] 실행 후 컨테이너가 남지 않음.
