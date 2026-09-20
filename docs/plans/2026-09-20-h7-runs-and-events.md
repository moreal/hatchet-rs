# H7 클라이언트: 이벤트와 실행 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 이벤트를 밀어 넣고(`push`·`bulk_push`), 작업·워크플로를 트리거하고(`run_no_wait`·`run`·`run_many`), 결과를 기다리는 클라이언트 API를 만든다.

**Architecture:** 트리거 요청 조립은 H6의 `trigger::request` + `RunOpts`를 그대로 쓴다. 결과 대기는 `Client`마다 하나인 **공유 결과 리스너**가 맡는다: 백그라운드 태스크 하나가 `SubscribeToWorkflowRuns` 양방향 스트림을 소유하고, 기다리는 실행 ID → `oneshot` 발신자 표를 들고 있으며, 스트림이 끊기면 `retry`의 스트림 정책으로 다시 연결해 **기다리는 ID를 모두 다시 보낸다**. 기다리는 실행이 없으면 스트림을 닫는다(유휴 클라이언트는 스트림을 들고 있지 않는다). 리스너의 핵심 루프는 H5의 `listener`처럼 "연결 함수"를 주입받아 스크립트된 스트림으로 단위 테스트하고, 와이어 동작은 `MockEngine`으로 검증한다. 대량 트리거의 분할은 순수 함수(`prost::Message::encoded_len` 기준 1000건·3 MiB)다.

**Tech Stack:** 기존 의존성(tokio `sync`, tokio-stream). testkit에 작은 확장 1개.

**Spec:** `docs/2026-09-19-hatchet-rs-design.md` §4, §5.7. 단계 정의: `docs/2026-09-19-hatchet-rs-mvp.md` H7. 이월: `docs/plans/carryover.md`의 `## H7에서 (RPC 호출부)`, `## H7에서`.

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. 새 의존성 없음.
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다.** 참고는 공식 Hatchet v0.107.0만(`pkg/client/event.go`, `pkg/client/admin.go`, `pkg/client/listener.go`), 동작만 맞춘다.
- 와이어 규칙(설계 §5.7):
  - 이벤트: `EventsService/Push{key = 네임스페이스 접두(이미 있으면 생략; **소문자화하지 않는다** — 등록 때 `on_events`와 같은 규칙 `config::namespace::apply`), payload(JSON), event_timestamp = now, additional_metadata(JSON, 있으면), priority, scope}`. `BulkPush`는 같은 요청들의 배열.
  - 실행: `WorkflowService/TriggerWorkflow`(v1 요청) — `trigger::request`가 만든 그대로. 이름은 `declare::wire_name`(등록과 같은 소문자화·네임스페이스).
  - 대량: `BulkTriggerWorkflow`, **1000건 또는 3 MiB**(인코딩 크기 합) 단위로 나눈다. 한 건이 3 MiB를 넘어도 혼자 한 묶음으로 보낸다. 결과 run id는 입력 순서를 지킨다.
  - 결과: 공유 `Dispatcher/SubscribeToWorkflowRuns` 스트림 하나에 `{workflow_run_id}`를 보내고 `WorkflowRunEvent(FINISHED).results[]{task_name, output(JSON), error}`를 받는다. **재연결하면 기다리는 ID를 모두 다시 보낸다.** 결과 중 하나라도 `error`가 있으면 실패.
  - 트리거가 먼저, 구독이 나중이다(엔진은 이미 끝난 실행을 구독하면 결과를 바로 보낸다 — Go와 같은 순서).
- 모든 단항 호출은 `retry::unary` + `retry::timed`. 스트림 재연결은 `retry::classify_stream_end`·`stream_backoff_cap`·`full_jitter`: Transient 무한 재시도, Other 연속 10회 후 포기, Fatal·포기 시 **기다리던 모든 실행을 그 오류로 실패**시킨다(리스너 자체는 다음 구독에서 다시 연결을 시도한다). `StopClean`(`Cancelled`)은 Transient처럼 다룬다(기다리는 실행이 있는데 스트림만 취소된 것이므로).
- 결과 리스너 태스크는 `Client`를 붙잡지 않는다(순환 참조 금지) — gRPC 서비스 핸들만 가진다. 모든 `Client` 복제본이 사라지면 끝난다.
- `std::sync::Mutex` 가드를 `.await` 너머로 들지 않는다.
- `start_paused` + `MockEngine` 테스트는 `hatchet_testkit::pin_paused_clock()`. 엔진 밖 상태는 채널로 기다린다. 테스트의 모든 `await`는 시간 제한으로 감싼다. "재연결 시 ID 재전송"은 이벤트 도착이 아니라 **기록된 요청**(`requests_to::<SubscribeToWorkflowRunsRequest>("SubscribeToWorkflowRuns")`)으로 단언한다(목 엔진은 ID별 라우팅 없이 방송한다).
- 공개 항목에는 rustdoc, 빌더·핸들에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- `git push`, `cargo publish`, 태그 생성 금지. **구현자는 커밋하지 않는다**(스테이징까지만). `git commit`/`stash`/`reset`/`checkout` 금지. 5분 넘게 출력 없는 명령 금지.
- 검사: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`, `cargo test --workspace --all-features --locked`, `cargo check --workspace --locked`, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked`.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음.

**Rulings (계획 작성 시 결정):**
- 워커 없이 트리거만 하는 클라이언트는 엔진 버전을 자동으로 확인하지 않는다(숨은 RPC 없음). `Client::check_engine_version()`을 직접 부르라고 `Client`·`run*`의 rustdoc에 안내한다.
- `run_no_wait`는 입력 타입으로 매개변수화된 핸들을 돌려준다: `RunHandle<O>`(`id()`, `result().await -> Result<O>`). 워크플로는 `WorkflowRunHandle`(`result() -> Result<WorkflowResult>`, `WorkflowResult::output(&task)`/`output_by_name::<T>(name)`).
- 단독 작업의 결과는 `results[]` 중 `task_name == 작업 이름`인 항목, 없으면 결과가 하나뿐일 때 그것. 출력이 없거나 타입이 안 맞으면 `Error::RunOutput`.
- 대량 트리거 중간에 한 묶음이 실패하면 거기서 멈추고 `Error::PartialBulkTrigger { run_ids(그때까지 성공한 것), source }` — 이미 시작된 실행의 ID를 잃지 않는다.
- 내부 gRPC 접근자 이름을 `*_grpc()`로 바꾼다(`dispatcher_grpc`, `admin_grpc`, `events_grpc`, `workflows_grpc`) — 공개 `client.events()`와 충돌하지 않게.

## File Structure (`crates/hatchet-client/` 기준)

| 파일 | 책임 |
|---|---|
| `src/events.rs` | `EventsClient`, `PushOpts`, `EventInput`, `PushedEvent`, 요청 조립 |
| `src/runs/mod.rs` | `RunHandle<O>`, `WorkflowRunHandle`, `WorkflowResult`, `Task::run*`, `Workflow::run*` |
| `src/runs/listener.rs` | 공유 결과 리스너(연결 함수 주입형 루프 + `Client` 결선) |
| `src/runs/bulk.rs` | 분할 순수 함수, `run_many` |
| `src/context.rs` | `Context::run`(하위 실행 결과 대기) |
| `src/transport.rs`, `src/worker/mod.rs` | `connect_timeout`, heartbeat 로컬 타임아웃(이월) |
| `crates/hatchet-testkit/src/*` | `disconnect_run_subscribers_with(Status)` |
| `tests/events.rs`, `tests/runs.rs` | `MockEngine` 통합 테스트(H7 합격 기준) |

---

### Task 1: 이벤트, 연결 시간 제한(이월), 내부 접근자 이름 정리

**Produces:**
- `impl Client { pub fn events(&self) -> EventsClient }`; `EventsClient`(`Clone`, `Debug`): `pub async fn push<P: Serialize>(&self, key: impl AsRef<str>, payload: &P, opts: PushOpts) -> Result<PushedEvent>`, `pub async fn bulk_push(&self, events: impl IntoIterator<Item = EventInput>) -> Result<Vec<PushedEvent>>`. (이름을 `Events`/`Event`로 하지 않는 이유: `hatchet_proto::root::{Event, Events}`가 이미 있고 `hatchet_client::hatchet_proto`로 재노출된다.)
- `PushOpts`(`Default`, `Clone`, `Debug`, `#[must_use]`): `.metadata(key, impl Into<Value>)`(누적), `.priority(Priority)`, `.scope(impl Into<String>)`.
- `EventInput::new<P: Serialize>(key, &payload) -> Result<EventInput>` + `.opts(PushOpts)`.
- `PushedEvent { pub id: String, pub key: String }` — `id`는 엔진 응답의 `event_id`, `key`는 엔진이 돌려준 네임스페이스 포함 키.
- `pub(crate) fn events::request(namespace, key, payload: &impl Serialize, opts: &PushOpts) -> Result<root::PushEventRequest>`.
- 내부 접근자 개명(`*_grpc`) — 호출부 13곳: `src/client.rs`(1), `src/context.rs`(6), `src/worker/mod.rs`(6). 이벤트 키에는 `config::namespace::apply`를 쓴다(**`declare::wire_name`이 아니다** — 등록 때 `on_events`도 소문자화하지 않는다). `transport::connect`에 `Endpoint::connect_timeout(CONNECT_TIMEOUT = 10s)`. `worker::beating`에 `tokio::time::timeout(heartbeat::TIMEOUT, …)` 로컬 제한.

**단위 테스트:** `events::request` — 기본(`("dev_", "approval.granted", {"issue":"BLOG-12"})` → `key: "dev_approval.granted"`, `payload: r#"{"issue":"BLOG-12"}"#`, `event_timestamp.is_some()`, 나머지 `None`); 이미 접두가 있으면 중복 없음; **대문자 키는 그대로**(`"Approval.Granted"` → `"dev_Approval.Granted"`); 네임스페이스 없음; 옵션(metadata는 파싱해서 비교, priority 3, scope); 직렬화 불가 payload → `Error::Json`.

**통합 테스트 `tests/events.rs`:** `push_sends_the_namespaced_key_payload_and_metadata`(기록된 `PushEventRequest` 전 필드 + 돌려받은 `Event.id` 비어 있지 않음 + `grpc-timeout` 있음), `bulk_push_sends_every_event_in_one_call`(3건 → `BulkPush` 1회, 순서·키·payload, 돌려받은 `Vec<Event>` 길이 3), `push_retries_a_transient_failure`(`start_paused` + pin; `fail_next("Push", Unavailable)` → 성공, 호출 2회), `a_connect_stall_is_bounded`(선택: **라우팅되지 않는 주소**(예: `10.255.255.1:7077` — `127.0.0.1:1`은 즉시 ECONNREFUSED라 `connect_timeout`을 타지 않는다)로 `push` → `Error::Grpc`가 가상 시간으로 유한하게; `start_paused`, 핀 없음 — 소켓 왕복이 성립하지 않으므로. 샌드박스·CI에서 불안정하면 테스트를 넣지 말고 보고서에 사유를 쓴다).

커밋 메시지(컨트롤러용): `feat(client): events push and bulk push; bounded connects`

---

### Task 2: 결과 리스너, `run_no_wait`·`run`, `Context::run`

**Produces:**
- testkit: `MockEngine::disconnect_run_subscribers_with(&self, status: tonic::Status)`(구독 스트림을 그 상태로 끝냄; 자체 테스트 1개). 구독자 채널은 32칸이고 `send_run_event`는 `try_send`다 — 종료 상태는 버퍼가 차 있어도 **반드시 전달**되게 한다(ListenV2 전달 태스크의 "마지막 한 칸 예약" 방식을 그대로 쓴다).
- `Error` 새 변형: `RunFailed { run_id: String, errors: Vec<TaskFailure> }`(`TaskFailure { pub task_name: String, pub message: String }`), `RunOutput { run_id: String, reason: String }`, `ResultStream(Box<tonic::Status>)`(결과 스트림을 포기했을 때).
- `runs::listener`:
  - `pub(crate) struct RunListener`(`Clone`): `pub(crate) fn new(connect: impl …) -> Self`(백그라운드 태스크는 첫 `wait`에서 lazily spawn), `pub(crate) async fn wait(&self, run_id: String) -> Result<root::WorkflowRunEvent>`.
  - 루프는 "연결 함수"(`FnMut(ReceiverStream<SubscribeToWorkflowRunsRequest>) -> Future<Result<S, Status>>`, `S: Stream<Item = Result<WorkflowRunEvent, Status>>`)를 주입받는다.
  - **수명:** 리스너 태스크는 `Client`만큼 산다(한 번 lazily spawn; 닫았다 여는 것은 gRPC **스트림**뿐이다). `Client`의 `Inner`가 `CancellationToken`의 drop guard를 들고, 루프는 그 토큰을 `select!`한다 — gRPC 핸들의 복제본만으로는 "모든 `Client`가 사라지면 끝난다"가 성립하지 않는다. `Client::new`는 서비스 핸들을 먼저 만들고 그 복제본으로 리스너를 **구성만** 한다(spawn은 첫 `wait`).
  - **순서(결과를 잃지 않는 유일한 방법):** 대기자를 표에 **먼저 등록한 뒤** ID를 요청 스트림에 보낸다(Go `listener.go`도 store → send). 반대면 빠른 FINISHED가 "모르는 ID"로 버려진다.
  - `Cancelled`를 Transient로 다루는 것은 **이 호출부의 재정의**다 — `retry::classify_stream_end`(워커 리스너가 `StopClean`에 의존)를 고치지 않는다.
  - 대기에는 시간 제한이 없다(Go와 같음). `RunHandle::result`의 rustdoc에 "끝나지 않는 실행은 영원히 기다린다 — 필요하면 `tokio::time::timeout`으로 감싸라"를 적는다.
  - 동작: 같은 ID를 여러 곳에서 기다리면 모두에게 전달. FINISHED가 아닌 이벤트·모르는 ID는 무시. 기다리는 실행이 없어지면 스트림을 닫는다. 재연결 시 기다리는 ID 전부 재전송. `wait`의 future가 드롭되면 그 대기자는 표에서 빠진다(마지막 대기자면 ID도 빠짐).
- `Task<I, O>`: `pub async fn run_no_wait(&self, client: &Client, input: &I, opts: RunOpts) -> Result<RunHandle<O>>`, `pub async fn run(&self, client: &Client, input: &I, opts: RunOpts) -> Result<O>`.
- `Workflow`: `run_no_wait<I: Serialize>(..) -> Result<WorkflowRunHandle>`, `run<I: Serialize>(..) -> Result<WorkflowResult>`.
- `RunHandle<O>`(`Clone`, `Debug`, `#[must_use]`): `id() -> &str`, `async fn result(&self) -> Result<O>`. `WorkflowRunHandle`: `id()`, `result() -> Result<WorkflowResult>`. `WorkflowResult`: `run_id()`, `output<PI, O: DeserializeOwned>(&self, task: &Task<PI, O>) -> Result<O>`, `output_by_name<T>(&self, name) -> Result<T>`.
- `Context::run<I: Serialize, O: DeserializeOwned>(&self, task: &Task<I, O>, input: &I, opts: RunOpts) -> Result<O>` — H6의 `trigger_child(method, name, input, opts)`를 `method = "run"`으로 그대로 재사용한 뒤 결과를 기다린다. rustdoc 경고: 자식이 같은(슬롯이 꽉 찬) 워커에서 돌아야 하면 부모가 슬롯을 쥔 채 기다려 교착한다 — 기다리기 전에 `ctx.release_slot()`(H6 수정으로 로컬 슬롯도 푼다)을 부르라고 안내한다.

**단위 테스트 `src/runs/listener.rs`**(`start_paused`, 핀 없음, 스크립트된 연결 함수 — H5 `listener` 테스트와 같은 방식, 요청 스트림으로 들어온 ID를 기록):
- `delivers_a_finished_event_to_its_waiter`
- `two_waiters_for_one_run_both_get_the_result`
- `events_for_unknown_runs_and_non_finished_events_are_ignored`
- `resends_every_pending_id_after_a_reconnect`: 대기 2건 → 스트림 EOF → 두 번째 연결의 요청 스트림에 같은 두 ID가 다시 들어옴 → 결과 전달.
- `a_transient_error_reconnects_with_backoff`(가상 경과 ≤ 정책 상한)
- `a_fatal_status_fails_every_waiter_and_the_next_wait_reconnects`: `Unauthenticated` → 두 대기자 모두 `Err(Error::ResultStream)`; 이후 새 `wait`는 새 연결을 연다.
- `ten_consecutive_other_failures_fail_the_waiters`
- `the_stream_closes_when_nobody_waits`: 결과 전달 뒤 요청 스트림(서버 쪽에서 본 `ReceiverStream`)이 끝남; 다음 `wait`에서 다시 연결.
- `dropping_a_wait_future_forgets_the_run`: 대기 future 드롭 → 재연결 시 그 ID는 재전송되지 않음.

**통합 테스트 `tests/runs.rs`**(`MockEngine`; mock의 id는 엔진 전체 카운터 하나에서 나오므로(`run-1`, `event-2`, …) **정확한 번호를 단언하지 않는다** — "비어 있지 않고 서로 다르며 입력 순서"만; 스트림 open은 메타데이터가 있는 `()` 메시지로, 개별 ID 메시지는 **빈 메타데이터**로 기록된다; 한 테스트 안에서는 **`Client` 하나를 재사용**한다(`client_for`를 두 번 부르면 리스너도 둘이 된다); 테스트는 `requests_to::<SubscribeToWorkflowRunsRequest>`에 ID가 나타난 뒤 `send_run_event`):
- `run_no_wait_triggers_with_the_wire_name_input_and_options`: `Agent-Run`(ns `dev`) → 기록된 `TriggerWorkflowRequest`의 `name == "dev_agent-run"`, `input`, metadata, `priority`, `desired_worker_labels`, 부모 필드는 모두 `None`, `grpc-timeout` 있음; 핸들의 `id()`가 mock이 준 값.
- `run_returns_the_typed_output`: FINISHED `results[{task_name:"agent-run", output:"{\"pr\":null}"}]` → `Out { pr: None }`.
- `a_result_with_an_error_is_a_run_failure`: `results[{task_name, error:"boom"}]` → `Err(Error::RunFailed)`이고 `errors[0] == {task_name, "boom"}`, `run_id` 일치.
- `an_output_of_the_wrong_shape_is_a_run_output_error`.
- `waiting_survives_a_dropped_result_stream`(`start_paused` + pin): `run` spawn → 구독 요청 1건 기록 대기 → `disconnect_run_subscribers()` → 같은 ID의 구독 요청이 **2건**이 될 때까지 대기 → `send_run_event` → `run`이 결과 반환.
- `a_fatal_result_stream_error_fails_the_run`: `disconnect_run_subscribers_with(Unauthenticated)` → `Err(Error::ResultStream)`.
- `two_runs_share_one_subscription_stream`: 동시에 두 `run` → `calls_to("SubscribeToWorkflowRuns")` 중 스트림 open은 1건(open은 `()` 메시지로 기록됨 — `Call::message::<SubscribeToWorkflowRunsRequest>().is_none()`으로 구분), ID 요청은 2건.
- `a_workflow_result_exposes_each_task_output`.
- `a_child_run_from_a_handler_waits_for_its_result`: 워커의 핸들러가 `ctx.run(&child, ..)` → 기록된 트리거에 부모 참조 → 테스트가 child 결과 이벤트를 보내면 핸들러가 그 값을 출력으로 돌려줌(COMPLETED payload로 확인).

커밋 메시지(컨트롤러용): `feat(client): run triggers with a shared, reconnecting result listener`

---

### Task 3: `run_many`와 대량 트리거 분할

**Produces:**
- `runs::bulk`: `pub(crate) const MAX_CHUNK_ITEMS: usize = 1000`, `pub(crate) const MAX_CHUNK_BYTES: usize = 3 * 1024 * 1024`, `pub(crate) fn chunk_ranges(sizes: &[usize]) -> Vec<Range<usize>>`.
- `Task<I, O>::run_many(&self, client: &Client, inputs: impl IntoIterator<Item = (I, RunOpts)>) -> Result<Vec<RunHandle<O>>>`; `Workflow::run_many<I: Serialize>(..) -> Result<Vec<WorkflowRunHandle>>`. 빈 입력 → RPC 없이 `Ok(vec![])`.
- `Error::PartialBulkTrigger { run_ids: Vec<String>, source: Box<Error> }`(중간 묶음 실패). 엔진이 돌려준 ID 수가 그 묶음의 요청 수와 다르면 `Error::BulkTriggerMismatch { expected: usize, got: usize }`.
- testkit(실패 큐를 `VecDeque<Option<Status>>`로 — `None`은 "이번 호출은 통과"; 실패한 호출도 실패 적용 **전에** 기록되므로 호출 수 단언이 성립한다): `MockEngine::fail_after(&self, rpc: &'static str, skip: usize, status: tonic::Status)` — 그 RPC의 앞으로 `skip`번의 호출은 통과시키고 그다음 1회를 실패시킨다(`fail_next(rpc, s)`는 `fail_after(rpc, 0, s)`와 같다). 자체 테스트 1개.

**단위 테스트 `chunk_ranges`:** 빈 입력 → `[]`; 2500개 작은 항목 → `[0..1000, 1000..2000, 2000..2500]`; 정확히 1000개 → 1묶음; 1001개 → 2묶음; 각 1 MiB 항목 7개 → `[0..3, 3..6, 6..7]`(3 MiB 초과 직전까지); 3 MiB를 넘는 단일 항목 → 혼자 1묶음이고 앞뒤 항목과 섞이지 않음; 합이 정확히 3 MiB면 한 묶음.

**통합 테스트(`tests/runs.rs`에 추가):**
- `run_many_splits_2500_runs_into_three_calls`: `calls_to("BulkTriggerWorkflow").len() == 3`, 묶음 크기 `[1000, 1000, 500]`, 돌려받은 핸들 2500개의 ID가 mock이 준 순서 그대로이며 서로 다름, 각 요청의 `name`이 wire name.
- `run_many_keeps_input_order_and_options`: 입력 3건(각기 다른 metadata) → 요청 순서·옵션 보존.
- `a_failed_chunk_reports_the_runs_already_started`: 1500건, `engine.fail_after("BulkTriggerWorkflow", 1, Status::invalid_argument(..))`(재시도되지 않는 코드라 가짜 시계가 필요 없다) → 첫 묶음 성공, 둘째 묶음 실패 → `Err(Error::PartialBulkTrigger { run_ids, source })`이고 `run_ids.len() == 1000`, `source`는 `Error::Grpc(InvalidArgument)`, `BulkTriggerWorkflow` 호출은 정확히 2회.
- `run_many_with_no_inputs_makes_no_call`.

- [ ] `docs/plans/carryover.md`: `## H7에서 (RPC 호출부)`·`## H7에서` 절 삭제(모두 처리). H8 절에 추가: "단독 작업의 `StepRunResult.task_name`이 작업 이름과 같은지(결과 선택 규칙의 전제), 실제 엔진에서 `run`의 결과 구독 순서(트리거 후 구독)로 결과를 놓치지 않는지, `BulkTriggerWorkflow`가 ID를 입력 순서로 돌려주는지 확인."
- [ ] 안정성: `tests/runs.rs`·`tests/events.rs` 20회 반복, paused 테스트 8병렬 × 25회.

커밋 메시지(컨트롤러용): `feat(client): run_many with chunked bulk triggers`

---

## H7 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] push 요청의 키 네임스페이스·payload·metadata JSON 문자열 — `tests/events.rs`.
- [ ] `run`이 FINISHED 결과의 출력 JSON을 타입으로 돌려줌; 결과에 error가 있으면 실패 오류.
- [ ] 결과 대기 중 스트림을 끊어도 재구독 후 결과를 받음 — `waiting_survives_a_dropped_result_stream`.
- [ ] 2500건 대량 트리거 → 3회 호출.
- [ ] 전체 검사 통과, 통합 테스트 20회 반복 안정.
