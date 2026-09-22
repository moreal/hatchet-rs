# P4 실행 제어 — 공개 취소·재실행·조회 API, 취소 오류, 스트림 드레인 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** MVP가 "생성된 gRPC 클라이언트를 직접 쓰라"고 남겨 둔 **취소**를 공개 API로 만들고(`client.runs().cancel(..)`, `RunHandle::cancel`), 같은 `v1.AdminService`에 있는 **재실행**(`ReplayTasks`)과 **실행 조회**(`GetRunDetails`)도 함께 연다. 그러면서 지금 취소와 실패를 구분할 수 없는 문제를 닫는다 — 취소된 실행은 `Error::RunFailed { message: "" }`가 아니라 **`Error::RunCancelled`** 로 올라온다. 마지막으로 이월된 워커 오류 정책을 좁힌다: 치명적 스트림 오류 중 **인증 계열만** 진행 중 작업을 버리고, 나머지는 `WorkerBuilder::stream_error_drain`(기본 30초)만큼 보고를 기다린다. 이월된 측정 세 건(`release_slot` 재확인, 실효 기본 실행 제한 시간, 치명적 오류 경로)도 이 단계에서 끝낸다.

**Architecture:** 새 스트림은 없고, 새 RPC는 셋(`CancelTasks`·`ReplayTasks`·`GetRunDetails`)이며 전부 **이미 생성된** `v1::admin_service_client::AdminServiceClient`에 있다(`hatchet-proto`는 손대지 않는다).
- 클라이언트 표면은 `src/runs/client.rs`(생성)에 새 하위 클라이언트 `RunsClient`로 모은다. 본보기는 `src/rate_limits.rs`의 `RateLimitsClient`다 — **`Client`를 복제해 들고 있는 값 타입**(밀레스톤의 `RunsClient<'a>(&'a Client)`가 아니다, 「Corrections」 1번).
- **이름 충돌이 하나 있다:** `Client::runs()`는 지금 `pub(crate)`로 내부 `RunListener`를 준다(`src/client.rs:200-202`, 호출 5곳). 그것을 `Client::run_listener()`로 바꾸고 공개 `Client::runs() -> RunsClient`를 새로 만든다.
- 필터·상태·조회 결과 타입(`TasksFilter`, `RunStatus`, `RunDetails`, `TaskRunDetail`)도 `src/runs/`에 둔다: 필터는 `src/runs/filter.rs`, 조회 결과는 `src/runs/details.rs`. `src/runs/mod.rs`는 지금처럼 트리거·핸들·`WorkflowResult`를 갖고, 새 모듈을 선언·재노출한다.
- `Error::RunCancelled`의 판정은 **한 함수**(`runs::mod::cancelled_shape`)에만 있고, `succeeded()`가 그것을 쓴다 — `RunHandle::result`와 `WorkflowRunHandle::result`가 같은 함수를 지나므로 두 쪽이 저절로 같아진다. 판정의 근거는 Task 0이 실제 엔진에서 덤프한 모양이다.
- 드레인 정책은 `src/worker/mod.rs`의 `Worker::run` **한 곳**만 바꾼다. `retry::classify_stream_end`의 분류표는 **그대로 둔다**(Go와 같게 유지) — 바뀌는 것은 Fatal을 만난 뒤의 **종료 방식**뿐이다.
- 핸들에 `cancel()`을 달려면 핸들이 `Client`를 들고 있어야 한다. 지금은 `RunListener`만 들고 있으므로 `RunHandle`/`WorkflowRunHandle`의 필드를 `Client`로 바꾼다(「Corrections」 5번).

**Tech Stack:** **새 의존성이 없다.** 필요한 것은 이미 트리에 있다 — `hatchet_proto::v1`의 세 요청/응답 타입, `hatchet_proto::prost_types::Timestamp`(`SystemTime` 변환은 `worker/mod.rs:539`가 이미 쓴다), `serde_json::from_slice`(`bytes` 필드 디코딩), `retry::unary`/`retry::timed`. 새 크레이트도, `Cargo.toml` 변경도 없다.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」(`:16-41`)과 「P4」(`:293-374`). 설계 §5.4(스트림 오류 분류표). 이월: `docs/plans/carryover.md`의 `## MVP 이후` 중 **치명적 스트림 오류 경로**(`:6`), **`release_slot`**(`:7`), **실효 기본 실행 제한 시간**(`:8`), **공개 취소 API**(`:10`), **취소된 실행이 `RunFailed { message: "" }`로 온다**(`:11`), **CANCEL 조건이 실행 중 핸들러를 중단시키는지 미실측**(`:13`).

**Baseline:** `main`의 `8236ba1`(P1·P2·P3 완료, 작업 트리 깨끗함). P3이 만든 `Error::UnsupportedFeature`·`version::ensure_feature`·`IDEMPOTENCY_MIN_ENGINE_VERSION`·`RateLimitsClient`(하위 클라이언트 본보기)·`collision.rs`(`google.rpc.Status` details 디코딩 본보기)를 전제로 한다.

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃과 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`git describe --tags` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이다. **이 절의 사실은 전부 직접 읽어 확인한 것이다 — 밀레스톤 문서의 인용을 그대로 옮긴 것이 아니다.**

**proto — v1 `AdminService`(`api-contracts/v1/workflows.proto`, 이 저장소의 사본과 같은 줄 번호)**
- 서비스 정의 `:12-19`: `PutWorkflow`(`:13`), **`CancelTasks`(`:14`)**, **`ReplayTasks`(`:15`)**, `TriggerWorkflowRun`(`:16`), **`GetRunDetails`(`:17`)**, `BranchDurableTask`(`:18`). 취소는 **REST 전용이 아니다.**
- `CancelTasksRequest { repeated string external_ids = 1; optional TasksFilter filter = 2; }` — `:21-24`. 주석은 `external_ids`가 "a list of external UUIDs"라고만 적혀 있다(**"task run"인지 "workflow run"인지 쓰여 있지 않다** — Task 0이 실측한다).
- `ReplayTasksRequest` 는 같은 모양 — `:26-29`. 응답은 `CancelTasksResponse { repeated string cancelled_tasks = 1; }`(`:39-41`), `ReplayTasksResponse { repeated string replayed_tasks = 1; }`(`:43-45`).
- `TasksFilter { repeated string statuses = 1; google.protobuf.Timestamp since = 2; optional google.protobuf.Timestamp until = 3; repeated string workflow_ids = 4; repeated string additional_metadata = 5; }` — `:31-37`. **`since`는 optional이 아니다**(보내지 않으면 `None`이 가고 엔진이 어떻게 보는지는 미확인 → Task 0). `statuses`와 `additional_metadata`가 **문자열 배열**이다.
- `enum RunStatus { QUEUED=0; RUNNING=1; COMPLETED=2; FAILED=3; CANCELLED=4; EVICTED=5; }` — `:86-93`.
- `GetRunDetailsRequest { string external_id = 1; }` — `:215-217`.
- `TaskRunDetail { string external_id=1; RunStatus status=2; optional string error=3; optional bytes output=4; string readable_id=5; bool is_evicted=6; }` — `:219-226`.
- `GetRunDetailsResponse { bytes input=1; RunStatus status=2; map<string, TaskRunDetail> task_runs=3; bool done=4; bytes additional_metadata=5; bool is_evicted=6; }` — `:228-235`. `task_runs`의 주석은 "map of task run external ids to their details"인데 **공식 SDK 둘 다 키를 `readable_id`로 읽는다**(아래) — 주석과 SDK가 어긋난다. `input`·`output`·`additional_metadata`가 **`bytes`**다(트리거 쪽 `TriggerWorkflowRequest.input`은 `string`이다 — `api-contracts/v1/shared/trigger.proto:47`).
- `CreateTaskOpts.timeout` = 필드 3, `string`, 주석 "(optional) the task timeout" — `:184`. 비워 보낼 수 있고 MVP가 그렇게 한다.

**proto — dispatcher(`api-contracts/dispatcher/dispatcher.proto`)**
- `rpc SubscribeToWorkflowRuns(stream SubscribeToWorkflowRunsRequest) returns (stream WorkflowRunEvent)` — `:21`. `rpc ReleaseSlot` — `:37`, 요청 `:483-`.
- `enum WorkflowRunEventType { WORKFLOW_RUN_EVENT_TYPE_FINISHED = 0; }` — `:419-421`. **값이 하나뿐이다** — 결과 스트림에는 "취소됨" 이벤트 종류가 **없다**.
- `message WorkflowRunEvent { workflow_run_id=1; event_type=2; event_timestamp=3; repeated StepRunResult results=4; }` — `:423-432`.
- `message StepRunResult { task_run_external_id=1; task_name=2; job_run_id=3; optional string error=4; optional string output=5; }` — `:434-444`. **상태 필드가 없다.** → 결과 스트림에서 취소를 알아볼 수 있는 유일한 단서는 `error`/`output`의 **모양**이다(P1·P2가 본 "빈 메시지"). Task 0이 세 가지 취소 경로에서 이 두 필드를 그대로 덤프한다.
- `enum StepActionEventType { …; STEP_EVENT_TYPE_CANCELLED = 5; }` — `:272-279`. 워커→엔진 방향에는 CANCELLED가 있다(우리 워커는 취소된 실행에 대해 **아무것도 보고하지 않는다** — `runner.rs:394-400`).

**Go SDK**
- **취소·재실행은 REST로 한다**: `sdks/go/features/runs.go:130-147`(`Cancel` → `api.V1TaskCancelWithBodyWithResponse`), `:106-127`(`Replay` → `V1TaskReplay…`). 즉 **gRPC `CancelTasks`/`ReplayTasks`/`TasksFilter`를 채우는 공식 코드가 존재하지 않는다** → 와이어 인코딩의 근거가 SDK에 없다(Task 0이 실측한다).
- **조회는 gRPC로 한다**: `sdks/go/features/runs.go:78-84`(`GetDetails` → `v0Client.Admin().GetRunDetails`), 매핑은 `pkg/client/admin.go:726-765`. 그 안에서 **`for readableId, detail := range resp.GetTaskRuns()` → `taskRuns[readableId] = …`**(`:734-755`)로 **맵 키를 readable id로 취급한다.**
- 상태 매핑 `taskStatusFromProto` — `pkg/client/admin.go:126-139`: COMPLETED·CANCELLED·FAILED·RUNNING만 옮기고 **나머지는 전부 `QUEUED`로 떨어뜨린다**(EVICTED도 QUEUED가 된다 — 조용한 정보 손실).
- 반환 타입 `TaskRunDetails{ExternalId, ReadableId, Status, Output json.RawMessage, Error *string, IsEvicted}`(`:141-148`), `RunDetails{ExternalId, Status, Input, AdditionalMetadata, TaskRuns map[string]*TaskRunDetails, Done}`(`:150-157`). **`is_evicted`를 `RunDetails`에는 옮기지 않는다**(proto에는 있다).
- 스트림 분류: `pkg/client/retry/stream.go:56-84` — `Canceled`→Stop, `Unauthenticated·PermissionDenied·InvalidArgument·FailedPrecondition·NotFound·Unimplemented`→**Stop**(`:77-79`), `Unavailable·Internal·DeadlineExceeded·ResourceExhausted`→Retry, 나머지→NoProgress. `pkg/client/stream_classify.go:45-68`이 그것을 verdict로 감싼다. **Go는 Stop에서 진행 중 작업을 드레인하지 않는다**(리슨 루프가 오류를 소유자에게 돌려주고 끝난다) → 드레인은 이 SDK의 **의도적 차이**다. 분류 자체는 우리 `retry::classify_stream_end`(`src/retry.rs:69-86`)와 코드 목록까지 같다.

**Python SDK**
- 취소·재실행도 **REST**다: `sdks/python/hatchet_sdk/features/runs.py:62-110`의 `BulkCancelReplayOpts`가 `V1CancelTaskRequest`/`V1ReplayTaskRequest`를 만든다. 규칙 두 개가 눈에 띈다(`:67-73`): **`ids`와 `filters`를 둘 다 주면 `ValueError`, 둘 다 없으면 `ValueError`.**
- 필터 모델 `RunFilter { since: datetime(필수); until; statuses; workflow_ids; additional_metadata: dict[str,str] }` — `:54-59`. `since`가 **필수**인 것은 proto와 같다.
- `additional_metadata`의 인코딩: `maybe_additional_metadata_to_kv`(`sdks/python/hatchet_sdk/clients/v1/api_client.py:22-28`)가 **`[f"{k}:{v}" for k, v in …]`** 로 만든다 → REST 필터에서는 `"key:value"`다. gRPC `TasksFilter.additional_metadata`도 같은 필드 이름·같은 타입이므로 **`"k:v"`가 첫 후보**이지만 확인되지 않았다(Task 0).
- 조회는 gRPC: `sdks/python/hatchet_sdk/clients/admin.py:690-732`. `task_runs={readable_id: TaskRunDetail(readable_id=readable_id, …) for readable_id, details in response.task_runs.items()}`(`:716-730`) — **Go와 같게 맵 키를 readable id로 읽는다.** `input`/`output`/`additional_metadata`는 `json.loads(...decode("utf-8")) if … else None`, `is_evicted`는 `getattr(details, "is_evicted", False)`(옛 proto 대비 방어).
- `RunStatus`(`clients/admin.py:64-100`)에는 **EVICTED가 없다** — `from_proto`가 다섯 값만 받고 나머지는 `ValueError`(`:83`). 즉 v0.107.0 proto의 `EVICTED`를 Python은 디코딩하지 못한다.

**이 저장소의 현재 코드 (구현자가 고칠 지점)**
- `Client`: `src/client.rs`. `pub(crate) fn runs(&self) -> &RunListener`가 `:198-202`, `Inner.runs`가 `:68`. 하위 클라이언트 접근자 본보기는 `events()`(`:238-241`)·`rate_limits()`(`:243-246`). `admin_grpc()`(`:204-212`)가 이미 gzip 분기를 한다. `runs()` 호출 5곳: `src/runs/mod.rs:71, 200, 224, 288`, `src/context.rs:755`.
- `RateLimitsClient`: `src/rate_limits.rs` 전체(110줄) — 하위 클라이언트의 모양·rustdoc 분량·`InvalidArgument` 선검증·`retry::unary`+`retry::timed` 사용법이 전부 여기에 있다. **P4의 새 클라이언트는 이 파일을 본보기로 쓴다.**
- `src/runs/mod.rs`: `RunHandle`(`:294-392`, 필드 `:307-312`, `Clone` `:316-325`, `Debug` `:327-334`, `id()` `:336-342`, `result()` `:344-391`), `WorkflowRunHandle`(`:394-445`), `WorkflowResult`(`:447-507`), `named`(`:512-521`), `listed`(`:523-533`), **`succeeded`(`:535-558`)**, `output_of`(`:560-584`), `was_skipped`(`:586-596`), `decode`(`:598-619`), 단위 테스트 `mod tests`(`:621-`, `result(task, output, error)`·`event(results)` 헬퍼가 `:652-668`).
- `src/error.rs`: `Error`는 **이미 `#[non_exhaustive]`**(`:5`). `RunFailed { run_id, errors: Vec<TaskFailure> }`(`:88-95`), `RunOutput { run_id, reason }`(`:97-106`), `UnsupportedFeature { feature, found, minimum }`(`:43-54`), `TaskFailure`(`:190-197`), `IdempotencyCollision`(`:199-209`), `failures()`(`:213-219`).
- `src/version.rs`: `MIN_ENGINE_VERSION`(`:6`), `IDEMPOTENCY_MIN_ENGINE_VERSION`(`:16`), `ensure_supported`(`:20-30`), **`ensure_feature(feature, minimum, reported)`(`:33-44`)**, `parse`(`:47-58`).
- `src/worker/mod.rs`: `DEFAULT_SHUTDOWN_GRACE`(`:38`), `UNSUBSCRIBE_TIMEOUT`(`:48`), `WorkerBuilder` 필드(`:75-83`)·`Debug`(`:85-95`)·`shutdown_grace`(`:135-139`)·`build`(`:159-223`), `Worker` 필드(`:270-277`)·`Debug`(`:279-289`)·**`run`(`:327-372`, 오류 분기가 `:356-364`)**·`unsubscribe`(`:456-480`).
- `src/worker/runner.rs`: `drain(grace)`(`:131-158`) — 우아하다(대기 → `cancel_all` → `CANCEL_SETTLE` 뒤 드롭), `abort_all()`(`:160-167`) — 즉시 드롭, `in_flight()`(`:126-129`), 취소된 실행은 **아무것도 보고하지 않는다**(`:394-400`).
- `src/worker/events.rs`: `failed(action, worker_id, error)`(`:44-57`)가 `Value::String(error.message().to_string()).to_string()`을 payload로 보낸다 → **빈 메시지의 `TaskError`는 빈 JSON 문자열로 나간다**(취소 모양과 헷갈릴 수 있는 유일한 자체 경로).
- `src/retry.rs`: `classify_stream_end`(`:69-86`), `StreamErrorClass`(`:55-67`), `STREAM_MAX_CONSECUTIVE_OTHER_FAILURES`(`:19`), 분류표 테스트(`:198-223`).
- `src/worker/listener.rs`: `run(connect, on_action, stop)`(`:30-89`) — `Fatal`이면 `Err(stream_error(status))`(`:67`), `Other` 10회면 같은 오류(`:70-72`). **여기는 바꾸지 않는다**(정책은 `Worker::run`에서 결정한다).
- `src/context.rs`: `task_run_id()`·`worker_id()` 접근자, `run`이 `self.engine("run")?.runs().wait(run_id)`를 쓰는 곳 `:755`, `cancelled()`/`is_cancelled()`.
- `MockEngine`: `crates/hatchet-testkit/src/lib.rs` — `fail_next(rpc, Status)`(`:354`), `fail_after`(`:374`), `send_run_event`(`:407`), `disconnect_listeners_with`(`:345`), `disconnect_run_subscribers_with`(`:423`), `calls_to`(`:444`), `requests_to`(`:468`), `wait_for_calls`(`:493`), `wait_until`(`:552`), `set_version`(`:316`), `TENANT_ID`(`:234`). `State`: `enter`(`:101`), `next_id`(`:157`), `short_change_next_bulk_trigger`(`:205`)·`take_short_bulk_trigger`(`:212`)가 **"테스트가 응답을 꽂는" 본보기**다.
- `crates/hatchet-testkit/src/services.rs`: `cancel_tasks`(`:47-53`)·`replay_tasks`(`:55-61`)·`get_run_details`(`:71-77`)가 지금 **기록만 하고 `unsupported`** 를 돌려준다 → 이 셋에 응답을 넣는 것이 목 확장 전부다.
- 통합 하네스: `crates/hatchet-integration-tests/tests/engine/harness.rs` — `engine()`(`:100`), `requested_version()`(`:130`), `namespace(test)`(`:142`), `within`(`:156`)/`within_for`(`:166`), `spawn`(`:183`)→`Running::{stop, ask_to_stop, has_stopped, wait}`, `Engine::{version(:247), grpc_host_port(:257), client(:267), client_builder(:276)}`, `RUN_LIMIT`(`:72`, 60초), `START_LIMIT`(`:70`, 120초).
- **MVP의 원시 취소 테스트**: `crates/hatchet-integration-tests/tests/engine/scheduling.rs:34-165` — `a_cancelled_run_signals_its_handler`. 세 가지를 이미 실측해 두었다(두 엔진 버전): (1) **실행 중 핸들러에 `ctx.cancelled()`가 발동한다**, (2) 취소하는 id는 **작업 실행(task run)의 external id**이고 `Context::task_run_id()`가 그것을 준다, (3) 단일 작업 실행에서는 **작업 실행 id와 워크플로 실행 id가 같다**(그래서 이 테스트는 작업 둘을 쓴다). 취소한 뒤 **결과를 기다리지 않는다** — "취소된 실행이 FINISHED 이벤트를 주는지 모른다"고 주석에 적혀 있다(`:45-47`). Task N이 이 테스트를 공개 API로 바꾼다.
- `lifecycle.rs`의 이월 관련 테스트 둘: `release_slot_is_accepted_but_does_not_free_the_worker`, `a_task_without_an_execution_timeout_runs`.
- `crates/hatchet-client/tests/worker.rs:540-562` — `an_unauthenticated_stream_ends_the_worker_with_that_error`(지금 "Unsubscribe가 없다"를 단언한다 → 인증 계열에서는 그대로 유지된다).
- `crates/hatchet-proto/tests/grpc_paths.rs:86-93` — `/v1.AdminService/PutWorkflow` 경로 테스트의 본보기.

---

## Corrections to the milestone doc

P4 절(`docs/2026-09-22-hatchet-rs-post-mvp.md:293-374`)을 공식 체크아웃·이 저장소의 현재 코드와 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **`RunsClient`는 수명 인자를 갖지 않는다.** 밀레스톤 산출물(`:301-302`)은 `pub struct RunsClient<'a>(&'a Client)`다. 이 크레이트의 하위 클라이언트 둘(`EventsClient`, `RateLimitsClient`)은 모두 **`Client`를 복제해 들고 있는 값 타입**이고(`src/events.rs`, `src/rate_limits.rs:49-57`), `Client`는 `Arc` 하나라 복제가 싸다. 수명 인자는 `let runs = client.runs();`를 빌림 검사에 묶이게 만들 뿐이다. → `#[derive(Clone, Debug)] pub struct RunsClient { client: Client }`.
2. **`Client::runs()`라는 이름이 이미 쓰이고 있다.** 밀레스톤은 `impl Client { pub fn runs(&self) -> RunsClient<'_>; }`만 적었다. 실제로는 `pub(crate) fn runs(&self) -> &RunListener`(`src/client.rs:200-202`)가 있고 호출 5곳이다. → 내부 접근자를 **`Client::run_listener()`** 로 바꾼다(`pub(crate)`이므로 공개 API 변경이 아니다). 이것을 Task 1의 첫 단계로 못 박는다 — 나중에 하면 두 이름이 섞인다.
3. **`RunDetails`는 공개 필드가 아니라 접근자다.** 밀레스톤(`:322-332`)은 `pub status` / `pub done` / `pub is_evicted`를 적었다. 같은 성격의 읽기 모델인 `WorkflowResult`(`src/runs/mod.rs:447-507`)는 필드를 모두 비공개로 두고 접근자만 준다. 공개 필드는 `bytes` 원문을 노출하거나 필드를 늘릴 때 깨진다. → 전부 접근자(`status()`, `is_done()`, `is_evicted()`, …). `TaskFailure`·`IdempotencyCollision`처럼 **작고 끝난** 보조 구조체만 공개 필드를 쓴다는 기존 구분을 지킨다.
4. **`additional_metadata`는 `&Map<String, Value>`가 아니라 제네릭 접근자다.** 밀레스톤(`:329`)은 `-> &Map<String, Value>`를 적었다. 이 크레이트의 공개 API에는 `serde_json::Map`이 한 번도 나오지 않고(항상 `T: DeserializeOwned` 또는 `&Value` 없이 제네릭), 와이어는 `bytes`라 미리 파싱해 두면 실패를 생성 시점으로 끌고 온다. → `pub fn additional_metadata<T: DeserializeOwned>(&self) -> Result<T>`. `serde_json::Value`를 넣으면 밀레스톤이 원한 맵이 그대로 나온다.
5. **핸들이 `Client`를 들고 가게 바꾼다 — 문서화된 동작이 하나 바뀐다.** 밀레스톤(`:335-336`)은 `RunHandle::cancel(&self) -> Result<()>`를 적었지만, 지금 핸들은 `RunListener`만 들고 있어서 RPC를 낼 수 없다(`src/runs/mod.rs:307-312`). → 필드를 `client: Client`로 바꾸고 결과 대기는 `self.client.run_listener()`로 한다. 그 결과 **"핸들은 `Client`를 살려 두지 않는다"는 지금의 rustdoc(`:300-305`, `:357-361`, `:400-402`)이 거짓이 된다** — 세 곳을 고치고, 바뀐 쪽이 더 안전하다는 것(마지막 `Client`가 드롭된 뒤 `result()`가 `ResultStream`으로 실패하던 함정이 사라진다)을 Sacho 조각에 적는다. 순환 참조는 생기지 않는다: `RunListener`의 `Shared`는 `Client`를 들지 않는다(`src/client.rs:65-67`의 주석이 그 불변식을 적어 두었다).
6. **`cancel`/`replay`의 인자 타입.** 밀레스톤(`:305-308`)은 `impl IntoIterator<Item = &str>`다. 실제 호출자가 들고 있는 것은 대개 `Vec<String>`(`run_many`의 결과, `RunDetails::tasks`의 id)이라 `&str`만 받으면 매번 `iter().map(String::as_str)`를 쓰게 된다. 이 크레이트는 문자열을 받을 때 `impl Into<String>`(`register`, `metadata`, `label`)이나 `impl AsRef<str>`(`rate_limits().put`)을 쓴다. → **`impl IntoIterator<Item = impl Into<String>>`**.
7. **빈 id 목록과 "필터도 id도 없음"은 오류다.** 밀레스톤에 규칙이 없다. Python은 둘 다 `ValueError`로 막는다(`features/runs.py:67-73`). 엔진이 빈 `external_ids` + 필터 없음을 어떻게 보는지는 모른다(전부 취소일 수도, 무시일 수도 — Task 0 Probe F가 본다). P2의 교훈("조용히 아무것도 하지 않는 호출이 최악")에 따라 **`Error::InvalidArgument`로 선검증한다**. 공백뿐인 id도 같다(P3이 선언에서 확립한 blank-value 규칙과 같은 근거).
8. **`RunStatus`에는 `#[non_exhaustive]`를 붙인다 — P3 「Corrections」 14번의 예외다.** P3은 proto 열거형을 비추는 공개 열거형에 `#[non_exhaustive]`를 붙이지 않기로 했다. 그 근거는 "닫힌 집합이고 **요청 방향**이라 우리가 값을 고른다"였다. `RunStatus`는 **응답 방향**이고 집합은 엔진이 늘린다(`EVICTED`가 실제로 나중에 들어왔고, Python은 아직 디코딩하지 못한다 — `clients/admin.py:64-83`). → `#[non_exhaustive]`를 붙이고, 그 이유를 rustdoc에 적는다.
9. **모르는 상태 값은 조용히 `Queued`로 떨어뜨리지 않는다.** Go는 그렇게 한다(`pkg/client/admin.go:136-137`, `default: QUEUED`) — EVICTED마저 QUEUED가 된다. Python은 예외를 던진다(`:83`). 조용한 오답은 P2 이후 이 SDK가 거부하는 모양이므로 **오류**로 만든다: `Error::UnknownRunStatus { run_id, status: i32 }`(새 변형, `Error`가 `#[non_exhaustive]`이므로 깨는 변경 아님). 지원하는 두 엔진에서는 도달할 수 없고, **이 SDK보다 새 엔진에서만** 나온다는 것을 rustdoc에 적는다.
10. **`RunDetails::tasks()`의 키는 `readable_id`다(proto 주석과 다르다).** 밀레스톤(`:331`)은 `// key = task run external id`라고 적었고 proto 주석(`:231`)도 그렇게 말한다. 그러나 **Go(`pkg/client/admin.go:734-755`)와 Python(`clients/admin.py:716-730`) 둘 다 맵 키를 readable id로 읽는다.** → 우리는 **맵 키를 믿지 않는다**: 값의 `readable_id` 필드로 색인하고(그 필드는 어느 쪽이든 옳다), 실제 맵 키가 무엇이었는지는 Task 0 Probe D가 기록한다. `tasks()`는 `(&str /* readable id */, &TaskRunDetail)`를 준다.
11. **취소 판정에 `GetRunDetails`를 쓰지 않는다.** "결과 스트림이 애매하면 조회로 확인하면 된다"는 유혹이 있지만 (a) `GetRunDetails`는 v0.80.0에 없을 수 있어 게이트 대상이고, (b) 결과를 기다리는 모든 경로에 RPC 하나를 더하는 것이며, (c) 조회 시점의 상태는 스트림이 말한 것과 다를 수 있다. → 판정은 **`WorkflowRunEvent`만 보고** 한다. 한 함수(`cancelled_shape`)에 모으고 그 함수의 본문을 Task 0의 덤프로 쓴다.
12. **`WorkflowRunEventType`에는 값이 하나뿐이다**(`dispatcher.proto:419-421`) — `FINISHED`. 밀레스톤은 "취소된 실행이 어떤 이벤트를 주는가"를 열어 두었지만, **이벤트 종류로는 절대 구분할 수 없다**는 것이 proto에서 이미 확정이다. 남은 자유도는 `StepRunResult.error`/`.output`의 모양과 "이벤트가 오는가/안 오는가"뿐이다. Task 0은 그 둘만 측정하면 된다.
13. **드레인은 `Other` 급 give-up에도 적용된다.** 밀레스톤(`:348`)은 "인증 계열만 즉시 중단, 나머지 Fatal은 드레인"이라고 적었다. 분류가 `Other`인데 10회 연속 실패해 포기하는 경로(`src/worker/listener.rs:68-73`)도 `Worker::run`에는 똑같이 `Err(Error::Grpc(..))`로 온다. 그쪽도 **드레인한다**(작업 손실이 더 적고, 특별 취급할 근거가 없다). 판정은 오류의 gRPC 코드 하나로 한다: `Unauthenticated`·`PermissionDenied`면 즉시, 그 밖이면 드레인.
14. **`stream_error_drain(Duration::ZERO)`가 옛 동작이다.** 밀레스톤은 기본값 30초만 적었다. 0을 주면 `Runner::drain(ZERO)`가 곧바로 `cancel_all` → `CANCEL_SETTLE` 뒤 드롭이므로(`runner.rs:136-157`) Go에 가까운 동작이 된다(단, 취소 신호를 받은 핸들러가 스스로 끝낼 틈은 준다). rustdoc에 그렇게 적는다. `abort_all`은 인증 계열에만 남는다.
15. **`GetRunDetails`의 게이트는 "버전 선조회"가 아니라 "`Unimplemented` 번역"이다.** 밀레스톤(`:353`)은 "v0.80.0에서 `Unimplemented`가 나오면 게이트한다"고만 적었다. 호출마다 `GetVersion`을 먼저 하는 것은 조회 한 번을 두 번으로 만든다. → `details()`는 그냥 부르고, `Unimplemented`가 오면 그때 엔진 버전을 **best-effort**로 물어 `Error::UnsupportedFeature { feature: "run details (GetRunDetails)", found, minimum }`로 바꾼다(버전 조회마저 실패하면 `found: "unknown"`). Task 0 결론 (d)가 "v0.80.0에도 있다"면 상수(`RUN_DETAILS_MIN_ENGINE_VERSION`)를 만들지 않고 번역 코드만 남긴다(엔진이 새로 빼거나 옛 버전을 만날 때를 위한 방어).
16. **합격 기준 4의 "완료·실패 이벤트가 오지 않는다"는 그대로 쓸 수 없다.** 밀레스톤(`:363`)은 취소 뒤 "완료·실패 이벤트가 오지 않는다"를 요구한다. 그런데 `WorkflowRunEvent`는 종류가 `FINISHED` 하나뿐이고(12번), 우리 워커는 취소된 실행에 대해 아무것도 보고하지 않는다(`runner.rs:394-400`) — 즉 "이벤트가 오지 않는다"는 것은 **엔진이 FINISHED를 보내는지**의 문제다. Task 0 (a)가 그것을 실측하고, 기준 4의 테스트는 실측대로 쓴다: FINISHED가 오면 `Error::RunCancelled`를 단언하고, 오지 않으면 "정해진 창 안에 결과가 오지 않는다"를 대조군과 함께 단언한다.
17. **MVP의 원시 취소 테스트는 `lifecycle.rs`가 아니라 `scheduling.rs`에 있다.** 밀레스톤과 이 단계의 지시서가 `lifecycle.rs`라고 적었지만 실제 위치는 `crates/hatchet-integration-tests/tests/engine/scheduling.rs:34-165`이고, 그 파일 머리말이 "cancellation (criterion 5)"를 자기 책임으로 적어 두었다. → 공개 API로 바꾸는 것도 그 파일에서 한다(`cancel_tasks` 헬퍼와 `AdminServiceClient`·`CancelTasksRequest`·`Channel` import가 함께 사라진다).
18. **"CANCEL 조건이 실행 중 핸들러를 중단시키는가"는 P4가 답할 수 있다.** carryover `:13`은 미실측으로 남아 있고 P2는 "조건이 발동하면 핸들러는 아예 돌지 않는다"까지만 봤다. P2의 `cancel_if`는 **큐잉 게이트**라 이미 시작한 작업에는 조건이 걸리지 않을 수 있다 → Task 0 (b)가 "이미 RUNNING인 작업에 `cancel_if` 이벤트를 던진다"를 명시적으로 하고, 결과를 rustdoc·README·carryover에 반영한다(미실측 문구를 지우거나 사실로 대체).
19. **목 확장은 밀레스톤보다 작다.** 밀레스톤(`:356-357`)은 세 핸들러 + `set_run_details`를 적었다. 세 핸들러는 **이미 기록까지 하고 있고**(`services.rs:47-77`) `unsupported`만 돌려준다 → 응답 세 줄과 `State`의 작은 저장소 둘(`run_details` 맵, `matching_tasks` 목록)이면 끝이다. 드레인 검증은 `disconnect_listeners_with`로 충분하다(밀레스톤과 같음).

---

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. **새 의존성·새 크레이트 없음**, `Cargo.toml`·`Cargo.lock` 변경 없음(있다면 보고서에 이유를 적는다).
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다.** 참고는 위 「사전 확인한 사실」의 공식 v0.107.0 경로뿐. 새 사실이 필요하면 그 체크아웃을 직접 읽고 `path:line`을 보고서에 적는다.
- **구현자는 커밋하지 않는다.** `git add`까지만 한다(컨트롤러가 SSH 서명 커밋을 만든다). `git commit`/`stash`/`reset`/`checkout`/`restore`/`push`/태그 생성/`cargo publish` 전부 금지. GitHub 공개 설정 변경도 금지.
- 매 태스크가 끝날 때 워크스페이스가 초록이어야 한다:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
  cargo test --workspace --all-features --locked
  ```
  추가로 태스크가 공개 API나 문서를 건드리면: `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked`, `cargo build -p hatchet-client --examples --locked`.
- **테스트 규칙(AGENTS.md):**
  - Docker가 필요한 테스트는 전부 `#[ignore = "needs Docker"]`. `cargo test --workspace --all-features --locked`는 Docker 없이 통과해야 한다.
  - 통합 테스트는 엔진 하나를 공유한다 → 테스트마다 **소문자** 고유 네임스페이스(`harness::namespace("my_test")` → `it-my-test-k3f9qz`)와 고유 워커 이름. 테스트 하나당 `Client` 하나.
  - **함정: `harness::namespace`가 돌려주는 문자열에는 끝의 `_`가 없다.** `Client::builder().namespace(..)`가 `config::namespace::normalize`로 `_`를 붙인다. 원시 proto로 같은 이름을 만들 때는 **`format!("{namespace}_{name}")`**여야 한다.
  - 실행 명령(버전마다 따로, 필터로 좁혀서):
    ```sh
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored run_control:: --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored run_control:: --test-threads=4
    ```
    마지막에는 필터 없이 전체를 두 버전에서 한 번씩 돌린다.
  - **오래 걸리는 실행은 백그라운드로 로그 파일에 흘리고 주기적으로 확인한다.** P4에는 **70초·5분짜리 실행**이 있다(Task 0 Probe G) — 그 프로브는 반드시 백그라운드로 돌린다:
    ```sh
    bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p4_default_timeout --test-threads=1 --nocapture > /tmp/p4-timeout-107.log 2>&1' &
    ```
    그리고 `tail -5 /tmp/p4-timeout-107.log`를 몇 분마다 본다. 전경에서 5분 넘게 기다리는 명령은 **금지**(WATCHDOG).
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - **시간에 예민한 테스트의 규칙(P2·P3에서 확립, 그대로 적용):** (a) "언제 무엇이 일어났나"는 벽시계가 아니라 **핸들러가 mpsc로 보내는 관찰**로 판정한다, (b) 하한은 **트리거 시각** 기준으로 재고 여유 있게 본다, (c) 상한은 `within_for`로 넉넉히, (d) **부정 증명("취소되지 않았다", "결과가 오지 않았다")은 반드시 같은 창에서 발동했어야 할 관찰 가능한 대조군과 함께 둔다**, (e) 잠·창은 **5초 이상**(1초 조건이 두 엔진에서 발동하지 않는 것을 P2가 관찰했다).
  - **실행별 사실은 실행 id로 짝지어 증명한다**(P3에서 확립): "어느 실행이 취소됐는지"는 `RunHandle::id()`/`Context::task_run_id()`를 관찰과 함께 보내 맞춘다. 세어서 맞히지 않는다.
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`.
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- **P1–P3에서 관찰된 사실(테스트를 짤 때 쓴다):** 엔진은 등록을 거의 무엇이든 받아들인다 → **수용 ≠ 동작, 기능마다 행동 프로브가 따로 있어야 한다.** 엔진이 취소한 실행은 지금 `Error::RunFailed`에 빈 메시지로 온다(P4가 고치는 바로 그것). v0.80.0은 실행의 첫 작업을 배정하는 데 십수 초가 걸릴 수 있다. 명시적 `strategy` 없는 `Concurrency`는 대기가 아니라 취소다(Probe B의 취소 원천으로 쓴다).
- 공개 항목에는 rustdoc(**컴파일되는** 예제 포함), 빌더·핸들에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **디스크:** 태스크를 시작할 때마다 `df -h /`. **여유가 10 GiB 미만이면 멈추고 보고한다.** 필요하면 `cargo clean -p hatchet-integration-tests`.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`).
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행·70초·5분 프로브는 백그라운드로 로그에 흘리고 주기적으로 확인하며, 중간 보고(스파이크 결과 표를 조금씩 채우는 것 포함)를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <kebab-topic>`로 조각을 추가한다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다. **이 단계에는 깨는 변경이 둘 있다**(핸들이 `Client`를 살려 둔다 — 동작 변화; 취소된 실행이 `RunFailed` 대신 `RunCancelled`가 된다 — `match`를 쓰는 코드가 달라진다). 두 조각에 `breaking` 표시와 before/after 코드를 적는다.

## 목 엔진(`MockEngine`) 확장

1. **`AdminService::cancel_tasks`·`replay_tasks`에 응답을 넣는다**(Task 1). 지금은 기록 후 `unsupported`(`services.rs:47-61`). 규칙: 요청에 `external_ids`가 있으면 **그것을 그대로 echo**하고, 없으면(= 필터 호출) `State`의 `matching_tasks` 목록을 돌려준다. echo는 "SDK가 응답을 어떻게 옮기는가"를 시험 가능하게 하고, 필터 경로는 테스트가 답을 꽂을 수 있게 한다.
2. **`MockEngine::set_matching_tasks(ids)`**(Task 2) — 필터 호출의 응답. 기본값은 빈 목록.
3. **`AdminService::get_run_details`에 canned 응답**(Task 3) + **`MockEngine::set_run_details(external_id, GetRunDetailsResponse)`**. 등록되지 않은 id는 `Status::not_found`를 돌려준다(엔진도 그럴 것이고, 테스트가 실수로 빈 응답을 보고 통과하지 않게 한다). `State`에 `Mutex<HashMap<String, GetRunDetailsResponse>>` 하나.
4. **그 밖에는 없다.** 취소된 실행 모양은 이미 있는 `send_run_event(WorkflowRunEvent)`로 꽂고, 드레인은 `disconnect_listeners_with(status)`로 만든다. `fail_next(rpc, Status)`가 `Unimplemented` 주입(게이트 번역 시험)에 그대로 쓰인다.

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/runs/client.rs` | (생성) `RunsClient`와 `cancel`/`cancel_matching`/`replay`/`replay_matching`/`details`, 선검증, `Unimplemented` 번역 |
| `src/runs/filter.rs` | (생성) `TasksFilter`, `RunStatus`와 그 와이어 이름·검증 |
| `src/runs/details.rs` | (생성) `RunDetails`, `TaskRunDetail`과 타입 접근자(`input::<T>()`, `task(&task)`, `output_of::<O>(&task)`) |
| `src/runs/mod.rs` | 새 모듈 선언·재노출, `RunHandle`/`WorkflowRunHandle`이 `Client`를 들게 바꾸기, `cancel()` 둘, `succeeded`에 취소 판정(`cancelled_shape`) |
| `src/client.rs` | `runs()` → `run_listener()` 개명, 공개 `runs() -> RunsClient` |
| `src/context.rs` | `runs()` 호출 지점(`:755`)을 `run_listener()`로 |
| `src/error.rs` | `Error::{RunCancelled, UnknownRunStatus}`, `RunFailed`의 rustdoc에서 "취소도 여기로 온다"는 문구 정정 |
| `src/worker/mod.rs` | `WorkerBuilder::stream_error_drain`, `Worker::run`의 오류 분기(인증 계열 vs 드레인), `Worker` 필드와 `Debug` |
| `src/worker/events.rs` | `failed()`가 **빈 메시지를 그대로 보내지 않게** 한다(취소 모양과의 혼동 차단) |
| `src/version.rs` | (Task 0 결론 (d)가 요구할 때만) `RUN_DETAILS_MIN_ENGINE_VERSION` |
| `src/declare/options.rs`, `src/declare/task.rs` | `Concurrency`·`cancel_if`·`execution_timeout` rustdoc의 "빈 메시지 `RunFailed`" 문구를 `RunCancelled`로, 기본 제한 시간 측정값 반영 |
| `src/lib.rs` | 새 공개 항목 재노출, 크레이트 문서에 실행 제어 한 문장 |
| `crates/hatchet-testkit/src/services.rs` | 세 핸들러의 응답 |
| `crates/hatchet-testkit/src/{lib.rs,state.rs}` | `set_run_details`, `set_matching_tasks` |
| `crates/hatchet-proto/tests/grpc_paths.rs` | `/v1.AdminService/{CancelTasks,ReplayTasks,GetRunDetails}` 경로 테스트 |
| `tests/runs.rs` | 목 서버: 합격 기준 1·2, 취소 오류 매핑, 게이트 번역 |
| `tests/worker.rs` | 목 서버: 합격 기준 3(드레인) |
| `examples/long_running.rs` | 공개 API로 취소해 보이기 |
| `examples/README.md` | 예제 설명 한 줄 |
| `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap / Differences / Known limitations |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | P4가 닫는 항목 삭제, 새 관찰 추가 |
| `docs/2026-09-22-hatchet-rs-post-mvp.md` | P4 절을 "완료"로 표시 |
| `crates/hatchet-integration-tests/tests/engine.rs` | 새 모듈 선언 |
| `…/tests/engine/spike_p4.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/run_control.rs` | (생성) 합격 기준 4·5·6과 게이트 테스트 |
| `…/tests/engine/scheduling.rs` | MVP의 원시 `CancelTasks`를 공개 API로 교체 |
| `…/tests/engine/lifecycle.rs` | `release_slot` 재확인 결과, 기본 제한 시간 측정의 회귀 테스트 |

---

### Task 0: 실제 엔진 스파이크 — 취소는 어떤 모양으로 오는가, 무엇을 취소할 수 있는가 (**Docker 필요**)

**왜:** P4에서 **와이어가 말해 주지 않는 것이 네 가지**다.
1. **`CancelTasksRequest.external_ids`가 무엇의 id인가.** proto 주석은 "a list of external UUIDs"뿐이고(`workflows.proto:22`), 공식 SDK 둘 다 gRPC 대신 REST를 쓰므로 근거가 없다. MVP 테스트는 **작업 실행 id**로 취소해 성공했지만(`scheduling.rs:39-44`), `RunHandle`이 들고 있는 것은 **워크플로 실행 id**다. 워크플로 실행 id로 취소가 되지 않으면 `RunHandle::cancel`의 설계가 완전히 달라진다(조회로 작업 id를 먼저 알아내야 하고, 그러면 v0.80.0에서 못 쓸 수도 있다).
2. **취소된 실행이 결과 스트림에 어떤 모양으로 나타나는가.** `WorkflowRunEventType`에는 `FINISHED` 하나뿐이고 `StepRunResult`에는 상태가 없다(`dispatcher.proto:419-444`) → 판정할 수 있는 것은 `error`/`output`의 모양과 "이벤트가 오는가"뿐이다. P1·P2는 빈 메시지를 봤지만 **`error`가 `Some("")`인지 `Some("\"\"")`인지, `output`이 있는지, 세 가지 취소 원천(명시적 취소·동시성 취소·`cancel_if`)이 같은 모양인지** 아무도 기록하지 않았다. `Error::RunCancelled`의 판정 함수가 이 덤프로 쓰인다.
3. **`TasksFilter`를 아무도 채우지 않는다.** `since`가 필수인데 "전부"를 표현할 방법이 없고, `additional_metadata`가 문자열 배열이며(REST 관례는 `"k:v"`), `statuses`도 문자열이다. 세 가지 다 실측해야 한다.
4. **`GetRunDetails`가 v0.80.0에 있는지, 응답의 맵 키가 무엇인지.** 공식 SDK 둘은 맵 키를 `readable_id`로 읽지만 proto 주석은 external id라고 말한다 — 둘 중 하나가 틀렸다.

거기에 **이월된 측정 두 건**(실효 기본 실행 제한 시간, `release_slot` 재확인)이 붙는다. P1–P3의 교훈이 그대로 걸린다: **수용 ≠ 동작**, 그리고 **부정 증명에는 대조군이 필요하다.**

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일을 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다. 뒤 태스크들은 그 절의 **결론 (a)–(j)** 를 근거로 분기한다.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/spike_p4.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: 이 계획 파일의 「Task 0 스파이크 결과」 절 (**남긴다**)

- [ ] 디스크를 본다. 10 GiB 미만이면 멈추고 보고한다.
  ```sh
  df -h /
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(알파벳 순서, `scheduling` 뒤):
  ```rust
  #[path = "engine/spike_p4.rs"]
  mod spike_p4;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p4.rs`를 만든다. 공통 헬퍼부터 — **여기서 쓰는 `tokio_stream`은 `hatchet_client::tonic::codegen::tokio_stream`이다**(tonic이 재노출하므로 `Cargo.toml`을 건드리지 않는다):
  ```rust
  //! P4 Task 0 spike: what the engine does when a run is cancelled, replayed
  //! or asked about, what a cancelled run looks like on the result stream, and
  //! what `TasksFilter` actually matches. Deleted once its findings are
  //! recorded in `docs/plans/2026-09-23-p4-run-control.md`.

  use std::time::{Duration, Instant};

  use hatchet_client::{
      Client, Concurrency, Condition, Context, Error, PushOpts, RunOpts, TaskBuilder, TaskError,
      Workflow,
      hatchet_proto::{
          prost_types::Timestamp,
          root::{
              SubscribeToWorkflowRunsRequest, WorkflowRunEvent, dispatcher_client::DispatcherClient,
          },
          v1::{
              CancelTasksRequest, GetRunDetailsRequest, ReplayTasksRequest, TasksFilter,
              admin_service_client::AdminServiceClient,
          },
      },
      tonic::{
          Request, Status,
          codegen::tokio_stream::{StreamExt, wrappers::ReceiverStream},
          transport::Channel,
      },
  };
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Job {
      key: String,
  }

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Done {
      ok: bool,
  }

  /// Long enough that a handler which runs to the end proves the engine did
  /// *not* cancel it, short enough not to hang the spike.
  const PATIENCE: Duration = Duration::from_secs(40);

  /// How long each probe waits for run events before it reports "nothing
  /// arrived". Well past the engine's own bookkeeping.
  const EVENT_WAIT: Duration = Duration::from_secs(25);

  /// A raw, authenticated channel to the engine — what every probe that has to
  /// go around the SDK uses.
  async fn channel(engine: &harness::Engine) -> Channel {
      Channel::from_shared(format!("http://{}", engine.grpc_host_port()))
          .expect("a valid endpoint")
          .connect()
          .await
          .expect("the engine accepts a connection")
  }

  fn authed<T>(message: T, client: &Client) -> Request<T> {
      let mut request = Request::new(message);
      request.metadata_mut().insert(
          "authorization",
          format!("Bearer {}", client.config().token())
              .parse()
              .expect("a valid header"),
      );
      request
  }

  /// Cancels `ids` over the raw `v1.AdminService/CancelTasks` and reports what
  /// came back, as a line for the findings table.
  async fn cancel(engine: &harness::Engine, client: &Client, ids: &[&str]) -> String {
      let mut admin = AdminServiceClient::new(channel(engine).await);
      let request = CancelTasksRequest {
          external_ids: ids.iter().map(|id| (*id).to_string()).collect(),
          filter: None,
      };
      match admin.cancel_tasks(authed(request, client)).await {
          Ok(response) => format!("OK cancelled_tasks={:?}", response.into_inner().cancelled_tasks),
          Err(status) => format!("ERR {:?}: {}", status.code(), status.message()),
      }
  }

  /// Cancels by filter and reports what came back.
  async fn cancel_matching(
      engine: &harness::Engine,
      client: &Client,
      filter: TasksFilter,
  ) -> String {
      let mut admin = AdminServiceClient::new(channel(engine).await);
      let request = CancelTasksRequest {
          external_ids: Vec::new(),
          filter: Some(filter),
      };
      match admin.cancel_tasks(authed(request, client)).await {
          Ok(response) => format!("OK cancelled_tasks={:?}", response.into_inner().cancelled_tasks),
          Err(status) => format!("ERR {:?}: {}", status.code(), status.message()),
      }
  }

  /// Every `WorkflowRunEvent` the engine sends for `run_id` within `wait`,
  /// printed verbatim. This is the only way to see what a cancelled run looks
  /// like on the wire: the SDK's own waiter maps it to an error and throws the
  /// shape away.
  ///
  /// The request stream stays open (one id, then pending) because closing it
  /// is what tells the engine the subscription is over.
  async fn run_events(
      engine: &harness::Engine,
      client: &Client,
      label: &str,
      run_id: &str,
      wait: Duration,
  ) -> Vec<WorkflowRunEvent> {
      let mut dispatcher = DispatcherClient::new(channel(engine).await);
      let (requests, received) = mpsc::channel(4);
      requests
          .send(SubscribeToWorkflowRunsRequest {
              workflow_run_id: run_id.to_string(),
          })
          .await
          .expect("the request channel takes the id");
      let mut stream = match dispatcher
          .subscribe_to_workflow_runs(authed(ReceiverStream::new(received), client))
          .await
      {
          Ok(response) => response.into_inner(),
          Err(status) => {
              println!("[{label}] subscribe failed: {status:?}");
              return Vec::new();
          }
      };

      let deadline = Instant::now() + wait;
      let mut events = Vec::new();
      loop {
          let left = deadline.saturating_duration_since(Instant::now());
          if left.is_zero() {
              break;
          }
          match tokio::time::timeout(left, stream.next()).await {
              Ok(Some(Ok(event))) => {
                  println!("[{label}] EVENT {event:?}");
                  events.push(event);
              }
              Ok(Some(Err(status))) => {
                  println!("[{label}] STREAM ERROR {status:?}");
                  break;
              }
              Ok(None) => {
                  println!("[{label}] stream ended");
                  break;
              }
              Err(_) => {
                  println!("[{label}] no event within {wait:?} ({} so far)", events.len());
                  break;
              }
          }
      }
      // Half-closing tells the engine we are done.
      drop(requests);
      events
  }

  /// One line per result in every event, so the findings table can be filled
  /// without re-reading the raw `Debug` dump.
  fn summarise(label: &str, events: &[WorkflowRunEvent]) {
      if events.is_empty() {
          println!("[{label}] SUMMARY no events");
          return;
      }
      for event in events {
          for result in &event.results {
              println!(
                  "[{label}] SUMMARY task={:?} error={:?} output={:?}",
                  result.task_name, result.error, result.output,
              );
          }
      }
  }
  ```

- [ ] **Probe A: 명시적 취소 — 무엇의 id로 취소되고, 스트림에는 무엇이 오는가.** 같은 파일에 덧붙인다. 작업 둘짜리 워크플로여야 한다(단일 작업 실행에서는 작업 실행 id와 워크플로 실행 id가 같아 구분이 안 된다 — `scheduling.rs:41-44`):
  ```rust
  /// Probe A: `CancelTasks` on a run whose second task is RUNNING — once by
  /// the **workflow run** id and once by the **task run** id, each on its own
  /// run so neither can be blamed on the other.
  ///
  /// Reports, per id kind: the response's `cancelled_tasks`, whether the
  /// handler's `Context::cancelled()` fired, whether the engine sent a
  /// `WorkflowRunEvent` afterwards (and its verbatim results), and what the
  /// SDK's own `result()` returned.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn spike_explicit_cancel() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-p4-cancel");
      let client = engine.client(&namespace);

      let (started, mut starts) = mpsc::unbounded_channel::<String>();
      let (observed, mut observations) = mpsc::unbounded_channel::<String>();
      let lead = TaskBuilder::<Job, Done>::new("lead")
          .handler(|_ctx, _input: Job| async { Ok(Done { ok: true }) });
      let hold = TaskBuilder::<Job, Done>::new("hold")
          .execution_timeout(Duration::from_secs(120))
          .handler(move |ctx: Context, _input: Job| {
              let started = started.clone();
              let observed = observed.clone();
              async move {
                  let _ = started.send(ctx.task_run_id().to_string());
                  tokio::select! {
                      () = ctx.cancelled() => {
                          let _ = observed.send(ctx.task_run_id().to_string());
                          Err(TaskError::non_retryable("asked to stop"))
                      }
                      () = tokio::time::sleep(PATIENCE) => Ok(Done { ok: false }),
                  }
              }
          })
          .parent(&lead);
      let workflow = Workflow::new("cancellable").task(&lead).task(&hold);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      for kind in ["workflow-run-id", "task-run-id"] {
          let handle = harness::within(
              "triggering",
              workflow.run_no_wait(&client, &Job { key: kind.to_string() }, RunOpts::default()),
          )
          .await
          .expect("the trigger succeeds");
          let run_id = handle.id().to_string();
          let task_run_id = harness::within_for(
              "the waiting handler starting",
              Duration::from_secs(60),
              starts.recv(),
          )
          .await
          .expect("the handler reports");
          println!("[{kind}] run_id={run_id} task_run_id={task_run_id} same={}", run_id == task_run_id);

          let target = if kind == "workflow-run-id" { &run_id } else { &task_run_id };
          println!("[{kind}] CancelTasks → {}", cancel(engine, &client, &[target]).await);

          // The handler's own view, with a bound: "nothing happened" is a real
          // answer here, so the wait must end.
          let signalled = tokio::time::timeout(Duration::from_secs(20), observations.recv()).await;
          println!("[{kind}] ctx.cancelled() fired: {signalled:?}");

          let events = run_events(engine, &client, kind, &run_id, EVENT_WAIT).await;
          summarise(kind, &events);

          // What the SDK does with it today.
          let waited = tokio::time::timeout(Duration::from_secs(5), handle.result()).await;
          match waited {
              Ok(Ok(result)) => println!("[{kind}] result() = Ok({result:?})"),
              Ok(Err(error)) => println!("[{kind}] result() = Err({error:?})"),
              Err(_) => println!("[{kind}] result() did not answer within 5s"),
          }
      }

      // A queued task: cancel the run before any worker can take the second
      // task, by cancelling the whole run id right after the trigger.
      let queued = harness::within(
          "triggering the run to cancel while queued",
          workflow.run_no_wait(&client, &Job { key: "queued".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      println!("[queued] CancelTasks → {}", cancel(engine, &client, &[queued.id()]).await);
      let events = run_events(engine, &client, "queued", queued.id(), EVENT_WAIT).await;
      summarise("queued", &events);
      // Drain whatever the queued run's handlers reported, so the next probe
      // starts with an empty channel.
      while starts.try_recv().is_ok() {}

      running.stop().await;
  }
  ```

- [ ] 돌린다(먼저 v0.107.0, 출력을 전부 남긴다):
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_explicit_cancel --test-threads=1 --nocapture 2>&1 | tee /tmp/p4-probe-a-107.log | tail -40
  ```
  표의 Probe A 칸을 채운다. **`cancelled_tasks`가 비어 있는지 아닌지, `ctx.cancelled()`가 발동했는지, 이벤트가 왔는지**가 세 가지 핵심이다.

- [ ] **Probe B: 다른 두 취소 원천의 모양.** 동시성 취소(`Concurrency` 명시 전략 없음 → 취소)와 `cancel_if`(**이미 RUNNING인 작업에** 이벤트를 던진다 — carryover `:13`의 미실측 항목):
  ```rust
  /// Probe B: do a concurrency-cancelled run and a `cancel_if` run look the
  /// same on the result stream as an explicit cancel — and does a `cancel_if`
  /// condition interrupt a handler that is **already running**?
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn spike_other_cancel_sources() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-p4-sources");
      let client = engine.client(&namespace);

      let (started, mut starts) = mpsc::unbounded_channel::<String>();
      let (observed, mut observations) = mpsc::unbounded_channel::<String>();

      // (1) Concurrency with no explicit strategy: the second run of the same
      // key is cancelled rather than queued (observed in P1).
      let crowded = {
          let started = started.clone();
          let observed = observed.clone();
          TaskBuilder::<Job, Done>::new("crowded")
              .concurrency(Concurrency::expr("input.key").max_runs(1))
              .execution_timeout(Duration::from_secs(120))
              .handler(move |ctx: Context, input: Job| {
                  let started = started.clone();
                  let observed = observed.clone();
                  async move {
                      let _ = started.send(format!("crowded:{}", input.key));
                      tokio::select! {
                          () = ctx.cancelled() => {
                              let _ = observed.send(format!("crowded:{}", input.key));
                              Err(TaskError::non_retryable("asked to stop"))
                          }
                          () = tokio::time::sleep(Duration::from_secs(20)) => Ok(Done { ok: true }),
                      }
                  }
              })
      };

      // (2) `cancel_if` on an event, behind a sleep gate so the task is
      // *running* when the event is pushed. P2's rule: a sleep/event
      // `cancel_if` needs a sleep or event `wait_for`.
      let interruptible = {
          let started = started.clone();
          let observed = observed.clone();
          TaskBuilder::<Job, Done>::new("interruptible")
              .wait_for(Condition::sleep(Duration::from_secs(5)))
              .cancel_if(Condition::on_event("spike-stop"))
              .execution_timeout(Duration::from_secs(120))
              .handler(move |ctx: Context, _input: Job| {
                  let started = started.clone();
                  let observed = observed.clone();
                  async move {
                      let _ = started.send("interruptible".to_string());
                      tokio::select! {
                          () = ctx.cancelled() => {
                              let _ = observed.send("interruptible".to_string());
                              Err(TaskError::non_retryable("asked to stop"))
                          }
                          () = tokio::time::sleep(PATIENCE) => Ok(Done { ok: false }),
                      }
                  }
              })
      };

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&crowded)
              .register(&interruptible)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // (1) Two runs of the same key; the second should be cancelled.
      let first = harness::within(
          "triggering the first crowded run",
          crowded.run_no_wait(&client, &Job { key: "same".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      harness::within_for("the first crowded run starting", Duration::from_secs(60), starts.recv())
          .await
          .expect("the handler reports");
      let second = harness::within(
          "triggering the second crowded run",
          crowded.run_no_wait(&client, &Job { key: "same".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      println!("[concurrency] first={} second={}", first.id(), second.id());
      let events = run_events(engine, &client, "concurrency-loser", second.id(), EVENT_WAIT).await;
      summarise("concurrency-loser", &events);
      match tokio::time::timeout(Duration::from_secs(5), second.result()).await {
          Ok(result) => println!("[concurrency] loser result() = {result:?}"),
          Err(_) => println!("[concurrency] loser result() did not answer within 5s"),
      }
      // The winner is the control: it must still finish.
      match tokio::time::timeout(Duration::from_secs(60), first.result()).await {
          Ok(result) => println!("[concurrency] winner result() = {result:?}"),
          Err(_) => println!("[concurrency] winner result() did not answer within 60s"),
      }

      // (2) `cancel_if` on a task that is already running.
      let interrupted = harness::within(
          "triggering the interruptible run",
          interruptible.run_no_wait(&client, &Job { key: "x".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      harness::within_for(
          "the interruptible handler starting",
          Duration::from_secs(60),
          starts.recv(),
      )
      .await
      .expect("the handler reports it started");
      // It is running now: the event arrives mid-flight, which is exactly what
      // carryover `:13` left unmeasured.
      harness::within(
          "pushing the stop event",
          client
              .events()
              .push("spike-stop", &serde_json::json!({}), PushOpts::default()),
      )
      .await
      .expect("the event is pushed");
      let signalled = tokio::time::timeout(Duration::from_secs(20), observations.recv()).await;
      println!("[cancel_if-running] ctx.cancelled() fired: {signalled:?}");
      let events = run_events(engine, &client, "cancel_if-running", interrupted.id(), EVENT_WAIT).await;
      summarise("cancel_if-running", &events);
      match tokio::time::timeout(Duration::from_secs(5), interrupted.result()).await {
          Ok(result) => println!("[cancel_if-running] result() = {result:?}"),
          Err(_) => println!("[cancel_if-running] result() did not answer within 5s"),
      }

      running.stop().await;
  }
  ```

- [ ] 돌린다:
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_other_cancel_sources --test-threads=1 --nocapture 2>&1 | tee /tmp/p4-probe-b-107.log | tail -40
  ```

- [ ] **Probe C·D·E·F: 재실행·조회·필터·빈 요청.** 한 테스트에 모은다(같은 워커 하나로 끝난다):
  ```rust
  /// Probe C: `ReplayTasks` on a failed run — same run id or a new one, and
  /// does the replayed attempt actually run?
  /// Probe D: `GetRunDetails` — present on v0.80.0? what the response holds
  /// for a finished two-task run, and **what the `task_runs` map is keyed by**.
  /// Probe E: `TasksFilter` — is `since = UNIX_EPOCH` accepted, do the status
  /// strings match, and which `additional_metadata` encoding matches.
  /// Probe F: an empty `external_ids` with no filter — cancel-everything, or
  /// nothing?
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn spike_replay_details_and_filters() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-p4-admin");
      let client = engine.client(&namespace);
      let mut admin = AdminServiceClient::new(channel(engine).await);

      // A task that fails the first time and succeeds afterwards, so a replay
      // has something to prove. The switch is a file-free, process-local
      // counter: the run id is not stable across a replay (that is what we are
      // measuring), so the handler cannot key on it.
      let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
      let flaky = {
          let attempts = std::sync::Arc::clone(&attempts);
          TaskBuilder::<Job, Done>::new("flaky").handler(move |_ctx, _input: Job| {
              let attempts = std::sync::Arc::clone(&attempts);
              async move {
                  let n = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                  println!("[replay] flaky attempt {n}");
                  if n == 0 {
                      Err(TaskError::non_retryable("first attempt always fails"))
                  } else {
                      Ok(Done { ok: true })
                  }
              }
          })
      };
      let lead = TaskBuilder::<Job, Done>::new("lead")
          .handler(|_ctx, _input: Job| async { Ok(Done { ok: true }) });
      let tail = TaskBuilder::<Job, Done>::new("tail")
          .handler(|_ctx, _input: Job| async { Ok(Done { ok: true }) })
          .parent(&lead);
      let two = Workflow::new("two-tasks").task(&lead).task(&tail);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&flaky)
              .register(&two)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // ---- Probe C: replay ----
      let failing = harness::within(
          "triggering the flaky run",
          flaky.run_no_wait(&client, &Job { key: "replay".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      match tokio::time::timeout(Duration::from_secs(60), failing.result()).await {
          Ok(result) => println!("[replay] first result() = {result:?}"),
          Err(_) => println!("[replay] first result() did not answer within 60s"),
      }
      let replay = ReplayTasksRequest {
          external_ids: vec![failing.id().to_string()],
          filter: None,
      };
      match admin.replay_tasks(authed(replay, &client)).await {
          Ok(response) => {
              let replayed = response.into_inner().replayed_tasks;
              println!("[replay] ReplayTasks OK replayed_tasks={replayed:?}");
              println!("[replay] same id as the original: {}", replayed.first().map(String::as_str) == Some(failing.id()));
          }
          Err(status) => println!("[replay] ReplayTasks ERR {:?}: {}", status.code(), status.message()),
      }
      // Does the replayed attempt run, and can the original handle see it?
      let events = run_events(engine, &client, "replay", failing.id(), EVENT_WAIT).await;
      summarise("replay", &events);
      println!("[replay] handler attempts so far: {}", attempts.load(std::sync::atomic::Ordering::SeqCst));

      // ---- Probe D: details ----
      let finished = harness::within(
          "triggering the two-task run",
          two.run_no_wait(&client, &Job { key: "details".to_string() }, RunOpts::default().metadata("spike", "details")),
      )
      .await
      .expect("the trigger succeeds");
      match tokio::time::timeout(Duration::from_secs(60), finished.result()).await {
          Ok(result) => println!("[details] result() = {result:?}"),
          Err(_) => println!("[details] result() did not answer within 60s"),
      }
      let request = GetRunDetailsRequest {
          external_id: finished.id().to_string(),
      };
      match admin.get_run_details(authed(request, &client)).await {
          Ok(response) => {
              let details = response.into_inner();
              println!("[details] RAW {details:?}");
              println!(
                  "[details] status={} done={} is_evicted={} input={:?} metadata={:?}",
                  details.status,
                  details.done,
                  details.is_evicted,
                  String::from_utf8_lossy(&details.input),
                  String::from_utf8_lossy(&details.additional_metadata),
              );
              for (key, task) in &details.task_runs {
                  println!(
                      "[details] key={key:?} readable_id={:?} external_id={:?} status={} error={:?} output={:?} is_evicted={} KEY_IS_READABLE_ID={}",
                      task.readable_id,
                      task.external_id,
                      task.status,
                      task.error,
                      task.output.as_deref().map(String::from_utf8_lossy),
                      task.is_evicted,
                      *key == task.readable_id,
                  );
              }
          }
          Err(status) => println!(
              "[details] GetRunDetails ERR {:?}: {}",
              status.code(),
              status.message()
          ),
      }

      // ---- Probe E: filters ----
      // Two long runs: one tagged with metadata, one not (the control). Only
      // the tagged one may be cancelled by a metadata filter.
      let tagged = harness::within(
          "triggering the tagged run",
          flaky.run_no_wait(
              &client,
              &Job { key: "tagged".to_string() },
              RunOpts::default().metadata("spike", namespace.clone()),
          ),
      )
      .await
      .expect("the trigger succeeds");
      let untagged = harness::within(
          "triggering the untagged control",
          flaky.run_no_wait(&client, &Job { key: "untagged".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      println!("[filter] tagged={} untagged={}", tagged.id(), untagged.id());

      let epoch = Timestamp { seconds: 0, nanos: 0 };
      let base = || TasksFilter {
          statuses: Vec::new(),
          since: Some(epoch),
          until: None,
          workflow_ids: Vec::new(),
          additional_metadata: Vec::new(),
      };
      println!("[filter] since=UNIX_EPOCH, nothing else → {}", cancel_matching(engine, &client, base()).await);
      println!(
          "[filter] since unset → {}",
          cancel_matching(
              engine,
              &client,
              TasksFilter { since: None, ..base() },
          )
          .await
      );
      for status in ["RUNNING", "QUEUED", "running"] {
          println!(
              "[filter] statuses=[{status}] → {}",
              cancel_matching(
                  engine,
                  &client,
                  TasksFilter { statuses: vec![status.to_string()], ..base() },
              )
              .await
          );
      }
      for encoding in [
          format!("spike:{namespace}"),
          format!("{{\"spike\":\"{namespace}\"}}"),
          format!("spike={namespace}"),
      ] {
          println!(
              "[filter] additional_metadata=[{encoding:?}] → {}",
              cancel_matching(
                  engine,
                  &client,
                  TasksFilter { additional_metadata: vec![encoding.clone()], ..base() },
              )
              .await
          );
      }

      // ---- Probe F: an empty request ----
      println!("[empty] no ids, no filter → {}", cancel(engine, &client, &[]).await);

      running.stop().await;
  }
  ```

- [ ] 돌린다:
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_replay_details_and_filters --test-threads=1 --nocapture 2>&1 | tee /tmp/p4-probe-cdef-107.log | tail -60
  ```
  `[filter]` 줄들을 읽을 때 **응답의 `cancelled_tasks`에 `tagged` id가 있고 `untagged` id가 없어야** 그 인코딩이 맞은 것이다. 둘 다 있으면 필터가 무시된 것이고(= 전부 취소), 둘 다 없으면 아무것도 맞지 않은 것이다. **세 인코딩을 각자 따로 돌리는 순서 효과**에 주의한다: 앞의 호출이 이미 취소했다면 뒤의 호출은 취소할 것이 없다 → 로그의 순서대로 해석하고, 애매하면 새 네임스페이스로 한 인코딩씩 다시 돌린다.

- [ ] **Probe G: 실효 기본 실행 제한 시간(70초·5분).** 별도 테스트 둘로 나눈다 — **반드시 백그라운드로 돌린다**:
  ```rust
  /// Probe G: how long may a task without `execution_timeout` run? Carried
  /// over from H8, which only established that such a task *is* accepted.
  ///
  /// Two runs, 70 s and 5 min, each reporting every 10 s, so the log says when
  /// the engine (if it does) cut it off. `ctx.cancelled()` is watched as well:
  /// a timeout arrives at the worker as a cancellation.
  async fn default_timeout_probe(label: &str, sleep_for: Duration) {
      let engine = harness::engine().await;
      let namespace = harness::namespace(&format!("spike-p4-timeout-{label}"));
      let client = engine.client(&namespace);

      let (ticked, mut ticks) = mpsc::unbounded_channel::<String>();
      // No `.execution_timeout(..)`: `CreateTaskOpts.timeout` goes out empty,
      // which is the whole point of the measurement.
      let slow = TaskBuilder::<Job, Done>::new("slow").handler(move |ctx: Context, _input: Job| {
          let ticked = ticked.clone();
          async move {
              let started = Instant::now();
              loop {
                  tokio::select! {
                      () = ctx.cancelled() => {
                          let _ = ticked.send(format!("cancelled after {:?}", started.elapsed()));
                          return Err(TaskError::non_retryable("cancelled"));
                      }
                      () = tokio::time::sleep(Duration::from_secs(10)) => {
                          let _ = ticked.send(format!("still running after {:?}", started.elapsed()));
                          if started.elapsed() >= sleep_for {
                              return Ok(Done { ok: true });
                          }
                      }
                  }
              }
          }
      });

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .register(&slow)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let triggered = Instant::now();
      let handle = harness::within(
          "triggering the slow run",
          slow.run_no_wait(&client, &Job { key: label.to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      println!("[{label}] run_id={}", handle.id());

      // Watch until the handler stops talking, with room to spare.
      let limit = sleep_for + Duration::from_secs(120);
      let deadline = Instant::now() + limit;
      loop {
          let left = deadline.saturating_duration_since(Instant::now());
          if left.is_zero() {
              println!("[{label}] gave up watching after {limit:?}");
              break;
          }
          match tokio::time::timeout(left, ticks.recv()).await {
              Ok(Some(line)) => {
                  println!("[{label}] {line} (since trigger: {:?})", triggered.elapsed());
                  if line.starts_with("cancelled") {
                      break;
                  }
              }
              Ok(None) | Err(_) => break,
          }
      }
      match tokio::time::timeout(Duration::from_secs(30), handle.result()).await {
          Ok(result) => println!("[{label}] result() = {result:?}"),
          Err(_) => println!("[{label}] result() did not answer within 30s"),
      }
      running.stop().await;
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[ignore = "needs Docker"]
  async fn spike_p4_default_timeout_70s() {
      default_timeout_probe("70s", Duration::from_secs(70)).await;
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[ignore = "needs Docker"]
  async fn spike_p4_default_timeout_5m() {
      default_timeout_probe("5m", Duration::from_secs(5 * 60)).await;
  }
  ```

- [ ] 백그라운드로 돌리고 **주기적으로 로그만 본다**(전경에서 기다리면 WATCHDOG에 걸린다):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p4_default_timeout --test-threads=1 --nocapture > /tmp/p4-timeout-107.log 2>&1' &
  ```
  그다음 몇 분마다 `tail -20 /tmp/p4-timeout-107.log`. `70s` 실행이 끝나면 그 결과를 표에 먼저 적고(중간 보고), `5m`을 기다린다. **`cancelled after ~60s`가 나오면 엔진 기본값이 60초**라는 뜻이고, `still running after 300s` + `result() = Ok(..)`라면 **기본 제한이 없다**는 뜻이다.

- [ ] **Probe H: `release_slot` 재확인(v0.107.0).** 새 코드가 필요 없다 — 기존 테스트를 v0.107.0에서 돌려 관찰이 그대로인지 본다:
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored lifecycle::release_slot --test-threads=1 --nocapture 2>&1 | tail -20
  ```
  통과하면 carryover `:7`의 관찰이 v0.107.0에서도 유효하다(결론 (i)에 적는다). **실패하면** 엔진 동작이 바뀐 것이므로 실패 출력을 그대로 표에 적고, Task 8이 테스트와 rustdoc을 새 관찰대로 고친다.

- [ ] **v0.80.0에서 Probe A–F를 전부 다시 돌린다.** 순서는 같다. 각 명령의 `HATCHET_LITE_VERSION`만 바꾸고 로그 이름을 `-80`으로 한다:
  ```sh
  HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_explicit_cancel --test-threads=1 --nocapture 2>&1 | tee /tmp/p4-probe-a-80.log | tail -40
  HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_other_cancel_sources --test-threads=1 --nocapture 2>&1 | tee /tmp/p4-probe-b-80.log | tail -40
  HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_replay_details_and_filters --test-threads=1 --nocapture 2>&1 | tee /tmp/p4-probe-cdef-80.log | tail -60
  ```
  v0.80.0은 첫 작업 배정이 십수 초 걸릴 수 있다(P1–P3 관찰) — `within_for`의 60초 창이 그것을 감싼다. Probe G는 v0.80.0에서도 백그라운드로 한 번 돌린다(기본 제한 시간이 버전마다 다를 수 있다).

- [ ] **표를 채우고 결론 (a)–(j)를 쓴다.** 돌리지 못한 칸은 `미실측`. **수용과 동작을 한 줄에 섞지 않는다.**

- [ ] 스파이크를 지운다:
  ```sh
  rm crates/hatchet-integration-tests/tests/engine/spike_p4.rs
  ```
  그리고 `tests/engine.rs`의 `spike_p4` 선언 두 줄을 되돌린다. 확인:
  ```sh
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  git status --short
  ```

- [ ] `git add -A`

---

## Task 0 스파이크 결과

> **채우는 규칙:** 관찰만 적는다. 돌리지 못한 칸은 `미실측`. 응답(`OK`/`ERR`)과 **실제로 무슨 일이 일어났는지**(핸들러가 취소를 봤는가, 이벤트가 왔는가)를 절대 한 줄에 섞지 않는다. 결론 (a)–(j)는 뒤 태스크가 근거로 삼으므로 **관찰에서 곧바로 따라 나오는 것만** 적는다.

실행: `HATCHET_LITE_VERSION=<v> cargo test -p hatchet-integration-tests --locked -- --ignored <probe> --test-threads=1 --nocapture`.
스파이크 파일(`tests/engine/spike_p4.rs`)은 이 절을 채운 뒤 삭제했다. 계획서의 프로브 A–H에 더해, 놀란 관찰을 가른 프로브 셋을 더 돌렸다: **A2**(조건 대기 중인 작업을 취소할 수 있는가), **B2**(`cancel_if`가 실행 중 핸들러를 중단시키는가 — 유일하게 선언 가능한 모양으로), **E2**(필터 인코딩을 실행 id와 엔진 자신의 상태에 짝지어).

### Probe A — 명시적 `CancelTasks`

작업 둘짜리 워크플로(`lead` → `hold`), `hold`가 RUNNING인 동안 취소.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 워크플로 실행 id로 취소: 응답 `cancelled_tasks` | `OK ["d627fab0-385f-4eb4-98f9-59a783bc8631"]` (= 보낸 워크플로 실행 id를 그대로 echo) | `OK ["9bcc8180-4b53-4703-8672-bf8696586a07"]` (같음) |
| 워크플로 실행 id로 취소: `ctx.cancelled()` 발동 | **발동함** — `Ok(Some("899cc682-690d-4327-ab81-3fbf7f0c40bc"))`(= `hold`의 작업 실행 id) | **발동함** — `Ok(Some("7d4818b7-6bac-42c3-81a4-36273b739516"))` |
| 워크플로 실행 id로 취소: `WorkflowRunEvent`가 왔는가 / results 원문 | **왔다**(`event_type: Finished`, 25초 안에 하나). results 셋: `task_name: "lead", error: None, output: Some("{\"ok\":true}")` / `task_name: "lead", error: Some(""), output: None` / `task_name: "hold", error: Some(""), output: None` — **이미 성공한 `lead`에 `error: Some("")`인 줄이 하나 더 붙는다** | 같음(줄 셋, `lead` 중복 포함) |
| 워크플로 실행 id로 취소: `handle.result()` | `Err(RunFailed { run_id: "d627fab0-…", errors: [TaskFailure { task_name: "lead", message: "" }, TaskFailure { task_name: "hold", message: "" }] })` | `Err(RunFailed { run_id: "9bcc8180-…", errors: [TaskFailure { task_name: "lead", message: "" }, TaskFailure { task_name: "hold", message: "" }] })` |
| 작업 실행 id로 취소: 응답 `cancelled_tasks` | `OK ["5768d795-57b6-4fe1-ba72-ebcab752c3fa"]` (보낸 id echo) | `OK ["218fd4f5-d56c-469b-bc8f-d3d07a386cb3"]` |
| 작업 실행 id로 취소: `ctx.cancelled()` 발동 | **발동함** — `Ok(Some("5768d795-…"))` | **발동함** — `Ok(Some("218fd4f5-…"))` |
| 작업 실행 id로 취소: `WorkflowRunEvent`가 왔는가 / results 원문 | **왔다**(`Finished`). results 둘: `"lead", error: None, output: Some("{\"ok\":true}")` / `"hold", error: Some(""), output: None` — **`lead` 중복이 없다** | 같음(줄 둘) |
| 작업 실행 id로 취소: `handle.result()` | `Err(RunFailed { run_id: "2ef4c23a-…", errors: [TaskFailure { task_name: "hold", message: "" }] })` | `Err(RunFailed { run_id: "bbb169de-…", errors: [TaskFailure { task_name: "hold", message: "" }] })` |
| QUEUED 작업(트리거 직후 취소): 응답·이벤트·결과 | 응답 `OK ["e0034881-…"]`. **그런데 실행이 멈추지 않았다**: 취소 뒤에 `hold`가 새로 시작해(`a handler started anyway: Ok(Some("c7dd20d6-…"))`) 40초를 끝까지 돌았다 — 이벤트의 results 셋은 `"lead" error: None output: Some("{\"ok\":true}")` / `"lead" error: Some("") output: None` / **`"hold" error: None output: Some("{\"ok\":false}")`**. `result()` = `Err(RunFailed { errors: [TaskFailure { task_name: "lead", message: "" }] })` | 응답 `OK ["bf8d9687-…"]`, 역시 `a handler started anyway: Ok(Some("40c46c76-…"))`. 프로브가 포기할 때까지 실행이 진행 중이어서 `subscribe never answered within 20s`, `result() did not answer within 5s` |
| 단일 작업 실행에서 두 id가 같은가(대조 확인) | 작업 둘짜리에서는 **다르다**(`same=false`, 두 실행 모두). 단일 작업 워크플로(Probe A2)에서는 같다 — `RunHandle::id()`가 곧 작업 실행 id다 | 같음(`same=false`) |

### Probe A2 — 조건을 기다리는 작업을 취소하면 (보조 프로브)

단일 작업 + `wait_for(Condition::sleep(20s))`, 게이트 5초째에 실행 id로 취소. 취소하지 않는 같은 모양의 실행이 대조군.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 응답 `cancelled_tasks` | `OK ["dfd27935-4851-4a4d-acc6-a62264738756"]` | 미실측 |
| 취소된 쪽 핸들러가 시작했는가 | `false` | 미실측 |
| **대조군** 핸들러가 시작했는가 | **`false`** — 150초 창에서도 시작하지 않았다 ⇒ **대조군이 없으므로 판정 불가** | 미실측 |
| 두 실행의 `result()` | 둘 다 시간 안에 답하지 않았다(취소된 쪽 5초, 대조군 30초) | 미실측 |
| 곁가지 관찰 | **`wait_for(Condition::sleep(..))`를 단독 작업(`Task::run_no_wait`)에 걸면 150초 안에 풀리지 않았다.** `conditions.rs`는 항상 작업 여럿짜리 `Workflow` 안의 작업에만 게이트를 건다 | 미실측 |

### Probe A3 — 끝난 실행·없는 id에 `CancelTasks` (보조 프로브, v0.107.0)

| 관찰 | 결과 |
|---|---|
| 이미 취소된 실행에 다시 | `OK cancelled_tasks=["dfd27935-…"]` |
| 이미 끝난 실행에 | `OK cancelled_tasks=["dbdf3990-…"]` |
| **존재하지 않는 uuid에** | **`OK cancelled_tasks=["00000000-0000-0000-0000-000000000000"]`** — 아무것도 가리키지 않는 id도 "취소됐다"고 돌아온다 |
| uuid가 아닌 문자열에 | `ERR InvalidArgument: invalid external id` |
| 공백뿐인 id에 | `ERR InvalidArgument: invalid external id` (Probe F에서) |

⇒ **`cancelled_tasks`는 효과의 보고가 아니라 요청 id의 echo다.** 형식이 틀린 id만 거부된다.

### Probe B — 동시성 취소와 `cancel_if`

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 동시성에서 **취소되는 쪽이 누구인가** | **이미 돌고 있던 첫 실행**(`first=85746767-…`)이 취소되고 **나중에 온 실행이 통과한다**(`second`의 `result() = Ok(Done { ok: true })`) — 계획 지시서의 "두 번째가 취소된다"는 반대다 | 같음(`first=ee349dc3-…`가 취소, `second=9964f238-…`가 `Ok(Done { ok: true })`) |
| 취소된 실행: results 원문(`error`/`output`) | `result()`에서 본 모양이 `TaskFailure { task_name: "crowded", message: "" }` ⇒ 와이어는 `error: Some("")`. 새로 연 구독은 헤더를 못 받았다(`subscribe never answered within 20s`) | 같음 |
| 취소된 실행: `result()` | `Err(RunFailed { run_id: "85746767-…", errors: [TaskFailure { task_name: "crowded", message: "" }] })` | `Err(RunFailed { run_id: "ee349dc3-…", errors: [TaskFailure { task_name: "crowded", message: "" }] })` |
| 통과한 쪽(대조군)이 끝났는가 | 끝났다 — `Ok(Done { ok: true })` | 끝났다 — `Ok(Done { ok: true })` |
| `cancel_if`가 **실행 중** 발동 | Probe B의 원래 모양(단독 작업 + 5초 sleep 게이트)은 핸들러가 150초 안에 시작하지 않아 판정 불가 → **Probe B2**로 다시 측정 | 같은 이유로 판정 불가 → Probe B2 |
| 세 취소 원천의 모양이 같은가 | **같다** — 명시적 취소·동시성 취소 모두 `error: Some("")` + `output: None`. `cancel_if`는 실행 중 핸들러를 취소하지 않으므로(B2) 이 모양을 만들지 않는다 | 같다 |

### Probe B2 — `cancel_if`가 실행 중 핸들러를 중단시키는가 (carryover `:13`)

먼저 **선언 가능한 모양이 하나뿐**이라는 것이 드러났다. `cancel_if(on_event)`만 있고 sleep/event `wait_for`가 없는 작업은 **SDK 자신의 검증**이 막는다:

```
the worker registers: InvalidDeclaration("task `plain` in workflow `cancelif-plain`:
the `cancel_if` condition `spike-stop-…` waits on a sleep or an event, but the task
has no `wait_for` that does; the engine only weighs such a condition while the task
waits to be queued, so the task would never start — add a `wait_for` on a sleep or
an event (parents, and a `wait_for` made only of parent conditions, do not count; a
`skip_if` or `cancel_if` on a parent condition needs no pairing at all)")
```

그래서 합법적인 모양으로 측정했다: 작업 둘짜리 워크플로의 자식(`lead` → `gated`), 자식에 `cancel_if(on_event)` + `wait_for(Condition::sleep(6s))`. 자식이 "시작했다"고 보고한 **뒤에** 이벤트를 던졌다.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 자식이 시작했는가 | 시작했다(`the child that started: gated`) | 시작했다(`the child that started: gated`) |
| 이벤트를 던진 뒤 `ctx.cancelled()` | **발동하지 않았다** — `Err(Elapsed(()))` (30초 창) | **발동하지 않았다** — `Err(Elapsed(()))` (30초 창) |
| results 원문 | `"lead" error: None output: Some("{\"ok\":true}")` / `"gated" error: None output: Some("{\"ok\":false}")` — `{"ok":false}`는 핸들러가 40초를 **끝까지 잔** 분기다 | `"lead" error: None output: Some("{\"ok\":true}")` / `"gated" error: None output: Some("{\"ok\":false}")` — 같음 |
| `result()` | `Ok(WorkflowResult { .. })` — 실행이 정상 성공했다 | `Ok(WorkflowResult { .. })` — 실행이 정상 성공했다 |

⇒ **이미 RUNNING인 핸들러는 `cancel_if` 이벤트로 중단되지 않는다.** 양성 대조군은 여기서 다시 재지 않았다 — 위 검증 메시지가 적은 엔진 규칙("the engine only weighs such a condition while the task waits to be queued")과 P2의 기존 관찰("조건이 발동하면 핸들러는 아예 돌지 않는다")이 그 몫을 한다.

### Probe C — `ReplayTasks`

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 응답 `replayed_tasks` | `OK ["a5e32a28-9200-4a78-810b-71e816349892"]` | `OK ["381c7f92-4b8e-499b-9430-1d2cb5f50cb0"]` |
| 원래 실행 id와 같은가 | **같다**(`same id as the original: true`) | **같다** |
| 재실행이 실제로 돌았는가 | 돌았다 — 핸들러가 `flaky attempt 1`을 찍었고(첫 시도 `attempt 0`은 실패) 누적 시도 횟수가 2 | 돌았다 — `flaky attempt 1`, 누적 2 |
| 원래 핸들에 새 `WorkflowRunEvent`가 왔는가 | **왔다** — 같은 실행 id로 새로 연 구독이 `Finished` + `"flaky", error: None, output: Some("{\"ok\":true}")`를 받았다. 재실행 뒤 `handle.result()` = 미실측(첫 이벤트를 이미 소비) | **왔다**(같은 모양). 재실행 뒤 `result()` = `Ok(Done { ok: true })` |
| 빈 요청(`external_ids=[]`, `filter=None`) | `OK replayed_tasks=[]` | `OK replayed_tasks=[]` |

### Probe D — `GetRunDetails`

작업 둘짜리 완료 실행(`lead` → `tail`), 트리거 시 `RunOpts::metadata("spike", "details")`.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| RPC가 있는가 | **있다** | **있다** — v0.80.0에도 있으므로 버전 게이트가 필요 없다 |
| `status` / `done` / `is_evicted` | `status=2`(`Completed`) / `done=true` / `is_evicted=false` | 같음 |
| `input` 원문(bytes → 문자열) | `"{\"key\": \"details\"}"` | `"{\"key\": \"details\"}"` |
| `additional_metadata` 원문 | `"{\"spike\": \"details\", \"traceparent\": \"00-bc01f79ec0d00c244a6de1c6695f792c-3f95fdff9a0ad7ea-01\"}"` — 사용자 키 옆에 엔진이 넣은 `traceparent`가 함께 온다 | `"{\"spike\": \"details\"}"` — `traceparent`가 **없다** |
| `task_runs`의 **맵 키**가 readable id인가 | **그렇다** — `KEY_IS_READABLE_ID=true` (키가 `"lead"`/`"tail"`, 곧 선언한 작업 이름). proto 주석(external id)이 틀렸고 Go·Python이 맞다 | **그렇다** — `KEY_IS_READABLE_ID=true` |
| `TaskRunDetail.output` 원문·`error`·`status` | `output: Some("{\"ok\":true}")`(bytes), `status=2`, **`error: Some("")` — 성공한 작업에도 빈 문자열이 온다** | 같음(`error: Some("")`, `status=2`) |
| 없는 실행 id | `ERR NotFound: workflow run not found` | `ERR NotFound: workflow run not found` |

### Probe E / E2 — `TasksFilter`

E는 필터 호출만 보고 헷갈렸다(RUNNING이 안 맞고 QUEUED가 맞는 등). **E2**가 같은 질문을 실행 id별로 `GetRunDetails` 상태와 짝지어 다시 쟀다 — 긴 실행 셋(`tag=alpha`, `tag=beta`, 태그 없음), 셋 다 엔진 기준 `status=1`(RUNNING)임을 확인한 뒤 필터를 걸었다.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `since = UNIX_EPOCH`가 받아들여지는가 | 받아들여진다. `since`만 준 필터는 **테넌트의 모든 실행(끝난 것까지)** 을 취소했다 — E에서 6건, E2에서 3건 전부 | 받아들여진다. E에서 **9건** 전부 |
| `since`를 아예 안 보내면 | 받아들여지고 **`since = UNIX_EPOCH`와 결과가 완전히 같다** | 같음 |
| `statuses = ["RUNNING"]`가 맞히는가 | **맞힌다** — 엔진 기준 `status=1`인 실행 둘을 정확히 취소했고(`["ca08edce-…", "80b1c2dd-…"]`) 그 핸들러들만 취소를 봤다(`["cancelled:plain", "cancelled:beta"]`). E에서 빈 결과였던 것은 핸들러는 보고했지만 **엔진 자신의 상태가 아직 따라오지 않았기** 때문이다 | **맞힌다** — `["33ec3804-…", "95df001c-…"]`, 핸들러 `["cancelled:beta", "cancelled:plain"]` |
| `statuses = ["running"]`(소문자) | `ERR Internal: An internal error occurred.` | `ERR Internal: An internal error occurred.` |
| `statuses = ["RUN_STATUS_RUNNING"]` / `["1"]` | 둘 다 `ERR Internal: An internal error occurred.` | 둘 다 `ERR Internal` |
| `statuses = ["QUEUED"]` | 받아들여진다. 큐에 아무것도 없을 때 `OK cancelled_tasks=[]` | 같음 |
| `additional_metadata = ["k:v"]` | **이것이 맞는 인코딩이다** — `["tag:alpha"]` → `OK cancelled_tasks=["cf86d4a7-…"]`이고 **alpha 핸들러만** 취소를 봤다(`["cancelled:alpha"]`) | **같다** — `["tag:alpha"]` → `OK ["e53307b2-…"]`, `["cancelled:alpha"]` |
| `additional_metadata = ["k:\"v\""]` / `["\"k\":\"v\""]` | 둘 다 `OK cancelled_tasks=[]` — **받아들여지지만 아무것도 맞히지 않는다** | 같음 |
| `additional_metadata = ["{\"k\":\"v\"}"]` | `OK cancelled_tasks=[]` — 받아들여지지만 맞히지 않는다 | 같음 |
| `additional_metadata = ["k=v"]` | `ERR InvalidArgument: invalid additional metadata filter: tag=alpha` | `ERR InvalidArgument: invalid additional metadata filter: tag=alpha` |
| 태그 없는 대조군이 살아남았는가 | **살아남았다** — `tag:alpha` 호출 뒤 `plain`과 `beta`는 계속 돌았고, 그 뒤 `statuses=[RUNNING]`이 그 둘을 취소했다(그래서 둘이 여전히 살아 있었음이 증명된다) | 같다 |
| 필터 결과의 최종 확인 | 마지막 catch-all 뒤 셋 모두 `status=4`(CANCELLED) `done=true` | 셋 모두 `status=4` `done=true` |

### Probe F — 빈 요청

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `CancelTasks`: `external_ids = []`, `filter = None` | **`OK cancelled_tasks=[]`** — 조용한 무동작(전부 취소가 아니다) | **`OK cancelled_tasks=[]`** |
| `ReplayTasks`: `external_ids = []`, `filter = None` | `OK replayed_tasks=[]` | `OK replayed_tasks=[]` |
| `external_ids = ["   "]`(공백뿐) | `ERR InvalidArgument: invalid external id` | `ERR InvalidArgument: invalid external id` |

### Probe G — 실효 기본 실행 제한 시간

`execution_timeout` 없는 작업(= `CreateTaskOpts.timeout`을 빈 문자열로 보냄), 10초마다 보고.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 70초 실행: 취소된 시점 / 끝까지 돌았는가 | **끝까지 돌았다** — `still running after 70.012291542s (since trigger: 75.3477845s)`까지 찍고 스스로 반환. `ctx.cancelled()`는 한 번도 발동하지 않았다 | **끝까지 돌았다** — `still running after 70.015582334s (since trigger: 76.184222666s)`까지 찍고 스스로 반환. `ctx.cancelled()`는 한 번도 발동하지 않았다 |
| 70초 실행: `result()` | `Ok(Done { ok: true })` | `Ok(Done { ok: true })` |
| 5분 실행: 취소된 시점 / 끝까지 돌았는가 | **끝까지 돌았다** — `still running after 300.057108584s (since trigger: 302.44927s)`, 취소 없음 | **끝까지 돌았다** — `still running after 300.057803083s (since trigger: 311.2411245s)`, 취소 없음 |
| 5분 실행: `result()` | `Ok(Done { ok: true })` | `Ok(Done { ok: true })` |

⇒ 두 엔진 모두 **5분까지는 기본 제한 시간이 없다**. 그보다 긴 경계는 재지 않았다(미실측).

### Probe H — `release_slot` 재확인 (v0.107.0)

| 관찰 | 결과 |
|---|---|
| `lifecycle::release_slot_is_accepted_but_does_not_free_the_worker` | **통과** — `test result: ok. 1 passed; 0 failed; … finished in 32.57s`. carryover의 관찰(`ReleaseSlot`은 `OK`로 답하지만 릴리스한 실행이 끝날 때까지 그 워커에 다음 실행을 주지 않는다)이 v0.107.0에서도 그대로다 |

### 스파이크에서 발견한 함정 (제품 코드 문제는 아님)

`Dispatcher/SubscribeToWorkflowRuns`를 **새 채널에 새로** 열면, 엔진이 그 실행에 대해 할 말이 없을 때 **응답 헤더를 아예 보내지 않는다** — 첫 판 스파이크가 25초 예산에 168초를 매달려 죽였다. 두 엔진에서 모두 나온다(`subscribe never answered within 20s`). SDK는 무관하다: `RunListener`는 구독 스트림 **하나**를 오래 들고 있고 엔진은 그것에는 곧바로 답한다. 새 통합 테스트가 원시 구독을 열 일이 있으면 시간 제한으로 감쌀 것.

### 결론 (뒤 태스크가 이 줄들을 근거로 삼는다)

- **(a) 취소되는 id의 종류:** **둘 다 된다.** 두 엔진에서 **워크플로 실행 id**로도 **작업 실행 id**로도 취소되고, 어느 쪽이든 RUNNING인 핸들러의 `ctx.cancelled()`가 발동한다. 차이는 범위뿐이다 — 워크플로 실행 id는 그 실행의 **모든** 작업을 취소하고(이미 성공한 작업에도 `error: Some("")` 줄이 하나 더 붙는다), 작업 실행 id는 그 작업만 취소한다. 단, **취소 시점에 아직 만들어지지 않은 작업은 취소되지 않는다**(Probe A의 QUEUED 칸: 취소 뒤에 생긴 `hold`가 끝까지 돌았다).
- **(b) `RunHandle::cancel`/`WorkflowRunHandle::cancel`의 구현 경로:** **한 번의 `CancelTasks` 호출로 끝난다.** 핸들이 들고 있는 것이 워크플로 실행 id인데 그것으로 바로 취소되므로, `GetRunDetails`로 작업 id를 먼저 알아내는 경로는 필요 없다(밀레스톤이 걱정한 분기는 일어나지 않는다). rustdoc에 적을 것: 취소는 **요청 시점에 존재하는** 작업들에만 닿는다.
- **(c) 취소된 실행의 결과 스트림 모양(= `cancelled_shape`의 본문):** `StepRunResult.error == Some("")`(정확히 **빈 문자열**, `Some("\"\"")`가 아니다) **이고** `output == None`. 세 취소 원천 중 명시적 취소와 동시성 취소가 이 모양을 만들고(두 엔진 동일), `cancel_if`는 실행 중 취소를 만들지 않는다. 주의 둘: (1) **이벤트는 온다** — `event_type: Finished`가 25초 안에 도착하므로 「합격 기준 4」는 "FINISHED가 오면 `RunCancelled`"쪽 분기를 쓴다(Corrections 16). (2) **한 이벤트가 성공 줄과 취소 줄을 섞어 담을 수 있다**(워크플로 실행 id로 취소하면 이미 성공한 작업에 취소 줄이 덧붙는다) → `cancelled_shape`는 "모든 줄이 빈 오류다"로 쓸 수 없고, **오류가 있는 줄들이 전부 빈 문자열인가**로 판정해야 한다. 우리 워커가 만드는 빈 메시지 `TaskError`는 `Value::String("").to_string()` = `"\"\""`로 나가므로(`worker/events.rs:44-57`) 이 판정과 충돌하지 않는다.
- **(d) `GetRunDetails`의 존재와 게이트 필요 여부, `task_runs` 맵 키:** **v0.80.0에도 있다** → `RUN_DETAILS_MIN_ENGINE_VERSION`을 만들지 않고 Corrections 15대로 `Unimplemented` 번역 코드만 남긴다(방어용). `task_runs`의 **맵 키는 `readable_id`**(= 선언한 작업 이름)이고 값의 `readable_id`와 언제나 같았다 — Corrections 10의 "값의 `readable_id`로 색인한다"는 방침을 그대로 두면 되고, 두 엔진 어디서도 맵 키가 external id인 경우는 없었다. **`TaskRunDetail.error`는 성공한 작업에도 `Some("")`** 이므로, 조회 결과에서 빈 `error`를 실패나 취소로 읽어서는 안 된다(`RunDetails`의 접근자는 `status`로만 판단한다). `input`·`output`·`additional_metadata`는 JSON bytes다.
- **(e) `TasksFilter`의 인코딩(`since`·`statuses`·`additional_metadata`)과 지원 범위:** `since`는 `UNIX_EPOCH`가 받아들여지고 **보내지 않는 것과 결과가 같다** → `TasksFilter::since`는 선택 항목으로 두고, 비우면 "전부"라는 뜻임을 rustdoc에 적는다. `statuses`는 **proto 열거형 이름 그대로(대문자)** 여야 한다 — 소문자·`RUN_STATUS_` 접두사·숫자는 모두 `Internal`이므로, 우리 `RunStatus`의 와이어 이름은 `QUEUED`/`RUNNING`/`COMPLETED`/`FAILED`/`CANCELLED`/`EVICTED`로 내보낸다. `additional_metadata`는 **`"k:v"`** 다(Python의 `maybe_additional_metadata_to_kv`와 같다) — 값에 따옴표를 붙이거나 JSON 객체로 보내면 조용히 아무것도 맞히지 않고, `"k=v"`는 `InvalidArgument`로 거부된다. 그리고 **필터는 "엔진이 아는 상태"로 맞힌다** — 핸들러가 이미 돌고 있어도 엔진의 상태가 따라오지 않았으면 `RUNNING`이 맞히지 않는다(테스트는 `GetRunDetails`로 상태를 먼저 확인하고 걸 것). **`since`만 준 필터가 테넌트 전체(끝난 실행까지)를 취소한다**는 것이 가장 위험한 관찰이다 → `cancel_matching`의 rustdoc은 이것을 경고로 적고, 필터가 모든 항목이 빈 상태로 들어오는 것을 막을지 Task가 결정한다.
- **(f) `ReplayTasks`의 반환 의미(같은 id인가)와 테스트 설계:** **같은 실행 id를 그대로 돌려준다**(두 엔진). 재실행은 실제로 돌고(핸들러 시도 횟수가 늘어난다), 같은 실행 id로 새 구독을 열면 새 `Finished` 이벤트를 받는다. ⇒ 테스트는 "새 id가 생겼는가"가 아니라 **핸들러가 다시 불렸는가(관찰 채널)** 와 **재실행 뒤의 결과가 성공인가**로 쓴다. `replayed_tasks`는 (a)의 `cancelled_tasks`와 같은 echo 성질을 가진 것으로 보고 효과의 근거로 쓰지 않는다.
- **(g) 빈 요청의 엔진 동작(우리 선검증이 무엇을 막는가):** 빈 `external_ids` + 필터 없음은 **`OK`에 빈 목록 — 조용한 무동작**이다(전부 취소가 아니다). "전부 취소"는 오히려 **필터를 주고 그 안을 비워 둘 때** 일어난다(`since`만). ⇒ Corrections 7의 선검증은 그대로 옳다: id 목록이 비면 `InvalidArgument`(조용히 아무것도 하지 않는 호출을 막는다). 공백뿐인 id는 엔진도 `InvalidArgument: invalid external id`로 막지만, 우리 선검증이 왕복 한 번을 아낀다. **추가로**: 존재하지 않는 uuid가 `OK`로 echo되므로 `cancel`의 rustdoc은 "돌려받은 id가 실제로 취소된 것을 뜻하지는 않는다"를 반드시 적어야 한다.
- **(h) 실효 기본 실행 제한 시간(문서에 적을 숫자):** **두 엔진 모두 5분까지 제한이 없다.** 70초·5분 실행이 모두 끝까지 돌고 `Ok`로 끝났으며 `ctx.cancelled()`는 한 번도 발동하지 않았다. 문서에 쓸 문장: "`execution_timeout`을 주지 않으면 이 SDK가 지원하는 두 엔진(v0.80.0·v0.107.0)에서 적어도 5분까지는 엔진이 실행을 끊지 않았다. 그보다 긴 경계는 측정하지 않았다." (특정 숫자를 기본값으로 단정하지 않는다.)
- **(i) `release_slot`의 v0.107.0 재확인 결과:** 기존 테스트가 **그대로 통과한다** → carryover `:7`의 관찰이 v0.107.0에서도 유효하다. `Context::release_slot`의 rustdoc과 `lifecycle.rs`의 테스트를 고칠 필요가 없고, carryover 항목은 "두 엔진에서 확인됨"으로 닫는다.
- **(j) `cancel_if`가 실행 중 핸들러를 중단시키는가(carryover `:13` 해소):** **중단시키지 않는다.** 합법적인 유일한 모양(작업 여럿짜리 워크플로의 자식 + `cancel_if(on_event)` + sleep `wait_for`)에서 자식이 시작했다고 보고한 뒤 이벤트를 던졌는데, 30초 창에서 `ctx.cancelled()`가 발동하지 않았고 핸들러는 40초를 끝까지 돌아 실행이 `Ok`로 끝났다. 근거가 둘 더 있다: SDK 자신의 `InvalidDeclaration` 메시지가 이미 "the engine only weighs such a condition while the task waits to be queued"라고 적고 있고, P2가 "조건이 발동하면 핸들러는 아예 돌지 않는다"를 관찰했다. ⇒ carryover `:13`의 미실측 문구를 **"`cancel_if`는 큐잉 게이트다 — 이미 시작한 핸들러는 중단되지 않는다"** 로 대체하고, `TaskBuilder::cancel_if`의 rustdoc에 같은 문장을 적는다.

---

### Task 1: `RunsClient`와 id로 취소·재실행 (합격 기준 1의 앞쪽)

**왜:** carryover `:10`의 이월 항목 그 자체 — "실행을 취소하려면 생성된 `AdminService::CancelTasks`를 직접 쓰거나 대시보드를 써야 한다". 취소는 SDK가 **가장 먼저** 열어야 하는 관리 기능이다(장시간 실행 예제처럼 취소가 핵심인 모양에서 특히). 재실행은 같은 서비스·같은 요청 모양이라 함께 여는 것이 싸다.

**Files**
- create: `crates/hatchet-client/src/runs/client.rs`
- modify: `crates/hatchet-client/src/runs/mod.rs`(모듈 선언·재노출), `src/client.rs`(개명 + 공개 `runs()`), `src/context.rs`(호출 지점), `src/lib.rs`(재노출)
- modify: `crates/hatchet-testkit/src/{services.rs,state.rs,lib.rs}`
- modify: `crates/hatchet-client/tests/runs.rs`, `crates/hatchet-proto/tests/grpc_paths.rs`

- [ ] **Task 0의 결론 (a)·(f)·(g)를 먼저 읽는다.** 이 태스크의 코드는 `external_ids`가 무엇의 id인지에 **의존하지 않는다**(사용자가 준 id를 그대로 보낸다) — 다만 rustdoc이 "무엇을 넣어야 하는지"를 결론 (a)대로 적어야 한다. 결론 (g)가 "빈 요청이 전부를 취소한다"면 선검증의 중요성이 커지므로 rustdoc에 그 관찰을 적는다.

- [ ] **먼저 개명한다(「Corrections」 2번).** `src/client.rs:198-202`의 접근자 이름을 바꾼다:
  ```rust
  /// The listener every wait for a run result goes through. One per client,
  /// however many runs are waited for.
  ///
  /// Named `run_listener` rather than `runs` because [`Client::runs`] is the
  /// public run-control client.
  pub(crate) fn run_listener(&self) -> &RunListener {
      &self.inner.runs
  }
  ```
  호출 5곳을 고친다: `src/runs/mod.rs:71, 200, 224, 288`, `src/context.rs:755`. 확인:
  ```sh
  cargo build -p hatchet-client 2>&1 | tail -5
  grep -rn "\.runs()" crates/hatchet-client/src | grep -v run_listener
  ```
  → 두 번째 명령이 아무것도 내놓지 않아야 한다.

- [ ] **목 엔진에 응답을 넣는다.** `crates/hatchet-testkit/src/state.rs`의 `State`에 필드 하나와 메서드 셋을 더한다(`short_bulk_trigger`(`:64`)와 같은 자리·같은 방식):
  ```rust
      /// What a filter-only `CancelTasks`/`ReplayTasks` is answered with.
      matching_tasks: Mutex<Vec<String>>,
  ```
  `new`(`:80-`)의 초기화에 `matching_tasks: Mutex::new(Vec::new()),`를 더하고, `take_short_bulk_trigger`(`:212`) 뒤에:
  ```rust
      pub(crate) fn set_matching_tasks(&self, ids: Vec<String>) {
          *lock(&self.matching_tasks) = ids;
      }

      /// The ids a cancel or replay is answered with: the ones asked for, or —
      /// when the request named none, so it was a filter — whatever the test
      /// said the filter matches.
      pub(crate) fn answer_for(&self, asked: Vec<String>) -> Vec<String> {
          if asked.is_empty() {
              lock(&self.matching_tasks).clone()
          } else {
              asked
          }
      }
  ```

- [ ] `crates/hatchet-testkit/src/services.rs`의 두 핸들러를 응답하게 바꾼다(`:47-61`):
  ```rust
      async fn cancel_tasks(
          &self,
          request: Request<v1::CancelTasksRequest>,
      ) -> Result<Response<v1::CancelTasksResponse>, Status> {
          self.state.enter("CancelTasks", &request)?;
          let cancelled_tasks = self.state.answer_for(request.into_inner().external_ids);
          Ok(Response::new(v1::CancelTasksResponse { cancelled_tasks }))
      }

      async fn replay_tasks(
          &self,
          request: Request<v1::ReplayTasksRequest>,
      ) -> Result<Response<v1::ReplayTasksResponse>, Status> {
          self.state.enter("ReplayTasks", &request)?;
          let replayed_tasks = self.state.answer_for(request.into_inner().external_ids);
          Ok(Response::new(v1::ReplayTasksResponse { replayed_tasks }))
      }
  ```

- [ ] `crates/hatchet-testkit/src/lib.rs`의 `MockEngine`에 접근자를 더한다(`short_change_next_bulk_trigger`(`:397`) 뒤):
  ```rust
      /// What the next filter-only `CancelTasks`/`ReplayTasks` is answered
      /// with. A request that names ids is always answered with those ids.
      pub fn set_matching_tasks(&self, ids: impl IntoIterator<Item = impl Into<String>>) {
          self.state
              .set_matching_tasks(ids.into_iter().map(Into::into).collect());
      }
  ```

- [ ] **실패하는 테스트부터.** `crates/hatchet-client/tests/runs.rs` 끝에(합격 기준 1의 앞쪽):
  ```rust
  #[tokio::test]
  async fn cancel_sends_the_ids_it_was_given_and_no_filter() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let cancelled = tokio::time::timeout(NEVER, client.runs().cancel(["a", "b"]))
          .await
          .expect("cancel answers")
          .expect("the mock engine accepts it");

      assert_eq!(cancelled, vec!["a".to_string(), "b".to_string()]);
      let requests = engine.requests_to::<v1::CancelTasksRequest>("CancelTasks");
      assert_eq!(requests.len(), 1, "one call, not one per id");
      assert_eq!(requests[0].external_ids, vec!["a".to_string(), "b".to_string()]);
      assert!(requests[0].filter.is_none(), "ids and a filter are exclusive");
  }

  #[tokio::test]
  async fn replay_sends_the_ids_it_was_given_and_no_filter() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let replayed = tokio::time::timeout(
          NEVER,
          client.runs().replay(vec!["run-1".to_string()]),
      )
      .await
      .expect("replay answers")
      .expect("the mock engine accepts it");

      assert_eq!(replayed, vec!["run-1".to_string()]);
      let requests = engine.requests_to::<v1::ReplayTasksRequest>("ReplayTasks");
      assert_eq!(requests[0].external_ids, vec!["run-1".to_string()]);
      assert!(requests[0].filter.is_none());
  }

  /// `Vec<String>`, `&[&str]` and an iterator of `String` all go in: what a
  /// caller holds is usually the ids a bulk trigger handed back.
  #[tokio::test]
  async fn cancel_takes_anything_that_turns_into_strings() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let owned = vec!["x".to_string()];

      client.runs().cancel(owned.clone()).await.unwrap();
      client.runs().cancel(["y"]).await.unwrap();
      client
          .runs()
          .cancel(owned.iter().map(String::as_str))
          .await
          .unwrap();

      assert_eq!(engine.calls_to("CancelTasks").len(), 3);
  }

  #[tokio::test]
  async fn cancelling_nothing_is_an_invalid_argument_and_makes_no_call() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let error = client
          .runs()
          .cancel(Vec::<String>::new())
          .await
          .unwrap_err();
      assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
      let blank = client.runs().replay(["  "]).await.unwrap_err();
      assert!(matches!(blank, Error::InvalidArgument(_)), "{blank:?}");

      assert!(engine.calls_to("CancelTasks").is_empty());
      assert!(engine.calls_to("ReplayTasks").is_empty());
  }
  ```

- [ ] 돌려서 실패를 본다:
  ```sh
  cargo test -p hatchet-client --test runs 2>&1 | tail -10
  ```
  → `no method named 'runs' found` / `cancel`이 없다.

- [ ] **구현.** `crates/hatchet-client/src/runs/client.rs`를 만든다. rustdoc의 분량·어투는 `src/rate_limits.rs`를 그대로 따른다:
  ```rust
  //! Controlling runs that already exist: cancelling, replaying, and asking
  //! what happened.

  use hatchet_proto::v1::{CancelTasksRequest, ReplayTasksRequest};

  use crate::error::{Error, Result};
  use crate::{Client, retry};

  /// Cancels, replays and inspects runs the engine already knows about.
  ///
  /// Get one from [`Client::runs`]. Everything here is `v1.AdminService` over
  /// the same gRPC connection the rest of the SDK uses — no REST client and no
  /// extra credentials. The official Go and Python SDKs cancel and replay over
  /// the REST API instead (`sdks/go/features/runs.go:130-147`), which is why
  /// their argument shapes differ from these.
  ///
  /// ```no_run
  /// # async fn example(client: hatchet_client::Client) -> hatchet_client::Result<()> {
  /// # let task = hatchet_client::TaskBuilder::<(), ()>::new("t")
  /// #     .handler(|_ctx, _input| async { Ok(()) });
  /// let run = task
  ///     .run_no_wait(&client, &(), hatchet_client::RunOpts::default())
  ///     .await?;
  ///
  /// // Somewhere else, later: stop it.
  /// let cancelled = client.runs().cancel([run.id()]).await?;
  /// println!("cancelled {} run(s)", cancelled.len());
  /// # Ok(())
  /// # }
  /// ```
  #[derive(Clone, Debug)]
  pub struct RunsClient {
      client: Client,
  }

  impl RunsClient {
      pub(crate) fn new(client: Client) -> Self {
          Self { client }
      }

      /// Cancels the runs named by `ids`, and hands back the ids the engine
      /// says it cancelled.
      ///
      /// <!-- TASK 0 (a): say here exactly what an id may be — a task run's
      /// external id, a workflow run's, or either — and how to get it
      /// (`Context::task_run_id`, `RunHandle::id`, `RunDetails::tasks`). -->
      ///
      /// The answer is not always as long as `ids`: an id the engine does not
      /// know, or one belonging to a run that is already over, is left out
      /// rather than reported as an error. Compare the answer with what you
      /// asked for when that matters.
      ///
      /// # Errors
      ///
      /// [`Error::InvalidArgument`] when `ids` is empty or holds a blank id —
      /// checked before any call, because an empty request is not a no-op to
      /// the engine. Otherwise [`Error::Grpc`].
      pub async fn cancel(
          &self,
          ids: impl IntoIterator<Item = impl Into<String>>,
      ) -> Result<Vec<String>> {
          let external_ids = checked_ids(ids, "cancel")?;
          let request = CancelTasksRequest {
              external_ids,
              filter: None,
          };
          let response = retry::unary(|| {
              let mut admin = self.client.admin_grpc();
              let request = retry::timed(request.clone());
              async move { admin.cancel_tasks(request).await }
          })
          .await?;
          Ok(response.into_inner().cancelled_tasks)
      }

      /// Replays the runs named by `ids` — the engine runs them again from the
      /// start — and hands back the ids it says it replayed.
      ///
      /// <!-- TASK 0 (f): say whether a replayed run keeps its id (so an
      /// existing `RunHandle` still names it) or gets a new one. -->
      ///
      /// # Errors
      ///
      /// Those of [`cancel`](RunsClient::cancel).
      pub async fn replay(
          &self,
          ids: impl IntoIterator<Item = impl Into<String>>,
      ) -> Result<Vec<String>> {
          let external_ids = checked_ids(ids, "replay")?;
          let request = ReplayTasksRequest {
              external_ids,
              filter: None,
          };
          let response = retry::unary(|| {
              let mut admin = self.client.admin_grpc();
              let request = retry::timed(request.clone());
              async move { admin.replay_tasks(request).await }
          })
          .await?;
          Ok(response.into_inner().replayed_tasks)
      }
  }

  /// The ids of a `cancel`/`replay` call, refused before the wire when they
  /// could not mean anything.
  ///
  /// An empty list is refused because `external_ids: []` with no filter is not
  /// a no-op on the wire — the engine decides what it means, and the official
  /// Python SDK refuses the same shape (`features/runs.py:67-73`).
  fn checked_ids(
      ids: impl IntoIterator<Item = impl Into<String>>,
      what: &str,
  ) -> Result<Vec<String>> {
      let ids: Vec<String> = ids.into_iter().map(Into::into).collect();
      if ids.is_empty() {
          return Err(Error::InvalidArgument(format!(
              "{what} was given no run ids; naming none would leave it to the engine to decide \
               what that means"
          )));
      }
      if let Some(position) = ids.iter().position(|id| id.trim().is_empty()) {
          return Err(Error::InvalidArgument(format!(
              "{what} was given a blank run id at position {position}"
          )));
      }
      Ok(ids)
  }
  ```
  **주의:** `retry::unary`는 `Status`를 돌려주므로 `?`가 `Error::Grpc`로 바꿔 준다(`impl From<tonic::Status> for Error`, `error.rs:234-238`). `RateLimitsClient::put`(`rate_limits.rs:87-93`)과 같은 모양이다.

- [ ] `src/runs/mod.rs`의 머리(`:20-21`)에 모듈을 더하고 재노출한다:
  ```rust
  pub(crate) mod bulk;
  pub(crate) mod client;
  pub(crate) mod listener;
  ```
  `src/client.rs`에 공개 접근자를 더한다(`rate_limits()`(`:243-246`) 뒤):
  ```rust
      /// Cancels, replays and inspects runs the engine already knows about.
      pub fn runs(&self) -> RunsClient {
          RunsClient::new(self.clone())
      }
  ```
  머리의 `use crate::runs::listener::{RequestStream, RunListener};` 옆에 `use crate::runs::client::RunsClient;`를 더한다. `src/lib.rs:152`의 `pub use runs::{…}`에 `RunsClient`를 알파벳 순서로 더한다(`runs::client::RunsClient`를 `runs/mod.rs`에서 `pub use client::RunsClient;`로 올린 뒤).

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --test runs 2>&1 | tail -5
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```

- [ ] **경로 테스트를 더한다**(carryover의 "생성 경로 테스트" 관례와 같은 이유 — 서비스 이름을 잘못 쓰면 컴파일은 되고 런타임에만 실패한다). `crates/hatchet-proto/tests/grpc_paths.rs`의 `v1_admin_put_workflow`(`:86-93`) 뒤:
  ```rust
  #[tokio::test]
  async fn v1_admin_cancel_tasks() {
      let recorder = PathRecorder::default();
      let mut client = AdminServiceClient::new(recorder.clone());
      let _ = client
          .cancel_tasks(v1::CancelTasksRequest::default())
          .await;
      assert_eq!(recorder.path(), "/v1.AdminService/CancelTasks");
  }

  #[tokio::test]
  async fn v1_admin_replay_tasks() {
      let recorder = PathRecorder::default();
      let mut client = AdminServiceClient::new(recorder.clone());
      let _ = client
          .replay_tasks(v1::ReplayTasksRequest::default())
          .await;
      assert_eq!(recorder.path(), "/v1.AdminService/ReplayTasks");
  }

  #[tokio::test]
  async fn v1_admin_get_run_details() {
      let recorder = PathRecorder::default();
      let mut client = AdminServiceClient::new(recorder.clone());
      let _ = client
          .get_run_details(v1::GetRunDetailsRequest::default())
          .await;
      assert_eq!(recorder.path(), "/v1.AdminService/GetRunDetails");
  }
  ```

- [ ] 태스크 검사:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  ```

- [ ] `git add -A`

---

### Task 2: `TasksFilter`·`RunStatus`와 필터 취소·재실행 (합격 기준 1의 뒤쪽)

**왜:** id를 모르는 채로 "이 워크플로의 지난 한 시간치 대기 중 실행을 전부 취소"하는 것이 운영에서 실제로 필요한 모양이고, 그것이 `TasksFilter`의 존재 이유다. 동시에 **이 SDK가 유일하게 gRPC `TasksFilter`를 채우는 코드**가 되므로(공식 SDK 둘은 REST를 쓴다) 인코딩을 우리가 정해야 한다 — Task 0 결론 (e)가 그 답이다.

**Files**
- create: `crates/hatchet-client/src/runs/filter.rs`
- modify: `crates/hatchet-client/src/runs/{mod.rs,client.rs}`, `src/lib.rs`
- modify: `crates/hatchet-client/tests/runs.rs`

- [ ] **Task 0의 결론 (e)를 먼저 읽는다.** 아래 코드는 기본값으로 (1) `since`를 `Timestamp`로 **항상** 보내고, (2) `statuses`를 **대문자 proto 이름**으로 보내고, (3) `additional_metadata`를 **`"k:v"`** 로 보낸다. 결론 (e)가 다른 인코딩을 지목하면 `wire_name`/`metadata_pairs`만 바꾸고 단위 테스트의 기대값을 함께 바꾼다. 결론 (e)가 "`additional_metadata`는 어느 인코딩도 맞히지 못한다"면 **`additional_metadata`를 공개하지 않고**(그 자리에 `#[doc(hidden)]`도 두지 않는다) README "Known limitations"에 관찰을 적는다 — 밀레스톤의 후퇴 계획(`:372`)이 그것이다.

- [ ] **실패하는 테스트부터.** `crates/hatchet-client/tests/runs.rs`에:
  ```rust
  #[tokio::test]
  async fn cancel_matching_sends_the_filter_and_no_ids() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      engine.set_matching_tasks(["run-7"]);

      let since = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
      let cancelled = tokio::time::timeout(
          NEVER,
          client.runs().cancel_matching(
              TasksFilter::since(since)
                  .statuses([RunStatus::Queued, RunStatus::Running])
                  .workflow_ids(["wf-1"])
                  .additional_metadata([("customer", "acme")]),
          ),
      )
      .await
      .expect("cancel_matching answers")
      .expect("the mock engine accepts it");

      assert_eq!(cancelled, vec!["run-7".to_string()]);
      let requests = engine.requests_to::<v1::CancelTasksRequest>("CancelTasks");
      assert!(requests[0].external_ids.is_empty(), "a filter carries no ids");
      let filter = requests[0].filter.as_ref().expect("the filter is sent");
      assert_eq!(filter.statuses, vec!["QUEUED".to_string(), "RUNNING".to_string()]);
      assert_eq!(filter.since.as_ref().map(|t| t.seconds), Some(1_700_000_000));
      assert!(filter.until.is_none());
      assert_eq!(filter.workflow_ids, vec!["wf-1".to_string()]);
      // TASK 0 (e): the encoding this asserts is the one the engine matched.
      assert_eq!(filter.additional_metadata, vec!["customer:acme".to_string()]);
  }

  #[tokio::test]
  async fn replay_matching_sends_the_same_filter_shape() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      engine.set_matching_tasks(["run-8", "run-9"]);

      let replayed = client
          .runs()
          .replay_matching(TasksFilter::since(std::time::UNIX_EPOCH))
          .await
          .expect("the mock engine accepts it");

      assert_eq!(replayed.len(), 2);
      let requests = engine.requests_to::<v1::ReplayTasksRequest>("ReplayTasks");
      let filter = requests[0].filter.as_ref().expect("the filter is sent");
      assert_eq!(filter.since.as_ref().map(|t| t.seconds), Some(0), "UNIX_EPOCH goes out as 0");
      assert!(filter.statuses.is_empty());
  }

  #[tokio::test]
  async fn an_until_before_the_since_is_an_invalid_argument() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let since = std::time::UNIX_EPOCH + Duration::from_secs(100);

      let error = client
          .runs()
          .cancel_matching(TasksFilter::since(since).until(std::time::UNIX_EPOCH))
          .await
          .unwrap_err();

      assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
      assert!(engine.calls_to("CancelTasks").is_empty());
  }

  #[tokio::test]
  async fn a_blank_metadata_key_or_workflow_id_is_an_invalid_argument() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let filter = || TasksFilter::since(std::time::UNIX_EPOCH);

      for bad in [
          filter().additional_metadata([("  ", "acme")]),
          filter().workflow_ids([" "]),
      ] {
          let error = client.runs().cancel_matching(bad).await.unwrap_err();
          assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
      }
      assert!(engine.calls_to("CancelTasks").is_empty());
  }
  ```
  그리고 `src/runs/filter.rs`의 `mod tests`에 순수 매핑 테스트를 둔다:
  ```rust
  #[cfg(test)]
  mod tests {
      use super::*;

      #[test]
      fn every_status_has_the_protos_own_name() {
          let pairs = [
              (RunStatus::Queued, "QUEUED", v1::RunStatus::Queued),
              (RunStatus::Running, "RUNNING", v1::RunStatus::Running),
              (RunStatus::Completed, "COMPLETED", v1::RunStatus::Completed),
              (RunStatus::Failed, "FAILED", v1::RunStatus::Failed),
              (RunStatus::Cancelled, "CANCELLED", v1::RunStatus::Cancelled),
              (RunStatus::Evicted, "EVICTED", v1::RunStatus::Evicted),
          ];
          for (status, name, wire) in pairs {
              assert_eq!(status.as_str(), name);
              assert_eq!(RunStatus::from_proto(wire as i32), Some(status));
          }
      }

      #[test]
      fn an_unknown_wire_status_is_not_guessed_at() {
          assert_eq!(RunStatus::from_proto(6), None);
          assert_eq!(RunStatus::from_proto(-1), None);
      }

      #[test]
      fn a_filter_with_nothing_but_a_since_sends_only_that() {
          let filter = TasksFilter::since(std::time::UNIX_EPOCH);
          let wire = filter.to_proto().unwrap();
          assert_eq!(wire.since.map(|t| (t.seconds, t.nanos)), Some((0, 0)));
          assert!(wire.until.is_none());
          assert!(wire.statuses.is_empty());
          assert!(wire.workflow_ids.is_empty());
          assert!(wire.additional_metadata.is_empty());
      }

      /// Metadata pairs go out in a stable order, so a request is comparable
      /// between runs (the same reason a worker sorts its actions).
      #[test]
      fn metadata_pairs_are_ordered() {
          let wire = TasksFilter::since(std::time::UNIX_EPOCH)
              .additional_metadata([("b", "2"), ("a", "1")])
              .to_proto()
              .unwrap();
          assert_eq!(wire.additional_metadata, vec!["a:1".to_string(), "b:2".to_string()]);
      }
  }
  ```

- [ ] **구현.** `crates/hatchet-client/src/runs/filter.rs`:
  ```rust
  //! Choosing runs by what they are rather than by id.

  use std::collections::BTreeMap;
  use std::time::SystemTime;

  use hatchet_proto::prost_types::Timestamp;
  use hatchet_proto::v1;

  use crate::error::{Error, Result};

  /// The state of a run, or of one task in it.
  ///
  /// Unlike the enums a *declaration* uses, this one is the engine's to grow —
  /// `EVICTED` arrived after the others, and the official Python SDK still
  /// cannot decode it (`sdks/python/hatchet_sdk/clients/admin.py:64-83`). It is
  /// therefore `#[non_exhaustive]`: match with a `_` arm, and a newer engine's
  /// status will not break your build. A status this SDK does not know is
  /// reported as [`Error::UnknownRunStatus`](crate::Error::UnknownRunStatus)
  /// rather than quietly rounded to `Queued`, which is what the official Go
  /// SDK does (`pkg/client/admin.go:136-137`).
  #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
  #[non_exhaustive]
  pub enum RunStatus {
      /// Accepted, waiting for a worker.
      Queued,
      /// A worker is running it.
      Running,
      /// Finished, with output.
      Completed,
      /// Finished, with an error.
      Failed,
      /// Stopped before it finished.
      Cancelled,
      /// Taken off its worker; the engine may hand it out again.
      Evicted,
  }

  impl RunStatus {
      /// The name the engine uses, which is also what a
      /// [`TasksFilter`] sends.
      pub fn as_str(self) -> &'static str {
          match self {
              Self::Queued => "QUEUED",
              Self::Running => "RUNNING",
              Self::Completed => "COMPLETED",
              Self::Failed => "FAILED",
              Self::Cancelled => "CANCELLED",
              Self::Evicted => "EVICTED",
          }
      }

      /// `None` for a value this SDK does not know, which only an engine newer
      /// than this SDK can send.
      pub(crate) fn from_proto(value: i32) -> Option<Self> {
          let status = match v1::RunStatus::try_from(value).ok()? {
              v1::RunStatus::Queued => Self::Queued,
              v1::RunStatus::Running => Self::Running,
              v1::RunStatus::Completed => Self::Completed,
              v1::RunStatus::Failed => Self::Failed,
              v1::RunStatus::Cancelled => Self::Cancelled,
              v1::RunStatus::Evicted => Self::Evicted,
          };
          Some(status)
      }
  }

  /// Which runs a [`cancel_matching`](crate::RunsClient::cancel_matching) or
  /// [`replay_matching`](crate::RunsClient::replay_matching) call acts on.
  ///
  /// `since` is not optional on the wire (`api-contracts/v1/workflows.proto:33`),
  /// so it is the constructor's argument rather than a builder method; pass
  /// [`std::time::UNIX_EPOCH`] to mean "however old".
  ///
  /// Every condition set here has to hold. An empty condition is not a
  /// condition: a filter with no statuses matches runs in any state.
  ///
  /// ```
  /// use std::time::{Duration, SystemTime};
  /// use hatchet_client::{RunStatus, TasksFilter};
  ///
  /// let last_hour = SystemTime::now() - Duration::from_secs(3600);
  /// let filter = TasksFilter::since(last_hour)
  ///     .statuses([RunStatus::Queued])
  ///     .additional_metadata([("customer", "acme")]);
  /// # let _ = filter;
  /// ```
  #[derive(Clone, Debug)]
  pub struct TasksFilter {
      since: SystemTime,
      until: Option<SystemTime>,
      statuses: Vec<RunStatus>,
      workflow_ids: Vec<String>,
      /// Ordered, so the same filter makes the same request every time.
      additional_metadata: BTreeMap<String, String>,
  }

  impl TasksFilter {
      /// Runs that started at or after `at`. Required; see the type's docs.
      #[must_use]
      pub fn since(at: SystemTime) -> Self {
          Self {
              since: at,
              until: None,
              statuses: Vec::new(),
              workflow_ids: Vec::new(),
              additional_metadata: BTreeMap::new(),
          }
      }

      /// Also: runs that started at or before `at`.
      #[must_use = "this returns the filter to carry on from"]
      pub fn until(mut self, at: SystemTime) -> Self {
          self.until = Some(at);
          self
      }

      /// Also: runs in one of these states. Setting it twice replaces it.
      #[must_use = "this returns the filter to carry on from"]
      pub fn statuses(mut self, statuses: impl IntoIterator<Item = RunStatus>) -> Self {
          self.statuses = statuses.into_iter().collect();
          self
      }

      /// Also: runs of these workflows. These are workflow **definition** ids
      /// (what `PutWorkflow` answers with), not run ids.
      #[must_use = "this returns the filter to carry on from"]
      pub fn workflow_ids(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
          self.workflow_ids = ids.into_iter().map(Into::into).collect();
          self
      }

      /// Also: runs triggered with all of these metadata pairs — the ones a
      /// [`RunOpts::metadata`](crate::RunOpts::metadata) call set. Setting the
      /// same key twice keeps the last value.
      #[must_use = "this returns the filter to carry on from"]
      pub fn additional_metadata(
          mut self,
          pairs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
      ) -> Self {
          self.additional_metadata.extend(
              pairs
                  .into_iter()
                  .map(|(key, value)| (key.into(), value.into())),
          );
          self
      }

      /// The wire filter, or why it could not be one.
      pub(crate) fn to_proto(&self) -> Result<v1::TasksFilter> {
          if let Some(until) = self.until
              && until < self.since
          {
              return Err(Error::InvalidArgument(
                  "a run filter's `until` is before its `since`".to_string(),
              ));
          }
          if let Some(id) = self.workflow_ids.iter().find(|id| id.trim().is_empty()) {
              return Err(Error::InvalidArgument(format!(
                  "a run filter has a blank workflow id ({id:?})"
              )));
          }
          if let Some((key, _)) = self
              .additional_metadata
              .iter()
              .find(|(key, _)| key.trim().is_empty())
          {
              return Err(Error::InvalidArgument(format!(
                  "a run filter has a blank metadata key ({key:?})"
              )));
          }
          Ok(v1::TasksFilter {
              statuses: self
                  .statuses
                  .iter()
                  .map(|status| status.as_str().to_string())
                  .collect(),
              since: Some(Timestamp::from(self.since)),
              until: self.until.map(Timestamp::from),
              workflow_ids: self.workflow_ids.clone(),
              // TASK 0 (e): the encoding the engine matched. The official
              // Python SDK's REST filter uses `"key:value"`
              // (`clients/v1/api_client.py:22-28`).
              additional_metadata: self
                  .additional_metadata
                  .iter()
                  .map(|(key, value)| format!("{key}:{value}"))
                  .collect(),
          })
      }
  }
  ```
  **주의 1:** `if let … && …` 체인은 edition 2024(Rust 1.88)에서 쓸 수 있다 — 이 저장소가 이미 쓰는 문법인지 확인하고(`grep -rn "if let Some(.*) = .* &&" crates/hatchet-client/src | head`), 없으면 중첩 `if`로 쓴다.
  **주의 2:** 생성 코드가 이미 두 가지를 준다 — `v1::RunStatus::as_str_name()`이 `"QUEUED"`… 를 돌려주고(`crates/hatchet-proto/src/gen/v1.rs:641-650`), `::prost::Enumeration` 파생이 `TryFrom<i32>`를 준다(`:664`의 파생 속성). 그래서 `RunStatus::as_str`는 **생성 이름과 어긋날 수 없어야 한다** — 단위 테스트를 하나 더 둔다:
  ```rust
  /// The filter sends the engine's own spelling, so the two must never drift.
  #[test]
  fn the_status_names_are_the_protos_own() {
      for status in [
          RunStatus::Queued,
          RunStatus::Running,
          RunStatus::Completed,
          RunStatus::Failed,
          RunStatus::Cancelled,
          RunStatus::Evicted,
      ] {
          let wire = v1::RunStatus::from_str_name(status.as_str())
              .expect("the proto knows this name");
          assert_eq!(RunStatus::from_proto(wire as i32), Some(status));
      }
  }
  ```

- [ ] `src/runs/client.rs`에 필터 메서드 둘을 더한다:
  ```rust
      /// Cancels every run that matches `filter`, and hands back the ids the
      /// engine says it cancelled.
      ///
      /// The engine decides what "matches" means and the answer is the only
      /// record of what was hit, so **read it**: this is the one call in the
      /// SDK whose blast radius is not bounded by its arguments.
      ///
      /// # Errors
      ///
      /// [`Error::InvalidArgument`] when the filter contradicts itself (an
      /// `until` before its `since`) or holds a blank id or metadata key, and
      /// [`Error::Grpc`] when the call fails.
      pub async fn cancel_matching(&self, filter: TasksFilter) -> Result<Vec<String>> {
          let filter = filter.to_proto()?;
          let request = CancelTasksRequest {
              external_ids: Vec::new(),
              filter: Some(filter),
          };
          let response = retry::unary(|| {
              let mut admin = self.client.admin_grpc();
              let request = retry::timed(request.clone());
              async move { admin.cancel_tasks(request).await }
          })
          .await?;
          Ok(response.into_inner().cancelled_tasks)
      }
  ```
  `replay_matching`도 같은 모양(`ReplayTasksRequest`, `replayed_tasks`).

- [ ] 재노출: `src/runs/mod.rs`에 `pub use filter::{RunStatus, TasksFilter};`, `src/lib.rs:152`의 `pub use runs::{…}`에 둘을 알파벳 순서로 더한다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib runs:: 2>&1 | tail -5
  cargo test -p hatchet-client --test runs 2>&1 | tail -5
  ```

- [ ] 태스크 검사(Task 1과 같은 네 명령) → `git add -A`

---

### Task 3: `details()`와 `RunDetails`/`TaskRunDetail` (합격 기준 2·6)

**왜:** 결과 스트림은 **지금 끝난 실행**만 알려 준다 — 프로세스가 재시작되면 그 실행이 어떻게 됐는지 물어볼 길이 없었다. `GetRunDetails`는 상태·입력·작업별 출력·eviction까지 한 번에 주는 유일한 gRPC 경로이고, 공식 Go·Python SDK도 **조회만은 gRPC로** 한다(`sdks/go/features/runs.go:78-84`). 취소·재실행 다음에 이것이 필요한 이유는 실용적이다: `RunHandle::cancel`이 작업 id를 알아내야 하는 설계가 되면(결론 (b)) 이 조회가 그 재료다.

**Files**
- create: `crates/hatchet-client/src/runs/details.rs`
- modify: `crates/hatchet-client/src/runs/{mod.rs,client.rs}`, `src/error.rs`, `src/lib.rs`, (결론 (d)가 요구하면) `src/version.rs`
- modify: `crates/hatchet-testkit/src/{services.rs,state.rs,lib.rs}`, `crates/hatchet-client/tests/runs.rs`

- [ ] **Task 0의 결론 (d)를 먼저 읽는다.** 두 갈래다. (1) v0.80.0에 `GetRunDetails`가 **없다** → `RUN_DETAILS_MIN_ENGINE_VERSION = "v0.107.0"`(실측한 상한)을 `src/version.rs`에 두고 `Unimplemented`를 `Error::UnsupportedFeature`로 번역한다(「Corrections」 15번), 게이트 테스트는 Task 7에서 v0.80.0으로 돌린다. (2) **있다** → 상수를 만들지 않고, 번역만 `MIN_ENGINE_VERSION`을 최소값으로 삼아 남긴다(옛/새 엔진 방어). 어느 쪽이든 **`task_runs` 맵 키는 믿지 않는다**(「Corrections」 10번).

- [ ] **목 엔진에 canned 응답을 넣는다.** `state.rs`에 필드와 메서드:
  ```rust
      /// What `GetRunDetails` answers, by external id.
      run_details: Mutex<HashMap<String, v1::GetRunDetailsResponse>>,
  ```
  ```rust
      pub(crate) fn set_run_details(&self, external_id: String, details: v1::GetRunDetailsResponse) {
          lock(&self.run_details).insert(external_id, details);
      }

      pub(crate) fn run_details(&self, external_id: &str) -> Option<v1::GetRunDetailsResponse> {
          lock(&self.run_details).get(external_id).cloned()
      }
  ```
  `services.rs`의 `get_run_details`(`:71-77`):
  ```rust
      async fn get_run_details(
          &self,
          request: Request<v1::GetRunDetailsRequest>,
      ) -> Result<Response<v1::GetRunDetailsResponse>, Status> {
          self.state.enter("GetRunDetails", &request)?;
          let external_id = request.into_inner().external_id;
          // Not found rather than an empty answer: a test that forgot to set
          // the details must fail, not pass on a run with no tasks.
          self.state
              .run_details(&external_id)
              .map(Response::new)
              .ok_or_else(|| Status::not_found(format!("no run {external_id}")))
      }
  ```
  `lib.rs`의 `MockEngine`:
  ```rust
      /// What `GetRunDetails` answers for `external_id`. Nothing is answered
      /// for an id that was never set: the call fails with `NotFound`.
      pub fn set_run_details(
          &self,
          external_id: impl Into<String>,
          details: hatchet_proto::v1::GetRunDetailsResponse,
      ) {
          self.state.set_run_details(external_id.into(), details);
      }
  ```
  (`lib.rs`에 `hatchet_proto::v1` 경로가 없으면 `use hatchet_proto::v1;`를 더한다.)

- [ ] **실패하는 테스트부터** (합격 기준 2). `crates/hatchet-client/tests/runs.rs`에:
  ```rust
  /// The `bytes` fields are the trap here: `input`, `output` and
  /// `additional_metadata` are `bytes` in `GetRunDetailsResponse`, not the
  /// `string` a trigger sends.
  #[tokio::test]
  async fn details_decodes_the_bytes_fields_and_finds_a_task_by_its_name() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let review = agent_run("agent-run");

      engine.set_run_details(
          "run-1",
          v1::GetRunDetailsResponse {
              input: br#"{"repo":"hatchet-rs"}"#.to_vec(),
              status: v1::RunStatus::Completed as i32,
              task_runs: std::collections::HashMap::from([(
                  // The map key is whatever the engine chose; the SDK indexes
                  // by the value's `readable_id`, so both spellings work.
                  "whatever-the-engine-keys-by".to_string(),
                  v1::TaskRunDetail {
                      external_id: "task-1".to_string(),
                      status: v1::RunStatus::Completed as i32,
                      error: None,
                      output: Some(br#"{"pr":"42"}"#.to_vec()),
                      readable_id: "agent-run".to_string(),
                      is_evicted: false,
                  },
              )]),
              done: true,
              additional_metadata: br#"{"customer":"acme"}"#.to_vec(),
              is_evicted: false,
          },
      );

      let details = tokio::time::timeout(NEVER, client.runs().details("run-1"))
          .await
          .expect("details answers")
          .expect("the mock engine answers");

      assert_eq!(details.status(), RunStatus::Completed);
      assert!(details.is_done());
      assert!(!details.is_evicted());
      assert_eq!(details.input::<In>().unwrap(), input("hatchet-rs"));
      assert_eq!(
          details.additional_metadata::<Value>().unwrap(),
          json!({"customer": "acme"})
      );

      let task = details.task(&review).expect("the task is found by its name");
      assert_eq!(task.id(), "task-1");
      assert_eq!(task.status(), RunStatus::Completed);
      assert!(task.error().is_none());
      assert_eq!(details.output_of(&review).unwrap(), Out { pr: Some("42".to_string()) });

      let listed: Vec<&str> = details.tasks().map(|(name, _)| name).collect();
      assert_eq!(listed, vec!["agent-run"]);

      let requests = engine.requests_to::<v1::GetRunDetailsRequest>("GetRunDetails");
      assert_eq!(requests[0].external_id, "run-1");
  }

  #[tokio::test]
  async fn details_of_a_task_that_failed_carries_its_error_and_no_output() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let review = agent_run("agent-run");
      engine.set_run_details(
          "run-2",
          v1::GetRunDetailsResponse {
              input: b"{}".to_vec(),
              status: v1::RunStatus::Failed as i32,
              task_runs: std::collections::HashMap::from([(
                  "agent-run".to_string(),
                  v1::TaskRunDetail {
                      external_id: "task-2".to_string(),
                      status: v1::RunStatus::Failed as i32,
                      error: Some("boom".to_string()),
                      output: None,
                      readable_id: "agent-run".to_string(),
                      is_evicted: false,
                  },
              )]),
              done: true,
              additional_metadata: Vec::new(),
              is_evicted: false,
          },
      );

      let details = client.runs().details("run-2").await.unwrap();
      assert_eq!(details.status(), RunStatus::Failed);
      assert_eq!(details.task(&review).unwrap().error(), Some("boom"));
      let error = details.output_of(&review).unwrap_err();
      assert!(matches!(error, Error::RunOutput { .. }), "{error:?}");
      // An absent metadata payload is absent, not `null`.
      let missing = details.additional_metadata::<Value>().unwrap_err();
      assert!(matches!(missing, Error::RunOutput { .. }), "{missing:?}");
  }

  #[tokio::test]
  async fn a_run_status_this_sdk_does_not_know_is_an_error_not_a_guess() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      engine.set_run_details(
          "run-3",
          v1::GetRunDetailsResponse {
              status: 99,
              done: true,
              ..v1::GetRunDetailsResponse::default()
          },
      );

      let error = client.runs().details("run-3").await.unwrap_err();
      let Error::UnknownRunStatus { run_id, status } = &error else {
          panic!("expected an unknown status error, got {error:?}");
      };
      assert_eq!(run_id, "run-3");
      assert_eq!(*status, 99);
  }

  /// The gate, decided by Task 0 (d): an engine without the RPC answers
  /// `Unimplemented`, and the SDK says which version would have it.
  #[tokio::test]
  async fn details_on_an_engine_without_the_rpc_names_the_minimum_version() {
      let engine = MockEngine::start().await;
      engine.set_version("v0.80.0");
      let client = client_for(&engine);
      engine.fail_next("GetRunDetails", Status::unimplemented("unknown method"));

      let error = client.runs().details("run-4").await.unwrap_err();
      let Error::UnsupportedFeature { feature, found, .. } = &error else {
          panic!("expected an unsupported-feature error, got {error:?}");
      };
      assert!(feature.contains("run details"), "{feature}");
      assert_eq!(found, "v0.80.0");
  }
  ```

- [ ] **구현.** `crates/hatchet-client/src/runs/details.rs`:
  ```rust
  //! What the engine remembers about a run.

  use std::collections::BTreeMap;

  use hatchet_proto::v1;
  use serde::de::DeserializeOwned;

  use crate::error::{Error, Result};
  use crate::runs::filter::RunStatus;
  use crate::Task;

  /// Everything `GetRunDetails` knows about one run.
  ///
  /// Get one from [`RunsClient::details`](crate::RunsClient::details). Unlike
  /// a [`WorkflowResult`](crate::WorkflowResult), which only exists for a run
  /// this process waited for, this can be asked for at any time — including
  /// for a run started by another process, or one that is still going.
  #[derive(Clone, Debug)]
  pub struct RunDetails {
      run_id: String,
      status: RunStatus,
      done: bool,
      is_evicted: bool,
      input: Vec<u8>,
      additional_metadata: Vec<u8>,
      /// Keyed by readable id (the task's declared name), whatever the engine
      /// keyed its own map by; see `from_proto`.
      tasks: BTreeMap<String, TaskRunDetail>,
  }

  /// What the engine knows about one task of a run.
  #[derive(Clone, Debug)]
  pub struct TaskRunDetail {
      external_id: String,
      readable_id: String,
      status: RunStatus,
      error: Option<String>,
      output: Option<Vec<u8>>,
      is_evicted: bool,
  }

  impl RunDetails {
      pub(crate) fn from_proto(run_id: &str, response: v1::GetRunDetailsResponse) -> Result<Self> {
          let unknown = |status: i32| Error::UnknownRunStatus {
              run_id: run_id.to_string(),
              status,
          };
          let mut tasks = BTreeMap::new();
          for detail in response.task_runs.into_values() {
              // The map key is *not* trusted: the proto comment says it is the
              // task run's external id, while both official SDKs read it as
              // the readable id (`pkg/client/admin.go:734-755`,
              // `sdks/python/hatchet_sdk/clients/admin.py:716-730`). The
              // value's own `readable_id` is right either way.
              let task = TaskRunDetail {
                  readable_id: detail.readable_id.clone(),
                  external_id: detail.external_id,
                  status: RunStatus::from_proto(detail.status).ok_or_else(|| unknown(detail.status))?,
                  error: detail.error,
                  output: detail.output,
                  is_evicted: detail.is_evicted,
              };
              tasks.insert(detail.readable_id, task);
          }
          Ok(Self {
              run_id: run_id.to_string(),
              status: RunStatus::from_proto(response.status)
                  .ok_or_else(|| unknown(response.status))?,
              done: response.done,
              is_evicted: response.is_evicted,
              input: response.input,
              additional_metadata: response.additional_metadata,
              tasks,
          })
      }

      /// The engine's id for this run.
      pub fn run_id(&self) -> &str {
          &self.run_id
      }

      /// The run's state as a whole.
      pub fn status(&self) -> RunStatus {
          self.status
      }

      /// Whether the engine considers the run over.
      pub fn is_done(&self) -> bool {
          self.done
      }

      /// Whether any task of the run was taken off its worker.
      pub fn is_evicted(&self) -> bool {
          self.is_evicted
      }

      /// The input the run was triggered with, as a `T`.
      ///
      /// # Errors
      ///
      /// [`Error::RunOutput`] when the engine recorded no input, or it is not
      /// a `T`.
      pub fn input<T: DeserializeOwned>(&self) -> Result<T> {
          self.decode(&self.input, "input")
      }

      /// The metadata the run was triggered with
      /// ([`RunOpts::metadata`](crate::RunOpts::metadata)), as a `T` —
      /// `serde_json::Value` for a plain map.
      ///
      /// # Errors
      ///
      /// [`Error::RunOutput`] when there was none, or it is not a `T`.
      pub fn additional_metadata<T: DeserializeOwned>(&self) -> Result<T> {
          self.decode(&self.additional_metadata, "additional metadata")
      }

      /// What the engine knows about `task`, by the name it was declared with.
      pub fn task<I, O>(&self, task: &Task<I, O>) -> Option<&TaskRunDetail> {
          self.task_by_name(task.name())
      }

      /// [`task`](RunDetails::task), by name — matched as declared first and
      /// then without regard to case, because the engine knows a task by the
      /// lowercased name it was registered under.
      pub fn task_by_name(&self, name: &str) -> Option<&TaskRunDetail> {
          self.tasks.get(name).or_else(|| {
              self.tasks
                  .values()
                  .find(|task| task.readable_id.eq_ignore_ascii_case(name))
          })
      }

      /// Every task of the run, by name, in name order.
      pub fn tasks(&self) -> impl Iterator<Item = (&str, &TaskRunDetail)> {
          self.tasks.iter().map(|(name, task)| (name.as_str(), task))
      }

      /// The output `task` produced, deserialized into the type it was
      /// declared with.
      ///
      /// # Errors
      ///
      /// [`Error::RunOutput`] when the run has no such task, the task recorded
      /// no output, or the output is not an `O`.
      pub fn output_of<I, O: DeserializeOwned>(&self, task: &Task<I, O>) -> Result<O> {
          let detail = self.task(task).ok_or_else(|| Error::RunOutput {
              run_id: self.run_id.clone(),
              reason: format!("the run has no task {:?}", task.name()),
          })?;
          let output = detail.output.as_deref().ok_or_else(|| Error::RunOutput {
              run_id: self.run_id.clone(),
              reason: format!("task {:?} recorded no output", detail.readable_id),
          })?;
          self.decode(output, &format!("the output of task {:?}", detail.readable_id))
      }

      fn decode<T: DeserializeOwned>(&self, bytes: &[u8], what: &str) -> Result<T> {
          if bytes.is_empty() {
              return Err(Error::RunOutput {
                  run_id: self.run_id.clone(),
                  reason: format!("the engine recorded no {what} for this run"),
              });
          }
          serde_json::from_slice(bytes).map_err(|error| Error::RunOutput {
              run_id: self.run_id.clone(),
              reason: format!("{what}: {error}"),
          })
      }
  }

  impl TaskRunDetail {
      /// The engine's id for this task run — what
      /// [`RunsClient::cancel`](crate::RunsClient::cancel) takes.
      pub fn id(&self) -> &str {
          &self.external_id
      }

      /// The task's declared name.
      pub fn name(&self) -> &str {
          &self.readable_id
      }

      /// This task's state.
      pub fn status(&self) -> RunStatus {
          self.status
      }

      /// What went wrong, if anything.
      pub fn error(&self) -> Option<&str> {
          self.error.as_deref()
      }

      /// Whether this task was taken off its worker.
      pub fn is_evicted(&self) -> bool {
          self.is_evicted
      }

      /// This task's output, as a `T`.
      ///
      /// # Errors
      ///
      /// [`Error::RunOutput`] when the task recorded no output or it is not a
      /// `T`.
      pub fn output<T: DeserializeOwned>(&self) -> Result<T> {
          let output = self.output.as_deref().ok_or_else(|| Error::RunOutput {
              run_id: self.external_id.clone(),
              reason: format!("task {:?} recorded no output", self.readable_id),
          })?;
          serde_json::from_slice(output).map_err(|error| Error::RunOutput {
              run_id: self.external_id.clone(),
              reason: format!("task {:?}: {error}", self.readable_id),
          })
      }
  }
  ```

- [ ] `src/error.rs`에 변형을 더한다(`RunOutput`(`:97-106`) 뒤):
  ```rust
      /// The engine reported a run status this SDK has no name for. Only an
      /// engine newer than this SDK can produce it: the statuses of
      /// `api-contracts/v1/workflows.proto` are all covered. Reported rather
      /// than rounded to a status we do know, which is what the official Go
      /// SDK does (`pkg/client/admin.go:136-137`, unknown → `QUEUED`).
      #[error("the engine reported run status {status} for run {run_id}, which this SDK does not know")]
      UnknownRunStatus {
          /// The run being asked about.
          run_id: String,
          /// The value on the wire.
          status: i32,
      },
  ```

- [ ] `src/runs/client.rs`에 `details`를 더한다:
  ```rust
      /// What the engine remembers about the run called `run_id`.
      ///
      /// Works for a run this process never triggered and for one that is
      /// still going — [`RunDetails::is_done`] says which.
      ///
      /// # Errors
      ///
      /// [`Error::InvalidArgument`] when `run_id` is blank;
      /// [`Error::UnsupportedFeature`] when the engine does not have the
      /// `GetRunDetails` RPC (answered `Unimplemented`);
      /// [`Error::UnknownRunStatus`] when it reports a status this SDK has no
      /// name for; and [`Error::Grpc`] otherwise.
      pub async fn details(&self, run_id: &str) -> Result<RunDetails> {
          if run_id.trim().is_empty() {
              return Err(Error::InvalidArgument(
                  "a run id must not be blank".to_string(),
              ));
          }
          let request = GetRunDetailsRequest {
              external_id: run_id.to_string(),
          };
          let response = retry::unary(|| {
              let mut admin = self.client.admin_grpc();
              let request = retry::timed(request.clone());
              async move { admin.get_run_details(request).await }
          })
          .await;
          let response = match response {
              Ok(response) => response,
              // Translated here rather than gated by a version call before
              // every lookup: one round trip instead of two on the happy path.
              Err(status) if status.code() == Code::Unimplemented => {
                  return Err(self.no_run_details().await);
              }
              Err(status) => return Err(status.into()),
          };
          RunDetails::from_proto(run_id, response.into_inner())
      }

      /// The error for an engine without `GetRunDetails`: the version it
      /// reports, best-effort, and the version that has the RPC.
      async fn no_run_details(&self) -> Error {
          let found = self
              .client
              .engine_version()
              .await
              .unwrap_or_else(|_| "unknown".to_string());
          Error::UnsupportedFeature {
              feature: "run details (GetRunDetails)".to_string(),
              found,
              minimum: RUN_DETAILS_MIN_ENGINE_VERSION.to_string(),
          }
      }
  ```
  (`use hatchet_proto::tonic::Code;`가 아니라 이 크레이트가 쓰는 경로인 `use tonic::Code;`인지 확인한다 — `src/retry.rs:11`이 `use tonic::{Code, Status};`이므로 그쪽이다.)

- [ ] **결론 (d)가 갈래 (1)일 때만** `src/version.rs`에 상수를 더한다(`IDEMPOTENCY_MIN_ENGINE_VERSION`(`:8-16`)과 같은 모양·같은 "실측했다"는 주석):
  ```rust
  /// The oldest engine that has the `GetRunDetails` RPC.
  ///
  /// Measured, not guessed: <TASK 0 (d)의 관찰 한 문장>. The exact version in
  /// between where it was introduced was not measured, so this names the
  /// newer, verified value.
  pub const RUN_DETAILS_MIN_ENGINE_VERSION: &str = "v0.107.0";
  ```
  그리고 `src/lib.rs:155`의 재노출에 더한다. 갈래 (2)라면 상수를 만들지 말고 `no_run_details`의 `minimum`을 `MIN_ENGINE_VERSION`으로 두고, 그 이유를 주석에 적는다.

- [ ] 재노출: `src/runs/mod.rs`에 `pub use details::{RunDetails, TaskRunDetail};`, `src/lib.rs`의 `pub use runs::{…}`에 둘을 더한다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --test runs 2>&1 | tail -5
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```

- [ ] 태스크 검사 → `git add -A`

---

### Task 4: `Error::RunCancelled` — 취소를 실패와 구분한다

**왜:** carryover `:11`의 이월 항목. 지금은 엔진이 취소한 실행이 **빈 메시지의 `Error::RunFailed`** 로 올라와 호출자가 "실패"와 "취소"를 구분할 수 없다. 이것은 단순한 모양 문제가 아니다 — 재시도 로직이 취소를 실패로 보고 다시 트리거하면, 사용자가 일부러 멈춘 일을 SDK가 되살린다. P4에서 공개 취소 API를 만들면 **우리 자신이 그 모양을 만드는 쪽**이 되므로 더는 미룰 수 없다.

**Files**
- modify: `crates/hatchet-client/src/error.rs`, `src/runs/mod.rs`, `src/worker/events.rs`
- modify: `crates/hatchet-client/src/declare/{options.rs,task.rs}`(rustdoc의 낡은 문구)
- modify: `crates/hatchet-client/tests/runs.rs`

- [ ] **Task 0의 결론 (c)를 먼저 읽는다.** 아래 `cancelled_shape`의 본문은 **결론 (c)의 관찰을 그대로 옮긴 것**이어야 한다. 기본 가정은 "`error`가 있고 그 내용이 공백뿐이다"(P1·P2의 관찰). 결론 (c)가 다른 모양(예: `error: None` + `output: None`, 또는 특정 메시지)을 밝히면 **그 모양으로 고치고 단위 테스트를 관찰마다 하나씩 둔다.** 결론 (c)가 "세 취소 원천의 모양이 다르다"면 판정은 **가장 넓은 합집합**으로 하고, 각 원천의 모양을 주석에 적는다. 결론 (a)/(c)가 "취소된 실행은 아예 이벤트를 주지 않는다"면 — 그때도 이 태스크는 그대로 한다(동시성 취소는 P1에서 이벤트가 왔다는 것이 이미 관찰돼 있다), 다만 rustdoc에 "취소된 실행이 결과를 전혀 보내지 않을 수 있으므로 `result()`에 시간 제한을 두라"를 적는다.

- [ ] **실패하는 테스트부터.** `crates/hatchet-client/tests/runs.rs`에(기존 `a_result_with_an_error_is_a_run_failure`(`:210`) 옆):
  ```rust
  /// The engine records a cancelled task with an error it never filled in.
  /// That is the only signal there is: `WorkflowRunEventType` has one value
  /// (`FINISHED`) and `StepRunResult` has no status field.
  #[tokio::test]
  async fn a_cancelled_run_is_its_own_error_not_a_failure() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let task = agent_run("agent-run");

      let (waited, run_id) = together(
          task.run(&client, &input("hatchet-rs"), RunOpts::default()),
          async {
              let run_id = subscribed_run(&engine).await;
              engine.send_run_event(finished(&run_id, vec![result("agent-run", None, Some(""))]));
              run_id
          },
      )
      .await;

      let error = waited.unwrap_err();
      let Error::RunCancelled { run_id: cancelled, tasks } = &error else {
          panic!("expected a cancellation, got {error:?}");
      };
      assert_eq!(cancelled, &run_id);
      assert_eq!(tasks, &vec!["agent-run".to_string()]);
      assert!(error.to_string().contains("cancelled"), "{error}");
  }

  /// A real failure outranks a cancellation: a run with one of each is
  /// reported as the failure, because that is the part someone has to fix.
  #[tokio::test]
  async fn a_run_with_a_real_failure_and_a_cancelled_task_is_a_failure() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let workflow = Workflow::new("pipeline")
          .task(&agent_run("fetch"))
          .task(&agent_run("report"));

      let waited = together(
          workflow.run(&client, &input("hatchet-rs"), RunOpts::default()),
          async {
              let run_id = subscribed_run(&engine).await;
              engine.send_run_event(finished(
                  &run_id,
                  vec![
                      result("fetch", None, Some("boom")),
                      result("report", None, Some("")),
                  ],
              ));
          },
      )
      .await
      .0;

      let error = waited.unwrap_err();
      let Error::RunFailed { errors, .. } = &error else {
          panic!("expected a failure, got {error:?}");
      };
      assert_eq!(errors.len(), 1, "only the task that really failed: {errors:?}");
      assert_eq!(errors[0].task_name, "fetch");
  }

  /// A skipped task is not a cancelled one: its output is the engine's
  /// `{"skipped": true}` marker and it carries no error at all.
  #[tokio::test]
  async fn a_skipped_task_does_not_make_a_run_cancelled() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let workflow = Workflow::new("pipeline")
          .task(&agent_run("fetch"))
          .task(&agent_run("report"));

      let waited = together(
          workflow.run(&client, &input("hatchet-rs"), RunOpts::default()),
          async {
              let run_id = subscribed_run(&engine).await;
              engine.send_run_event(finished(
                  &run_id,
                  vec![
                      result("fetch", Some(r#"{"pr":"1"}"#), None),
                      result("report", Some(r#"{"skipped":true}"#), None),
                  ],
              ));
          },
      )
      .await
      .0;

      let result = waited.expect("a skipped task does not fail or cancel the run");
      assert!(result.was_skipped_by_name("report"));
  }
  ```
  그리고 `src/worker/events.rs`의 `mod tests`에:
  ```rust
  /// A blank failure message is what the engine itself records for a run *it*
  /// cancelled, so the worker must never send one: a task that failed with
  /// nothing to say would otherwise be reported to every waiter as a
  /// cancellation.
  #[test]
  fn a_blank_failure_message_is_replaced_rather_than_sent() {
      let action = assigned("task-1");
      for blank in ["", "   ", "\n"] {
          let event = failed(&action, "worker-1", &TaskError::new(blank));
          assert_eq!(
              event.event_payload,
              Value::String(BLANK_FAILURE.to_string()).to_string(),
              "{blank:?}"
          );
      }
      let spoken = failed(&action, "worker-1", &TaskError::new("boom"));
      assert_eq!(spoken.event_payload, "\"boom\"");
  }
  ```
  (`assigned(..)`는 이 `mod tests`에 이미 있는 `AssignedAction` 헬퍼의 실제 이름으로 맞춘다 — 파일을 읽고 쓴다.)

- [ ] **구현 1 — `src/error.rs`.** `RunFailed`(`:88-95`) **바로 뒤**에:
  ```rust
      /// A run that was waited for was cancelled before it finished: by
      /// [`RunsClient::cancel`](crate::RunsClient::cancel), by a
      /// [`cancel_if`](crate::TaskBuilder::cancel_if) condition, by a
      /// [`Concurrency`](crate::Concurrency) limit that cancels rather than
      /// queues, or from the dashboard.
      ///
      /// Told apart from [`Error::RunFailed`] by what the engine records for a
      /// cancelled task, which is <TASK 0 (c)의 한 문장>. A run whose tasks
      /// both failed and were cancelled is reported as
      /// [`Error::RunFailed`] instead: that is the part that needs fixing.
      ///
      /// ```
      /// use hatchet_client::Error;
      ///
      /// fn report(result: Result<u32, Error>) {
      ///     match result {
      ///         Ok(count) => println!("counted {count}"),
      ///         // Not a failure: someone stopped it on purpose. Retrying
      ///         // would undo their decision.
      ///         Err(Error::RunCancelled { run_id, .. }) => println!("{run_id} was stopped"),
      ///         Err(other) => println!("failed: {other}"),
      ///     }
      /// }
      /// ```
      #[error("workflow run {run_id} was cancelled{}", cancelled(.tasks))]
      RunCancelled {
          /// The run that was cancelled.
          run_id: String,
          /// The tasks of that run the engine recorded as cancelled, as
          /// declared. Empty when the engine named none.
          tasks: Vec<String>,
      },
  ```
  그리고 `failures`(`:213-219`) 옆에:
  ```rust
  /// `" (cancelled: a, b)"`, or nothing when the engine named no tasks.
  fn cancelled(tasks: &[String]) -> String {
      if tasks.is_empty() {
          return String::new();
      }
      format!(" (cancelled: {})", tasks.join(", "))
  }
  ```
  `RunFailed`의 rustdoc(`:88-89`)에서 "취소도 여기로 온다"고 읽히는 부분이 있으면 **`Error::RunCancelled`를 가리키도록** 고친다.

- [ ] **구현 2 — `src/runs/mod.rs`의 `succeeded`(`:535-558`)를 다시 쓴다:**
  ```rust
  /// Fails if any task of the run reported an error, and tells a cancellation
  /// apart from a failure.
  ///
  /// One failed task fails the whole run, whatever the others did: a workflow
  /// whose last step could not run has not done what it was asked. A run with
  /// both a real failure and a cancelled task is reported as the failure —
  /// the cancellation is usually a consequence of it.
  fn succeeded(event: &WorkflowRunEvent) -> Result<()> {
      let mut errors: Vec<TaskFailure> = Vec::new();
      let mut cancelled: Vec<String> = Vec::new();
      for result in &event.results {
          if cancelled_shape(result) {
              cancelled.push(result.task_name.clone());
          } else if let Some(message) = result.error.as_ref() {
              errors.push(TaskFailure {
                  task_name: result.task_name.clone(),
                  message: message.clone(),
              });
          }
      }
      if !errors.is_empty() {
          return Err(Error::RunFailed {
              run_id: event.workflow_run_id.clone(),
              errors,
          });
      }
      if !cancelled.is_empty() {
          return Err(Error::RunCancelled {
              run_id: event.workflow_run_id.clone(),
              tasks: cancelled,
          });
      }
      Ok(())
  }

  /// Whether one result records a task the engine **cancelled** rather than
  /// one that failed.
  ///
  /// The result stream gives nothing else to go on: `WorkflowRunEventType` has
  /// a single value (`FINISHED` — `api-contracts/dispatcher/dispatcher.proto:419-421`)
  /// and `StepRunResult` carries no status (`:434-444`). What is left is the
  /// shape of `error`, and the engine records a cancelled task with an error
  /// it never filled in — measured on both supported engine versions for an
  /// explicit `CancelTasks`, a `cancel_if` condition and a concurrency limit
  /// (<TASK 0 (c)>).
  ///
  /// This SDK's own worker never sends a blank failure message
  /// (`worker::events::BLANK_FAILURE`), so a run of hatchet-rs tasks cannot
  /// produce this shape by failing.
  fn cancelled_shape(result: &StepRunResult) -> bool {
      result
          .error
          .as_deref()
          .is_some_and(|message| message.trim().is_empty())
  }
  ```

- [ ] **구현 3 — `src/worker/events.rs`.** `failed`(`:44-57`)가 빈 메시지를 그대로 보내지 않게 한다:
  ```rust
  /// What a failure with nothing to say is reported as.
  ///
  /// A blank message is how the *engine* records a task it cancelled, and the
  /// client side tells a cancellation from a failure by exactly that shape
  /// (`crate::runs::cancelled_shape`). A handler that fails with an empty
  /// message would otherwise be reported to every waiter as "cancelled".
  pub(crate) const BLANK_FAILURE: &str = "the task failed without a message";

  pub(crate) fn failed(
      action: &AssignedAction,
      worker_id: &str,
      error: &TaskError,
  ) -> StepActionEvent {
      let message = if error.message().trim().is_empty() {
          BLANK_FAILURE
      } else {
          error.message()
      };
      event(
          action,
          worker_id,
          StepActionEventType::StepEventTypeFailed,
          Value::String(message.to_string()).to_string(),
          (!error.is_retryable()).then_some(true),
      )
  }
  ```

- [ ] **낡은 rustdoc을 고친다.** 세 곳이 "취소가 빈 메시지의 `RunFailed`로 온다"고 적고 있다 — 지금은 거짓이다:
  - `src/declare/options.rs:71`(`Concurrency`의 문서)
  - `src/declare/options.rs:122`
  - `src/declare/task.rs:274`(`skip_if`/`cancel_if` 주변)
  각각을 `Error::RunCancelled`를 가리키게 고치고, Task 0 결론 (j)가 밝힌 "`cancel_if`가 실행 중 핸들러를 중단시키는가"를 **관찰대로** 적는다(P2가 남긴 "미실측" 문구를 지운다). 찾기:
  ```sh
  grep -rn "empty message\|RunFailed" crates/hatchet-client/src --include=*.rs | grep -v "src/error.rs\|src/runs/mod.rs"
  ```

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --test runs 2>&1 | tail -5
  cargo test -p hatchet-client --lib worker::events 2>&1 | tail -5
  cargo test -p hatchet-client --lib runs:: 2>&1 | tail -5
  ```
  **기존 테스트가 깨지는지 본다:** `a_result_with_an_error_is_a_run_failure`(`tests/runs.rs:210`)가 빈 메시지를 쓰고 있지 않은지 확인한다(쓰고 있으면 그 테스트가 고정하던 것이 바뀐 것이므로 메시지를 `"boom"`류로 바꾸고, 빈 메시지 쪽은 새 취소 테스트가 맡는다).

- [ ] 태스크 검사 → `git add -A`

---

### Task 5: `RunHandle::cancel`·`WorkflowRunHandle::cancel` — 핸들에서 바로 멈춘다

**왜:** 취소가 가장 절실한 자리가 "방금 띄운 이 실행"이고, 거기서 사용자가 들고 있는 것은 핸들이다. `client.runs().cancel([handle.id()])`를 쓸 수 있는데도 `handle.cancel()`이 필요한 이유는 **어떤 id를 넣어야 하는지 아는 것이 핸들이기 때문**이다(결론 (a)·(b)에 따라 워크플로 실행 id 하나로 되기도 하고, 작업 id들을 먼저 알아내야 하기도 하다). 그 지식을 사용자에게 떠넘기지 않는 것이 이 메서드의 값이다.

**Files**
- modify: `crates/hatchet-client/src/runs/mod.rs`
- modify: `crates/hatchet-client/tests/runs.rs`
- modify: `crates/hatchet-client/src/context.rs`(핸들을 만드는 곳이 있으면)

- [ ] **Task 0의 결론 (a)·(b)를 먼저 읽는다.** 두 갈래다.
  - **(b-직접)** 워크플로 실행 id 하나로 실행 전체가 취소된다 → `cancel()`은 `self.client.runs().cancel([self.run_id.as_str()])` 한 줄이다.
  - **(b-간접)** 작업 실행 id만 취소된다 → `cancel()`은 (1) `details(run_id)`로 작업들을 얻고 (2) **끝나지 않은**(`status`가 `Queued`/`Running`) 작업의 `id()`들을 모아 (3) `runs().cancel(ids)`를 부른다. 작업이 하나도 남아 있지 않으면 부르지 않고 `Ok(())`. 이 갈래에서는 **`GetRunDetails`가 필요하므로** 결론 (d)의 게이트가 `cancel()`에도 걸린다 → rustdoc의 `# Errors`에 `UnsupportedFeature`를 적고, README "Known limitations"에 "v0.80.0에서는 핸들 취소가 작업 실행 id를 직접 넘기는 `runs().cancel`로만 된다"를 적는다.
  - 어느 갈래든 **단일 작업 실행에서는 두 id가 같다**(MVP가 실측: `scheduling.rs:41-44`) → `RunHandle`(단독 작업)은 (b-직접)으로 충분할 가능성이 높다. 결론 (a)가 그것을 확인하면 `RunHandle::cancel`은 직접, `WorkflowRunHandle::cancel`만 간접으로 갈 수 있다. **그때는 두 메서드의 rustdoc에 그 차이를 적는다.**

- [ ] **먼저 핸들이 `Client`를 들게 바꾼다**(「Corrections」 5번). `src/runs/mod.rs`:
  ```rust
  #[must_use = "a run handle waits for nothing until `result` is awaited"]
  pub struct RunHandle<O> {
      run_id: String,
      task_name: String,
      client: Client,
      _output: PhantomData<fn() -> O>,
  }
  ```
  - `Clone` 구현(`:316-325`)의 `listener` 줄을 `client: self.client.clone(),`으로.
  - `result()`(`:388-391`)를 `let event = self.client.run_listener().wait(self.run_id.clone()).await?;`로.
  - `WorkflowRunHandle`(`:405-408`)도 같게(`listener` → `client`), `result()`(`:437-444`)도 같게.
  - 핸들을 만드는 네 곳(`:68-74`, `:196-204`, `:220-228`, `:284-291`)의 `listener: client.runs().clone()`을 `client: client.clone()`으로. 다른 곳에서도 만드는지 확인:
    ```sh
    grep -rn "RunHandle {\|WorkflowRunHandle {" crates/hatchet-client/src
    ```
  - **rustdoc 세 곳을 고친다** — 지금 "핸들은 `Client`를 살려 두지 않는다"고 적혀 있다: `:300-305`(`RunHandle` 타입 문서), `:357-361`(`result`), `:400-402`(`WorkflowRunHandle`). 새 문장은 사실대로: 핸들은 클라이언트의 복제를 들고 있으므로 **핸들이 살아 있는 동안 구독을 열 수 있고**, 그래서 마지막 `Client`를 놓친 뒤 `result()`가 `ResultStream`으로 실패하던 함정이 없다. (`Client`는 `Arc` 하나이므로 비용은 그대로다.)
  - 확인: 순환 참조가 생기지 않는다는 것을 주석 한 줄로 남긴다 — `RunListener`의 `Shared`는 `Client`를 들지 않는다(`src/client.rs:65-67`).

- [ ] **실패하는 테스트부터.** `crates/hatchet-client/tests/runs.rs`에:
  ```rust
  #[tokio::test]
  async fn a_handle_cancels_its_own_run() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let task = agent_run("agent-run");
      let handle = task
          .run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
          .await
          .expect("the trigger succeeds");
      let run_id = handle.id().to_string();

      // (b-간접) 갈래에서는 여기에
      // engine.set_run_details(&run_id, …RUNNING 작업 하나…);
      // 를 먼저 꽂아야 한다 — Task 0 결론 (b)를 보고 맞춘다.

      tokio::time::timeout(NEVER, handle.cancel())
          .await
          .expect("cancel answers")
          .expect("the mock engine accepts it");

      let requests = engine.requests_to::<v1::CancelTasksRequest>("CancelTasks");
      assert_eq!(requests.len(), 1);
      // (b-직접): the run id itself. (b-간접): the task run ids from details.
      assert!(
          requests[0].external_ids.contains(&run_id) || !requests[0].external_ids.is_empty(),
          "{:?}",
          requests[0].external_ids
      );
  }

  /// A handle keeps its client alive, so a run started from a client that is
  /// then dropped can still be waited for. This is the behaviour change of
  /// P4: before, the wait failed with `ResultStream`.
  #[tokio::test]
  async fn a_handle_can_still_wait_after_its_client_is_dropped() {
      let engine = MockEngine::start().await;
      let task = agent_run("agent-run");
      let handle = {
          let client = client_for(&engine);
          task.run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
              .await
              .expect("the trigger succeeds")
      };

      let (waited, _) = together(handle.result(), async {
          let run_id = subscribed_run(&engine).await;
          engine.send_run_event(produced(&run_id, "agent-run", r#"{"pr":"42"}"#));
      })
      .await;

      assert_eq!(waited.unwrap(), Out { pr: Some("42".to_string()) });
  }
  ```

- [ ] **구현.** `src/runs/mod.rs`의 `impl<O> RunHandle<O>`(`:336-342`)에:
  ```rust
      /// Stops this run.
      ///
      /// <!-- TASK 0 (a)/(b): say what this cancels — the whole run, or the
      /// tasks of it that have not finished — and which ids go out. -->
      ///
      /// Cancelling a run that is already over is not an error: the engine
      /// simply says it cancelled nothing, and this logs that at warn level
      /// rather than failing, because "already finished" and "never existed"
      /// look the same on the wire.
      ///
      /// The run's own handler sees the cancellation as
      /// [`Context::cancelled`](crate::Context::cancelled); a waiter sees
      /// [`Error::RunCancelled`].
      ///
      /// # Errors
      ///
      /// [`Error::Grpc`] when the call fails.
      pub async fn cancel(&self) -> Result<()> {
          cancel_run(&self.client, &self.run_id).await
      }
  ```
  같은 메서드를 `impl WorkflowRunHandle`(`:418-422`)에도 둔다. 공통 본문은 파일 아래의 자유 함수로:
  ```rust
  /// Cancels the run called `run_id`, whatever kind of handle asked.
  ///
  /// Kept in one place so both handles cancel the same way — and so the shape
  /// Task 0 measured is written down once.
  async fn cancel_run(client: &Client, run_id: &str) -> Result<()> {
      let cancelled = client.runs().cancel([run_id]).await?;
      if cancelled.is_empty() {
          tracing::warn!(
              run_id,
              "the engine cancelled nothing for this run; it may already be over",
          );
      }
      Ok(())
  }
  ```
  **(b-간접) 갈래라면** 이 함수가 대신 이렇게 된다:
  ```rust
  async fn cancel_run(client: &Client, run_id: &str) -> Result<()> {
      // `CancelTasks` takes task run ids, so the run's tasks have to be looked
      // up first (measured in P4 Task 0: a workflow run id cancels nothing).
      let details = client.runs().details(run_id).await?;
      let unfinished: Vec<&str> = details
          .tasks()
          .filter(|(_, task)| matches!(task.status(), RunStatus::Queued | RunStatus::Running))
          .map(|(_, task)| task.id())
          .collect();
      if unfinished.is_empty() {
          tracing::warn!(run_id, "nothing of this run is still running; not cancelling");
          return Ok(());
      }
      let cancelled = client.runs().cancel(unfinished).await?;
      if cancelled.is_empty() {
          tracing::warn!(run_id, "the engine cancelled nothing for this run");
      }
      Ok(())
  }
  ```

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --test runs 2>&1 | tail -5
  cargo test -p hatchet-client --test context 2>&1 | tail -5
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```

- [ ] 태스크 검사 → `git add -A`

---

### Task 6: `WorkerBuilder::stream_error_drain` — 치명적 스트림 오류에서 일을 버리지 않는다 (합격 기준 3)

**왜:** carryover `:6`의 이월 항목. 지금은 Fatal 분류 **전체**(`NotFound`·`Unimplemented`·`InvalidArgument`·`FailedPrecondition` 포함)에서 진행 중 작업을 **보고 없이 버린다**(`worker/mod.rs:356-364`의 `abort_all`). 그런데 그 여섯 코드 중 넷은 **연결이 멀쩡한데도** 나올 수 있다(엔진이 이 워커를 잊었다, 요청 하나가 잘못됐다, RPC가 없다) — 그런 상황에서도 **보고는 갈 수 있다.** 인증 계열만 "무엇을 보내도 거절된다"는 것이 확실하다. 그래서 바꾸는 것은 **분류가 아니라 종료 방식**이다(분류표는 Go와 같게 유지). 정상 종료가 이미 하는 일(`Unsubscribe` → heartbeat 유지 → 드레인)을 그대로 쓰므로 새 기계가 필요 없다.

**Files**
- modify: `crates/hatchet-client/src/worker/mod.rs`
- modify: `crates/hatchet-client/tests/worker.rs`

- [ ] **실패하는 테스트부터** (합격 기준 3). `crates/hatchet-client/tests/worker.rs`의 `an_unauthenticated_stream_ends_the_worker_with_that_error`(`:540-562`) 뒤에 — 본보기는 `graceful_shutdown_unsubscribes_then_waits_for_in_flight_runs`(`:697-`):
  ```rust
  /// An `InvalidArgument` on the action stream is fatal — reconnecting cannot
  /// fix it — but the connection still works, so the runs in flight get to
  /// report before the worker gives up. The Go SDK drops them; this is a
  /// deliberate difference (see the README).
  #[tokio::test]
  async fn a_non_auth_fatal_stream_error_lets_the_runs_in_flight_report() {
      let engine = MockEngine::start().await;
      let gate = Arc::new(Semaphore::new(0));
      let g = gate.clone();
      let gated = TaskBuilder::<Value, Value>::new("gated").handler(move |_ctx, _input| {
          let g = g.clone();
          async move {
              g.acquire().await.unwrap().forget();
              Ok(json!("done"))
          }
      });
      let worker = client_for(&engine)
          .worker("w")
          .register(&gated)
          .build()
          .await
          .unwrap();
      let running = running(&engine, worker).await;
      engine.push_action(start("in-flight", "dev_gated:gated", json!({})));
      wait_for_event(
          &engine,
          "in-flight",
          StepActionEventType::StepEventTypeStarted,
      )
      .await;

      engine.disconnect_listeners_with(Status::invalid_argument("the engine forgot this worker"));

      // The worker unsubscribes at once and then waits, exactly like a
      // graceful shutdown.
      engine.wait_for_calls("Unsubscribe", 1).await;
      assert!(
          !running.is_finished(),
          "the worker must wait for the run in flight"
      );
      gate.add_permits(1);

      let error = stopped(running).await.unwrap_err();
      assert!(
          matches!(&error, Error::Grpc(status) if status.code() == Code::InvalidArgument),
          "{error:?}"
      );
      assert!(
          has(
              &engine,
              "in-flight",
              StepActionEventType::StepEventTypeCompleted
          ),
          "the run reported its outcome before the worker exited"
      );
  }

  /// The other side of the same policy: nothing can be reported over a
  /// connection that refuses this worker's credentials, so the runs are
  /// dropped and no `Unsubscribe` is attempted. (This is what
  /// `an_unauthenticated_stream_ends_the_worker_with_that_error` fixes for
  /// `Unauthenticated`; `PermissionDenied` is the same class.)
  #[tokio::test]
  async fn a_permission_denied_stream_drops_the_runs_in_flight() {
      let engine = MockEngine::start().await;
      let gate = Arc::new(Semaphore::new(0));
      let g = gate.clone();
      let gated = TaskBuilder::<Value, Value>::new("gated").handler(move |_ctx, _input| {
          let g = g.clone();
          async move {
              g.acquire().await.unwrap().forget();
              Ok(json!("done"))
          }
      });
      let worker = client_for(&engine)
          .worker("w")
          .register(&gated)
          .build()
          .await
          .unwrap();
      let running = running(&engine, worker).await;
      engine.push_action(start("in-flight", "dev_gated:gated", json!({})));
      wait_for_event(
          &engine,
          "in-flight",
          StepActionEventType::StepEventTypeStarted,
      )
      .await;

      engine.disconnect_listeners_with(Status::permission_denied("no"));

      let error = stopped(running).await.unwrap_err();
      assert!(
          matches!(&error, Error::Grpc(status) if status.code() == Code::PermissionDenied),
          "{error:?}"
      );
      assert!(
          engine.calls_to("Unsubscribe").is_empty(),
          "no unsubscribe when the credentials are the problem"
      );
      assert!(
          !has(
              &engine,
              "in-flight",
              StepActionEventType::StepEventTypeCompleted
          ),
          "the run was dropped, not drained"
      );
      // The handler is still parked; releasing it must not report anything
      // either, because its task was dropped.
      gate.add_permits(1);
  }

  /// A drain of zero is the old behaviour, for anyone who wants it back: the
  /// runs are asked to stop at once rather than waited for.
  #[tokio::test(start_paused = true)]
  async fn a_zero_drain_does_not_wait_for_the_runs_in_flight() {
      let _pin = hatchet_testkit::pin_paused_clock();
      let engine = MockEngine::start().await;
      let (entered, mut entries) = tokio::sync::mpsc::unbounded_channel::<()>();
      let parked = TaskBuilder::<Value, Value>::new("parked").handler(move |ctx: Context, _input| {
          let entered = entered.clone();
          async move {
              let _ = entered.send(());
              ctx.cancelled().await;
              Err(hatchet_client::TaskError::non_retryable("asked to stop"))
          }
      });
      let worker = client_for(&engine)
          .worker("w")
          .register(&parked)
          .stream_error_drain(Duration::ZERO)
          .build()
          .await
          .unwrap();
      let running = running(&engine, worker).await;
      engine.push_action(start("in-flight", "dev_parked:parked", json!({})));
      entries.recv().await.expect("the handler starts");

      engine.disconnect_listeners_with(Status::not_found("unknown worker"));

      let error = stopped(running).await.unwrap_err();
      assert!(
          matches!(&error, Error::Grpc(status) if status.code() == Code::NotFound),
          "{error:?}"
      );
  }
  ```
  **주의:** `stopped(running)`·`running(&engine, worker)`·`has(..)`·`start(..)`·`wait_for_event(..)`는 그 파일에 이미 있는 헬퍼다. `Semaphore`·`Arc`·`Duration`·`Context` import가 그 파일에 이미 있는지 보고 없으면 더한다.

- [ ] 돌려서 실패를 본다:
  ```sh
  cargo test -p hatchet-client --test worker 2>&1 | tail -15
  ```
  → `no method named 'stream_error_drain'`, 그리고 드레인 테스트가 "Unsubscribe가 오지 않는다"로 실패한다.

- [ ] **구현.** `src/worker/mod.rs`:
  - 상수를 더한다(`DEFAULT_SHUTDOWN_GRACE`(`:37-38`) 뒤):
    ```rust
    /// How long a worker whose action stream failed fatally waits for the runs
    /// in flight to report, unless it says otherwise.
    ///
    /// The same 30 seconds as [`DEFAULT_SHUTDOWN_GRACE`], for the same reason:
    /// it is the drain of a graceful shutdown, reached by another route.
    const DEFAULT_STREAM_ERROR_DRAIN: Duration = Duration::from_secs(30);
    ```
  - `WorkerBuilder`에 필드 `stream_error_drain: Duration`(초기값 `DEFAULT_STREAM_ERROR_DRAIN`), `Debug`(`:85-95`)에 `.field("stream_error_drain", &self.stream_error_drain)`, 빌더 메서드(`shutdown_grace`(`:135-139`) 뒤):
    ```rust
    /// How long [`Worker::run`] waits for the runs in flight when the engine
    /// ends the action stream in a way reconnecting cannot fix. Defaults to 30
    /// seconds.
    ///
    /// Two cases are deliberately different. When the engine refuses this
    /// worker's credentials (`Unauthenticated` or `PermissionDenied`) nothing
    /// could be reported over that connection anyway, so the runs are dropped
    /// at once and this timeout is not used. For every other fatal end —
    /// `InvalidArgument`, `FailedPrecondition`, `NotFound`, `Unimplemented`,
    /// or too many unclassified failures in a row — the connection still
    /// works: the worker unsubscribes, keeps heartbeating, and gives the runs
    /// in flight up to this long to report before it exits with the error.
    ///
    /// [`Duration::ZERO`] asks the runs to stop straight away, which is close
    /// to what the official Go SDK does (it never drains here).
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # async fn example(client: hatchet_client::Client) -> hatchet_client::Result<()> {
    /// # let task = hatchet_client::TaskBuilder::<(), ()>::new("t")
    /// #     .handler(|_ctx, _input| async { Ok(()) });
    /// let worker = client
    ///     .worker("mac-studio-1")
    ///     .register(&task)
    ///     .stream_error_drain(Duration::from_secs(120))
    ///     .build()
    ///     .await?;
    /// # let _ = worker;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use = "this returns the builder to carry on from"]
    pub fn stream_error_drain(mut self, timeout: Duration) -> Self {
        self.stream_error_drain = timeout;
        self
    }
    ```
  - `build`(`:215-222`)가 그 값을 `Worker`에 싣는다; `Worker`에 같은 이름의 필드와 `Debug`(`:279-289`) 항목을 더한다.
  - **정책은 `Worker::run`(`:346-365`) 한 곳이다:**
    ```rust
    let result = match outcome {
        Ok(()) => {
            tracing::info!(worker_id = %self.id, "the worker is shutting down");
            self.unsubscribe().await;
            // Heartbeating right through the drain is deliberate: a worker
            // that goes quiet while it finishes its last runs looks dead
            // to the engine, which would hand those runs to someone else.
            self.runner.drain(self.grace).await;
            Ok(())
        }
        Err(error) => {
            if refuses_this_worker(&error) {
                // Nothing this worker says will be accepted over that
                // connection, so there is nothing to drain for.
                tracing::error!(
                    worker_id = %self.id,
                    %error,
                    runs = self.runner.in_flight(),
                    "the engine refused this worker's credentials; dropping the runs in flight",
                );
                self.runner.abort_all().await;
            } else {
                // The stream is done for, but the connection is not: the
                // runs in flight can still report, and dropping work that
                // could have been reported is the more expensive mistake.
                tracing::error!(
                    worker_id = %self.id,
                    %error,
                    runs = self.runner.in_flight(),
                    drain = ?self.stream_error_drain,
                    "the worker's action stream ended for good; draining the runs in flight",
                );
                self.unsubscribe().await;
                self.runner.drain(self.stream_error_drain).await;
            }
            Err(error)
        }
    };
    ```
    그리고 파일 아래에:
    ```rust
    /// Whether an error that ended the action stream means the engine will not
    /// accept anything else from this worker.
    ///
    /// Only the credential codes qualify. Every other fatal end — a bad
    /// request, a worker the engine has forgotten, a missing RPC, or a run of
    /// unclassified failures — leaves a connection that can still carry the
    /// reports of the runs in flight. The *classification* of stream errors is
    /// unchanged and still matches the official Go SDK
    /// (`pkg/client/retry/stream.go:77-79`); what differs is what happens
    /// afterwards.
    fn refuses_this_worker(error: &Error) -> bool {
        matches!(
            error,
            Error::Grpc(status)
                if matches!(
                    status.code(),
                    Status::code_placeholder /* Code::Unauthenticated | Code::PermissionDenied */
                )
        )
    }
    ```
    **위 자리표시자를 실제 코드로 쓴다** — `use tonic::Code;`를 더하고 `Code::Unauthenticated | Code::PermissionDenied`로. (`worker/mod.rs`는 지금 `tonic::{Request, Status}`만 들여온다 — `Code`를 더한다.)
  - `Worker::run`의 rustdoc(`:305-326`)에서 "A fatal stream error drops the runs in flight instead"를 **새 정책대로** 다시 쓴다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --test worker 2>&1 | tail -8
  ```
  기존 `an_unauthenticated_stream_ends_the_worker_with_that_error`가 **그대로 통과해야 한다**(인증 계열은 정책이 바뀌지 않았다). 깨지면 판정 함수가 너무 넓다.

- [ ] 분류표가 바뀌지 않았음을 확인한다(설계 §5.4와 Go와의 일치):
  ```sh
  cargo test -p hatchet-client --lib retry:: 2>&1 | tail -5
  ```
  → `src/retry.rs:198-223`의 표 테스트가 **수정 없이** 통과해야 한다. 수정했다면 이 태스크의 범위를 넘은 것이다.

- [ ] 태스크 검사 → `git add -A`

---

### Task 7: 통합 테스트 — 합격 기준 4·5·6, 원시 호출 교체, 이월 측정의 회귀 테스트 (**Docker 필요**)

**왜:** 목 서버는 "SDK가 무엇을 보내는가"만 고정한다. **취소가 실제로 핸들러를 멈추는가, 재실행이 정말 다시 도는가, 조회가 실제 출력을 주는가**는 실제 엔진에서만 알 수 있고, P4의 이월 항목 셋도 실제 엔진의 관찰을 문서에 적는 일이다. 그리고 밀레스톤이 명시적으로 요구한다: **MVP가 원시 `CancelTasks`로 하던 것을 공개 API로 바꾼다**(`:363`).

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/run_control.rs`
- modify: `crates/hatchet-integration-tests/tests/engine.rs`(모듈 선언), `…/tests/engine/scheduling.rs`(원시 호출 교체), `…/tests/engine/lifecycle.rs`(기본 제한 시간·`release_slot`)

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **Task 0의 결론 (a)–(f), (h), (i)를 다시 읽고 이 태스크의 테스트 넷을 그에 맞춰 쓴다.** 특히 (c)가 "취소된 실행이 FINISHED를 보낸다"인지 아닌지가 기준 4의 단언을 정한다(「Corrections」 16번).

- [ ] `tests/engine.rs`에 모듈을 더한다(알파벳 순서: `rate_limits` 뒤, `scheduling` 앞):
  ```rust
  #[path = "engine/run_control.rs"]
  mod run_control;
  ```

- [ ] **기준 4 — 공개 API로 취소한다.** `tests/engine/run_control.rs`를 만든다:
  ```rust
  //! Run control against a real engine: cancelling, replaying and asking what
  //! happened (P4 criteria 4, 5 and 6).
  //!
  //! How these tests avoid guessing:
  //!
  //! - what the handler saw is reported through an mpsc channel of the test's
  //!   own, never inferred from timing;
  //! - every per-run fact is paired with the run id that produced it;
  //! - every negative claim ("it was not cancelled") sits beside a control
  //!   that must have been observable in the same window;
  //! - every await is bounded by `harness::within`/`within_for`.

  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;

  use hatchet_client::{Context, Error, RunOpts, RunStatus, TaskBuilder, TaskError, Workflow};
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Job {
      label: String,
  }

  #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
  struct Done {
      ok: bool,
  }

  /// How long a handler waits to be cancelled before it decides nobody is
  /// coming. Long enough that reaching the end is a real failure rather than a
  /// slow engine, short enough that such a failure is not a hang.
  const PATIENCE: Duration = Duration::from_secs(40);

  /// The window a run is given to start on either engine version. v0.80.0 can
  /// take a dozen seconds to place a run's first task.
  const START: Duration = Duration::from_secs(60);

  /// Criterion 4: `RunHandle::cancel` reaches the handler as
  /// `Context::cancelled`, and a waiter is told the run was **cancelled**
  /// rather than that it failed.
  ///
  /// The control is in the same workflow: a sibling run that nobody cancels
  /// must finish in the same window, so "the handler stopped" cannot be a slow
  /// engine and "no result arrived" cannot be a broken subscription.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn cancelling_a_run_from_its_handle_stops_the_handler_and_is_not_a_failure() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("cancel-handle");
      let client = engine.client(&namespace);

      let (started, mut starts) = mpsc::unbounded_channel::<String>();
      let (observed, mut observations) = mpsc::unbounded_channel::<String>();
      let hold = TaskBuilder::<Job, Done>::new("hold")
          // Comfortably longer than the handler's own patience, so what ends
          // this run is the cancellation and not the engine's timeout.
          .execution_timeout(Duration::from_secs(120))
          .handler(move |ctx: Context, input: Job| {
              let started = started.clone();
              let observed = observed.clone();
              async move {
                  let _ = started.send(input.label.clone());
                  tokio::select! {
                      () = ctx.cancelled() => {
                          let _ = observed.send(input.label.clone());
                          Err(TaskError::non_retryable("asked to stop"))
                      }
                      () = tokio::time::sleep(PATIENCE) => Ok(Done { ok: true }),
                  }
              }
          });

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&hold)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // The control goes first so it cannot be blamed on the cancellation.
      let control = harness::within(
          "triggering the control run",
          hold.run_no_wait(
              &client,
              &Job { label: "control".to_string() },
              RunOpts::default(),
          ),
      )
      .await
      .expect("the trigger succeeds");
      let target = harness::within(
          "triggering the run to cancel",
          hold.run_no_wait(
              &client,
              &Job { label: "target".to_string() },
              RunOpts::default(),
          ),
      )
      .await
      .expect("the trigger succeeds");

      // Both handlers are in their `select!` before anything is cancelled.
      let mut seen = Vec::new();
      while seen.len() < 2 {
          let label = harness::within_for("both handlers starting", START, starts.recv())
              .await
              .expect("the handler reports");
          seen.push(label);
      }
      seen.sort();
      assert_eq!(seen, vec!["control".to_string(), "target".to_string()]);

      harness::within("cancelling the target run", target.cancel())
          .await
          .expect("cancel succeeds");

      let cancelled = harness::within_for(
          "the target handler noticing the cancellation",
          Duration::from_secs(30),
          observations.recv(),
      )
      .await
      .expect("the handler observes ctx.cancelled()");
      assert_eq!(cancelled, "target", "only the cancelled run was signalled");

      // TASK 0 (c): if a cancelled run does send a FINISHED event, the waiter
      // must be told it was cancelled. If it sends nothing, replace this block
      // with a bounded silence assertion *and* keep the control below.
      let error = harness::within_for(
          "the waiter being told about the cancellation",
          Duration::from_secs(30),
          target.result(),
      )
      .await
      .expect_err("a cancelled run does not produce output");
      let Error::RunCancelled { run_id, tasks } = &error else {
          panic!("expected a cancellation, got {error:?}");
      };
      assert_eq!(run_id, target.id(), "the error names the run that was cancelled");
      assert!(
          tasks.is_empty() || tasks.iter().any(|task| task == "hold"),
          "{tasks:?}"
      );

      // The control: same window, same worker, not cancelled, finishes.
      let finished = harness::within_for("the control run finishing", PATIENCE * 2, control.result())
          .await
          .expect("the control run is unaffected");
      assert_eq!(finished, Done { ok: true });

      running.stop().await;
  }
  ```

- [ ] 두 버전에서 돌린다:
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored run_control::cancelling --test-threads=1 --nocapture 2>&1 | tail -20
  HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored run_control::cancelling --test-threads=1 --nocapture 2>&1 | tail -20
  ```

- [ ] **기준 5 — 재실행.** 같은 파일에:
  ```rust
  /// Criterion 5: a failed run, replayed, runs again and succeeds.
  ///
  /// The handler fails on its first attempt and succeeds afterwards, counted
  /// in this process rather than keyed on the run id — TASK 0 (f) measured
  /// whether a replay keeps the id, and the test must not depend on that.
  /// Retries are left at zero, so the first failure is final until the replay.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn a_failed_run_can_be_replayed_and_then_succeeds() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("replay");
      let client = engine.client(&namespace);

      let attempts = Arc::new(AtomicUsize::new(0));
      let (reported, mut reports) = mpsc::unbounded_channel::<usize>();
      let flaky = {
          let attempts = Arc::clone(&attempts);
          TaskBuilder::<Job, Done>::new("flaky").handler(move |_ctx, _input: Job| {
              let attempts = Arc::clone(&attempts);
              let reported = reported.clone();
              async move {
                  let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                  let _ = reported.send(attempt);
                  if attempt == 0 {
                      Err(TaskError::non_retryable("the first attempt always fails"))
                  } else {
                      Ok(Done { ok: true })
                  }
              }
          })
      };

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .register(&flaky)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let handle = harness::within(
          "triggering the run",
          flaky.run_no_wait(&client, &Job { label: "replay".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      assert_eq!(
          harness::within_for("the first attempt", START, reports.recv())
              .await
              .expect("the handler reports"),
          0
      );
      let failed = harness::within_for("the run failing", START, handle.result())
          .await
          .expect_err("the first attempt fails");
      assert!(matches!(failed, Error::RunFailed { .. }), "{failed:?}");

      let replayed = harness::within("replaying the run", client.runs().replay([handle.id()]))
          .await
          .expect("replay succeeds");
      // TASK 0 (f): what the engine answers with. Recorded rather than
      // asserted blindly.
      eprintln!("replayed_tasks = {replayed:?}");

      // The proof is the handler running a second time and succeeding.
      assert_eq!(
          harness::within_for("the replayed attempt", START, reports.recv())
              .await
              .expect("the handler reports again"),
          1
      );
      match harness::within_for("the replayed run's result", START, handle.result()).await {
          Ok(done) => assert_eq!(done, Done { ok: true }),
          // TASK 0 (f): a replay that gets a new id leaves the old handle
          // pointing at the failed attempt. Record which it was.
          Err(error) => eprintln!("the original handle still reports: {error:?}"),
      }

      running.stop().await;
  }
  ```

- [ ] **기준 6 — 조회(+ 게이트 테스트).** 같은 파일에, `idempotency.rs:60-71`의 버전 게이트 관례를 그대로:
  ```rust
  /// Criterion 6: `details` of a finished two-task run reports it as done and
  /// completed, with each task's output.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn details_of_a_finished_run_reports_its_status_and_outputs() {
      let engine = harness::engine().await;
      // TASK 0 (d): drop this gate if v0.80.0 has the RPC.
      if engine.version() != "v0.107.0" {
          eprintln!(
              "skipped on {}: GetRunDetails is not there, see \
               details_is_refused_on_an_engine_without_the_rpc",
              engine.version()
          );
          return;
      }
      let namespace = harness::namespace("details");
      let client = engine.client(&namespace);

      let lead = TaskBuilder::<Job, Done>::new("lead")
          .handler(|_ctx, _input: Job| async { Ok(Done { ok: true }) });
      let tail = TaskBuilder::<Job, Done>::new("tail")
          .handler(|_ctx, _input: Job| async { Ok(Done { ok: true }) })
          .parent(&lead);
      let workflow = Workflow::new("two-tasks").task(&lead).task(&tail);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let handle = harness::within(
          "triggering the run",
          workflow.run_no_wait(
              &client,
              &Job { label: "details".to_string() },
              RunOpts::default().metadata("customer", "acme"),
          ),
      )
      .await
      .expect("the trigger succeeds");
      harness::within_for("the run finishing", START, handle.result())
          .await
          .expect("both tasks succeed");

      let details = harness::within("asking for the run's details", client.runs().details(handle.id()))
          .await
          .expect("the engine answers");

      assert_eq!(details.run_id(), handle.id());
      assert!(details.is_done(), "{details:?}");
      assert_eq!(details.status(), RunStatus::Completed);
      assert_eq!(
          details.input::<Job>().expect("the input is recorded").label,
          "details"
      );
      assert_eq!(
          details.output_of(&lead).expect("the lead task's output"),
          Done { ok: true }
      );
      assert_eq!(
          details.output_of(&tail).expect("the tail task's output"),
          Done { ok: true }
      );
      let named: Vec<&str> = details.tasks().map(|(name, _)| name).collect();
      assert_eq!(named, vec!["lead", "tail"], "both tasks, by declared name");
      assert!(!details.is_evicted());
      // Recorded rather than asserted: the metadata round-trip is the engine's
      // business, and TASK 0 (d) says what it actually returns.
      eprintln!(
          "additional_metadata = {:?}",
          details.additional_metadata::<serde_json::Value>()
      );

      running.stop().await;
  }

  /// The other half of criterion 6: on an engine without the RPC, the SDK says
  /// so and names the version that has it, rather than surfacing a bare
  /// `Unimplemented`.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn details_is_refused_on_an_engine_without_the_rpc() {
      let engine = harness::engine().await;
      if engine.version() == "v0.107.0" {
          eprintln!("skipped on v0.107.0: the RPC is there, see the other test");
          return;
      }
      let namespace = harness::namespace("details-gate");
      let client = engine.client(&namespace);

      let error = harness::within(
          "asking an old engine for run details",
          client.runs().details("00000000-0000-0000-0000-000000000000"),
      )
      .await
      .expect_err("an engine without the RPC cannot answer");
      let Error::UnsupportedFeature { feature, found, .. } = &error else {
          panic!("{error:?}")
      };
      assert!(feature.contains("run details"), "{feature}");
      assert_eq!(found, engine.version());
  }
  ```
  **Task 0 결론 (d)가 "v0.80.0에도 있다"면** 두 번째 테스트를 **지우지 말고** 뒤집는다: `details`가 두 버전에서 답한다는 것을 고정하는 테스트로 바꾸고(게이트 불필요), 그 사실을 보고서와 밀레스톤 문단에 적는다. 공통 규칙이 금지하는 것은 "버전 전용 기능에 게이트 테스트가 없는 것"이지, 없는 게이트를 만드는 것이 아니다.

- [ ] **필터 취소(결론 (e)가 지원한다고 밝힌 경우에만).** 같은 파일에:
  ```rust
  /// `cancel_matching` hits the run tagged with the metadata and leaves its
  /// untagged twin alone. Only run when TASK 0 (e) found an encoding the
  /// engine matches; otherwise this test does not exist and the README's
  /// "Known limitations" says why.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn cancel_matching_hits_the_tagged_run_and_spares_the_control() {
      // Structure: one long-running task; two runs, one with
      // `.metadata("run", namespace)` and one without; `cancel_matching` with
      // `TasksFilter::since(<just before the trigger>)` plus that metadata
      // pair; then assert the tagged handler was signalled, the untagged one
      // finished, and the answer names only the tagged run's task.
      // `since` is taken *before* the first trigger, so the window cannot
      // exclude either run — the metadata is what discriminates.
  }
  ```
  **구현자는 위 주석을 실제 테스트로 채운다**(위의 기준 4 테스트를 복사해 두 실행 중 하나에만 메타데이터를 달면 된다). 네임스페이스가 메타데이터 값이므로 엔진을 공유하는 다른 테스트의 실행을 건드리지 않는다 — **그 점이 이 테스트가 안전한 이유**이고, 값에 네임스페이스를 넣지 않으면 다른 테스트의 실행을 취소할 수 있다.

- [ ] **MVP의 원시 호출을 공개 API로 바꾼다**(밀레스톤 `:363`). `tests/engine/scheduling.rs`:
  - `a_cancelled_run_signals_its_handler`(`:52-136`)의 취소 지점(`:119-129`)을:
    ```rust
    let cancelled = harness::within(
        "cancelling the task run",
        client.runs().cancel([task_run_id.as_str()]),
    )
    .await
    .expect("cancel succeeds");
    assert_eq!(
        cancelled,
        vec![task_run_id.clone()],
        "the engine answers with the task it cancelled"
    );
    ```
  - `cancel_tasks` 헬퍼(`:138-165`)를 **지운다**, 그리고 쓰지 않게 된 import를 지운다: `hatchet_proto::v1::{CancelTasksRequest, admin_service_client::AdminServiceClient}`, `tonic::{Request, transport::Channel}`, 그리고 `Client`가 그 파일의 다른 곳에서 쓰이지 않으면 그것도.
  - 테스트 머리말의 "The SDK has no public cancellation API — out of scope for the MVP — so the call goes out over the generated client"(`:49-51`)를 **지우고**, 대신 "취소하는 id는 작업 실행의 external id다"라는 사실만 남긴다(그 사실은 여전히 중요하다 — 결론 (a)를 근거로 한 줄 적는다).
  - 확인:
    ```sh
    grep -rn "AdminServiceClient\|CancelTasksRequest" crates/hatchet-integration-tests/tests/engine/scheduling.rs
    cargo clippy -p hatchet-integration-tests --all-targets --locked -- -D warnings 2>&1 | tail -5
    ```
    → 첫 명령이 아무것도 내놓지 않아야 한다(`declaration.rs`의 원시 사용은 그대로 둔다 — 그쪽은 등록 와이어를 보는 테스트다).

- [ ] **이월 — 실효 기본 실행 제한 시간의 회귀 테스트**(결론 (h)). `tests/engine/lifecycle.rs`의 `a_task_without_an_execution_timeout_runs` 옆에 **결론 (h)가 유한한 기본값을 밝힌 경우에만** 하나 더한다:
  ```rust
  /// The engine's own limit for a task that declares no `execution_timeout`,
  /// as measured in P4 Task 0: <숫자>. The run is given a little more than
  /// that and must be cut off, which the handler sees as a cancellation.
  ///
  /// Kept short deliberately: this is the one test that pays the measured
  /// default in wall-clock time, so it must not be a minute longer than the
  /// proof needs.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[ignore = "needs Docker"]
  async fn a_task_without_an_execution_timeout_is_cut_off_at_the_engines_default() {
      // Structure: a handler that reports when `ctx.cancelled()` fires and
      // otherwise sleeps past the measured default; assert the cancellation
      // arrives, and that it arrives *after* the default rather than at once
      // (a lower bound measured from the trigger, per the timing rules).
  }
  ```
  결론 (h)가 "기본 제한이 없다"면 **이 테스트를 만들지 않는다** — 그 경우 5분 실행을 CI에 남길 이유가 없다. 어느 쪽이든 관찰을 rustdoc(`TaskBuilder::execution_timeout`)과 README에 적는다(Task 8).

- [ ] **이월 — `release_slot` 재확인**(결론 (i)). 결론이 "v0.107.0에서도 같다"면 `lifecycle::release_slot_is_accepted_but_does_not_free_the_worker`와 `Context::release_slot`의 rustdoc을 **그대로 두고**, 그 테스트의 주석에 "P4에서 v0.107.0에 대해 재확인(날짜)"를 한 줄 더한다. 결론이 다르면 테스트와 rustdoc을 새 관찰대로 고친다.

- [ ] **두 버전에서 전체를 돌린다**(백그라운드 + 로그):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4 > /tmp/p4-it-107.log 2>&1' &
  ```
  끝나면 `tail -30 /tmp/p4-it-107.log`를 보고, 그다음 v0.80.0으로 같은 것을 돌린다. **두 로그의 요약 줄을 보고서에 붙인다.**

- [ ] 태스크 검사(전체) → `git add -A`

---

### Task 8: 문서, 예제, Sacho, 이월 정리, 밀레스톤

**Files**
- modify: `README.md`, `crates/hatchet-client/README.md`, `crates/hatchet-client/src/lib.rs`
- modify: `crates/hatchet-client/examples/long_running.rs`, `crates/hatchet-client/examples/README.md`
- create: `changes.d/hatchet-client/*.md`
- modify: `docs/plans/carryover.md`, `docs/2026-09-22-hatchet-rs-post-mvp.md`

- [ ] **크레이트 문서.** `src/lib.rs:3-16`의 소개 문단에 실행 제어를 한 문장으로 더한다(취소·재실행·조회와 `Error::RunCancelled`). 지금 문단이 "the REST management API are not implemented"로 끝나므로, **REST가 아닌 gRPC 관리 경로가 생겼다**는 점을 분명히 한다.

- [ ] **README "Supported scope"** 표: "Client" 행에 `runs().cancel/replay/details`와 `RunHandle::cancel`을 더한다. "Worker" 행(또는 그에 해당하는 행)에 `stream_error_drain`을 더한다.

- [ ] **README "Not yet supported / roadmap"**: **"cancelling a run from the client side"에 해당하는 문구를 지운다.** 먼저 실제 문장을 찾는다:
  ```sh
  grep -n "cancel\|REST" README.md | head -20
  ```
  REST 관리 API 항목 자체는 **남긴다**(P9) — 지워야 하는 것은 그 항목 안에서 "취소는 REST로만 된다"고 읽히는 부분과, 취소를 로드맵으로 적은 줄이다. 조회(`GetRunDetails`)와 재실행이 생겼다는 것도 반영한다.

- [ ] **README "Differences from the official Go SDK"**: 항목 번호와 머리 문단("Four, recorded in …" 류)을 **실제 파일에서 읽고** 개수를 맞춘 뒤, 사실이 요구하는 것만 더한다:
  1. **치명적 스트림 오류에서 진행 중 작업을 드레인한다.** The official Go SDK's listen loop surfaces the error and drops what was in flight (`pkg/client/retry/stream.go:77-79` classifies, and nothing drains). This SDK keeps the classification and changes only what follows it: credential failures (`Unauthenticated`, `PermissionDenied`) still drop the runs, because nothing could be reported over that connection; every other fatal end unsubscribes, keeps heartbeating and gives the runs in flight up to `WorkerBuilder::stream_error_drain` (30 s by default) to report. Same spirit as the graceful-shutdown difference already listed.
  2. **취소·재실행·조회를 gRPC로 한다.** Go and Python cancel and replay over REST (`sdks/go/features/runs.go:130-147`), and only `GetDetails` uses gRPC. This SDK uses gRPC for all three, so it needs no REST client and no second set of credentials — and its `TasksFilter` is the first code anywhere to fill the gRPC filter, which is why its encoding is documented as measured rather than borrowed.
  3. **취소된 실행에 자기 오류가 있다.** `Error::RunCancelled`, told apart from `RunFailed` by <TASK 0 (c)>. The official SDKs surface a cancelled run as a failure with an empty message.
  4. (결론 (e)가 요구하면) **`TasksFilter`가 지원하는 범위**가 REST 필터보다 좁다는 것.

- [ ] **README "Known limitations"**에 Task 0이 밝힌 것 중 사용자가 알아야 할 것을 적는다. 최소한:
  - 취소가 무엇의 id를 받는지, 핸들 취소가 무엇을 하는지(결론 (a)·(b)).
  - 취소된 실행이 결과 스트림에 무엇을 보내는지, 그래서 `result()`에 시간 제한을 두어야 하는지(결론 (c)).
  - `GetRunDetails`의 엔진 요구 버전(결론 (d)), `task_runs` 맵 키가 proto 주석과 다르다는 것(결론 (d)).
  - `TasksFilter`의 `since` 필수와 실제로 맞는 메타데이터 인코딩(결론 (e)).
  - 재실행이 id를 유지하는지(결론 (f)).
  - **실효 기본 실행 제한 시간**(결론 (h)) — carryover `:8`이 요구한 문서화.
  - **`release_slot`**(결론 (i)) — 관찰이 그대로면 기존 문구를 유지하되 "v0.107.0에서 재확인"을 적는다.
  - **`cancel_if`가 실행 중 핸들러를 중단시키는지**(결론 (j)) — P2가 "미실측"으로 남긴 문구를 사실로 바꾼다.

- [ ] `crates/hatchet-client/README.md`를 읽고, 위 내용 중 그 파일에도 있는 것만 같은 식으로 고친다. **quick start 절은 `examples/standalone_task.rs`와 바이트 단위로 묶여 있으므로**(`xtask/src/package_files.rs`의 테스트) 그 예제를 고치지 않는 한 손대지 않는다.

- [ ] **예제.** `crates/hatchet-client/examples/long_running.rs`를 읽고, 취소를 **공개 API로** 보여 준다 — 그 예제가 바로 carryover `:10`이 "취소가 가장 중요한 모양"이라고 지목한 파일이다. 싸게 되는 모양: 실행을 `run_no_wait`로 띄우고, 잠깐 기다린 뒤 `handle.cancel().await?`를 부르고, `handle.result()`가 `Error::RunCancelled`로 오는 것을 `match`로 찍는다. 예제의 머리말 주석에 **왜** 그것이 실패가 아닌지 한 문단. 새 예제 파일을 만들지 않는다(기존 예제가 이미 그 이야기를 하고 있다). 확인:
  ```sh
  cargo build -p hatchet-client --examples --locked 2>&1 | tail -5
  ```
  `examples/README.md`의 그 예제 설명 줄에 "cancels it from the client side"를 더한다.

- [ ] **rustdoc 예제를 확인한다.** `RunsClient`·`TasksFilter`·`RunStatus`·`RunDetails`·`TaskRunDetail`·`RunHandle::cancel`·`WorkflowRunHandle::cancel`·`WorkerBuilder::stream_error_drain`·`Error::RunCancelled`에 **컴파일되는** 예제가 하나씩 있어야 한다(Task 1–6이 이미 넣었다; 빠진 것을 채운다). 확인:
  ```sh
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  ```

- [ ] **`docs/plans/carryover.md`를 정리한다.** `## MVP 이후`에서 **P4가 닫는 항목을 지운다**:
  - `:6` 치명적 스트림 오류 경로 → Task 6이 결정·구현했다.
  - `:7` `release_slot` → 결론 (i)로 재확인했다(관찰이 같으면 "P4에서 v0.107.0 재확인" 한 줄만 남기고 항목은 지운다; 달라졌으면 새 관찰로 다시 쓴다).
  - `:8` 실효 기본 실행 제한 시간 → 결론 (h)로 측정했다.
  - `:10` 공개 취소 API → Task 1·5가 만들었다. **REST 관리 기능 자체는 P9 항목으로 남는다** — 그 부분만 남겨 다시 쓴다.
  - `:11` 취소된 실행이 `RunFailed { message: "" }` → Task 4가 `RunCancelled`로 바꿨다.
  - `:13` CANCEL 조건이 실행 중 핸들러를 중단시키는지 → 결론 (j)로 실측했다.
  그리고 Task 0이 밝힌 것 중 **뒤 단계가 다시 볼 것을 새 항목으로 더한다**(각 항목에 "P4 Task 0에서 관찰/미실측"을 붙인다). 후보: `TasksFilter`의 맞지 않은 인코딩, `replay`의 id 의미, `task_runs` 맵 키가 proto 주석과 다른 것(상위 저장소에 문의할 거리), `GetRunDetails`의 정확한 도입 버전 미실측, 취소된 실행이 이벤트를 보내지 않는 경우가 있다면 그것.

- [ ] **밀레스톤 문서를 갱신한다.** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 P4 절 제목을 P1–P3과 같은 형식으로 바꾸고(`— **완료 (YYYY-MM-DD)**`), 바로 아래에 같은 꼴의 인용 문단으로 **계획과 달라진 점**을 적는다(최소한: `Client::runs()` 개명, `RunsClient`가 값 타입인 것, 핸들이 `Client`를 들게 된 것, `RunStatus`의 `#[non_exhaustive]`와 `UnknownRunStatus`, `task_runs` 맵 키, `TasksFilter`의 실제 인코딩, `RunCancelled`의 판정 근거, 드레인 정책의 정확한 경계, 게이트 필요 여부, 측정한 기본 제한 시간). `:6`의 상태 줄에도 "**P4 완료**"를 더한다.

- [ ] **Sacho 조각.** 사용자에게 보이는 변화마다 하나씩 — **깨는 변경 둘에는 `breaking` 표시와 before/after 코드를 반드시 적는다**:
  ```sh
  sacho add --section hatchet-client run-control-api        # runs().cancel/replay/details, TasksFilter, RunDetails
  sacho add --section hatchet-client cancel-from-a-handle   # RunHandle::cancel / WorkflowRunHandle::cancel
  sacho add --section hatchet-client cancelled-run-error    # breaking: RunFailed{message:""} → RunCancelled
  sacho add --section hatchet-client handles-keep-a-client  # breaking(동작): 핸들이 Client를 살려 둔다
  sacho add --section hatchet-client stream-error-drain     # 워커가 치명적 오류에서 보고를 기다린다
  ```
  그다음:
  ```sh
  sacho fmt        # stale region이라고 하면 `sacho sync --force` 먼저
  sacho check
  ```
  `CHANGES.md`의 unreleased 영역은 손으로 고치지 않는다.

- [ ] 전체 검사 + 릴리스 준비 확인:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  cargo build -p hatchet-client --examples --locked 2>&1 | tail -5
  cargo publish --dry-run --workspace --locked 2>&1 | tail -5
  ```

- [ ] `git add -A`

---

## P4 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** 목 서버: `runs().cancel(["a","b"])` → `/v1.AdminService/CancelTasks`에 `external_ids: ["a","b"]`, `filter: None`; `cancel_matching(filter)`는 `external_ids`가 비고 `filter`가 실린다(`statuses`는 대문자 이름, `since`는 항상, `additional_metadata`는 결론 (e)의 인코딩); `replay`/`replay_matching`도 같다; 빈 목록·공백 id·모순된 필터는 `Error::InvalidArgument`이고 **RPC가 나가지 않는다** — `tests/runs.rs`.
- [ ] **기준 2** 목 서버: `details(id)`의 `input`·`output`·`additional_metadata`가 **`bytes`에서** 역직렬화되고, `task(&task)`가 **맵 키가 아니라 `readable_id`로** 찾으며, `output_of::<O>(&task)`가 타입을 돌려준다. 모르는 상태 값은 `Error::UnknownRunStatus`다.
- [ ] **기준 3** 목 서버: `InvalidArgument`로 스트림을 끊으면 진행 중 작업이 **완료 보고까지 마치고**(`Unsubscribe`가 먼저 나가고, heartbeat가 드레인 동안 이어지고) 워커가 그 오류로 종료한다. `Unauthenticated`·`PermissionDenied`로 끊으면 **보고 없이 즉시** 종료하고 `Unsubscribe`도 없다(기존 동작). `stream_error_drain(Duration::ZERO)`는 기다리지 않는다. **`retry::classify_stream_end`의 분류표 테스트는 수정 없이 통과한다.**
- [ ] **기준 4** 통합(**두 버전**): 장시간 작업을 `run_no_wait`로 띄우고 `handle.cancel()` → 핸들러의 `ctx.cancelled()`가 발동하고, 기다리던 쪽은 `Error::RunCancelled`(또는 결론 (c)가 밝힌 대로)를 받으며, **취소하지 않은 대조군은 같은 창에서 끝난다**. **MVP의 원시 `CancelTasks` 호출이 공개 API로 바뀌었고**(`scheduling.rs`에 `AdminServiceClient`가 남아 있지 않다) 그 테스트가 두 버전에서 통과한다.
- [ ] **기준 5** 통합(**두 버전**): 실패한 실행을 `replay` → 핸들러가 다시 돌아 성공한다(재실행이 id를 유지하는지는 결론 (f)대로 기록돼 있다).
- [ ] **기준 6** 통합(**v0.107.0**): `details(run_id)`가 `is_done() == true`, `status() == RunStatus::Completed`, 작업별 출력을 돌려준다. **v0.80.0**: 결론 (d)에 따라 — RPC가 없으면 `Error::UnsupportedFeature`가 최소 버전을 명명하고 그 사실이 `version.rs`·README에 적혀 있다; 있으면 v0.80.0에서도 같은 결과가 나오고 그 사실이 밀레스톤 완료 문단에 적혀 있다.
- [ ] **기준 7 (이월 세 건 + 나머지)** `carryover.md`에서 다음이 사라졌고 각각의 근거가 보고서에 있다: 치명적 스트림 오류 경로(Task 6), `release_slot` 재확인(결론 (i)), 실효 기본 실행 제한 시간(결론 (h), **문서에 숫자가 적혀 있다**), 공개 취소 API(Task 1·5), 취소된 실행의 오류 변형(Task 4), CANCEL 조건의 실행 중 중단 여부(결론 (j)). Task 0의 새 관찰이 새 항목으로 들어갔다.
- [ ] **함정 확인** `Client::runs()`가 공개 `RunsClient`를 돌려주고 내부 접근자는 `run_listener()`이며, `grep -rn "\.runs()" crates/hatchet-client/src`에 내부 리스너 용도가 남아 있지 않다. 새 의존성이 없다(`git diff`에 `Cargo.toml`·`Cargo.lock` 변경이 없다). 스파이크 파일과 `tests/engine.rs`의 그 모듈 선언이 지워졌다.
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] 두 버전의 통합 테스트 전체가 통과: `HATCHET_LITE_VERSION=v0.107.0 …`와 `HATCHET_LITE_VERSION=v0.80.0 … -- --ignored --test-threads=4`.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `cargo build -p hatchet-client --examples --locked` 통과, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked` 경고 없음.
- [ ] Sacho: 조각 다섯 개가 있고 깨는 변경 둘에 `breaking`과 before/after가 적혀 있다. `sacho check` 통과.
- [ ] 구현자가 커밋하지 않았다(`git log`의 HEAD가 `8236ba1` 그대로이고, 변경은 인덱스/작업 트리에만 있다).
