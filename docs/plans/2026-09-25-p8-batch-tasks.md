# P8 배치 작업 — `START_BATCH` 한 번에 여러 실행, `SendBatchActionEvent`로 항목별 보고 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 같은 작업의 동시 실행들을 **엔진이 모아** 워커에 `START_BATCH` 하나로 보내고, 워커가 **핸들러를 한 번** 호출해 처리한 뒤 **항목별 결과**를 `/Dispatcher/SendBatchActionEvent`로 보고한다. 등록은 `CreateTaskOpts.batch`(`TaskBatchConfig`) 한 필드이고, 배치는 **v0.88.1 이상**의 엔진에서만 동작하므로 배치 작업을 등록하는 워커는 그보다 낮은 엔진에서 **`WorkerBuilder::build`가 거절한다**(조용히 무시하면 그 작업의 실행이 영영 배정되지 않는다).

**Architecture:** 새 스트림도, 새 crate도 없다. 이미 열려 있는 두 길에 **분기 하나씩**을 더한다.

- **선언**(`src/declare/{options.rs,task.rs,workflow.rs}`): 공개 `BatchConfig`(`Concurrency`·`RateLimit`와 같은 소비형 빌더), `TaskBuilder::{batch_handler, batch_broadcast_handler}`가 `TaskDef.batch: Option<BatchDef>`를 채우고 `task_opts`가 `CreateTaskOpts.batch`로 직렬화한다. `broadcast_output`은 **사용자가 켜는 플래그가 아니라 어느 핸들러 메서드를 썼는지**다 — 핸들러 반환 타입과 플래그가 어긋날 수 없다.
- **배정**(`src/worker/{runner.rs,batch.rs}`): `Runner::dispatch`가 지금 `START_BATCH`를 "이 SDK가 실행하지 않는 액션 유형"으로 **버린다**(`runner.rs:158-172`). 그 자리에 `start_batch`를 놓는다. 항목은 `action_payload`에 **JSON 맵**으로 오므로(`map<task run external id, {payload:{input}, workflow_run_id}>`) 새 모듈 `worker/batch.rs`가 그것을 파싱하고(`BatchAction`), 핸들러가 돌려준 맵을 **원래 항목 집합과 대조**한다(`reconcile` 순수 함수).
- **보고**(`src/worker/events.rs`, `src/worker/mod.rs`): `events::batch_{started,completed,failed}`가 `BatchActionEvent`를 조립하고(`event_type`이 배치 전체에 하나뿐이라 **STARTED 한 번 + COMPLETED 묶음 + FAILED 묶음**), `Runner`가 `Reporter` 옆에 **`BatchReporter`** 를 하나 더 들고 `send_batch_action_event`로 보낸다.
- **게이팅**: `version::BATCH_MIN_ENGINE_VERSION = "v0.88.1"` + 기존 `WorkflowDef::check_engine_features`(`declare/workflow.rs:461-470`, 이미 `build`가 선언마다 부른다 — `worker/mod.rs:293-295`)에서 `Error::UnsupportedFeature`. P3의 idempotency 게이트와 **같은 자리, 같은 모양**이다. P7의 spawn 게이트가 호출 시점인 것과 달리 **배치는 선언만 보면 알 수 있으므로** 워커를 띄우기 전에 막는다.

**Tech Stack:** **새 의존성이 없다.** `hatchet_proto::root::{ActionType::StartBatch, BatchActionEvent, BatchActionEventItem, BatchStartPayload, StepActionEventType, dispatcher_client::DispatcherClient}`와 `hatchet_proto::v1::TaskBatchConfig`는 이미 생성되어 트리에 있다(`crates/hatchet-proto/src/gen/_.rs:162-184, 264-300, 489, 930-953`, `gen/v1.rs:407-423, 477`). `serde_json`, `tokio`, `tracing`만 쓴다. `Cargo.toml`·`Cargo.lock` 변경 없음.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」(`:16-41`)과 「P8」(`:642-716`).

**Baseline:** `main`의 `a07a480`(P1–P7 완료, 작업 트리 깨끗함). P7이 만든 `EvictionPolicy`·`DurableRunHandle`·`eviction` 모듈과 `MockEngine`의 durable 확장을 **건드리지 않는다**.

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃·이 저장소와 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`git describe --tags` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이고, `api-contracts/` 아래는 이 저장소의 사본과 줄 번호까지 같다. **이 절의 사실은 전부 직접 읽어 확인한 것이다 — 밀레스톤 문서의 인용을 옮긴 것이 아니다.**

**proto — 등록 (`api-contracts/v1/workflows.proto`)**
- `TaskBatchConfig{ batch_max_size=1 (int32, "(required) maximum items per batch"), batch_max_interval_ms=2 (optional int32, 밀리초), batch_group_key=3 (optional string, "partition key for fairness (prevents mixing tenants)"), batch_group_max_runs=4 (optional int32, "concurrent batches per group"), broadcast_output=5 (optional bool) }` — `:172-178`.
- `broadcast_output`의 주석(`:177`)이 의미를 못박는다: "when true, the handler returns one value broadcast to all callers; when false (default), the handler returns a dict **keyed by step run id**".
- `CreateTaskOpts.batch = 16 (optional TaskBatchConfig)` — `:197`. 같은 메시지의 `slot_requests = 15`(`:196`)와 `retries = 6`(`:187`)은 배치 작업에도 그대로 쓰인다.

**proto — 배정 (`api-contracts/dispatcher/dispatcher.proto`)**
- `enum ActionType{START_STEP_RUN=0, CANCEL_STEP_RUN=1, START_GET_GROUP_KEY=2, START_BATCH=3}` — `:127-132`.
- `AssignedAction`의 배치 필드: `batchId=24`(`:205`), `batchSize=25`(`:208`), `batchIndex=26`(`:211`), `batchStartPayload=27`(`:214`), `batchKey=28`(`:217`). **전부 `optional`.** camelCase라 prost가 `batch_id`·`batch_size`·`batch_index`·`batch_start_payload`·`batch_key`로 바꾼다(생성 코드에서 확인: `crates/hatchet-proto/src/gen/_.rs:162-174`).
- `BatchStartPayload{triggerReason=1 (string), triggerTime=2 (Timestamp), expectedSize=3 (int32)}` — `:220-224`. 생성 코드 `_.rs:177-184`는 `trigger_reason: String`(optional 아님, 빈 문자열이 기본), `trigger_time: Option<Timestamp>`, `expected_size: i32`.
- **밀레스톤의 줄 번호가 하나씩 어긋난다:** `BatchActionEventItem`은 `:314-326`이 아니라 **`:315-327`**, `BatchActionEvent`는 `:328-348`이 아니라 **`:329-349`**.
- `BatchActionEventItem{ task_run_external_id=1, event_payload=2 ("e.g. serialized error for FAILED; **unused for STARTED/CANCELLED**"), retry_count=3 (optional, "**falls back to the task's current retry count if unset**"), should_not_retry=4 (optional, "**FAILED only**") }` — `:315-327`.
- `BatchActionEvent{ worker_id=1, job_id=2 ("**shared across all items in the batch**"), action_id=3 ("shared across all items"), batch_id=4 (optional, "**for observability**"), event_timestamp=5, event_type=6, items=7 }` — `:329-349`. `event_type` 주석(`:344`): "applies uniformly to every item in this batch".
- **서비스 주석이 낡았다:** `rpc SendBatchActionEvent`의 주석(`:25-26`)은 "reports a single lifecycle event (STARTED, **FAILED, or CANCELLED**)"라고 적지만, Go 클라이언트의 주석(`pkg/client/dispatcher.go:35-36`)은 "(STARTED, **COMPLETED**, or FAILED)"이고 Go 워커는 **실제로 COMPLETED를 이 RPC로 보낸다**(`pkg/worker/worker.go:987-991`). proto 주석 쪽이 낡은 것으로 본다(Task 0 (e)가 실측으로 확정한다).

**Go SDK — 항목 JSON 스키마 (동작만 따른다, 코드는 복사하지 않는다)**
- `pkg/client/action_listener.go:272-279`: `actionType == START_BATCH`이고 `ActionPayload != ""`이면 **`json.Unmarshal(ActionPayload, &map[string]BatchItemData)`**. 맵의 **키가 항목의 task run external id**(`pkg/client/dispatcher.go:202-204`의 주석 "keyed by each item's task run external id").
- `pkg/client/dispatcher.go:88-99`: `BatchItemData{ Payload BatchItemPayload \`json:"payload"\`; WorkflowRunId string \`json:"workflow_run_id"\` }`, `BatchItemPayload{ Input map[string]interface{} \`json:"input"\` }`. → **`payload` 안쪽은 `{"input": …}` 한 겹**이고 Go는 그 밖의 키를 읽지 않는다. 평범한 액션의 `action_payload`(`{"input", "parents", "step_run_errors", …}`)와 **같은 모양의 부분집합**인지, 정말 `input`뿐인지는 **소스로는 알 수 없다** → Task 0 (b)가 원문을 덤프한다.
- `pkg/worker/context.go:421-433` `BatchInputInto`: 항목마다 **`item.Payload.Input`만** 꺼내 `map[id]input`으로 만든다. → **공식 SDK도 항목별 parents·metadata·retry count를 노출하지 않는다.** 배치 핸들러의 컨텍스트에는 "이 항목의 부모 출력" 같은 것이 없다.
- `pkg/client/action_listener.go:255-258, 259-271`: `BatchId`·`BatchIndex`·`BatchKey`를 그대로 옮기고 `BatchStartPayload`는 `BatchStart{TriggerReason, TriggerTime, ExpectedSize}`로 옮긴다(`TriggerReason`이 빈 문자열이면 넣지 않는다).

**Go SDK — 이벤트 순서와 `job_id`**
- `pkg/worker/worker.go:666-667`: `ActionTypeStartBatch → startBatch`.
- `:862-886` `startBatch`: 항목 id 전부에 대해 **STARTED를 한 번**(`BatchActionEventItem{TaskRunExternalId: id}`만, payload 없음) 보내고 — **고루틴으로 떼어 30초 타임아웃**(`:873-886`, 평범한 `startStepRun`의 `:677-690`과 같은 모양) — 그다음 핸들러를 부른다.
- `:943-956` `getBatchActionEvent`: **`JobId: action.JobId`**(= `AssignedAction.job_id` 그대로), `ActionId: action.ActionId`, `BatchId: action.BatchId`, `WorkerId: action.WorkerId`, `EventTimestamp: time.Now().UTC()`. → **`job_id`는 배정된 액션의 것을 복사하면 된다**(proto `:333`의 "shared across all items in the batch"와 같은 말). 밀레스톤의 미지수(`:715`)는 이 두 줄로 **닫힌다**; 실제로 엔진이 받아 주는지는 Task 0 (e)가 확인한다.
- `:958-1000` `sendBatchCompletedEvent`: 결과 맵을 돌며 **직렬화에 성공한 항목은 COMPLETED 묶음**, 실패한 항목은 **FAILED 묶음**으로 나누고 각각 비어 있지 않을 때만 보낸다. **`RetryCount`도 `ShouldNotRetry`도 채우지 않는다.**
- `:1002-1033` `sendBatchFailureEventForAll(IDs)`: 핸들러가 오류를 돌려주면 **모든 항목을 같은 오류 문자열로 FAILED**. 역시 `ShouldNotRetry`를 채우지 않는다.
- `pkg/client/dispatcher.go:441-456`: 항목의 `EventPayload`는 **`json.Marshal`을 거쳐 문자열이 된다**. 곧 실패 payload는 `"the error text"`(따옴표 포함 JSON 문자열)이고, STARTED 항목은 `EventPayload`가 nil이므로 **`"null"`** 이 나간다(우리 `events::started`는 빈 문자열을 보낸다 — 「Corrections」 6번).

**Go SDK — 선언 규칙**
- `sdks/go/workflow.go:702-844` `NewBatchTask`: `MaxSize <= 0`·`MaxInterval <= 0`·`GroupMaxRuns <= 0`·**`isDurable`**·비-map 반환(비 broadcast)에 **panic**(`:711-733`, `:764-766`). 핸들러 시그니처는 `func(ctx, map[string]T) (map[string]R, error)`, broadcast면 `(R, error)`(`:690-697`).
- `:813-821`: **항목 수와 결과 수가 다르거나 빠진 항목이 있으면 래퍼가 오류를 돌려준다** → `sendBatchFailureEventForAll`로 **배치 전체가 FAILED**. 곧 **Go는 빠진 항목 하나 때문에 나머지 성공분까지 버린다.**
- `:799-805`: `BroadcastOutput`이면 **SDK가** 하나의 출력을 모든 항목 id에 복제한다(엔진이 뿌리는 것이 아니다).
- `:826-838` + `sdks/go/batch_task_test.go:50-51, 75-87`: **`retries`는 언제나 0으로 강제된다**(`WithRetries(3)`을 줘도 `Retries == 0`). `SlotCost`(= `slot_requests`)·`Concurrency`·`RateLimits`·`Parents`·`WaitFor`·`SkipIf`는 그대로 넘어간다.
- `sdks/go/client.go:777-803` `NewStandaloneBatchTask`, `sdks/go/workflow.go:702` `Workflow.NewBatchTask` → **배치 작업은 단독으로도, 워크플로 안에서도 선언된다.**
- `pkg/client/types/batch.go:18-20`: `GroupKey`는 **"a CEL expression evaluated against each item's input (e.g. \"input.group\")"** → 밀레스톤의 미지수(`:713`)가 **CEL로 닫힌다**(실측은 Task 0 (d)).
- `sdks/go/batch.go:5-7`: **`type BatchMemberId = string`**, 값은 "the external id of the buffered item's underlying task run".

**Python SDK**
- `runnables/workflow.py:1596-1706` `batch_task` 데코레이터: `batch_max_size <= 0`·`batch_max_interval <= 0`·`batch_group_max_runs <= 0`에 `ValueError`(`:1635-1644`), **`retries=0` 강제**(`:1650`), `concurrency=None`·`wait_for/skip_if/cancel_if=None`(`:1689, :1697-1699`), `parents`는 그대로(`:1683`).
- `runnables/task.py:175-185`: `batch` 필드와 **`slot_requests` 기본값 `{"default": 1}`**(durable이면 `{"durable": 1}`) — **배치 작업도 슬롯 하나짜리 평범한 작업으로 등록된다.**
- `worker/runner/runner.py:226-228` → `handle_start_batch`; `:461-470` `_create_batch_input`은 **`item.payload.input`만** 꺼낸다(Go와 같다); `:484-493` 모든 항목에 **STARTED 한 번**; `:511-552` broadcast면 **같은 payload를 모든 항목에**; `:554-617` 아니면 **개수·미지의 id를 먼저 검사해 어긋나면 예외**(= 배치 전체 FAILED), 통과하면 직렬화 실패 항목만 FAILED로 빼고 나머지는 COMPLETED; `:619-639` 핸들러 예외 → **모든 항목 FAILED**, `should_not_retry`는 `NonRetryableException` 여부.
- **`should_not_retry`는 파이썬만 채운다**(`:534`, `:589`, `:634`). Go는 어디서도 채우지 않는다.
- `engine_version.py:10`: `BATCHING = "v0.88.1"`. **그런데 전수 grep 결과 `MinEngineVersion.BATCHING`을 읽는 코드가 파이썬 SDK 어디에도 없다**(쓰이는 것은 `DURABLE_EVICTION`·`SLOT_CONFIG`뿐 — `worker/worker.py:472,505`, `context/context.py:833,1138`, `runner.py:166`). → **v0.88.1은 문서상의 값이고 어느 공식 SDK도 강제하지 않는다.** 낮은 엔진에서 실제로 무슨 일이 나는지는 **Task 0 (a)만 알 수 있다.**

**이 저장소의 현재 코드 (구현자가 고칠 지점)**
- `src/worker/runner.rs` — `Reporter`(`:33-35`), `Runner`(`:55-57`)·`Inner`(`:60-75`)·`Run`(`:78-87`), `dispatch`(`:157-173`, **`START_BATCH`가 `Ok(other) => warn`으로 버려지는 자리**), `start`(`:218-247`), `cancel`(`:255-266`), `slots_for`(`:378-387`), `run`(`:406-492`: 슬롯 획득 `:413-427`, `Slot::holding` `:435`, STARTED를 별도 태스크로 `:450-454`, 취소면 보고 안 함 `:467-475`), `execute`(`:496-587`), `Outcome`(`:590-595`), `Registration`(`:598-608`), `SlotGuard`·`AbortOnDrop`·`panic_message`(`:610-`).
- `src/worker/events.rs` — 198줄 전부. `started`(`:16-24`, **payload 빈 문자열**), `completed`(`:27-39`), `failed`(`:46-58`, **`Value::String(message)`로 인코딩**, `should_not_retry`는 `Some(true)`이거나 없음 — `:43-45`의 이유), `event`(`:60-84`, `retry_count: Some(action.retry_count)`의 이유가 `:79-81`).
- `src/worker/mod.rs` — `build`(`:250-418`: 선언 검증 `:279-288`, **`check_engine_features` `:293-295`**, durable 게이트 경고 `:296-315`, `reporter(client)` `:329`, `Runner::new` `:378-385`), `reporter`(`:895-916`, **retry::unary + `send_step_action_event`**), `registration`(`:421-454`), `slot_config`(`:462-479`).
- `src/worker/listener.rs` — 액션 스트림 재연결 루프뿐이고 **`AssignedAction`을 해석하지 않는다**(`run` `:30-110`이 받은 액션을 `on_action`에 넘긴다). 곧 **`START_BATCH` 처리는 전부 `runner.rs`의 몫이다.**
- `src/context.rs` — `Context`(`:73-76`), `Inner`(`:94-120`), `ActionPayload{input, parents, step_run_errors}`(`:124-138`, **`#[serde(default)]` + 미지의 키 무시**), `Context::new`(`:848-872`, payload 파싱 실패는 `Err(String)`), `input`(`:890-892`), `action`(`:900-902`), `claim_child_index`(`:922-924`), `placeholder`(`:941-952`).
- `src/declare/task.rs` — `ErasedHandler`(`:25-29`), `TaskOptions`(`:33-51`), `TaskDef`(`:84-93`, `durable: bool`), `RegisteredAction`(`:98-104`), `TaskBuilder`(`:148-153`), `retries`(`:179-182`), `eviction_policy`(`:474-477`), `handler`(`:480-518`), `durable_handler`(`:560-604`).
- `src/declare/workflow.rs` — `actions`(`:373-389`), `declared_tasks`(`:392-397`), `has_default`/`has_durable`(`:404-411`), `to_request`(`:414-456`), **`check_engine_features`(`:461-470`, idempotency 게이트가 이미 사는 곳)**, `validate`(`:472-`), `task_opts`(`:790-834`, **`slot_requests`가 `{"default":1}`인 자리 `:827-830`**).
- `src/declare/options.rs` — `Concurrency`(`:90-`, **소비형 빌더 스타일의 본보기**), `saturating_i32`.
- `src/version.rs` — `MIN_ENGINE_VERSION`(`:6`), `IDEMPOTENCY_MIN_ENGINE_VERSION`(`:16`), `DURABLE_SPAWN_MIN_ENGINE_VERSION`(`:36`), `EVICTION_MIN_ENGINE_VERSION`(`:54`), `ensure_supported`(`:58`), **`ensure_feature`(`:71-82`)**, `parse`(`:85-96`).
- `src/error.rs` — `UnsupportedFeature{feature, found, minimum}`(`:46-57`), `InvalidDeclaration(String)`(`:58-59`).
- `src/task_error.rs` — `TaskError::{new, non_retryable, message, is_retryable}`(`:24-50`).
- `src/lib.rs` — 재노출 목록(`:166-193`): `declare::{…}`(`:169-173`), `version::{DURABLE_SPAWN_MIN_ENGINE_VERSION, IDEMPOTENCY_MIN_ENGINE_VERSION, MIN_ENGINE_VERSION}`(`:190-192`).
- `crates/hatchet-testkit/src/dispatcher.rs` — **`send_batch_action_event`가 지금은 `enter`로 기록만 하고 `unsupported`를 돌려준다**(`:123-129`). `send_step_action_event`(`:112-121`)가 답하는 모양이 본보기.
- `crates/hatchet-testkit/src/state.rs` — `push_action`(`:433-437`), `enter`(요청을 타입째 기록), `run_details`.
- `crates/hatchet-testkit/src/lib.rs` — `push_action`(`:353-355`), `requests_to`(`:791`), `wait_for_calls`(`:821`), `set_version`(`:344`).
- `crates/hatchet-proto/tests/grpc_paths.rs` — `dispatcher_register`(`:70-78`)가 경로 테스트의 본보기.
- `crates/hatchet-integration-tests/tests/engine.rs` — 모듈 선언 목록(알파벳 순), `tests/engine/harness.rs` — `engine()`(`:100`), `requested_version()`(`:130`), `namespace()`(`:142`), `within`/`within_for`(`:156`/`:166`), `spawn`(`:183`), `RUN_LIMIT`(`:72`).
- `.github/workflows/ci.yml:88-108` — `integration` 매트릭스가 **`[v0.80.0, v0.107.0]`** 두 버전이고 `timeout-minutes: 25`.

**엔진 구현은 이 체크아웃에 없다.** `api-contracts/`와 SDK뿐이라 **버퍼링·플러시·그룹 나눔·재시도를 하는 쪽 코드를 읽을 수 없다.** 그래서 P8에서 반드시 실측해야 하는 것이 남는다 — Task 0이 있는 이유다: `action_payload`의 원문, v0.88.1 미만에서 실제로 무슨 일이 나는지, `triggerReason`의 값들, `batch_group_key`가 정말 CEL인지, 보고 한 바퀴(누락 항목 포함)의 결과, `job_id`·STARTED payload를 엔진이 받아 주는지, 그리고 배치 항목의 재시도가 어떤 액션으로 돌아오는지.

---

## Corrections to the milestone doc

P8 절(`docs/2026-09-22-hatchet-rs-post-mvp.md:642-716`)을 공식 체크아웃·이 저장소의 현재 코드와 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **`BatchConfig`에 `broadcast_output`을 세우는 공개 메서드를 두지 않는다.** 밀레스톤 `:650`의 주석은 구조체 필드로 `broadcast_output`을 적지만 공개 메서드 목록(`:652-655`)에는 없다 — 옳다. 값은 **어느 핸들러 메서드를 불렀는지**로 정해진다: `batch_handler` → `Some(false)`, `batch_broadcast_handler` → `Some(true)`. 사용자가 따로 켤 수 있으면 **핸들러의 반환 타입(`BatchOutput<O>` vs `O`)과 와이어 플래그가 어긋날 수 있고**, 그 어긋남은 런타임에 "핸들러가 돌려준 맵이 비었다"로만 보인다. Go·Python은 반환 타입을 리플렉션으로 검사해 그 어긋남을 잡지만(`sdks/go/workflow.go:764-766`), 우리는 **타입으로 막는 쪽**이 공짜다.
2. **`BatchInput`에 `get`·`batch_index`·`batch_size`·`workflow_run_id`를 더한다.** 밀레스톤 `:670-677`의 목록에는 없지만 `AssignedAction`이 `batchIndex`·`batchSize`를 보내고(`dispatcher.proto:208-211`), 항목 JSON이 `workflow_run_id`를 나른다(`pkg/client/dispatcher.go:96-99`). 받아 놓고 버리면 사용자가 로그에 배치를 식별할 방법이 없다. `is_empty`는 `len`이 있으면 clippy가 요구한다.
3. **빠진 항목은 그 항목만 FAILED다 — 배치 전체가 아니다.** 밀레스톤 합격 기준 5(`:701`)가 그렇게 적었고, **두 공식 SDK는 반대로 한다**: Go는 개수·키가 어긋나면 래퍼가 오류를 돌려주어 `sendBatchFailureEventForAll`로 **전부 FAILED**(`sdks/go/workflow.go:813-821` + `pkg/worker/worker.go:934-935`), Python도 `ValueError`를 올려 같은 결과다(`runner.py:559-569, 619-639`). 우리는 밀레스톤을 따른다: **성공한 항목의 출력은 이미 올바르고**, 그것까지 버리면 손님 49명이 한 명 때문에 실패한다. 대신 **조용히 빠지는 일은 없다** — 빠진 항목은 이유를 적은 FAILED가 되고, 핸들러가 돌려준 **모르는 id는 `warn` 로그**로 남는다. 「Intentional design differences」에 항목을 더한다.
4. **항목 입력의 역직렬화 실패도 그 항목만 FAILED다.** 밀레스톤은 적지 않았다. 항목들은 서로 독립이므로 `I`로 디코드되지 않는 항목 하나가 배치를 통째로 실패시키면 안 된다. 그 항목은 **핸들러에 전달되지 않고**(`BatchInput::len`에 세지 않는다) 곧바로 FAILED 목록에 들어간다. 평범한 작업에서 같은 실패가 비-재시도 오류인 것(`declare/task.rs:491-498`)과 같은 이유로 **비-재시도**다.
5. **`retry_count`는 항목에 싣지 않는다.** 우리 `events::event`(`worker/events.rs:79-81`)는 "늦은 보고가 새 시도에 붙지 않도록" 언제나 `Some(action.retry_count)`를 싣는다. 배치에서는 그 논리가 **거꾸로다**: `AssignedAction.retry_count`는 배치 액션 하나의 값이고 항목마다의 시도 횟수가 아니다. proto가 직접 해법을 적는다 — "falls back to the task's current retry count if unset"(`dispatcher.proto:322-323`). **비워 둔다.** Go도 비운다(`pkg/worker/worker.go:969-985`).
6. **STARTED 항목의 payload는 빈 문자열로 보낸다.** Go는 `EventPayload`를 nil로 두고 `json.Marshal`을 거치게 해 **`"null"`** 을 보낸다(`pkg/client/dispatcher.go:444-452`). proto는 그 필드가 STARTED에서 "unused"라고 적는다(`:319`). 우리 `events::started`가 빈 문자열을 보내고 있으므로(`worker/events.rs:16-24`) **같은 값을 쓴다**. Task 0 (e)가 엔진이 둘 다 받는지 확인하고, 받지 않으면 그때 `"null"`로 맞춘다.
7. **게이트는 `WorkerBuilder::build`이고, 구현은 `check_engine_features`다.** 밀레스톤 `:690`이 "`WorkerBuilder::build`에서 오류"라고 적은 것은 맞다. 다만 그 검사를 새로 만들 필요가 없다 — `build`는 이미 선언마다 `WorkflowDef::check_engine_features(&engine_version)`을 부르고(`worker/mod.rs:293-295`) 거기에 idempotency 게이트가 산다(`declare/workflow.rs:461-470`). 배치도 **같은 함수에 한 줄**이다. 이름은 `feature_versions::BATCHING`(밀레스톤 `:690`)이 아니라 **`version::BATCH_MIN_ENGINE_VERSION`** — 이 저장소에는 `feature_versions` 모듈이 없고 형제 상수 셋이 모두 `*_MIN_ENGINE_VERSION`이다.
8. **`v0.88.1`은 파이썬이 선언만 하고 쓰지 않는 값이다.** 밀레스톤 `:690`은 "Python이 명시하므로 Python을 따른다"고 적었는데, 전수 grep 결과 **`MinEngineVersion.BATCHING`을 읽는 코드가 없다**. 곧 그 값은 검증된 임계값이 아니라 **문서상의 표시**다. → 상수의 rustdoc에 그 사실과 **Task 0 (a)·(g)의 실측**을 함께 적는다. 실측이 더 높은 값을 가리키면 상수를 **실측된 값**으로 올린다(`IDEMPOTENCY_MIN_ENGINE_VERSION`의 선례 — `version.rs:8-16`).
9. **배치 + durable은 타입으로 이미 불가능하다.** 밀레스톤은 요구하지 않았고 컨트롤러는 `InvalidDeclaration`을 요구했다. 실제로는 `durable_handler`도 `batch_handler`도 **`self`를 소비해 `Task`를 돌려주므로** 둘 다 부를 수 없다 — Go가 panic으로 막는 것(`sdks/go/workflow.go:731-733`)을 우리는 컴파일 타임에 막는다. 남는 틈은 **`eviction_policy` + 배치**뿐이고, 그것은 "정책은 durable 작업에만"이라는 기존 검증이 이미 `InvalidDeclaration`으로 잡는다(`declare/task.rs:443-451`). 두 사실을 테스트로 고정하고 rustdoc에 적는다.
10. **`retries`가 0이 아닌 배치 작업은 `InvalidDeclaration`이다.** 밀레스톤은 적지 않았다. Go·Python은 **말없이 0으로 덮어쓴다**(`batch_task_test.go:75-87`, `workflow.py:1650`). 조용한 덮어쓰기는 "재시도를 설정했는데 재시도가 없다"는 거짓말이므로 **거절**한다(에러 메시지가 강제값을 알려 준다). Go와 다르게 만드는 자리이므로 README의 의도적 차이에 적는다.
11. **배치 작업은 `on_failure`/`on_success` 훅이 될 수 없다.** 밀레스톤은 적지 않았고 두 공식 SDK도 막지 않는다(막을 일이 없다 — 훅은 별도 API로만 만든다). 우리 `Workflow::on_failure`는 아무 `Task`나 받으므로 **배치 작업도 들어간다.** 훅은 "그 실행 하나가 실패했을 때" 도는 것인데 배치는 여러 실행을 모으는 장치라 의미가 겹치고, 엔진이 무엇을 할지 읽을 근거가 없다. → `validate()`에서 `InvalidDeclaration`.
12. **CI 통합 매트릭스는 두 버전 그대로 둔다.** 밀레스톤의 위험 항목(`:714`)은 "세 번째 버전(v0.88.x)이 필요할 수 있다"고 적었다. 필요 없다: 합격 기준 8은 **v0.107.0**이 증명하고, 기준 9는 **v0.80.0에서 게이트가 워커를 거절한다**는 것을 증명한다 — 이 둘이면 "새 기능이면 게이트 테스트를 둔다"는 공통 규칙(`:36`)을 만족한다. **v0.88.0/v0.88.1은 Task 0 (g)가 임계값을 좁히는 데에만 쓰고**(선택), 정기 CI에는 넣지 않는다(작업 하나에 5–8분과 이미지 400 MB가 더 붙는다).
13. **목의 `SendBatchActionEvent`는 새로 만드는 것이 아니라 답을 바꾸는 것이다.** 밀레스톤 `:694`는 "핸들러 기록"을 요구하지만 **기록은 이미 된다**(`dispatcher.rs:127`의 `enter`). 바꿀 것은 `unsupported` 대신 `ActionEventResponse`를 돌려주는 것뿐이고, `batch_events()`는 `requests_to::<BatchActionEvent>("SendBatchActionEvent")`의 얇은 이름이다.
14. **배치 핸들러는 `BatchContext`가 아니라 평범한 `Context`를 받는다**(밀레스톤 `:661`·`:665`대로). 새 타입을 만들면 `log`·`put_stream`·`refresh_timeout`·`cancelled` 20여 개를 베껴야 하고, 그 대가로 감출 수 있는 것은 **세 개**(`task_run_id`·`workflow_run_id`·`retry_count`)뿐이다. 배치 고유의 사실은 전부 **`BatchInput`** 에 있다. `Context`의 어느 메서드가 배치에서 무의미한지는 **Task 0 (b)가 `AssignedAction`의 그 필드들을 덤프한 뒤** rustdoc에 적는다. (덤프에서 그 필드들이 **한 항목의 id로 채워져** 오면 — 곧 함정이면 — Task 3에서 `Context::task_run_id`류를 배치에서 부를 때 `debug_assert` 없이 **경고 로그**를 남기고 rustdoc에 굵게 적는다.)
15. **배치 실행은 러너의 장부에 `batch:<id>`로 등록된다.** 밀레스톤은 적지 않았다. 러너는 실행을 `task_run_external_id`로 센다(`runner.rs:69-71`). 배치에는 그 값이 없거나(빈 문자열) 의미가 다르므로 **`batch_id`(없으면 액션 id + 항목 수 해시)로 키를 만들고 `batch:` 접두어를 붙인다** — uuid와 충돌할 수 없는 모양이다. 결과: `in_flight`·`drain`·`abort_all`이 배치에도 그대로 듣고, **항목 하나를 가리키는 `CANCEL_STEP_RUN`은 찾지 못해 무시된다**(기존 `:259-265`의 debug 로그). 배치 중 한 항목만 취소하는 길은 **없다** — Known limitations에 적는다.

---

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. **새 의존성·새 크레이트 없음**, `Cargo.toml`·`Cargo.lock` 변경 없음(있다면 보고서에 이유를 적는다).
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다.** 참고는 위 「사전 확인한 사실」의 공식 v0.107.0 경로뿐. 새 사실이 필요하면 그 체크아웃을 직접 읽고 `path:line`을 보고서에 적는다. **동작만 따라 만들고 코드를 옮기지 않는다.**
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
  - 통합 테스트는 엔진 하나를 공유한다 → 테스트마다 **소문자** 고유 네임스페이스(`harness::namespace("my_test")`)와 고유 워커 이름. 테스트 하나당 `Client` 하나.
  - **함정: `harness::namespace`가 돌려주는 문자열에는 끝의 `_`가 없다.** 원시 proto로 같은 이름을 만들 때는 `client.config().namespace()`를 쓰고 **`format!("{namespace}{name}")`**. 워크플로 이름은 **전부 소문자**, 액션 id는 `lower("<workflow>:<task>")`.
  - **배치 규칙(P8에서 새로 세운다):** 배치의 관찰 창은 **트리거 시각부터** 재고 **5초 이상**이다(`max_interval`은 그보다 짧게 두되 관찰 예산은 넉넉히). 항목별 사실은 **실행 id로 짝지어** 증명한다(트리거가 돌려준 `workflow_run_id` ↔ 핸들러가 본 `BatchMemberId` ↔ `result()`가 돌려준 값). **"한 번만 호출되었다"는 부정 증명이므로 대조군과 함께 둔다** — 같은 창에서 호출 횟수를 세는 `AtomicUsize`와 "다섯 실행이 모두 결과를 받았다"는 긍정 관찰을 함께 단언한다.
  - **gRPC 스트림 주의(P4·P5·P6·P7의 교훈):** 새로 연 서버 스트림은 **할 말이 생길 때까지 응답 헤더를 보내지 않는다.** 스파이크에서 `listen_v2(..)`를 부를 때도 `tokio::time::timeout(..)`으로 감싼다.
  - 실행 명령(버전마다 따로, 필터로 좁혀서):
    ```sh
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored batch:: --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored batch:: --test-threads=4
    ```
    마지막에는 필터 없이 전체를 두 버전에서 한 번씩 돌린다.
  - **오래 걸리는 실행은 백그라운드로 로그 파일에 흘리고 주기적으로 확인한다.** 전경에서 5분 넘게 기다리는 명령은 **금지**(WATCHDOG):
    ```sh
    bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p8 --test-threads=1 --nocapture > /tmp/p8-spike-107.log 2>&1' &
    ```
    그리고 `tail -40 /tmp/p8-spike-107.log`를 몇 분마다 본다. **돌고 있는 스위트를 죽이지 않는다**(엔진 컨테이너를 공유한다).
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - **부정 증명("핸들러가 두 번 불리지 않았다", "낮은 엔진에서는 배치가 오지 않는다")은 반드시 같은 창에서 발동했어야 할 관찰 가능한 대조군과 함께 둔다.**
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`.
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- 공개 항목에는 rustdoc(**컴파일되는** 예제 포함), 빌더·출력 타입에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **디스크:** 태스크를 시작할 때마다 `df -h /`. **여유가 10 GiB 미만이면 멈추고 보고한다.** 필요하면 `cargo clean -p hatchet-integration-tests`.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`).
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행은 백그라운드로 로그에 흘리고 주기적으로 확인하며, 중간 보고(스파이크 결과 표를 조금씩 채우는 것 포함)를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <kebab-topic>`로 조각을 추가한다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다. **이 단계에 깨는 변경은 없다**(전부 추가).

## 목 엔진(`MockEngine`) 확장

전부 Task 2에서 한다. 새 서비스도 새 스트림도 없다 — `Dispatcher`는 이미 `ListenV2`로 액션을 밀어 넣고 `SendBatchActionEvent`를 받아 기록한다.

1. **`MockEngine::push_batch_action(action_id, items, start) -> String`**: `START_BATCH` 액션을 조립해 `push_action`에 넘기고, **자기가 만든 `batch_id`를 돌려준다**(테스트가 보고된 이벤트와 짝지을 수 있도록). `items`는 `(id, input)` 쌍들이고 payload는 **Task 0 (b)가 덤프한 항목 스키마 그대로** 만든다(기본안: `{"<id>": {"payload": {"input": <input>}, "workflow_run_id": "<id>-run"}}`). `batch_size`는 항목 수, `batch_index`는 0, `batch_key`는 `start`에 없으므로 별도 인자 없이 `None`.
2. **`MockEngine::batch_events()`**: `requests_to::<BatchActionEvent>("SendBatchActionEvent")`의 이름 있는 얼굴. `wait_for_calls("SendBatchActionEvent", n)`은 이미 있으므로 따로 만들지 않는다.
3. **`Dispatcher::send_batch_action_event`가 답한다**(`dispatcher.rs:123-129`): `unsupported` 대신 `ActionEventResponse{tenant_id, worker_id}`. `fail_next("SendBatchActionEvent", status)`로 실패를 주입하는 길은 `enter`가 이미 제공한다.
4. **라우팅은 하지 않는다**(P5–P7과 같은 정책): 목은 배치를 만들지 않고 **테스트가 만든 `START_BATCH`를 그대로 흘려보낼 뿐**이다. 테스트는 "SDK가 무엇을 보냈는가"를 기록된 `BatchActionEvent`로 단언한다.

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/declare/options.rs` | (추가) 공개 `BatchConfig` — 빌더, 검증(`invalid_reason`), `to_proto(broadcast)` |
| `src/declare/task.rs` | `ErasedBatchHandler`, `BatchDef`, `TaskDef.batch`, `RegisteredAction.batch`, `TaskBuilder::{batch_handler, batch_broadcast_handler}` |
| `src/declare/workflow.rs` | `actions()`가 배치 핸들러를 넘긴다, `task_opts`가 `CreateTaskOpts.batch`를 채운다, `validate()`의 세 규칙(retries·훅·이름), `check_engine_features`의 배치 게이트 |
| `src/batch.rs` | (생성) 공개 `BatchInput<I>`·`BatchItem`·`BatchOutput<O>`·`BatchMemberId`, 항목 JSON 파싱(`BatchItems`), 단위 테스트 |
| `src/version.rs` | `BATCH_MIN_ENGINE_VERSION`(공개 상수) |
| `src/worker/batch.rs` | (생성) `BatchAction`(액션 → 항목·메타), `reconcile` 순수 함수, 단위 테스트 |
| `src/worker/events.rs` | `batch_started`·`batch_completed`·`batch_failed` |
| `src/worker/runner.rs` | `BatchReporter`, `dispatch`의 `StartBatch` 분기, `start_batch`/`run_batch`/`execute_batch`, 배치 실행의 장부 키 |
| `src/worker/mod.rs` | `batch_reporter(client)`, `Runner::new`에 전달, 배치 작업이 있는 워커의 게이트 로그 |
| `src/context.rs` | `Context`의 rustdoc에 "배치 핸들러에서 무엇이 무의미한가" 한 문단 |
| `src/lib.rs` | `BatchConfig`·`BatchInput`·`BatchItem`·`BatchOutput`·`BatchMemberId`·`BATCH_MIN_ENGINE_VERSION` 재노출, 크레이트 문서 한 문단 |
| `crates/hatchet-testkit/src/lib.rs` | `push_batch_action`, `batch_events` |
| `crates/hatchet-testkit/src/dispatcher.rs` | `send_batch_action_event`가 답한다 |
| `crates/hatchet-proto/tests/grpc_paths.rs` | `/Dispatcher/SendBatchActionEvent` 경로 테스트 |
| `tests/batch.rs` | (생성) 목 서버: 합격 기준 1–7 |
| `examples/batch.rs` | (생성) 배치 작업 하나 + 동시 트리거 다섯 |
| `examples/README.md`, `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap / 의도적 차이 / Known limitations |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | P8이 남기는 관찰 |
| `docs/2026-09-22-hatchet-rs-post-mvp.md` | P8 절을 "완료"로 |
| `…/tests/engine/spike_p8.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/batch.rs` | (생성) 합격 기준 8·9 |

---
### Task 0: 실제 엔진 스파이크 — 항목 JSON의 원문, 낮은 엔진의 진짜 동작, 보고 한 바퀴 (**Docker 필요**)

**왜:** P8에서 **엔진만 아는 것이 결정적이다.** 배치를 버퍼링하고 플러시하는 코드는 공식 저장소에 없고(proto와 SDK뿐), SDK 소스가 알려 주는 것은 "워커가 무엇을 보내는가"까지다. 그리고 P8에는 **소스가 서로 어긋나는 것**까지 있다: proto의 RPC 주석은 COMPLETED를 이 RPC로 보내지 않는다고 읽히는데 Go는 보낸다(`:25-26` vs `pkg/worker/worker.go:987-991`), 파이썬의 `BATCHING = "v0.88.1"`은 **아무도 읽지 않는 상수**다. 뒤 태스크가 분기할 수 있도록 **일곱 가지를 실측한다**:

1. **v0.80.0에서 무슨 일이 나는가** — `batch`가 붙은 `PutWorkflow`가 **수용되는가**, 그리고 실행을 트리거하면 **`START_BATCH`가 오는가 / 평범한 `START_STEP_RUN`이 실행마다 오는가 / 아무것도 안 오는가**. (게이트를 "오류"로 만들 근거가 여기 있다. 수용 ≠ 동작.)
2. **항목 JSON의 원문** — `action_payload`를 **바이트 그대로** 찍는다. `payload` 안쪽이 `{"input": …}`뿐인지, 평범한 액션처럼 `parents`·`step_run_errors`까지 있는지.
3. **`START_BATCH`가 나르는 나머지 필드** — `batch_id`·`batch_size`·`batch_index`·`batch_key`·`batch_start_payload{triggerReason, triggerTime, expectedSize}`, 그리고 **`task_run_external_id`·`workflow_run_id`·`job_id`·`retry_count`가 무엇으로 채워지는가**(「Corrections」 14번과 15번이 여기에 걸린다).
4. **`max_interval`만으로 플러시** — 3건만 트리거하고 기다리면 **얼마 뒤에** 오는가, 그때 `triggerReason`은 무엇인가(크기로 찬 배치의 값과 다른가).
5. **`batch_group_key`가 CEL인가** — `input.tenant`로 두 테넌트 4건을 트리거하면 **배치가 둘로 갈리는가**, `batch_key`에는 무엇이 오는가.
6. **보고 한 바퀴** — STARTED(빈 payload) → COMPLETED/FAILED 묶음 → **실행마다 결과가 맺히는가**, **보고에서 빠뜨린 항목은 어떻게 되는가**(영영 RUNNING? 스케줄 타임아웃? 몇 초?), `job_id`를 복사해 보내면 받아 주는가.
7. **재시도** — `retries: 1`인 배치 작업의 항목 하나를 `should_not_retry=false`로 FAILED 하면 **새 `START_BATCH`로 돌아오는가, 혼자 `START_STEP_RUN`으로 오는가, 안 오는가**. (배치 작업에 `retries`를 금지하는 근거가 되거나, 러너가 평범한 액션으로 온 배치 작업을 어떻게 다룰지가 여기서 갈린다.)

P1–P7의 교훈이 그대로 걸린다: **수용 ≠ 동작**, **부정 증명에는 대조군**, **실행별 사실은 id로 짝짓는다**, **새 스트림은 시간 제한 안에서 연다**, **기다림은 트리거 시각부터 잰다**.

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일을 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다. 뒤 태스크들은 그 절의 **결론 (a)–(g)** 를 근거로 분기한다.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/spike_p8.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: 이 계획 파일의 「Task 0 스파이크 결과」 절 (**남긴다**)

- [ ] 디스크를 본다. 10 GiB 미만이면 멈추고 보고한다.
  ```sh
  df -h /
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(알파벳 순서, `sticky` 앞):
  ```rust
  #[path = "engine/spike_p8.rs"]
  mod spike_p8;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p8.rs`를 만든다. **머리말과 원시 배선부터.** 배치 작업은 SDK가 아직 선언할 수 없으므로 워크플로·워커·액션 스트림·보고가 전부 손으로 만든 원시 프로토콜이다:
  ```rust
  //! P8 Task 0 spike: what the engine really does with a batch task — whether
  //! an older engine takes the registration and then does nothing, what the
  //! `START_BATCH` action carries (the verbatim item JSON above all), what
  //! flushes a batch and under which `triggerReason`, whether
  //! `batch_group_key` is a CEL expression, what `SendBatchActionEvent` does
  //! to each buffered run — including one deliberately left out of every
  //! report — and how a failed item comes back when the task has retries.
  //!
  //! Everything here is raw protocol: the SDK cannot declare a batch task
  //! yet. Deleted once its findings are recorded in
  //! `docs/plans/2026-09-25-p8-batch-tasks.md`.

  use std::collections::HashMap;
  use std::time::{Duration, Instant, SystemTime};

  use hatchet_client::{
      Client,
      hatchet_proto::{
          prost_types::Timestamp,
          root::{
              ActionEventResponse, AssignedAction, BatchActionEvent, BatchActionEventItem,
              StepActionEvent, StepActionEventType, WorkerListenRequest, WorkerRegisterRequest,
              dispatcher_client::DispatcherClient,
          },
          v1::{self, admin_service_client::AdminServiceClient,
               workflow_service_client::WorkflowServiceClient},
      },
      tonic::{Request, Status, transport::Channel},
  };
  use serde_json::{Value, json};
  use tokio::sync::mpsc;

  use crate::harness;

  /// How long a probe waits for the engine to assign anything at all. The
  /// engine buffers a batch before it assigns it, so this is well past the
  /// 20 s a v0.80.0 first assignment was measured taking in P6.
  const ASSIGN_BUDGET: Duration = Duration::from_secs(90);

  /// How long a probe waits for a run to reach a terminal state once the
  /// worker has reported it.
  const SETTLE_BUDGET: Duration = Duration::from_secs(90);

  /// How long a probe watches for something it expects **not** to come (a
  /// re-assignment, a second batch). Long enough that "nothing came" is worth
  /// writing down, short enough to keep the suite inside the watchdog.
  const QUIET_BUDGET: Duration = Duration::from_secs(60);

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
  ```

- [ ] 같은 파일에 **원시 워커**를 더한다. 배치 설정과 `retries`를 인자로 받아 한 작업짜리 워크플로를 등록하고, 그 액션을 서비스한다:
  ```rust
  /// One batch workflow and the raw worker that serves it.
  struct Spike {
      client: Client,
      channel: Channel,
      /// `<namespace><name>`.
      workflow: String,
      action: String,
      worker_id: String,
      assigned: mpsc::UnboundedReceiver<AssignedAction>,
      heartbeat: tokio_util::sync::CancellationToken,
  }

  impl Spike {
      /// Registers `<namespace><name>` with one task carrying `batch`, then
      /// registers a worker for it and opens the action stream.
      async fn start(
          engine: &harness::Engine,
          name: &str,
          batch: v1::TaskBatchConfig,
          retries: i32,
      ) -> Self {
          let namespace = harness::namespace(name);
          let client = engine.client(&namespace);
          let channel = channel(engine).await;
          let prefix = client.config().namespace().to_string();
          let workflow = format!("{prefix}{}", name.to_lowercase());
          let action = format!("{workflow}:run");

          let accepted = AdminServiceClient::new(channel.clone())
              .put_workflow(authed(
                  v1::CreateWorkflowVersionRequest {
                      name: workflow.clone(),
                      tasks: vec![v1::CreateTaskOpts {
                          readable_id: "run".to_string(),
                          action: action.clone(),
                          inputs: "{}".to_string(),
                          timeout: "300s".to_string(),
                          retries,
                          slot_requests: HashMap::from([("default".to_string(), 1)]),
                          batch: Some(batch.clone()),
                          ..Default::default()
                      }],
                      ..Default::default()
                  },
                  &client,
              ))
              .await;
          // Probe A's first question: is the registration even taken?
          println!(
              "[{name}] PutWorkflow with batch={batch:?} retries={retries} on {} -> {}",
              engine.version(),
              match &accepted {
                  Ok(_) => "accepted".to_string(),
                  Err(status) => format!("refused: {:?} {}", status.code(), status.message()),
              },
          );
          accepted.expect("the engine takes the registration (record it above if it does not)");

          let worker_id = DispatcherClient::new(channel.clone())
              .register(authed(
                  WorkerRegisterRequest {
                      worker_name: format!("spike-{name}"),
                      actions: vec![action.clone()],
                      slot_config: HashMap::from([("default".to_string(), 10)]),
                      ..Default::default()
                  },
                  &client,
              ))
              .await
              .expect("the engine registers the worker")
              .into_inner()
              .worker_id;

          let (tx, assigned) = mpsc::unbounded_channel();
          let mut actions = DispatcherClient::new(channel.clone())
              .listen_v2(authed(
                  WorkerListenRequest {
                      worker_id: worker_id.clone(),
                  },
                  &client,
              ))
              .await
              .expect("the engine opens the action stream")
              .into_inner();
          tokio::spawn(async move {
              while let Ok(Some(action)) = actions.message().await {
                  let _ = tx.send(action);
              }
          });

          let heartbeat = tokio_util::sync::CancellationToken::new();
          tokio::spawn({
              let (mut dispatcher, client, worker_id, stop) = (
                  DispatcherClient::new(channel.clone()),
                  client.clone(),
                  worker_id.clone(),
                  heartbeat.clone(),
              );
              async move {
                  while !stop.is_cancelled() {
                      let beat = hatchet_client::hatchet_proto::root::HeartbeatRequest {
                          worker_id: worker_id.clone(),
                          heartbeat_at: Some(Timestamp::from(SystemTime::now())),
                      };
                      let _ = dispatcher.heartbeat(authed(beat, &client)).await;
                      tokio::select! {
                          () = stop.cancelled() => break,
                          () = tokio::time::sleep(Duration::from_secs(4)) => {}
                      }
                  }
              }
          });

          Self { client, channel, workflow, action, worker_id, assigned, heartbeat }
      }

      /// Triggers one run and returns its workflow run id.
      async fn trigger(&self, input: Value) -> String {
          WorkflowServiceClient::new(self.channel.clone())
              .trigger_workflow(authed(
                  v1::TriggerWorkflowRequest {
                      name: self.workflow.clone(),
                      input: input.to_string(),
                      ..Default::default()
                  },
                  &self.client,
              ))
              .await
              .expect("the engine triggers the workflow")
              .into_inner()
              .workflow_run_id
      }

      /// Every action that arrives within `budget`, each one dumped verbatim.
      /// `since` is the *trigger* time, so the elapsed figures answer "how
      /// long after the trigger did the batch flush".
      async fn collect(&mut self, what: &str, since: Instant, budget: Duration) -> Vec<AssignedAction> {
          let deadline = tokio::time::Instant::now() + budget;
          let mut seen = Vec::new();
          loop {
              let next = tokio::time::timeout_at(deadline, self.assigned.recv()).await;
              match next {
                  Err(_) => break,
                  Ok(None) => break,
                  Ok(Some(action)) => {
                      dump(what, &action, since.elapsed());
                      seen.push(action);
                  }
              }
          }
          println!("[{what}] {} action(s) in {budget:?}", seen.len());
          seen
      }

      async fn report_batch(
          &self,
          action: &AssignedAction,
          kind: StepActionEventType,
          items: Vec<BatchActionEventItem>,
      ) -> Result<ActionEventResponse, Status> {
          let event = BatchActionEvent {
              worker_id: self.worker_id.clone(),
              // The one thing the milestone was unsure about: Go copies the
              // assigned action's job id (`pkg/worker/worker.go:949`).
              job_id: action.job_id.clone(),
              action_id: action.action_id.clone(),
              batch_id: action.batch_id.clone(),
              event_timestamp: Some(Timestamp::from(SystemTime::now())),
              event_type: kind as i32,
              items,
          };
          DispatcherClient::new(self.channel.clone())
              .send_batch_action_event(authed(event, &self.client))
              .await
              .map(tonic::Response::into_inner)
      }

      fn die(&self) {
          self.heartbeat.cancel();
      }
  }

  /// Everything one assigned action carries, verbatim. The payload is printed
  /// as the raw string *and* as parsed JSON: the raw string is the fact, the
  /// parse is the convenience.
  fn dump(what: &str, action: &AssignedAction, elapsed: Duration) {
      println!(
          "[{what}] +{elapsed:?} action_type={} action_id={} task_run={:?} workflow_run={:?} \
           job_id={:?} job_run={:?} task_id={:?} retry={} batch_id={:?} batch_size={:?} \
           batch_index={:?} batch_key={:?} start={:?}",
          action.action_type,
          action.action_id,
          action.task_run_external_id,
          action.workflow_run_id,
          action.job_id,
          action.job_run_id,
          action.task_id,
          action.retry_count,
          action.batch_id,
          action.batch_size,
          action.batch_index,
          action.batch_key,
          action.batch_start_payload,
      );
      println!("[{what}]   action_payload VERBATIM: {}", action.action_payload);
      match serde_json::from_str::<Value>(&action.action_payload) {
          Ok(parsed) => println!(
              "[{what}]   action_payload PARSED  : {}",
              serde_json::to_string_pretty(&parsed).unwrap_or_default()
          ),
          Err(error) => println!("[{what}]   action_payload is not JSON: {error}"),
      }
  }

  /// The ids of the items a `START_BATCH` carries, in the map's own order.
  fn item_ids(action: &AssignedAction) -> Vec<String> {
      serde_json::from_str::<serde_json::Map<String, Value>>(&action.action_payload)
          .map(|map| map.keys().cloned().collect())
          .unwrap_or_default()
  }

  fn config(max_size: i32) -> v1::TaskBatchConfig {
      v1::TaskBatchConfig { batch_max_size: max_size, ..Default::default() }
  }
  ```

- [ ] **Probe A — 등록이 수용되는가, 그리고 배정은 무엇으로 오는가**(두 버전 모두). 수용과 동작을 한 줄에 섞지 않는 것이 이 프로브의 전부다:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_a_registration_and_assignment() {
      let engine = harness::engine().await;
      let mut spike = Spike::start(engine, "spike-a", config(5), 0).await;

      let since = Instant::now();
      let mut runs = Vec::new();
      for n in 0..5 {
          runs.push(spike.trigger(json!({"n": n, "tenant": "acme"})).await);
      }
      println!("[A] triggered {runs:?}");

      let seen = spike.collect("A", since, ASSIGN_BUDGET).await;
      let batches = seen.iter().filter(|a| a.action_type == 3).count();
      let steps = seen.iter().filter(|a| a.action_type == 0).count();
      println!(
          "[A] on {}: {batches} START_BATCH, {steps} START_STEP_RUN, {} total",
          engine.version(),
          seen.len(),
      );
      spike.die();
  }
  ```
  **읽는 법:** v0.107.0에서 `batches == 1 && steps == 0`이면 배치가 동작한다. v0.80.0에서 `steps == 5`면 "등록은 받고 배치는 무시한다"(= 게이트가 없으면 배치 핸들러가 영영 안 불린다), `batches == 0 && steps == 0`이면 "실행이 영영 배정되지 않는다"(= 게이트가 더더욱 필요하다). 셋 중 무엇인지가 결론 (a)다.

- [ ] **Probe B — 항목 JSON의 원문**(Probe A의 덤프로 이미 찍히지만, 스키마를 **키 단위로** 단언 없이 기록한다):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_b_item_schema() {
      let engine = harness::engine().await;
      let mut spike = Spike::start(engine, "spike-b", config(2), 0).await;

      let since = Instant::now();
      let a = spike.trigger(json!({"n": 0, "tenant": "acme", "nested": {"k": [1, 2]}})).await;
      let b = spike.trigger(json!({"n": 1, "tenant": "acme"})).await;
      println!("[B] triggered {a} {b}");

      let seen = spike.collect("B", since, ASSIGN_BUDGET).await;
      let Some(batch) = seen.iter().find(|action| action.action_type == 3) else {
          println!("[B] no START_BATCH on {} — nothing more to read", engine.version());
          spike.die();
          return;
      };
      let items: serde_json::Map<String, Value> =
          serde_json::from_str(&batch.action_payload).expect("the payload is a JSON object");
      for (id, item) in &items {
          println!("[B] item key={id}");
          println!("[B]   value keys: {:?}", item.as_object().map(|o| o.keys().collect::<Vec<_>>()));
          println!("[B]   payload keys: {:?}",
              item.get("payload").and_then(Value::as_object).map(|o| o.keys().collect::<Vec<_>>()));
          println!("[B]   workflow_run_id: {:?}", item.get("workflow_run_id"));
          println!("[B]   payload.input : {:?}", item.pointer("/payload/input"));
      }
      // Does the map key equal one of the *task run* ids, and is the
      // workflow_run_id one of the ids the triggers returned?
      println!("[B] triggered workflow runs: {a}, {b}");
      println!("[B] item keys: {:?}", items.keys().collect::<Vec<_>>());
      spike.die();
  }
  ```

- [ ] **Probe C — `max_interval`만으로 플러시**(트리거 시각부터 잰다):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_c_max_interval() {
      let engine = harness::engine().await;
      let batch = v1::TaskBatchConfig {
          batch_max_size: 50,
          batch_max_interval_ms: Some(5_000),
          ..Default::default()
      };
      let mut spike = Spike::start(engine, "spike-c", batch, 0).await;

      let since = Instant::now();
      for n in 0..3 {
          spike.trigger(json!({"n": n})).await;
      }
      let seen = spike.collect("C", since, ASSIGN_BUDGET).await;
      for action in seen.iter().filter(|a| a.action_type == 3) {
          println!(
              "[C] flushed with {} item(s), start={:?}",
              item_ids(action).len(),
              action.batch_start_payload,
          );
      }
      spike.die();
  }
  ```
  **읽는 법:** `triggerReason`의 문자열을 **그대로** 표에 옮긴다(크기로 찬 Probe A의 값과 비교). `expectedSize`가 3인지 50인지도 적는다 — `BatchInput::expected_size()`의 rustdoc이 그 답에 달려 있다.

- [ ] **Probe D — `batch_group_key`가 CEL인가**:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_d_group_key() {
      let engine = harness::engine().await;
      let batch = v1::TaskBatchConfig {
          batch_max_size: 2,
          batch_max_interval_ms: Some(5_000),
          batch_group_key: Some("input.tenant".to_string()),
          ..Default::default()
      };
      let mut spike = Spike::start(engine, "spike-d", batch, 0).await;

      let since = Instant::now();
      for (n, tenant) in [(0, "acme"), (1, "acme"), (2, "globex"), (3, "globex")] {
          spike.trigger(json!({"n": n, "tenant": tenant})).await;
      }
      let seen = spike.collect("D", since, ASSIGN_BUDGET).await;
      for action in seen.iter().filter(|a| a.action_type == 3) {
          println!(
              "[D] batch_key={:?} size={:?} index={:?} inputs={:?}",
              action.batch_key,
              action.batch_size,
              action.batch_index,
              serde_json::from_str::<serde_json::Map<String, Value>>(&action.action_payload)
                  .map(|map| map.values().map(|v| v.pointer("/payload/input").cloned()).collect::<Vec<_>>()),
          );
      }
      spike.die();
  }
  ```
  **읽는 법:** 배치가 **둘**이고 각각 한 테넌트의 입력만 담으면 CEL이 평가된 것이다. 하나로 합쳐지면 리터럴 키로 쓰인 것이고, 그때는 `BatchConfig::group_key`의 rustdoc에서 "CEL"이라는 말을 빼고 실측을 적는다.

- [ ] **Probe E — 보고 한 바퀴, 그리고 빠뜨린 항목**(P8에서 가장 중요한 프로브):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_e_reporting_round_trip() {
      let engine = harness::engine().await;
      let mut spike = Spike::start(engine, "spike-e", config(3), 0).await;

      let since = Instant::now();
      let runs: Vec<String> = {
          let mut runs = Vec::new();
          for n in 0..3 {
              runs.push(spike.trigger(json!({"n": n})).await);
          }
          runs
      };
      let seen = spike.collect("E", since, ASSIGN_BUDGET).await;
      let Some(batch) = seen.iter().find(|action| action.action_type == 3).cloned() else {
          println!("[E] no START_BATCH on {}", engine.version());
          spike.die();
          return;
      };
      let ids = item_ids(&batch);
      assert!(ids.len() >= 3, "[E] expected three items, got {ids:?}");

      // STARTED for every item, with the *empty* payload this SDK sends
      // (Go sends "null" — Corrections 6).
      let started = spike
          .report_batch(
              &batch,
              StepActionEventType::StepEventTypeStarted,
              ids.iter()
                  .map(|id| BatchActionEventItem {
                      task_run_external_id: id.clone(),
                      event_payload: String::new(),
                      retry_count: None,
                      should_not_retry: None,
                  })
                  .collect(),
          )
          .await;
      println!("[E] STARTED (empty payloads) -> {started:?}");

      // One COMPLETED, one FAILED, and one **left out of every report**.
      let completed = spike
          .report_batch(
              &batch,
              StepActionEventType::StepEventTypeCompleted,
              vec![BatchActionEventItem {
                  task_run_external_id: ids[0].clone(),
                  event_payload: json!({"ok": ids[0]}).to_string(),
                  retry_count: None,
                  should_not_retry: None,
              }],
          )
          .await;
      println!("[E] COMPLETED item 0 -> {completed:?}");
      let failed = spike
          .report_batch(
              &batch,
              StepActionEventType::StepEventTypeFailed,
              vec![BatchActionEventItem {
                  task_run_external_id: ids[1].clone(),
                  event_payload: Value::String("item one said no".to_string()).to_string(),
                  retry_count: None,
                  should_not_retry: Some(true),
              }],
          )
          .await;
      println!("[E] FAILED item 1 (should_not_retry) -> {failed:?}");
      println!("[E] item 2 ({}) is deliberately never reported", ids[2]);

      // What each run looks like, sampled until nothing changes.
      let deadline = tokio::time::Instant::now() + SETTLE_BUDGET;
      loop {
          for run in &runs {
              match spike.client.runs().details(run).await {
                  Ok(details) => println!(
                      "[E] +{:?} run {run}: status={:?} tasks={:?}",
                      since.elapsed(),
                      details.status(),
                      details.tasks().map(|(name, task)| (name.to_string(), task.status()))
                          .collect::<Vec<_>>(),
                  ),
                  Err(error) => println!("[E] run {run}: details failed: {error}"),
              }
          }
          if tokio::time::Instant::now() >= deadline {
              break;
          }
          tokio::time::sleep(Duration::from_secs(10)).await;
      }

      // Does anything come back for the item nobody reported?
      let more = spike.collect("E-after", since, QUIET_BUDGET).await;
      println!("[E] {} action(s) after the reports", more.len());

      // Cheap extra: does the engine care about `job_id`?
      let blank_job = BatchActionEvent {
          worker_id: spike.worker_id.clone(),
          job_id: String::new(),
          action_id: batch.action_id.clone(),
          batch_id: batch.batch_id.clone(),
          event_timestamp: Some(Timestamp::from(SystemTime::now())),
          event_type: StepActionEventType::StepEventTypeStarted as i32,
          items: vec![BatchActionEventItem {
              task_run_external_id: ids[0].clone(),
              event_payload: String::new(),
              retry_count: None,
              should_not_retry: None,
          }],
      };
      let answer = DispatcherClient::new(spike.channel.clone())
          .send_batch_action_event(authed(blank_job, &spike.client))
          .await;
      println!("[E] STARTED with an EMPTY job_id -> {answer:?}");
      spike.die();
  }
  ```
  **읽는 법:** 항목 0이 `{"ok": …}`로 완료되고 항목 1이 실패하면 **와이어 한 바퀴가 닫힌다**. 항목 2가 `SETTLE_BUDGET` 내내 `RUNNING`이면 **빠뜨린 항목은 매달린다** → 「Corrections」 3번(빠진 항목을 FAILED로 보고한다)이 **필수 기능**이 된다. 무언가 다시 배정되면 그 액션 유형을 적는다.

- [ ] **Probe F — 항목의 재시도**(배치 작업에 `retries`를 금지할지, 러너가 평범한 액션을 받을 준비를 해야 할지):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_f_item_retry() {
      let engine = harness::engine().await;
      let mut spike = Spike::start(engine, "spike-f", config(2), 1).await;

      let since = Instant::now();
      for n in 0..2 {
          spike.trigger(json!({"n": n})).await;
      }
      let seen = spike.collect("F", since, ASSIGN_BUDGET).await;
      let Some(batch) = seen.iter().find(|action| action.action_type == 3).cloned() else {
          println!("[F] no START_BATCH on {}", engine.version());
          spike.die();
          return;
      };
      let ids = item_ids(&batch);
      let _ = spike
          .report_batch(
              &batch,
              StepActionEventType::StepEventTypeStarted,
              ids.iter().map(|id| BatchActionEventItem {
                  task_run_external_id: id.clone(),
                  event_payload: String::new(),
                  retry_count: None,
                  should_not_retry: None,
              }).collect(),
          )
          .await;
      // One retryable failure, one success, so "the retry came back" has a
      // control: item 0 must not come back.
      let _ = spike.report_batch(&batch, StepActionEventType::StepEventTypeCompleted, vec![
          BatchActionEventItem {
              task_run_external_id: ids[0].clone(),
              event_payload: json!({"ok": true}).to_string(),
              retry_count: None,
              should_not_retry: None,
          },
      ]).await;
      let _ = spike.report_batch(&batch, StepActionEventType::StepEventTypeFailed, vec![
          BatchActionEventItem {
              task_run_external_id: ids[1].clone(),
              event_payload: Value::String("try me again".to_string()).to_string(),
              retry_count: None,
              should_not_retry: Some(false),
          },
      ]).await;
      println!("[F] reported; item 1 ({}) asked to be retried", ids[1]);

      let again = spike.collect("F-retry", since, QUIET_BUDGET).await;
      for action in &again {
          println!(
              "[F] came back as action_type={} batch_id={:?} items={:?} retry={}",
              action.action_type, action.batch_id, item_ids(action), action.retry_count,
          );
      }
      println!("[F] {} action(s) after the failure", again.len());
      spike.die();
  }
  ```

- [ ] **Probe G — 게이트 임계값 좁히기 (선택).** 이미지가 빨리 받아지면(`docker manifest inspect`가 답하면) **Probe A만** 그 태그로 돌린다. 없으면 그대로 기록하고 넘어간다:
  ```sh
  for tag in v0.88.0 v0.88.1 v0.90.0; do
    docker manifest inspect ghcr.io/hatchet-dev/hatchet/hatchet-lite:$tag >/dev/null 2>&1 \
      && echo "$tag present" || echo "$tag absent"
  done
  bash -c 'HATCHET_LITE_VERSION=v0.88.1 cargo test -p hatchet-integration-tests --locked -- --ignored spike_a --test-threads=1 --nocapture > /tmp/p8-spike-881.log 2>&1' &
  ```
  **선택 사항이다.** 못 재면 `BATCH_MIN_ENGINE_VERSION`을 **파이썬이 적은 v0.88.1**에 두되, rustdoc에 "파이썬 SDK는 이 상수를 선언만 하고 강제하지 않는다; 우리가 실측한 것은 v0.80.0(실패)과 v0.107.0(성공) 두 점뿐"이라고 적는다(`IDEMPOTENCY_MIN_ENGINE_VERSION`과 같은 선례 — `version.rs:8-16`).

- [ ] **두 버전을 백그라운드로 돌리고 로그를 본다**(한 번에 하나씩):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_ --test-threads=1 --nocapture > /tmp/p8-spike-107.log 2>&1' &
  # 몇 분마다
  tail -60 /tmp/p8-spike-107.log
  bash -c 'HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_ --test-threads=1 --nocapture > /tmp/p8-spike-80.log 2>&1' &
  ```

- [ ] **「Task 0 스파이크 결과」 절의 표를 채우고 결론 (a)–(g)를 쓴다.** 관찰만 적는다. 돌리지 못한 칸은 `미실측`.

- [ ] 스파이크를 지운다:
  ```sh
  rm crates/hatchet-integration-tests/tests/engine/spike_p8.rs
  ```
  그리고 `crates/hatchet-integration-tests/tests/engine.rs`의 모듈 선언을 되돌린다.

- [ ] 검사(`cargo fmt --all --check`, `cargo clippy …`, `cargo test --workspace …`) + `git add -A`

---

## Task 0 스파이크 결과

> **채우는 규칙:** 관찰만 적는다. 돌리지 못한 칸은 `미실측`. **수용(`등록이 거부되지 않았다`)과 동작(`START_BATCH가 왔다`)을 절대 한 줄에 섞지 않는다.** 결론 (a)–(g)는 뒤 태스크가 근거로 삼으므로 **관찰에서 곧바로 따라 나오는 것만** 적는다.

> **실측 환경:** `crates/hatchet-integration-tests/tests/engine/spike_p8.rs`(태스크 끝에 삭제), 원시 `Dispatcher`·`v1.AdminService`·`v1.WorkflowService` 호출. 작업은 `CreateTaskOpts{batch: Some(...), slot_requests:{"default":1}}` 한 개짜리 워크플로, 워커는 `slot_config{"default":10}`. 각 버전을 별도 프로세스(별도 엔진)로 돌렸다. Probe A–F는 v0.107.0·v0.80.0에서 전수(각 6/6 통과), Probe G는 여덟 태그에서 Probe A만.

> **스파이크를 쓰며 먼저 배운 것(테스트 지침에 넣을 것):** `ListenV2`는 **워커에게 줄 액션이 생기기 전에는 응답 헤더를 보내지 않는다.** 트리거 전에 `listen_v2(..).await`를 기다리면 교착한다(첫 시도가 `PutWorkflow` 뒤에서 무한 대기했다). 스트림은 **spawn한 태스크 안에서 열고** `start`는 요청이 나가자마자 돌아와야 한다.

### Probe A — 등록 수용과 배정

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `batch`가 붙은 `PutWorkflow` | **수용됨(ACCEPTED)** | **수용됨(ACCEPTED)** |
| 5건 트리거 뒤 온 액션 수 / 유형 분포 | **1건, 전부 `action_type=3`(START_BATCH), START_STEP_RUN 0건** | **5건, 전부 `action_type=0`(START_STEP_RUN), START_BATCH 0건** |
| 첫 액션까지 걸린 시간(트리거 기준) | **+3.41 s** | +9.72 s |
| `START_BATCH`의 `batch_size` / `batch_index` / `batch_key` | **`None` / `None` / `Some("default")`** (group key 미설정인데도 `"default"`) | `None` / `None` / `None` (START_BATCH 없음) |
| `batch_start_payload{triggerReason, expectedSize}` | `Some({trigger_reason: "batch size threshold 5 reached", trigger_time: <ts>, expected_size: 5})` | `None` |
| `task_run_external_id` / `workflow_run_id` / `job_id` / `job_run_id` / `task_id` / `retry_count` | **전부 빈 문자열**, `retry_count = 0`. `job_name`·`task_name`도 빈 문자열, `additional_metadata`·`workflow_id`는 `None` | 평범한 작업과 똑같이 **전부 채워짐**(`task_run == workflow_run == job_run`, `job_id == task_id`, `job_name == task_name == "run"`) |
| 5개 실행의 상태 | 전부 `Running` | 전부 `Running` |

### Probe B — 항목 JSON의 원문

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `action_payload` 원문(한 항목만) | `{"8179240d-…":{"workflow_run_id":"8179240d-…","payload":{"input":{"n":0,"nested":{"k":[1,2]},"tenant":"acme"},"parents":{},"triggers":{"filter_payload":null},"overrides":null,"user_data":null,"triggered_by":"manual"}}}` | 해당 없음(START_BATCH 없음). 평범한 액션의 payload는 `{"input": {...}, "parents": {}, "triggers": {"filter_payload": null}, "overrides": null, "user_data": null, "triggered_by": "manual"}` |
| 항목 값의 키 집합 | **`["payload", "workflow_run_id"]`** | 해당 없음 |
| `payload`의 키 집합(`input`뿐인가) | **아니다.** `["input", "overrides", "parents", "triggered_by", "triggers", "user_data"]` — **평범한 액션 payload 그대로** | 해당 없음 |
| 맵 키가 task run external id인가 / `workflow_run_id`가 트리거의 반환값과 같은가 | 맵 키 == 항목의 `workflow_run_id` == 트리거가 돌려준 값(단일 작업 워크플로라 셋이 같다) | 해당 없음 |
| 중첩 입력이 그대로 오는가 | **그대로** (`{"n":0,"nested":{"k":[1,2]},"tenant":"acme"}`) | 해당 없음 |

### Probe C — `max_interval` 플러시

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 3건 트리거 → 플러시까지 걸린 시간 | **+6.03 s**(첫 트리거 기준, `batch_max_interval_ms = 5000`) | 배치 없음. 평범한 START_STEP_RUN 3건(`총 3 actions, 0 batches`) |
| `triggerReason` 원문 | **`"batch max interval 5s elapsed"`** (크기로 찬 배치는 `"batch size threshold 5 reached"` / `"… 2 reached"` — 설정한 `batch_max_size`가 문자열에 들어간다) | 해당 없음 |
| `expectedSize` | **3** — 실제로 모인 항목 수이지 `batch_max_size`(50)가 아니다 | 해당 없음 |
| 배치에 담긴 항목 수 | 3 (`batch_size` 필드는 여전히 `None`) | 해당 없음 |

### Probe D — `batch_group_key`

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 배치가 몇 개로 갈렸는가 | **2개**(둘 다 ~+0.94 s, `batch_id` 다름, 같은 워커에 동시 배정) | 0개 |
| `batch_key` 원문 | **`Some("acme")`, `Some("globex")`** — CEL의 **평가 결과값**(식이 아니다). group key 미설정이면 리터럴 `"default"` | `None` |
| 한 배치에 한 테넌트의 입력만 담겼는가 | **그렇다** — `acme` 배치는 `{"n":0,…}`+`{"n":1,…}`, `globex` 배치는 `{"n":2,…}`+`{"n":3,…}` | 해당 없음 |

### Probe E — 보고 한 바퀴

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `SendBatchActionEvent` STARTED(빈 payload)의 응답 | **`Ok(ActionEventResponse{tenant_id, worker_id})`** — 빈 `event_payload`와 **빈 `job_id`**(배정된 액션의 값 그대로)를 모두 받아들인다 | 해당 없음(START_BATCH 없음) |
| COMPLETED 한 항목 → 그 실행의 상태·출력 | **`Completed`**, 출력 **`{"ok":"5d0cf64b-…"}`**(보낸 payload 그대로) | 해당 없음 |
| FAILED(`should_not_retry=true`) 한 항목 → 그 실행의 상태·오류 | **`Failed`**, 오류 **`"\"item one said no\""`**(평범한 작업과 같이 따옴표가 남는다) | 해당 없음 |
| **보고에서 빠뜨린 항목**의 상태 | **148초 관찰 내내 `Running`** — 타임아웃도, 오류도, 출력도 없다(작업 타임아웃은 `300s`라 소진까지 본 것은 아니다) | 해당 없음 |
| 보고 뒤 60초 동안 새로 온 액션 | **0건** — 빠뜨린 항목은 **재배정되지 않는다** | 해당 없음 |
| `job_id`를 비워 보냈을 때 | **`Ok`**(`grpc-status: 0`). 애초에 배정된 액션의 `job_id`가 `""`라 **이 프로브의 모든 보고가 이미 빈 `job_id`였다** | 해당 없음 |

### Probe F — 항목의 재시도 (`batch_max_size=2`, `retries=1`)

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `should_not_retry=false`로 실패시킨 항목이 돌아오는가 / 몇 초 뒤 | **돌아온다.** 보고 뒤 약 10초(트리거 기준 +16.9 s) | 해당 없음(START_BATCH 없음) |
| 돌아온 액션의 `action_type` / `batch_id` / 항목 수 / `retry_count` | **`action_type=3`(새 `START_BATCH`)** / **새 `batch_id`**(`26e9a462-…` ≠ 원래 `2c09e7b1-…`) / **그 항목 하나뿐** / **`retry_count = 0`**. `batch_start_payload`는 `{trigger_reason: "batch max interval 1s elapsed", expected_size: 1}` — **`batch_max_interval_ms`를 설정하지 않았는데도** 1초 간격으로 플러시되었다(엔진의 기본 간격) | 해당 없음 |
| 대조군: 성공 보고한 항목은 돌아오지 않았는가 | **돌아오지 않았다** — 재배정된 배치에는 실패한 id 하나뿐이고, 성공한 실행은 `Completed`(출력 `{"ok":true}`)로 남았다 | 해당 없음 |

### Probe G — 게이트 임계값 (여덟 태그 전수)

**모든 태그가 `batch`가 붙은 `PutWorkflow`를 수용했다.** 갈리는 것은 그 뒤의 배정뿐이다.

| 태그 | 이미지 | Probe A 결과 |
|---|---|---|
| v0.80.0 | 로컬 | **0 START_BATCH, 5 START_STEP_RUN** |
| v0.88.0 | pull(~1분) | **0 START_BATCH, 5 START_STEP_RUN** |
| v0.88.1 | pull(~1분) | **0 START_BATCH, 5 START_STEP_RUN** |
| v0.90.0 | 로컬 | **0 START_BATCH, 5 START_STEP_RUN** |
| v0.95.0 | 로컬 | **0 START_BATCH, 5 START_STEP_RUN** |
| v0.96.0 | pull | **0 START_BATCH, 5 START_STEP_RUN** |
| **v0.97.0** | pull | **0 START_BATCH, 5 START_STEP_RUN** ← 배치가 **안 되는** 가장 높은 실측치 |
| **v0.98.0** | pull | **1 START_BATCH, 0 START_STEP_RUN** ← 배치가 **되는** 가장 낮은 실측치 |
| v0.101.0 | pull | **1 START_BATCH, 0 START_STEP_RUN** |
| v0.105.0 | pull | **1 START_BATCH, 0 START_STEP_RUN** |
| v0.107.0 | 로컬 | **1 START_BATCH, 0 START_STEP_RUN** |

**임계값은 `v0.98.0`이다.** 단조롭다: v0.97.0 이하는 전부 무시, v0.98.0 이상은 전부 배치. (`v0.97.1`은 ghcr에 없다. `v0.96.1`은 있으나 v0.97.0 음성보다 아래라 경계를 움직일 수 없어 돌리지 않았다.) **파이썬의 `MinEngineVersion.BATCHING = "v0.88.1"`은 실측과 어긋난다** — v0.88.1은 등록을 받고 평범한 step run을 배정한다(파이썬 코드가 그 상수를 읽지 않는다는 「사전 확인한 사실」과 일관된다).

### 결론 (뒤 태스크가 이 줄들을 근거로 삼는다)

- **(a) 낮은 엔진의 진짜 동작** — **등록은 수용되고 `batch`는 조용히 무시되며, 실행마다 평범한 `START_STEP_RUN`이 배정되어 `Running`이 된다.** 곧 실패 양상은 "배정이 영영 없다"(계획의 전제)가 **아니라** "배치 핸들러밖에 없는 액션 id로 단건 액션이 밀려든다"이다. 게이트는 여전히 필요하지만 — 없으면 SDK가 실행할 수 없는 액션을 받는다 — `BATCH_MIN_ENGINE_VERSION`의 rustdoc과 **합격 기준 9의 대조군**은 이 실측대로 적어야 한다. 기준 9의 대조군은 그대로 나온다: 낮은 엔진에서 트리거해 **평범한 `START_STEP_RUN`이 온다**(양성 대조)는 것과 **`START_BATCH`는 오지 않는다**를 같은 창에서 단언한다.
- **(b) 항목 JSON의 스키마** — `action_payload`는 **항목의 task run external id를 키로 하는 JSON 객체**이고, 값은 `{"workflow_run_id": "<id>", "payload": { … }}`이다. **`payload`는 `{"input": …}` 한 겹이 아니라 평범한 액션 payload 전체**(`input`·`parents`·`triggers`·`overrides`·`user_data`·`triggered_by`)다 — Go·Python 리더가 `input`만 읽는 것은 **그들의 선택**이지 와이어가 그것뿐이어서가 아니다. 중첩 입력은 그대로 온다. 우리 파서도 `workflow_run_id`와 `payload.input`만 읽고 **나머지는 무시한다**(기존 `ActionPayload`의 `#[serde(default)]` + 미지 키 무시가 이미 그렇다). **목의 `push_batch_action`은 실측한 전체 모양을 만들어야 한다**(기본안 `{"payload":{"input":…},"workflow_run_id":…}`보다 넓다).
- **(c) `START_BATCH`가 나르는 식별자** — `task_run_external_id`·`workflow_run_id`·`job_id`·`job_run_id`·`job_name`·`task_id`·`task_name`이 **전부 빈 문자열**, `retry_count`는 `0`, `additional_metadata`·`workflow_id`는 `None`. 뜻이 있는 것은 `action_id`·`batch_id`·`batch_key`·`batch_start_payload`뿐이다. ⇒ **「Corrections」 14번은 더 센 형태로 확정된다**: 배치 핸들러의 `Context::task_run_id`/`workflow_run_id`/`retry_count`는 **빈 문자열·0**이지 다른 항목의 값이 아니다(함정은 "틀린 값"이 아니라 "빈 값"이다). **15번도 확정**: 장부 키로 쓸 `task_run_external_id`가 아예 없으므로 `batch:<batch_id>`가 옳고, 관찰된 모든 배치에 `batch_id`가 `Some(..)`였다. 그리고 **`batch_size`·`batch_index`는 한 번도 채워지지 않았다**(`None`) — 크기로 가득 찬 배치에서도. 수는 `batch_start_payload.expected_size`에 있다. 따라서 「Corrections」 2번의 `BatchInput::batch_size`/`batch_index`는 **`Option`이어야 하고 "엔진이 채우지 않는다; `expected_size`/`len()`을 쓰라"고 적어야 한다**.
- **(d) 플러시 계기와 `triggerReason`** — 실측한 문자열은 두 가지: **`"batch size threshold <batch_max_size> reached"`**, **`"batch max interval <n>s elapsed"`**. `expected_size`는 **실제로 모인 수**(최대 50짜리에서 3). **`batch_max_interval_ms`를 설정하지 않아도** 재배정된 단건 배치가 `"batch max interval 1s elapsed"`로 플러시되었으므로 **엔진에 ~1초의 기본 간격이 있다** — "가득 찰 때까지 기다린다"고 문서에 쓰면 안 된다. 두 값 모두 **그대로 노출하고 파싱하지 않는다**(rustdoc에는 실측 예시로 인용).
- **(e) `batch_group_key`** — **CEL이 맞다.** `"input.tenant"`로 두 테넌트 4건이 **배치 둘로 갈렸고**, 각 배치는 자기 테넌트 입력만 담았으며 `batch_key`에는 **평가 결과값**(`"acme"`, `"globex"`)이 왔다. group key가 없으면 `batch_key`는 리터럴 `"default"`다. `BatchConfig::group_key`의 rustdoc에 `"input.tenant"` 예제를 그대로 싣는다.
- **(f) 보고 한 바퀴와 빠뜨린 항목** — 와이어 한 바퀴가 **닫힌다**: 빈 `event_payload` + 빈 `job_id`의 STARTED → `Ok`; COMPLETED → 그 실행이 정확히 그 출력으로 `Completed`; `should_not_retry=true`의 FAILED → 그 실행이 `Failed`(오류는 따옴표 포함 문자열 그대로). **보고에서 빠뜨린 항목은 148초 내내 `Running`이고 재배정도 되지 않는다.** ⇒ 「Corrections」 3번·4번("빠진 항목/역직렬화 실패 항목을 그 항목만 FAILED로 보고한다")은 **선택이 아니라 필수 기능**이다 — 없으면 핸들러가 항목 하나를 빠뜨렸을 때 그 호출자의 실행이 작업 타임아웃까지 매달린다. rustdoc·README에 적는다. `job_id`는 비워 보내도 되고(배정된 값 자체가 비어 있다), STARTED의 빈 payload도 받아들여지므로 `events::started`의 모양을 **그대로 쓰면 된다**(6번의 "안 받으면 `"null"`로" 분기는 불필요).
- **(g) 재시도와 게이트 임계값** — `should_not_retry=false`로 실패시킨 항목은 **새 `START_BATCH`로**, **새 `batch_id`**와 함께 **그 항목 하나만** 담겨 약 10초 뒤 돌아온다. 성공 보고한 항목은 돌아오지 않았다(대조군). ⇒ **러너에 단일 항목 `START_STEP_RUN` 경로는 필요 없다.** 재배정된 액션의 `retry_count`는 `0`이라 항목별 시도 횟수를 알려 주지 않으므로 **「Corrections」 5번(항목에 `retry_count`를 싣지 않는다)이 독립적으로 확정된다**. 게이트 값은 **`BATCH_MIN_ENGINE_VERSION = "v0.98.0"`** — 「Corrections」 8번이 제안한 v0.88.1이 **아니다**(실측으로 열 마이너 버전 차이). rustdoc에는 `IDEMPOTENCY_MIN_ENGINE_VERSION`처럼 **실측 경계(v0.97.0 음성 / v0.98.0 양성)** 와 **"임계값 아래에서도 엔진은 등록을 받아들이므로 SDK가 거절해야 한다"** 를 적는다. 또한 **엔진은 `retries: 1`을 그대로 존중해 재시도했다**(강제로 0으로 만들지 않는다) — 곧 「Corrections」 10번의 "0이 아닌 `retries`를 거절한다"는 **엔진 제약이 아니라 우리 정책**이고, 오류 메시지가 그렇게 말해야 한다.

---
### Task 1: 선언 — `BatchConfig`, `batch_handler`/`batch_broadcast_handler`, 검증, 버전 게이트 (합격 기준 1·7)

**왜:** 와이어로 나가는 것이 먼저다. 배치 작업의 **등록 요청 한 필드**(`CreateTaskOpts.batch`)와 **게이트**만 있으면 "엔진이 배치를 만들어 준다"까지가 끝나고, 그 뒤 태스크들은 도착한 `START_BATCH`를 다루는 일만 한다. 게이트를 여기서 세우는 이유는 「Corrections」 7번 — 배치 작업은 **선언만 보면 알 수 있어서** 워커를 띄우기 전에 막을 수 있고, 막지 않으면 그 작업의 실행은 **영영 배정되지 않는다**(Task 0 (a)가 그 모양을 기록한다).

**Files**
- modify: `crates/hatchet-client/src/declare/options.rs`(`BatchConfig`), `src/declare/task.rs`, `src/declare/workflow.rs`, `src/declare/mod.rs`(재노출), `src/version.rs`, `src/lib.rs`
- create: `crates/hatchet-client/src/batch.rs`(`BatchMemberId`·`BatchInput`·`BatchItem`·`BatchOutput`와 내부 타입들)
- create: `crates/hatchet-client/tests/batch.rs`(합격 기준 1·7)

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **먼저 실패하는 테스트.** `crates/hatchet-client/tests/batch.rs`를 만든다(`tests/worker.rs`의 도우미를 같은 모양으로 다시 쓴다):
  ```rust
  //! Batch tasks against the mock engine: the P8 acceptance criteria.

  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;

  use hatchet_client::hatchet_proto::v1::CreateWorkflowVersionRequest;
  use hatchet_client::{
      BatchConfig, BatchOutput, Client, Error, TaskBuilder, TaskError, TlsStrategy, Workflow,
  };
  use hatchet_testkit::MockEngine;
  use serde_json::{Value, json};

  fn client_for(engine: &MockEngine) -> Client {
      Client::builder()
          .token(engine.token())
          .namespace("dev")
          .tls(TlsStrategy::None)
          .build()
          .unwrap()
  }

  /// The `CreateTaskOpts` the worker sent for the one task it registered.
  fn registered_task(engine: &MockEngine) -> hatchet_client::hatchet_proto::v1::CreateTaskOpts {
      let request = engine
          .requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")
          .pop()
          .expect("one PutWorkflow");
      request.tasks.into_iter().next().expect("one task")
  }

  #[tokio::test]
  async fn a_batch_task_registers_its_batch_config() {
      let engine = MockEngine::start().await;
      let summarise = TaskBuilder::<Value, Value>::new("summarise")
          .batch_handler(
              BatchConfig::max_size(10)
                  .max_interval(Duration::from_secs(2))
                  .group_key("input.tenant")
                  .group_max_runs(3),
              |_ctx, _batch| async move { Ok(BatchOutput::new()) },
          );

      let _worker = client_for(&engine)
          .worker("w")
          .register(&summarise)
          .build()
          .await
          .unwrap();

      let batch = registered_task(&engine).batch.expect("the task carries a batch config");
      assert_eq!(batch.batch_max_size, 10);
      assert_eq!(batch.batch_max_interval_ms, Some(2_000));
      assert_eq!(batch.batch_group_key.as_deref(), Some("input.tenant"));
      assert_eq!(batch.batch_group_max_runs, Some(3));
      // Explicitly false rather than absent: the flag and the handler's
      // return type are one decision, so the wire says which one was made.
      assert_eq!(batch.broadcast_output, Some(false));
  }

  #[tokio::test]
  async fn a_broadcast_batch_task_says_so_on_the_wire() {
      let engine = MockEngine::start().await;
      let notify = TaskBuilder::<Value, Value>::new("notify").batch_broadcast_handler(
          BatchConfig::max_size(4),
          |_ctx, _batch| async move { Ok(json!({"sent": true})) },
      );

      let _worker = client_for(&engine).worker("w").register(&notify).build().await.unwrap();

      let batch = registered_task(&engine).batch.expect("a batch config");
      assert_eq!(batch.batch_max_size, 4);
      assert_eq!(batch.batch_max_interval_ms, None);
      assert_eq!(batch.batch_group_key, None);
      assert_eq!(batch.batch_group_max_runs, None);
      assert_eq!(batch.broadcast_output, Some(true));
  }

  #[tokio::test]
  async fn a_batch_task_still_asks_for_one_default_slot() {
      let engine = MockEngine::start().await;
      let task = TaskBuilder::<Value, Value>::new("t")
          .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
              Ok(BatchOutput::new())
          });

      let _worker = client_for(&engine).worker("w").register(&task).build().await.unwrap();

      // One `default` slot, exactly as an ordinary task asks for: a batch is
      // one unit of work for the worker, however many runs it answers for
      // (`sdks/python/hatchet_sdk/runnables/task.py:183-185`).
      let opts = registered_task(&engine);
      assert_eq!(opts.slot_requests.len(), 1);
      assert_eq!(opts.slot_requests.get("default"), Some(&1));
      assert!(!opts.is_durable);
      assert_eq!(opts.retries, 0);
  }

  #[tokio::test]
  async fn a_batch_task_is_refused_on_an_engine_that_cannot_batch() {
      let engine = MockEngine::start().await;
      engine.set_version("v0.88.0");
      let task = TaskBuilder::<Value, Value>::new("t")
          .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
              Ok(BatchOutput::new())
          });

      let error = client_for(&engine)
          .worker("w")
          .register(&task)
          .build()
          .await
          .unwrap_err();

      assert!(matches!(error, Error::UnsupportedFeature { .. }), "{error:?}");
      assert!(error.to_string().contains("batch"), "{error}");
      assert!(error.to_string().contains("v0.88.1"), "{error}");
      // Nothing was registered: a worker that cannot run its tasks must not
      // exist as far as the engine is concerned.
      assert!(engine.calls_to("PutWorkflow").is_empty());
      assert!(engine.calls_to("Register").is_empty());
  }

  #[tokio::test]
  async fn a_batch_task_registers_on_an_engine_that_can_batch() {
      let engine = MockEngine::start().await;
      engine.set_version("v0.88.1");
      let task = TaskBuilder::<Value, Value>::new("t")
          .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
              Ok(BatchOutput::new())
          });

      let _worker = client_for(&engine).worker("w").register(&task).build().await.unwrap();

      assert_eq!(engine.calls_to("PutWorkflow").len(), 1);
  }

  #[tokio::test]
  async fn an_invalid_batch_config_is_refused_before_the_engine_is_asked() {
      let engine = MockEngine::start().await;
      for (what, config) in [
          ("zero max size", BatchConfig::max_size(0)),
          ("zero interval", BatchConfig::max_size(2).max_interval(Duration::ZERO)),
          (
              "sub-millisecond interval",
              BatchConfig::max_size(2).max_interval(Duration::from_micros(500)),
          ),
          ("zero group max runs", BatchConfig::max_size(2).group_max_runs(0)),
          ("blank group key", BatchConfig::max_size(2).group_key("  ")),
      ] {
          let task = TaskBuilder::<Value, Value>::new("t")
              .batch_handler(config, |_ctx, _batch| async move { Ok(BatchOutput::new()) });
          let error = client_for(&engine)
              .worker("w")
              .register(&task)
              .build()
              .await
              .unwrap_err();
          assert!(matches!(error, Error::InvalidDeclaration(_)), "{what}: {error:?}");
      }
      assert!(engine.calls_to("PutWorkflow").is_empty());
  }

  #[tokio::test]
  async fn a_batch_task_with_retries_is_refused_rather_than_silently_forced_to_zero() {
      let engine = MockEngine::start().await;
      let task = TaskBuilder::<Value, Value>::new("t")
          .retries(3)
          .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
              Ok(BatchOutput::new())
          });

      let error = client_for(&engine)
          .worker("w")
          .register(&task)
          .build()
          .await
          .unwrap_err();

      assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
      assert!(error.to_string().contains("retries"), "{error}");
  }

  #[tokio::test]
  async fn a_batch_task_cannot_be_a_failure_hook() {
      let engine = MockEngine::start().await;
      let ordinary = TaskBuilder::<Value, Value>::new("work")
          .handler(|_ctx, input| async move { Ok(input) });
      let hook = TaskBuilder::<Value, Value>::new("cleanup")
          .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
              Ok(BatchOutput::new())
          });
      let workflow = Workflow::new("pipeline").task(&ordinary).on_failure(&hook);

      let error = client_for(&engine)
          .worker("w")
          .register(&workflow)
          .build()
          .await
          .unwrap_err();

      assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
      assert!(error.to_string().contains("on_failure"), "{error}");
  }

  #[tokio::test]
  async fn a_batch_task_can_be_a_task_of_a_workflow() {
      let engine = MockEngine::start().await;
      let first = TaskBuilder::<Value, Value>::new("first")
          .handler(|_ctx, input| async move { Ok(input) });
      let batched = TaskBuilder::<Value, Value>::new("batched")
          .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
              Ok(BatchOutput::new())
          });
      let workflow = Workflow::new("pipeline").task(&first).task(&batched);

      let _worker = client_for(&engine).worker("w").register(&workflow).build().await.unwrap();

      let request = engine
          .requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")
          .pop()
          .expect("one PutWorkflow");
      let batched = request.tasks.iter().find(|t| t.readable_id == "batched").unwrap();
      assert!(batched.batch.is_some());
      assert!(request.tasks.iter().find(|t| t.readable_id == "first").unwrap().batch.is_none());
  }
  ```
  ```sh
  cargo test -p hatchet-client --test batch 2>&1 | tail -20   # 컴파일 실패: BatchConfig 등이 없다
  ```

- [ ] **`src/batch.rs`를 만든다.** 공개 타입 셋과, 와이어 쪽 내부 타입들:
  ```rust
  //! Batch tasks: the items one `START_BATCH` carries, and the per-item
  //! results a handler sends back.
  //!
  //! A batch task is an ordinary task that Hatchet **buffers**: concurrent
  //! runs of it are held until the batch fills up or its interval runs out,
  //! and then the whole group is handed to one worker as a single action. The
  //! handler is called **once** with every buffered input and answers with one
  //! output per input, keyed by [`BatchMemberId`].

  use std::collections::BTreeMap;

  use serde::de::DeserializeOwned;
  use serde_json::Value;

  use crate::TaskError;

  /// Identifies one buffered run inside a batch: the **task run external id**
  /// of that run, as the engine keys the items it sends.
  ///
  /// A plain `String` alias, exactly as the official Go SDK defines it
  /// (`sdks/go/batch.go:5-7`), so the ids a handler reads out of a
  /// [`BatchInput`] can be used as map keys and put straight back into a
  /// [`BatchOutput`] without conversion.
  pub type BatchMemberId = String;

  /// What the engine said about the batch as a whole.
  #[derive(Clone, Debug, Default)]
  pub(crate) struct BatchMeta {
      pub(crate) batch_id: Option<String>,
      pub(crate) batch_key: Option<String>,
      pub(crate) batch_index: Option<i32>,
      pub(crate) batch_size: Option<i32>,
      pub(crate) trigger_reason: Option<String>,
      pub(crate) expected_size: Option<i32>,
  }

  /// One buffered item as it comes off the wire, before the handler's input
  /// type is known.
  #[derive(Clone, Debug)]
  pub(crate) struct RawItem {
      pub(crate) input: Value,
      pub(crate) workflow_run_id: String,
  }

  /// Everything one `START_BATCH` carries, decoded but still untyped.
  #[derive(Clone, Debug, Default)]
  pub(crate) struct BatchItems {
      pub(crate) meta: BatchMeta,
      pub(crate) items: BTreeMap<BatchMemberId, RawItem>,
  }

  /// What a batch handler ends up reporting: one outcome per member.
  pub(crate) type BatchReport = BTreeMap<BatchMemberId, Result<Value, TaskError>>;

  /// The buffered inputs of one batch, keyed by [`BatchMemberId`].
  ///
  /// Iteration order is by id, and it is stable: the map is a `BTreeMap`, so a
  /// handler that folds over a batch gets the same order every time.
  #[derive(Debug)]
  pub struct BatchInput<I> {
      meta: BatchMeta,
      items: BTreeMap<BatchMemberId, BatchItem<I>>,
  }

  /// One member of a [`BatchInput`]: its input, and the workflow run it came
  /// from.
  #[derive(Debug)]
  pub struct BatchItem<I> {
      input: I,
      workflow_run_id: String,
  }

  impl<I> BatchItem<I> {
      /// The buffered run's input.
      pub fn input(&self) -> &I {
          &self.input
      }

      /// The workflow run this item belongs to, as the engine sent it
      /// alongside the input.
      pub fn workflow_run_id(&self) -> &str {
          &self.workflow_run_id
      }
  }

  impl<I: DeserializeOwned> BatchInput<I> {
      /// Types the items of one batch.
      ///
      /// An item whose input does not deserialize into `I` is **not** passed
      /// to the handler: it comes back in the second half of the pair as a
      /// non-retryable failure of its own, so one malformed input cannot take
      /// the rest of the batch down with it.
      pub(crate) fn decode(raw: BatchItems) -> (Self, BatchReport) {
          let mut items = BTreeMap::new();
          let mut rejected = BatchReport::new();
          for (id, item) in raw.items {
              match serde_json::from_value::<I>(item.input) {
                  Ok(input) => {
                      items.insert(
                          id,
                          BatchItem { input, workflow_run_id: item.workflow_run_id },
                      );
                  }
                  Err(error) => {
                      rejected.insert(
                          id,
                          Err(TaskError::non_retryable(format!(
                              "the input does not match the task's input type: {error}"
                          ))),
                      );
                  }
              }
          }
          (Self { meta: raw.meta, items }, rejected)
      }
  }

  impl<I> BatchInput<I> {
      /// How many items the handler was given.
      pub fn len(&self) -> usize {
          self.items.len()
      }

      /// Whether the batch has no items the handler can read.
      pub fn is_empty(&self) -> bool {
          self.items.is_empty()
      }

      /// Every item's id and input, in id order.
      pub fn iter(&self) -> impl Iterator<Item = (&BatchMemberId, &I)> {
          self.items.iter().map(|(id, item)| (id, &item.input))
      }

      /// Every item, in id order, with the workflow run it came from.
      pub fn items(&self) -> impl Iterator<Item = (&BatchMemberId, &BatchItem<I>)> {
          self.items.iter()
      }

      /// Every member id, in order.
      pub fn ids(&self) -> impl Iterator<Item = &BatchMemberId> {
          self.items.keys()
      }

      /// One member's input, if the batch has it.
      pub fn get(&self, id: &str) -> Option<&I> {
          self.items.get(id).map(|item| &item.input)
      }

      /// The engine's id for this batch, for logs and traces.
      pub fn batch_id(&self) -> Option<&str> {
          self.meta.batch_id.as_deref()
      }

      /// The partition key this batch was grouped under, when the task
      /// declared a [`BatchConfig::group_key`](crate::BatchConfig::group_key).
      pub fn batch_key(&self) -> Option<&str> {
          self.meta.batch_key.as_deref()
      }

      /// Why the engine flushed this batch now.
      pub fn trigger_reason(&self) -> Option<&str> {
          self.meta.trigger_reason.as_deref()
      }

      /// How many items the engine expected this batch to hold.
      pub fn expected_size(&self) -> Option<i32> {
          self.meta.expected_size
      }

      /// This batch's index, as the engine numbers them.
      pub fn batch_index(&self) -> Option<i32> {
          self.meta.batch_index
      }

      /// How many items the engine says are in this batch. May differ from
      /// [`len`](Self::len), which counts only the items whose input decoded
      /// into `I`.
      pub fn batch_size(&self) -> Option<i32> {
          self.meta.batch_size
      }
  }

  impl<'a, I> IntoIterator for &'a BatchInput<I> {
      type Item = (&'a BatchMemberId, &'a I);
      type IntoIter = Box<dyn Iterator<Item = Self::Item> + 'a>;

      fn into_iter(self) -> Self::IntoIter {
          Box::new(self.iter())
      }
  }

  /// One output per batch member, as a batch handler answers.
  ///
  /// Every member of the [`BatchInput`] needs an entry: a member with none is
  /// reported **failed**, with a message saying the handler left it out,
  /// because the run behind it would otherwise wait for an answer that never
  /// comes. Entries for ids that were not in the batch are ignored with a
  /// warning.
  ///
  /// ```
  /// use hatchet_client::{BatchOutput, TaskError};
  ///
  /// let output = BatchOutput::new()
  ///     .ok("018f…-a", 41 + 1)
  ///     .fail("018f…-b", TaskError::non_retryable("no such account"));
  /// assert_eq!(output.len(), 2);
  /// ```
  #[must_use = "a batch output is the handler's answer; return it"]
  #[derive(Debug)]
  pub struct BatchOutput<O> {
      items: BTreeMap<BatchMemberId, Result<O, TaskError>>,
  }

  impl<O> BatchOutput<O> {
      /// An empty answer, to be filled in with [`ok`](Self::ok) and
      /// [`fail`](Self::fail).
      pub fn new() -> Self {
          Self { items: BTreeMap::new() }
      }

      /// This member's run succeeded with `value`.
      ///
      /// Setting the same id twice keeps the last value.
      pub fn ok(mut self, id: impl Into<BatchMemberId>, value: O) -> Self {
          self.items.insert(id.into(), Ok(value));
          self
      }

      /// This member's run failed. Whether the engine retries it follows
      /// [`TaskError::non_retryable`], exactly as for an ordinary task.
      pub fn fail(mut self, id: impl Into<BatchMemberId>, error: TaskError) -> Self {
          self.items.insert(id.into(), Err(error));
          self
      }

      /// How many members have an answer.
      pub fn len(&self) -> usize {
          self.items.len()
      }

      /// Whether no member has an answer yet.
      pub fn is_empty(&self) -> bool {
          self.items.is_empty()
      }

      pub(crate) fn into_items(self) -> BTreeMap<BatchMemberId, Result<O, TaskError>> {
          self.items
      }
  }

  impl<O> Default for BatchOutput<O> {
      fn default() -> Self {
          Self::new()
      }
  }

  /// Collects a handler's per-member results, so the common shape is one line:
  /// `batch.iter().map(|(id, input)| (id.clone(), f(input))).collect()`.
  impl<O> FromIterator<(BatchMemberId, O)> for BatchOutput<O> {
      fn from_iter<T: IntoIterator<Item = (BatchMemberId, O)>>(iter: T) -> Self {
          Self { items: iter.into_iter().map(|(id, value)| (id, Ok(value))).collect() }
      }
  }
  ```

- [ ] **`src/batch.rs`에 단위 테스트**를 붙인다(타입만으로 확인되는 것들):
  ```rust
  #[cfg(test)]
  mod tests {
      use super::*;
      use serde_json::json;

      fn raw(items: &[(&str, Value)]) -> BatchItems {
          BatchItems {
              meta: BatchMeta { batch_id: Some("b-1".to_string()), ..BatchMeta::default() },
              items: items
                  .iter()
                  .map(|(id, input)| {
                      (
                          (*id).to_string(),
                          RawItem {
                              input: input.clone(),
                              workflow_run_id: format!("{id}-run"),
                          },
                      )
                  })
                  .collect(),
          }
      }

      #[test]
      fn decoding_types_every_item_and_keeps_the_ids() {
          let (input, rejected) =
              BatchInput::<u32>::decode(raw(&[("a", json!(1)), ("b", json!(2))]));

          assert!(rejected.is_empty());
          assert_eq!(input.len(), 2);
          assert_eq!(input.get("a"), Some(&1));
          assert_eq!(
              input.iter().map(|(id, value)| (id.as_str(), *value)).collect::<Vec<_>>(),
              vec![("a", 1), ("b", 2)],
          );
          assert_eq!(input.batch_id(), Some("b-1"));
          assert_eq!(
              input.items().map(|(_, item)| item.workflow_run_id()).collect::<Vec<_>>(),
              vec!["a-run", "b-run"],
          );
      }

      /// One malformed input must not cost the other items their outputs:
      /// they are independent runs that happened to be buffered together.
      #[test]
      fn an_item_that_does_not_match_the_input_type_fails_alone() {
          let (input, rejected) = BatchInput::<u32>::decode(raw(&[
              ("a", json!(1)),
              ("b", json!("not a number")),
          ]));

          assert_eq!(input.len(), 1);
          assert!(input.get("b").is_none());
          let error = rejected.get("b").expect("b was rejected").as_ref().unwrap_err();
          assert!(!error.is_retryable(), "{error}");
          assert!(error.message().contains("input type"), "{error}");
      }

      #[test]
      fn an_output_is_collected_or_built() {
          let built = BatchOutput::new().ok("a", 1).fail("b", TaskError::new("no"));
          assert_eq!(built.len(), 2);

          let collected: BatchOutput<u32> =
              [("a".to_string(), 1), ("b".to_string(), 2)].into_iter().collect();
          assert_eq!(collected.len(), 2);
          assert_eq!(collected.into_items().get("a").unwrap().as_ref().unwrap(), &1);
      }

      #[test]
      fn setting_a_member_twice_keeps_the_last_answer() {
          let output = BatchOutput::new().ok("a", 1).ok("a", 2);
          assert_eq!(output.len(), 1);
          assert_eq!(output.into_items().get("a").unwrap().as_ref().unwrap(), &2);
      }
  }
  ```

- [ ] **`src/declare/options.rs`에 `BatchConfig`를 더한다**(`Concurrency`와 같은 소비형 빌더):
  ```rust
  /// How Hatchet buffers concurrent runs of one task into a batch.
  ///
  /// A batch task's runs are **held by the engine** until the batch fills up
  /// ([`max_size`](Self::max_size)) or its interval runs out
  /// ([`max_interval`](Self::max_interval)), and the whole group is then given
  /// to one worker as a single action. The handler is called once and answers
  /// with one output per buffered run.
  ///
  /// Needs an engine of at least
  /// [`BATCH_MIN_ENGINE_VERSION`](crate::BATCH_MIN_ENGINE_VERSION); a worker
  /// registering a batch task on an older one is refused by
  /// [`WorkerBuilder::build`](crate::WorkerBuilder::build).
  ///
  /// ```
  /// use std::time::Duration;
  ///
  /// use hatchet_client::{BatchConfig, BatchOutput, TaskBuilder};
  ///
  /// let embed = TaskBuilder::<String, usize>::new("embed").batch_handler(
  ///     BatchConfig::max_size(32)
  ///         .max_interval(Duration::from_millis(200))
  ///         .group_key("input.tenant"),
  ///     |_ctx, batch| async move {
  ///         Ok(batch.iter().map(|(id, text)| (id.clone(), text.len())).collect())
  ///     },
  /// );
  /// # let _ = embed;
  /// ```
  #[derive(Clone, Debug)]
  #[must_use = "a batch config configures nothing until a task is declared with it"]
  pub struct BatchConfig {
      max_size: u32,
      max_interval: Option<Duration>,
      group_key: Option<String>,
      group_max_runs: Option<u32>,
  }

  impl BatchConfig {
      /// Buffer at most `max_size` runs before handing the batch to a worker.
      /// Required, and at least 1.
      pub fn max_size(max_size: u32) -> Self {
          Self { max_size, max_interval: None, group_key: None, group_max_runs: None }
      }

      /// Hand over a partly filled batch after this long rather than waiting
      /// for [`max_size`](Self::max_size).
      ///
      /// The engine takes whole milliseconds, so anything shorter than one is
      /// an [`Error::InvalidDeclaration`](crate::Error::InvalidDeclaration)
      /// rather than a silent zero (which the engine reads as "no interval").
      pub fn max_interval(mut self, interval: Duration) -> Self {
          self.max_interval = Some(interval);
          self
      }

      /// Split the buffered runs into independent batches by the value of a
      /// CEL expression over each run's input, such as `input.tenant`, so one
      /// tenant's runs are never mixed into another's
      /// (`pkg/client/types/batch.go:18-20`).
      pub fn group_key(mut self, expression: impl Into<String>) -> Self {
          self.group_key = Some(expression.into());
          self
      }

      /// How many batches of one group may run at once.
      pub fn group_max_runs(mut self, max_runs: u32) -> Self {
          self.group_max_runs = Some(max_runs);
          self
      }

      /// Why this configuration cannot be registered, if it cannot.
      pub(crate) fn invalid_reason(&self) -> Option<String> {
          if self.max_size == 0 {
              return Some(
                  "a batch config needs a max size of at least 1; the engine buffers nothing \
                   with a size of zero"
                      .to_string(),
              );
          }
          if let Some(interval) = self.max_interval {
              if interval.is_zero() {
                  return Some(
                      "a batch interval of zero is not an interval; leave it unset to flush \
                       only when the batch is full"
                          .to_string(),
                  );
              }
              if interval.as_millis() == 0 {
                  return Some(format!(
                      "a batch interval of {interval:?} rounds down to zero milliseconds, which \
                       the engine reads as no interval at all; use at least 1ms"
                  ));
              }
              if i32::try_from(interval.as_millis()).is_err() {
                  return Some(format!(
                      "a batch interval of {interval:?} is longer than the engine's limit of \
                       about 24 days"
                  ));
              }
          }
          if self.group_max_runs == Some(0) {
              return Some(
                  "a batch group max runs of zero would let no batch of a group run".to_string(),
              );
          }
          if self.group_key.as_ref().is_some_and(|key| key.trim().is_empty()) {
              return Some("a batch group key is a CEL expression and cannot be blank".to_string());
          }
          None
      }

      /// The registration field. `broadcast_output` comes from the handler
      /// that was attached, never from the caller: the flag and the handler's
      /// return type are one decision.
      pub(crate) fn to_proto(&self, broadcast_output: bool) -> v1::TaskBatchConfig {
          v1::TaskBatchConfig {
              batch_max_size: saturating_i32(self.max_size),
              batch_max_interval_ms: self
                  .max_interval
                  .map(|interval| i32::try_from(interval.as_millis()).unwrap_or(i32::MAX)),
              batch_group_key: self.group_key.clone(),
              batch_group_max_runs: self.group_max_runs.map(saturating_i32),
              broadcast_output: Some(broadcast_output),
          }
      }
  }
  ```
  그리고 같은 파일의 `mod tests`에 경계값 테스트를 붙인다:
  ```rust
  #[test]
  fn a_batch_config_maps_to_the_registration_field() {
      let proto = BatchConfig::max_size(10)
          .max_interval(Duration::from_secs(2))
          .group_key("input.tenant")
          .group_max_runs(3)
          .to_proto(false);
      assert_eq!(proto.batch_max_size, 10);
      assert_eq!(proto.batch_max_interval_ms, Some(2_000));
      assert_eq!(proto.batch_group_key.as_deref(), Some("input.tenant"));
      assert_eq!(proto.batch_group_max_runs, Some(3));
      assert_eq!(proto.broadcast_output, Some(false));
  }

  #[test]
  fn a_batch_config_rejects_what_the_engine_would_read_as_nothing() {
      assert!(BatchConfig::max_size(0).invalid_reason().is_some());
      assert!(BatchConfig::max_size(1).max_interval(Duration::ZERO).invalid_reason().is_some());
      assert!(
          BatchConfig::max_size(1)
              .max_interval(Duration::from_micros(999))
              .invalid_reason()
              .is_some()
      );
      assert!(BatchConfig::max_size(1).group_max_runs(0).invalid_reason().is_some());
      assert!(BatchConfig::max_size(1).group_key(" ").invalid_reason().is_some());
      assert!(BatchConfig::max_size(1).max_interval(Duration::from_millis(1)).invalid_reason().is_none());
  }
  ```

- [ ] **`src/declare/task.rs`:** 지워진 손잡이 하나와 새 손잡이 둘.
  ```rust
  /// A batch handler with its types erased at the JSON boundary: it takes the
  /// items of one `START_BATCH` and answers with one outcome per member.
  #[allow(clippy::type_complexity)]
  pub(crate) type ErasedBatchHandler = Arc<
      dyn Fn(Context, BatchItems) -> Pin<Box<dyn Future<Output = Result<BatchReport, TaskError>> + Send>>
          + Send
          + Sync,
  >;

  /// What a batch task adds to a declaration.
  #[derive(Clone)]
  pub(crate) struct BatchDef {
      pub(crate) config: BatchConfig,
      /// Whether the handler answers with one value for the whole batch.
      pub(crate) broadcast: bool,
      pub(crate) handler: ErasedBatchHandler,
  }
  ```
  `TaskDef`에 `pub(crate) batch: Option<BatchDef>`, `RegisteredAction`에 `pub(crate) batch: Option<ErasedBatchHandler>`를 더하고, 기존 `handler`/`durable_handler`는 `batch: None`을 채운다.

- [ ] **`TaskBuilder::batch_handler`**(비-broadcast). 항목별 입력 디코드 → 핸들러 한 번 → 출력 직렬화까지가 이 래퍼의 전부다:
  ```rust
  /// Attaches a **batch** handler and finishes the declaration.
  ///
  /// Hatchet buffers concurrent runs of this task and hands the whole group to
  /// one worker at once: the handler is called **once** with every buffered
  /// input, keyed by [`BatchMemberId`], and answers with one output per input.
  ///
  /// Each member's output is reported to the engine separately, so the runs
  /// behind them complete (or fail) independently. A member the handler leaves
  /// out of the [`BatchOutput`] is reported **failed** rather than left
  /// waiting, and a member whose input does not deserialize into `I` fails on
  /// its own without touching the rest of the batch.
  ///
  /// Batch tasks need an engine of at least
  /// [`BATCH_MIN_ENGINE_VERSION`](crate::BATCH_MIN_ENGINE_VERSION), cannot set
  /// [`retries`](Self::retries) (the engine buffers, it does not re-batch), and
  /// cannot be durable — a durable handler is a different method, so that last
  /// one is a compile error rather than a rule.
  ///
  /// ```
  /// use hatchet_client::{BatchConfig, BatchOutput, TaskBuilder, TaskError};
  ///
  /// let lengths = TaskBuilder::<String, usize>::new("lengths").batch_handler(
  ///     BatchConfig::max_size(16),
  ///     |_ctx, batch| async move {
  ///         let mut output = BatchOutput::new();
  ///         for (id, text) in batch.iter() {
  ///             if text.is_empty() {
  ///                 output = output.fail(id.clone(), TaskError::non_retryable("empty"));
  ///             } else {
  ///                 output = output.ok(id.clone(), text.len());
  ///             }
  ///         }
  ///         Ok(output)
  ///     },
  /// );
  /// # let _ = lengths;
  /// ```
  pub fn batch_handler<F, Fut>(self, config: BatchConfig, handler: F) -> Task<I, O>
  where
      F: Fn(Context, BatchInput<I>) -> Fut + Send + Sync + 'static,
      Fut: Future<Output = Result<BatchOutput<O>, TaskError>> + Send + 'static,
      I: DeserializeOwned + Send + 'static,
      O: Serialize + 'static,
  {
      let handler = Arc::new(handler);
      let erased: ErasedBatchHandler = Arc::new(move |context, raw| {
          let handler = Arc::clone(&handler);
          Box::pin(async move {
              let (input, mut report) = BatchInput::<I>::decode(raw);
              // Called even when every input was rejected, so "the handler
              // runs exactly once per batch" holds without exceptions.
              let output = handler(context, input).await?;
              for (id, result) in output.into_items() {
                  let value = result.and_then(|value| {
                      serde_json::to_value(value).map_err(|e| {
                          TaskError::non_retryable(format!(
                              "the output could not be serialized to JSON: {e}"
                          ))
                      })
                  });
                  report.insert(id, value);
              }
              Ok(report)
          })
      });
      self.into_batch_task(config, false, erased)
  }
  ```

- [ ] **`TaskBuilder::batch_broadcast_handler`**(broadcast). 하나의 출력을 **디코드에 성공한 모든 항목**에 복제한다(거절된 항목은 이미 실패다):
  ```rust
  /// Attaches a batch handler that answers with **one value for the whole
  /// batch**, which every buffered run receives as its output.
  ///
  /// For work that is the same for every caller — a cache warm-up, a shared
  /// lookup — where per-member outputs would be the same value repeated. The
  /// registration says so (`broadcast_output`), so the engine and the handler
  /// never disagree about the shape of the answer.
  ///
  /// A member whose input does not deserialize into `I` still fails on its own
  /// and does **not** receive the broadcast value.
  ///
  /// ```
  /// use hatchet_client::{BatchConfig, TaskBuilder};
  ///
  /// let refresh = TaskBuilder::<String, String>::new("refresh").batch_broadcast_handler(
  ///     BatchConfig::max_size(64),
  ///     |_ctx, batch| async move { Ok(format!("refreshed for {} callers", batch.len())) },
  /// );
  /// # let _ = refresh;
  /// ```
  pub fn batch_broadcast_handler<F, Fut>(self, config: BatchConfig, handler: F) -> Task<I, O>
  where
      F: Fn(Context, BatchInput<I>) -> Fut + Send + Sync + 'static,
      Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
      I: DeserializeOwned + Send + 'static,
      O: Serialize + 'static,
  {
      let handler = Arc::new(handler);
      let erased: ErasedBatchHandler = Arc::new(move |context, raw| {
          let handler = Arc::clone(&handler);
          Box::pin(async move {
              let (input, mut report) = BatchInput::<I>::decode(raw);
              let members: Vec<BatchMemberId> = input.ids().cloned().collect();
              let output = handler(context, input).await?;
              let value = serde_json::to_value(output).map_err(|e| {
                  TaskError::non_retryable(format!(
                      "the output could not be serialized to JSON: {e}"
                  ))
              })?;
              for id in members {
                  report.insert(id, Ok(value.clone()));
              }
              Ok(report)
          })
      });
      self.into_batch_task(config, true, erased)
  }

  /// The half both batch handlers share: a `Task` whose ordinary handler can
  /// only ever be reached by mistake.
  fn into_batch_task(
      self,
      config: BatchConfig,
      broadcast: bool,
      handler: ErasedBatchHandler,
  ) -> Task<I, O> {
      let name = self.name;
      // A batch task is assigned as `START_BATCH`, never as `START_STEP_RUN`.
      // If one ever arrives anyway — an engine that took the registration and
      // ignored the batch config — failing it by name is far better than
      // running a handler that was written for a whole batch.
      let stub_name = name.clone();
      let stub: ErasedHandler = Arc::new(move |_context, _input| {
          let name = stub_name.clone();
          Box::pin(async move {
              Err(TaskError::non_retryable(format!(
                  "`{name}` is a batch task, but this run was assigned as an ordinary task run; \
                   the engine this worker is connected to does not batch it"
              )))
          })
      });
      Task {
          def: TaskDef {
              name,
              options: self.options,
              parents: Vec::new(),
              handler: stub,
              durable: false,
              batch: Some(BatchDef { config, broadcast, handler }),
          },
          standalone: self.standalone,
          _types: PhantomData,
      }
  }
  ```
  > **Task 0 (g)에 따른 분기:** 실패한 항목이 **평범한 `START_STEP_RUN`으로 돌아온다면** 이 스텁은 그 재시도를 전부 실패시킨다. 그때는 Task 3에서 스텁을 **단일 항목 경로**(항목 하나짜리 `BatchInput`을 만들어 배치 핸들러를 부르고 그 하나의 결과를 평범한 `StepActionEvent`로 보고)로 바꾸고, 그 이유를 주석에 적는다.

- [ ] **`src/declare/workflow.rs`:** 네 곳.
  1. `actions()`의 `RegisteredAction`에 `batch: task.batch.as_ref().map(|batch| Arc::clone(&batch.handler))`.
  2. `task_opts`에 `batch: task.batch.as_ref().map(|batch| batch.config.to_proto(batch.broadcast))`.
  3. `check_engine_features`에 배치 게이트:
     ```rust
     if self.declared_tasks().any(|task| task.batch.is_some()) {
         crate::version::ensure_feature(
             "batch tasks",
             crate::version::BATCH_MIN_ENGINE_VERSION,
             engine_version,
         )?;
     }
     ```
  4. `validate()`의 eviction 루프 바로 뒤(`:628` 다음)에 배치 규칙 셋:
     ```rust
     // A batch task says three things the rest of a declaration cannot
     // contradict, and each contradiction is silent if it is allowed
     // through: a bad config makes the engine buffer nothing, `retries`
     // would be forced to zero by the official SDKs without a word
     // (`sdks/go/batch_task_test.go:75-87`), and a batched hook has no
     // meaning the engine documents.
     for task in self.declared_tasks() {
         let Some(batch) = &task.batch else {
             continue;
         };
         if let Some(reason) = batch.config.invalid_reason() {
             return Err(Error::InvalidDeclaration(format!(
                 "task `{}` in workflow `{name}`: {reason}",
                 task.name
             )));
         }
         if task.options.retries != 0 {
             return Err(Error::InvalidDeclaration(format!(
                 "task `{}` in workflow `{name}` is a batch task with retries \
                  ({}); the engine buffers a batch once and does not re-batch a \
                  failed member, so the official SDKs force retries to zero — this \
                  SDK refuses the declaration instead of quietly changing it",
                 task.name, task.options.retries
             )));
         }
     }
     for (label, hooks) in [
         ("on_failure", &self.on_failure),
         ("on_success", &self.on_success),
     ] {
         if let Some(hook) = hooks.iter().find(|hook| hook.batch.is_some()) {
             return Err(Error::InvalidDeclaration(format!(
                 "the {label} task `{}` of workflow `{name}` is a batch task; a \
                  hook runs because one particular run ended, so there is nothing \
                  to batch it with",
                 hook.name
             )));
         }
     }
     ```

- [ ] **`src/version.rs`에 상수**를 더한다:
  ```rust
  /// The oldest engine that batches a task's runs.
  ///
  /// The value the official Python SDK writes down
  /// (`sdks/python/hatchet_sdk/engine_version.py:10`, `BATCHING = "v0.88.1"`)
  /// — **declared but never read**: a full grep of that SDK finds no code that
  /// checks it, and the Go SDK has no batching constant at all. So this is a
  /// documented value rather than an enforced one upstream, and what was
  /// measured here is the two ends: on v0.80.0 <!-- Task 0 (a)의 한 문장 -->,
  /// on v0.107.0 a batch is buffered and assigned as one `START_BATCH`.
  ///
  /// A worker registering a batch task on anything older is refused by
  /// [`WorkerBuilder::build`](crate::WorkerBuilder::build) with
  /// [`Error::UnsupportedFeature`](crate::Error::UnsupportedFeature): an engine
  /// that ignores the field leaves those runs unbatched, and a worker that
  /// looks healthy while its batch handler is never called is worse than one
  /// that refuses to start.
  pub const BATCH_MIN_ENGINE_VERSION: &str = "v0.88.1";
  ```
  단위 테스트 하나(같은 파일의 `mod tests`):
  ```rust
  #[test]
  fn the_batch_gate_names_the_feature_and_both_versions() {
      let err = ensure_feature("batch tasks", BATCH_MIN_ENGINE_VERSION, "v0.88.0").unwrap_err();
      let message = err.to_string();
      assert!(message.contains("batch"), "{message}");
      assert!(message.contains("v0.88.0"), "{message}");
      assert!(message.contains("v0.88.1"), "{message}");
      ensure_feature("batch tasks", BATCH_MIN_ENGINE_VERSION, "v0.88.1").unwrap();
      ensure_feature("batch tasks", BATCH_MIN_ENGINE_VERSION, "v0.107.0").unwrap();
  }
  ```

- [ ] **`src/lib.rs`:** `mod batch;`를 더하고 재노출한다.
  ```rust
  pub use batch::{BatchInput, BatchItem, BatchMemberId, BatchOutput};
  pub use declare::{BatchConfig, /* 기존 목록 */};
  pub use version::{
      BATCH_MIN_ENGINE_VERSION, DURABLE_SPAWN_MIN_ENGINE_VERSION, IDEMPOTENCY_MIN_ENGINE_VERSION,
      MIN_ENGINE_VERSION,
  };
  ```
  `declare/mod.rs`에서도 `pub use options::BatchConfig;`.

- [ ] 테스트를 통과시킨다:
  ```sh
  cargo test -p hatchet-client --test batch 2>&1 | tail -20
  cargo test -p hatchet-client batch 2>&1 | tail -20
  ```

- [ ] 검사 + `git add -A`:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  git add -A
  ```

---
### Task 2: 목 엔진이 `START_BATCH`를 밀어 넣고 `SendBatchActionEvent`에 답한다

**왜:** Task 3·4의 테스트는 전부 "목이 배치 액션을 하나 밀어 넣으면 워커가 무엇을 보내는가"다. 목은 **배치를 만들지 않는다** — 엔진의 버퍼링은 Task 0과 Task 5(실제 엔진)의 몫이고, 목은 **테스트가 조립한 액션을 그대로 흘려보내고 워커의 보고를 기록**할 뿐이다(P5–P7과 같은 정책).

**Files**
- modify: `crates/hatchet-testkit/src/lib.rs`(`batch_action`, `push_batch_action`, `batch_events`)
- modify: `crates/hatchet-testkit/src/dispatcher.rs`(`send_batch_action_event`가 답한다)
- modify: `crates/hatchet-proto/tests/grpc_paths.rs`(경로 테스트)

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **먼저 실패하는 테스트.** `crates/hatchet-proto/tests/grpc_paths.rs` 끝의 `Dispatcher` 묶음에 붙인다(`dispatcher_register`(`:70-78`)와 같은 모양):
  ```rust
  #[tokio::test]
  async fn dispatcher_send_batch_action_event() {
      let recorder = PathRecorder::default();
      let mut client = DispatcherClient::new(recorder.clone());
      let _ = client
          .send_batch_action_event(root::BatchActionEvent::default())
          .await;
      assert_eq!(recorder.path(), "/Dispatcher/SendBatchActionEvent");
  }
  ```
  ```sh
  cargo test -p hatchet-proto --test grpc_paths 2>&1 | tail -10
  ```
  (이 테스트는 **바로 통과한다** — 생성 코드가 이미 그 경로를 쓴다(`gen/_.rs:949`). 경로가 바뀌면 깨지는 자물쇠로 둔다.)

- [ ] **`crates/hatchet-testkit/src/dispatcher.rs`:** `send_batch_action_event`가 답하게 한다(`send_step_action_event`(`:112-121`)와 같은 모양):
  ```rust
  async fn send_batch_action_event(
      &self,
      request: Request<BatchActionEvent>,
  ) -> Result<Response<ActionEventResponse>, Status> {
      // Recorded by `enter`, so a test reads the events back with
      // `MockEngine::batch_events()`.
      self.state.enter("SendBatchActionEvent", &request)?;
      Ok(Response::new(ActionEventResponse {
          tenant_id: MockEngine::TENANT_ID.to_string(),
          worker_id: request.into_inner().worker_id,
      }))
  }
  ```

- [ ] **`crates/hatchet-testkit/src/lib.rs`:** 액션 생성기, 밀어넣기, 읽기.
  ```rust
  /// The `START_BATCH` action an engine sends for `action_id`, carrying one
  /// buffered item per `(id, input)` pair.
  ///
  /// Returned rather than pushed so a test can set the fields this
  /// constructor leaves alone — `batch_key` above all — before handing it to
  /// [`MockEngine::push_action`]. The item JSON mirrors what a real engine
  /// sends: a map keyed by each item's task run external id, whose values are
  /// `{"payload": {"input": …}, "workflow_run_id": …}`
  /// (`pkg/client/dispatcher.go:88-99`, measured in the P8 spike).
  #[must_use]
  pub fn batch_action(
      action_id: &str,
      items: impl IntoIterator<Item = (impl Into<String>, serde_json::Value)>,
      start: BatchStartPayload,
  ) -> AssignedAction {
      static NEXT_BATCH: AtomicU64 = AtomicU64::new(1);
      let batch_id = format!("mock-batch-{}", NEXT_BATCH.fetch_add(1, Ordering::Relaxed));
      let payload: serde_json::Map<String, serde_json::Value> = items
          .into_iter()
          .map(|(id, input)| {
              let id: String = id.into();
              let item = serde_json::json!({
                  "payload": {"input": input},
                  "workflow_run_id": format!("{id}-run"),
              });
              (id, item)
          })
          .collect();
      let size = i32::try_from(payload.len()).unwrap_or(i32::MAX);
      AssignedAction {
          tenant_id: MockEngine::TENANT_ID.to_string(),
          action_id: action_id.to_string(),
          action_type: ActionType::StartBatch as i32,
          action_payload: serde_json::Value::Object(payload).to_string(),
          job_id: format!("{batch_id}-job"),
          job_run_id: format!("{batch_id}-job-run"),
          batch_id: Some(batch_id),
          batch_size: Some(size),
          batch_index: Some(0),
          batch_start_payload: Some(start),
          ..AssignedAction::default()
      }
  }

  impl MockEngine {
      /// Queues a `START_BATCH` for whichever `ListenV2` stream asks next, and
      /// returns the batch id it was given so a test can pair the reports with
      /// it.
      pub fn push_batch_action(
          &self,
          action_id: &str,
          items: impl IntoIterator<Item = (impl Into<String>, serde_json::Value)>,
          start: BatchStartPayload,
      ) -> String {
          let action = batch_action(action_id, items, start);
          let batch_id = action.batch_id.clone().unwrap_or_default();
          self.push_action(action);
          batch_id
      }

      /// Every `SendBatchActionEvent` the worker has sent, in order.
      #[must_use]
      pub fn batch_events(&self) -> Vec<BatchActionEvent> {
          self.requests_to::<BatchActionEvent>("SendBatchActionEvent")
      }
  }
  ```
  (`use hatchet_proto::root::{ActionType, BatchActionEvent, BatchStartPayload};`와 `std::sync::atomic::{AtomicU64, Ordering}`를 더한다.)

- [ ] **목의 자기 테스트** 하나를 `crates/hatchet-testkit/src/lib.rs`의 `mod tests`(없으면 만든다)에 붙인다 — 액션이 조립되는 모양이 곧 Task 3 파서의 계약이다:
  ```rust
  #[test]
  fn a_batch_action_carries_its_items_as_the_engine_does() {
      let action = batch_action(
          "dev_summarise:summarise",
          [("run-a", serde_json::json!({"n": 1})), ("run-b", serde_json::json!({"n": 2}))],
          BatchStartPayload {
              trigger_reason: "size".to_string(),
              trigger_time: None,
              expected_size: 2,
          },
      );

      assert_eq!(action.action_type, ActionType::StartBatch as i32);
      assert_eq!(action.batch_size, Some(2));
      assert!(action.batch_id.is_some());
      let payload: serde_json::Value = serde_json::from_str(&action.action_payload).unwrap();
      assert_eq!(payload.pointer("/run-a/payload/input/n"), Some(&serde_json::json!(1)));
      assert_eq!(
          payload.pointer("/run-b/workflow_run_id"),
          Some(&serde_json::json!("run-b-run")),
      );
  }
  ```

- [ ] 검사 + `git add -A`:
  ```sh
  cargo test -p hatchet-testkit --all-features 2>&1 | tail -5
  cargo test -p hatchet-proto --test grpc_paths 2>&1 | tail -5
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  git add -A
  ```

---
### Task 3: 러너가 `START_BATCH`를 실행한다 — 항목 파싱, 슬롯 하나, 핸들러 한 번 (합격 기준 2)

**왜:** 지금 `START_BATCH`는 **버려진다**(`runner.rs:158-172`의 `Ok(other) => warn`). 이 태스크가 그 자리를 채운다: 항목 JSON을 파싱하고(`worker/batch.rs`), **`default` 슬롯 하나**를 잡고(배치 하나가 실행 하나다 — 항목 수만큼 잡지 않는다), 핸들러를 **정확히 한 번** 부른다. 보고는 Task 4의 몫이고, 여기서는 **STARTED만** 보낸다(공식 SDK 둘 다 핸들러보다 먼저 보낸다 — `pkg/worker/worker.go:868-886`, `runner.py:484-493`).

**Files**
- create: `crates/hatchet-client/src/worker/batch.rs`
- modify: `crates/hatchet-client/src/worker/{mod.rs,runner.rs,events.rs}`, `src/context.rs`(rustdoc)
- modify: `crates/hatchet-client/tests/batch.rs`

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **먼저 실패하는 테스트.** `tests/batch.rs`에 붙인다:
  ```rust
  use hatchet_client::hatchet_proto::root::{BatchStartPayload, StepActionEventType};
  use tokio::sync::mpsc;

  /// What one batch handler call saw.
  #[derive(Debug)]
  struct Seen {
      ids: Vec<String>,
      inputs: Vec<Value>,
      batch_id: Option<String>,
      batch_key: Option<String>,
      trigger_reason: Option<String>,
      expected_size: Option<i32>,
      batch_size: Option<i32>,
      batch_index: Option<i32>,
  }

  fn start(reason: &str, expected: i32) -> BatchStartPayload {
      BatchStartPayload {
          trigger_reason: reason.to_string(),
          trigger_time: None,
          expected_size: expected,
      }
  }

  #[tokio::test]
  async fn a_batch_action_calls_the_handler_once_with_every_item() {
      let engine = MockEngine::start().await;
      let (tx, mut seen) = mpsc::unbounded_channel::<Seen>();
      let calls = Arc::new(AtomicUsize::new(0));

      let summarise = {
          let calls = Arc::clone(&calls);
          TaskBuilder::<Value, Value>::new("summarise").batch_handler(
              BatchConfig::max_size(3),
              move |_ctx, batch| {
                  let (tx, calls) = (tx.clone(), Arc::clone(&calls));
                  async move {
                      calls.fetch_add(1, Ordering::SeqCst);
                      tx.send(Seen {
                          ids: batch.ids().cloned().collect(),
                          inputs: batch.iter().map(|(_, input)| input.clone()).collect(),
                          batch_id: batch.batch_id().map(str::to_string),
                          batch_key: batch.batch_key().map(str::to_string),
                          trigger_reason: batch.trigger_reason().map(str::to_string),
                          expected_size: batch.expected_size(),
                          batch_size: batch.batch_size(),
                          batch_index: batch.batch_index(),
                      })
                      .unwrap();
                      let mut output = BatchOutput::new();
                      for (id, input) in batch.iter() {
                          output = output.ok(id.clone(), input.clone());
                      }
                      Ok(output)
                  }
              },
          )
      };

      let worker = client_for(&engine)
          .worker("w")
          .register(&summarise)
          .build()
          .await
          .unwrap();
      let running = tokio::spawn(worker.run());
      engine.wait_for_listeners(1).await;

      let mut action = hatchet_testkit::batch_action(
          "dev_summarise:summarise",
          [
              ("run-a", json!({"n": 1})),
              ("run-b", json!({"n": 2})),
              ("run-c", json!({"n": 3})),
          ],
          start("size", 3),
      );
      action.batch_key = Some("acme".to_string());
      let batch_id = action.batch_id.clone().unwrap();
      engine.push_action(action);

      let seen = tokio::time::timeout(Duration::from_secs(5), seen.recv())
          .await
          .expect("the handler ran")
          .expect("the handler reported what it saw");

      assert_eq!(seen.ids, vec!["run-a", "run-b", "run-c"]);
      assert_eq!(seen.inputs, vec![json!({"n": 1}), json!({"n": 2}), json!({"n": 3})]);
      assert_eq!(seen.batch_id.as_deref(), Some(batch_id.as_str()));
      assert_eq!(seen.batch_key.as_deref(), Some("acme"));
      assert_eq!(seen.trigger_reason.as_deref(), Some("size"));
      assert_eq!(seen.expected_size, Some(3));
      assert_eq!(seen.batch_size, Some(3));
      assert_eq!(seen.batch_index, Some(0));

      // STARTED names every member, once, before anything else.
      let events = engine.wait_for_calls("SendBatchActionEvent", 1).await;
      assert_eq!(events.len(), 1);
      let started = engine.batch_events().remove(0);
      assert_eq!(started.event_type, StepActionEventType::StepEventTypeStarted as i32);
      assert_eq!(
          started.items.iter().map(|item| item.task_run_external_id.as_str()).collect::<Vec<_>>(),
          vec!["run-a", "run-b", "run-c"],
      );
      assert_eq!(started.batch_id.as_deref(), Some(batch_id.as_str()));
      // The control for "called once": the count is read *after* a second
      // observable thing has happened, not after a sleep.
      assert_eq!(calls.load(Ordering::SeqCst), 1);

      drop(running);
  }
  ```
  ```sh
  cargo test -p hatchet-client --test batch a_batch_action_calls 2>&1 | tail -20   # 실패: 액션이 버려진다
  ```

- [ ] **`src/worker/batch.rs`를 만든다** — 순수 함수 둘과 그 테스트:
  ```rust
  //! The two pure halves of running a batch: reading the items out of a
  //! `START_BATCH`, and matching a handler's answers back to them.

  use std::collections::BTreeMap;

  use hatchet_proto::root::AssignedAction;
  use serde::Deserialize;
  use serde_json::Value;

  use crate::TaskError;
  use crate::batch::{BatchItems, BatchMemberId, BatchMeta, BatchReport, RawItem};

  /// One buffered item as the engine writes it into `action_payload`.
  /// Unknown keys are ignored so a newer engine cannot break a running
  /// worker, exactly as `ActionPayload` does for ordinary runs
  /// (`context.rs:122-138`).
  #[derive(Debug, Default, Deserialize)]
  #[serde(default)]
  struct WireItem {
      payload: WirePayload,
      workflow_run_id: String,
  }

  #[derive(Debug, Default, Deserialize)]
  #[serde(default)]
  struct WirePayload {
      input: Value,
  }

  /// Reads the buffered items of a `START_BATCH`.
  ///
  /// The payload is a JSON object keyed by each item's **task run external
  /// id** (`pkg/client/action_listener.go:272-279`); an empty payload is an
  /// empty batch rather than an error, because that is a batch with nothing
  /// to report about.
  pub(crate) fn items(action: &AssignedAction) -> Result<BatchItems, String> {
      let meta = BatchMeta {
          batch_id: action.batch_id.clone(),
          batch_key: action.batch_key.clone(),
          batch_index: action.batch_index,
          batch_size: action.batch_size,
          trigger_reason: action
              .batch_start_payload
              .as_ref()
              .map(|start| start.trigger_reason.clone())
              .filter(|reason| !reason.is_empty()),
          expected_size: action
              .batch_start_payload
              .as_ref()
              .map(|start| start.expected_size),
      };
      let raw = action.action_payload.trim();
      if raw.is_empty() || raw == "null" {
          return Ok(BatchItems { meta, items: BTreeMap::new() });
      }
      let wire: BTreeMap<String, WireItem> = serde_json::from_str(raw)
          .map_err(|error| format!("the batch payload is not a map of items: {error}"))?;
      Ok(BatchItems {
          meta,
          items: wire
              .into_iter()
              .map(|(id, item)| {
                  (
                      id,
                      RawItem { input: item.payload.input, workflow_run_id: item.workflow_run_id },
                  )
              })
              .collect(),
      })
  }

  /// What the worker reports for one batch, once the handler has answered.
  #[derive(Debug, Default)]
  pub(crate) struct Reconciled {
      pub(crate) completed: Vec<(BatchMemberId, Value)>,
      pub(crate) failed: Vec<(BatchMemberId, TaskError)>,
      /// Answers for ids that were not in this batch. Nothing can be done
      /// with them; the caller logs them.
      pub(crate) unknown: Vec<BatchMemberId>,
  }

  /// Matches a handler's answers to the batch's members.
  ///
  /// A member the handler said nothing about is **failed**, not dropped: the
  /// run behind it would otherwise wait for an answer that is never coming.
  /// The official SDKs fail the *whole* batch in that case
  /// (`sdks/go/workflow.go:813-821`, `runner.py:559-569`); this SDK keeps the
  /// answers it did get, because those members' runs are finished and correct.
  pub(crate) fn reconcile(members: &[BatchMemberId], mut report: BatchReport) -> Reconciled {
      let mut out = Reconciled::default();
      for id in members {
          match report.remove(id) {
              Some(Ok(value)) => out.completed.push((id.clone(), value)),
              Some(Err(error)) => out.failed.push((id.clone(), error)),
              None => out.failed.push((
                  id.clone(),
                  TaskError::non_retryable(
                      "the batch handler returned no result for this item; every member of a \
                       batch needs an entry in the `BatchOutput`",
                  ),
              )),
          }
      }
      out.unknown = report.into_keys().collect();
      out
  }

  /// Every member failed the same way: the handler returned an error, or
  /// panicked, or there was no handler to call.
  pub(crate) fn fail_all(members: &[BatchMemberId], error: &TaskError) -> Vec<(BatchMemberId, TaskError)> {
      members
          .iter()
          .map(|id| {
              (
                  id.clone(),
                  if error.is_retryable() {
                      TaskError::new(error.message())
                  } else {
                      TaskError::non_retryable(error.message())
                  },
              )
          })
          .collect()
  }

  /// The key a batch run is booked under in the runner's ledger.
  ///
  /// A batch has no `task_run_external_id` of its own, so the engine's batch
  /// id is used, prefixed so it can never collide with a run's uuid. The
  /// consequence is deliberate: a `CANCEL_STEP_RUN` naming **one member** does
  /// not match a batch, and is ignored with a line in the log — there is no
  /// way to cancel one member of a batch that is already running.
  pub(crate) fn run_key(action: &AssignedAction) -> String {
      use std::sync::atomic::{AtomicU64, Ordering};
      static NEXT: AtomicU64 = AtomicU64::new(1);
      match action.batch_id.as_deref() {
          Some(id) if !id.is_empty() => format!("batch:{id}"),
          _ if !action.job_id.is_empty() => format!("batch:job:{}", action.job_id),
          _ => format!("batch:anonymous:{}", NEXT.fetch_add(1, Ordering::Relaxed)),
      }
  }
  ```

- [ ] **`src/worker/batch.rs`에 단위 테스트**를 붙인다:
  ```rust
  #[cfg(test)]
  mod tests {
      use super::*;
      use hatchet_proto::root::BatchStartPayload;
      use serde_json::json;

      fn action(payload: Value) -> AssignedAction {
          AssignedAction {
              action_id: "dev_t:t".to_string(),
              action_payload: payload.to_string(),
              batch_id: Some("b-1".to_string()),
              batch_key: Some("acme".to_string()),
              batch_size: Some(2),
              batch_index: Some(0),
              batch_start_payload: Some(BatchStartPayload {
                  trigger_reason: "size".to_string(),
                  trigger_time: None,
                  expected_size: 2,
              }),
              ..AssignedAction::default()
          }
      }

      #[test]
      fn items_are_read_by_id_with_their_inputs_and_run_ids() {
          let parsed = items(&action(json!({
              "run-a": {"payload": {"input": {"n": 1}}, "workflow_run_id": "wf-a"},
              "run-b": {"payload": {"input": {"n": 2}}, "workflow_run_id": "wf-b"},
          })))
          .unwrap();

          assert_eq!(parsed.items.len(), 2);
          assert_eq!(parsed.items["run-a"].input, json!({"n": 1}));
          assert_eq!(parsed.items["run-b"].workflow_run_id, "wf-b");
          assert_eq!(parsed.meta.batch_id.as_deref(), Some("b-1"));
          assert_eq!(parsed.meta.batch_key.as_deref(), Some("acme"));
          assert_eq!(parsed.meta.trigger_reason.as_deref(), Some("size"));
          assert_eq!(parsed.meta.expected_size, Some(2));
      }

      /// A newer engine adding keys must not stop a worker that is running.
      #[test]
      fn unknown_keys_in_an_item_are_ignored() {
          let parsed = items(&action(json!({
              "run-a": {
                  "payload": {"input": {"n": 1}, "parents": {"x": 1}, "something_new": true},
                  "workflow_run_id": "wf-a",
                  "also_new": [1, 2],
              },
          })))
          .unwrap();
          assert_eq!(parsed.items["run-a"].input, json!({"n": 1}));
      }

      #[test]
      fn an_empty_payload_is_an_empty_batch_and_a_broken_one_is_an_error() {
          let mut empty = action(json!({}));
          empty.action_payload = String::new();
          assert!(items(&empty).unwrap().items.is_empty());

          let mut broken = action(json!({}));
          broken.action_payload = "[1, 2]".to_string();
          assert!(items(&broken).is_err());
      }

      #[test]
      fn reconcile_splits_the_answers_and_fails_the_ones_left_out() {
          let members = vec!["a".to_string(), "b".to_string(), "c".to_string()];
          let report = BatchReport::from([
              ("a".to_string(), Ok(json!(1))),
              ("b".to_string(), Err(TaskError::non_retryable("no"))),
              ("zzz".to_string(), Ok(json!(9))),
          ]);

          let out = reconcile(&members, report);

          assert_eq!(out.completed, vec![("a".to_string(), json!(1))]);
          assert_eq!(out.failed.len(), 2);
          assert_eq!(out.failed[0].0, "b");
          assert_eq!(out.failed[1].0, "c");
          assert!(out.failed[1].1.message().contains("no result"), "{}", out.failed[1].1);
          assert!(!out.failed[1].1.is_retryable());
          assert_eq!(out.unknown, vec!["zzz".to_string()]);
      }

      #[test]
      fn a_batch_is_booked_under_its_batch_id() {
          assert_eq!(run_key(&action(json!({}))), "batch:b-1");
          let mut no_batch_id = action(json!({}));
          no_batch_id.batch_id = None;
          no_batch_id.job_id = "job-7".to_string();
          assert_eq!(run_key(&no_batch_id), "batch:job:job-7");
      }
  }
  ```

- [ ] **`src/worker/events.rs`에 STARTED**를 더한다(나머지 둘은 Task 4):
  ```rust
  /// Every member of a batch has begun. The engine wants no payload with it
  /// (`dispatcher.proto:319`, "unused for STARTED"), and this SDK sends the
  /// same empty string an ordinary [`started`] report carries. The official Go
  /// SDK sends `"null"` instead, because it JSON-encodes a nil payload
  /// (`pkg/client/dispatcher.go:444-452`).
  pub(crate) fn batch_started(
      action: &AssignedAction,
      worker_id: &str,
      members: &[BatchMemberId],
  ) -> BatchActionEvent {
      batch_event(
          action,
          worker_id,
          StepActionEventType::StepEventTypeStarted,
          members
              .iter()
              .map(|id| BatchActionEventItem {
                  task_run_external_id: id.clone(),
                  event_payload: String::new(),
                  retry_count: None,
                  should_not_retry: None,
              })
              .collect(),
      )
  }

  /// The half every batch report shares.
  ///
  /// `job_id` is the assigned action's, which the engine says is shared by
  /// every item in the batch (`dispatcher.proto:333`) and which the official
  /// Go SDK copies the same way (`pkg/worker/worker.go:949`).
  ///
  /// `retry_count` is deliberately **left out of every item**: unlike an
  /// ordinary run, a batch action's retry count is not any one member's, and
  /// the engine falls back to each task's own when the field is unset
  /// (`dispatcher.proto:322-323`).
  fn batch_event(
      action: &AssignedAction,
      worker_id: &str,
      event_type: StepActionEventType,
      items: Vec<BatchActionEventItem>,
  ) -> BatchActionEvent {
      BatchActionEvent {
          worker_id: worker_id.to_string(),
          job_id: action.job_id.clone(),
          action_id: action.action_id.clone(),
          batch_id: action.batch_id.clone(),
          event_timestamp: Some(Timestamp::from(SystemTime::now())),
          event_type: event_type as i32,
          items,
      }
  }
  ```

- [ ] **`src/worker/runner.rs`:** 배치 보고자와 실행 경로.
  1. 타입과 필드:
     ```rust
     /// How a batch's report reaches the engine. Separate from [`Reporter`]
     /// because the engine takes batch events on an RPC of their own
     /// (`/Dispatcher/SendBatchActionEvent`), not because a batch is reported
     /// any differently.
     #[allow(clippy::type_complexity)]
     pub(crate) type BatchReporter =
         Arc<dyn Fn(BatchActionEvent) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
     ```
     `Inner`에 `report_batch: BatchReporter`, `Runner::new`에 인자 하나.
  2. `dispatch`의 분기:
     ```rust
     Ok(ActionType::StartBatch) => self.start_batch(action),
     ```
  3. `start_batch` — `start`(`:218-247`)와 같은 모양이고 키만 다르다:
     ```rust
     /// Takes on one batch. Booked under [`batch::run_key`] rather than a task
     /// run id, because a batch is one run of many tasks at once.
     fn start_batch(&self, action: AssignedAction) {
         let id = batch::run_key(&action);
         let cancel = CancellationToken::new();
         let kill = CancellationToken::new();
         let seq = self.inner.register(&id, cancel.clone(), kill.clone());
         let registration = Registration { inner: Arc::clone(&self.inner), id, seq };
         let inner = Arc::clone(&self.inner);
         tokio::spawn(async move {
             let _registration = registration;
             tokio::select! {
                 () = kill.cancelled() => {}
                 () = run_batch(&inner, action, cancel) => {}
             }
         });
     }
     ```
  4. `run_batch` — `run`(`:406-492`)의 배치판. Task 4가 마지막 세 줄(COMPLETED/FAILED 보고)을 채운다:
     ```rust
     /// One batch, from its slot to its reports.
     async fn run_batch(inner: &Inner, action: AssignedAction, cancel: CancellationToken) {
         let batch = match batch::items(&action) {
             Ok(batch) => batch,
             Err(reason) => {
                 // Nothing can be reported: without the item ids there is no
                 // one to report *about*.
                 tracing::error!(
                     action_id = %action.action_id,
                     batch_id = ?action.batch_id,
                     reason,
                     "could not read the items of a batch; dropping it",
                 );
                 return;
             }
         };
         if batch.items.is_empty() {
             tracing::error!(
                 action_id = %action.action_id,
                 batch_id = ?action.batch_id,
                 "a batch arrived with no items; dropping it",
             );
             return;
         }
         let members: Vec<BatchMemberId> = batch.items.keys().cloned().collect();

         // One slot for the whole batch: it is one handler call, however many
         // runs it answers for.
         let acquired = tokio::select! {
             biased;
             () = cancel.cancelled() => {
                 tracing::debug!(batch_id = ?action.batch_id, "a batch was cancelled while it waited for a slot");
                 return;
             }
             permit = inner.slots_for(&action.action_id).acquire_owned() => permit,
         };
         let Ok(permit) = acquired else {
             tracing::error!("the worker's slots were closed; dropping the batch");
             return;
         };
         let slot = Slot::holding(permit);
         let _slot_guard = SlotGuard(slot.clone());
         if cancel.is_cancelled() {
             return;
         }

         let started = tokio::spawn({
             let report = Arc::clone(&inner.report_batch);
             let event = events::batch_started(&action, &inner.worker_id, &members);
             async move { report(event).await }
         });

         let outcome = execute_batch(inner, &action, batch, cancel.clone(), slot).await;

         if let Err(error) = started.await {
             tracing::warn!(%error, batch_id = ?action.batch_id, "reporting that a batch started did not finish");
         }
         if cancel.is_cancelled() {
             tracing::debug!(batch_id = ?action.batch_id, "a cancelled batch finished; not reporting an outcome");
             return;
         }

         // Task 4가 여기를 채운다.
         let _ = (outcome, members);
     }
     ```
  5. `execute_batch` — `execute`(`:496-587`)의 배치판:
     ```rust
     /// Runs the batch handler for one action, turning everything that can go
     /// wrong into something every member can be told.
     async fn execute_batch(
         inner: &Inner,
         action: &AssignedAction,
         batch: BatchItems,
         cancel: CancellationToken,
         slot: Slot,
     ) -> BatchOutcome {
         let Some(handler) = inner
             .handlers
             .get(&action.action_id)
             .and_then(|registered| registered.batch.clone())
         else {
             return BatchOutcome::FailedAll(TaskError::non_retryable(format!(
                 "this worker has no batch task registered for the action `{}`",
                 action.action_id
             )));
         };
         let context = match Context::new(
             action.clone(),
             inner.worker_id.clone(),
             inner.client.clone(),
             cancel,
             slot,
             None,
         ) {
             Ok(context) => context,
             Err(reason) => return BatchOutcome::FailedAll(TaskError::non_retryable(reason)),
         };
         let mut handler_task =
             AbortOnDrop(tokio::spawn(async move { handler(context, batch).await }));
         match (&mut handler_task.0).await {
             Ok(Ok(report)) => BatchOutcome::Reported(report),
             Ok(Err(error)) => BatchOutcome::FailedAll(error),
             Err(error) if error.is_panic() => {
                 let message = panic_message(error.into_panic());
                 tracing::error!(
                     batch_id = ?action.batch_id,
                     action_id = %action.action_id,
                     message,
                     "a batch handler panicked",
                 );
                 BatchOutcome::FailedAll(TaskError::new(message))
             }
             Err(_) => BatchOutcome::Stopped,
         }
     }

     /// What a batch has to say for itself.
     enum BatchOutcome {
         /// One outcome per member the handler answered for.
         Reported(BatchReport),
         /// Every member fails the same way: the handler returned an error or
         /// panicked, or there was no handler to call.
         FailedAll(TaskError),
         /// Nothing to report: the run was dropped before it produced anything.
         Stopped,
     }
     ```

- [ ] **`src/worker/mod.rs`:** `batch_reporter`를 만들고 `Runner::new`에 넘긴다. `reporter`(`:895-916`)와 대칭이다:
  ```rust
  /// Reports a batch's events to the engine, under the unary retry policy.
  ///
  /// Dropped on failure for the same reason [`reporter`] drops one: a run must
  /// never be held up by a report, and the engine re-schedules what it never
  /// heard about.
  fn batch_reporter(client: Client) -> BatchReporter {
      Arc::new(move |event: BatchActionEvent| {
          let client = client.clone();
          Box::pin(async move {
              let sent = retry::unary(|| {
                  let mut dispatcher = client.dispatcher_grpc();
                  let request = retry::timed(event.clone());
                  async move { dispatcher.send_batch_action_event(request).await }
              })
              .await;
              if let Err(status) = sent {
                  tracing::error!(
                      batch_id = ?event.batch_id,
                      action_id = %event.action_id,
                      event_type = event.event_type,
                      items = event.items.len(),
                      code = ?status.code(),
                      message = status.message(),
                      "could not report a batch event to the engine",
                  );
              }
          })
      })
  }
  ```

- [ ] **`src/context.rs`의 rustdoc**에 한 문단(「Corrections」 14번, **Task 0 (c)의 관찰을 인용해** 쓴다):
  ```text
  /// # In a batch handler
  ///
  /// A batch task's handler is given a `Context` for the **batch**, not for
  /// any one of the runs in it: everything about the batch itself —
  /// its id, its key, why it was flushed, and the buffered inputs — is on
  /// [`BatchInput`](crate::BatchInput). The per-run lookups here read
  /// whatever the engine put on the `START_BATCH` action, which is
  /// <!-- Task 0 (c)의 한 문장: 비어 있는지, 한 항목의 것인지 -->; treat
  /// `input_raw`, `parent_output`, `task_run_id` and `retry_count` as
  /// meaningless there. [`is_cancelled`](Self::is_cancelled) and
  /// [`cancelled`](Self::cancelled) do work: they fire when the worker is
  /// shutting down, and a cancelled batch reports no outcome at all.
  ```

- [ ] 테스트를 통과시킨다:
  ```sh
  cargo test -p hatchet-client --test batch 2>&1 | tail -20
  cargo test -p hatchet-client worker::batch 2>&1 | tail -10
  ```

- [ ] 검사 + `git add -A`(Task 1의 목록과 같다).

---
### Task 4: 항목별 보고 — COMPLETED 묶음, FAILED 묶음, 빠진 항목, broadcast (합격 기준 3·4·5·6)

**왜:** 배치의 값어치는 **항목별로 다른 답을 돌려줄 수 있다**는 데 있다. `event_type`이 배치 전체에 하나뿐이므로(`dispatcher.proto:344`) 성공과 실패가 섞이면 **두 번** 보내야 하고, 핸들러가 빠뜨린 항목은 **매달리지 않도록** 실패로 보고해야 한다(Task 0 (f)가 매달림을 확인한다). 이 태스크가 P8의 합격 기준 네 개를 한 번에 닫는다.

**Files**
- modify: `crates/hatchet-client/src/worker/{events.rs,runner.rs}`
- modify: `crates/hatchet-client/tests/batch.rs`

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **먼저 실패하는 테스트.** `tests/batch.rs`에 네 개를 붙인다. 공통 도우미부터:
  ```rust
  /// Starts a worker for `task` and returns the engine and the running
  /// worker's join handle.
  async fn worker_for(
      engine: &MockEngine,
      task: &hatchet_client::Task<Value, Value>,
  ) -> tokio::task::JoinHandle<hatchet_client::Result<()>> {
      let worker = client_for(engine).worker("w").register(task).build().await.unwrap();
      let running = tokio::spawn(worker.run());
      engine.wait_for_listeners(1).await;
      running
  }

  /// The events of one kind the worker sent, in order.
  fn events_of(
      engine: &MockEngine,
      kind: StepActionEventType,
  ) -> Vec<hatchet_client::hatchet_proto::root::BatchActionEvent> {
      engine
          .batch_events()
          .into_iter()
          .filter(|event| event.event_type == kind as i32)
          .collect()
  }

  fn payloads(event: &hatchet_client::hatchet_proto::root::BatchActionEvent) -> Vec<(String, String)> {
      event
          .items
          .iter()
          .map(|item| (item.task_run_external_id.clone(), item.event_payload.clone()))
          .collect()
  }

  #[tokio::test]
  async fn every_item_completing_is_one_started_and_one_completed() {
      let engine = MockEngine::start().await;
      let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
          BatchConfig::max_size(2),
          |_ctx, batch| async move {
              Ok(batch.iter().map(|(id, input)| (id.clone(), json!({"echo": input}))).collect())
          },
      );
      let running = worker_for(&engine, &task).await;

      let batch_id = engine.push_batch_action(
          "dev_t:t",
          [("run-a", json!(1)), ("run-b", json!(2))],
          start("size", 2),
      );

      engine.wait_for_calls("SendBatchActionEvent", 2).await;
      let started = events_of(&engine, StepActionEventType::StepEventTypeStarted);
      let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
      assert_eq!(started.len(), 1, "STARTED is sent once for the whole batch");
      assert_eq!(completed.len(), 1);
      assert!(events_of(&engine, StepActionEventType::StepEventTypeFailed).is_empty());
      assert_eq!(
          payloads(&completed[0]),
          vec![
              ("run-a".to_string(), r#"{"echo":1}"#.to_string()),
              ("run-b".to_string(), r#"{"echo":2}"#.to_string()),
          ],
      );
      assert_eq!(completed[0].batch_id.as_deref(), Some(batch_id.as_str()));
      assert_eq!(completed[0].job_id, format!("{batch_id}-job"));
      assert_eq!(completed[0].action_id, "dev_t:t");
      // Per-item retry counts are the engine's to decide (Corrections 5).
      assert!(completed[0].items.iter().all(|item| item.retry_count.is_none()));
      assert!(completed[0].items.iter().all(|item| item.should_not_retry.is_none()));

      drop(running);
  }

  #[tokio::test]
  async fn a_mixed_batch_is_reported_as_one_completed_group_and_one_failed_group() {
      let engine = MockEngine::start().await;
      let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
          BatchConfig::max_size(3),
          |_ctx, _batch| async move {
              Ok(BatchOutput::new()
                  .ok("run-a", json!("fine"))
                  .fail("run-b", TaskError::non_retryable("no such account"))
                  .fail("run-c", TaskError::new("try again")))
          },
      );
      let running = worker_for(&engine, &task).await;

      engine.push_batch_action(
          "dev_t:t",
          [("run-a", json!(1)), ("run-b", json!(2)), ("run-c", json!(3))],
          start("size", 3),
      );

      engine.wait_for_calls("SendBatchActionEvent", 3).await;
      let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
      let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
      assert_eq!(completed.len(), 1);
      assert_eq!(payloads(&completed[0]), vec![("run-a".to_string(), "\"fine\"".to_string())]);
      assert_eq!(failed.len(), 1);
      // Failure messages are JSON strings, exactly as an ordinary run's are.
      assert_eq!(
          payloads(&failed[0]),
          vec![
              ("run-b".to_string(), "\"no such account\"".to_string()),
              ("run-c".to_string(), "\"try again\"".to_string()),
          ],
      );
      assert_eq!(failed[0].items[0].should_not_retry, Some(true));
      assert_eq!(failed[0].items[1].should_not_retry, None);

      drop(running);
  }

  #[tokio::test]
  async fn an_item_the_handler_forgot_is_failed_rather_than_left_waiting() {
      let engine = MockEngine::start().await;
      let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
          BatchConfig::max_size(2),
          // Answers for one member and silently drops the other.
          |_ctx, _batch| async move { Ok(BatchOutput::new().ok("run-a", json!("fine"))) },
      );
      let running = worker_for(&engine, &task).await;

      engine.push_batch_action(
          "dev_t:t",
          [("run-a", json!(1)), ("run-b", json!(2))],
          start("size", 2),
      );

      engine.wait_for_calls("SendBatchActionEvent", 3).await;
      // The good member's answer is kept — the point of not failing the whole
      // batch — and the forgotten one is failed with a reason that names it.
      let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
      assert_eq!(payloads(&completed[0]), vec![("run-a".to_string(), "\"fine\"".to_string())]);
      let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
      assert_eq!(failed[0].items.len(), 1);
      assert_eq!(failed[0].items[0].task_run_external_id, "run-b");
      assert!(failed[0].items[0].event_payload.contains("no result"), "{:?}", failed[0].items[0]);
      assert_eq!(failed[0].items[0].should_not_retry, Some(true));

      drop(running);
  }

  #[tokio::test]
  async fn a_broadcast_handler_answers_every_member_with_the_same_payload() {
      let engine = MockEngine::start().await;
      let task = TaskBuilder::<Value, Value>::new("t").batch_broadcast_handler(
          BatchConfig::max_size(3),
          |_ctx, batch| async move { Ok(json!({"for": batch.len()})) },
      );
      let running = worker_for(&engine, &task).await;

      engine.push_batch_action(
          "dev_t:t",
          [("run-a", json!(1)), ("run-b", json!(2)), ("run-c", json!(3))],
          start("interval", 3),
      );

      engine.wait_for_calls("SendBatchActionEvent", 2).await;
      let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
      assert_eq!(completed.len(), 1);
      assert_eq!(
          payloads(&completed[0]),
          vec![
              ("run-a".to_string(), r#"{"for":3}"#.to_string()),
              ("run-b".to_string(), r#"{"for":3}"#.to_string()),
              ("run-c".to_string(), r#"{"for":3}"#.to_string()),
          ],
      );
      assert!(events_of(&engine, StepActionEventType::StepEventTypeFailed).is_empty());

      drop(running);
  }

  #[tokio::test]
  async fn a_handler_that_fails_or_panics_fails_every_member() {
      for (what, task) in [
          (
              "returns an error",
              TaskBuilder::<Value, Value>::new("t").batch_handler(
                  BatchConfig::max_size(2),
                  |_ctx, _batch| async move {
                      Err::<BatchOutput<Value>, _>(TaskError::non_retryable("the model is down"))
                  },
              ),
          ),
          (
              "panics",
              TaskBuilder::<Value, Value>::new("t").batch_handler(
                  BatchConfig::max_size(2),
                  |_ctx, _batch| async move {
                      panic!("boom");
                      #[allow(unreachable_code)]
                      Ok(BatchOutput::new())
                  },
              ),
          ),
      ] {
          let engine = MockEngine::start().await;
          let running = worker_for(&engine, &task).await;
          engine.push_batch_action(
              "dev_t:t",
              [("run-a", json!(1)), ("run-b", json!(2))],
              start("size", 2),
          );

          engine.wait_for_calls("SendBatchActionEvent", 2).await;
          let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
          assert_eq!(failed.len(), 1, "{what}");
          assert_eq!(failed[0].items.len(), 2, "{what}");
          assert!(events_of(&engine, StepActionEventType::StepEventTypeCompleted).is_empty(), "{what}");
          drop(running);
      }
  }

  /// An input that does not match the handler's type is one member's problem.
  #[tokio::test]
  async fn one_undecodable_input_fails_alone() {
      let engine = MockEngine::start().await;
      let task = TaskBuilder::<u32, u32>::new("t").batch_handler(
          BatchConfig::max_size(2),
          |_ctx, batch| async move {
              Ok(batch.iter().map(|(id, n)| (id.clone(), n + 1)).collect())
          },
      );
      let worker = client_for(&engine).worker("w").register(&task).build().await.unwrap();
      let running = tokio::spawn(worker.run());
      engine.wait_for_listeners(1).await;

      engine.push_batch_action(
          "dev_t:t",
          [("run-a", json!(1)), ("run-b", json!("not a number"))],
          start("size", 2),
      );

      engine.wait_for_calls("SendBatchActionEvent", 3).await;
      let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
      assert_eq!(payloads(&completed[0]), vec![("run-a".to_string(), "2".to_string())]);
      let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
      assert_eq!(failed[0].items[0].task_run_external_id, "run-b");
      assert!(failed[0].items[0].event_payload.contains("input type"), "{:?}", failed[0].items[0]);

      drop(running);
  }

  /// A batch that is cancelled belongs to the engine: nothing terminal is
  /// reported for any member. The control is the STARTED that *was* sent.
  #[tokio::test]
  async fn a_cancelled_batch_reports_no_outcome() {
      let engine = MockEngine::start().await;
      let (tx, mut entered) = mpsc::unbounded_channel::<()>();
      let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
          BatchConfig::max_size(2),
          move |ctx, _batch| {
              let tx = tx.clone();
              async move {
                  tx.send(()).unwrap();
                  ctx.cancelled().await;
                  Ok(BatchOutput::new())
              }
          },
      );
      let worker = client_for(&engine).worker("w").register(&task).build().await.unwrap();
      let shutdown = worker.shutdown_handle();
      let running = tokio::spawn(worker.run());
      engine.wait_for_listeners(1).await;

      engine.push_batch_action("dev_t:t", [("run-a", json!(1))], start("size", 1));
      tokio::time::timeout(Duration::from_secs(5), entered.recv())
          .await
          .expect("the handler started")
          .unwrap();

      shutdown.shutdown();
      tokio::time::timeout(Duration::from_secs(10), running)
          .await
          .expect("the worker stopped")
          .unwrap()
          .unwrap();

      let events = engine.batch_events();
      assert_eq!(events.len(), 1, "only STARTED: {events:?}");
      assert_eq!(events[0].event_type, StepActionEventType::StepEventTypeStarted as i32);
  }
  ```
  ```sh
  cargo test -p hatchet-client --test batch 2>&1 | tail -20   # 실패: 아직 보고하지 않는다
  ```

- [ ] **`src/worker/events.rs`에 두 함수**를 더한다:
  ```rust
  /// These members of the batch succeeded; each payload is that member's own
  /// output as JSON.
  pub(crate) fn batch_completed(
      action: &AssignedAction,
      worker_id: &str,
      items: &[(BatchMemberId, Value)],
  ) -> BatchActionEvent {
      batch_event(
          action,
          worker_id,
          StepActionEventType::StepEventTypeCompleted,
          items
              .iter()
              .map(|(id, output)| BatchActionEventItem {
                  task_run_external_id: id.clone(),
                  event_payload: output.to_string(),
                  retry_count: None,
                  should_not_retry: None,
              })
              .collect(),
      )
  }

  /// These members of the batch failed; each payload is that member's message,
  /// encoded as a JSON string exactly as [`failed`] encodes an ordinary run's
  /// — which is also what the official Go SDK sends, since it JSON-encodes the
  /// error string (`pkg/client/dispatcher.go:444-452`).
  ///
  /// `should_not_retry` is only ever `Some(true)`, for the same reason it is
  /// on an ordinary run: the absent flag means "retry as configured", and
  /// saying `Some(false)` would be a claim this SDK has no business making.
  pub(crate) fn batch_failed(
      action: &AssignedAction,
      worker_id: &str,
      items: &[(BatchMemberId, TaskError)],
  ) -> BatchActionEvent {
      batch_event(
          action,
          worker_id,
          StepActionEventType::StepEventTypeFailed,
          items
              .iter()
              .map(|(id, error)| BatchActionEventItem {
                  task_run_external_id: id.clone(),
                  event_payload: Value::String(error.message().to_string()).to_string(),
                  retry_count: None,
                  should_not_retry: (!error.is_retryable()).then_some(true),
              })
              .collect(),
      )
  }
  ```
  그리고 같은 파일의 `mod tests`에 세 개:
  ```rust
  fn batch_action() -> AssignedAction {
      AssignedAction {
          job_id: "job-1".to_string(),
          action_id: "pipeline:embed".to_string(),
          batch_id: Some("b-1".to_string()),
          retry_count: 7,
          ..AssignedAction::default()
      }
  }

  #[test]
  fn a_batch_report_carries_the_shared_ids_and_no_per_item_retry_count() {
      let event = batch_completed(
          &batch_action(),
          "worker-1",
          &[("a".to_string(), json!({"n": 1}))],
      );

      assert_eq!(event.worker_id, "worker-1");
      assert_eq!(event.job_id, "job-1");
      assert_eq!(event.action_id, "pipeline:embed");
      assert_eq!(event.batch_id.as_deref(), Some("b-1"));
      assert!(event.event_timestamp.is_some());
      assert_eq!(event.items[0].event_payload, r#"{"n":1}"#);
      // The action's retry count is the batch's, not this member's: the
      // engine falls back to each task's own when the field is unset.
      assert_eq!(event.items[0].retry_count, None);
  }

  #[test]
  fn batch_failures_encode_the_message_as_a_json_string() {
      let event = batch_failed(
          &batch_action(),
          "worker-1",
          &[
              ("a".to_string(), TaskError::new("bad \"thing\"")),
              ("b".to_string(), TaskError::non_retryable("never again")),
          ],
      );

      assert_eq!(event.items[0].event_payload, "\"bad \\\"thing\\\"\"");
      assert_eq!(event.items[0].should_not_retry, None);
      assert_eq!(event.items[1].should_not_retry, Some(true));
  }

  #[test]
  fn a_batch_started_report_names_every_member_and_carries_no_payload() {
      let event = batch_started(&batch_action(), "worker-1", &["a".to_string(), "b".to_string()]);

      assert_eq!(event.event_type, StepActionEventType::StepEventTypeStarted as i32);
      assert_eq!(event.items.len(), 2);
      assert!(event.items.iter().all(|item| item.event_payload.is_empty()));
  }
  ```

- [ ] **`run_batch`의 꼬리를 채운다**(Task 3이 남긴 `let _ = (outcome, members);` 자리):
  ```rust
      let reconciled = match outcome {
          BatchOutcome::Reported(report) => batch::reconcile(&members, report),
          BatchOutcome::FailedAll(error) => {
              tracing::warn!(
                  batch_id = ?action.batch_id,
                  action_id = %action.action_id,
                  members = members.len(),
                  retryable = error.is_retryable(),
                  message = error.message(),
                  "a batch failed as a whole",
              );
              batch::Reconciled {
                  failed: batch::fail_all(&members, &error),
                  ..batch::Reconciled::default()
              }
          }
          BatchOutcome::Stopped => return,
      };
      if !reconciled.unknown.is_empty() {
          // Not an error the engine can act on: those ids are not in this
          // batch, so there is nobody to tell. The members they were meant for
          // are in `failed` already, with the reason.
          tracing::warn!(
              batch_id = ?action.batch_id,
              action_id = %action.action_id,
              unknown = ?reconciled.unknown,
              "a batch handler answered for members that are not in this batch; ignoring them",
          );
      }
      // Two reports at most, because `event_type` applies to the whole event
      // (`api-contracts/dispatcher/dispatcher.proto:344`). Completions first:
      // if the second call never goes through, the members that did their work
      // are already recorded.
      if !reconciled.completed.is_empty() {
          (inner.report_batch)(events::batch_completed(
              &action,
              &inner.worker_id,
              &reconciled.completed,
          ))
          .await;
      }
      if !reconciled.failed.is_empty() {
          (inner.report_batch)(events::batch_failed(
              &action,
              &inner.worker_id,
              &reconciled.failed,
          ))
          .await;
      }
  ```

- [ ] 테스트를 통과시킨다. **기준 3·4·5·6이 여기서 닫힌다:**
  ```sh
  cargo test -p hatchet-client --test batch 2>&1 | tail -20
  ```

- [ ] 검사 + `git add -A`(Task 1의 목록과 같다).

---
### Task 5: 통합 테스트 — 진짜 엔진이 정말 모아 주는가, 낮은 엔진은 거절되는가 (합격 기준 8·9) (**Docker 필요**)

**왜:** 목 서버는 **우리가 조립한 배치**를 돌려줄 뿐이다. "엔진이 다섯 실행을 하나로 모은다", "3건만 있어도 `max_interval`이 지나면 온다", "다섯 실행이 **각자** 자기 결과를 받는다"는 **엔진만이 증명한다**. 그리고 v0.80.0에서는 **게이트가 워커를 세우지 않는다**는 것이 합격 기준 9다(전 단계 공통 규칙 `:36`).

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/batch.rs`
- modify: `crates/hatchet-integration-tests/tests/engine.rs`(모듈 선언, 알파벳 순서로 `basics` 뒤)

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] `tests/engine.rs`에 모듈을 더한다:
  ```rust
  #[path = "engine/batch.rs"]
  mod batch;
  ```

- [ ] **`tests/engine/batch.rs`를 만든다.** 머리말이 두 버전이 왜 다른 시험을 받는지 적는다:
  ```rust
  //! Batch tasks against a real engine (P8 acceptance criteria 8 and 9).
  //!
  //! The mock-engine tests prove what the SDK *sends* when a `START_BATCH`
  //! arrives. Only a real engine can say whether it **buffers** concurrent
  //! runs into one assignment at all, whether a partly filled batch is handed
  //! over once its interval runs out, and whether the per-member reports
  //! really finish the runs behind them.
  //!
  //! # How these tests avoid guessing
  //!
  //! - the handler reports what it saw down an mpsc channel of the test's
  //!   own, and counts its calls in an `AtomicUsize`; neither is inferred
  //!   from timing;
  //! - "the handler ran once" is asserted **beside** a positive observation
  //!   that had to happen in the same window — all five runs getting their
  //!   own result — so a slow engine cannot pass for a batched one;
  //! - every member's output carries its own id, so the five results are
  //!   paired with the five triggers by value rather than by order;
  //! - every wait is bounded by `harness::within`/`within_for`, timed from
  //!   the trigger.
  //!
  //! # Why the two engines see different tests
  //!
  //! Batching needs an engine of at least
  //! [`BATCH_MIN_ENGINE_VERSION`](hatchet_client::BATCH_MIN_ENGINE_VERSION).
  //! On anything older the SDK refuses to build the worker, so criterion 8
  //! runs on new engines and criterion 9 — the gate, with a control that an
  //! ordinary task still registers on the very same engine — runs on old
  //! ones.

  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::{Duration, Instant};

  use hatchet_client::{BatchConfig, BatchOutput, Error, RunOpts, TaskBuilder};
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

  /// How long a batch is given to be assigned, handled and reported, timed
  /// from the trigger. The engine buffers before it assigns, so this is well
  /// past `harness::RUN_LIMIT`.
  const BATCH_LIMIT: Duration = Duration::from_secs(120);

  /// The flush interval criterion 8b uses. Comfortably above the five-second
  /// floor the durable tests set for engine-side waits, so a slow tick cannot
  /// be mistaken for a missing one.
  const FLUSH_INTERVAL: Duration = Duration::from_secs(6);

  #[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
  struct Item {
      n: u32,
  }

  #[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
  struct Handled {
      /// Which item this output belongs to — the pairing is by value.
      n: u32,
      /// How many items were in the batch that produced it.
      batch: usize,
      /// Why the engine flushed that batch.
      reason: String,
  }

  /// What one handler call saw.
  #[derive(Debug)]
  struct Seen {
      size: usize,
      batch_id: Option<String>,
      reason: Option<String>,
      expected: Option<i32>,
      elapsed: Duration,
  }

  fn batch_supported(engine: &harness::Engine) -> bool {
      numeric(engine.version()) >= numeric(hatchet_client::BATCH_MIN_ENGINE_VERSION)
  }

  /// `"v0.107.0"` → `(0, 107, 0)`; anything unparseable sorts lowest, so an
  /// unreadable version refuses the feature rather than claiming it.
  fn numeric(version: &str) -> (u64, u64, u64) {
      let core = version.strip_prefix('v').unwrap_or(version);
      let core = core.split_once('-').map_or(core, |(core, _)| core);
      let mut parts = core.split('.').map(|part| part.parse::<u64>().unwrap_or(0));
      (
          parts.next().unwrap_or(0),
          parts.next().unwrap_or(0),
          parts.next().unwrap_or(0),
      )
  }
  ```

- [ ] **합격 기준 8a — 다섯 실행이 한 번의 핸들러 호출로 처리되고 각자 결과를 받는다**(배치가 되는 엔진에서만):
  ```rust
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn five_runs_are_handled_as_one_batch_and_each_gets_its_own_result() {
      let engine = harness::engine().await;
      if !batch_supported(engine) {
          println!(
              "skipping: {} is below {}",
              engine.version(),
              hatchet_client::BATCH_MIN_ENGINE_VERSION,
          );
          return;
      }
      let namespace = harness::namespace("batch-size");
      let client = engine.client(&namespace);
      let (tx, mut seen) = mpsc::unbounded_channel::<Seen>();
      let calls = Arc::new(AtomicUsize::new(0));
      let started = Instant::now();

      let handle_all = {
          let (tx, calls) = (tx.clone(), Arc::clone(&calls));
          TaskBuilder::<Item, Handled>::new("handle-all").batch_handler(
              BatchConfig::max_size(5),
              move |_ctx, batch| {
                  let (tx, calls) = (tx.clone(), Arc::clone(&calls));
                  async move {
                      calls.fetch_add(1, Ordering::SeqCst);
                      let reason = batch.trigger_reason().unwrap_or_default().to_string();
                      let _ = tx.send(Seen {
                          size: batch.len(),
                          batch_id: batch.batch_id().map(str::to_string),
                          reason: batch.trigger_reason().map(str::to_string),
                          expected: batch.expected_size(),
                          elapsed: started.elapsed(),
                      });
                      let size = batch.len();
                      Ok(batch
                          .iter()
                          .map(|(id, item)| {
                              (id.clone(), Handled { n: item.n, batch: size, reason: reason.clone() })
                          })
                          .collect::<BatchOutput<Handled>>())
                  }
              },
          )
      };

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&handle_all)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // Five runs started as close together as the client can manage: the
      // engine has to buffer them to fill a batch of five.
      let mut handles = Vec::new();
      for n in 0..5 {
          handles.push(
              handle_all
                  .run_no_wait(&client, &Item { n }, RunOpts::default())
                  .await
                  .expect("the run is triggered"),
          );
      }

      // The positive observation first: every run gets its own answer.
      let mut outputs = Vec::new();
      for handle in &handles {
          outputs.push(
              harness::within_for("a batched run's result", BATCH_LIMIT, handle.result())
                  .await
                  .expect("the run completes"),
          );
      }
      outputs.sort_by_key(|handled| handled.n);
      assert_eq!(
          outputs.iter().map(|handled| handled.n).collect::<Vec<_>>(),
          vec![0, 1, 2, 3, 4],
          "each run must get the output computed for its own input",
      );
      assert!(
          outputs.iter().all(|handled| handled.batch == 5),
          "every output came from a batch of five: {outputs:?}",
      );

      // Only now is the count read — beside an observation that had to have
      // happened in the same window.
      let first = seen.recv().await.expect("the handler ran");
      println!(
          "[batch] {} item(s) after {:?}, batch_id={:?}, reason={:?}, expected={:?}",
          first.size, first.elapsed, first.batch_id, first.reason, first.expected,
      );
      assert_eq!(first.size, 5);
      assert_eq!(calls.load(Ordering::SeqCst), 1, "one handler call for five runs");

      running.stop().await;
  }
  ```

- [ ] **합격 기준 8b — `max_interval`만으로도 처리된다**(3건만 트리거, 크기는 절대 안 참):
  ```rust
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn a_partly_filled_batch_is_flushed_by_its_interval() {
      let engine = harness::engine().await;
      if !batch_supported(engine) {
          println!("skipping: {} cannot batch", engine.version());
          return;
      }
      let namespace = harness::namespace("batch-interval");
      let client = engine.client(&namespace);
      let (tx, mut seen) = mpsc::unbounded_channel::<Seen>();
      let started = Instant::now();

      let handle_all = {
          let tx = tx.clone();
          TaskBuilder::<Item, Handled>::new("handle-all").batch_handler(
              // Fifty is far more than will ever be buffered: only the
              // interval can flush this.
              BatchConfig::max_size(50).max_interval(FLUSH_INTERVAL),
              move |_ctx, batch| {
                  let tx = tx.clone();
                  async move {
                      let reason = batch.trigger_reason().unwrap_or_default().to_string();
                      let _ = tx.send(Seen {
                          size: batch.len(),
                          batch_id: batch.batch_id().map(str::to_string),
                          reason: batch.trigger_reason().map(str::to_string),
                          expected: batch.expected_size(),
                          elapsed: started.elapsed(),
                      });
                      let size = batch.len();
                      Ok(batch
                          .iter()
                          .map(|(id, item)| {
                              (id.clone(), Handled { n: item.n, batch: size, reason: reason.clone() })
                          })
                          .collect::<BatchOutput<Handled>>())
                  }
              },
          )
      };

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&handle_all)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let triggered = Instant::now();
      let mut handles = Vec::new();
      for n in 0..3 {
          handles.push(
              handle_all
                  .run_no_wait(&client, &Item { n }, RunOpts::default())
                  .await
                  .expect("the run is triggered"),
          );
      }

      for handle in &handles {
          let handled =
              harness::within_for("an interval-flushed run", BATCH_LIMIT, handle.result())
                  .await
                  .expect("the run completes");
          assert!(handled.batch <= 3, "a batch of at most three: {handled:?}");
      }
      let first = seen.recv().await.expect("the handler ran");
      println!(
          "[interval] {} item(s) {:?} after the trigger, reason={:?}, expected={:?}",
          first.size,
          triggered.elapsed(),
          first.reason,
          first.expected,
      );
      // The claim is "the interval flushed it", so the elapsed time must be
      // at least the interval: a batch that arrived sooner was flushed by
      // something else, and this test would be proving nothing.
      assert!(
          triggered.elapsed() >= FLUSH_INTERVAL,
          "the batch arrived before its interval was up ({:?})",
          triggered.elapsed(),
      );

      running.stop().await;
  }
  ```

- [ ] **합격 기준 9 — 낮은 엔진에서는 워커가 서지 않는다**, 그리고 **같은 엔진에서 평범한 작업은 선다**(대조군):
  ```rust
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[ignore = "needs Docker"]
  async fn an_engine_that_cannot_batch_refuses_the_worker() {
      let engine = harness::engine().await;
      if batch_supported(engine) {
          println!(
              "skipping: {} is at or above {}",
              engine.version(),
              hatchet_client::BATCH_MIN_ENGINE_VERSION,
          );
          return;
      }
      let namespace = harness::namespace("batch-gate");
      let client = engine.client(&namespace);

      let batched = TaskBuilder::<Item, Handled>::new("handle-all").batch_handler(
          BatchConfig::max_size(5),
          |_ctx, batch| async move {
              let size = batch.len();
              Ok(batch
                  .iter()
                  .map(|(id, item)| {
                      (id.clone(), Handled { n: item.n, batch: size, reason: String::new() })
                  })
                  .collect::<BatchOutput<Handled>>())
          },
      );

      let error = harness::within(
          "the refused registration",
          client
              .worker(format!("worker-{namespace}"))
              .register(&batched)
              .build(),
      )
      .await
      .expect_err("a batch task cannot be registered on this engine");
      assert!(matches!(error, Error::UnsupportedFeature { .. }), "{error:?}");
      let message = error.to_string();
      assert!(message.contains("batch"), "{message}");
      assert!(
          message.contains(hatchet_client::BATCH_MIN_ENGINE_VERSION),
          "{message}",
      );
      assert!(message.contains(engine.version()), "{message}");

      // The control: the very same engine, one moment later, takes an
      // ordinary task — so the refusal above is about batching and not about
      // the engine being unreachable.
      let ordinary = TaskBuilder::<Item, u32>::new("plain")
          .handler(|_ctx, item: Item| async move { Ok(item.n) });
      let worker = harness::within(
          "registering an ordinary task on the same engine",
          client
              .worker(format!("worker-{namespace}-plain"))
              .register(&ordinary)
              .build(),
      )
      .await
      .expect("an ordinary task still registers");
      let running = harness::spawn(worker);
      let n = harness::within(
          "the ordinary run",
          ordinary.run(&client, &Item { n: 7 }, RunOpts::default()),
      )
      .await
      .expect("the ordinary run succeeds");
      assert_eq!(n, 7);
      running.stop().await;
  }
  ```

- [ ] **두 버전을 백그라운드로 돌린다**(한 번에 하나씩, 필터로 좁혀서). 배치 테스트는 트리거 뒤 버퍼링을 기다리므로 **로그를 몇 분마다 본다**:
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored batch:: --test-threads=4 --nocapture > /tmp/p8-it-107.log 2>&1' &
  tail -40 /tmp/p8-it-107.log
  bash -c 'HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked -- --ignored batch:: --test-threads=4 --nocapture > /tmp/p8-it-80.log 2>&1' &
  tail -40 /tmp/p8-it-80.log
  ```
  **관찰을 보고서에 옮긴다:** 첫 배치까지 걸린 시간, `trigger_reason`·`expected_size`의 실제 값, v0.80.0에서 게이트 오류 메시지 원문. `trigger_reason`이 Task 0 (d)와 다르면 **Task 0 표를 고치고** rustdoc도 함께 고친다.

- [ ] 마지막으로 **필터 없이 전체**를 두 버전에서 한 번씩 돌린다(P8이 기존 스위트를 깨지 않았는지):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4 > /tmp/p8-it-all-107.log 2>&1' &
  bash -c 'HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4 > /tmp/p8-it-all-80.log 2>&1' &
  ```

- [ ] **CI는 그대로 둔다**(「Corrections」 12번): `.github/workflows/ci.yml:97`의 매트릭스는 `[v0.80.0, v0.107.0]`이고, 기준 8은 v0.107.0이, 기준 9는 v0.80.0이 증명한다. **세 번째 버전을 넣지 않는다** — 그 결정과 이유를 보고서에 한 줄로 적는다.

- [ ] 검사 + `git add -A`.

---
### Task 6: 문서, 예제, Sacho, 이월, 밀레스톤 (합격 기준 10)

**Files**
- modify: `crates/hatchet-client/src/{batch.rs,declare/options.rs,declare/task.rs,lib.rs}`(rustdoc 마무리)
- create: `crates/hatchet-client/examples/batch.rs`
- modify: `crates/hatchet-client/examples/README.md`, `README.md`, `crates/hatchet-client/README.md`
- create: `changes.d/hatchet-client/*.md`
- modify: `docs/plans/carryover.md`, `docs/2026-09-22-hatchet-rs-post-mvp.md`

- [ ] **크레이트 문서 한 문단**(`src/lib.rs`의 기능 목록에 배치 한 줄), 그리고 **`src/batch.rs`의 모듈 문서**에 규칙 네 줄을 적는다:
  ```text
  //! The rules a batch handler lives by:
  //!
  //! * it is called **once** per batch, with every buffered input;
  //! * every member needs an answer — one left out of the [`BatchOutput`] is
  //!   reported failed, because the run behind it is waiting;
  //! * a member's failure is that member's alone; an error or panic out of
  //!   the handler itself fails **all** of them;
  //! * the batch is one unit of work for the worker: it takes one slot, not
  //!   one per member.
  ```

- [ ] **`examples/batch.rs`**(새 예제, **v0.107.0에서 실제로 돌려 보고** 마지막 줄을 `examples/README.md`에 적는다):
  ```rust
  //! A batch task: five runs started at once, handled in a single call, each
  //! answered with its own output.
  //!
  //! Needs an engine that batches (v0.88.1 and up); an older one refuses the
  //! worker rather than letting the runs sit unbatched.
  //!
  //! ```sh
  //! HATCHET_CLIENT_TOKEN=… cargo run -p hatchet-client --example batch
  //! ```
  ```
  본문: `BatchConfig::max_size(5).max_interval(Duration::from_secs(2))`를 단 `batch_handler`, 워커를 띄우고 **`run_no_wait`로 다섯 번 트리거한 뒤 결과 다섯 개를 모으는** 모양. 핸들러는 `batch.len()`과 `batch.trigger_reason()`을 로그로 찍어 **한 번만 불린 것이 눈에 보이게** 한다.

- [ ] **README**(루트의 `README.md`가 범위 표를 가진 쪽이다; `crates/hatchet-client/README.md`의 `## Features`는 **카고 피처 표**라 건드릴 것이 없고, 그 Quick start에 배치가 필요하면 그때만 손댄다):
  - "Supported scope"(`:164-173`의 표): **배치 작업 행을 더한다** — `BatchConfig` / `batch_handler` / `batch_broadcast_handler` / `BatchInput` / `BatchOutput`, 항목별 보고와 **엔진 v0.88.1 이상**이라는 단서와 함께.
  - "Not yet supported / roadmap": **`README.md:182`의 `- Batch tasks.` 한 줄을 지운다**(그 목록의 머리 문장 "None of these exist today"는 그대로).
  - "Intentional design differences": **두 항목**을 더한다 — (a) **핸들러가 빠뜨린 항목만 실패시킨다**(Go·Python은 배치 전체를 실패시킨다 — `sdks/go/workflow.go:813-821`, `sdks/python/…/runner.py:559-569`), (b) **`retries`가 붙은 배치 작업을 거절한다**(Go·Python은 말없이 0으로 덮어쓴다 — `sdks/go/batch_task_test.go:75-87`, `workflow.py:1650`). 머리 문장의 수(현재 "Nine")를 **"Eleven"** 으로 고치고, 이어지는 "Other user-visible behavioural differences"의 번호를 **둘씩 민다**(두 절은 번호를 이어 쓴다). `AGENTS.md`의 의도적 차이 목록에도 두 줄을 더한다.
  - "Known limitations": Task 0·Task 5의 관찰 중 사용자가 알아야 하는 것 — **배치가 진행 중일 때 항목 하나만 취소할 수 없다**(「Corrections」 15번), **배치 핸들러의 `Context`에서 실행별 값이 무의미하다**(Task 0 (c)), **배치 작업에 `retries`를 쓸 수 없다**, 그리고 Task 0 (f)가 "빠뜨린 항목은 매달린다"를 보았다면 **그래서 SDK가 반드시 실패로 보고한다**는 문장.

- [ ] **Sacho 조각**(사용자에게 보이는 변화마다 하나; 깨는 변경 없음):
  ```sh
  sacho add --section hatchet-client batch-tasks   # BatchConfig / batch_handler / batch_broadcast_handler / BatchInput / BatchOutput / v0.88.1 게이트
  sacho fmt && sacho check
  ```

- [ ] **이월 정리**(`docs/plans/carryover.md`): P8이 남기는 관찰을 더한다 — Task 0에서 `미실측`으로 남은 칸(특히 **게이트 임계값을 v0.88.0/v0.88.1로 좁히지 못했다면** 그 사실), **배치 항목의 재시도**가 무엇으로 돌아오는지(Task 0 (g)), **`batch_group_max_runs`의 효과는 관찰하지 않았다**(등록만 하고 실측하지 않는다), **배치 작업을 워크플로 안에 넣고 부모를 달았을 때의 동작은 실측하지 않았다**, 그리고 **한 항목만 취소하는 길이 없다**는 것.

- [ ] **밀레스톤 문서를 갱신한다.** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 P8 절 제목을 `## P8. 배치 작업 — **완료 (YYYY-MM-DD)**`로 바꾸고, 바로 아래에 인용 문단으로 **계획과 달라진 점**을 적는다(최소한: `broadcast_output`에 공개 손잡이를 두지 않은 것, 빠진 항목을 **그 항목만** 실패시키는 것과 그것이 Go·Python과 다르다는 것, `retries`를 거절하는 것, 배치+durable이 타입으로 불가능한 것, `retry_count`를 항목에 싣지 않는 것, 장부 키가 `batch:<id>`인 것, CI 매트릭스를 두 버전으로 둔 이유, Task 0의 결론 (a)–(g) 요지). `:6`의 상태 줄에 "**P8 완료**"를 더한다.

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

## P8 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** 단위: `batch_handler(BatchConfig::max_size(10).max_interval(2s).group_key("input.tenant").group_max_runs(3))` → `CreateTaskOpts.batch == Some(TaskBatchConfig{batch_max_size: 10, batch_max_interval_ms: Some(2000), batch_group_key: Some("input.tenant"), batch_group_max_runs: Some(3), broadcast_output: Some(false)})`, `batch_broadcast_handler`는 `broadcast_output: Some(true)`. 배치 작업의 `slot_requests`는 `{"default": 1}`이고 `retries`는 0이다.
- [ ] **기준 2** 목 서버: `START_BATCH`를 밀어 넣으면 핸들러가 **한 번** 불리고, `BatchInput`에 항목이 **전부** 들어 있으며, `batch_id`·`batch_key`·`trigger_reason`·`expected_size`·`batch_size`·`batch_index`가 읽힌다. "한 번"은 **다른 관찰과 나란히** 단언되어 있다.
- [ ] **기준 3** 목 서버: 전부 성공 → `SendBatchActionEvent` **두 번**(STARTED, COMPLETED), STARTED에는 모든 항목 id가, COMPLETED에는 **항목별 출력 JSON**이 들어 있다. `job_id`·`action_id`·`batch_id`가 배정된 액션의 것과 같고, 항목의 `retry_count`는 **비어 있다**.
- [ ] **기준 4** 목 서버: 일부 실패 → STARTED + COMPLETED(성공분) + FAILED(실패분) **세 번**. 실패 항목의 `should_not_retry`가 `TaskError::non_retryable`에 따라 `Some(true)`이거나 없고, payload는 **JSON 문자열로 인코딩된 메시지**다.
- [ ] **기준 5** 목 서버: 핸들러가 돌려준 맵에 없는 항목은 **FAILED로 보고된다**(이유가 메시지에 있다). **성공한 항목의 COMPLETED는 그대로 나간다** — 빠진 하나 때문에 배치 전체가 실패하지 않는다. 배치에 없는 id로 답하면 `warn` 로그만 남는다.
- [ ] **기준 6** 목 서버: `batch_broadcast_handler`의 결과가 **모든 항목에 같은 payload**로 들어간다. 입력 디코드에 실패한 항목은 그 값을 받지 않고 혼자 FAILED다.
- [ ] **기준 7** 목 서버: `set_version("v0.88.0")` → `WorkerBuilder::build`가 `Error::UnsupportedFeature`(메시지에 `batch`·엔진 버전·`v0.88.1`), **`PutWorkflow`도 `Register`도 부르지 않는다**. `"v0.88.1"`은 통과. 잘못된 `BatchConfig`(크기 0, 0 간격, 1ms 미만 간격, 그룹 0, 빈 그룹 키)와 `retries != 0`, 훅으로 쓴 배치 작업은 전부 `InvalidDeclaration`.
- [ ] **기준 8** 통합(**배치가 되는 엔진**): `max_size(5)` 배치 작업에 5건을 트리거 → **한 번의 핸들러 호출**로 5건이 처리되고 **다섯 실행이 각자 자기 입력에 대한 결과**를 받는다. `max_interval`만 둔 작업에 3건을 트리거 → **간격이 지난 뒤** 처리된다(도착 시각이 간격 이상인 것으로 증명).
- [ ] **기준 9** 통합(**v0.80.0**): 배치 작업을 등록하는 워커가 게이트 오류로 서지 않고, **같은 엔진에서 평범한 작업은 등록되어 실행까지 끝난다**(대조군).
- [ ] **기준 10** README "Not yet supported"에서 batch가 사라지고 "Supported scope"에 행이 생겼으며, **v0.88.1 최소 버전**이 적혀 있다(`grep -n -i "batch" README.md`).
- [ ] **함정 확인** 새 의존성이 없다(`git diff`에 `Cargo.toml`·`Cargo.lock` 변경이 없다). 배치 작업이 아닌 작업의 `CreateTaskOpts`는 **바이트 단위로 이전과 같다**(`batch: None`). 스파이크 파일과 `tests/engine.rs`의 그 모듈 선언이 지워졌다. `cargo build -p hatchet-client --examples --locked` 통과.
- [ ] **Task 0 확인** 결과 절의 표가 **두 버전 모두** 채워져 있고, `미실측`으로 남은 칸은 carryover에 이유와 함께 올라가 있다. 결론 (a)–(g)가 전부 채워져 있고, **뒤 태스크가 그 결론과 어긋나게 구현되어 있지 않다**(특히 (b)의 항목 스키마 ↔ `worker/batch.rs::items`와 목의 `batch_action`, (c)의 식별자 ↔ `Context` rustdoc과 `run_key`, (f)의 매달림 ↔ 빠진 항목의 FAILED, (g)의 임계값 ↔ `BATCH_MIN_ENGINE_VERSION`).
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] 두 버전의 통합 테스트 **전체**가 통과: `HATCHET_LITE_VERSION=v0.107.0 …`와 `HATCHET_LITE_VERSION=v0.80.0 … -- --ignored --test-threads=4`.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked` 경고 없음.
- [ ] Sacho: 조각이 있고 깨는 변경이 없다는 것이 적혀 있다. `sacho check` 통과.
- [ ] `examples/batch.rs`가 **실제로 v0.107.0에서 돌아간 마지막 줄**과 함께 `examples/README.md`에 적혀 있다.
- [ ] 구현자가 커밋하지 않았다(`git log`의 HEAD가 `a07a480` 그대로이고, 변경은 인덱스/작업 트리에만 있다).
