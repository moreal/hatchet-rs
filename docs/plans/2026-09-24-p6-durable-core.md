# P6 durable 작업 (코어) — `V1Dispatcher.DurableTask` 스트림, `DurableContext`, 결정적 재생 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** durable 작업을 선언(`TaskBuilder::durable_handler`)하고, 워커가 `V1Dispatcher.DurableTask` 양방향 스트림을 붙들고, 핸들러가 `DurableContext`로 **durable sleep**·**durable wait-for-event**·**memo**를 쓸 수 있게 한다. 워커가 죽었다 살아나도(=엔진이 같은 작업을 새 `invocation_count`로 다시 배정해도) 핸들러는 **처음부터 다시 돌지만 이미 끝난 durable 지점은 다시 기다리지 않는다** — 그 재생은 **엔진의 이벤트 로그**가 해 주고 SDK는 그 로그에 **같은 순서로 같은 요청을 다시 낸다**는 것만 보장한다. 순서가 어긋나면 엔진이 `NONDETERMINISM`을 돌려주고, 그 실행은 **재시도 불가**로 실패한다.

**Architecture:** 새 RPC는 하나(`/v1.V1Dispatcher/DurableTask`, 양방향 스트림)이고 **이미 생성되어 있다**(`hatchet_proto::v1::v1_dispatcher_client::V1DispatcherClient::durable_task`) — `hatchet-proto`의 생성 코드는 손대지 않고 **경로 테스트 셋만 더한다**(이월 항목 26).

- **`DurableStream`** (새 모듈 `src/durable/stream.rs`): 워커당 하나. 본보기는 `src/runs/listener.rs`다 — **네트워크에 무지한 루프**(`connect` 함수를 받는다), `with_backoff` 시험 이음매, `retry::{classify_stream_end, full_jitter, stream_backoff_cap}` 재사용, 백그라운드 태스크 + 요청 `mpsc`. 다른 점 셋:
  1. 연결할 때마다 **가장 먼저 `register_worker{worker_id}`**를 보낸다(`ListenV2`는 요청이 한 번이지만 이쪽은 스트림마다 다시 보낸다).
  2. 표가 **둘**이다. `acks: (durable_task_external_id, invocation_count) → oneshot` — 서버가 `ref`를 줄 때까지의 짧은 대기. `waits: DurableEventLogEntryRef → oneshot` — `entry_completed`를 기다리는 긴 대기. 첫 번째 표는 **재연결 때 비운다**(그 요청은 이 연결에서만 유효하다), 두 번째 표는 **재연결을 넘어 산다**(새 연결에서 `worker_status`로 다시 알린다).
  3. 주인 없는 `entry_completed`는 버리지 않고 **TTL 버퍼**(10초)에 넣는다 — ack와 대기 등록 사이에 완료가 끼어들 수 있고, memo 노드처럼 **아무도 기다리지 않는 완료**도 오기 때문이다.
- **`DurableContext`** (새 모듈 `src/durable/mod.rs`): `Deref<Target = Context>`. 한 invocation의 요청을 **직렬화하는 비동기 뮤텍스**와 memo 인-프로세스 캐시를 들고 있다. `node_id`를 **세지 않는다** — 서버가 매기고 ack의 `ref`로 알려 준다(「Corrections」 1번, 이 계획에서 밀레스톤과 가장 크게 갈리는 지점).
- **선언**: `TaskDef`에 `durable: bool`이 붙어 `CreateTaskOpts.is_durable`·`slot_requests`를 정하고, 워커의 `Register.slot_config`는 **등록된 선언에서 계산**한다.
- **취소/eviction**: `server_evict`는 그 invocation의 대기를 전부 끊고 **러너의 취소 경로**(취소 토큰 + 터미널 이벤트 억제)를 그대로 탄다. P7이 `evict_invocation`(워커가 먼저 내보내는 쪽)을 더한다.

**Tech Stack:** **새 의존성이 없다.** 필요한 것은 전부 트리에 있다 — `tokio::sync::{mpsc, oneshot, Mutex, Notify}`, `tokio_util::sync::CancellationToken`, `tokio_stream::wrappers::ReceiverStream`, `hatchet_proto::v1::{DurableTaskRequest, DurableTaskResponse, DurableEventLogEntryRef, DurableEventListenerConditions, …}`, `crate::retry::*`. `Cargo.toml`·`Cargo.lock` 변경 없음.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」(`:16-41`)과 「P6」(`:445-539`). 설계 §2(버전 게이팅)·§5(와이어 동작). 이월: P6는 `docs/plans/carryover.md`의 **`/v1.V1Dispatcher/…` 경로 테스트** 항목을 닫고(대응표 26번, `:915`), **P2의 "이벤트 페이로드가 워커에 전달되지 않는다"** 항목에 durable 쪽 실측 결과를 더하며, **P5가 남긴 "P6이 같은 구독을 쓰는지 볼 것"** 항목을 닫는다.

**Baseline:** `main`의 `d3864d7`(P1–P5 완료, 작업 트리 깨끗함). P5가 만든 `Subscribers<T>`(목 엔진의 구독자 일반화), `src/runs/stream.rs`의 루프 모양, `Error`의 `#[non_exhaustive]`, 통합 테스트 하네스(`harness::{engine, namespace, within, within_for, spawn, Running}`)를 전제로 한다.

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃과 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`git describe --tags` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이고, `api-contracts/` 아래는 이 저장소의 사본과 줄 번호까지 같다. **이 절의 사실은 전부 직접 읽어 확인한 것이다 — 밀레스톤 문서의 인용을 옮긴 것이 아니다.** 밀레스톤이 추측이라고 적어 둔 것 중 **소스를 읽어 확정된 것**과 **여전히 실측이 필요한 것**을 구분해 적는다.

**proto — `api-contracts/v1/dispatcher.proto` (전문을 읽었다)**
- `service V1Dispatcher { rpc DurableTask(stream DurableTaskRequest) returns (stream DurableTaskResponse) }` — `:10-11`. 레거시 `RegisterDurableEvent`/`ListenForDurableEvent`는 `:13-15`이고 `:13` 주석이 "deprecated after DurableEventLog is implemented"라고 적는다. **쓰지 않는다.**
- 요청 oneof — `:143-153`: `register_worker=1`, `memo=2`, `trigger_runs=3`, `wait_for=4`, `evict_invocation=5`, `worker_status=6`, `complete_memo=7`.
- 응답 oneof — `:166-177`: `register_worker=1`, `memo_ack=2`, `trigger_runs_ack=3`, `wait_for_ack=4`, `entry_completed=5`, `error=6`, `eviction_ack=7`, `server_evict=8`.
- **`DurableTaskMemoRequest`(`:99-112`)·`DurableTaskWaitForRequest`(`:126-141`)·`DurableTaskTriggerRunsRequest`(`:114-124`) 어디에도 `node_id`·`branch_id` 필드가 없다.** 셋 다 `{invocation_count=1, durable_task_external_id=2, …}`로 시작한다. **ref를 실어 보내는 요청은 `complete_memo`(`:93-97`) 하나뿐이고, 그 ref는 앞선 `memo_ack`가 준 것이다.**
- 반대로 **응답은 전부 ref를 싣는다**: `memo_ack{ref=1, memo_already_existed=2, memo_result_payload=3(optional bytes)}` `:39-43`, `wait_for_ack{ref=1}` `:51-53`, `entry_completed{ref=1, payload=2(bytes), is_failure=3, error_message=4(optional)}` `:55-60`, `error{ref=1, error_type=2, error_message=3}` `:160-164`. `trigger_runs_ack`만 ref 대신 `{durable_task_external_id, invocation_count, run_entries[]}`이고 항목이 `{node_id, branch_id, workflow_run_external_id}` `:33-37, :45-49`.
- `DurableEventLogEntryRef{durable_task_external_id=1, invocation_count=2, branch_id=3(int64), node_id=4(int64)}` — `:26-31`. 생성된 Rust 타입은 `#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]`라 **그대로 `HashMap`의 키로 쓸 수 있다**(`crates/hatchet-proto/src/gen/v1.rs:1427-1438`).
- `invocation_count` 주석 — `:100-104`: "monotonically increasing count that uniquely identifies an *attempt* … each time the task is started, it gets a new invocation count".
- `DurableTaskWorkerStatusRequest{worker_id=1, waiting_entries=2}` — `:88-91`, 항목 `DurableTaskAwaitedCompletedEntry{durable_task_external_id=1, branch_id=2, node_id=3, invocation_count=4}` — `:74-79`.
- `DurableTaskServerEvictNotice{durable_task_external_id, invocation_count, reason}` — `:82-86`, 주석 `:81`: "Sent by the server to notify a worker that its invocation is stale and should be cancelled."
- `enum DurableTaskErrorType{UNSPECIFIED=0, NONDETERMINISM=1}` — `:155-158`.

**proto — 나머지**
- `DurableEventListenerConditions{sleep_conditions=1, user_event_conditions=2}` — `api-contracts/v1/shared/condition.proto:46-49`. **`parent_override_conditions`가 없다**(작업 조건 `TaskConditions`는 `:39-43`에 셋 다 있다). `BaseMatchCondition{readable_data_key, action, or_group_id, expression}` — `:16-21`, `enum Action{CREATE=0, QUEUE=1, CANCEL=2, SKIP=3}` — `:9-14`.
- `CreateTaskOpts.is_durable = 14`(bool), `slot_requests = 15`(`map<string,int32>`) — `api-contracts/v1/workflows.proto:195-196`.
- `AssignedAction.durable_task_invocation_count = 21`(optional int32) — `api-contracts/dispatcher/dispatcher.proto:196`, 주석 `:195`: "(required for durable events, otherwise null)". 생성된 Rust는 `Option<i32>`(`crates/hatchet-proto/src/gen/_.rs:151`).

**Python SDK — `sdks/python/hatchet_sdk/clients/listeners/durable_event_listener.py` (전문을 읽었다)**
- **대기 중 ack의 키는 `(task_external_id, invocation_count)`뿐이다** — `:144-147`(`PendingEventAck = tuple[TaskExternalId, InvocationCount]`), 등록 `:664-666`, 조회 `:424-470`. 곧 **한 invocation에 ack는 한 번에 하나만 떠 있을 수 있다.** 그래서 `DurableContext`가 `_send_event_lock`으로 보내기+ack를 감싼다 — `context.py:816`(선언), `:886-893`(`aio_wait_for`), `:1148-1154`(`_aio_memo`), `:1046-1058`(spawn).
- **완료 대기의 키는 ref 넷 전부다** — `:143`(`PendingCallback = (TaskExternalId, InvocationCount, BranchId, NodeId)`), 등록은 **ack가 준 `node_id`/`branch_id`로**(`context.py:894-905`). 곧 **여러 대기가 동시에 떠 있을 수 있다.**
- 노드 id는 **서버가 준다**: `DurableTaskEventWaitForAck`·`DurableTaskEventMemoAck`가 `ack.ref.node_id`/`ack.ref.branch_id`를 그대로 싣는다 — `:97-104`, `:455-470`.
- 재연결: `_connect`가 새 큐를 만들고 **`register_worker` → `worker_status`** 순으로 보낸 뒤 옛 큐에 남은 요청을 옮긴다 — `:224-265`. 끊기면 **ack만 실패시키고**(`_fail_pending_acks`, `:370-384`) 완료 대기는 남긴다. `stop()`만 둘 다 실패시킨다(`_fail_all_pending`, `:352-361`).
- `worker_status`는 **1초마다**(`_send_loop`, `:313-318`) 그리고 **완료 대기를 새로 등록할 때마다**(`wait_for_callback`, `:745-747`) 나간다. 대기가 없으면 보내지 않는다(`:321-323`).
- ack에 **60초 시간 제한**이 있다 — `:588-605`(`_EVENT_ACK_TIMEOUT_S = 60.0`), 메시지: "The request may have been lost on the durable stream; failing the attempt so it can be retried." eviction ack는 30초(`:792-812`).
- `error{NONDETERMINISM}`은 **같은 ref의 ack·완료 대기·eviction ack에 모두 예외로 전달**된다 — `:529-578`. Python의 예외는 `NonDeterminismError(task_external_id, invocation_count, message, node_id)` — `sdks/python/hatchet_sdk/exceptions.py:8-15`.
- `server_evict` → `cleanup_task_state(task_id, invocation)`(그 invocation **이하**의 대기·ack·버퍼를 전부 취소) + 콜백 — `:508-528`, `:775-790`.
- **memo 노드도 `entry_completed`를 낳는다**: `consume_callback_without_blocking`(`:716-731`)이 memo ack 직후 **삼키는 대기**를 등록한다. 주석 `:715`: "we need this so that a memo wait + completion before a wait doesn't cause a hang / deadlock".
- 완료는 **서버가 보낸 순서대로** 대기자에게 넘긴다(`_drain_ordered_completions`, `:696-714`).

**Python SDK — `sdks/python/hatchet_sdk/context/context.py`**
- `DurableContext(Context)` — `:774-816`. `invocation_count`는 `self.action.durable_task_invocation_count or 1` — `:1105-1108`.
- `aio_wait_for(signal_key, *conditions, label)` — `:848-906`: 조건을 `DurableEventListenerConditions`로 만들고(`build_conditions_proto`), 락 안에서 `send_event(WaitForEvent)` → ack → 락 밖에서 `wait_for_callback(ref)` → **`result.payload or {}`를 돌려준다.** `signal_key`는 **새 경로에서 와이어에 나가지 않는다**(레거시 경로와 eviction 장부에만 쓰인다).
- `aio_sleep_for` — `:908-945`: 조건 하나(`SleepCondition`)로 `aio_wait_for`를 부르고, 결과를 `res["CREATE"]`의 **첫 항목**에서 꺼낸다. 주석 `:929-933`: "the engine returns an object like this: `{"CREATE": {"signal_key_1": [{"id": ...}]}}`".
- `aio_wait_for_event(key, …)` — `:970-1034`: 같은 모양으로 `UserEventCondition` 하나를 보내고 `res["CREATE"]`의 첫 값 **첫 항목**을 페이로드로 돌려준다(`payload_validator`로 검증). `lookback_window`를 쓰려면 `scope`가 있어야 한다(`:1012-1015`).
- `_aio_memo` — `:1111-1193`: 엔진이 `v0.80.0` 미만이면 **경고만 하고 함수를 그냥 부른다**(`:1131-1138`). 아니면 `memo{key, payload 없음}` → ack; `consume_callback_without_blocking`; `memo_already_existed && payload` 면 역직렬화해 돌려주고, 아니면 함수를 부르고 `complete_memo`를 보낸다. **키는 `sha256(step_run_id + json(args) + json(kwargs))`** — `:94-99`.
- `aio_now` — `:1199-1210`: `_aio_memo(self._now, MemoNowResult)`. `aio_sleep_until` — `:1212-1225`: `aio_now()`로 지금을 정하고 `aio_sleep_for(wake_at - now)`.

**Go SDK**
- `pkg/client/durable_task_listener.go` — 파이썬과 같은 구조. ack 키 `PendingAckKey{TaskID, SignalKey=invocation_count}` `:33-37`(주석이 "SignalKey … really represents the invocation count"라고 적는다), 완료 키 `PendingCallbackKey{TaskID, SignalKey, NodeID, BranchID}` `:39-44`.
- 연결: `handleStream`이 **`register_worker`를 먼저 보내고**(`:443-457`) 송신 고루틴이 **첫 일로 `worker_status`**를 보낸 뒤(`:516-522`) **1초 티커**(`:21`, `:547-553`)와 `statusChanged` 신호(`:314`, `:996-1003`)로 다시 보낸다. 대기가 없으면 `nil`을 만들어 보내지 않는다(`:1013-1039`).
- 재연결: 연결이 끊기면 `failPendingAcks`만(`:405-411`), `terminateCallbackState`는 루프가 끝날 때만(`:388-390`). 재연결 간격 2초 고정(`:20`).
- **주인 없는 완료는 10초 TTL 버퍼에 담는다** — `cacheCompletionLocked`/`pruneExpiredCompletionsLocked` `:1041-1061`, 대기 등록 때 먼저 버퍼를 본다 `:289-315`. 파이썬의 "순서 보존 큐"와 다른 선택이고, **Go 쪽이 우리 구조에 맞는다**(AGENTS.md: 와이어 기본값은 Go).
- `SendWaitForRequest` — `:696-745`: ack를 기다려 `ref`를 얻고 그 ref로 `WaitForCallback`. `WaitForCallback` — `:656-691`: `is_failure`면 `error_message`로 실패시키고, 아니면 `payload` 바이트를 돌려준다.
- `SendMemoRequest`/`SendMemoCompleted` — `:758-813`. `memo_key`는 **사용자 문자열 그대로**: `memoKey := []byte(key)` — `pkg/worker/context.go:1285`.
- `pkg/worker/context.go:1153-1262` — `waitFor`: `conditions.ToPB(v1.Action_CREATE)`의 sleep·user event 조건만 `DurableEventListenerConditions`에 옮긴다(`:1186-1191`), `label`은 늘 `""`(`:1207`). 엔진이 v0.80.0 미만이면 레거시 `RegisterDurableEvent` 경로(`:1217-1247`).
- 결과 모양 — `:1008-1077`: `WaitResult`는 `map[string]map[string][]map[string]interface{}`이고, `Keys()` 주석이 "readable keys of the conditions … such as user event keys and `sleep:<duration>` entries"라고 적는다. `Unmarshal(key, …)`은 **바깥 맵을 훑어** 그 키의 **첫 항목**을 꺼낸다.
- `Memo` — `:1270-1327`: **인-프로세스 캐시**를 먼저 본다(같은 키를 같은 실행에서 두 번 부르면 와이어에 나가지 않는다). `Now()`는 `Memo("__now__", …)` — `:1330-1342`. `SleepUntil`은 `Now()` 뒤 남은 시간이 0 이하면 **아무것도 하지 않고 돌아온다** — `:1352-1362`.
- `InvocationCount`: 액션에 없거나 0이면 **1** — `sdks/go/client.go:390-396`("The engine omits invocation_count on the first invocation"), 파이썬도 같다.
- 워커: durable 액션도 **같은 액션 목록에 등록**된다(`RegisterAction`) — `sdks/go/client.go:299-320`. durable 스트림은 **첫 durable 액션에서 지연 시작**(`ensureDurableInfra`, `:346-377`). `slot_config` 계산 — `:439-491`: durable 작업이 있으면 `durable: 1000`, default 슬롯을 요구하는 작업이 있으면 `default: 100`, 아무것도 없으면 `default: 100`.
- 버전 게이트: `MinEngineVersion{SlotConfig: "v0.78.23", DurableEviction: "v0.80.0", Observability: "v0.82.0"}` — `sdks/go/engine_version.go:11-19`. 파이썬은 여기에 `BATCHING = "v0.88.1"`을 더한다 — `sdks/python/hatchet_sdk/engine_version.py:4-10`. **durable 코어에 별도 게이트는 없고, 새 `DurableTask` 경로 전체가 `DurableEviction`(v0.80.0) 게이트를 탄다** — 우리 `MIN_ENGINE_VERSION`과 같은 값이므로 **게이트를 만들 필요가 없다**.
- `sdks/go/durable_child.go` 전체와 `trigger_runs`/`evict_invocation`은 **P7**의 것이다. 이 단계는 그 두 oneof 분기를 **보내지 않는다**(목의 기본 규칙도 답하지 않는다).

**엔진 구현은 이 체크아웃에 없다.** `DurableTask`를 서비스하는 서버 코드(이벤트 로그, 노드 번호 매기기, NONDETERMINISM 판정, `server_evict` 발동 조건)는 공식 저장소(OSS)에 포함되어 있지 않다(전수 grep: proto·SDK·SDK 테스트뿐). **그래서 아래는 읽어서 알 수 없고 반드시 실측해야 한다 — Task 0이 있는 이유다:** 노드 번호가 0부터인지 1부터인지, `branch_id`의 값, `entry_completed`가 memo 노드에도 오는지, `wait_for`의 완료 페이로드가 **정말 이벤트 값을 담는지**, v0.80.0이 모든 oneof 분기를 아는지, `worker_status`를 안 보내면 무슨 일이 나는지, 재배정까지 걸리는 시간.

**이 저장소의 현재 코드 (구현자가 고칠 지점)**
- `src/declare/task.rs` — `ErasedHandler`(`:24-29`), `TaskOptions`(`:32-47`), `TaskDef`(`:78-84`), `TaskBuilder::handler`(`:426-463`), `Task<I, O>`(`:469-473`).
- `src/declare/workflow.rs` — `WorkflowDef::actions`(`:373-385`), `to_request`(`:387-…`), `task_opts`(`:735-770`, **`slot_requests: {"default": 1}`를 이미 보낸다**), `Register` impl(`:337-350`).
- `src/declare/mod.rs` — `wire_name`(`:42-44`), `action_id`(`:47-49`), `pub(crate) use task::{ErasedHandler, TaskDef, …}`(`:20`).
- `src/declare/condition.rs` — `Condition`(`:96-102`), `readable_data_key`(`:215-228`, sleep은 `sleep:<n>ms`), `ConditionSet`(`:382-…`), `Gates`/`validate`(`:463-531`), `to_proto`(`:534-582`), `duration_expr`(`:584-586`), `timestamp`(`:593-…`). **durable 쪽 매핑은 여기 새 함수로 더한다.**
- `src/worker/mod.rs` — `WorkerBuilder`(`:82-91`), `slots`(`:122-125`), `build`(`:206-272`), `registration`(`:274-316`, **`slot_config`가 지금은 늘 `{"default": slots}`**), `Worker`(`:318-326`), `run`(`:385-447`, 하트비트를 스폰하고 리스너 루프를 돌린 뒤 드레인한다), `connecting`(`:599-…`).
- `src/worker/runner.rs` — `Runner`(`:52-54`), `Inner{handlers: HashMap<String, ErasedHandler>, …}`(`:57-70`), `dispatch`(`:108-125`), `start`(`:169-199`), `cancel`(`:200-212`), `Inner::cancel_run`(`:268-284`), `run`(`:331-…`, **취소된 실행은 터미널 이벤트를 보내지 않는다** `:441-450`), `execute`(`:459-…`, `Context::new` 호출은 `:468-476`).
- `src/context.rs` — `Context`(`:72-75`), `Inner`(`:93-118`), `Context::new`(`:842-866`), `action()`(`:892-894`), `client()`(`:897-899`), `engine()`(`:904-913`), `placeholder()`(`:917-927`).
- `src/runs/listener.rs` — 재연결 양방향 스트림의 본보기: `with_backoff`(`:102-115`), `Shared`/`State`(`:183-203`), `run`(`:365-461`), `serve`(`:492-…`), 단위 테스트 스타일(`:602-`, 스크립트된 스트림 + 고정 지연).
- `src/error.rs` — `Error`는 `#[non_exhaustive]`(`:5`). 새 변형은 여기 끝에 더한다.
- `src/task_error.rs` — **`impl<E: std::error::Error> From<E> for TaskError`가 무조건 `TaskError::new`(재시도 가능)를 만든다**(`:58-62`). 「Corrections」 3번의 근거다.
- `src/client.rs` — `dispatcher_grpc`(`:195-197`), 자유 함수 `dispatcher_grpc`(`:277-284`), `subscribing`(`:296-312`, connect 함수 본보기), `runs()`(`:252-255`).
- `crates/hatchet-testkit/src/state.rs` — `State`(`:57-85`), **`Subscribers<T>`(`:106-172`, P5가 일반화해 둔 것)**, `open_run_subscription`(`:478-489`, 요청 기록 태스크를 스폰하는 본보기), `record_run_requests`(`:525-533`), `SubscriberStream`(`:600-…`).
- `crates/hatchet-testkit/src/dispatcher.rs` — `MockDispatcher`(`:28-35`), `subscribe_to_workflow_runs`(`:101-109`, 양방향 스트림 본보기), `BoxStream<T>`(`:25`).
- `crates/hatchet-testkit/src/lib.rs` — `MockEngine::start`(`:249-292`, 서비스 넷을 붙인다), 겉면(`:294-677`), `Drop`(`:680-689`).
- `crates/hatchet-testkit/Cargo.toml` — `hatchet-proto`를 **`features = ["server"]`로 이미 쓴다**(`:13`) → `v1_dispatcher_server`가 생성되어 있다(`crates/hatchet-proto/src/gen/v1.rs:1877-1925`).
- `crates/hatchet-proto/tests/grpc_paths.rs` — 경로 테스트 모양(`:50-76`). P6는 `/v1.V1Dispatcher/{DurableTask, RegisterDurableEvent, ListenForDurableEvent}` 셋을 더한다.
- `crates/hatchet-integration-tests/tests/engine/harness.rs` — `engine()`(`:100`), `requested_version()`(`:129`), `namespace(test)`(`:142`), `within`(`:156`)/`within_for`(`:166`), `spawn`(`:183`)→`Running{stop, ask_to_stop, has_stopped, wait}`(`:177-225`), `RUN_LIMIT = 60s`(`:72`). **`Running`에는 지금 "거칠게 죽이기"가 없다** — Task 6이 `abort`를 더한다.
- `README.md:178` — 로드맵 항목 "Durable tasks (the `V1Dispatcher.DurableTask` stream) and batch tasks." **P6는 이 줄에서 durable만 지우고 batch는 남긴다.** Supported scope의 행들은 `:171-175`, 의도적 차이는 지금 **일곱 개**(`:196`).

---

## Corrections to the milestone doc

P6 절(`docs/2026-09-22-hatchet-rs-post-mvp.md:445-539`)을 공식 체크아웃·이 저장소의 현재 코드와 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **`node_id`·`branch_id`는 SDK가 매기지 않는다 — 서버가 매기고 ack의 `ref`로 돌려준다.** 밀레스톤(`:483`, `:521`, `:533`)은 "핸들러가 durable 지점을 지날 때마다 SDK가 `node_id`를 하나씩 매긴다", "같은 durable 실행에서 `node_id`가 0부터 순차 증가", "SDK가 어떻게 매기는지가 proto에 없다"고 적었다. **와이어를 읽으면 SDK가 매길 자리가 없다**: `memo`·`wait_for`·`trigger_runs` 요청에 node/branch 필드가 아예 없고(`dispatcher.proto:99-141`), 응답만 `ref`를 싣는다(`:39-60`). 공식 SDK 둘 다 ack에서 받은 `ref.node_id`/`ref.branch_id`로 완료 대기를 건다(`durable_event_listener.py:97-104, 455-470`; `durable_task_listener.go:696-745`). → **`DurableContext`에 순번 카운터를 두지 않는다.** 결정성의 축은 "같은 순서로 같은 종류의 요청을 낸다"이고, 그것을 지키는 장치는 **invocation당 요청 직렬화**(2번)다. 합격 기준 6을 다시 쓴다(아래 20번).
2. **한 invocation에 ack는 한 번에 하나만 떠 있을 수 있다 → 요청을 직렬화한다.** ack 표의 키가 `(durable_task_external_id, invocation_count)`뿐이라(`durable_event_listener.py:144-147`, `durable_task_listener.go:33-37`) 같은 invocation의 요청 둘이 동시에 떠 있으면 **두 번째가 첫 번째의 자리를 덮어쓴다.** 공식 SDK는 파이썬의 `_send_event_lock`(`context.py:816`)으로 막는다. → `DurableContext`가 **비동기 뮤텍스**를 들고 "요청을 큐에 넣고 ack를 받을 때까지"를 감싼다. **완료 대기(`entry_completed`)는 락 밖**이므로 여러 개가 동시에 떠 있을 수 있다(키가 ref 전체다).
3. **`DurableContext`의 메서드는 `Result<T, TaskError>`를 돌려준다.** 밀레스톤(`:461-472`)은 `Result<()>`(= `Result<_, crate::Error>`)를 적었다. 그런데 `src/task_error.rs:58-62`의 블랭킷 `impl<E: std::error::Error> From<E> for TaskError`는 **무조건 재시도 가능**을 만든다 → 핸들러가 `ctx.sleep_for(..).await?` 한 번만 써도 **NONDETERMINISM이 재시도 가능한 실패가 되어 합격 기준 7이 깨진다**(그리고 재시도해도 같은 오류가 난다). → durable 메서드는 핸들러 안에서만 부를 수 있으므로 **핸들러의 오류 타입을 그대로 돌려준다.** `Error::Nondeterminism`은 밀레스톤대로 추가하고(스트림 계층이 만든다), `src/durable/mod.rs`의 **한 함수**(`fn task_error(Error) -> TaskError`)가 재시도 가능 여부를 정한다: `Nondeterminism` → `non_retryable`, 그 밖 → `new`(재시도 가능).
4. **`wait_for`/`wait_for_labeled`는 `Vec<DurableEvent>`를 돌려준다.** 밀레스톤(`:465-466`)은 `Result<DurableEvent>` 하나다. 그런데 엔진의 완료 페이로드는 **readable key별 맵**이고(`pkg/worker/context.go:1008-1051`) 조건을 여럿 AND로 걸면 여럿이 매칭될 수 있다. 하나만 돌려주면 나머지는 **조용히 사라진다.** → 일반 `wait_for`는 `Vec<DurableEvent>`(키 순 정렬, 결정적), 조건이 하나인 `wait_for_event`는 `DurableEvent` 하나, `sleep_for`/`sleep_until`은 `()`를 돌려준다.
5. **memo 키는 사용자 문자열을 그대로 바이트로 보낸다**(Go `[]byte(key)`, `pkg/worker/context.go:1285`). 파이썬은 `sha256(step_run_id + 인자)`로 만들지만(`context.py:94-99`) 밀레스톤의 API가 이미 `memo(key, f)`이고 AGENTS.md의 기본값은 Go다. **같은 invocation에서 같은 키를 두 번 부르면 인-프로세스 캐시가 답한다**(Go `:1271-1279`) — 와이어에 노드가 하나만 생기므로 재생도 안전하다.
6. **memo는 노드를 하나 만들고 그 노드의 `entry_completed`도 온다(고 공식 SDK가 전제한다).** 파이썬이 memo ack 직후 **삼키는 대기**를 등록한다(`durable_event_listener.py:715-731`). 우리는 Go처럼 **주인 없는 완료를 TTL 버퍼(10초)에 담아 두었다가 버린다** — 대기가 나중에 붙으면 거기서 꺼내 쓰고, 안 붙으면 만료된다. 파이썬의 순서 보존 큐는 만들지 않는다(그 큐는 "대기자가 아직 없으면 뒤엣것도 못 준다"는 규칙이라 우리 구조에서는 memo 하나로 교착이 난다). Task 0 프로브 B가 **memo 노드에 정말 `entry_completed`가 오는지** 실측한다.
7. **`worker_status`는 재연결 직후 + 1초마다 + 대기를 새로 걸 때마다 보낸다.** 밀레스톤(`:495`)은 "재연결 뒤"만 적었다. Go는 송신 루프의 첫 일로 보내고 1초 티커와 `statusChanged` 신호로 다시 보낸다(`durable_task_listener.go:21, 498-553, 996-1003`), 파이썬도 같다(`durable_event_listener.py:264, 313-318, 745-747`). **기다리는 것이 없으면 보내지 않는다.**
8. **재연결은 ack만 실패시키고 완료 대기는 살린다.** 밀레스톤에 규칙이 없다. Go `failPendingAcks`(연결 리셋) vs `terminateCallbackState`(루프 종료) — `:388-411`. 근거가 분명하다: ack는 그 연결에 보낸 요청에 대한 것이라 다시 보내야 하고(그러나 **다시 보내면 노드가 하나 더 생긴다** → 다시 보내지 않고 그 durable 작업 시도를 실패시킨다), 완료 대기는 이벤트 로그에 남아 있으므로 새 연결에서 `worker_status`로 다시 알리면 된다.
9. **`invocation_count`는 없거나 0이면 1이다**(Go `sdks/go/client.go:390-396`, Python `context.py:1106-1108`). 밀레스톤(`:496`)은 "durable 작업이면 반드시 있다"고 적었지만 Go의 주석은 **첫 invocation에는 없다**고 말한다. `AssignedAction.durable_task_invocation_count.unwrap_or(1).max(1)`.
10. **버전 게이트를 만들지 않는다.** 밀레스톤(`:504-506`)의 결론과 같지만 근거가 다르다: 파이썬은 `DurableTask` 스트림 경로 **전체**를 `MinEngineVersion.DURABLE_EVICTION = v0.80.0`으로 게이트하고 그 미만에서는 레거시 경로로 간다(`context.py:875-880`, `engine_version.py:8`). 우리 `MIN_ENGINE_VERSION`이 v0.80.0이므로 **게이트가 필요 없고 레거시 경로도 필요 없다.** 대신 **두 버전 모두에서 통합 테스트가 돈다**(기준 9·10)는 것으로 이 사실을 고정한다. Task 0이 v0.80.0에서 분기 하나라도 `Unimplemented`가 나는지 확인하고, 나면 그때 `feature_versions`에 올린다.
11. **워커의 `slot_config`는 등록된 선언에서 계산한다.** 지금 코드는 늘 `{"default": slots}`를 보낸다(`worker/mod.rs:308-311`). Go `resolveWorkerSlotConfig`(`sdks/go/client.go:439-491`)대로: default 슬롯을 요구하는 작업이 있으면 `default: <slots>`, durable 작업이 있으면 `durable: <durable_slots>`, 아무것도 없으면 `default: <slots>`. 합격 기준 1이 그대로 이것을 요구한다.
12. **`server_evict`는 "취소와 같은 규칙"이 아니라 정확히 러너의 취소 경로다.** 밀레스톤(`:523`)의 뜻은 맞지만 구현이 정해져 있지 않다. → 스트림이 `server_evict`를 받으면 (a) 그 `(task_id, invocation)` **이하**의 ack·완료 대기·버퍼를 끊고(Go `CleanupTaskState`), (b) 워커가 준 콜백으로 `Runner::cancel(task_id)`를 부른다 — 그러면 취소 토큰이 켜지고 **터미널 이벤트가 억제된다**(`runner.rs:441-450`, 이미 있는 동작). 핸들러 쪽 대기는 (a) 때문에 오류로 깨어나고, 그 오류는 억제된다.
13. **취소 안전성: 지킬 것은 카운터가 아니라 "요청 순서"다.** 밀레스톤의 지시("reserve the node id before sending")는 1번 때문에 성립하지 않는다. 실제 규칙 셋을 rustdoc에 적는다: (a) **요청은 큐에 들어간 순간 되돌릴 수 없다** — 대기 future를 드롭해도 노드는 이미 생긴다; (b) 드롭된 대기의 완료는 TTL 버퍼에서 만료된다(누수 없음); (c) **`tokio::time::timeout`이나 `select!`로 durable 대기를 잘라 내고 다른 분기로 가면 재실행 때 요청 순서가 달라져 NONDETERMINISM이 난다** — durable 대기는 `sleep_for`·`wait_for`의 조건으로 표현해야 한다. ack 표 항목은 future가 드롭되면 가드가 치운다.
14. **`label`은 Python에만 있는 기능이다**(Go는 늘 `""` — `pkg/worker/context.go:1207`). 밀레스톤대로 `wait_for_labeled`를 만들되 **"Go에 없고 Python을 따른다"**를 rustdoc과 README의 의도적 차이 항목에 적는다(전 단계 공통 규칙의 요구).
15. **`entry_completed.is_failure`를 처리한다.** 밀레스톤에 규칙이 없다. `is_failure`면 대기는 `error_message`(없으면 기본 문구)로 실패한다 — Go `WaitForCallback:683-690`. 이 단계에서는 자식 실행이 없으므로 나올 일이 드물지만, 조용히 성공으로 바꾸면 안 된다.
16. **완료 페이로드의 모양은 `{"CREATE": {<readable key>: [payload, …]}}`이고 SDK가 벗긴다.** 밀레스톤(`:474`)은 `DurableEvent { key, payload }`만 적었다. 바깥 키는 `Action`의 이름(`CREATE`)이다(`condition.proto:9-14`, `pkg/worker/context.go:1049-1051`). → 파싱은 **한 함수**(`fn matches(Value) -> Vec<DurableEvent>`)에 모으고, **모양이 다르면 버리지 말고 통째로 `DurableEvent{key: "", payload: <원문>}` 하나로 넘긴다**(엔진이 모양을 바꿔도 값을 잃지 않는다). 페이로드가 정말 채워져 오는지는 **Task 0 프로브 C가 실측한다**(P2에서 작업 조건은 페이로드를 주지 않는 것이 확인되었다 — carryover 참조).
17. **ack에 시간 제한을 둔다(60초).** 밀레스톤에 없다. 파이썬의 `_EVENT_ACK_TIMEOUT_S = 60`(`durable_event_listener.py:587-605`)과 같은 값·같은 이유: 스트림에서 요청이 유실되면 핸들러가 영원히 멈춘다. **"멈출 수 있는 것은 전부 경계를 둔다"**(P1–P5의 교훈). 시간이 지나면 그 durable 작업 시도를 **재시도 가능한 오류**로 실패시킨다.
18. **durable 스트림은 지연 시작이 아니라 `Worker::run`이 연다.** 공식 SDK 둘은 첫 durable 액션에서 지연 시작한다(`sdks/go/client.go:346-377`) — 워커 id를 액션에서야 알기 때문이다. **우리는 `WorkerBuilder::build`에서 이미 워커 id를 안다.** 그러므로 durable 작업이 하나라도 등록된 워커는 `run`에서 곧바로 스트림을 연다 — 합격 기준 2("워커가 스트림을 열고 첫 메시지로 `register_worker`")가 **실행 없이도** 검증 가능해지고, 첫 durable 작업이 ack를 기다리며 연결까지 기다리는 일도 없다.
19. **`durable_slots(0)`은 거부한다**(`slots(0)`과 같은 규칙, `worker/mod.rs:207-212`). 밀레스톤에 없다. durable 슬롯이 0인데 durable 작업을 등록하면 엔진이 영원히 배정하지 않는다 — 조용한 교착보다 등록 시 오류가 낫다.
20. **합격 기준을 다시 쓴다(1·2·5·6·7·8은 뜻을 유지하고 검증 방법만 고친다).** 기준 6은 "`node_id`가 0부터 순차 증가"가 아니라 **"SDK는 노드 id를 만들지 않는다"**를 증명한다: 목이 일부러 **100부터, 게다가 뒤섞인 순서로** ref를 주어도 SDK가 그 ref로 대기를 걸고 그 ref의 완료로 깨어나며, 두 durable 실행이 한 스트림을 공유해도 서로의 완료를 가져가지 않는다. 기준 3의 `30s` sleep은 목에서만 쓰고 **실제 엔진 테스트는 5초 이상**(P2 관찰). 나머지는 그대로.
21. **`MockEngine::durable_respond`의 시그니처를 정한다.** 밀레스톤(`:510`)의 `|req| -> Option<DurableTaskResponse>`만으로는 "기본 규칙대로 답해 달라"를 표현할 수 없다. → `Fn(&DurableTaskRequest, &DurableReplies) -> Option<DurableTaskResponse>`로 두고, `DurableReplies`가 `next_ref(task_id, invocation)`와 `default(request)`를 준다. 규칙을 꽂지 않으면 기본 규칙이 답한다.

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
  - 통합 테스트는 엔진 하나를 공유한다 → 테스트마다 **소문자** 고유 네임스페이스(`harness::namespace("my_test")` → `it-my-test-k3f9qz`)와 고유 워커 이름. 테스트 하나당 `Client` 하나.
  - **함정: `harness::namespace`가 돌려주는 문자열에는 끝의 `_`가 없다.** `Client::builder().namespace(..)`가 `config::namespace::normalize`로 `_`를 붙인다. 원시 proto로 같은 이름을 만들 때는 `client.config().namespace()`를 쓰고 **`format!("{namespace}{name}")`**(사이에 `_`를 또 넣지 않는다). 워크플로 이름은 **전부 소문자**여야 한다(`declare::wire_name`), 액션 id는 `lower("<workflow>:<task>")`.
  - 실행 명령(버전마다 따로, 필터로 좁혀서):
    ```sh
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4
    ```
    마지막에는 필터 없이 전체를 두 버전에서 한 번씩 돌린다.
  - **오래 걸리는 실행은 백그라운드로 로그 파일에 흘리고 주기적으로 확인한다.** 전경에서 5분 넘게 기다리는 명령은 **금지**(WATCHDOG):
    ```sh
    bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p6 --test-threads=1 --nocapture > /tmp/p6-spike-107.log 2>&1' &
    ```
    그리고 `tail -30 /tmp/p6-spike-107.log`를 몇 분마다 본다. **돌고 있는 스위트를 죽이지 않는다**(엔진 컨테이너를 공유한다).
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - **원시 스트림은 반드시 시간 제한 안에서 연다**(P4·P5의 교훈): 새로 연 서버 스트림은 **할 말이 생길 때까지 응답 헤더를 보내지 않을 수 있다.** 스파이크에서 `durable_task(..)`를 부를 때도 `tokio::time::timeout(..)`으로 감싸고, 시간이 지나면 관찰로 기록하고 넘어간다.
  - **시간에 예민한 테스트의 규칙(P2–P5에서 확립, 그대로 적용):** (a) "언제 무엇이 일어났나"는 벽시계가 아니라 **핸들러가 mpsc로 보내는 관찰**로 판정한다, (b) 하한은 **트리거 시각** 기준으로 재고 여유 있게 본다, (c) 상한은 `within_for`로 넉넉히, (d) **부정 증명("다시 기다리지 않았다")은 반드시 같은 창에서 발동했어야 할 관찰 가능한 대조군과 함께 둔다**, (e) 잠·창은 **5초 이상**(1초짜리 sleep 조건은 두 버전 모두에서 발동하지 않았다).
  - **실행별 사실은 실행 id로 짝지어 증명한다**: 관찰에 `ctx.task_run_id()`·`ctx.invocation_count()`를 함께 실어 보내고 그것으로 짝짓는다. 세어서 맞히지 않는다.
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`.
  - **`wait_for_durable_streams`는 edge-triggered라 재연결을 세는 데 쓰지 않는다.** 재연결은 `wait_for_calls("DurableTask", n)`으로 센다 — 호출 수는 줄지 않으므로 건너뛸 수 없다.
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- **P1–P5에서 관찰된 사실(테스트를 짤 때 쓴다):** 엔진은 등록을 거의 무엇이든 받아들인다 → **수용 ≠ 동작, 기능마다 행동 프로브가 따로 있어야 한다.** v0.80.0은 실행의 첫 작업을 배정하는 데 4–20초가 걸릴 수 있다(창은 넉넉히). 1초짜리 sleep 조건은 두 버전에서 발동하지 않았다. 취소는 취소 시점에 없던 작업에 닿지 않는다. 작업 조건의 이벤트 페이로드는 워커에 오지 않는다(durable은 따로 볼 것 — Task 0 프로브 C).
- 공개 항목에는 rustdoc(**컴파일되는** 예제 포함), 빌더·핸들에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **디스크:** 태스크를 시작할 때마다 `df -h /`. **여유가 10 GiB 미만이면 멈추고 보고한다.** 필요하면 `cargo clean -p hatchet-integration-tests`.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`).
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행은 백그라운드로 로그에 흘리고 주기적으로 확인하며, 중간 보고(스파이크 결과 표를 조금씩 채우는 것 포함)를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <kebab-topic>`로 조각을 추가한다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다. **이 단계에는 깨는 변경이 없다**(전부 추가) — `Error`에 변형이 느는 것은 `#[non_exhaustive]` 덕분에 깨지 않는다는 점을 조각에 적는다.

## 목 엔진(`MockEngine`) 확장

전부 Task 1에서 한다. P5가 만든 `Subscribers<T>`를 **세 번째 구독 종류**로 재사용하되, durable 스트림은 양방향이라 **요청을 읽어 그 스트림에만 답하는 반쪽**이 더 필요하다.

1. **`crates/hatchet-testkit/src/v1_dispatcher.rs`(새 파일)** — `impl V1Dispatcher for MockV1Dispatcher`: `durable_task`는 `enter_stream("DurableTask", …)`로 호출을 기록하고 스트림을 연 뒤 요청 기록 태스크를 스폰한다. `register_durable_event`/`listen_for_durable_event`는 `enter`한 뒤 `unsupported`(레거시 경로는 쓰지 않는다는 것을 목이 고정한다).
2. **`state.rs`**: `durable_streams: Subscribers<DurableTaskResponse>`(브로드캐스트용) + `durable_nodes: Mutex<HashMap<(String, i32), i64>>`(기본 규칙이 ref를 만들 때 쓰는 노드 번호) + `durable_rule: Mutex<Option<DurableRule>>`. `Subscribers<T>`에 **`sender(id)`** 하나를 더한다 — 요청을 읽은 태스크가 **자기 스트림에만** 답하기 위해서다(ack가 다른 워커에게 가면 안 된다).
3. **`MockEngine`의 겉면**:
   - `durable_requests() -> Vec<DurableTaskRequest>`(= `requests_to::<DurableTaskRequest>("DurableTask")`, 편의 이름),
   - `durable_respond(rule)` — 「Corrections」 21번의 시그니처,
   - `complete_durable_entry(ref, payload, is_failure)`, `complete_durable_entry_with_error(ref, message)`,
   - `durable_nondeterminism(ref, message)`, `server_evict(task_id, invocation_count, reason)`,
   - `disconnect_durable_streams()` / `disconnect_durable_streams_with(status)`,
   - `durable_stream_count()`, `wait_for_durable_streams(n)`.
4. **기본 규칙**(`DurableReplies::default`): `register_worker` → 같은 worker_id로 `register_worker`; `wait_for` → `wait_for_ack{ref: next_ref(..)}`; `memo` → `memo_ack{ref: next_ref(..), memo_already_existed: false}`; `worker_status`·`complete_memo` → 답하지 않는다; `trigger_runs`·`evict_invocation` → **답하지 않는다**(P7). `next_ref`는 `(task_id, invocation)`별로 0부터 센다.
5. **라우팅은 하지 않는다**(P5와 같은 정책): `complete_durable_entry`·`server_evict`·`durable_nondeterminism`은 열려 있는 **모든** durable 스트림에 간다. 목의 머리말(`lib.rs:30-38`)에 한 줄 더한다. 테스트는 "SDK가 무엇을 보냈는가"를 **기록된 요청**으로 단언한다.
6. **`Drop`에서 durable 스트림도 끊는다**(`impl Drop for MockEngine`) — 열린 스트림이 graceful shutdown을 붙잡지 않게.
7. `MockEngine::start`에 `V1DispatcherServer`를 붙인다(gzip accept/send는 다른 서비스와 같게).

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/durable/mod.rs` | (생성) `DurableContext`, `DurableEvent`, `DurableInvocation`, `fn task_error`, 완료 페이로드 파싱, 단위 테스트 |
| `src/durable/stream.rs` | (생성) `DurableStream`, `Shared`(ack 표·대기 표·완료 버퍼), 루프 `run`, 상수(`ACK_TIMEOUT`·`COMPLETION_TTL`·`WORKER_STATUS_INTERVAL`·`REQUEST_BUFFER`), 단위 테스트 |
| `src/declare/task.rs` | `TaskOptions`에 `durable: bool`, `TaskBuilder::durable_handler`, `TaskDef.durable` |
| `src/declare/workflow.rs` | `task_opts`가 `is_durable`·`slot_requests`를 채운다, `actions()`가 durable 여부를 함께 돌려준다 |
| `src/declare/condition.rs` | `pub(crate) fn to_durable_proto(namespace, &ConditionSet) -> Result<v1::DurableEventListenerConditions, String>`와 그 검증 |
| `src/worker/mod.rs` | `WorkerBuilder::durable_slots`, `slot_config` 계산, `Worker::run`이 durable 스트림을 열고 닫는다 |
| `src/worker/runner.rs` | `handlers`가 durable 여부를 들고, durable 액션에 `DurableInvocation`을 붙여 `Context`를 만든다, `Runner::cancel`을 `pub(crate)`로 |
| `src/context.rs` | `Inner.durable: Option<DurableInvocation>`, `Context::new`의 인자 하나 추가, `pub(crate) fn durable()` |
| `src/client.rs` | `pub(crate) fn v1_dispatcher_grpc()`, durable 스트림의 connect 함수 |
| `src/error.rs` | `Error::Nondeterminism { task_run_id, invocation_count, node_id, message }` |
| `src/lib.rs` | `DurableContext`·`DurableEvent` 재노출, 크레이트 문서에 durable 한 문단 |
| `crates/hatchet-testkit/src/v1_dispatcher.rs` | (생성) `MockV1Dispatcher` |
| `crates/hatchet-testkit/src/state.rs` | durable 스트림 상태·기본 규칙·`Subscribers::sender` |
| `crates/hatchet-testkit/src/lib.rs` | `MockEngine`의 새 겉면, `V1DispatcherServer` 등록, `Drop`, 머리말 |
| `crates/hatchet-proto/tests/grpc_paths.rs` | `/v1.V1Dispatcher/{DurableTask, RegisterDurableEvent, ListenForDurableEvent}` 경로 테스트 |
| `tests/durable.rs` | (생성) 목 서버: 합격 기준 1–8 전부 |
| `examples/durable_approval.rs` | (생성) durable 승인 흐름(sleep → 이벤트 대기 → memo) |
| `examples/README.md` | 새 예제 설명 한 줄 |
| `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap(durable만 삭제) / Differences(`label`) / Known limitations(결정성 규칙) |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | 닫는 항목 둘 삭제, P6가 남기는 새 관찰 추가 |
| `docs/2026-09-22-hatchet-rs-post-mvp.md` | P6 절을 "완료"로, 대응표 1·4·26번 비고 갱신 |
| `crates/hatchet-integration-tests/tests/engine.rs` | 새 모듈 선언(`durable`) |
| `…/tests/engine/harness.rs` | `Running::abort`(거칠게 죽이기) |
| `…/tests/engine/spike_p6.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/durable.rs` | (생성) 합격 기준 9·10·11 |

---
### Task 0: 실제 엔진 스파이크 — 노드 id는 누가 매기고, 무엇이 언제 오는가 (**Docker 필요**)

**왜:** P6에서 **엔진만 아는 것이 결정적이다.** `DurableTask`를 서비스하는 서버 코드는 공식 저장소에 없고(전수 grep), proto는 노드 번호·재생·짝맞춤 규칙을 한 줄도 적지 않는다. 소스 읽기로 **확정된 것**(「Corrections」 1·2·7·8번: 노드 id는 서버가 매기고, ack는 invocation당 하나, `worker_status`는 1초마다, 재연결은 ack만 실패)과 **읽어서 알 수 없는 것**이 갈린다. 뒤 태스크가 분기할 수 있도록 **후자를 전부 실측한다**:

1. **ref의 실제 값** — `node_id`가 0부터인지 1부터인지, `branch_id`가 무엇인지, 한 invocation 안에서 어떻게 늘어나는지. (목의 기본 규칙과 rustdoc이 이 값을 말한다.)
2. **memo 노드에 `entry_completed`가 오는가** — 오면 우리의 TTL 버퍼가 그것을 받아 버리는 경로가 실제로 쓰인다(「Corrections」 6번).
3. **durable 이벤트 대기가 페이로드를 돌려주는가** — P2에서 **작업 조건은 이벤트 페이로드를 워커에 주지 않는다**가 실측되었다(carryover). durable도 그렇다면 합격 기준 10("이벤트 payload를 받아")과 `DurableEvent::payload`의 rustdoc이 통째로 달라진다.
4. **재연결/`worker_status`** — 스트림을 끊고 다시 열었을 때 `worker_status` 없이도 완료가 오는가, `worker_status`를 보내면 오는가. 밀레스톤이 "안 보내면 서버가 대기를 잃어버릴 수 있다"고만 적은 자리다.
5. **NONDETERMINISM의 실제 모양** — `error{ref, error_type, error_message}`의 ref에 무엇이 실리고 메시지가 어떻게 생겼는지, 그리고 **그 뒤 스트림이 살아 있는지**.
6. **재실행(invocation_count 증가)의 실제 동작** — 워커가 죽은 뒤 **몇 초 만에** 다시 배정되는지(기준 11의 시간 예산), `durable_task_invocation_count`가 정말 2로 오는지, 재생에서 **이미 끝난 노드의 `entry_completed`가 곧바로 오는지**.
7. **v0.80.0의 분기 지원** — 일곱 oneof 분기를 하나씩 보내 `Unimplemented`/침묵/오류를 기록한다(「Corrections」 10번의 전제).
8. **여러 `wait_for`가 동시에 떠 있을 수 있는가**, 그리고 **`server_evict`가 관찰되는가**(P7이 쓴다 — 보이면 모양을 적어 둔다).

P1–P5의 교훈이 그대로 걸린다: **수용 ≠ 동작**, **부정 증명에는 대조군**, **실행별 사실은 id로 짝짓는다**, **원시 스트림은 반드시 시간 제한 안에서 연다**, **sleep은 5초 이상**.

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일을 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다. 뒤 태스크들은 그 절의 **결론 (a)–(i)** 를 근거로 분기한다.

> **왜 프록시 덤프가 아니라 Rust 원시 호출인가.** 밀레스톤(`:533`)은 Python SDK 컨테이너의 스트림을 프록시로 덤프하자고 적었다. 그런데 **위 1–8은 전부 우리가 직접 요청을 만들어 보면 더 정확하게, 더 싸게 답이 나온다**(프록시는 Python이 *보낸* 것만 보여 주고, "안 보내면 어떻게 되는가"·"틀린 재생은 어떻게 되는가"는 아예 관찰할 수 없다). 프록시 덤프는 **노드 id 규칙이 소스에서 모호했을 때의 대비책**이었는데, 소스가 분명했다(「Corrections」 1번). → **프록시는 만들지 않는다.** 그래도 이 스파이크가 (a)나 (e)에서 답을 못 내면, 그때 `python:3.12-slim` + `hatchet-sdk==1.40.2`(`sdks/python/pyproject.toml`의 버전) 컨테이너를 통합 하네스 네트워크에 띄우고, 엔진 주소 대신 **tonic으로 쓴 작은 프록시**(요청·응답 프레임을 `DurableTaskRequest`/`Response`로 디코드해 로그로 찍고 그대로 중계)를 가리키게 해서 덤프를 뜬다 — 그 경우에만, 그리고 보고서에 이유를 적고서.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/spike_p6.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: 이 계획 파일의 「Task 0 스파이크 결과」 절 (**남긴다**)

- [ ] 디스크를 본다. 10 GiB 미만이면 멈추고 보고한다.
  ```sh
  df -h /
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(알파벳 순서, `sticky` 앞):
  ```rust
  #[path = "engine/spike_p6.rs"]
  mod spike_p6;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p6.rs`를 만든다. **머리말과 공통 배선부터** — durable 작업은 SDK가 아직 등록할 수 없으므로 워커 쪽을 전부 원시로 만든다(등록·리슨·하트비트·보고). `tonic`·`hatchet_proto`는 `hatchet_client`를 통해 들어온다(`Cargo.toml`을 건드리지 않는다):
  ```rust
  //! P6 Task 0 spike: what the engine really does on
  //! `/v1.V1Dispatcher/DurableTask` — who assigns `node_id`/`branch_id` and
  //! from what number, whether a memo node is completed too, whether a durable
  //! event wait hands back the event payload (task conditions do not — P2),
  //! what a reconnect needs `worker_status` for, what NONDETERMINISM looks
  //! like, how long a re-assignment takes after a worker dies, and which
  //! oneof branches v0.80.0 knows.
  //!
  //! Everything here is raw protocol: the SDK cannot declare a durable task
  //! yet, so the workflow, the worker, the action stream and the reports are
  //! all built by hand. Deleted once its findings are recorded in
  //! `docs/plans/2026-09-24-p6-durable-core.md`.

  use std::collections::HashMap;
  use std::time::{Duration, Instant, SystemTime};

  use hatchet_client::{
      Client,
      hatchet_proto::{
          prost_types::Timestamp,
          root::{
              AssignedAction, StepActionEvent, StepActionEventType, WorkerListenRequest,
              WorkerRegisterRequest, dispatcher_client::DispatcherClient,
          },
          v1::{
              self, DurableEventLogEntryRef, DurableTaskRequest, DurableTaskResponse,
              admin_service_client::AdminServiceClient, durable_task_request,
              durable_task_response, v1_dispatcher_client::V1DispatcherClient,
              workflow_service_client::WorkflowServiceClient,
          },
      },
      tonic::{Request, Streaming, transport::Channel},
  };
  use tokio::sync::mpsc;
  use tokio_stream::wrappers::ReceiverStream;

  use crate::harness;

  /// How long any raw call is given to answer before the probe records
  /// "never answered" and carries on. Not a failure budget: an engine with
  /// nothing to say may hold response headers back for a long time (P4/P5).
  const OPEN_BUDGET: Duration = Duration::from_secs(30);

  /// How long a probe waits for one expected durable response.
  const RESPONSE_BUDGET: Duration = Duration::from_secs(45);

  /// How long a probe waits for the engine to assign the task. v0.80.0 has
  /// been measured taking 20 s for the first assignment of a run.
  const ASSIGN_BUDGET: Duration = Duration::from_secs(90);

  /// Every durable sleep in this spike. Well past the five-second floor P2
  /// established: one-second sleep conditions never fired on either engine.
  const SLEEP: Duration = Duration::from_secs(6);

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

- [ ] 같은 파일에 **원시 워커**를 더한다. 이것이 스파이크의 심장이다 — durable 작업 하나를 등록하고, 배정을 받고, `DurableTask` 스트림을 열고, 무엇이 오갔는지 전부 찍는다:
  ```rust
  /// One durable task registered by hand, and the worker that runs it.
  struct Durable {
      client: Client,
      channel: Channel,
      workflow: String,
      action: String,
      worker_id: String,
      /// Assigned actions as they arrive on `ListenV2`.
      assigned: mpsc::UnboundedReceiver<AssignedAction>,
      /// Cancelled to stop the heartbeat — this is how a worker "dies".
      heartbeat: tokio_util::sync::CancellationToken,
  }

  impl Durable {
      /// Declares `<namespace><name>` with a single durable task, registers a
      /// worker for it, starts listening and heartbeating.
      async fn start(engine: &harness::Engine, name: &str) -> Self {
          let namespace = harness::namespace(name);
          let client = engine.client(&namespace);
          let channel = channel(engine).await;
          // `wire_name`/`action_id`, by hand: the whole workflow name is
          // lowercased and the namespace already ends in `_`.
          let workflow = format!("{}{}", client.config().namespace(), name.to_lowercase());
          let action = format!("{workflow}:run");

          let request = v1::CreateWorkflowVersionRequest {
              name: workflow.clone(),
              tasks: vec![v1::CreateTaskOpts {
                  readable_id: "run".to_string(),
                  action: action.clone(),
                  inputs: "{}".to_string(),
                  timeout: "600s".to_string(),
                  retries: 0,
                  is_durable: true,
                  slot_requests: HashMap::from([("durable".to_string(), 1)]),
                  ..Default::default()
              }],
              ..Default::default()
          };
          AdminServiceClient::new(channel.clone())
              .put_workflow(authed(request, &client))
              .await
              .expect("the engine accepts a durable workflow");

          let registered = DispatcherClient::new(channel.clone())
              .register(authed(
                  WorkerRegisterRequest {
                      worker_name: format!("spike-{name}"),
                      actions: vec![action.clone()],
                      slot_config: HashMap::from([
                          ("default".to_string(), 10),
                          ("durable".to_string(), 1000),
                      ]),
                      ..Default::default()
                  },
                  &client,
              ))
              .await
              .expect("the engine registers the worker")
              .into_inner();
          let worker_id = registered.worker_id;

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

          Self {
              client,
              channel,
              workflow,
              action,
              worker_id,
              assigned,
              heartbeat,
          }
      }

      /// Triggers one run and returns its id.
      async fn trigger(&self) -> String {
          WorkflowServiceClient::new(self.channel.clone())
              .trigger_workflow(authed(
                  v1::TriggerWorkflowRequest {
                      name: self.workflow.clone(),
                      input: "{}".to_string(),
                      ..Default::default()
                  },
                  &self.client,
              ))
              .await
              .expect("the engine triggers the run")
              .into_inner()
              .workflow_run_id
      }

      /// Waits for the next START_STEP_RUN assignment and reports STARTED, as
      /// a real worker does before it runs the handler.
      async fn assignment(&mut self, what: &str) -> AssignedAction {
          let started = Instant::now();
          let action = loop {
              let next = tokio::time::timeout(ASSIGN_BUDGET, self.assigned.recv())
                  .await
                  .unwrap_or_else(|_| panic!("[{what}] no assignment within {ASSIGN_BUDGET:?}"))
                  .expect("the action stream stays open");
              // 0 = START_STEP_RUN.
              if next.action_type == 0 {
                  break next;
              }
          };
          println!(
              "[{what}] assigned after {:?}: task_run={} invocation_count={:?} retry={}",
              started.elapsed(),
              action.task_run_external_id,
              action.durable_task_invocation_count,
              action.retry_count,
          );
          self.report(&action, StepActionEventType::StepEventTypeStarted, String::new())
              .await;
          action
      }

      async fn report(&self, action: &AssignedAction, kind: StepActionEventType, payload: String) {
          let event = StepActionEvent {
              worker_id: self.worker_id.clone(),
              job_id: action.job_id.clone(),
              job_run_id: action.job_run_id.clone(),
              task_id: action.task_id.clone(),
              task_run_external_id: action.task_run_external_id.clone(),
              action_id: action.action_id.clone(),
              event_timestamp: Some(Timestamp::from(SystemTime::now())),
              event_type: kind as i32,
              event_payload: payload,
              retry_count: Some(action.retry_count),
              should_not_retry: None,
          };
          let _ = DispatcherClient::new(self.channel.clone())
              .send_step_action_event(authed(event, &self.client))
              .await;
      }

      /// Opens one `DurableTask` stream and registers this worker on it.
      async fn stream(&self, what: &str) -> DurableStream {
          let (requests, rx) = mpsc::channel(16);
          let call = V1DispatcherClient::new(self.channel.clone())
              .durable_task(authed(ReceiverStream::new(rx), &self.client));
          let opened = Instant::now();
          let responses = tokio::time::timeout(OPEN_BUDGET, call)
              .await
              .unwrap_or_else(|_| panic!("[{what}] DurableTask never answered within {OPEN_BUDGET:?}"))
              .unwrap_or_else(|status| panic!("[{what}] DurableTask refused: {status:?}"))
              .into_inner();
          println!("[{what}] DurableTask answered in {:?}", opened.elapsed());
          let stream = DurableStream {
              what: what.to_string(),
              requests,
              responses,
          };
          stream
              .send(durable_task_request::Message::RegisterWorker(
                  v1::DurableTaskRequestRegisterWorker {
                      worker_id: self.worker_id.clone(),
                  },
              ))
              .await;
          stream
      }

      /// Stops the heartbeat: from here the engine sees this worker as gone.
      fn die(&self) {
          self.heartbeat.cancel();
      }
  }

  /// One open `DurableTask` stream, with every frame printed as it moves.
  struct DurableStream {
      what: String,
      requests: mpsc::Sender<DurableTaskRequest>,
      responses: Streaming<DurableTaskResponse>,
  }

  impl DurableStream {
      async fn send(&self, message: durable_task_request::Message) {
          println!("[{}] -> {message:?}", self.what);
          self.requests
              .send(DurableTaskRequest {
                  message: Some(message),
              })
              .await
              .expect("the durable stream takes the request");
      }

      /// The next response, or `None` if the budget ran out or the stream
      /// ended. Every frame is printed, so a probe that is killed still
      /// leaves its observations in the log.
      async fn next(&mut self, budget: Duration) -> Option<durable_task_response::Message> {
          let since = Instant::now();
          match tokio::time::timeout(budget, self.responses.message()).await {
              Err(_) => {
                  println!("[{}] <- nothing within {budget:?}", self.what);
                  None
              }
              Ok(Ok(None)) => {
                  println!("[{}] <- end of stream", self.what);
                  None
              }
              Ok(Err(status)) => {
                  println!("[{}] <- stream error {:?}: {}", self.what, status.code(), status.message());
                  None
              }
              Ok(Ok(Some(response))) => {
                  println!("[{}] <- after {:?}: {:?}", self.what, since.elapsed(), response.message);
                  response.message
              }
          }
      }

      /// Reads until a response the caller recognises, printing the rest.
      async fn next_matching<T>(
          &mut self,
          budget: Duration,
          mut pick: impl FnMut(&durable_task_response::Message) -> Option<T>,
      ) -> Option<T> {
          let deadline = Instant::now() + budget;
          loop {
              let left = deadline.saturating_duration_since(Instant::now());
              if left.is_zero() {
                  return None;
              }
              let message = self.next(left).await?;
              if let Some(found) = pick(&message) {
                  return Some(found);
              }
          }
      }
  }

  fn wait_for(action: &AssignedAction, conditions: v1::DurableEventListenerConditions, label: Option<&str>)
      -> durable_task_request::Message
  {
      durable_task_request::Message::WaitFor(v1::DurableTaskWaitForRequest {
          invocation_count: action.durable_task_invocation_count.unwrap_or(1).max(1),
          durable_task_external_id: action.task_run_external_id.clone(),
          wait_for_conditions: Some(conditions),
          label: label.map(str::to_string),
      })
  }

  fn sleep_conditions(duration: Duration) -> v1::DurableEventListenerConditions {
      v1::DurableEventListenerConditions {
          sleep_conditions: vec![v1::SleepMatchCondition {
              base: Some(v1::BaseMatchCondition {
                  readable_data_key: format!("sleep:{}ms", duration.as_millis()),
                  action: 0, // CREATE
                  or_group_id: uuid(),
                  expression: String::new(),
              }),
              sleep_for: format!("{}ms", duration.as_millis()),
          }],
          user_event_conditions: Vec::new(),
      }
  }

  fn event_conditions(key: &str) -> v1::DurableEventListenerConditions {
      v1::DurableEventListenerConditions {
          sleep_conditions: Vec::new(),
          user_event_conditions: vec![v1::UserEventMatchCondition {
              base: Some(v1::BaseMatchCondition {
                  readable_data_key: key.to_string(),
                  action: 0, // CREATE
                  or_group_id: uuid(),
                  expression: String::new(),
              }),
              user_event_key: key.to_string(),
              event_scope: None,
              consider_events_since: None,
          }],
          user_event_conditions_extra: (),
      }
  }

  /// A v4-shaped random id, as `Condition::to_proto` makes for or-groups.
  fn uuid() -> String {
      use std::hash::{BuildHasher, RandomState};
      let (a, b) = (RandomState::new().hash_one(0u8), RandomState::new().hash_one(1u8));
      format!(
          "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
          a as u32,
          (a >> 32) as u16,
          (a >> 48) & 0xfff,
          b & 0xfff,
          (b >> 16) & 0xffff_ffff_ffff,
      )
  }
  ```

  > **주의:** 위 `event_conditions`의 마지막 줄 `user_event_conditions_extra: (),`는 **일부러 틀리게 적어 둔 자리 표시가 아니다 — 지운다.** 생성된 `UserEventMatchCondition`에는 `base`, `user_event_key`, `event_scope`, `consider_events_since` 넷뿐이다(`crates/hatchet-proto/src/gen/v1.rs`). 구현자는 컴파일 오류가 나면 생성 코드를 열어 필드 이름을 확인한다. `or_group_id`는 조건이 하나뿐이면 빈 문자열이어도 되는지 확실하지 않으므로 **UUID를 채워 보낸다**(P2의 `to_proto`와 같은 모양).

- [ ] **Probe A — 프로토콜 기본형과 ref의 값.** sleep 하나로 한 바퀴를 돌린다:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_a_sleep_round_trip() {
      let engine = harness::engine().await;
      let mut durable = Durable::start(engine, "spike-a").await;
      let run = durable.trigger().await;
      println!("[A] run={run}");
      let action = durable.assignment("A").await;

      let mut stream = durable.stream("A").await;
      // Does the engine answer register_worker at all, and how fast?
      let registered = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::RegisterWorker(ack) => Some(ack.worker_id.clone()),
              _ => None,
          })
          .await;
      println!("[A] register_worker ack: {registered:?}");

      let sent = Instant::now();
      stream.send(wait_for(&action, sleep_conditions(SLEEP), None)).await;
      let ack: Option<DurableEventLogEntryRef> = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await;
      println!("[A] wait_for_ack after {:?}: {ack:?}", sent.elapsed());

      let completed = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
              _ => None,
          })
          .await;
      match &completed {
          Some(done) => println!(
              "[A] entry_completed after {:?}: ref={:?} is_failure={} payload={:?}",
              sent.elapsed(),
              done.r#ref,
              done.is_failure,
              String::from_utf8_lossy(&done.payload),
          ),
          None => println!("[A] no entry_completed within {RESPONSE_BUDGET:?}"),
      }

      // A second wait in the same invocation: does node_id move, and by how much?
      stream.send(wait_for(&action, sleep_conditions(SLEEP), Some("second sleep"))).await;
      let second = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await;
      println!("[A] second wait_for_ack: {second:?}");
      let _ = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
              _ => None,
          })
          .await;

      durable
          .report(&action, StepActionEventType::StepEventTypeCompleted, "{}".to_string())
          .await;
      // Whatever else the engine has to say in the next ten seconds.
      while stream.next(Duration::from_secs(10)).await.is_some() {}
      durable.die();
  }
  ```
  표에 옮길 것: `register_worker` 응답 유무·지연, 첫 ack의 `node_id`/`branch_id`/`invocation_count`, 두 번째 ack의 `node_id`, `entry_completed`가 온 시각(요청 대비)과 **payload 원문**, `label`을 보낸 요청이 거부되지 않는지.

- [ ] **Probe B — memo.** 조회 → 없음 → 계산 → `complete_memo` → 다시 조회 → 있음. 그리고 **memo 노드에 `entry_completed`가 오는지**:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_b_memo() {
      let engine = harness::engine().await;
      let mut durable = Durable::start(engine, "spike-b").await;
      let run = durable.trigger().await;
      println!("[B] run={run}");
      let action = durable.assignment("B").await;
      let invocation = action.durable_task_invocation_count.unwrap_or(1).max(1);
      let mut stream = durable.stream("B").await;

      let memo = |payload: Option<Vec<u8>>| {
          durable_task_request::Message::Memo(v1::DurableTaskMemoRequest {
              invocation_count: invocation,
              durable_task_external_id: action.task_run_external_id.clone(),
              key: b"charge".to_vec(),
              payload,
          })
      };

      stream.send(memo(None)).await;
      let first = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::MemoAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await
          .expect("a memo ack");
      println!(
          "[B] first memo_ack: ref={:?} already_existed={} payload={:?}",
          first.r#ref, first.memo_already_existed, first.memo_result_payload,
      );

      // Does a memo node get completed too? (Python registers a swallowing
      // waiter for exactly this; Go lets it expire in its buffer.)
      let completed = stream
          .next_matching(Duration::from_secs(10), |message| match message {
              durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
              _ => None,
          })
          .await;
      println!("[B] entry_completed for the memo node before complete_memo: {completed:?}");

      let reference = first.r#ref.clone().expect("the ack carries a ref");
      stream
          .send(durable_task_request::Message::CompleteMemo(
              v1::DurableTaskCompleteMemoRequest {
                  r#ref: Some(reference),
                  payload: br#"{"amount":42}"#.to_vec(),
                  memo_key: b"charge".to_vec(),
              },
          ))
          .await;
      let after = stream
          .next_matching(Duration::from_secs(10), |message| match message {
              durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
              _ => None,
          })
          .await;
      println!("[B] entry_completed after complete_memo: {after:?}");

      // The same key again: does the engine hand the payload back?
      stream.send(memo(None)).await;
      let second = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::MemoAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await
          .expect("a second memo ack");
      println!(
          "[B] second memo_ack: ref={:?} already_existed={} payload={:?}",
          second.r#ref,
          second.memo_already_existed,
          second.memo_result_payload.as_deref().map(String::from_utf8_lossy),
      );

      // And a memo sent *with* a payload, which the proto allows: does it
      // store the value in one round trip?
      stream.send(memo(Some(br#"{"amount":7}"#.to_vec()))).await;
      let third = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::MemoAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await;
      println!("[B] memo_ack for a memo sent with a payload: {third:?}");

      durable
          .report(&action, StepActionEventType::StepEventTypeCompleted, "{}".to_string())
          .await;
      durable.die();
  }
  ```
  표에 옮길 것: 두 ack의 `node_id`(같은가 다른가 — **같은 키를 다시 물으면 노드가 하나 더 생기는가**), `memo_already_existed`의 전이, 돌려준 payload 원문, memo 노드의 `entry_completed` 유무·시점, `payload`를 실어 보낸 memo의 동작.

- [ ] **Probe C — 이벤트 대기가 페이로드를 주는가** (**이 단계에서 가장 중요한 한 칸**):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_c_event_payload() {
      let engine = harness::engine().await;
      let mut durable = Durable::start(engine, "spike-c").await;
      let run = durable.trigger().await;
      println!("[C] run={run}");
      let action = durable.assignment("C").await;
      let mut stream = durable.stream("C").await;

      // The SDK namespaces event keys; do the same by hand.
      let key = format!("{}approve", durable.client.config().namespace());
      stream.send(wait_for(&action, event_conditions(&key), None)).await;
      let ack = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await;
      println!("[C] wait_for_ack: {ack:?}");

      // Pushed through the SDK, which namespaces the key the same way — the
      // control that proves the wait is real rather than the filter accurate.
      tokio::time::sleep(Duration::from_secs(2)).await;
      let pushed = durable
          .client
          .events()
          .push("approve", &serde_json::json!({"by": "spike", "amount": 42}))
          .await
          .expect("the engine takes the event");
      println!("[C] pushed event {pushed:?}");

      let completed = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
              _ => None,
          })
          .await;
      match &completed {
          Some(done) => println!(
              "[C] entry_completed: ref={:?} is_failure={} payload={}",
              done.r#ref,
              done.is_failure,
              String::from_utf8_lossy(&done.payload),
          ),
          None => println!("[C] the event wait never completed within {RESPONSE_BUDGET:?}"),
      }

      durable
          .report(&action, StepActionEventType::StepEventTypeCompleted, "{}".to_string())
          .await;
      durable.die();
  }
  ```
  표에 옮길 것: **payload 원문 전체**(JSON 모양이 `{"CREATE": {"<key>": [{...}]}}`인지, 안쪽 객체가 **우리가 push한 값인지** 아니면 P2처럼 빈 껍데기인지), 바깥 키의 정확한 철자, readable key가 **네임스페이스가 붙은 쪽인지 안 붙은 쪽인지**(우리는 `readable_data_key`를 네임스페이스 없이 보낼 수도 있다 — 위 코드는 붙여 보냈으니, 안 붙인 변형도 한 번 돌려 본다).

- [ ] **Probe D — 재연결과 `worker_status`.** 대기 중에 스트림을 끊고 다시 여는 두 변형:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_d_reconnect() {
      for announce in [false, true] {
          let engine = harness::engine().await;
          let label = if announce { "D-status" } else { "D-silent" };
          let mut durable = Durable::start(engine, &format!("spike-d-{announce}")).await;
          let run = durable.trigger().await;
          println!("[{label}] run={run}");
          let action = durable.assignment(label).await;
          let invocation = action.durable_task_invocation_count.unwrap_or(1).max(1);

          let mut first = durable.stream(label).await;
          first.send(wait_for(&action, sleep_conditions(SLEEP), None)).await;
          let reference = first
              .next_matching(RESPONSE_BUDGET, |message| match message {
                  durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
                  _ => None,
              })
              .await
              .expect("a wait_for ack");
          println!("[{label}] waiting on {reference:?}; dropping the stream");
          drop(first);

          // A fresh stream, exactly as the SDK's reconnect would open it.
          let mut second = durable.stream(label).await;
          if announce {
              second
                  .send(durable_task_request::Message::WorkerStatus(
                      v1::DurableTaskWorkerStatusRequest {
                          worker_id: durable.worker_id.clone(),
                          waiting_entries: vec![v1::DurableTaskAwaitedCompletedEntry {
                              durable_task_external_id: reference.durable_task_external_id.clone(),
                              branch_id: reference.branch_id,
                              node_id: reference.node_id,
                              invocation_count: invocation,
                          }],
                      },
                  ))
                  .await;
          }
          let completed = second
              .next_matching(RESPONSE_BUDGET, |message| match message {
                  durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
                  _ => None,
              })
              .await;
          println!("[{label}] entry_completed on the new stream: {completed:?}");

          durable
              .report(&action, StepActionEventType::StepEventTypeCompleted, "{}".to_string())
              .await;
          durable.die();
      }
  }
  ```
  표에 옮길 것: 두 변형 각각에서 완료가 새 스트림으로 **왔는가/얼마나 늦게**. 이 칸이 `DurableStream`의 `worker_status` 정책을 정한다(안 보내도 오면 "보험", 안 보내면 안 오면 "필수").

- [ ] **Probe E — 재실행과 NONDETERMINISM.** 첫 시도를 죽여 두 번째 invocation을 받고, **일부러 다른 종류의 요청**을 같은 자리에 보낸다:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_e_replay_and_nondeterminism() {
      let engine = harness::engine().await;
      let mut durable = Durable::start(engine, "spike-e").await;
      let run = durable.trigger().await;
      println!("[E] run={run}");
      let first = durable.assignment("E1").await;
      let mut stream = durable.stream("E1").await;

      // Node 0: a memo, completed. Node 1: a long sleep, left open.
      stream
          .send(durable_task_request::Message::Memo(v1::DurableTaskMemoRequest {
              invocation_count: first.durable_task_invocation_count.unwrap_or(1).max(1),
              durable_task_external_id: first.task_run_external_id.clone(),
              key: b"once".to_vec(),
              payload: None,
          }))
          .await;
      let memo_ack = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::MemoAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await
          .expect("a memo ack");
      stream
          .send(durable_task_request::Message::CompleteMemo(
              v1::DurableTaskCompleteMemoRequest {
                  r#ref: memo_ack.r#ref.clone(),
                  payload: br#"{"value":"first invocation"}"#.to_vec(),
                  memo_key: b"once".to_vec(),
              },
          ))
          .await;
      stream.send(wait_for(&first, sleep_conditions(Duration::from_secs(90)), None)).await;
      let _ = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await;

      // The worker dies mid-wait: no heartbeat, no stream, no report.
      println!("[E] killing the worker at {:?}", SystemTime::now());
      let died = Instant::now();
      durable.die();
      drop(stream);

      // A brand new worker for the same action, as a restarted process would be.
      let mut restarted = Durable::start_for(engine, &durable).await;
      let second = restarted.assignment("E2").await;
      println!(
          "[E] re-assigned {:?} after the worker died, invocation_count={:?}",
          died.elapsed(),
          second.durable_task_invocation_count,
      );
      let invocation = second.durable_task_invocation_count.unwrap_or(1).max(1);
      let mut replay = restarted.stream("E2").await;

      // Replay node 0 correctly: the same memo key must come back filled in.
      replay
          .send(durable_task_request::Message::Memo(v1::DurableTaskMemoRequest {
              invocation_count: invocation,
              durable_task_external_id: second.task_run_external_id.clone(),
              key: b"once".to_vec(),
              payload: None,
          }))
          .await;
      let replayed = replay
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::MemoAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await;
      println!("[E] replayed memo_ack: {replayed:?}");

      // Node 1 was a sleep; send a memo instead — the deliberate divergence.
      replay
          .send(durable_task_request::Message::Memo(v1::DurableTaskMemoRequest {
              invocation_count: invocation,
              durable_task_external_id: second.task_run_external_id.clone(),
              key: b"wrong-node".to_vec(),
              payload: None,
          }))
          .await;
      let reaction = replay.next(RESPONSE_BUDGET).await;
      println!("[E] what the engine says about the divergence: {reaction:?}");
      // Is the stream still usable afterwards?
      replay
          .send(durable_task_request::Message::WorkerStatus(
              v1::DurableTaskWorkerStatusRequest {
                  worker_id: restarted.worker_id.clone(),
                  waiting_entries: Vec::new(),
              },
          ))
          .await;
      println!("[E] after the error: {:?}", replay.next(Duration::from_secs(10)).await);

      restarted
          .report(&second, StepActionEventType::StepEventTypeFailed, "\"spike\"".to_string())
          .await;
      restarted.die();
  }
  ```
  `Durable::start_for`는 **같은 네임스페이스·같은 액션으로 워커만 다시 등록하는** 생성자다(워크플로는 이미 있다). `start`를 둘로 쪼개 만든다:
  ```rust
  impl Durable {
      /// A second worker for an action that is already declared — a restarted
      /// process, from the engine's point of view.
      async fn start_for(engine: &harness::Engine, first: &Durable) -> Self { /* register + listen + heartbeat, reusing first.workflow/action/client */ }
  }
  ```
  표에 옮길 것: 재배정까지 걸린 시간, `durable_task_invocation_count`(1 → 2인가), 재생된 memo가 **첫 invocation의 값**을 돌려주는가, 어긋난 요청에 오는 응답의 **정확한 모양**(`error{ref, error_type, error_message}` — 메시지 원문), 그 뒤 스트림이 살아 있는가, 그리고 이미 끝난 sleep 노드가 **재생에서 즉시 완료되는지**(있으면 적는다).

- [ ] **Probe F — v0.80.0 분기 지원과 동시 대기.** 일곱 분기를 하나씩 보내고, `wait_for` 둘을 연달아 띄운다:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_f_branches_and_concurrent_waits() {
      let engine = harness::engine().await;
      let mut durable = Durable::start(engine, "spike-f").await;
      let run = durable.trigger().await;
      println!("[F] run={run} engine={}", engine.version());
      let action = durable.assignment("F").await;
      let invocation = action.durable_task_invocation_count.unwrap_or(1).max(1);
      let mut stream = durable.stream("F").await;

      // Two waits in flight at once: does the engine ack both, and with
      // which node ids, and do both complete?
      stream.send(wait_for(&action, sleep_conditions(SLEEP), Some("first"))).await;
      stream.send(wait_for(&action, sleep_conditions(SLEEP * 2), Some("second"))).await;
      for _ in 0..4 {
          println!("[F] {:?}", stream.next(RESPONSE_BUDGET).await);
      }

      // worker_status with nothing outstanding, and complete_memo for a node
      // that does not exist: both are "does this engine know the branch?".
      stream
          .send(durable_task_request::Message::WorkerStatus(
              v1::DurableTaskWorkerStatusRequest {
                  worker_id: durable.worker_id.clone(),
                  waiting_entries: Vec::new(),
              },
          ))
          .await;
      println!("[F] after worker_status: {:?}", stream.next(Duration::from_secs(5)).await);

      stream
          .send(durable_task_request::Message::EvictInvocation(
              v1::DurableTaskEvictInvocationRequest {
                  invocation_count: invocation,
                  durable_task_external_id: action.task_run_external_id.clone(),
                  reason: Some("spike".to_string()),
              },
          ))
          .await;
      println!("[F] after evict_invocation: {:?}", stream.next(Duration::from_secs(15)).await);

      // Anything else the engine volunteers (server_evict, most of all).
      while stream.next(Duration::from_secs(15)).await.is_some() {}
      durable.die();
  }
  ```
  표에 옮길 것: 두 ack의 node id와 완료 둘 다 오는지, `worker_status`·`evict_invocation`에 대한 응답(또는 침묵), **`server_evict`를 한 번이라도 본 적 있는지와 그 모양**, 두 엔진 버전에서 `Unimplemented`가 나는 분기가 있는지.

- [ ] 두 버전을 **각각 백그라운드로** 돌린다(프로세스가 다르면 엔진도 따로 뜬다 — P5에서 확인):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_ --test-threads=1 --nocapture > /tmp/p6-spike-107.log 2>&1' &
  bash -c 'HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored spike_ --test-threads=1 --nocapture > /tmp/p6-spike-80.log 2>&1' &
  ```
  몇 분마다 `tail -40 /tmp/p6-spike-107.log`, `tail -40 /tmp/p6-spike-80.log`. **중간에 죽이지 않는다.**

- [ ] **결과를 아래 「Task 0 스파이크 결과」 절의 표에 옮긴다.** 관찰만 적고, 돌리지 못한 칸은 `미실측`. 결론 (a)–(i)를 채운다 — 뒤 태스크가 그 줄을 근거로 삼는다.

- [ ] 스파이크를 지운다:
  ```sh
  rm crates/hatchet-integration-tests/tests/engine/spike_p6.rs
  ```
  그리고 `crates/hatchet-integration-tests/tests/engine.rs`에서 `spike_p6` 모듈 선언을 되돌린다. 확인:
  ```sh
  git status --short
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  ```

- [ ] `git add -A`

---

## Task 0 스파이크 결과

> **채우는 규칙:** 관찰만 적는다. 돌리지 못한 칸은 `미실측`. **수용(`요청이 거부되지 않았다`)과 동작(`완료가 왔다`)을 절대 한 줄에 섞지 않는다.** 결론 (a)–(i)는 뒤 태스크가 근거로 삼으므로 **관찰에서 곧바로 따라 나오는 것만** 적는다.

> **실측 환경:** `crates/hatchet-integration-tests/tests/engine/spike_p6.rs`(태스크 끝에 삭제), 원시 `V1Dispatcher.DurableTask` 호출. 워크플로는 `CreateTaskOpts{is_durable: true, slot_requests: {"durable": 1}}`, 워커는 `Register{slot_config: {"default": 10, "durable": 1000}}`. 프로브 A–F는 계획대로, **G·H는 D와 F가 놀라운 값을 내서 더한 판별 프로브**다. 두 버전을 각각 별도 프로세스(별도 엔진)로 돌렸다.

> **배선에서 먼저 배운 것(스파이크 두 번을 날린 값이다 — Task 2가 그대로 걸린다):**
> **`DurableTask`는 보낼 말이 생기기 전에는 응답 헤더를 주지 않는다.** 요청을 하나도 큐에 넣지 않은 채 `durable_task(..)`의 future를 await하면 영영 돌아오지 않는다(30초 예산으로 두 번 확인). `register_worker`를 **요청 스트림에 먼저 넣고** 그 다음에 응답을 기다려야 한다. `ListenV2`도 같다(배정할 액션이 생길 때까지 헤더가 없다).

### Probe A — sleep 한 바퀴

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `DurableTask`가 응답 헤더를 준 시각 | 첫 요청(`register_worker`)을 큐에 넣고 **5.3 ms** 뒤. 요청 없이는 주지 않는다 | 약 5 ms, 같음 |
| `register_worker`에 응답이 오는가 / 지연 | 온다. `DurableTaskResponseRegisterWorker{worker_id: <보낸 것과 같은 id>}`, 헤더와 같은 5 ms 안 | 온다, 같은 모양 |
| 첫 `wait_for_ack`의 `node_id` / `branch_id` / `invocation_count` | `node_id: 1`, `branch_id: 1`, `invocation_count: 1` (요청 후 31 ms) | 같음 (요청 후 6.5 ms) |
| 두 번째 `wait_for_ack`의 `node_id` | `node_id: 2` (`branch_id: 1` 그대로) | 같음 |
| `entry_completed`가 온 시각(요청 대비) | 6초 sleep에 **7.52 s** / 두 번째 7.01 s | **6.30 s** / 6.99 s |
| `entry_completed.payload` 원문 | `{"CREATE": {"sleep:6000ms": [{"sleep_duration": "6000ms"}]}}` | 같은 문자열 |
| `label`을 채운 요청이 받아들여지는가 | 받아들인다(`label: Some("second sleep")`로 보낸 요청이 평소대로 ack되었다). 응답에는 `label`이 없으므로 **쓰였는지는 관찰하지 못했다** | 같음 |

### Probe B — memo

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 첫 `memo_ack`의 `ref` / `memo_already_existed` / `payload` | `node=1 branch=1 invocation=1` / `false` / `None` | 같음 |
| `complete_memo` 전에 memo 노드의 `entry_completed`가 오는가 | **10초 안에 오지 않았다** | 오지 않았다 |
| `complete_memo` 뒤에 오는가 | **10초 안에 오지 않았다** | 오지 않았다 |
| 두 번째 `memo_ack`의 `node_id`(새 노드인가) / `already_existed` / payload 원문 | **새 노드 `node=2`** / `false` / `None` — 같은 invocation 안에서는 같은 키를 다시 물어도 **노드가 하나 더 생기고 값이 돌아오지 않는다** | 같음 |
| `payload`를 실어 보낸 `memo`의 동작 | ack `node=3`, `already_existed: false`, `memo_result_payload: Some({"amount":7})`, **그리고 곧바로 그 노드의 `entry_completed`**(같은 바이트) | 같음 |

### Probe C — 이벤트 대기의 페이로드

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `wait_for_ack`의 ref | variant 1 `node=1 branch=1 invocation=1`, variant 2 `node=2` | 같음 |
| 이벤트를 push한 뒤 완료까지 | 21 ms / 35 ms | 25 ms / (같은 자릿수) |
| `entry_completed.payload` **원문 전체** | variant 1: `{"CREATE": {"approve": [{"by": "spike", "amount": 42}]}}`<br>variant 2: `{"CREATE": {"it-spikec-vdmcq0_approve": [{"by": "spike-2", "amount": 7}]}}` | 같은 모양 (`it-spikec-oaz9hz_…`) |
| 바깥 키 철자 / 안쪽 키가 네임스페이스 붙은 쪽인가 | 바깥은 `CREATE`. 안쪽 키는 **우리가 보낸 `readable_data_key` 그대로**다 — 네임스페이스를 안 붙여 보내면 안 붙은 채로(`approve`), 붙여 보내면 붙은 채로 돌아온다. `user_event_key`(네임스페이스가 붙는 쪽)는 페이로드에 나타나지 않는다 | 같음 |
| push한 값이 페이로드에 들어 있는가 (P2의 작업 조건과 다른가) | **들어 있다.** 배열의 항목이 push한 본문 그대로다 → **P2의 작업 조건과 다르다** | **들어 있다** |

### Probe D — 재연결 (`worker_status`를 **한 번만** 보냈을 때)

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `worker_status` **없이** 새 스트림에 완료가 오는가 / 지연 | **오지 않았다**(6초 sleep, 45초 관찰) | 오지 않았다 |
| `worker_status` **보내고** 오는가 / 지연 | **오지 않았다.** 새 스트림을 열고 `register_worker` 직후 대기 항목을 실은 `worker_status`를 한 번 보냈는데 45초 동안 아무 프레임도 오지 않았다 | 오지 않았다 |

### Probe G — 재연결 (판별 프로브: `worker_status`를 **1초마다**)

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 1초 주기 `worker_status`로 완료가 오는가 | **온다.** 20초 sleep이 **21.04 s**에 `entry_completed`로 왔고 ref는 **끊기기 전의 그 노드**(`node=1 branch=1 invocation=1`), payload도 온전하다 | **온다**, 21.04 s |
| 같은 `wait_for`를 새 스트림에서 다시 보내면 | **재생이 아니다 — 새 노드(`node=2`)가 생기고** 20초를 다시 기다려 완료된다 | 같음 |

### Probe E — 재실행과 NONDETERMINISM

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 워커가 죽고 재배정까지 걸린 시간 | **29.40 s** (Probe H의 같은 측정 30.17 s) | **28.66 s** (Probe H 29.02 s) |
| 두 번째 배정의 `durable_task_invocation_count` | `Some(2)`. **첫 배정은 `Some(1)`이다**(없지 않다). 재배정된 액션은 `retry_count = 1`도 함께 온다(`retries: 0`인데도) | 같음 |
| 재생한 memo가 첫 invocation의 값을 돌려주는가 | **돌려준다.** `already_existed: true`, `memo_result_payload: Some({"value": "first invocation"})` — 곧 `complete_memo`는 기록되었고 **같은 invocation 안에서만 보이지 않았던 것**이다 | 같음 |
| 어긋난 요청에 대한 응답의 모양(`error_type`·`ref`·메시지 원문) | `Error(DurableTaskErrorResponse{ ref: {task, invocation_count: 2, branch_id: 1, node_id: 3}, error_type: Nondeterminism, error_message: "non-determinism error in task <task id> at node 3:1\n  expected: sleep(10m0s)\n  received: memo" })` | 같은 `error_type`·같은 ref 모양, **메시지 문구만 다르다**: `"… at node 3:1\n  expected: waitFor(sleep(600000ms))\n  received: memo"` |
| 그 뒤 스트림이 살아 있는가 | **살아 있다.** 이어서 `worker_status`와 또 다른 어긋난 `memo`를 보냈더니 같은 오류가 한 번 더 왔고 스트림은 닫히지 않았다 | 같음 |
| 이미 끝난 sleep 노드가 재생에서 즉시 완료되는가 | **즉시 완료된다.** 같은 조건을 그대로 다시 보내니 `wait_for_ack{node=2, invocation=2}` 뒤 **63.6 ms** 만에 원래의 sleep 페이로드로 `entry_completed` | **5.4 ms** |

### Probe F — 분기 지원과 동시 대기

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `wait_for` 둘을 연달아 보냈을 때의 ack 둘(node id) | 둘 다 ack된다 — `node=1`, `node=2` | 같음 |
| 완료가 둘 다 오는가 / 순서 | **둘 다 온다.** 6초 것이 6.78 s에, 12초 것이 그 6.01 s 뒤에 — **노드 순서대로** | 같음(6.84 s, +6.00 s) |
| `worker_status`에 대한 응답(또는 침묵) | 대기 항목이 빈 `worker_status`에는 **침묵**(8초 관찰) | 침묵 |
| `evict_invocation`에 대한 응답 | `EvictionAck{invocation_count, durable_task_external_id}` | **Probe F에서는 미실측**(바로 앞의 `trigger_runs`가 스트림을 이미 죽였다). **Probe H에서 깨끗한 스트림으로 다시 재니 `EvictionAck`가 온다** |
| `trigger_runs`에 대한 응답 | `TriggerRunsAck{durable_task_external_id, invocation_count, run_entries: [{node_id: 3, branch_id: 1, workflow_run_external_id}]}` — **노드를 하나 쓴다** | **스트림이 죽는다**: `Internal: An internal error occurred` 뒤 스트림 종료 |
| `server_evict`를 관찰했는가 / 모양 | **관찰하지 못했다**(A–H 어느 프로브에서도 한 번도) | 관찰하지 못했다 |
| `Unimplemented`가 나는 분기 | 없다 | 없다 (`trigger_runs`는 `Unimplemented`가 아니라 `Internal`이다) |

### Probe H — `server_evict` 유발 시도와 깨끗한 스트림의 `evict_invocation` (판별 프로브)

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| invocation 1의 스트림을 **열어 둔 채** 하트비트만 끊고 invocation 2가 다른 워커에 배정된 뒤 20초 동안 그 낡은 스트림에 온 것 | **아무것도 오지 않았다**(`server_evict` 없음) | 아무것도 오지 않았다 |
| 아무것도 건드리지 않은 스트림에서 `evict_invocation` | `EvictionAck{invocation_count: 2, …}`, 3.6 ms | `EvictionAck`, 0.8 ms |

### 결론 (뒤 태스크가 이 줄들을 근거로 삼는다)

- **(a) ref 값의 규칙** — `node_id`는 **1부터**이고, `(task, invocation)`마다 **노드를 만드는 요청 하나에 1씩** 는다(`wait_for`·`memo`·`trigger_runs` 모두 노드를 쓴다). 키가 같아도 요청이 둘이면 노드가 둘이다. `branch_id`는 **관찰한 모든 프레임에서 1**이었다(branch를 나누는 `AdminService.BranchDurableTask`는 이 스파이크가 부르지 않았다). ack의 `invocation_count`는 요청에 실은 값 그대로다. → 목의 `DurableReplies::next_ref`는 **`branch_id = 1`, `node_id`를 1부터** 센다. **SDK는 어느 쪽이든 값을 만들지 않는다**(「Corrections」 1번은 관찰과 무관하게 성립하고, 실측이 이를 확인했다).
- **(b) memo 노드의 완료** — **형태에 따라 갈린다.** 조회형 memo(`payload: None`)는 **`complete_memo` 전에도 뒤에도 완료가 오지 않았다**. 반대로 **payload를 실어 보낸 memo는 곧바로 `entry_completed`를 낳는다**. → `DurableStream`의 TTL 버퍼는 **남긴다**: 실제로 주인 없는 완료를 만드는 경로가 있고(인라인 memo), ack↔대기 등록 사이의 경쟁도 여전히 막아야 한다. 「Corrections」 6번의 "memo 노드도 완료를 낳는다"는 **조회형에는 해당하지 않는다** — 파이썬의 "삼키는 대기"를 흉내 내면 조회형 memo마다 영영 안 오는 완료를 기다리게 되므로 **Go의 버퍼 방식이 맞다**.
- **(c) 이벤트 페이로드** — **돌려준다.** `{"CREATE": {<보낸 readable_data_key>: [<push한 본문 그대로>]}}`. → 합격 기준 10을 그대로 간다. `DurableEvent::payload`는 값이고, **안쪽 키는 우리가 보낸 readable key**이므로 `Condition::readable_data_key`(네임스페이스를 붙이지 않는다)가 그대로 짝이 된다. carryover의 P2 항목에 **"durable 이벤트 대기는 작업 조건과 달리 페이로드를 준다"**를 더한다.
- **(d) `worker_status`의 필요성** — **한 번으로는 안 온다. 1초 주기로 보내야 온다.** 재연결 직후에 대기 항목을 실은 `worker_status`를 **한 번만** 보내면 45초 동안 완료가 오지 않았고(두 버전 모두), **1초마다** 보내면 완료 시각에 맞춰 정확히 왔다(두 버전 모두). → 「Corrections」 7번의 정책(재연결 직후 + 1초 주기 + 대기 등록 시)은 **정확성의 일부**다. Task 2의 단위 테스트가 **주기 송신 자체**를 고정해야 하고(한 번만 보내는 구현은 실제 엔진에서 조용히 멈춘다), rustdoc에 그 이유를 적는다. 덧붙여 **복구 수단으로 같은 `wait_for`를 다시 보내면 안 된다** — 재생이 아니라 **새 노드**가 생겨 다음 invocation의 결정성이 깨진다.
- **(e) NONDETERMINISM의 모양** — `error{ref: <어긋난 그 노드>(현재 시도의 `invocation_count`, `branch_id: 1`, `node_id: N`), error_type: NONDETERMINISM, error_message: "non-determinism error in task <task id> at node <node>:<branch>\n  expected: …\n  received: …"}`. **문구는 엔진 버전마다 다르다**(v0.107.0 `expected: sleep(10m0s)` vs v0.80.0 `expected: waitFor(sleep(600000ms))`) → **테스트는 메시지를 문자열로 단언하지 않는다.** 오류 뒤에도 **스트림은 살아 있고** 다음 어긋난 요청에 같은 오류를 다시 준다 → 재연결 정책에 더할 줄은 없다. `Error::Nondeterminism{task_run_id, invocation_count, node_id, message}`는 ref의 네 값 중 `branch_id`만 버리는 셈인데, 메시지가 `node:branch`를 담고 있으므로 그대로 둔다.
- **(f) 재실행** — 하트비트가 끊긴 뒤 **28.7–30.2초**에 재배정되었다(두 버전, 네 번 측정). `invocation_count`는 **1 → 2**이고, **첫 배정에도 `Some(1)`이 실려 온다**(Go 주석의 "첫 invocation에는 없다"는 재현되지 않았다) → 「Corrections」 9번의 `unwrap_or(1).max(1)`은 **관찰상 필요하지는 않지만 그대로 둔다**(엔진이 생략해도 안전하다). 재배정된 액션은 **`retry_count = 1`**도 함께 온다(`retries: 0`인데도) → **재실행을 재시도 횟수로 세지 말 것.** **Task 6 기준 11의 시간 예산은 120초 이상**으로 둔다(관측치의 4배).
- **(g) 동시 대기** — **여럿 가능하다.** `wait_for` 둘을 연달아 보내면 둘 다 ack되고(노드 1·2) 둘 다 완료가 오며, 완료는 **노드 순서대로** 왔다. → SDK는 「Corrections」 2번대로 **요청만 직렬화하고 대기는 겹치게 둔다**. rustdoc에 "durable 대기는 한 번에 하나"를 적을 필요가 없다.
- **(h) v0.80.0의 분기 지원** — **P6가 쓰는 다섯 분기(`register_worker`, `memo`, `complete_memo`, `wait_for`, `worker_status`)는 v0.107.0과 완전히 같게 동작한다.** `evict_invocation`도 답한다(`EvictionAck`). **`trigger_runs`만 v0.80.0에서 깨진다**: `Unimplemented`가 아니라 **스트림 레벨 `Internal: An internal error occurred`로 스트림이 통째로 닫힌다**(v0.107.0은 `TriggerRunsAck`를 준다). → **「Corrections」 10번은 P6에 대해 그대로 성립한다**(게이트 없음). **P7이 `trigger_runs`를 더할 때는 반드시 버전 게이트를 만들어야 하고**, 그 게이트는 "엔진이 모른다"가 아니라 "**스트림이 죽는다**"를 막는 것이므로 더 급하다 — P7 계획에 넘긴다.
- **(i) `server_evict`** — **관찰하지 못했다.** 스트림을 죽이는 평범한 경로(Probe D·G)뿐 아니라, **낡은 invocation의 스트림을 열어 둔 채 하트비트만 끊고 invocation 2가 다른 워커에 배정되기를 기다린 뒤 20초를 더 읽어 본**(Probe H) 경우에도 아무 프레임도 오지 않았다. → 목은 그 분기를 밀어 넣을 수 있어야 하고(합격 기준 8), **어떤 조건이 실제로 그것을 보내게 하는지는 P7이 다시 찾아야 한다**(후보: `evict_invocation`을 보낸 워커가 아닌 **다른** 스트림, 또는 대시보드/취소 경로).
---
### Task 1: 목 엔진이 `V1Dispatcher.DurableTask`를 답한다 (합격 기준 1–8의 전제)

**왜:** P6의 합격 기준 여덟 개가 목 서버 테스트다(`:516-523`). 지금 목에는 **`V1Dispatcher` 서비스 자체가 없다** — 워커가 durable 스트림을 열면 `Unimplemented`가 돌아오고, 그 위에서는 아무 테스트도 쓸 수 없다. 구독자 관리는 P5가 `Subscribers<T>`로 일반화해 두었으므로(`state.rs:106-172`) 세 번째 종류로 재사용하고, **양방향이라 새로 필요한 반쪽**(요청을 읽어 **그 스트림에만** 답하는 것)만 더한다. ack가 다른 워커에게 가면 합격 기준 6의 "두 실행이 서로의 완료를 가져가지 않는다"를 증명할 수 없다.

**Files**
- modify: `crates/hatchet-testkit/src/state.rs`
- create: `crates/hatchet-testkit/src/v1_dispatcher.rs`
- modify: `crates/hatchet-testkit/src/lib.rs`
- modify: `crates/hatchet-proto/tests/grpc_paths.rs`

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **먼저 실패하는 테스트.** `crates/hatchet-testkit/src/state.rs`의 `mod tests` 끝에 붙인다. 이 확장에서 틀리기 쉬운 것은 딱 둘이다 — **한 스트림에만 가는 답**과 **모두에게 가는 밀어넣기**:
  ```rust
  #[tokio::test]
  async fn a_durable_answer_goes_to_one_stream_and_a_push_goes_to_all() {
      let state = Arc::new(State::new("v0.107.0"));
      let (first_id, mut first) = state.open_durable_subscriber();
      let (_second_id, mut second) = state.open_durable_subscriber();
      assert_eq!(state.durable_stream_count(), 2);

      // An answer addressed at one stream reaches only that one.
      let sender = state
          .durable_sender(first_id)
          .expect("the stream is still open");
      sender
          .try_send(Ok(DurableTaskResponse {
              message: Some(durable_task_response::Message::RegisterWorker(
                  DurableTaskResponseRegisterWorker {
                      worker_id: "w-1".to_string(),
                  },
              )),
          }))
          .expect("room in a fresh channel");
      assert!(matches!(
          first.events.next().await,
          Some(Ok(DurableTaskResponse {
              message: Some(durable_task_response::Message::RegisterWorker(_))
          }))
      ));

      // A push reaches every open stream.
      state.push_durable_response(DurableTaskResponse {
          message: Some(durable_task_response::Message::EntryCompleted(
              DurableTaskEventLogEntryCompletedResponse {
                  r#ref: Some(DurableEventLogEntryRef {
                      durable_task_external_id: "run-1".to_string(),
                      invocation_count: 1,
                      branch_id: 0,
                      node_id: 0,
                  }),
                  payload: b"{}".to_vec(),
                  is_failure: false,
                  error_message: None,
              },
          )),
      });
      for stream in [&mut first, &mut second] {
          assert!(matches!(
              stream.events.next().await,
              Some(Ok(DurableTaskResponse {
                  message: Some(durable_task_response::Message::EntryCompleted(_))
              }))
          ));
      }

      // And the run/event subscriptions are untouched by any of it.
      assert_eq!(state.run_subscriber_count(), 0);
      assert_eq!(state.event_subscriber_count(), 0);
  }

  #[test]
  fn the_default_rules_answer_the_three_requests_a_worker_sends() {
      let state = Arc::new(State::new("v0.107.0"));
      let replies = DurableReplies {
          state: Arc::clone(&state),
      };

      let registered = replies.default_reply(&request(durable_task_request::Message::RegisterWorker(
          DurableTaskRequestRegisterWorker {
              worker_id: "w-1".to_string(),
          },
      )));
      assert!(matches!(
          registered.and_then(|r| r.message),
          Some(durable_task_response::Message::RegisterWorker(ack)) if ack.worker_id == "w-1"
      ));

      // Node ids count up per (task, invocation) and start where the real
      // engine was observed to start — Task 0 conclusion (a).
      let wait = |invocation| {
          replies.default_reply(&request(durable_task_request::Message::WaitFor(
              DurableTaskWaitForRequest {
                  invocation_count: invocation,
                  durable_task_external_id: "run-1".to_string(),
                  wait_for_conditions: None,
                  label: None,
              },
          )))
      };
      let first = ref_of(wait(1)).expect("a wait_for ack");
      let second = ref_of(wait(1)).expect("a wait_for ack");
      let other_invocation = ref_of(wait(2)).expect("a wait_for ack");
      assert_eq!(second.node_id, first.node_id + 1);
      assert_eq!(other_invocation.node_id, first.node_id);
      assert_eq!(first.durable_task_external_id, "run-1");
      assert_eq!(first.invocation_count, 1);

      // A memo is acked as "not there yet", and worker_status is not
      // answered at all.
      let memo = replies.default_reply(&request(durable_task_request::Message::Memo(
          DurableTaskMemoRequest {
              invocation_count: 1,
              durable_task_external_id: "run-1".to_string(),
              key: b"k".to_vec(),
              payload: None,
          },
      )));
      assert!(matches!(
          memo.and_then(|r| r.message),
          Some(durable_task_response::Message::MemoAck(ack)) if !ack.memo_already_existed
      ));
      assert!(
          replies
              .default_reply(&request(durable_task_request::Message::WorkerStatus(
                  DurableTaskWorkerStatusRequest::default()
              )))
              .is_none()
      );
  }

  fn request(message: durable_task_request::Message) -> DurableTaskRequest {
      DurableTaskRequest {
          message: Some(message),
      }
  }

  fn ref_of(response: Option<DurableTaskResponse>) -> Option<DurableEventLogEntryRef> {
      match response?.message? {
          durable_task_response::Message::WaitForAck(ack) => ack.r#ref,
          durable_task_response::Message::MemoAck(ack) => ack.r#ref,
          _ => None,
      }
  }
  ```
  ```sh
  cargo test -p hatchet-testkit 2>&1 | tail -20   # 컴파일 실패 = 아직 없다
  ```

- [ ] **`Subscribers<T>`에 `sender`를 더한다**(`state.rs`, `count` 옆):
  ```rust
  /// The channel one open subscription is fed through, for an answer meant
  /// for that subscription alone.
  ///
  /// The bidirectional `DurableTask` stream needs this and the server
  /// streams do not: an ack belongs to the worker that asked for it, and a
  /// broadcast would hand one worker's `wait_for_ack` to another.
  fn sender(&self, id: u64) -> Option<mpsc::Sender<Result<T, Status>>> {
      lock(&self.open)
          .get(&id)
          .map(|subscriber| subscriber.events.clone())
  }
  ```

- [ ] **`State`에 durable 쪽을 더한다.** 필드(문서 주석 포함):
  ```rust
  /// The `DurableTask` streams open right now. Independent of the other two
  /// kinds in every way, and unlike them **bidirectional**: the worker keeps
  /// sending on the same call.
  durable_streams: Subscribers<DurableTaskResponse>,
  /// The node id the next default reply hands out, per
  /// `(durable_task_external_id, invocation_count)` — the mock plays the
  /// part of the engine, which is the only party that assigns node ids.
  durable_nodes: Mutex<HashMap<(String, i32), i64>>,
  /// What a test scripted in place of the default rules, if anything.
  durable_rule: Mutex<Option<DurableRule>>,
  ```
  버퍼 상수와 규칙 타입:
  ```rust
  /// How many durable responses the mock holds for a stream that is not
  /// reading. Generous: a test can push a completion for every outstanding
  /// wait at once.
  const DURABLE_RESPONSE_BUFFER: usize = 64;

  /// A test's stand-in for the engine's durable rules.
  pub(crate) type DurableRule =
      Arc<dyn Fn(&DurableTaskRequest, &DurableReplies) -> Option<DurableTaskResponse> + Send + Sync>;
  ```
  그리고 메서드들:
  ```rust
  /// Opens one `DurableTask` stream: registers it, starts recording the
  /// requests that arrive on it, and answers each one.
  pub(crate) fn open_durable_stream(
      self: &Arc<Self>,
      requests: Streaming<DurableTaskRequest>,
  ) -> SubscriberStream<DurableTaskResponse> {
      // Registered before the recording task is spawned, for the same
      // reason as `open_run_subscription`.
      let (id, stream) = self.open_durable_subscriber();
      tokio::spawn(Arc::clone(self).serve_durable_stream(id, requests));
      stream
  }

  /// [`State::open_durable_stream`] without the client's half, so the
  /// delivery side can be tested without a socket.
  pub(crate) fn open_durable_subscriber(
      self: &Arc<Self>,
  ) -> (u64, SubscriberStream<DurableTaskResponse>) {
      let (id, events) = self.durable_streams.open(DURABLE_RESPONSE_BUFFER);
      self.changed.notify_waiters();
      (
          id,
          SubscriberStream {
              _subscribed: SubscriberGuard {
                  state: Arc::clone(self),
                  id,
                  remove: State::remove_durable_stream,
              },
              events,
          },
      )
  }

  /// Records every request one durable stream sends and answers it, until
  /// the client half-closes or goes away.
  async fn serve_durable_stream(
      self: Arc<Self>,
      id: u64,
      mut requests: Streaming<DurableTaskRequest>,
  ) {
      let replies = DurableReplies {
          state: Arc::clone(&self),
      };
      while let Ok(Some(request)) = requests.message().await {
          self.record_message("DurableTask", request.clone());
          let scripted = lock(&self.durable_rule).clone();
          let answer = match scripted {
              Some(rule) => rule(&request, &replies),
              None => replies.default_reply(&request),
          };
          if let Some(response) = answer
              && let Some(sender) = self.durable_streams.sender(id)
          {
              // Never waits: a worker that is not reading loses the answer
              // rather than blocking the mock's request loop.
              let _ = sender.try_send(Ok(response));
          }
          self.changed.notify_waiters();
      }
  }

  pub(crate) fn durable_sender(
      &self,
      id: u64,
  ) -> Option<mpsc::Sender<Result<DurableTaskResponse, Status>>> {
      self.durable_streams.sender(id)
  }

  /// Sends `response` to every durable stream open right now.
  pub(crate) fn push_durable_response(&self, response: DurableTaskResponse) {
      self.durable_streams.send(&response);
      self.changed.notify_waiters();
  }

  pub(crate) fn set_durable_rule(&self, rule: DurableRule) {
      *lock(&self.durable_rule) = Some(rule);
  }

  pub(crate) fn disconnect_durable_streams(&self, status: Option<Status>) {
      self.durable_streams.disconnect(status);
      self.changed.notify_waiters();
  }

  pub(crate) fn durable_stream_count(&self) -> usize {
      self.durable_streams.count()
  }

  fn remove_durable_stream(&self, id: u64) {
      self.durable_streams.remove(id);
      self.changed.notify_waiters();
  }
  ```

- [ ] **`DurableReplies`를 `state.rs`에 더한다** — 테스트가 규칙을 꽂을 때 "기본대로 답해 달라"와 "ref를 하나 만들어 달라"를 부를 수 있어야 한다(「Corrections」 21번):
  ```rust
  /// What the mock would answer on its own, handed to a scripted rule so it
  /// can fall back to the default for the requests it does not care about.
  ///
  /// The node ids come from here because **the engine is the only party that
  /// assigns them** (`api-contracts/v1/dispatcher.proto:99-141` has no node
  /// field on any request); a test that wants to prove the SDK does not
  /// invent them scripts a rule that hands out surprising ones.
  pub struct DurableReplies {
      pub(crate) state: Arc<State>,
  }

  impl DurableReplies {
      /// The next log entry ref for `(task_id, invocation_count)`.
      #[must_use]
      pub fn next_ref(&self, task_id: &str, invocation_count: i32) -> DurableEventLogEntryRef {
          let mut nodes = lock(&self.state.durable_nodes);
          let next = nodes
              .entry((task_id.to_string(), invocation_count))
              .or_insert(FIRST_NODE_ID);
          let node_id = *next;
          *next += 1;
          DurableEventLogEntryRef {
              durable_task_external_id: task_id.to_string(),
              invocation_count,
              branch_id: 0,
              node_id,
          }
      }

      /// What the mock answers when no rule is scripted: `register_worker`
      /// for `register_worker`, `wait_for_ack` for `wait_for`, an empty
      /// `memo_ack` for `memo`, and nothing at all for the rest — the
      /// completions are a test's to push.
      #[must_use]
      pub fn default_reply(&self, request: &DurableTaskRequest) -> Option<DurableTaskResponse> {
          let message = match request.message.as_ref()? {
              durable_task_request::Message::RegisterWorker(register) => {
                  durable_task_response::Message::RegisterWorker(DurableTaskResponseRegisterWorker {
                      worker_id: register.worker_id.clone(),
                  })
              }
              durable_task_request::Message::WaitFor(wait) => {
                  durable_task_response::Message::WaitForAck(DurableTaskEventWaitForAckResponse {
                      r#ref: Some(
                          self.next_ref(&wait.durable_task_external_id, wait.invocation_count),
                      ),
                  })
              }
              durable_task_request::Message::Memo(memo) => {
                  durable_task_response::Message::MemoAck(DurableTaskEventMemoAckResponse {
                      r#ref: Some(
                          self.next_ref(&memo.durable_task_external_id, memo.invocation_count),
                      ),
                      memo_already_existed: false,
                      memo_result_payload: None,
                  })
              }
              // `worker_status` and `complete_memo` are one-way; `trigger_runs`
              // and `evict_invocation` belong to P7 and are deliberately left
              // unanswered, so a test that sends one hangs visibly rather
              // than passing on a made-up ack.
              _ => return None,
          };
          Some(DurableTaskResponse {
              message: Some(message),
          })
      }
  }

  /// The node id the mock hands out first. **Task 0 결론 (a)** 가 실제 엔진에서
  /// 관찰한 값을 여기에 적는다(0 또는 1).
  const FIRST_NODE_ID: i64 = 0;
  ```

- [ ] **`crates/hatchet-testkit/src/v1_dispatcher.rs`를 만든다:**
  ```rust
  //! The mock engine's `v1.V1Dispatcher`: the durable-task stream a worker
  //! holds open, and the two legacy RPCs this SDK deliberately does not use.

  use std::sync::Arc;

  use hatchet_proto::v1::v1_dispatcher_server::V1Dispatcher;
  use hatchet_proto::v1::{
      DurableEvent, DurableTaskRequest, DurableTaskResponse, ListenForDurableEventRequest,
      RegisterDurableEventRequest, RegisterDurableEventResponse,
  };
  use tonic::{Request, Response, Status, Streaming};

  use crate::dispatcher::BoxStream;
  use crate::state::State;
  use crate::unsupported;

  /// The `v1.V1Dispatcher` half of the mock engine.
  pub(crate) struct MockV1Dispatcher {
      state: Arc<State>,
  }

  impl MockV1Dispatcher {
      pub(crate) fn new(state: Arc<State>) -> Self {
          Self { state }
      }
  }

  #[tonic::async_trait]
  impl V1Dispatcher for MockV1Dispatcher {
      type DurableTaskStream = BoxStream<DurableTaskResponse>;
      type ListenForDurableEventStream = BoxStream<DurableEvent>;

      async fn durable_task(
          &self,
          request: Request<Streaming<DurableTaskRequest>>,
      ) -> Result<Response<Self::DurableTaskStream>, Status> {
          // `enter_stream` records the opening call, so a test counts
          // reconnects with `wait_for_calls("DurableTask", n)`; every message
          // that follows is recorded by the state's reading half and read
          // back with `requests_to::<DurableTaskRequest>("DurableTask")`.
          self.state.enter_stream("DurableTask", request.metadata())?;
          let responses = self.state.open_durable_stream(request.into_inner());
          Ok(Response::new(Box::pin(responses)))
      }

      async fn register_durable_event(
          &self,
          request: Request<RegisterDurableEventRequest>,
      ) -> Result<Response<RegisterDurableEventResponse>, Status> {
          self.state.enter("RegisterDurableEvent", &request)?;
          unsupported("RegisterDurableEvent")
      }

      async fn listen_for_durable_event(
          &self,
          request: Request<Streaming<ListenForDurableEventRequest>>,
      ) -> Result<Response<Self::ListenForDurableEventStream>, Status> {
          self.state
              .enter_stream("ListenForDurableEvent", request.metadata())?;
          unsupported("ListenForDurableEvent")
      }
  }
  ```
  `BoxStream`이 `dispatcher.rs`에서 `pub(crate)`인지 확인하고(맞다, `:25`), `mod v1_dispatcher;`를 `lib.rs`에 더한다.

- [ ] **`MockEngine::start`에 서비스를 붙인다**(`lib.rs`):
  ```rust
  let v1_dispatcher = V1DispatcherServer::new(MockV1Dispatcher::new(Arc::clone(&state)))
      .accept_compressed(CompressionEncoding::Gzip)
      .send_compressed(CompressionEncoding::Gzip);
  ```
  그리고 `.add_service(v1_dispatcher)`.

- [ ] **`MockEngine`의 겉면**(`lib.rs`, 이벤트 구독 겉면 옆에 둔다). 전부 rustdoc과 함께:
  ```rust
  /// Every `DurableTask` request the SDK has sent, in arrival order.
  ///
  /// Shorthand for `requests_to::<DurableTaskRequest>("DurableTask")`.
  #[must_use]
  pub fn durable_requests(&self) -> Vec<DurableTaskRequest> {
      self.requests_to("DurableTask")
  }

  /// Answers durable requests with `rule` instead of the default rules.
  ///
  /// The rule is handed [`DurableReplies`] so it can fall back for the
  /// requests it does not care about (`replies.default_reply(request)`) and
  /// hand out log entry refs (`replies.next_ref(..)`). Returning `None`
  /// means "say nothing", which is how a test makes the SDK wait.
  pub fn durable_respond(
      &self,
      rule: impl Fn(&DurableTaskRequest, &DurableReplies) -> Option<DurableTaskResponse>
      + Send
      + Sync
      + 'static,
  ) {
      self.state.set_durable_rule(Arc::new(rule));
  }

  /// Completes one durable log entry on every open durable stream.
  pub fn complete_durable_entry(
      &self,
      reference: DurableEventLogEntryRef,
      payload: impl Into<Vec<u8>>,
      is_failure: bool,
  ) { /* push_durable_response(EntryCompleted { ref, payload, is_failure, error_message: None }) */ }

  /// Fails one durable log entry with `message`.
  pub fn fail_durable_entry(&self, reference: DurableEventLogEntryRef, message: impl Into<String>) { /* is_failure: true, error_message: Some(..) */ }

  /// Answers one durable log entry with the engine's non-determinism error.
  pub fn durable_nondeterminism(&self, reference: DurableEventLogEntryRef, message: impl Into<String>) { /* Error { ref, error_type: NONDETERMINISM as i32, error_message } */ }

  /// Tells the worker one invocation is stale and must be cancelled.
  pub fn server_evict(&self, task_id: impl Into<String>, invocation_count: i32, reason: impl Into<String>) { /* ServerEvict { .. } */ }

  /// Ends every open durable stream, cleanly or with `status`.
  pub fn disconnect_durable_streams(&self) { /* None */ }
  pub fn disconnect_durable_streams_with(&self, status: Status) { /* Some(status) */ }

  /// How many `DurableTask` streams are open right now.
  #[must_use]
  pub fn durable_stream_count(&self) -> usize { self.state.durable_stream_count() }

  /// Waits until `count` durable streams are open.
  ///
  /// Edge-triggered, like [`wait_for_listeners`](Self::wait_for_listeners):
  /// a stream that opens and closes again while nothing is watching is not
  /// counted. To count reconnects use
  /// `wait_for_calls("DurableTask", n)` instead — call counts never go down.
  pub async fn wait_for_durable_streams(&self, count: usize) { /* wait_until(..) */ }
  ```
  `DurableReplies`는 `pub use state::DurableReplies;`로 내보낸다(규칙의 인자 타입이므로 반드시 공개여야 한다).

- [ ] **`Drop`에서 durable 스트림도 끊는다**(`lib.rs`의 `impl Drop for MockEngine`), 그리고 목의 머리말(`lib.rs:30-38`)에 한 줄: "No routing of durable responses either: `complete_durable_entry` and friends reach every open stream, while the answers to a worker's own requests go back down the stream they came from."

- [ ] **`crates/hatchet-proto/tests/grpc_paths.rs`에 세 경로**(이월 항목 26을 닫는다):
  ```rust
  #[tokio::test]
  async fn v1_dispatcher_durable_task() {
      let recorder = PathRecorder::default();
      let mut client = V1DispatcherClient::new(recorder.clone());
      let _ = client
          .durable_task(tokio_stream::iter(Vec::<v1::DurableTaskRequest>::new()))
          .await;
      assert_eq!(recorder.path(), "/v1.V1Dispatcher/DurableTask");
  }

  #[tokio::test]
  async fn v1_dispatcher_register_durable_event() { /* "/v1.V1Dispatcher/RegisterDurableEvent" */ }

  #[tokio::test]
  async fn v1_dispatcher_listen_for_durable_event() { /* "/v1.V1Dispatcher/ListenForDurableEvent" */ }
  ```
  `tokio-stream`이 `hatchet-proto`의 dev-dependency에 없으면 **빈 스트림을 `futures` 없이** 만든다: `tokio_stream::wrappers::ReceiverStream::new(mpsc::channel(1).1)` — 이미 의존성에 있는 것만 쓴다. 없으면 `async_stream` 대신 `tokio::sync::mpsc` + `ReceiverStream`(tonic이 끌어오는 `tokio-stream`)을 쓰고, 그래도 안 되면 **채널을 만들어 곧바로 드롭한 receiver**를 쓴다. `Cargo.toml`은 건드리지 않는다.

- [ ] 검사:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test -p hatchet-testkit -p hatchet-proto --all-features --locked 2>&1 | tail -5
  ```

- [ ] `git add -A`

---
### Task 2: `DurableStream` — 워커당 하나의 양방향 스트림 (합격 기준 2·6·7·8의 뼈대)

**왜:** durable의 모든 동작이 이 루프를 지난다. **네트워크에 무지하게** 만들어(스크립트된 스트림으로 단위 테스트) 재연결·표 관리·버퍼 만료를 소켓 없이 고정한다 — 본보기는 `src/runs/listener.rs`다. 이 태스크가 끝나면 `DurableContext`는 "요청을 보내고 ref를 받고 완료를 기다린다"만 하면 된다.

**Files**
- create: `crates/hatchet-client/src/durable/stream.rs`
- create: `crates/hatchet-client/src/durable/mod.rs` (이 태스크에서는 `mod stream;`과 `Error` 변환만)
- modify: `crates/hatchet-client/src/error.rs`, `src/lib.rs`(`mod durable;`), `src/client.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트.** `src/durable/stream.rs`의 `mod tests`에 넣는다. 다섯 가지 성질을 고정한다 — 순서대로 읽으면 이 모듈의 계약이 그대로 나온다:
  ```rust
  #[tokio::test]
  async fn the_first_message_on_every_connection_registers_the_worker() {
      let (connect, opened) = scripted();
      let stream = DurableStream::new("w-1".to_string(), connect, CancellationToken::new());
      stream.start();

      let first = opened.requests(0).await;
      assert!(matches!(
          first[0].message,
          Some(Message::RegisterWorker(ref register)) if register.worker_id == "w-1"
      ));

      // A dropped connection is reopened, and the new one is registered too.
      opened.end(0, Some(Status::unavailable("gone")));
      let second = opened.requests(1).await;
      assert!(matches!(second[0].message, Some(Message::RegisterWorker(_))));
  }

  #[tokio::test]
  async fn a_wait_is_answered_with_the_ref_the_engine_chose() {
      let (connect, opened) = scripted();
      let stream = /* … */;
      let waiting = tokio::spawn({
          let stream = stream.clone();
          async move { stream.wait_for("run-1".to_string(), 1, conditions(), None).await }
      });

      // The engine's ref is deliberately surprising: node 41, branch 7. The
      // SDK must use it verbatim — it never invents node ids.
      let sent = opened.next_request(0).await;
      assert!(matches!(sent.message, Some(Message::WaitFor(_))));
      opened.push(0, wait_for_ack(reference("run-1", 1, 7, 41)));
      // Nothing is answered until the entry is completed.
      assert!(!waiting.is_finished());
      opened.push(0, entry_completed(reference("run-1", 1, 7, 41), br#"{"CREATE":{}}"#));
      let payload = waiting.await.unwrap().expect("the wait is answered");
      assert_eq!(payload, br#"{"CREATE":{}}"#.to_vec());
  }

  #[tokio::test]
  async fn a_completion_that_arrives_before_its_waiter_is_kept_for_it() {
      // The memo path: the engine completes the node while the SDK is still
      // deciding to wait for it (Task 0 conclusion (b)).
      let (connect, opened) = scripted();
      let stream = /* … */;
      opened.push(0, entry_completed(reference("run-1", 1, 0, 0), b"{}"));
      // …and the waiter, registered afterwards, is answered from the buffer.
      let payload = stream.wait_for_entry(reference("run-1", 1, 0, 0)).await.unwrap();
      assert_eq!(payload, b"{}".to_vec());
  }

  #[tokio::test(start_paused = true)]
  async fn an_unclaimed_completion_is_forgotten_after_its_ttl() {
      let _clock = hatchet_testkit::pin_paused_clock();
      let (connect, opened) = scripted();
      let stream = /* … */;
      opened.push(0, entry_completed(reference("run-1", 1, 0, 0), b"{}"));
      stream.settled().await;
      tokio::time::advance(COMPLETION_TTL + Duration::from_secs(1)).await;
      assert_eq!(stream.buffered_completions(), 0);
  }

  #[tokio::test]
  async fn a_reconnect_fails_the_acks_and_keeps_the_waits() {
      let (connect, opened) = scripted();
      let stream = /* … */;
      let acking = tokio::spawn(/* wait_for("run-1", 1, …) */);
      let waiting = tokio::spawn(/* wait_for_entry(reference("run-2", 1, 0, 0)) */);
      opened.next_request(0).await;
      opened.end(0, Some(Status::unavailable("gone")));

      // The request may never have reached the engine, so the attempt fails
      // rather than being sent again (a second send would make a second node).
      let failed = acking.await.unwrap().expect_err("the ack cannot survive the stream");
      assert!(matches!(failed, Error::Grpc(_)));
      // The wait lives in the engine's event log, so it survives — and the
      // new connection announces it.
      assert!(!waiting.is_finished());
      let announced = opened.requests(1).await;
      assert!(matches!(announced[0].message, Some(Message::RegisterWorker(_))));
      assert!(announced.iter().any(|request| matches!(
          request.message,
          Some(Message::WorkerStatus(ref status))
              if status.waiting_entries.iter().any(|entry| entry.durable_task_external_id == "run-2")
      )));
  }

  #[tokio::test]
  async fn a_nondeterminism_error_answers_the_ack_and_the_wait_for_that_ref() {
      // Both tables are keyed off the same ref, and the engine's error can
      // land on either (`durable_event_listener.py:551-578`).
  }

  #[tokio::test]
  async fn a_server_evict_cancels_the_invocations_waits_and_tells_the_worker() {
      // Every wait at or below that invocation ends, and the eviction hook
      // is called once with the task id.
  }
  ```
  스크립트된 연결(`fn scripted()`)은 `runs/listener.rs`의 테스트 이음매를 그대로 본뜬다: `connect`가 **요청 스트림을 받아** 그것을 시험 쪽 `Opened`에 넘기고 응답 채널을 돌려준다.
  ```sh
  cargo test -p hatchet-client durable:: 2>&1 | tail -20   # 컴파일 실패 = 아직 없다
  ```

- [ ] **`src/durable/stream.rs`를 만든다.** 머리말이 계약을 적는다:
  ```rust
  //! The worker's `DurableTask` stream: one per worker, for every durable
  //! run it is executing.
  //!
  //! Network-agnostic on purpose, exactly like [`crate::runs::listener`]:
  //! [`run`] is handed a function that opens one stream, so the register-on
  //! -connect rule, the two tables and the completion buffer can be tested
  //! against a scripted stream rather than a socket.
  //!
  //! Four rules matter more than the rest:
  //!
  //! * **The engine assigns `node_id` and `branch_id`, not this SDK.** No
  //!   request carries them (`api-contracts/v1/dispatcher.proto:99-141`);
  //!   every ack hands one back (`:39-60`). What the SDK must get right is
  //!   the *order* of its requests, which is why one invocation's requests
  //!   are serialised (see [`crate::durable::DurableContext`]).
  //! * **Every connection starts with `register_worker`** — unlike
  //!   `ListenV2`, whose one request opens the stream for good.
  //! * **An ack does not survive a reconnect; a wait does.** A request that
  //!   was in flight may or may not have reached the engine, and sending it
  //!   again would make a second log entry — so the attempt fails. A wait
  //!   lives in the engine's event log, so the new connection announces it
  //!   with `worker_status` and carries on waiting.
  //! * **A completion can arrive before anything waits for it** — between an
  //!   ack and the caller registering, and for memo nodes nobody ever waits
  //!   for. Unclaimed completions are kept for [`COMPLETION_TTL`] and then
  //!   dropped.
  ```
  상수:
  ```rust
  /// How long a caller waits for the engine to acknowledge a durable request
  /// before the attempt is failed.
  ///
  /// The same 60 seconds the official Python SDK uses
  /// (`durable_event_listener.py:587`), for the same reason: a request lost
  /// on the stream would otherwise stop the handler for ever.
  const ACK_TIMEOUT: Duration = Duration::from_secs(60);

  /// How long a completion nobody is waiting for is kept, in case its waiter
  /// is still being registered. The official Go SDK's value
  /// (`durable_task_listener.go:22`).
  const COMPLETION_TTL: Duration = Duration::from_secs(10);

  /// How often the worker re-announces what it is waiting for. Go and Python
  /// both use one second (`durable_task_listener.go:21`,
  /// `durable_event_listener.py:313-318`).
  const WORKER_STATUS_INTERVAL: Duration = Duration::from_secs(1);

  /// How many durable requests may sit unsent. Bounded for the same reason
  /// as the run listener's queue.
  const REQUEST_BUFFER: usize = 64;
  ```
  공개(크레이트 내부) 표면:
  ```rust
  /// Sends durable requests and answers durable waits for one worker.
  ///
  /// Cheap to clone; every clone talks to the same stream.
  #[derive(Clone)]
  pub(crate) struct DurableStream {
      shared: Arc<Shared>,
      task: Arc<Mutex<Option<LoopFuture>>>,
  }

  impl DurableStream {
      pub(crate) fn new<C, Fut, S>(worker_id: String, connect: C, stop: CancellationToken) -> Self;
      /// Spawns the loop. Called by `Worker::run`; idempotent.
      pub(crate) fn start(&self);
      /// Sends `wait_for` and waits for the entry it creates to complete.
      ///
      /// The ack is bounded by [`ACK_TIMEOUT`]; the completion is not — a
      /// durable wait is allowed to take as long as the condition takes.
      pub(crate) async fn wait_for(
          &self,
          task_id: String,
          invocation_count: i32,
          conditions: v1::DurableEventListenerConditions,
          label: Option<String>,
      ) -> crate::Result<Vec<u8>>;
      /// Sends `memo` and hands back what the engine knows about that key.
      pub(crate) async fn memo(&self, task_id: String, invocation_count: i32, key: &str)
          -> crate::Result<MemoAck>;
      /// Sends `complete_memo`. Fire and forget, as in both official SDKs.
      pub(crate) fn complete_memo(&self, reference: DurableEventLogEntryRef, key: &str, payload: Vec<u8>);
      /// Ends every wait for `task_id` at or below `invocation_count`.
      pub(crate) fn cleanup(&self, task_id: &str, invocation_count: i32, reason: &str);
      /// What to do when the engine evicts an invocation. Set once by the
      /// worker; the runner's cancellation is what it reaches.
      pub(crate) fn on_server_evict(&self, hook: impl Fn(&str, i32) + Send + Sync + 'static);
  }

  /// What the engine knows about one memo key.
  pub(crate) struct MemoAck {
      pub(crate) reference: DurableEventLogEntryRef,
      pub(crate) existing: Option<Vec<u8>>,
  }
  ```
  내부 상태:
  ```rust
  struct Shared {
      worker_id: String,
      state: Mutex<State>,
      /// Wakes the loop when there is a request to send or a wait to announce.
      work: Notify,
      evict: Mutex<Option<EvictHook>>,
  }

  #[derive(Default)]
  struct State {
      /// Requests queued for the current connection, in order.
      outgoing: VecDeque<DurableTaskRequest>,
      /// Waiting for the engine to name the log entry: one per
      /// `(task, invocation)`, because that is all the engine's ack carries
      /// to route by (`dispatcher.proto:39-53`).
      acks: HashMap<(String, i32), oneshot::Sender<crate::Result<Ack>>>,
      /// Waiting for a log entry to complete, by the ref the engine gave.
      waits: HashMap<DurableEventLogEntryRef, oneshot::Sender<crate::Result<Completed>>>,
      /// Completions nobody has asked for yet, with the instant they expire.
      unclaimed: HashMap<DurableEventLogEntryRef, (Completed, Instant)>,
      stopped: bool,
  }
  ```
  루프(`async fn run`)의 모양은 `runs/listener.rs::run`과 같다: 연결 → **`register_worker`를 큐의 맨 앞에 넣는다** → 대기 중인 것이 있으면 `worker_status`를 잇달아 → `serve`가 `tokio::select!`로 (응답 / 요청 큐 / 1초 티커 / `stop`)를 돌린다 → 끝나면 **ack만 실패시키고**(`fail_acks`) 백오프 후 재연결. `classify_stream_end`·`full_jitter`·`stream_backoff_cap`·`STREAM_MAX_CONSECUTIVE_OTHER_FAILURES`를 그대로 쓰고, `Fatal`이거나 연속 실패가 한도를 넘으면 **대기까지 전부 실패시키고**(`fail_all`) 루프를 닫는다 — durable 작업은 그때 재시도 가능한 오류로 실패하고 엔진이 다시 배정한다.
  응답 처리(`fn deliver`)는 한 곳에 모은다:
  ```rust
  fn deliver(shared: &Shared, response: DurableTaskResponse) {
      match response.message {
          Some(Message::RegisterWorker(_)) => {}                    // informational
          Some(Message::WaitForAck(ack)) => answer_ack(shared, ack.r#ref, Ack::Wait),
          Some(Message::MemoAck(ack)) => answer_ack(shared, ack.r#ref.clone(), Ack::Memo(ack)),
          Some(Message::EntryCompleted(done)) => complete(shared, done),
          Some(Message::Error(error)) => fail_ref(shared, error),   // NONDETERMINISM lands on both tables
          Some(Message::ServerEvict(notice)) => evict(shared, notice),
          // P7: trigger_runs_ack and eviction_ack. Logged at debug so a
          // response this SDK does not use yet is visible but harmless.
          other => tracing::debug!(?other, "ignoring a durable response this SDK does not use"),
      }
  }
  ```
  `complete`는 **대기가 있으면 깨우고, 없으면 `unclaimed`에 넣는다**(만료 시각과 함께). `wait_for_entry`는 **먼저 `unclaimed`를 보고**, 없으면 표에 등록한 뒤 `worker_status`를 한 번 예약한다(「Corrections」 7번).

- [ ] **`Error::Nondeterminism`을 더한다**(`src/error.rs`, 끝에):
  ```rust
  /// The engine rejected a durable request because this attempt did not
  /// repeat what the last one did.
  ///
  /// A durable handler is re-executed from the top on every attempt, and the
  /// engine matches each durable operation against its event log by
  /// position. Reaching a different operation — or reaching them in a
  /// different order — is this error, and **retrying cannot help**: the run
  /// is reported failed with `should_not_retry`. Common causes: racing
  /// durable waits against `tokio::time::timeout` or `select!`, branching on
  /// something that is not memoised (the clock, a random number, a live API
  /// call), or changing the handler's durable steps while runs are in
  /// flight.
  #[error(
      "durable task run {task_run_id} (invocation {invocation_count}, node {node_id}) diverged \
     from its recorded event log: {message}"
  )]
  Nondeterminism {
      /// The durable task run: `Context::task_run_id`.
      task_run_id: String,
      /// Which attempt this was.
      invocation_count: i32,
      /// The log entry the engine was expecting something else at.
      node_id: i64,
      /// What the engine said.
      message: String,
  },
  ```

- [ ] **`src/client.rs`에 connect 함수를 더한다**(`subscribing`의 이웃):
  ```rust
  pub(crate) fn v1_dispatcher_grpc(&self) -> V1DispatcherClient<GrpcService> { /* gzip 분기, dispatcher_grpc와 같은 모양 */ }

  /// The durable stream's connect function: opens one `DurableTask` stream,
  /// with `requests` as the worker's half.
  ///
  /// No `set_timeout` and no [`retry::unary`], for the same reasons as the
  /// worker's action stream: a deadline would cut off a durable wait that is
  /// simply taking its time, and reconnecting is the stream's own job.
  pub(crate) fn durable_streaming(&self) -> impl FnMut(DurableRequestStream) -> … { … }
  ```

- [ ] **`src/durable/mod.rs`의 첫 조각**: `mod stream;`, `pub(crate) use stream::DurableStream;`, 그리고 재시도 가능 여부를 정하는 **한 함수**(「Corrections」 3번):
  ```rust
  /// How a durable failure reaches the engine.
  ///
  /// The blanket `From<E: std::error::Error> for TaskError` makes every `?`
  /// retryable (`src/task_error.rs:58-62`), which would be wrong for exactly
  /// one case: a run that diverged from its event log fails the same way
  /// however often it is retried, so it is reported with `should_not_retry`.
  pub(crate) fn task_error(error: Error) -> TaskError {
      match error {
          Error::Nondeterminism { .. } => TaskError::non_retryable(error.to_string()),
          other => TaskError::new(other.to_string()),
      }
  }
  ```
  단위 테스트 둘: `Nondeterminism`은 `is_retryable() == false`, 그 밖(예: `Error::Grpc`)은 `true`.

- [ ] 검사(위 Global Constraints의 세 명령). 이 태스크의 테스트는 **전부 소켓 없이** 돈다.

- [ ] `git add -A`

---
### Task 3: durable 선언과 워커 배선 (합격 기준 1·2)

**왜:** 스트림이 생겼으니 이제 **durable 작업을 선언하고, 워커가 그 스트림을 열고, 러너가 핸들러에게 `DurableContext`를 건네는** 길을 낸다. 타입으로 막는 것이 핵심이다: **비-durable 핸들러는 `DurableContext`를 얻을 수 없다**(밀레스톤 `:477`). `DurableContext::new`가 크레이트 내부이고, 그것을 부르는 곳이 `durable_handler`가 만든 래퍼 하나뿐이면 그 성질은 저절로 성립한다.

**Files**
- modify: `crates/hatchet-client/src/declare/task.rs`, `src/declare/workflow.rs`, `src/declare/mod.rs`
- modify: `crates/hatchet-client/src/worker/mod.rs`, `src/worker/runner.rs`
- modify: `crates/hatchet-client/src/context.rs`
- modify: `crates/hatchet-client/src/durable/mod.rs`
- create: `crates/hatchet-client/tests/durable.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트 — 합격 기준 1**(`src/declare/workflow.rs`의 `mod tests`, `task_opts`를 단언하는 기존 테스트 옆):
  ```rust
  #[test]
  fn a_durable_task_registers_as_durable_and_asks_for_a_durable_slot() {
      let durable = TaskBuilder::<Value, Value>::new("approve")
          .durable_handler(|_ctx, input| async move { Ok(input) });
      let request = durable.definition().to_request("dev_").unwrap();

      let task = &request.tasks[0];
      assert!(task.is_durable);
      assert_eq!(task.slot_requests, HashMap::from([("durable".to_string(), 1)]));

      // …and an ordinary task is unchanged.
      let plain = task("fetch").definition().to_request("dev_").unwrap();
      assert!(!plain.tasks[0].is_durable);
      assert_eq!(plain.tasks[0].slot_requests, default_slots());
  }
  ```
  그리고 **합격 기준 1의 나머지**(`src/worker/mod.rs`의 `mod tests`, `the_registration_request_describes_the_worker` 옆):
  ```rust
  #[tokio::test]
  async fn the_slot_config_names_only_the_slot_types_the_worker_needs() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      // Durable only.
      let worker = client
          .worker("durable-only")
          .register(&durable_task("approve"))
          .build()
          .await
          .unwrap();
      let registered: Vec<WorkerRegisterRequest> = engine.requests_to("Register");
      assert_eq!(
          registered[0].slot_config,
          HashMap::from([("durable".to_string(), 1000)])
      );
      drop(worker);

      // Both kinds, with the defaults the builder was given.
      let _mixed = client
          .worker("mixed")
          .slots(7)
          .durable_slots(9)
          .register(&durable_task("approve2"))
          .register(&echo("fetch"))
          .build()
          .await
          .unwrap();
      let registered: Vec<WorkerRegisterRequest> = engine.requests_to("Register");
      assert_eq!(
          registered[1].slot_config,
          HashMap::from([("default".to_string(), 7), ("durable".to_string(), 9)])
      );
  }

  #[tokio::test]
  async fn a_worker_without_durable_slots_is_rejected_before_it_talks_to_the_engine() {
      let error = client()
          .worker("no-durable-slots")
          .durable_slots(0)
          .register(&durable_task("approve"))
          .build()
          .await
          .unwrap_err();
      assert!(matches!(error, Error::Config(_)), "{error:?}");
  }
  ```

- [ ] **먼저 실패하는 테스트 — 합격 기준 2**(새 파일 `crates/hatchet-client/tests/durable.rs`). 머리말 네 줄은 `tests/output_stream.rs`의 규칙을 잇는다:
  ```rust
  //! Durable tasks against the mock engine: the stream a worker holds, the
  //! requests it sends, and what a handler sees.
  //!
  //! Rules these tests keep: observations travel over an mpsc from the
  //! handler (never a wall clock); facts about one run are paired by its
  //! `task_run_id` and `invocation_count`; a negative ("nothing was sent")
  //! always has a control that had to be sent in the same window; and every
  //! await is bounded.

  #[tokio::test]
  async fn a_worker_with_a_durable_task_opens_the_stream_and_registers_itself() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let running = spawn(
          client
              .worker("durable")
              .register(&parked_durable_task())
              .build()
              .await
              .unwrap(),
      );

      engine.wait_for_durable_streams(1).await;
      let requests = engine.durable_requests();
      assert!(
          matches!(
              requests.first().and_then(|r| r.message.as_ref()),
              Some(durable_task_request::Message::RegisterWorker(register))
                  if !register.worker_id.is_empty()
          ),
          "the first message on the stream must register the worker, got {requests:?}",
      );

      // Dropping the stream makes the worker open a new one and register
      // again — counted with call counts, which never go down.
      engine.disconnect_durable_streams();
      within(engine.wait_for_calls("DurableTask", 2)).await;
      let requests = engine.durable_requests();
      let registrations = requests
          .iter()
          .filter(|r| matches!(r.message, Some(durable_task_request::Message::RegisterWorker(_))))
          .count();
      assert_eq!(registrations, 2, "{requests:?}");

      running.stop().await;
  }
  ```

- [ ] **`durable_handler`를 더한다**(`src/declare/task.rs`). `handler`와 나란히, 같은 모양으로:
  ```rust
  /// Attaches a **durable** handler and finishes the declaration.
  ///
  /// A durable task may pause on the engine rather than on the worker:
  /// [`DurableContext::sleep_for`](crate::DurableContext::sleep_for) and
  /// [`wait_for_event`](crate::DurableContext::wait_for_event) record the
  /// wait in the engine's event log, so a worker that dies while waiting
  /// does not lose it — the task is assigned again and the handler is run
  /// **from the top**, with the waits that already finished answered at
  /// once.
  ///
  /// That replay is what makes determinism a rule rather than a nicety: the
  /// handler must reach the same durable operations in the same order on
  /// every attempt, or the engine answers
  /// [`Error::Nondeterminism`](crate::Error::Nondeterminism) and the run
  /// fails without a retry. Anything that must not be recomputed goes
  /// through [`memo`](crate::DurableContext::memo) or
  /// [`now`](crate::DurableContext::now).
  ///
  /// The task asks the engine for a `durable` slot rather than a `default`
  /// one, and its worker registers a durable slot pool
  /// ([`WorkerBuilder::durable_slots`](crate::WorkerBuilder::durable_slots),
  /// 1000 by default) — a waiting durable task is not doing any work, so
  /// those slots are cheap.
  ///
  /// ```
  /// use std::time::Duration;
  ///
  /// use hatchet_client::TaskBuilder;
  ///
  /// let approve = TaskBuilder::<(), String>::new("approve")
  ///     .durable_handler(|ctx, _input| async move {
  ///         ctx.sleep_for(Duration::from_secs(60)).await?;
  ///         let event = ctx.wait_for_event("approved").await?;
  ///         Ok(event.key)
  ///     });
  /// # let _ = approve;
  /// ```
  pub fn durable_handler<F, Fut>(mut self, handler: F) -> Task<I, O>
  where
      F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
      Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
      I: DeserializeOwned + Send + 'static,
      O: Serialize + 'static,
  {
      self.options.durable = true;
      let handler = Arc::new(handler);
      let erased: ErasedHandler = Arc::new(move |context, input| {
          let handler = Arc::clone(&handler);
          Box::pin(async move {
              // The only place a `DurableContext` is ever made. A durable
              // action always arrives with a durable invocation attached;
              // anything else is a worker bug, not a user error, so it is
              // reported rather than panicked on.
              let context = DurableContext::attach(context)?;
              let input: I = serde_json::from_value(input).map_err(|e| { /* as `handler` does */ })?;
              let output = handler(context, input).await?;
              serde_json::to_value(output).map_err(/* as `handler` does */)
          })
      });
      Task { def: TaskDef { name: self.name, options: self.options, parents: Vec::new(), handler: erased, durable: true }, .. }
  }
  ```
  `TaskOptions`에 `pub(crate) durable: bool`을, `TaskDef`에 `pub(crate) durable: bool`을 더한다(둘 중 하나로 충분하지만 `TaskDef`가 워커 쪽에서 읽히고 `TaskOptions`가 `task_opts`에서 읽히므로 **`TaskDef`만** 두고 `task_opts`에 `TaskDef`를 넘기는 지금 모양을 그대로 쓴다 — 실제 코드는 `task_opts(namespace, workflow, task: &TaskDef)`이므로 **`TaskDef.durable` 하나면 된다**).

- [ ] **`task_opts`를 고친다**(`src/declare/workflow.rs:735-770`):
  ```rust
  is_durable: task.durable,
  slot_requests: HashMap::from([(
      if task.durable { "durable" } else { "default" }.to_string(),
      1,
  )]),
  ```
  (`sdks/python/hatchet_sdk/runnables/task.py:183-185`와 같은 규칙.)

- [ ] **`WorkflowDef::actions`가 durable 여부를 함께 준다.** `Vec<(String, ErasedHandler)>` → `Vec<(String, RegisteredAction)>`:
  ```rust
  /// One action a worker serves: its handler, and whether the engine will
  /// send it a durable invocation.
  #[derive(Clone)]
  pub(crate) struct RegisteredAction {
      pub(crate) handler: ErasedHandler,
      pub(crate) durable: bool,
  }
  ```
  `WorkflowDef`에 `pub(crate) fn has_durable(&self) -> bool`와 `pub(crate) fn has_default(&self) -> bool`도 더한다(워커의 `slot_config` 계산이 쓴다. on-failure·on-success 훅도 센다 — 훅을 durable로 선언하는 것을 막지 않는다).

- [ ] **`WorkerBuilder::durable_slots`와 `slot_config` 계산**(`src/worker/mod.rs`):
  ```rust
  /// How many durable runs this worker may hold at once. Defaults to 1000;
  /// zero is rejected by [`build`](Self::build).
  ///
  /// A durable run that is waiting on the engine is not doing any work, so
  /// this pool is deliberately much larger than [`slots`](Self::slots) —
  /// the official Go SDK uses the same default
  /// (`sdks/go/client.go:193-196`). The number only reaches the engine when
  /// a durable task is registered.
  #[must_use = "this returns the builder to carry on from"]
  pub fn durable_slots(mut self, slots: u32) -> Self { self.durable_slots = slots; self }
  ```
  `build`의 선검증에 `durable_slots == 0 && 등록된 선언에 durable이 있다` → `Error::Config`. `registration`은 선언을 보고 짓는다:
  ```rust
  let mut slot_config = HashMap::new();
  if self.declarations.iter().any(WorkflowDef::has_default) {
      slot_config.insert("default".to_string(), saturating(self.slots));
  }
  if self.declarations.iter().any(WorkflowDef::has_durable) {
      slot_config.insert("durable".to_string(), saturating(self.durable_slots));
  }
  if slot_config.is_empty() {
      // A worker with nothing to run is already rejected, so this only
      // guards a future declaration kind that asks for neither.
      slot_config.insert("default".to_string(), saturating(self.slots));
  }
  ```

- [ ] **`Worker`가 durable 스트림을 연다.** `build`에서: 등록된 선언에 durable이 있으면 `DurableStream::new(worker_id, client.durable_streaming(), stop)`를 만들고 `Runner::new(..., Some(stream.clone()))`에 넘긴 뒤 `Worker`에 들고 있는다. `on_server_evict` 훅은 러너의 취소를 부른다:
  ```rust
  // The engine says this invocation is stale: cancel the run the way an
  // engine-sent cancellation does — the handler stops and **no terminal
  // event is reported**, because the run belongs to the engine now
  // (`runner.rs:441-450`). P7 adds the worker-initiated side.
  let runner = Arc::clone(&runner);
  stream.on_server_evict(move |task_id, invocation_count| {
      tracing::info!(task_run_external_id = %task_id, invocation_count, "the engine evicted a durable invocation");
      runner.cancel(task_id);
  });
  ```
  `Runner::cancel`을 `pub(crate)`로 연다(지금은 `fn cancel`, `runner.rs:200`).
  `Worker::run`에서 하트비트와 **같은 자리**에 스트림을 시작하고 같은 자리에서 멈춘다:
  ```rust
  // Opened before the action stream, so the first durable action never
  // waits for a connection (the official SDKs open it lazily because they
  // only learn the worker id from an action; we have had it since `build`).
  if let Some(durable) = &self.durable { durable.start(); }
  ```
  드레인이 끝난 뒤 `durable_stop.cancel()` — **드레인 중에는 살아 있어야 한다**(대기 중인 durable 핸들러가 그 스트림으로 깨어난다).

- [ ] **러너가 `DurableContext`를 붙인다**(`src/worker/runner.rs`). `Inner.handlers: HashMap<String, RegisteredAction>`, `Inner.durable: Option<DurableStream>`. `execute`에서:
  ```rust
  let durable = if registered.durable {
      let Some(stream) = inner.durable.clone() else {
          // A durable action on a worker with no durable stream: the worker
          // would hang on the first wait, so fail it plainly instead.
          return Outcome::Failed(TaskError::non_retryable(format!(
              "the action `{}` is durable but this worker has no durable stream",
              action.action_id
          )));
      };
      // The engine leaves the count out on the first invocation
      // (`sdks/go/client.go:390-396`), and 0 means the same thing.
      let invocation_count = action.durable_task_invocation_count.unwrap_or(1).max(1);
      Some(DurableInvocation::new(stream, action.task_run_external_id.clone(), invocation_count))
  } else {
      None
  };
  let context = Context::new(action.clone(), inner.worker_id.clone(), inner.client.clone(), cancel, slot, durable)?;
  ```
  `Context::new`의 인자가 하나 늘고 `Inner.durable: Option<DurableInvocation>`이 생긴다. `Context::placeholder()`는 `None`을 넘긴다. **`Context`의 공개 표면은 바뀌지 않는다**(`pub(crate) fn durable(&self) -> Option<&DurableInvocation>` 하나만 는다).

- [ ] **`DurableContext`의 껍데기**(`src/durable/mod.rs`) — 이 태스크에서는 `Deref`와 `invocation_count`까지:
  ```rust
  /// The context a durable task's handler is given.
  ///
  /// Everything a [`Context`] can do, plus the durable operations below.
  /// Only [`TaskBuilder::durable_handler`](crate::TaskBuilder::durable_handler)
  /// can produce one, so an ordinary handler cannot reach them by accident.
  ///
  /// # Determinism
  ///
  /// A durable handler is re-run **from the top** every time its task is
  /// assigned again … (전문은 Task 7에서 마저 쓴다: 규칙 셋과 하지 말아야 할 것)
  #[derive(Clone, Debug)]
  pub struct DurableContext { /* context: Context, durable: Arc<DurableInvocation> */ }

  impl std::ops::Deref for DurableContext {
      type Target = Context;
      fn deref(&self) -> &Context { &self.context }
  }

  impl DurableContext {
      pub(crate) fn attach(context: Context) -> Result<Self, TaskError>;
      /// Which attempt at this task run is executing.
      ///
      /// `1` on the first, and one more each time the engine assigns the
      /// task again (after an eviction or a worker that went away). Useful
      /// in a log line; **never branch on it**, or the attempts stop
      /// matching each other.
      #[must_use]
      pub fn invocation_count(&self) -> i32 { self.durable.invocation_count }
  }
  ```
  `DurableInvocation`은 `pub(crate)`이고 `{ stream: DurableStream, task_id: String, invocation_count: i32, sending: tokio::sync::Mutex<()>, memos: std::sync::Mutex<HashMap<String, Vec<u8>>> }`을 들고 있다. `Debug`는 `Context`처럼 **얇게**(ids와 invocation_count만).

- [ ] `src/lib.rs`에 `mod durable;`과 `pub use durable::{DurableContext, DurableEvent};`(후자는 Task 4에서 생긴다 — 이 태스크에서는 `DurableContext`만).

- [ ] 검사 + `git add -A`.

---
### Task 4: durable 대기 — `sleep_for`·`wait_for_event`·`wait_for`·`wait_for_labeled` (합격 기준 3·4·6·7·8)

**왜:** 여기가 사용자가 실제로 쓰는 표면이다. 조건은 **P2의 `Condition`을 그대로 재사용**하되 매핑이 다르다(`Action::CREATE`, 부모 조건 금지, 작업 조건의 짝맞춤 규칙 없음 — 밀레스톤 `:534`). 완료 페이로드를 `DurableEvent`로 벗기는 규칙도 여기에 있다.

**Files**
- modify: `crates/hatchet-client/src/declare/condition.rs`, `src/durable/mod.rs`, `src/lib.rs`
- modify: `crates/hatchet-client/tests/durable.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트 — 조건 매핑**(`src/declare/condition.rs`의 `mod tests`):
  ```rust
  #[test]
  fn durable_conditions_are_create_conditions_without_parents() {
      let set = ConditionSet::from(Condition::sleep(Duration::from_secs(30)))
          .and(Condition::on_event("go"));
      let conditions = to_durable_proto("dev_", &set).expect("a valid durable wait");

      let sleep = &conditions.sleep_conditions[0];
      assert_eq!(sleep.sleep_for, "30000ms");
      let base = sleep.base.as_ref().unwrap();
      assert_eq!(base.readable_data_key, "sleep:30000ms");
      assert_eq!(base.action, v1::Action::Create as i32);

      let event = &conditions.user_event_conditions[0];
      assert_eq!(event.user_event_key, "dev_go");
      // The readable key is *not* namespaced — it is what comes back in the
      // result map, and the handler should recognise the key it asked for.
      assert_eq!(event.base.as_ref().unwrap().readable_data_key, "go");
  }

  #[test]
  fn a_parent_condition_cannot_be_waited_for_durably() {
      let reason = to_durable_proto("dev_", &ConditionSet::from(Condition::parent_by_name("fetch")))
          .expect_err("parents are not durable conditions");
      assert!(reason.contains("parent"), "{reason}");
  }

  #[test]
  fn a_durable_wait_needs_at_least_one_condition_and_unique_keys() {
      assert!(to_durable_proto("dev_", &ConditionSet::default()).is_err());
      let twice = ConditionSet::from(Condition::sleep(Duration::from_secs(5)))
          .and(Condition::sleep(Duration::from_secs(5)));
      let reason = to_durable_proto("dev_", &twice).expect_err("duplicate readable keys");
      assert!(reason.contains("readable_key"), "{reason}");
  }
  ```
  마지막 것이 중요하다: **완료 페이로드가 readable key로 색인되므로** 키가 겹치면 매칭 하나가 조용히 사라진다.

- [ ] **먼저 실패하는 테스트 — 합격 기준 3·4·6·7·8**(`tests/durable.rs`). 다섯 개를 한꺼번에 쓴다:
  ```rust
  #[tokio::test]
  async fn a_durable_sleep_sends_one_wait_for_and_stops_until_it_is_completed() {
      let engine = MockEngine::start().await;
      let (observed, mut observations) = mpsc::unbounded_channel();
      let task = TaskBuilder::<Value, Value>::new("sleeper").durable_handler(move |ctx, _| {
          let observed = observed.clone();
          async move {
              let _ = observed.send(Seen::Started(ctx.task_run_id().to_string()));
              ctx.sleep_for(Duration::from_secs(30)).await?;
              let _ = observed.send(Seen::Woke(ctx.task_run_id().to_string()));
              Ok(json!({}))
          }
      });
      let running = /* worker with `task`, spawned */;
      engine.wait_for_durable_streams(1).await;
      engine.push_action(start_action("run-1", &action_id_of(&task)));

      // The request: one wait_for, one sleep condition, our run's ids.
      let wait = within(next_wait_for(&engine)).await;
      assert_eq!(wait.durable_task_external_id, "run-1");
      assert_eq!(wait.invocation_count, 1);
      let conditions = wait.wait_for_conditions.expect("a durable wait has conditions");
      assert_eq!(conditions.sleep_conditions[0].sleep_for, "30000ms");
      assert!(conditions.user_event_conditions.is_empty());

      // The handler is parked: it started but has not woken.
      assert_eq!(within(observations.recv()).await, Some(Seen::Started("run-1".to_string())));
      assert!(observations.try_recv().is_err());

      // The ack alone does not wake it — the completion does.
      let reference = reference("run-1", 1, 0, 0);
      engine.complete_durable_entry(reference, br#"{"CREATE":{"sleep:30000ms":[{}]}}"#, false);
      assert_eq!(within(observations.recv()).await, Some(Seen::Woke("run-1".to_string())));
      within(wait_for_event(&engine, "run-1", StepActionEventType::StepEventTypeCompleted)).await;
      running.stop().await;
  }

  #[tokio::test]
  async fn waiting_for_an_event_namespaces_the_key_and_hands_back_its_payload() {
      // ctx.wait_for_event("go") with namespace `dev` →
      // user_event_conditions[0].user_event_key == "dev_go", readable key "go".
      // The completion carries {"CREATE":{"go":[{"by":"ops"}]}} and the
      // handler observes DurableEvent { key: "go", payload: {"by":"ops"} }.
  }

  #[tokio::test]
  async fn the_sdk_waits_on_the_ref_the_engine_chose_even_when_it_is_surprising() {
      // 합격 기준 6. The scripted rule hands out node ids 41 and 7 — in that
      // order — for two runs sharing one stream, and completes them in the
      // opposite order. Each handler wakes on its own completion: facts are
      // paired by task_run_id, never counted.
      engine.durable_respond(|request, replies| match request.message.as_ref()? {
          durable_task_request::Message::WaitFor(wait) => {
              let node_id = if wait.durable_task_external_id == "run-1" { 41 } else { 7 };
              Some(wait_for_ack(DurableEventLogEntryRef {
                  durable_task_external_id: wait.durable_task_external_id.clone(),
                  invocation_count: wait.invocation_count,
                  branch_id: 3,
                  node_id,
              }))
          }
          other => replies.default_reply(&DurableTaskRequest { message: Some(other.clone()) }),
      });
      // …complete run-2's ref first, then run-1's; both handlers finish, and
      // neither woke before its own completion.
  }

  #[tokio::test]
  async fn a_nondeterminism_error_fails_the_run_without_a_retry() {
      // 합격 기준 7. The rule answers wait_for with
      // error{error_type: NONDETERMINISM}; the run is reported FAILED with
      // should_not_retry == Some(true) and the message names the node.
      let failed = within(next_event(&engine, StepActionEventType::StepEventTypeFailed)).await;
      assert_eq!(failed.should_not_retry, Some(true));
      assert!(failed.event_payload.contains("diverged"), "{failed:?}");
  }

  #[tokio::test]
  async fn a_server_evict_stops_the_handler_and_reports_nothing() {
      // 합격 기준 8. While the handler is parked on a durable wait, the
      // engine evicts the invocation. The handler stops (observed), and no
      // COMPLETED or FAILED event is sent for that run — the control is a
      // second run in the same window that *does* report COMPLETED, so
      // "nothing was reported" is not just "nothing happened yet".
      engine.server_evict("run-1", 1, "stalled");
      within(wait_for_event(&engine, "run-2", StepActionEventType::StepEventTypeCompleted)).await;
      assert!(!reported(&engine, "run-1", StepActionEventType::StepEventTypeCompleted));
      assert!(!reported(&engine, "run-1", StepActionEventType::StepEventTypeFailed));
  }
  ```

- [ ] **`to_durable_proto`를 더한다**(`src/declare/condition.rs`). `to_proto`의 이웃이고, 그 함수의 모양을 따르되 **세 가지가 다르다**:
  ```rust
  /// The conditions of one durable wait.
  ///
  /// Three things differ from [`to_proto`], which maps a *task's* gates:
  ///
  /// * every condition is a `CREATE` condition — a durable wait is not a
  ///   gate on queueing, it is a point the handler is standing on
  ///   (`pkg/worker/context.go:1186`);
  /// * a parent condition cannot be expressed
  ///   (`DurableEventListenerConditions` has no parent field —
  ///   `api-contracts/v1/shared/condition.proto:46-49`), so it is rejected
  ///   with an explanation rather than dropped;
  /// * the pairing rule `validate` enforces for task conditions (a sleep or
  ///   event on `skip_if`/`cancel_if` needs one on `wait_for`) does not
  ///   apply: there is only one gate here.
  ///
  /// The readable key still has to be unique, and for a stronger reason
  /// than on a task: the engine indexes the wait's result by it, so two
  /// conditions sharing a key would lose one of the matches.
  pub(crate) fn to_durable_proto(
      namespace: &str,
      conditions: &ConditionSet,
  ) -> Result<v1::DurableEventListenerConditions, String>;
  ```
  or-group id는 `to_proto`와 같은 방식으로 그룹마다 하나씩 만든다.

- [ ] **대기 메서드 넷을 더한다**(`src/durable/mod.rs`):
  ```rust
  impl DurableContext {
      /// Waits `duration` on the engine, not on this worker.
      ///
      /// The wait survives a worker that dies: the task is assigned again
      /// and the handler re-runs, with this sleep answered as soon as it is
      /// reached — the remaining time is not restarted.
      ///
      /// Sleeps under a second are not dependable (…P2 관찰 문장…). Prefer a
      /// few seconds or more.
      pub async fn sleep_for(&self, duration: Duration) -> Result<(), TaskError>;

      /// Waits until `at`, using [`now`](Self::now) as the clock so the
      /// same attempt and its replays agree on how long is left.
      pub async fn sleep_until(&self, at: SystemTime) -> Result<(), TaskError>;

      /// Waits for an event pushed under `key`, namespaced exactly as
      /// [`EventsClient::push`](crate::EventsClient::push) namespaces it.
      pub async fn wait_for_event(&self, key: &str) -> Result<DurableEvent, TaskError>;

      /// Waits for `conditions` — a sleep, an event, or any `any_of` of
      /// them. Every condition must be satisfied; the matches come back in
      /// readable-key order.
      pub async fn wait_for(&self, conditions: impl Into<ConditionSet>) -> Result<Vec<DurableEvent>, TaskError>;

      /// [`wait_for`](Self::wait_for) with a label the dashboard shows
      /// beside the wait, e.g. `"Waiting for payment confirmation"`.
      ///
      /// The label is a Python-SDK feature; the official Go SDK always
      /// sends an empty one (`pkg/worker/context.go:1207`).
      pub async fn wait_for_labeled(&self, label: &str, conditions: impl Into<ConditionSet>) -> Result<Vec<DurableEvent>, TaskError>;
  }

  /// One condition that was satisfied, and what satisfied it.
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub struct DurableEvent {
      /// The condition's readable key: the event key as asked for (before
      /// namespacing), or `sleep:<n>ms` for a sleep.
      pub key: String,
      /// What the engine recorded for that match. (**Task 0 결론 (c)** 가
      /// 이 문장을 정한다: 값이 오면 "the event's payload", 오지 않으면
      /// "an empty object — the engine does not hand the event's payload to
      /// the worker, the same as for task conditions".)
      pub payload: Value,
  }
  ```
  공통 경로는 **한 함수**다:
  ```rust
  async fn wait(&self, conditions: ConditionSet, label: Option<&str>) -> Result<Vec<DurableEvent>, TaskError> {
      let namespace = /* client's namespace, or a plain error when detached */;
      let conditions = to_durable_proto(namespace, &conditions).map_err(TaskError::non_retryable)?;
      // One durable request at a time per invocation: the engine's ack
      // carries only `(task, invocation)` to route by, so two in flight
      // would race for one slot — and their node ids would be handed out in
      // whichever order won, which the next attempt could not repeat.
      let payload = {
          let _sending = self.durable.sending.lock().await;
          self.durable.stream.wait_for(/* task_id, invocation_count, conditions, label */).await
      }.map_err(task_error)?;
      Ok(matches(&payload))
  }
  ```
  **주의:** 위 블록은 ack까지가 아니라 **완료까지** 락을 쥐면 안 된다 — 그러면 동시 대기가 불가능해진다. `DurableStream::wait_for`를 **둘로 쪼개** `send_wait(..) -> Ack`(락 안)과 `wait_for_entry(ref)`(락 밖)로 부른다. Task 2의 표면에 둘 다 있다.

- [ ] **완료 페이로드를 벗기는 함수**(같은 파일, 순수 함수 + 단위 테스트):
  ```rust
  /// The matches in one completed durable wait.
  ///
  /// The engine answers with `{"<Action>": {"<readable key>": [payload, …]}}`
  /// — the outer key is the condition action (`CREATE`), which the SDK does
  /// not need. Anything that does not have that shape is handed back whole
  /// under an empty key rather than dropped: a newer engine that changes the
  /// wrapping must not silently lose the handler's answer.
  fn matches(payload: &[u8]) -> Vec<DurableEvent>;
  ```
  단위 테스트: 정상 모양, 매칭 여럿(키 순 정렬), 빈 객체, 모양이 다른 JSON, JSON이 아닌 바이트.

- [ ] 검사 + `git add -A`.

---
### Task 5: `memo`·`now`·`sleep_until`과 "재생은 엔진이 한다" (합격 기준 5)

**왜:** 재실행에서 **다시 하면 안 되는 일**(결제, 난수, 시계 읽기)을 붙들어 두는 것이 `memo`다. 그리고 이 태스크가 P6에서 가장 오해하기 쉬운 문장을 **테스트로 못 박는다**: **SDK는 아무것도 건너뛰지 않는다.** 핸들러는 재실행마다 처음부터 전부 돌고, 이미 끝난 지점은 **엔진이 즉시 답해서** 그냥 지나가진다. `memo_ack{already_existed}`와 곧바로 오는 `entry_completed`가 그 장치의 전부다.

**Files**
- modify: `crates/hatchet-client/src/durable/mod.rs`, `src/durable/stream.rs`(필요하면 `memo`/`complete_memo` 다듬기)
- modify: `crates/hatchet-client/tests/durable.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트 — 합격 기준 5와 재생**(`tests/durable.rs`):
  ```rust
  #[tokio::test]
  async fn a_memo_the_engine_already_has_is_not_computed_again() {
      let engine = MockEngine::start().await;
      let calls = Arc::new(AtomicUsize::new(0));
      let task = {
          let calls = Arc::clone(&calls);
          TaskBuilder::<Value, Value>::new("charger").durable_handler(move |ctx, _| {
              let calls = Arc::clone(&calls);
              async move {
                  let amount: u32 = ctx
                      .memo("charge", || async {
                          calls.fetch_add(1, Ordering::SeqCst);
                          Ok(41)
                      })
                      .await?;
                  Ok(json!({ "amount": amount }))
              }
          })
      };
      // The engine has it already, and hands the recorded value back.
      engine.durable_respond(|request, replies| match request.message.as_ref()? {
          durable_task_request::Message::Memo(memo) => Some(memo_ack(
              replies.next_ref(&memo.durable_task_external_id, memo.invocation_count),
              true,
              Some(b"42".to_vec()),
          )),
          other => replies.default_reply(/* … */),
      });
      /* run it */
      let completed = within(next_event(&engine, StepActionEventType::StepEventTypeCompleted)).await;
      assert_eq!(completed.event_payload, r#"{"amount":42}"#);
      assert_eq!(calls.load(Ordering::SeqCst), 0, "the closure must not run");

      // The key goes out as the user wrote it — bytes, not a hash.
      let memo = within(next_memo(&engine)).await;
      assert_eq!(memo.key, b"charge".to_vec());
      assert!(memo.payload.is_none(), "a lookup carries no payload");
      // …and nothing was stored back, because nothing was computed.
      assert!(!engine.durable_requests().iter().any(|r| matches!(
          r.message, Some(durable_task_request::Message::CompleteMemo(_))
      )));
  }

  #[tokio::test]
  async fn a_memo_the_engine_does_not_have_is_computed_once_and_stored() {
      // already_existed: false → the closure runs, and `complete_memo`
      // carries the same ref the ack gave and the serialized value.
      let stored = within(next_complete_memo(&engine)).await;
      assert_eq!(stored.r#ref, Some(reference("run-1", 1, 0, 0)));
      assert_eq!(stored.memo_key, b"charge".to_vec());
      assert_eq!(stored.payload, b"41".to_vec());
      assert_eq!(calls.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn the_same_memo_key_twice_in_one_run_asks_the_engine_once() {
      // The in-process cache (`pkg/worker/context.go:1271-1279`): a second
      // `ctx.memo("charge", ..)` in the same invocation must not make a
      // second log entry, or the next attempt could not repeat the sequence.
      assert_eq!(memo_requests(&engine).len(), 1);
  }

  #[tokio::test]
  async fn a_replayed_handler_runs_from_the_top_and_is_answered_at_once() {
      // The whole of "the SDK skips nothing", on the mock. The engine plays
      // an invocation 2 whose log is already full: the memo comes back
      // filled in and the sleep is completed the moment it is acked. The
      // handler observes that it passed *every* step (Started, Memo, Woke)
      // and the run completes — with no closure call and no wall-clock wait.
      engine.durable_respond(|request, replies| match request.message.as_ref()? {
          durable_task_request::Message::Memo(memo) => Some(memo_ack(
              replies.next_ref(&memo.durable_task_external_id, memo.invocation_count),
              true,
              Some(br#""from the first attempt""#.to_vec()),
          )),
          durable_task_request::Message::WaitFor(wait) => {
              // Ack and completion in one breath, as an engine replaying a
              // finished entry does.
              let reference = replies.next_ref(&wait.durable_task_external_id, wait.invocation_count);
              engine_handle.complete_durable_entry(reference.clone(), br#"{"CREATE":{"sleep:30000ms":[{}]}}"#, false);
              Some(wait_for_ack(reference))
          }
          other => replies.default_reply(/* … */),
      });
      engine.push_action(AssignedAction {
          durable_task_invocation_count: Some(2),
          ..start_action("run-1", &action_id)
      });
      assert_eq!(within(observations.recv()).await, Some(Seen::Started(2)));
      assert_eq!(within(observations.recv()).await, Some(Seen::Memo("from the first attempt".into())));
      assert_eq!(within(observations.recv()).await, Some(Seen::Woke));
      within(wait_for_event(&engine, "run-1", StepActionEventType::StepEventTypeCompleted)).await;
  }
  ```
  마지막 테스트의 규칙에서 `complete_durable_entry`를 부르려면 규칙 클로저가 엔진을 잡아야 한다 — `MockEngine`은 `Clone`이 아니므로 **완료를 미리 큐에 넣는 방식**을 쓴다: 규칙은 `wait_for_ack`만 돌려주고, 테스트 쪽 태스크가 `next_wait_for(&engine)`를 본 즉시 `complete_durable_entry`를 부른다(같은 효과, 소유권 문제 없음). 계획은 **후자**를 쓴다.

- [ ] **`memo`·`now`·`sleep_until`을 더한다**(`src/durable/mod.rs`):
  ```rust
  impl DurableContext {
      /// Computes a value once per task run, however often the handler is
      /// re-run.
      ///
      /// The engine is asked about `key` first. If it has a value recorded,
      /// that value comes back and **`f` is not called**; otherwise `f`
      /// runs and its result is recorded for the attempts that follow.
      /// Asking for the same key twice in one attempt is answered from
      /// memory, so it makes one log entry, not two.
      ///
      /// This is where anything that cannot be repeated belongs: charging a
      /// card, drawing a random number, reading the clock (see
      /// [`now`](Self::now)), calling an API that is not idempotent. Note
      /// that a value is recorded **per task run**, not per workflow: two
      /// tasks cannot share a memo.
      ///
      /// The key is sent as bytes exactly as written (the official Go SDK
      /// does the same; Python hashes the arguments instead), and must be
      /// unique within the task.
      ///
      /// ```
      /// # use hatchet_client::TaskBuilder;
      /// # use serde_json::Value;
      /// let charge = TaskBuilder::<Value, Value>::new("charge")
      ///     .durable_handler(|ctx, _input| async move {
      ///         let receipt: String = ctx
      ///             .memo("charge-the-card", || async { Ok("receipt-1".to_string()) })
      ///             .await?;
      ///         Ok(Value::String(receipt))
      ///     });
      /// # let _ = charge;
      /// ```
      pub async fn memo<T, F, Fut>(&self, key: &str, f: F) -> Result<T, TaskError>
      where
          T: Serialize + DeserializeOwned,
          F: FnOnce() -> Fut,
          Fut: Future<Output = Result<T, TaskError>>;

      /// The current time, fixed for this task run.
      ///
      /// A replayed attempt gets the time the **first** attempt read, so a
      /// deadline computed from it does not move. Memoised under the key
      /// `__now__` (the official Go SDK's key), which is therefore reserved.
      pub async fn now(&self) -> Result<SystemTime, TaskError>;
  }
  ```
  `memo`의 몸통(순서가 곧 계약이다):
  ```rust
  // 1. This attempt's own cache: one log entry per key, however many calls.
  if let Some(cached) = self.durable.cached(key) { return decode(cached); }
  // 2. Ask the engine. One durable request at a time per invocation.
  let ack = { let _sending = self.durable.sending.lock().await;
              self.durable.stream.memo(task_id, invocation_count, key).await }.map_err(task_error)?;
  // 3. The engine already has it: nothing is computed, and the closure is
  //    dropped un-called.
  if let Some(recorded) = ack.existing { self.durable.remember(key, &recorded); return decode(&recorded); }
  // 4. It does not: compute, record locally, and tell the engine. The
  //    notification is fire-and-forget in both official SDKs — a failure to
  //    store it costs a recomputation on the next attempt, not correctness.
  let value = f().await?;
  let payload = serde_json::to_vec(&value)...;
  self.durable.remember(key, &payload);
  self.durable.stream.complete_memo(ack.reference, key, payload);
  Ok(value)
  ```
  **memo 노드의 완료는 기다리지 않는다**(Task 0 결론 (b)): 온다면 `DurableStream`의 미청구 버퍼가 받아 만료시킨다.
  `now`는 `memo("__now__", || async { Ok(SystemTime::now()) })`이고, 직렬화는 **`serde` 기본**(`SystemTime`은 `{secs_since_epoch, nanos_since_epoch}`로 직렬화된다)을 쓴다 — 다른 SDK와 값을 주고받는 자리가 아니므로 호환성 부담이 없다. rustdoc에 그 사실을 한 줄 적는다.
  `sleep_until(at)`는 `let now = self.now().await?;` → 남은 시간이 0 이하이면 **아무것도 보내지 않고 `Ok(())`**(Go와 같다, `pkg/worker/context.go:1352-1362`) → 아니면 `sleep_for(남은 시간)`. **분기가 memo된 값에만 의존하므로 재실행에서 같은 길을 간다** — 그 문장을 rustdoc에 적는다.

- [ ] 검사 + `git add -A`.

---
### Task 6: 통합 테스트 — 합격 기준 9·10·11 (**Docker 필요**)

**왜:** 목은 "SDK가 무엇을 보내는가"만 증명한다. **엔진이 정말 재워 주고, 깨워 주고, 로그를 재생해 주는가**는 실제 엔진에서만 알 수 있다 — 그리고 P1–P5에서 반복된 교훈이 **수용 ≠ 동작**이다.

**Files**
- modify: `crates/hatchet-integration-tests/tests/engine.rs`, `…/tests/engine/harness.rs`
- create: `crates/hatchet-integration-tests/tests/engine/durable.rs`

- [ ] 디스크를 본다(`df -h /`). **엔진 이미지 둘을 다 받아야 한다.**

- [ ] **하네스에 "거칠게 죽이기"를 더한다**(`harness.rs`, `Running`에):
  ```rust
  /// Drops the worker where it stands: no shutdown, no drain, no
  /// `Unsubscribe` — the engine finds out the way it finds out about a
  /// process that was killed.
  ///
  /// What criterion 11 needs: a graceful [`stop`](Self::stop) would wait for
  /// the durable run to finish, which is the opposite of the test.
  pub fn abort(self) {
      self.task.abort();
  }
  ```

- [ ] **`durable.rs`를 만든다.** 머리말은 `run_control.rs`의 네 줄을 잇고, 공통 헬퍼(관찰 채널, 워커 하나 띄우기)를 먼저 둔다. 아래에 나오는 `START_LIMIT`·`RESTART_LIMIT`·`REASSIGN_LIMIT`는 **이 파일의 지역 상수**다(하네스의 `START_LIMIT`은 `pub`이 아니다 — `harness.rs:70`). `REASSIGN_LIMIT`은 **Task 0 결론 (f)** 가 잰 재배정 시간의 3배 이상으로 잡는다. **합격 기준 9**(두 버전):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn a_durable_sleep_finishes_and_survives_a_worker_restart() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("durable_sleep");
      let client = engine.client(&namespace);
      let (observed, mut observations) = mpsc::unbounded_channel();

      // Six seconds, not one: a one-second sleep condition was observed
      // never firing on either engine (P2).
      let sleeper = TaskBuilder::<Value, Value>::new("sleeper").durable_handler(move |ctx, _| {
          let observed = observed.clone();
          async move {
              let _ = observed.send(Seen::Started(ctx.task_run_id().to_string(), ctx.invocation_count()));
              ctx.sleep_for(Duration::from_secs(6)).await?;
              let _ = observed.send(Seen::Woke(ctx.task_run_id().to_string(), ctx.invocation_count()));
              Ok(json!({"slept": true}))
          }
      });

      let first = harness::spawn(client.worker("durable-a").register(&sleeper).build().await.unwrap());
      let triggered = Instant::now();
      let handle = sleeper.run_no_wait(&client, &json!({}), RunOpts::default()).await.unwrap();
      let Seen::Started(task_run_id, invocation) =
          harness::within_for("the durable task starts", START_LIMIT, observations.recv()).await.unwrap()
      else { panic!("…") };
      assert_eq!(invocation, 1);

      // Restart the worker *while it is waiting*: the wait lives in the
      // engine's log, not in this process.
      first.stop().await;
      let second = harness::spawn(client.worker("durable-b").register(&sleeper).build().await.unwrap());

      let output: Value = harness::within_for("the durable run finishes", RESTART_LIMIT, handle.result()).await.unwrap();
      assert_eq!(output, json!({"slept": true}));
      // The lower bound is measured from the trigger, as P2 established.
      assert!(triggered.elapsed() >= Duration::from_secs(6), "{:?}", triggered.elapsed());
      // Whatever woke it, it was the same task run.
      let woke = drain(&mut observations).into_iter().find(|seen| matches!(seen, Seen::Woke(id, _) if *id == task_run_id));
      assert!(woke.is_some(), "the handler that woke was this run's");
      second.stop().await;
  }
  ```
  **주의:** `first.stop()`은 정상 종료라 **진행 중인 실행을 기다린다** — durable 대기 중인 핸들러는 `shutdown_grace` 동안 안 끝난다. 그래서 이 테스트는 **`ask_to_stop` + `abort`**로 워커를 내리거나(대기 중 핸들러를 기다리지 않는다) `shutdown_grace(Duration::from_secs(1))`로 워커를 짓는다. 구현자는 **후자**를 쓴다(정상 경로를 쓰면서도 빨리 내려온다). 이것은 밀레스톤 기준 9의 "대기 중 워커를 재시작해도 완료된다"를 정확히 그대로 시험한다.

- [ ] **합격 기준 10**(두 버전): 이벤트 대기. 결론 (c)가 페이로드를 준다고 말하면 값까지 단언하고, 아니면 **관찰을 고정**한다:
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn a_durable_task_waits_for_an_event_and_is_released_by_it() {
      // …handler: ctx.wait_for_event("approve") → observe DurableEvent…
      // The control that makes "it was waiting" a fact rather than a guess:
      // nothing is observed for five seconds after the start, and the run
      // finishes within seconds of the push.
      harness::within_for("the durable task parks", Duration::from_secs(5), async {
          assert!(observations.try_recv().is_err());
      }).await;
      let pushed = Instant::now();
      client.events().push("approve", &json!({"by": "ops"})).await.unwrap();
      let event = /* observed DurableEvent */;
      assert_eq!(event.key, "approve");
      // Task 0 결론 (c) == payloads come back:
      assert_eq!(event.payload, json!({"by": "ops"}));
      // Task 0 결론 (c) == they do not: assert the observation instead, and
      // say so in a comment that names the conclusion and the carryover.
      assert!(pushed.elapsed() < Duration::from_secs(30));
  }
  ```

- [ ] **합격 기준 11**(v0.107.0만, 게이트와 함께): 재생.
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn a_killed_worker_replays_without_redoing_what_is_done() {
      let engine = harness::engine().await;
      if harness::requested_version() != "v0.107.0" {
          // A version-only test with no gate is not a pass (전 단계 공통
          // 규칙). The gate here is the observation that this engine's
          // re-assignment of a durable task after a worker dies was only
          // measured on v0.107.0 — Task 0 결론 (f).
          eprintln!("skipping the durable replay test on {}", engine.version());
          return;
      }
      // The handler records three things, in order, every time it runs:
      //   Started(invocation)  — always
      //   Memo(value)          — the memoised value it was given
      //   Woke                 — the long sleep is behind it
      // and `computed` counts how often the memo closure actually ran.
      // 20 s of sleep, so "the replay did not sleep again" is a margin of
      // seconds, not milliseconds.
      let first = harness::spawn(/* worker A */);
      let handle = /* trigger */;
      let Seen::Started(1) = /* observe */ else { panic!() };
      let Seen::Memo(first_value) = /* observe */ else { panic!() };
      // Killed where it stands, in the middle of the 20-second sleep.
      first.abort();

      let restarted = Instant::now();
      let second = harness::spawn(/* worker B, same task */);
      // The engine notices the worker is gone and assigns the task again —
      // Task 0 결론 (f) sized this budget.
      let Seen::Started(2) = harness::within_for("the durable task is assigned again", REASSIGN_LIMIT, observations.recv()).await.unwrap() else { panic!() };
      let Seen::Memo(second_value) = /* observe */ else { panic!() };

      // The proof, and it is not a timing one: the replay was handed the
      // value the first attempt computed.
      assert_eq!(second_value, first_value);
      assert_eq!(computed.load(Ordering::SeqCst), 1, "the memo closure ran once across both attempts");

      // …and the finished sleep was answered rather than slept again.
      let woke_at = /* observe Woke */;
      assert!(woke_at.duration_since(restarted) < Duration::from_secs(20), "…");
      let output: Value = harness::within_for("the replayed run finishes", RESTART_LIMIT, handle.result()).await.unwrap();
      assert_eq!(output["value"], first_value);
      second.stop().await;
  }
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 `#[path = "engine/durable.rs"] mod durable;`(알파벳 순서, `declaration` 뒤).

- [ ] 두 버전을 백그라운드로 돌리고 로그를 본다:
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4 > /tmp/p6-it-107.log 2>&1' &
  bash -c 'HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4 > /tmp/p6-it-80.log 2>&1' &
  ```
  **비결정적으로 실패하면 테스트를 느슨하게 만들지 말고 원인을 찾는다** — 관찰이 모자라면 관찰을 더한다.

- [ ] 검사 + `git add -A`.

---
### Task 7: 문서, 예제, Sacho, 이월, 밀레스톤 (합격 기준 12)

**Files**
- modify: `crates/hatchet-client/src/durable/mod.rs`(rustdoc 마무리), `src/lib.rs`, `src/declare/task.rs`
- create: `crates/hatchet-client/examples/durable_approval.rs`
- modify: `crates/hatchet-client/examples/README.md`, `README.md`, `crates/hatchet-client/README.md`
- create: `changes.d/hatchet-client/*.md`
- modify: `docs/plans/carryover.md`, `docs/2026-09-22-hatchet-rs-post-mvp.md`

- [ ] **`DurableContext`의 「Determinism」 절을 마저 쓴다** — 이 단계에서 사용자가 가장 다치기 쉬운 자리다. 관찰과 규칙만 적는다:
  ```text
  A durable handler runs from the top on every attempt. The engine keeps a
  log of the durable operations the last attempt reached, matches this
  attempt's against it **by position**, and answers the ones it has already
  recorded at once. Three rules follow:
  * Reach the same durable operations, in the same order, every time. The
    engine answers anything else with `Error::Nondeterminism`, and the run
    fails without a retry.
  * Do not race a durable wait against `tokio::time::timeout` or a
    `select!` branch that can win. The request is already on its way when
    the future is dropped, and the next attempt would take a different
    path. Express the timeout as a condition instead:
    `ctx.wait_for(any_of([Condition::on_event("approved"), Condition::sleep(an_hour)]))`.
  * Put anything that cannot be repeated behind `memo` (or `now` for the
    clock): a random number, a charge, a live lookup. Everything else —
    logging, computing, calling something idempotent — simply happens again.
  Durable operations on one context are sent one at a time; awaiting two
  waits concurrently is allowed, but **start them in a fixed order**.
  ```
  `TaskBuilder::durable_handler`·`sleep_for`·`wait_for_event`·`memo`의 예제가 **컴파일되는지** 확인한다(`cargo test --doc -p hatchet-client`).

- [ ] **`examples/durable_approval.rs`** — 승인 흐름 하나로 세 기능을 다 보여 준다(**v0.107.0에서 실제로 돌려 보고** 마지막 줄을 `examples/README.md`에 적는다):
  ```rust
  //! A durable approval: the task memoises its quote, waits up to an hour
  //! for an `approved` event, and says what happened. Kill the worker while
  //! it waits and start it again — the run picks up where the engine left
  //! it, without quoting twice.
  //!
  //! ```sh
  //! HATCHET_CLIENT_TOKEN=… cargo run -p hatchet-client --example durable_approval
  //! ```
  ```
  본문은 `Condition::on_event("approved")`와 `Condition::sleep(Duration::from_secs(3600))`을 `any_of`로 묶은 `wait_for`를 쓰고, 어느 쪽이 풀었는지 `DurableEvent::key`로 가른다 — **`select!`로 시간 제한을 걸면 안 된다**는 규칙이 예제로 드러난다.

- [ ] **README 둘**: "Supported scope"에 durable 행(또는 Task context 행에 한 절) 추가; "Not yet supported / roadmap"의 `README.md:178`을 **"Batch tasks."** 로 줄인다(durable만 지운다); "Intentional design differences"에 **여덟 번째**로 `wait_for_labeled`의 label(Go에 없고 Python에 있다)을 더하고 머리 문장의 수(`:196`의 "Seven")를 고친다; "Known limitations"에 결정성 규칙 한 줄과 **Task 0 결론 (c)**(이벤트 페이로드) 한 줄.

- [ ] **Sacho 조각.** 사용자에게 보이는 변화마다 하나씩. 깨는 변경은 없다:
  ```sh
  sacho add --section hatchet-client durable-tasks           # durable_handler / DurableContext / durable_slots
  sacho add --section hatchet-client durable-waits-and-memo  # sleep_for / wait_for_event / wait_for / memo / now
  sacho add --section hatchet-client nondeterminism-error    # Error::Nondeterminism (비-재시도 실패), #[non_exhaustive]
  sacho fmt && sacho check
  ```

- [ ] **이월 정리**(`docs/plans/carryover.md`):
  - **지운다:** `/v1.V1Dispatcher/…` 경로 테스트 항목(Task 1이 닫았다), P5가 남긴 "P6이 같은 구독을 쓰는지 볼 것"(durable 스트림은 별개 RPC라는 것을 Task 0·2가 확인했다 — 결과를 한 문장으로 남기고 항목은 지운다).
  - **고친다:** P2의 "이벤트 페이로드를 워커에 전달하지 않는다" 항목에 **durable 대기는 어떠했는지**(Task 0 결론 (c))를 한 문장 더한다.
  - **더한다(P6 이후):** 결론 (a)·(b)·(d)·(f)·(h)·(i)에서 `미실측`으로 남은 칸, `branch_id`를 SDK가 만들지 못한다는 것(`BranchDurableTask`는 P7에서 본다), `DurableStream`이 Fatal에서 대기를 전부 실패시키는 정책을 실제 엔진에서 재확인할 것, durable 슬롯 기본 1000의 의미(P7의 eviction 테스트는 `durable_slots(1)`이 필요하다).
- [ ] **밀레스톤 문서를 갱신한다.** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 P6 절 제목을 `## P6. durable 작업 (코어) — … — **완료 (YYYY-MM-DD)**`로 바꾸고, 바로 아래에 인용 문단으로 **계획과 달라진 점**을 적는다(최소한: 노드 id를 서버가 매긴다는 것과 그래서 카운터가 없다는 것, invocation당 요청 직렬화, durable 메서드가 `TaskError`를 돌려준다는 것, `wait_for`가 `Vec<DurableEvent>`인 것, `worker_status`의 주기, 재연결 때 ack만 실패시키는 것, `slot_config` 계산, 스트림을 `run`에서 여는 것, Task 0이 실측한 결론 (a)–(i)의 요지). `:6`의 상태 줄에 "**P6 완료**"를 더하고, 대응표 1번(`:891`)·4번(`:894`)·26번(`:915`)의 비고를 결과로 갱신한다.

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

## P6 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** 단위: `durable_handler`로 만든 작업의 `CreateTaskOpts`에 `is_durable: true`·`slot_requests {"durable": 1}`이고 평범한 작업은 그대로다. 워커의 `Register.slot_config`가 durable만 등록하면 `{"durable": 1000}`, 섞여 있으면 `{"default": N, "durable": M}`이다. `durable_slots(0)`은 엔진에 말 걸기 전에 거부된다.
- [ ] **기준 2** 목 서버: 워커가 `DurableTask` 스트림을 열고 **첫 메시지가 `register_worker{worker_id}`**다. 스트림을 끊으면 재연결하고 **다시** `register_worker`를 보낸다(`wait_for_calls("DurableTask", 2)`로 센다).
- [ ] **기준 3** 목 서버: `ctx.sleep_for(30s)` → `wait_for{invocation_count, durable_task_external_id, sleep_conditions:[{sleep_for:"30000ms"}]}` 하나가 나가고, **`wait_for_ack`만으로는 핸들러가 움직이지 않으며**, `entry_completed`를 받으면 이어 간다.
- [ ] **기준 4** 목 서버: `ctx.wait_for_event("go")`(네임스페이스 `dev`) → `user_event_conditions[0].user_event_key == "dev_go"`이고 `readable_data_key == "go"`이며, 완료 페이로드에서 꺼낸 `DurableEvent::key`가 `"go"`다.
- [ ] **기준 5** 목 서버: `memo("k", f)` → `memo{key: b"k", payload: None}`이 나가고, `memo_ack{memo_already_existed: true, memo_result_payload: Some(p)}`가 오면 **`f`를 부르지 않고** `p`를 역직렬화해 돌려준다. 없다고 하면 `f`를 한 번 부르고 `complete_memo`로 저장하며, 같은 키를 다시 물어도 **와이어에는 한 번만** 나간다.
- [ ] **기준 6**(「Corrections」 20번대로 고쳐 읽는다) 목 서버: **SDK는 `node_id`·`branch_id`를 만들지 않는다.** 목이 41·7 같은 뜻밖의 ref를 주어도 그 ref로 대기하고 그 ref의 완료로만 깨어나며, 한 스트림을 공유하는 durable 실행 둘이 **서로의 완료를 가져가지 않는다**(사실은 `task_run_id`로 짝지어 증명한다).
- [ ] **기준 7** 목 서버: `error{error_type: NONDETERMINISM}` → 핸들러가 실패하고, 작업은 **`should_not_retry: Some(true)`로 FAILED** 보고되며 메시지가 `node_id`·`invocation_count`를 담는다.
- [ ] **기준 8** 목 서버: `server_evict` → 그 invocation의 핸들러가 멈추고 **COMPLETED도 FAILED도 보내지 않는다**. 같은 창에서 다른 실행이 COMPLETED를 보내는 대조군이 있다.
- [ ] **기준 9** 통합(**v0.80.0·v0.107.0 둘 다**): durable 작업이 `sleep_for(6s)` 뒤 완료하고, **대기 중 워커를 재시작해도** 완료한다. 하한은 트리거 시각 기준으로 잰다.
- [ ] **기준 10** 통합(**v0.80.0·v0.107.0 둘 다**): `wait_for_event("approve")`에서 멈췄다가 `events().push("approve", ..)` 뒤 완료한다. 페이로드가 오는지는 **Task 0 결론 (c)**대로 단언하거나 관찰로 고정하고, 어느 쪽이든 rustdoc·README·carryover가 같은 말을 한다.
- [ ] **기준 11** 통합(**v0.107.0**): 대기 중 워커를 거칠게 죽였다가 다시 띄우면 **처음부터 재실행되지만** memo 클로저는 두 시도를 통틀어 **한 번만** 돌고(값이 같다), 끝난 sleep은 다시 기다리지 않는다. v0.80.0에서는 **건너뛰는 이유가 코드에 적혀 있다**(게이트 없는 버전 전용 테스트를 남기지 않는다).
- [ ] **기준 12** `examples/durable_approval.rs`가 있고 **실제로 돌려 본 마지막 줄**이 `examples/README.md`에 적혀 있으며, 예제가 시간 제한을 `select!`가 아니라 **조건으로** 거는 모양을 보여 준다. `cargo build -p hatchet-client --examples --locked` 통과.
- [ ] **함정 확인** 새 의존성이 없다(`git diff`에 `Cargo.toml`·`Cargo.lock` 변경이 없다). 비-durable 핸들러에서는 `DurableContext`를 **만들 수 없다**(`DurableContext::attach`가 `pub(crate)`이고 부르는 곳이 하나다). 스파이크 파일과 `tests/engine.rs`의 그 모듈 선언이 지워졌다. README 로드맵에서 durable이 **사라지고 batch는 남았다**(`grep -n -i durable README.md`).
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] 두 버전의 통합 테스트 **전체**가 통과: `HATCHET_LITE_VERSION=v0.107.0 …`와 `HATCHET_LITE_VERSION=v0.80.0 … -- --ignored --test-threads=4`.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked` 경고 없음.
- [ ] Sacho: 조각 셋이 있고 깨는 변경이 없다는 것이 적혀 있다. `sacho check` 통과.
- [ ] Task 0 결과 절의 표가 **두 버전 모두** 채워져 있고, `미실측`으로 남은 칸은 carryover에 이유와 함께 올라가 있다. 결론 (a)–(i)가 전부 채워져 있고, 뒤 태스크가 그 결론과 어긋나게 구현되어 있지 않다.
- [ ] 구현자가 커밋하지 않았다(`git log`의 HEAD가 `d3864d7` 그대로이고, 변경은 인덱스/작업 트리에만 있다).
