# P7 durable 확장 — 결정적 하위 실행(`trigger_runs`), 워커 쪽 eviction 정책, `RestoreEvictedTask` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** durable 핸들러가 **하위 실행을 결정적으로 띄우고**(`DurableContext::spawn`/`spawn_many` → `trigger_runs`) 그 결과를 **durable 이벤트 로그로** 기다린다(`entry_completed`, 실행 리스너가 아니다 — 그래야 재실행에서 재생된다). 그리고 **대기 중인 durable 실행이 워커의 durable 슬롯을 물고 있지 않도록** 워커가 스스로 `evict_invocation`을 보내고 `eviction_ack` 뒤 그 실행을 취소해 슬롯을 비운다(TTL·용량 압박·우선순위 규칙은 Go SDK의 것을 **동작만** 따른다).

**Architecture:** 새 RPC는 하나도 없다. P6이 연 `/v1.V1Dispatcher/DurableTask` 스트림의 **아직 쓰지 않은 두 요청 분기**(`trigger_runs`, `evict_invocation`)와 **두 응답 분기**(`trigger_runs_ack`, `eviction_ack`)를 쓴다(`stream.rs:1010-1016`이 지금 둘 다 읽고 버린다). `Dispatcher/RestoreEvictedTask`는 스파이크가 쓸모를 증명하면 그때만 노출한다.

- **`DurableStream` 확장**(`src/durable/stream.rs`): (1) `send_trigger_runs` — `acked()` 경로를 그대로 타되 ack가 `Ack::Trigger(Vec<DurableTaskRunAckEntry>)`; (2) `send_evict` — `#[cfg(test)]`을 떼고 **자기 표**(`evictions`)로 `eviction_ack`를 기다린다(`eviction_ack`에는 `ref`가 없어 기존 ack 표를 쓸 수 없다 — 「Corrections」 2번); (3) `wait_for_entry`를 **`claim_entry` + `EntryWait`** 둘로 쪼갠다 — 대기자 등록은 **spawn 시점에 동기로** 끝나야 여러 자식을 순서대로 await해도 10초 TTL 버퍼에서 완료를 잃지 않는다(「Corrections」 4번).
- **`DurableContext::spawn`/`spawn_many`**(`src/durable/mod.rs`): 요청 직렬화 뮤텍스 안에서 `trigger_runs` 하나를 보내고, ack의 `run_entries`마다 `claim_entry`로 대기자를 등록한 `DurableRunHandle<O>`를 만든다. `child_index`는 **`Context`의 기존 카운터**(`context.rs:812`)에서 뽑아 `Context::spawn`과 한 줄로 이어 센다.
- **eviction**(새 모듈 `src/durable/eviction.rs`): 공개 `EvictionPolicy`, 내부 `EvictionBook`(실행별 장부 + 후보 선택 순수 함수) + 1 Hz 매니저 루프. 대기 진입/이탈은 **RAII 가드**로 센다(Go는 `defer MarkActive`, 우리는 드롭이 곧 이탈이라 취소·패닉에도 새지 않는다). 후보가 나오면 `send_evict` → `eviction_ack` → **러너의 취소 경로**(터미널 이벤트 억제, `runner.rs:431-439`) → 러너가 실행을 풀면 **durable 슬롯 퍼밋이 돌아온다**(`runner.rs:552-565`의 `SlotGuard`).
- **버전 게이팅**: `trigger_runs`는 v0.80.0에서 **스트림을 통째로 죽인다**(P6 Task 0 결론 (h), 실측). 그래서 `spawn`은 **`MIN_ENGINE_VERSION`보다 높은 별도 게이트**를 타고, 미만이면 **요청을 보내지 않고** `Error::UnsupportedFeature`로 거절한다(비-재시도). eviction은 Go·Python이 "경고 후 무시"인데 **우리는 그 게이트가 구조적으로 도달 불가**다(「Corrections」 3번).

**Tech Stack:** **새 의존성이 없다.** `tokio::sync::{mpsc, oneshot, Mutex, Notify}`, `tokio_util::sync::CancellationToken`, `hatchet_proto::v1::{DurableTaskTriggerRunsRequest, DurableTaskRunAckEntry, DurableTaskEvictInvocationRequest, DurableTaskEvictionAckResponse, TriggerWorkflowRequest}`, `crate::trigger::{request, RunOpts, ParentRef}` 전부 트리에 있다. `Cargo.toml`·`Cargo.lock` 변경 없음.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」(`:16-41`)과 「P7」(`:544-608`). 이월: `docs/plans/carryover.md`의 **`## P6 이후`** 항목 중 **`server_evict`가 관찰되지 않았다**(`:26`)·**`trigger_runs`가 v0.80.0에서 스트림을 죽인다**(`:27`)·**durable 슬롯 기본 1000과 `durable_slots(1)`**(`:31`) 셋을 P7이 닫거나 실측으로 바꾼다.

**Baseline:** `main`의 `9459050`(P1–P6 완료, 작업 트리 깨끗함). P6이 만든 `DurableStream`·`DurableContext`·`DurableInvocation`·durable 슬롯 세마포어·`MockEngine`의 `V1Dispatcher`·통합 하네스의 `tests/engine/durable.rs`를 전제로 한다.

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃·이 저장소와 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`git describe --tags` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이고, `api-contracts/` 아래는 이 저장소의 사본과 줄 번호까지 같다. **이 절의 사실은 전부 직접 읽어 확인한 것이다 — 밀레스톤 문서의 인용을 옮긴 것이 아니다.**

**proto — 하위 실행 (`api-contracts/v1/dispatcher.proto`)**
- 요청 `DurableTaskTriggerRunsRequest{invocation_count=1, durable_task_external_id=2, trigger_opts=3 (repeated v1.TriggerWorkflowRequest)}` — `:114-124`. **노드 번호 필드가 없다**(다른 요청과 같다).
- 응답 `DurableTaskEventTriggerRunsAckResponse{durable_task_external_id=1, invocation_count=2, run_entries=3}` — `:45-49`. 항목 `DurableTaskRunAckEntry{node_id=1, branch_id=2, workflow_run_external_id=3}` — `:33-37`. **`ref`가 아니라 항목마다 node/branch가 따로 온다** → `answer_ack`(ref로 라우팅)를 쓸 수 없고 `(durable_task_external_id, invocation_count)`로 직접 라우팅해야 한다.
- `TriggerWorkflowRequest` — `api-contracts/v1/shared/trigger.proto:43-77`. 자식 필드는 `parent_id=3`, `parent_task_run_external_id=4`, `child_index=5`, `child_key=6`이고 **`:56-63`의 주석이 중복 제거 규칙을 적는다**: "matches on the index or the child key will return an **existing** workflow run if the parent id, parent task run id, and child index/key match an existing workflow run." → 결정성의 후보 축이 **둘**이다(엔진 이벤트 로그의 노드, 그리고 이 `child_index` 중복 제거). 어느 쪽이 실제로 작동하는지는 **Task 0 프로브 A가 실측한다**.

**proto — eviction**
- 요청 `DurableTaskEvictInvocationRequest{invocation_count=1, durable_task_external_id=2, reason=3 (optional string)}` — `:62-66`.
- 응답 `DurableTaskEvictionAckResponse{invocation_count=1, durable_task_external_id=2}` — `:69-72`. **`ref`가 없다.** 주석 `:68`: "Sent by the server after recording eviction for an evict_invocation request."
- `DurableTaskServerEvictNotice{durable_task_external_id, invocation_count, reason}` — `:82-86`(P6이 이미 처리한다).
- `Dispatcher/RestoreEvictedTask` — `api-contracts/dispatcher/dispatcher.proto:39`, `RestoreEvictedTaskRequest{task_run_external_id=1}` / `RestoreEvictedTaskResponse{requeued=1}` — `:490-496`.
- **전수 grep 결과 `RestoreEvictedTask`를 부르는 코드가 공식 저장소에 없다**: proto 정의와 Go의 목 두 곳(`pkg/client/mocks_test.go:175`, `:449`)뿐이고, Python·TypeScript·`pkg/`·`internal/`에 호출자가 없다. → **누가 부르는지는 소스로 알 수 없다. Task 0 프로브 D가 클라이언트에서 직접 불러 본다.**
- 상태: `enum RunStatus{… EVICTED = 5}` — `api-contracts/v1/workflows.proto:90`. **그런데 `TaskRunDetail.is_evicted = 6`의 주석(`:225`)이 "whether the task has been evicted from a worker (**status will be RUNNING**)"이라고 적는다** → 쫓겨난 작업의 상태는 `EVICTED`가 아니라 `RUNNING`이고 `is_evicted`만 참이다(밀레스톤 `:577`과 어긋난다 — 「Corrections」 6번).

**Go SDK — eviction 판정 규칙 (동작만 옮긴다, 코드는 복사하지 않는다)**
- 정책: `sdks/go/eviction_policy.go:7-18` `EvictionPolicy{TTL time.Duration, AllowCapacityEviction bool, Priority int}`; 기본값 `:21-25` **TTL 15분, AllowCapacityEviction true, Priority 0**("Lower values are evicted first" — `:15-17`). 붙이는 법은 `WithEvictionPolicy` 태스크 옵션(`:28-32`).
- 매니저 설정: `sdks/go/internal/eviction/manager.go:19-23` `DefaultDurableEvictionConfig{CheckInterval: 1s, ReserveSlots: 0, MinWaitForCapacityEviction: 10s}`.
- 장부: `internal/eviction/cache.go:24-37` `DurableRunRecord{RegisteredAt, EvictionPolicy, WaitingSince *time.Time, Key, StepRunID, WaitKind, WaitResourceID, InvocationCount, waitCount}`.
  - **대기는 참조 계수다**: `MarkWaiting`(`cache.go:137-153`)이 `waitCount++`하고 **0→1일 때만 `WaitingSince = now`**, `MarkActive`(`:156-175`)가 `waitCount--`하고 0이 되면 `WaitingSince = nil`. → **TTL은 "등록 시각"도 "실행 시작"도 아니라 그 실행이 *대기 상태로 들어간 시각*부터 잰다**, 그리고 대기가 겹치면 **가장 바깥 대기**가 기준이다.
- 후보 선택: `cache.go:179-253` `SelectEvictionCandidate`
  1. 후보 집합 = **지금 대기 중이면서 정책이 붙은** 실행(`:188-196`).
  2. **TTL 우선**: `policy.TTL > 0 && now - WaitingSince >= TTL`인 것들(`:199-211`) → 있으면 그 안에서 고른다(`:213-223`).
  3. TTL 후보가 없을 때만 **용량 압박**: `capacityPressure(durableSlots, reserveSlots, len(waiting))`(`:255-264`) = `durableSlots > 0 && durableSlots-reserveSlots > 0 && waitingCount >= durableSlots-reserveSlots`. → **압박의 척도는 세마포어 퍼밋이 아니라 "대기 중인 durable 실행 수 ≥ durable 슬롯 수"** 다.
  4. 용량 후보 = `AllowCapacityEviction && now - WaitingSince >= MinWaitForCapacityEviction(10s)`(`:230-246`).
  5. 정렬(`selectByPriorityAndAge`, `:268-296`): **priority가 낮은 것 먼저**, 같으면 **`WaitingSince`가 오래된 것 먼저**.
  6. 사유 문자열(`buildEvictionReason`, `:298-321`): `"Wait TTL (15m0s) exceeded while waiting on <waitKind>(<resourceID>)"` / `"Worker at capacity while waiting on …"` / `"Worker shutdown while waiting on …"`. `waitKind`는 Go가 `"spawn_child"`(`durable_child.go:216`)·`waitFor`의 종류(`pkg/worker/context.go:1203`) 등으로 채운다.
- 루프: `manager.go:141-182` `tick` — 후보가 없거나 같은 후보가 또 나올 때까지 돌며, 후보마다 `requestEvict`(= `SendEvictionRequest(stepRunID, invocationCount)`, **ack를 기다린다** — `sdks/go/client.go:290-295`)가 성공하면 `evictRun`(`:110-113`) = **`cancelLocal(key)` + 장부에서 제거**. 실패하면 그 후보는 건너뛴다.
- `server_evict` 수신: `manager.go:185-204` — step run id로 찾고 **`InvocationCount`가 다르면 무시**하고, 맞으면 같은 `evictRun`.
- 종료 시: `manager.go:207-236` `EvictAllWaiting` — 루프를 멈추고 **대기 중인 모든 실행을 사유 `worker_shutdown`으로 evict**한다.
- 게이트: `sdks/go/client.go:496-550` `checkEvictionSupport` — 엔진 버전을 못 읽으면 **검사를 건너뛰고**, 읽었는데 낮으면 **`warn` 로그 + `evictionPolicies`를 비우고 `evictionManager = nil`**. 주석(`:498-500`)이 "Matches the Python SDK's _check_eviction_support behavior: we warn instead of failing so that older engines continue to function". Python은 하드 실패를 원하는 호출자를 위해 `EvictionNotSupportedError`(`sdks/python/hatchet_sdk/exceptions.py:215-225`)를 따로 둔다. 최소 버전은 `MinEngineVersion.DurableEviction = "v0.80.0"`(`sdks/go/engine_version.go:17`).

**Go SDK — durable 하위 실행**
- `sdks/go/durable_child.go:26-88` `runDurableChildWorkflowIfSupported`: **`DurableEvictionSupported()`(= 엔진 ≥ v0.80.0)가 아니면 durable 경로를 쓰지 않고 평범한 자식 spawn으로 되돌아간다**(`:37-40`). → **Go의 게이트는 v0.80.0이고, 그 값은 우리가 실측한 "v0.80.0은 스트림이 죽는다"와 모순된다**(「Corrections」 1번). 트리거를 만들어 `listener.SendTriggerRunsRequest(stepRunId, invocationCount, []*TriggerWorkflowRequest{trigger})`를 보내고(`:57-63`), `entries[0]`의 `WorkflowRunID`를 즉시 돌려주며 **결과는 지연 함수**로 준다(`:72-87`).
- `:90-165` `runManyDurableChildWorkflows`: **여러 자식을 `trigger_opts` 하나에 담아 한 번에 보낸다**. `len(entries) != len(triggers)`면 오류(`:141-143`).
- `:167-204` `durableChildWorkflowOpts`: `childIndexValue = hCtx.NextChildIndex()`(`:172-177`) — **자식 하나당 하나씩 증가하는 컨텍스트 카운터**(`pkg/worker/context.go:649-657`: `childIndex := h.i; h.i++`), 평범한 `SpawnWorkflow`가 쓰는 것과 **같은 카운터**(`:738`, `:808`). `ParentId = WorkflowRunId()`, `ParentTaskRunId = StepRunId()`, `ChildKey = runOpts.Key`, sticky면 **자기 워커 id**(`:179-186`, 워커가 그 워크플로를 등록하지 않았으면 오류), `Priority`·`AdditionalMetadata`·`DesiredWorkerLabels` 그대로.
- `:206-242` `waitForDurableChildResult`: eviction 훅에 `MarkWaiting(stepRunId, "spawn_child", workflowName)`을 걸고(`:214-219`) `listener.WaitForCallback(stepRunId, invocationCount, entry.BranchID, entry.NodeID)` — **run entry의 node/branch가 그대로 완료 대기의 ref가 된다**. 실패는 `WaitForCallback`이 오류로(`pkg/client/durable_task_listener.go:683-690`), 빈 페이로드는 `map[string]any{}`로(`:232-234`), 아니면 **`json.Unmarshal`로 맵 하나**(`:236-241`).

**Python SDK**
- `sdks/python/hatchet_sdk/context/context.py:1036-1069` `_spawn_children_no_wait(configs)`: `_send_event_lock` 안에서 `RunChildrenEvent{children:[…]}` **하나**를 보내고 ack의 `run_entries`를 **입력 순서대로** `DurableSpawnResult{node_id, branch_id, workflow_name, workflow_run_external_id}`로 짝짓는다(`:1066-1069`, `enumerate`).
- `:1073-1095` `_aio_result_for_spawned_child(node_id, branch_id, workflow_name)`: `aio_durable_eviction_wait(wait_kind="spawn_child", resource_id=workflow_name, …)` 컨텍스트 안에서 `wait_for_callback(...)`, **`result.is_failure`면 `TaskRunError.deserialize(result.error_message or "child task failed")`로 올리고**(`:1092-1093`), 아니면 `result.payload or {}`(`:1095`).
- 즉 **양쪽 공식 SDK 모두 자식의 결과를 실행 리스너가 아니라 durable 이벤트 로그의 `entry_completed`로 받는다** — 재실행에서 재생되는 유일한 경로다.

**이 저장소의 현재 코드 (구현자가 고칠 지점)**
- `src/durable/stream.rs` — `ACK_TIMEOUT`(`:76`, 60초)·`COMPLETION_TTL`(`:81`, 10초)·`WORKER_STATUS_INTERVAL`(`:88`)·`REQUEST_BUFFER`(`:95`); `DurableStream`(`:140-148`), `send_wait_for`(`:213`), `send_memo`(`:239`), `send_complete_memo`(`:267`), **`send_evict`가 `#[cfg(test)]`**(`:292-301`), `wait_for_entry`(`:309-344`), `cleanup`(`#[cfg(test)]`, `:355-358`), `on_server_evict`(`:362`), `given_up`(`:373`), `queue`(`:385`), `acked`(`:397-429`), `MemoAck`(`:443`), `enum Ack`(`:452`), `Completed`(`:458-482`), `Shared`(`:485-497`), `State`(`:499-516`), `fail_acks`(`:621`), `fail_all`(`:647`), `stop`(`:666`), `Shared::cleanup`(`:674`), `AckGuard`(`:718`)/`WaitGuard`(`:730`), `deliver`(`:994`) — **`:1010-1016`이 `trigger_runs_ack`·`eviction_ack`를 "아직 안 쓴다"며 버린다**, `answer_ack`(`:1041`), `complete`(`:1073`), `fail_ref`(`:1097`), `evict`(`:1137`).
- `src/durable/mod.rs` — `task_error`(`:33-38`, **재시도 여부를 정하는 한 함수**), `DurableInvocation`(`:46-94`, `sending` 뮤텍스와 memo 캐시), `DurableContext`(`:137-141`), `attach`(`:168-176`), `invocation_count`(`:184`), `wait`(`:458-503`, 취소와 `select!`하는 모양), `namespace`(`:506-519`), `matches`(`:563`), `DurableEvent`(`:538-551`).
- `src/worker/mod.rs` — `DEFAULT_DURABLE_SLOTS`(`:38-40`), `durable_slots`(`:165`), `build`(`:249-361`: **`engine_version`을 이미 여기서 읽는다** `:290`, `check_engine_features` `:292-294`, durable 스트림 생성 `:311-321`, `Runner::new` `:322-330`, `on_server_evict` 배선 `:331-349`), `slot_config`(`:405-418`), `Worker::run`(`:504-603`: durable 스트림 `start` `:522-524`, `given_up` select `:536-553`, 드레인 뒤 `durable_stop.cancel()` `:597`).
- `src/worker/runner.rs` — `Inner{durable_slots, durable, handlers: HashMap<String, RegisteredAction>}`(`:59-78`), `Runner::new`(`:95-118`), `cancel`(`:219-230`, **터미널 이벤트 억제 경로**), `slots_for`(`:342-351`), `run`(`:370-456`: 퍼밋 획득 `:377-391`, `SlotGuard` `:400`, 취소면 보고 안 함 `:431-439`), `execute`(`:460-529`: **`DurableInvocation::new` 호출 `:472-491`**), `SlotGuard`(`:559-565`).
- `src/context.rs` — `Inner.next_child_index`(`:116-119`, `AtomicI32`), `spawn`(`:685`), `run`(`:779`), `trigger_child`(`:794-`, **`child_index`를 `fetch_add`로 뽑는 자리 `:812`**), `durable()`(`:910`), `cancelled()`(`:225`).
- `src/trigger.rs` — `RunOpts`(`:31-38`: `metadata`·`priority`·`worker_labels`·`child_key`·`sticky`·`desired_worker_id`), `ParentRef`(`:122-127`), `request`(`:136-196`) — **그대로 재사용한다**.
- `src/declare/task.rs` — `TaskOptions`(`:33`), `TaskDef`(`:81-90`, `durable: bool`), `RegisteredAction`(`:95-98`, `handler` + `durable`), `TaskBuilder`(`:142`), `handler`(`:438`), `durable_handler`(`:518-560`).
- `src/version.rs` — `MIN_ENGINE_VERSION`(`:6`), `IDEMPOTENCY_MIN_ENGINE_VERSION`(`:16`, **실측한 상한에 두고 이유를 적는 선례**), `ensure_supported`(`:20`), `ensure_feature`(`:33-44`).
- `src/error.rs` — `#[non_exhaustive] enum Error`, `UnsupportedFeature{feature, found, minimum}`(`:47`), `Nondeterminism`(`:298`), `DurableEntryFailed`(`:320`).
- `src/runs/client.rs` — `details`(`:178`), `cancel`(`:65`), `replay`(`:100`). `src/runs/details.rs` — `is_evicted`(`:123`, `:231`). `src/runs/filter.rs` — `RunStatus::Evicted`(`:45`).
- `crates/hatchet-testkit/src/state.rs` — `DurableRule`(`:85-86`), `durable_streams`/`durable_nodes`/`durable_rule`(`:123-132`), `serve_durable_stream`(`:691-722`), `push_durable_response`(`:725`), `DurableReplies`(`:760-870`: `next_ref` `:777-790`, **`default_reply` `:802-836`이 이미 `evict_invocation` → `eviction_ack`를 답하고 `trigger_runs`는 답하지 않는다** `:825-831`, `follow_up` `:847-869`).
- `crates/hatchet-testkit/src/lib.rs` — `durable_requests`(`:519`), `durable_respond`(`:556`), `complete_durable_entry`(`:572`), `fail_durable_entry`(`:591`), `durable_nondeterminism`(`:612`), `server_evict`(`:632`), `disconnect_durable_streams`(`:650`), `durable_stream_count`(`:665`), `wait_for_durable_streams`(`:681`), `requests_to`(`:729`), `wait_for_calls`(`:759`), `set_version`(`:342`).
- `crates/hatchet-testkit/src/dispatcher.rs` — **`restore_evicted_task`가 지금은 `unsupported`를 돌려준다**(`:174-180`), `release_slot`(`:166`).
- `crates/hatchet-integration-tests/tests/engine/durable.rs` — P6의 통합 테스트와 상수(`START_LIMIT` 90s `:56`, `REASSIGN_LIMIT` 150s `:64`, `RESTART_LIMIT` 240s `:68`, `RELEASE_LIMIT` 60s `:71`), 그리고 머리말이 **"워커를 거칠게 죽이지 않고 `shutdown_grace(1s)`로 내린다"**는 이유를 적는다(`:20-38`). `harness.rs` — `engine()`(`:100`), `requested_version()`(`:130`), `namespace`(`:142`), `within`/`within_for`(`:156`/`:166`), `spawn`→`Running`(`:177-225`), `RUN_LIMIT`(`:72`).
- `README.md:172` Supported scope의 durable 행, `:175-181` 로드맵(**`:179-181`이 바로 이 단계의 항목**: "Spawning child runs from inside a durable handler …, worker-initiated eviction …, and durable branching"), `:197-263` "Intentional design differences"(**일곱** 항목, 머리 문장 "Seven"이 `:199`)와 `:264-404` "Other user-visible behavioural differences"(번호를 이어 받아 8–30, durable 관련이 `:392`·`:398`), `:405-639` Known limitations(durable 결정성·eviction 미관찰이 `:610-635`).

**엔진 구현은 이 체크아웃에 없다**(P6과 같다: 전수 grep에 proto·SDK뿐). 그래서 **읽어서 알 수 없고 반드시 실측해야 하는 것**이 P7에도 남는다 — Task 0이 있는 이유다: `trigger_runs`가 요청당 노드를 쓰는지 호출당 하나인지, 재실행에서 **같은 `workflow_run_external_id`를 돌려주는 축이 노드인지 `child_index`인지**, 자식 결과 페이로드의 모양, `evict_invocation` 뒤 엔진이 실제로 재배정을 하는지·`details()`가 무엇을 보이는지, `server_evict`가 이 흐름에서 오는지, `RestoreEvictedTask`가 무엇을 하는지, 그리고 **`trigger_runs` 게이트의 정확한 임계값**.

---

## Corrections to the milestone doc

P7 절(`docs/2026-09-22-hatchet-rs-post-mvp.md:544-608`)을 공식 체크아웃·이 저장소의 현재 코드와 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **`spawn`의 게이트는 Go와 같으면 안 된다.** 밀레스톤 `:582`는 "하위 실행 spawn은 P6과 같은 게이트(없음)"라고 적었고, 뒤의 위험 항목(`:607`)이 이미 이를 뒤집어 두었다. Go는 `DurableEvictionSupported()`(= **v0.80.0**)로만 가른다(`sdks/go/durable_child.go:37-40`) — 그런데 **v0.80.0에서 `trigger_runs`는 `Unimplemented`가 아니라 스트림 레벨 `Internal`로 스트림을 통째로 닫는다**(P6 Task 0 결론 (h), 두 버전 실측). 곧 **Go SDK의 게이트 값을 그대로 쓰면 v0.80.0 워커는 첫 `spawn`에서 durable 스트림을 잃는다.** → `DURABLE_SPAWN_MIN_ENGINE_VERSION` 상수를 **Task 0 (e)가 측정한 값**(측정 못 하면 v0.107.0)에 두고, 미만이면 **요청을 만들지도 않고** `Error::UnsupportedFeature`로 거절한다. AGENTS.md의 "와이어 기본값은 Go"를 **의도적으로 어기는 자리**이므로 README의 의도적 차이에 항목을 더한다.
2. **`eviction_ack`는 기존 ack 표로 라우팅할 수 없다.** 밀레스톤은 라우팅을 적지 않았다. `DurableTaskEvictionAckResponse`(`dispatcher.proto:69-72`)에는 **`ref`가 없고** `(invocation_count, durable_task_external_id)`뿐이라 `answer_ack`(ref로 키를 만든다 — `stream.rs:1041-1055`)를 탈 수 없다. 게다가 eviction은 **핸들러가 다른 요청을 보내는 중에도** 나갈 수 있어 `acks` 표(키가 `(task, invocation)` 하나뿐)를 공유하면 서로의 자리를 뺏는다. → **`evictions: HashMap<(String, i32), oneshot::Sender<()>>` 표를 따로 만든다.** 시간 제한은 파이썬의 eviction ack 값 **30초**(`durable_event_listener.py:792-812`).
3. **eviction의 버전 게이트는 이 SDK에서 구조적으로 도달 불가다.** 밀레스톤 `:581`과 합격 기준 5는 "엔진 버전을 `v0.79.0`으로 두면 정책이 무시되고 경고가 남는다"를 요구한다. 그런데 **`WorkerBuilder::build`가 `version::ensure_supported`로 v0.80.0 미만을 이미 오류로 막는다**(`worker/mod.rs:290-291`) — 우리 `MIN_ENGINE_VERSION`이 Go의 `DurableEviction` 최소값과 **같은 값**이기 때문이다. 경고 후 무시하는 코드는 절대 실행되지 않는다. → (a) 판정은 **순수 함수 하나**(`eviction::supported(engine_version) -> bool`)로 만들고 `build`에서 부르되(바닥이 내려가면 살아난다), (b) 합격 기준 5는 **두 갈래로 다시 쓴다**: 목 서버에서 `set_version("v0.79.0")`이면 `build`가 **`Error::UnsupportedEngine`으로 거절한다**(= 정책이 적용될 여지 자체가 없다, 경고보다 강한 보장)는 테스트 하나와, `supported("v0.79.0") == false`이고 그 경우 정책을 비우고 `warn`을 남긴다는 **단위 테스트** 하나. 「합격 기준 확인」에 그대로 적는다.
4. **자식 결과의 대기자는 `result()`가 아니라 `spawn` 시점에 등록해야 한다.** 밀레스톤의 `DurableRunHandle::result(self)`만 보면 `result()`에서 기다리면 될 것 같지만, `DurableStream`의 주인 없는 완료는 **10초 TTL 버퍼**에 들어가 만료된다(`stream.rs:81`, `:1073-1090`). 자식 셋을 띄우고 **순서대로** `result()`를 await하면 첫 자식이 10초 넘게 걸리는 순간 둘째·셋째의 완료가 조용히 사라진다. → `wait_for_entry`를 **`claim_entry(reference) -> Result<EntryWait>`(동기 등록) + `EntryWait::await`** 로 쪼개고, `spawn`/`spawn_many`가 **ack를 받은 즉시 모든 엔트리의 대기자를 등록**한 뒤 핸들에 담는다. 기존 `wait_for_entry`는 `claim_entry(..)?.await`로 남긴다(P6의 동작·테스트 그대로).
5. **`DurableRunHandle::result`는 `self`를 받는다**(`RunHandle::result(&self)`와 다르다 — `runs/mod.rs:469`). 이유: 엔트리의 완료는 **한 번만** 오고 대기자도 하나뿐이다. `&self`로 두면 두 번째 호출이 "이미 기다리는 중"(`duplicate_wait`, `stream.rs:776`)이거나 영영 안 오는 완료를 기다린다 — 타입으로 막는 편이 낫다. `run_id()`는 `&self`이므로 **await 전에 id를 읽을 수 있다.**
6. **쫓겨난 작업의 상태는 `EVICTED`가 아니라 `RUNNING`이고 `is_evicted`만 참이다.** 밀레스톤 `:577`은 "상태는 `RunStatus::EVICTED`와 `TaskRunDetail.is_evicted`로 보인다"고 적었지만 proto 주석(`api-contracts/v1/workflows.proto:225`)이 "status will be RUNNING"이라고 못박는다. → 합격 기준 7은 **`is_evicted == true`만** 단언하고 상태는 **관찰로 기록**한다(실제로 무엇이 오는지는 Task 0 (c)가 잰다).
7. **`child_index`는 `Context`의 기존 카운터를 함께 쓴다.** 밀레스톤은 "SDK가 채운다"까지만 적었다. Go는 durable 자식과 평범한 자식이 **같은 `h.i`** 를 쓴다(`pkg/worker/context.go:649-657` vs `:738`, `:808`). 우리도 `Context::Inner::next_child_index`(`context.rs:116-119`, 이미 `Context::spawn`이 `:812`에서 쓴다)를 `pub(crate) fn claim_child_index()`로 꺼내 durable `spawn`이 **같은 수열**에서 뽑는다. 한 `spawn_many`는 자식마다 하나씩 소비한다(Go `durable_child.go:119-128`이 트리거마다 `durableChildWorkflowOpts`를 부르는 것과 같다). rustdoc에 **"재실행이 같은 수열을 다시 만들려면 같은 순서로 같은 자식을 띄워야 한다"**를 적는다 — durable 결정성 규칙과 같은 규칙이다.
8. **`spawn`은 `Result<_, TaskError>`를 돌려준다**(밀레스톤 `:554-555`는 `Result<…>` = `Result<_, Error>`). P6 「Corrections」 3번과 같은 이유: durable 메서드는 핸들러 안에서만 부르고 핸들러의 오류 타입이 `TaskError`다. 그리고 **`Error::UnsupportedFeature`는 재시도해도 같은 엔진이므로 `durable::task_error`(`durable/mod.rs:33-38`)에 **비-재시도** 분기를 하나 더한다.
9. **`spawn_many`의 입력은 `&[I]`가 아니라 `&[(&I, RunOpts)]`여야 하는가?** 밀레스톤 `:555`는 `inputs: &[I], opts: RunOpts`(한 옵션을 전부에 적용)다. Python은 자식마다 옵션이 다를 수 있고(`context.py:1043-1052`), Go도 `RunManyOpt`마다 옵션을 받는다(`durable_child.go:111-129`). 그러나 **`child_key`를 여럿에 같은 값으로 주면 엔진이 전부 같은 실행으로 합친다**(`trigger.proto:56-63`) — 한 `RunOpts`를 공유하는 API는 그 함정을 부른다. → **밀레스톤의 모양을 유지하되**(`&[I]` + 하나의 `RunOpts`) **`child_key`가 설정되어 있으면 `spawn_many`는 비-재시도 오류로 거절한다**(중복 제거 키가 겹쳐 자식이 하나로 접히는 것을 조용히 두지 않는다). 자식마다 다른 옵션이 필요하면 `spawn`을 여러 번 부른다 — 그쪽이 `child_index`도 자연스럽게 하나씩 는다.
10. **eviction 매니저는 종료 시 `EvictAllWaiting`을 하지 않는다.** Go는 한다(`manager.go:207-236`). 그런데 이 SDK는 **정상 종료가 진행 중인 작업을 기다린다**(AGENTS.md의 의도적 차이, Python 동작) — 종료할 때 대기 중인 durable 실행을 전부 쫓아내면 그 정책과 정면으로 부딪친다. → 하지 않는다. 대신 `shutdown_grace`가 끝나면 P6의 드레인이 그 실행들을 취소한다(같은 결과, 다른 경로). README의 의도적 차이와 rustdoc에 적고, 이월에 "종료 시 eviction을 원하는 사용자가 생기면 재검토"를 남긴다.
11. **`RestoreEvictedTask`는 스파이크가 쓸모를 보이기 전에는 공개하지 않는다.** 밀레스톤 `:605`가 "누가 부르는지 미확인"이라고 적었고, **전수 grep 결과 공식 저장소에 호출자가 없다**. → Task 0 (d)가 "쫓겨난 작업에 부르면 `requeued`가 무엇이고 실행이 실제로 돌아오는가"를 재고, **(d)가 긍정이면** `RunsClient::restore_evicted(task_run_id) -> Result<bool>`을 더하고, **부정이면 더하지 않고** 이월에 관찰을 남긴다. 목의 `restore_evicted_task`는 어느 쪽이든 **기록하는 핸들러**로 바꾼다(지금은 `unsupported` — `dispatcher.rs:174-180`).
12. **목의 `trigger_runs` 기본 규칙은 "노드를 몇 개 쓰는가"를 Task 0 (a)에서 받아 온다.** 밀레스톤 `:585`는 `durable_trigger_run_ids(ids)`로 id만 고정하라고 한다. 노드 번호는 목이 스스로 매겨야 하는데(`DurableReplies::next_ref`, `state.rs:777-790`), **요청 하나에 노드 하나인지 `trigger_opts` 항목마다 하나인지**는 실측 전에는 모른다(P6 Task 0은 항목 **하나짜리** 요청에서 노드 하나를 관찰했을 뿐이다 — 결론 (a)). → 기본 규칙은 **항목마다 `next_ref`를 한 번씩** 부르는 쪽으로 쓰되, Task 0 (a)가 다르게 나오면 **Task 2에서 고치고 그 이유를 주석에 적는다.**
13. **합격 기준 6은 v0.80.0에서 "게이트 테스트"가 된다.** 밀레스톤 `:595`는 "두 버전 모두 자식 셋을 spawn한다"고 적었지만 1번 때문에 v0.80.0에서는 spawn 자체가 불가능하다. 전 단계 공통 규칙(`:36`)이 요구하는 모양 그대로 — **낮은 버전에서는 게이트 동작을 검증한다**: `spawn`이 `UnsupportedFeature`로 거절되고, **그 뒤에도 durable 스트림이 살아 있어** 같은 핸들러의 `sleep_for(5s)`가 정상 완료한다(스트림이 죽지 않았다는 **대조군**이 이 테스트의 핵심이다).
14. **합격 기준 8의 "eviction 없이는 하나씩"은 대조군이 필요하다.** `durable_slots(1)` 워커에 durable 실행 둘을 주면, 정책이 없을 때 둘째는 **핸들러가 시작조차 하지 않는다**(퍼밋을 못 얻는다 — `runner.rs:377-391`). 그 사실을 "관찰이 오지 않았다"로만 재면 느린 엔진과 구분되지 않는다. → **같은 창에서 발동했어야 할 관찰**(첫째 실행의 시작·대기 진입)을 함께 두고, 정책을 켠 쪽에서 **둘째의 시작 관찰**이 오는 것으로 판정한다(P2–P5의 규칙 (d)).

---

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. **새 의존성·새 크레이트 없음**, `Cargo.toml`·`Cargo.lock` 변경 없음(있다면 보고서에 이유를 적는다).
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다.** 참고는 위 「사전 확인한 사실」의 공식 v0.107.0 경로뿐. 새 사실이 필요하면 그 체크아웃을 직접 읽고 `path:line`을 보고서에 적는다. **동작만 따라 만들고 코드를 옮기지 않는다** — 특히 `internal/eviction/cache.go`는 규칙만 읽고 우리 구조(RAII 가드·순수 선택 함수)로 다시 쓴다.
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
  - **durable 규칙(P6에서 확립):** sleep·대기 창은 **5초 이상**(1초짜리 sleep 조건은 두 버전 모두에서 발동하지 않았다). 재배정 예산은 **120초 이상**(실측 28.7–30.2초의 4배). 실행별 사실은 `ctx.task_run_id()`·`ctx.invocation_count()`를 관찰에 실어 **id로 짝지어** 증명한다. `wait_for_durable_streams`는 edge-triggered라 재연결을 세는 데 쓰지 않는다(`wait_for_calls("DurableTask", n)`).
  - **gRPC 스트림 주의(P4·P5·P6의 교훈):** 새로 연 서버 스트림은 **할 말이 생길 때까지 응답 헤더를 보내지 않는다.** 스파이크에서 `durable_task(..)`를 부를 때는 **요청을 먼저 큐에 넣고** `tokio::time::timeout(..)`으로 감싼다.
  - 실행 명령(버전마다 따로, 필터로 좁혀서):
    ```sh
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4
    ```
    마지막에는 필터 없이 전체를 두 버전에서 한 번씩 돌린다.
  - **오래 걸리는 실행은 백그라운드로 로그 파일에 흘리고 주기적으로 확인한다.** 전경에서 5분 넘게 기다리는 명령은 **금지**(WATCHDOG):
    ```sh
    bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p7 --test-threads=1 --nocapture > /tmp/p7-spike-107.log 2>&1' &
    ```
    그리고 `tail -40 /tmp/p7-spike-107.log`를 몇 분마다 본다. **돌고 있는 스위트를 죽이지 않는다**(엔진 컨테이너를 공유한다).
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - **부정 증명("쫓겨나지 않았다", "둘째가 시작하지 않았다")은 반드시 같은 창에서 발동했어야 할 관찰 가능한 대조군과 함께 둔다.**
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`. eviction 매니저의 1 Hz 루프를 목에서 시험할 때는 **주기를 주입 가능한 인자로** 두어 가짜 시계 없이도 빠르게 돌린다(Task 5).
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- 공개 항목에는 rustdoc(**컴파일되는** 예제 포함), 빌더·핸들에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **디스크:** 태스크를 시작할 때마다 `df -h /`. **여유가 10 GiB 미만이면 멈추고 보고한다.** 필요하면 `cargo clean -p hatchet-integration-tests`.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`).
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행은 백그라운드로 로그에 흘리고 주기적으로 확인하며, 중간 보고(스파이크 결과 표를 조금씩 채우는 것 포함)를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <kebab-topic>`로 조각을 추가한다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다. **이 단계에 깨는 변경은 없다**(전부 추가).

## 목 엔진(`MockEngine`) 확장

전부 Task 2에서 한다. P6이 만든 `DurableReplies`·`durable_respond`·`Subscribers<T>`를 그대로 쓰고, **세 가지만** 더한다.

1. **`trigger_runs` 기본 규칙**(`state.rs`의 `DurableReplies::default_reply`): 지금은 답하지 않는다(`:831`의 `_ => return None`). `trigger_opts` 항목마다 `next_ref`를 한 번씩 불러 `DurableTaskRunAckEntry{node_id, branch_id, workflow_run_external_id}`를 만들고 `TriggerRunsAck`로 답한다(「Corrections」 12번, Task 0 (a)로 확인).
2. **`MockEngine::durable_trigger_run_ids(ids)`**: ack에 실릴 `workflow_run_external_id`를 테스트가 고정한다. 저장은 `State`의 `Mutex<VecDeque<String>>`; 비면 `format!("mock-run-{n}")`으로 만들어 쓴다(테스트가 id를 신경 쓰지 않을 때도 ack가 멀쩡하도록).
3. **`MockEngine::expect_evict_invocation()`**: 워커가 보낸 `evict_invocation` 요청이 기록될 때까지 기다렸다가 그 요청을 돌려준다(`changed` 알림 + `durable_requests()` 스캔, `wait_for_calls`와 같은 모양). **답하는 것은 기본 규칙이 이미 한다**(`state.rs:825-830`의 `eviction_ack`) — 밀레스톤 `:586`이 "기다렸다가 `eviction_ack`로 답한다"고 적었지만 답은 이미 있으므로 **기다리는 쪽만** 만든다.
4. **`Dispatcher/RestoreEvictedTask` 핸들러**(`dispatcher.rs:174-180`): `unsupported` 대신 `RestoreEvictedTaskResponse{requeued}`를 돌려주고, `requeued` 값은 `MockEngine::set_restore_evicted(requeued)`로 고정한다(기본 `true`). 요청은 `enter`가 이미 기록하므로 `requests_to::<RestoreEvictedTaskRequest>("RestoreEvictedTask")`로 본다. **Task 0 (d)가 부정이면 이 핸들러만 두고 클라이언트 API는 만들지 않는다.**
5. **라우팅은 여전히 하지 않는다**(P5·P6과 같은 정책): `complete_durable_entry`는 열려 있는 **모든** durable 스트림에 간다. 자식 완료도 같다 — 테스트는 "SDK가 무엇을 보냈는가"를 **기록된 요청**으로 단언한다.

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/durable/stream.rs` | `Ack::Trigger`, `send_trigger_runs`, `send_evict`(공개 + `eviction_ack` 대기), `evictions` 표, `claim_entry`/`EntryWait`, `deliver`의 두 분기 |
| `src/durable/mod.rs` | `DurableContext::{spawn, spawn_many}`, `DurableRunHandle<O>`, 자식 출력 파싱, `task_error`에 `UnsupportedFeature` 분기, `DurableInvocation`에 게이트·장부 필드 |
| `src/durable/eviction.rs` | (생성) `EvictionPolicy`(공개), `EvictionBook`·`Record`·`WaitingGuard`, `select_candidate` 순수 함수, `supported(version)`, 1 Hz 매니저 `run`, 단위 테스트 |
| `src/version.rs` | `DURABLE_SPAWN_MIN_ENGINE_VERSION`(공개 상수, 실측값), `EVICTION_MIN_ENGINE_VERSION` |
| `src/context.rs` | `pub(crate) fn claim_child_index()` — `Context::spawn`과 durable `spawn`이 한 수열을 쓴다 |
| `src/declare/task.rs` | `TaskOptions.eviction_policy`, `TaskBuilder::eviction_policy`, `TaskDef`/`RegisteredAction`에 정책 전달 |
| `src/declare/workflow.rs` | `actions()`가 정책을 함께 넘긴다 |
| `src/worker/mod.rs` | eviction 지원 판정·정책 수집·매니저 태스크 기동(`Worker::run`), 게이트 경고, `DurableStream`에 엔진 버전 전달 |
| `src/worker/runner.rs` | `execute`가 장부에 실행을 등록/해제하고 `DurableInvocation`에 게이트·장부를 붙인다 |
| `src/runs/client.rs` | (Task 0 (d)가 긍정일 때만) `RunsClient::restore_evicted` |
| `src/error.rs` | (필요하면) 자식 실패를 담는 변형 — 기본은 기존 `DurableEntryFailed` 재사용 |
| `src/lib.rs` | `DurableRunHandle`·`EvictionPolicy` 재노출, 크레이트 문서 한 문단 |
| `crates/hatchet-testkit/src/state.rs` | `trigger_runs` 기본 규칙, `durable_trigger_run_ids`, `restore_evicted` 값 |
| `crates/hatchet-testkit/src/lib.rs` | `durable_trigger_run_ids`, `expect_evict_invocation`, `set_restore_evicted` |
| `crates/hatchet-testkit/src/dispatcher.rs` | `restore_evicted_task`가 답한다 |
| `tests/durable.rs` | 목 서버: 합격 기준 1–5 |
| `examples/durable_fanout.rs` | (생성) durable 부모가 자식 셋을 띄우고 모은다 |
| `examples/durable_approval.rs` | eviction 정책 한 줄 추가 |
| `examples/README.md`, `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap / 의도적 차이 / Known limitations |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | `## P6 이후`의 세 항목을 닫거나 실측으로 바꾸고, P7이 남기는 관찰을 더한다 |
| `docs/2026-09-22-hatchet-rs-post-mvp.md` | P7 절을 "완료"로 |
| `…/tests/engine/spike_p7.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/durable.rs` | 합격 기준 6·7·8 |

---
### Task 0: 실제 엔진 스파이크 — `trigger_runs`의 결정성 축, 자식 결과의 모양, eviction 뒤에 무슨 일이 나는가 (**Docker 필요**)

**왜:** P7에서 **엔진만 아는 것이 결정적이다.** `DurableTask`를 서비스하는 서버 코드는 공식 저장소에 없고(P6에서 전수 grep), proto는 "재실행에서 같은 `workflow_run_external_id`가 돌아온다"는 말을 한 줄도 적지 않는다. 그리고 P7에는 **소스를 읽어서 틀린 것으로 드러난 것**까지 있다: Go의 spawn 게이트는 v0.80.0인데 v0.80.0에서 `trigger_runs`는 스트림을 죽인다(P6 실측). 뒤 태스크가 분기할 수 있도록 **여섯 가지를 실측한다**:

1. **`trigger_runs`의 ack 모양과 노드 소비** — 요청 하나에 노드 하나인가, `trigger_opts` 항목마다 하나인가. (목의 기본 규칙과 `spawn_many`의 ref 짝짓기가 여기 걸린다.)
2. **재실행 결정성의 축** — 같은 노드 위치에서 같은 `trigger_runs`를 다시 보내면 **같은 `workflow_run_external_id`가 오는가**, 그리고 그때 `child_index`를 **바꾸면** 달라지는가. 노드 기반이면 `child_index`는 장식이고, `child_index` 기반이면 **SDK가 수열을 정확히 재현해야 한다**.
3. **자식 결과의 도착 경로와 모양** — `entry_completed`의 `ref`가 run entry의 node/branch인가, `payload`가 **자식의 출력 JSON 그대로**인가 봉투인가, 실패한 자식은 `is_failure`·`error_message`가 어떻게 오는가.
4. **`evict_invocation` 뒤에 실제로 무슨 일이 나는가** — 대기 중에 evict하고 `eviction_ack`를 받은 뒤, 그 대기가 완료되면 엔진이 작업을 **다시 배정하는가**(어느 워커에, 몇 초 뒤에, `invocation_count`는 몇으로), `details()`의 `is_evicted`·상태는 무엇인가, **`server_evict`가 이 흐름 어딘가에 나타나는가**(P6이 끝내 못 본 분기 — carryover `:26`).
5. **`RestoreEvictedTask`** — 쫓겨난 작업에 클라이언트에서 부르면 `requeued`가 무엇이고 실행이 돌아오는가.
6. **spawn 게이트의 임계값** — v0.80.0은 죽는다(기지), v0.107.0은 된다(기지). **중간 태그 한두 개를 선택적으로** 재서 좁힌다.

P1–P6의 교훈이 그대로 걸린다: **수용 ≠ 동작**, **부정 증명에는 대조군**, **실행별 사실은 id로 짝짓는다**, **원시 스트림은 반드시 시간 제한 안에서 열고 요청을 먼저 큐에 넣는다**, **sleep·대기는 5초 이상**.

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일을 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다. 뒤 태스크들은 그 절의 **결론 (a)–(g)** 를 근거로 분기한다.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/spike_p7.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: 이 계획 파일의 「Task 0 스파이크 결과」 절 (**남긴다**)

- [ ] 디스크를 본다. 10 GiB 미만이면 멈추고 보고한다.
  ```sh
  df -h /
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(알파벳 순서, `sticky` 앞):
  ```rust
  #[path = "engine/spike_p7.rs"]
  mod spike_p7;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p7.rs`를 만든다. **머리말과 원시 배선부터.** P6의 스파이크 배선을 다시 쓴다(그 파일은 지워졌다) — 다른 점은 **워크플로가 둘**(durable 부모 하나, 평범한 자식 하나)이고 워커가 **두 액션을 다 서비스한다**는 것이다:
  ```rust
  //! P7 Task 0 spike: what the engine really does with `trigger_runs` and
  //! `evict_invocation` on `/v1.V1Dispatcher/DurableTask` — how many log
  //! nodes a spawn consumes, whether a replayed spawn hands back the same
  //! run ids (and whether that turns on the node or on `child_index`), what
  //! shape a child's result arrives in, whether an eviction really gets the
  //! task re-assigned, what `GetRunDetails` shows for an evicted task,
  //! whether `server_evict` ever appears, and what `RestoreEvictedTask`
  //! does.
  //!
  //! Everything here is raw protocol: the SDK cannot spawn from a durable
  //! handler yet, so the workflows, the worker, the action stream and the
  //! reports are all built by hand. Deleted once its findings are recorded
  //! in `docs/plans/2026-09-25-p7-durable-extensions.md`.

  use std::collections::HashMap;
  use std::time::{Duration, Instant, SystemTime};

  use hatchet_client::{
      Client,
      hatchet_proto::{
          prost_types::Timestamp,
          root::{
              AssignedAction, RestoreEvictedTaskRequest, StepActionEvent, StepActionEventType,
              WorkerListenRequest, WorkerRegisterRequest, dispatcher_client::DispatcherClient,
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
  /// "never answered" and carries on. Not a failure budget: a stream with
  /// nothing to say holds its response headers back (P4/P5/P6).
  const OPEN_BUDGET: Duration = Duration::from_secs(30);

  /// How long a probe waits for one expected durable response.
  const RESPONSE_BUDGET: Duration = Duration::from_secs(45);

  /// How long a probe waits for the engine to assign a task. v0.80.0 was
  /// measured taking 20 s for a run's first assignment.
  const ASSIGN_BUDGET: Duration = Duration::from_secs(90);

  /// How long a probe waits for a *re*-assignment after an eviction. P6
  /// measured 28.7–30.2 s for a dead worker; an eviction may differ, so
  /// this is four times the largest known figure.
  const REASSIGN_BUDGET: Duration = Duration::from_secs(120);

  /// Every durable sleep here. Well past the five-second floor P2 set.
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

- [ ] 같은 파일에 **원시 워커**를 더한다. P6의 것과 같되 **자식 워크플로를 하나 더 선언하고 그 액션도 등록한다**:
  ```rust
  /// One durable parent workflow, one ordinary child workflow, and the raw
  /// worker that serves both.
  struct Spike {
      client: Client,
      channel: Channel,
      /// `<namespace><name>`: the durable parent.
      parent: String,
      parent_action: String,
      /// `<namespace><name>-child`: an ordinary one-task workflow.
      child: String,
      child_action: String,
      worker_id: String,
      assigned: mpsc::UnboundedReceiver<AssignedAction>,
      heartbeat: tokio_util::sync::CancellationToken,
  }

  impl Spike {
      async fn start(engine: &harness::Engine, name: &str) -> Self {
          let namespace = harness::namespace(name);
          let client = engine.client(&namespace);
          let channel = channel(engine).await;
          let prefix = client.config().namespace().to_string();
          let parent = format!("{prefix}{}", name.to_lowercase());
          let parent_action = format!("{parent}:run");
          let child = format!("{parent}-child");
          let child_action = format!("{child}:run");

          let mut admin = AdminServiceClient::new(channel.clone());
          admin
              .put_workflow(authed(
                  v1::CreateWorkflowVersionRequest {
                      name: parent.clone(),
                      tasks: vec![v1::CreateTaskOpts {
                          readable_id: "run".to_string(),
                          action: parent_action.clone(),
                          inputs: "{}".to_string(),
                          timeout: "900s".to_string(),
                          retries: 0,
                          is_durable: true,
                          slot_requests: HashMap::from([("durable".to_string(), 1)]),
                          ..Default::default()
                      }],
                      ..Default::default()
                  },
                  &client,
              ))
              .await
              .expect("the engine accepts the durable parent");
          admin
              .put_workflow(authed(
                  v1::CreateWorkflowVersionRequest {
                      name: child.clone(),
                      tasks: vec![v1::CreateTaskOpts {
                          readable_id: "run".to_string(),
                          action: child_action.clone(),
                          inputs: "{}".to_string(),
                          timeout: "300s".to_string(),
                          retries: 0,
                          ..Default::default()
                      }],
                      ..Default::default()
                  },
                  &client,
              ))
              .await
              .expect("the engine accepts the child");

          let worker_id = DispatcherClient::new(channel.clone())
              .register(authed(
                  WorkerRegisterRequest {
                      worker_name: format!("spike-{name}"),
                      actions: vec![parent_action.clone(), child_action.clone()],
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

          Self {
              client,
              channel,
              parent,
              parent_action,
              child,
              child_action,
              worker_id,
              assigned,
              heartbeat,
          }
      }

      /// Triggers the durable parent and returns its workflow run id.
      async fn trigger_parent(&self) -> String {
          WorkflowServiceClient::new(self.channel.clone())
              .trigger_workflow(authed(
                  v1::TriggerWorkflowRequest {
                      name: self.parent.clone(),
                      input: "{}".to_string(),
                      ..Default::default()
                  },
                  &self.client,
              ))
              .await
              .expect("the engine triggers the parent")
              .into_inner()
              .workflow_run_id
      }

      /// The next START_STEP_RUN for `action`, reported STARTED as a real
      /// worker does. Everything else is printed and skipped.
      async fn assignment(&mut self, what: &str, action_id: &str, budget: Duration) -> AssignedAction {
          let since = Instant::now();
          loop {
              let next = tokio::time::timeout(budget, self.assigned.recv())
                  .await
                  .unwrap_or_else(|_| panic!("[{what}] no assignment within {budget:?}"))
                  .expect("the action stream stays open");
              println!(
                  "[{what}] action_type={} action={} task_run={} invocation={:?} retry={} after {:?}",
                  next.action_type,
                  next.action_id,
                  next.task_run_external_id,
                  next.durable_task_invocation_count,
                  next.retry_count,
                  since.elapsed(),
              );
              // 0 = START_STEP_RUN.
              if next.action_type == 0 && next.action_id == action_id {
                  self.report(&next, StepActionEventType::StepEventTypeStarted, String::new())
                      .await;
                  return next;
              }
          }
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
      async fn stream(&self, what: &str) -> Stream {
          let (requests, rx) = mpsc::channel(16);
          // Queued *before* the call is awaited: the engine sends no
          // response headers until the worker has said something (P6).
          requests
              .send(DurableTaskRequest {
                  message: Some(durable_task_request::Message::RegisterWorker(
                      v1::DurableTaskRequestRegisterWorker {
                          worker_id: self.worker_id.clone(),
                      },
                  )),
              })
              .await
              .expect("room in a fresh channel");
          let call = V1DispatcherClient::new(self.channel.clone())
              .durable_task(authed(ReceiverStream::new(rx), &self.client));
          let responses = tokio::time::timeout(OPEN_BUDGET, call)
              .await
              .unwrap_or_else(|_| panic!("[{what}] DurableTask never answered within {OPEN_BUDGET:?}"))
              .unwrap_or_else(|status| panic!("[{what}] DurableTask refused: {status:?}"))
              .into_inner();
          Stream {
              what: what.to_string(),
              requests,
              responses,
          }
      }

      fn die(&self) {
          self.heartbeat.cancel();
      }
  }

  /// One open `DurableTask` stream, with every frame printed as it moves.
  struct Stream {
      what: String,
      requests: mpsc::Sender<DurableTaskRequest>,
      responses: Streaming<DurableTaskResponse>,
  }

  impl Stream {
      async fn send(&self, message: durable_task_request::Message) {
          println!("[{}] -> {message:?}", self.what);
          self.requests
              .send(DurableTaskRequest {
                  message: Some(message),
              })
              .await
              .expect("the durable stream takes the request");
      }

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
                  println!(
                      "[{}] <- STREAM ERROR {:?}: {}",
                      self.what,
                      status.code(),
                      status.message()
                  );
                  None
              }
              Ok(Ok(Some(response))) => {
                  println!("[{}] <- after {:?}: {:?}", self.what, since.elapsed(), response.message);
                  response.message
              }
          }
      }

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

      /// Keeps announcing the entries this stream waits for, once a second,
      /// which both engines were measured requiring (P6 conclusion (d)).
      fn announce(&self, worker_id: &str, entries: Vec<v1::DurableTaskAwaitedCompletedEntry>) {
          let (requests, worker_id) = (self.requests.clone(), worker_id.to_string());
          tokio::spawn(async move {
              loop {
                  let status = DurableTaskRequest {
                      message: Some(durable_task_request::Message::WorkerStatus(
                          v1::DurableTaskWorkerStatusRequest {
                              worker_id: worker_id.clone(),
                              waiting_entries: entries.clone(),
                          },
                      )),
                  };
                  if requests.send(status).await.is_err() {
                      return;
                  }
                  tokio::time::sleep(Duration::from_secs(1)).await;
              }
          });
      }
  }

  /// A `trigger_runs` request for `count` children of `action`, with the
  /// child fields the official SDKs fill (`sdks/go/durable_child.go:194-203`,
  /// `sdks/python/.../context.py:1043-1058`).
  fn trigger_runs(
      action: &AssignedAction,
      workflow: &str,
      parent_run_id: &str,
      first_child_index: i32,
      count: i32,
  ) -> durable_task_request::Message {
      durable_task_request::Message::TriggerRuns(v1::DurableTaskTriggerRunsRequest {
          invocation_count: action.durable_task_invocation_count.unwrap_or(1).max(1),
          durable_task_external_id: action.task_run_external_id.clone(),
          trigger_opts: (0..count)
              .map(|offset| v1::TriggerWorkflowRequest {
                  name: workflow.to_string(),
                  input: format!(r#"{{"n":{offset}}}"#),
                  parent_id: Some(parent_run_id.to_string()),
                  parent_task_run_external_id: Some(action.task_run_external_id.clone()),
                  child_index: Some(first_child_index + offset),
                  ..Default::default()
              })
              .collect(),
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
      }
  }

  fn wait_for(
      action: &AssignedAction,
      conditions: v1::DurableEventListenerConditions,
  ) -> durable_task_request::Message {
      durable_task_request::Message::WaitFor(v1::DurableTaskWaitForRequest {
          invocation_count: action.durable_task_invocation_count.unwrap_or(1).max(1),
          durable_task_external_id: action.task_run_external_id.clone(),
          wait_for_conditions: Some(conditions),
          label: None,
      })
  }

  fn entry(reference: &DurableEventLogEntryRef) -> v1::DurableTaskAwaitedCompletedEntry {
      v1::DurableTaskAwaitedCompletedEntry {
          durable_task_external_id: reference.durable_task_external_id.clone(),
          branch_id: reference.branch_id,
          node_id: reference.node_id,
          invocation_count: reference.invocation_count,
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
  > **주의:** 생성 코드의 필드 이름이 다르면(특히 `v1::UserEventMatchCondition`·`v1::CreateTaskOpts`) **추측하지 말고 `crates/hatchet-proto/src/gen/v1.rs`를 열어 확인한다.** `or_group_id`는 조건이 하나여도 UUID를 채워 보낸다(P2의 `to_proto`와 같은 모양).

- [ ] **Probe A — `trigger_runs`의 ack와 노드 소비, 그리고 재실행 결정성**(이 단계에서 가장 중요한 칸):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_a_trigger_runs_ack_and_replay() {
      let engine = harness::engine().await;
      if harness::requested_version() == "v0.80.0" {
          // Known from P6 (conclusion (h)): the request kills the stream
          // here. Probe E re-measures that on purpose; this probe would
          // learn nothing more.
          println!("[A] skipped on v0.80.0 — see probe E");
          return;
      }
      let mut spike = Spike::start(engine, "spike-a").await;
      let run = spike.trigger_parent().await;
      println!("[A] parent run={run}");
      let action = spike.assignment("A", &spike.parent_action.clone(), ASSIGN_BUDGET).await;
      let mut stream = spike.stream("A").await;
      let _ = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::RegisterWorker(ack) => Some(ack.worker_id.clone()),
              _ => None,
          })
          .await;

      // One child first: how many nodes does one request consume, and which
      // node number does it land on?
      stream.send(trigger_runs(&action, &spike.child, &run, 0, 1)).await;
      let one = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::TriggerRunsAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await
          .expect("a trigger_runs ack");
      println!("[A] one child: {one:?}");

      // Then three in one request: one node for the request, or one per
      // entry? And are the ids in the order the triggers were sent?
      stream.send(trigger_runs(&action, &spike.child, &run, 1, 3)).await;
      let three = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::TriggerRunsAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await
          .expect("a trigger_runs ack for three");
      println!("[A] three children: {three:?}");

      // The replay question, without killing anything: a *second*
      // invocation is not needed to ask it — the engine matches by position
      // in the log, so re-sending the same requests on a fresh stream of
      // the same invocation would make *new* nodes (P6 conclusion (d)).
      // So the honest test is the real one: evict this invocation, let the
      // engine assign it again, and replay the same two requests at the
      // same positions.
      stream
          .send(durable_task_request::Message::EvictInvocation(
              v1::DurableTaskEvictInvocationRequest {
                  invocation_count: action.durable_task_invocation_count.unwrap_or(1).max(1),
                  durable_task_external_id: action.task_run_external_id.clone(),
                  reason: Some("spike A: forcing a replay".to_string()),
              },
          ))
          .await;
      let acked = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::EvictionAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await;
      println!("[A] eviction_ack: {acked:?}");

      // The re-assignment, and the replay on a fresh stream.
      let again = spike
          .assignment("A-replay", &spike.parent_action.clone(), REASSIGN_BUDGET)
          .await;
      println!(
          "[A] re-assigned: same task_run={} invocation={:?}",
          again.task_run_external_id == action.task_run_external_id,
          again.durable_task_invocation_count,
      );
      let mut replay = spike.stream("A-replay").await;
      let _ = replay.next(RESPONSE_BUDGET).await;

      // Position 1: the same request, the same child_index.
      replay.send(trigger_runs(&again, &spike.child, &run, 0, 1)).await;
      let one_again = replay
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::TriggerRunsAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await;
      println!("[A] replayed position 1 (same child_index): {one_again:?}");

      // Position 2: the same request shape, but child_index shifted by 100.
      // If the run ids still match the first attempt's, determinism is
      // node-based; if they are new ones, it is child_index-based.
      replay.send(trigger_runs(&again, &spike.child, &run, 101, 3)).await;
      let three_again = replay
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::TriggerRunsAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await;
      println!("[A] replayed position 2 (child_index +100): {three_again:?}");
      println!(
          "[A] SAME IDS? one={:?} three={:?}",
          one_again.as_ref().map(|ack| ack
              .run_entries
              .iter()
              .map(|entry| entry.workflow_run_external_id.clone())
              .collect::<Vec<_>>()),
          three_again.as_ref().map(|ack| ack
              .run_entries
              .iter()
              .map(|entry| entry.workflow_run_external_id.clone())
              .collect::<Vec<_>>()),
      );

      while replay.next(Duration::from_secs(10)).await.is_some() {}
      spike.die();
  }
  ```
  표에 옮길 것: 요청 하나(자식 하나)의 `run_entries` 길이·`node_id`·`branch_id`, 요청 하나(자식 셋)의 `run_entries` 길이와 **노드 번호가 하나인지 셋인지**, 재실행에서 **같은 id가 왔는지**(위치별로), **`child_index`를 바꿨을 때 달라졌는지**, `eviction_ack`와 재배정까지의 시간·`invocation_count`.

- [ ] **Probe B — 자식 결과가 어떻게 오는가**(성공·실패 둘 다):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_b_child_results() {
      let engine = harness::engine().await;
      if harness::requested_version() == "v0.80.0" {
          println!("[B] skipped on v0.80.0 — trigger_runs kills the stream there");
          return;
      }
      let mut spike = Spike::start(engine, "spike-b").await;
      let run = spike.trigger_parent().await;
      let parent_action = spike.parent_action.clone();
      let child_action = spike.child_action.clone();
      let action = spike.assignment("B", &parent_action, ASSIGN_BUDGET).await;
      let mut stream = spike.stream("B").await;
      let _ = stream.next(RESPONSE_BUDGET).await;

      // Two children in one request: one will succeed, one will fail.
      stream.send(trigger_runs(&action, &spike.child, &run, 0, 2)).await;
      let ack = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::TriggerRunsAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await
          .expect("a trigger_runs ack");
      println!("[B] ack={ack:?}");

      // Announce the entries the ack named, at 1 Hz, exactly as the SDK
      // does: without it the completions do not come (P6 conclusion (d)).
      let waiting: Vec<_> = ack
          .run_entries
          .iter()
          .map(|run_entry| v1::DurableTaskAwaitedCompletedEntry {
              durable_task_external_id: action.task_run_external_id.clone(),
              branch_id: run_entry.branch_id,
              node_id: run_entry.node_id,
              invocation_count: action.durable_task_invocation_count.unwrap_or(1).max(1),
          })
          .collect();
      stream.announce(&spike.worker_id, waiting);

      // Run the two children on this same raw worker: the first completes
      // with a distinctive output, the second fails with a message.
      for which in 0..2 {
          let child = spike
              .assignment(&format!("B-child-{which}"), &child_action, ASSIGN_BUDGET)
              .await;
          if which == 0 {
              spike
                  .report(
                      &child,
                      StepActionEventType::StepEventTypeCompleted,
                      r#"{"from":"child","n":0}"#.to_string(),
                  )
                  .await;
          } else {
              spike
                  .report(
                      &child,
                      StepActionEventType::StepEventTypeFailed,
                      "the child said no".to_string(),
                  )
                  .await;
          }
      }

      // And now: what arrives on the durable stream, with which ref?
      for nth in 0..2 {
          let completed = stream
              .next_matching(RESPONSE_BUDGET, |message| match message {
                  durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
                  _ => None,
              })
              .await;
          match completed {
              Some(done) => println!(
                  "[B] completion {nth}: ref={:?} is_failure={} error={:?} payload={}",
                  done.r#ref,
                  done.is_failure,
                  done.error_message,
                  String::from_utf8_lossy(&done.payload),
              ),
              None => println!("[B] completion {nth}: none within {RESPONSE_BUDGET:?}"),
          }
      }

      spike
          .report(&action, StepActionEventType::StepEventTypeCompleted, "{}".to_string())
          .await;
      while stream.next(Duration::from_secs(10)).await.is_some() {}
      spike.die();
  }
  ```
  표에 옮길 것: 완료의 `ref`가 **run entry의 node/branch와 같은지**, 성공한 자식의 `payload` **원문 전체**(자식 출력 그대로인가 `{"<readable id>": …}` 봉투인가 `{"CREATE": …}`인가), 실패한 자식의 `is_failure`·`error_message` 원문, 완료가 **띄운 순서대로** 오는지.

- [ ] **Probe C — `evict_invocation` 뒤에 실제로 무슨 일이 나는가**(대기 중 eviction, 재배정, `details()`, `server_evict`):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_c_eviction_round_trip() {
      let engine = harness::engine().await;
      let mut spike = Spike::start(engine, "spike-c").await;
      let run = spike.trigger_parent().await;
      let parent_action = spike.parent_action.clone();
      let action = spike.assignment("C", &parent_action, ASSIGN_BUDGET).await;
      let mut stream = spike.stream("C").await;
      let _ = stream.next(RESPONSE_BUDGET).await;

      // Park on an event that nothing has pushed yet: the situation an
      // eviction policy is for.
      let key = format!("{}approve", spike.client.config().namespace());
      stream.send(wait_for(&action, event_conditions(&key))).await;
      let reference = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await
          .expect("a wait_for ack");
      stream.announce(&spike.worker_id, vec![entry(&reference)]);

      // Evict it, as the worker's eviction manager will.
      let evicted_at = Instant::now();
      stream
          .send(durable_task_request::Message::EvictInvocation(
              v1::DurableTaskEvictInvocationRequest {
                  invocation_count: reference.invocation_count,
                  durable_task_external_id: action.task_run_external_id.clone(),
                  reason: Some("Wait TTL (1s) exceeded while waiting on user_event(approve)".to_string()),
              },
          ))
          .await;
      let acked = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::EvictionAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await;
      println!("[C] eviction_ack after {:?}: {acked:?}", evicted_at.elapsed());

      // What does the engine say about the run while it is evicted?
      let details = spike.client.runs().details(&run).await;
      match &details {
          Ok(details) => {
              println!("[C] details while evicted: status={:?} is_evicted={}", details.status(), details.is_evicted());
              for (name, task) in details.tasks() {
                  println!("[C]   task {name}: status={:?} is_evicted={}", task.status(), task.is_evicted());
              }
          }
          Err(error) => println!("[C] details failed: {error}"),
      }

      // Does anything at all arrive on this stream afterwards — in
      // particular `server_evict`, which P6 never saw? Twenty seconds of
      // silence is itself the observation.
      while stream.next(Duration::from_secs(20)).await.is_some() {}

      // Now release the wait and see whether the engine hands the task back
      // out: to this worker, with which invocation count, how long after.
      spike
          .client
          .events()
          .push("approve", &serde_json::json!({"by": "spike"}))
          .await
          .expect("the engine takes the event");
      let released = Instant::now();
      let again = tokio::time::timeout(
          REASSIGN_BUDGET,
          spike.assignment("C-again", &parent_action, REASSIGN_BUDGET),
      )
      .await;
      match &again {
          Ok(action) => println!(
              "[C] re-assigned {:?} after the event: invocation={:?} retry={} same_task_run={}",
              released.elapsed(),
              action.durable_task_invocation_count,
              action.retry_count,
              action.task_run_external_id,
          ),
          Err(_) => println!("[C] NOT re-assigned within {REASSIGN_BUDGET:?} of the event"),
      }

      // And on the replay: is the completed wait answered at once?
      if let Ok(again) = &again {
          let mut replay = spike.stream("C-replay").await;
          let _ = replay.next(RESPONSE_BUDGET).await;
          let sent = Instant::now();
          replay.send(wait_for(again, event_conditions(&key))).await;
          let ack = replay
              .next_matching(RESPONSE_BUDGET, |message| match message {
                  durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
                  _ => None,
              })
              .await;
          println!("[C] replayed wait ack: {ack:?}");
          if let Some(reference) = ack {
              replay.announce(&spike.worker_id, vec![entry(&reference)]);
              let completed = replay
                  .next_matching(RESPONSE_BUDGET, |message| match message {
                      durable_task_response::Message::EntryCompleted(done) => Some(done.clone()),
                      _ => None,
                  })
                  .await;
              println!(
                  "[C] replayed wait completed after {:?}: {:?}",
                  sent.elapsed(),
                  completed.map(|done| String::from_utf8_lossy(&done.payload).into_owned()),
              );
          }
      }
      spike.die();
  }
  ```
  표에 옮길 것: `eviction_ack`의 지연·모양, eviction 직후 `details()`의 **실행 상태·`is_evicted`**(그리고 작업별 값), **`server_evict`가 왔는지**(20초 관찰), 이벤트 push 뒤 재배정 여부·지연·`invocation_count`·`retry_count`, 재실행에서 끝난 대기가 즉시 답해지는지. **두 버전 모두 잰다**(v0.80.0에서도 `evict_invocation`은 `EvictionAck`를 준다 — P6 Probe H).

- [ ] **Probe D — `RestoreEvictedTask`**(누가 부르는지 소스에 없다):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_d_restore_evicted_task() {
      let engine = harness::engine().await;
      let mut spike = Spike::start(engine, "spike-d").await;
      let run = spike.trigger_parent().await;
      let parent_action = spike.parent_action.clone();
      let action = spike.assignment("D", &parent_action, ASSIGN_BUDGET).await;
      let mut stream = spike.stream("D").await;
      let _ = stream.next(RESPONSE_BUDGET).await;

      // Park, evict, and then ask the engine to restore it.
      stream.send(wait_for(&action, sleep_conditions(Duration::from_secs(600)))).await;
      let reference = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await
          .expect("a wait_for ack");
      stream.announce(&spike.worker_id, vec![entry(&reference)]);
      stream
          .send(durable_task_request::Message::EvictInvocation(
              v1::DurableTaskEvictInvocationRequest {
                  invocation_count: reference.invocation_count,
                  durable_task_external_id: action.task_run_external_id.clone(),
                  reason: Some("spike D".to_string()),
              },
          ))
          .await;
      let _ = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::EvictionAck(ack) => Some(ack.clone()),
              _ => None,
          })
          .await;

      // The call nobody in the official repo makes.
      let restored = DispatcherClient::new(spike.channel.clone())
          .restore_evicted_task(authed(
              RestoreEvictedTaskRequest {
                  task_run_external_id: action.task_run_external_id.clone(),
              },
              &spike.client,
          ))
          .await;
      match &restored {
          Ok(response) => println!("[D] RestoreEvictedTask → requeued={}", response.get_ref().requeued),
          Err(status) => println!("[D] RestoreEvictedTask refused {:?}: {}", status.code(), status.message()),
      }

      // Did it actually bring the task back — and on a task that was never
      // evicted, what does it say? (The control: a fresh run's task.)
      let restarted = Instant::now();
      let again = tokio::time::timeout(
          REASSIGN_BUDGET,
          spike.assignment("D-again", &parent_action, REASSIGN_BUDGET),
      )
      .await;
      println!(
          "[D] after restore, re-assigned within {:?}: {:?}",
          restarted.elapsed(),
          again.as_ref().map(|action| action.durable_task_invocation_count),
      );
      let control = DispatcherClient::new(spike.channel.clone())
          .restore_evicted_task(authed(
              RestoreEvictedTaskRequest {
                  task_run_external_id: format!("{}", uuid()),
              },
              &spike.client,
          ))
          .await;
      println!("[D] control (an id that is not evicted): {control:?}");
      println!("[D] parent run was {run}");
      spike.die();
  }
  ```
  표에 옮길 것: `requeued` 값, 호출이 거부되는지(어떤 코드로), **부른 뒤 실제로 재배정되는지**(부르지 않은 Probe C와 견준다), 없는/쫓겨나지 않은 id로 불렀을 때의 답. **두 버전 모두.**

- [ ] **Probe E — `trigger_runs` 게이트의 임계값**(판별 프로브):
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spike_e_trigger_runs_gate() {
      let engine = harness::engine().await;
      let mut spike = Spike::start(engine, "spike-e").await;
      let run = spike.trigger_parent().await;
      let parent_action = spike.parent_action.clone();
      let action = spike.assignment("E", &parent_action, ASSIGN_BUDGET).await;
      let mut stream = spike.stream("E").await;
      let _ = stream.next(RESPONSE_BUDGET).await;

      // A wait first, so "the stream still works" has a control.
      stream.send(wait_for(&action, sleep_conditions(SLEEP))).await;
      let before = stream
          .next_matching(RESPONSE_BUDGET, |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await;
      println!("[E] wait before trigger_runs: {before:?}");

      stream.send(trigger_runs(&action, &spike.child, &run, 0, 1)).await;
      let answer = stream.next(RESPONSE_BUDGET).await;
      println!("[E] answer to trigger_runs on {}: {answer:?}", engine.version());

      // The control that tells "the engine refused the request" from "the
      // engine killed the stream": can anything else still be sent?
      stream.send(wait_for(&action, sleep_conditions(SLEEP))).await;
      let after = stream
          .next_matching(Duration::from_secs(20), |message| match message {
              durable_task_response::Message::WaitForAck(ack) => ack.r#ref.clone(),
              _ => None,
          })
          .await;
      println!("[E] wait AFTER trigger_runs: {after:?} (None here means the stream is gone)");
      spike.die();
  }
  ```
  **그리고 (선택) 중간 태그 좁히기.** 비싸지 않다면(이미지 pull 한 번, 5분 안), `HATCHET_LITE_VERSION=v0.90.0`과 `v0.100.0`으로 **이 프로브 하나만** 돌려 임계값을 좁힌다. 태그가 ghcr에 없으면 그대로 기록하고 넘어간다:
  ```sh
  docker manifest inspect ghcr.io/hatchet-dev/hatchet/hatchet-lite:v0.90.0 >/dev/null 2>&1 && echo present || echo absent
  docker manifest inspect ghcr.io/hatchet-dev/hatchet/hatchet-lite:v0.100.0 >/dev/null 2>&1 && echo present || echo absent
  bash -c 'HATCHET_LITE_VERSION=v0.90.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_e --test-threads=1 --nocapture > /tmp/p7-spike-90.log 2>&1' &
  ```
  **이것은 선택 사항이다.** 못 재면 `DURABLE_SPAWN_MIN_ENGINE_VERSION`을 **실측된 상한 v0.107.0**에 두고, 그 이유를 상수의 rustdoc과 이월에 적는다(`IDEMPOTENCY_MIN_ENGINE_VERSION`이 같은 선례다 — `version.rs:8-16`).

- [ ] **Probe F — v0.80.0의 eviction이 실제로 재배정으로 이어지는가**(Probe C의 v0.80.0 판독을 따로 적는다). 코드는 Probe C 그대로이고, **두 버전에서 각각 돌려** 표의 두 열을 채운다. v0.80.0에서 `evict_invocation`이 ack만 주고 재배정이 없다면, **eviction 정책은 v0.80.0에서 "슬롯만 비우고 실행은 잃는" 셈**이므로 그 사실이 곧바로 rustdoc·README의 경고가 된다.

- [ ] **두 버전을 백그라운드로 돌리고 로그를 본다**(한 번에 하나씩, 프로브를 필터로 좁혀서):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p7 --test-threads=1 --nocapture > /tmp/p7-spike-107.log 2>&1' &
  # 몇 분마다
  tail -60 /tmp/p7-spike-107.log
  bash -c 'HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p7 --test-threads=1 --nocapture > /tmp/p7-spike-80.log 2>&1' &
  ```

- [ ] **「Task 0 스파이크 결과」 절의 표를 채우고 결론 (a)–(g)를 쓴다.** 관찰만 적는다. 돌리지 못한 칸은 `미실측`.

- [ ] 스파이크를 지운다:
  ```sh
  rm crates/hatchet-integration-tests/tests/engine/spike_p7.rs
  ```
  그리고 `crates/hatchet-integration-tests/tests/engine.rs`의 모듈 선언을 되돌린다.

- [ ] 검사(`cargo fmt --all --check`, `cargo clippy …`, `cargo test --workspace …`) + `git add -A`

---

## Task 0 스파이크 결과

> **채우는 규칙:** 관찰만 적는다. 돌리지 못한 칸은 `미실측`. **수용(`요청이 거부되지 않았다`)과 동작(`완료가 왔다`)을 절대 한 줄에 섞지 않는다.** 결론 (a)–(g)는 뒤 태스크가 근거로 삼으므로 **관찰에서 곧바로 따라 나오는 것만** 적는다.

> **실측 환경:** `crates/hatchet-integration-tests/tests/engine/spike_p7.rs`(태스크 끝에 삭제), 원시 `V1Dispatcher.DurableTask` + `Dispatcher` 호출. 부모는 `CreateTaskOpts{is_durable: true, slot_requests:{"durable":1}}`, 자식은 평범한 한 작업짜리 워크플로, 워커는 `slot_config{"default":10,"durable":1000}`으로 **두 액션을 모두** 서비스한다. 두 버전을 각각 별도 프로세스(별도 엔진)로 돌렸다.

### Probe A — `trigger_runs`의 ack와 재실행 결정성

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 자식 하나짜리 요청의 `run_entries` 길이 / `node_id` / `branch_id` | 1 / `node_id=1` / `branch_id=1` | 1 / `node_id=1` / `branch_id=1` — **단 `workflow_run_external_id`가 빈 문자열** |
| 자식 셋짜리 요청의 `run_entries` 길이 / 노드 번호들 | 3 / `node_id` **2, 3, 4**(`branch_id` 전부 1) → **`trigger_opts` 항목마다 노드 하나** | 3 / `node_id` **2, 3, 4** — 노드 소비는 같고 **id는 셋 다 빈 문자열** |
| `run_entries`의 순서가 `trigger_opts` 순서와 같은가 | 같다(입력 `{"n":0..2}`·`child_index` 1..3과 짝이 맞는다) | 같다(노드 번호 기준; id가 비어 있어 id로는 확인 불가) |
| `eviction_ack` → 재배정까지 / `invocation_count` | **7.71초**(그 중 6초는 대기 중이던 sleep) / `invocation_count=2`, 같은 `task_run` | **6.43초** / `invocation_count=2`, 같은 `task_run` |
| 재실행 위치 1(같은 `child_index`)에서 **같은 `workflow_run_external_id`** 가 오는가 | **온다** — `node_id=1`, id가 첫 시도와 동일 | 둘 다 빈 문자열이라 **판별 불가**(노드는 1로 같다) |
| 재실행 위치 2(`child_index`를 +100)에서 같은 id가 오는가 | **온다** — `node_id` 2,3,4, id 셋 다 첫 시도와 동일. **`child_index`를 바꿔도 달라지지 않는다** | 노드는 2,3,4로 같다; id는 빈 문자열 |
| 같은 invocation 안에서 **같은 `child_index`를 새 위치에 다시 보내면** | **원래 노드(`node_id=1`)와 원래 id가 그대로 돌아온다** — 새 노드를 만들지 않는다 | **새 노드(`node_id=5`)를 만든다** — `child_index` 중복 제거가 없다 |
| 대조군: 같은 위치에 **새 `child_index`(50)** | 새 노드 `node_id=5` + 새 id | 새 노드 `node_id=6` + 빈 id |
| 결정성의 축(노드 / `child_index` / 둘 다) | **둘 다, 층이 다르다.** 재실행(새 invocation)은 **노드 위치**로 재생되고(`child_index`를 바꿔도 같은 id), 한 invocation 안의 중복 요청은 **`child_index`** 로 접힌다 | **노드만.** 재실행은 노드 위치로 재생되지만 `child_index` 중복 제거가 없다 |

ack 원문(v0.107.0, 자식 셋):

```
TriggerRunsAck(DurableTaskEventTriggerRunsAckResponse {
  durable_task_external_id: "b2d7f7a5-7bf0-488b-aaae-cc99c6cfa8c6", invocation_count: 1,
  run_entries: [
    DurableTaskRunAckEntry { node_id: 2, branch_id: 1, workflow_run_external_id: "7087f157-bfab-451d-8a09-d821ce93635c" },
    DurableTaskRunAckEntry { node_id: 3, branch_id: 1, workflow_run_external_id: "1fd1155c-11a4-4cc8-b748-dc76d579d3ee" },
    DurableTaskRunAckEntry { node_id: 4, branch_id: 1, workflow_run_external_id: "eca77e84-292a-41fc-a15a-982d9703a01e" }]})
```

같은 요청의 v0.80.0 답(**id가 전부 빈 문자열**):

```
TriggerRunsAck(DurableTaskEventTriggerRunsAckResponse {
  durable_task_external_id: "a71c1a59-02a8-40af-be00-ca45cc005c1e", invocation_count: 1,
  run_entries: [
    DurableTaskRunAckEntry { node_id: 2, branch_id: 1, workflow_run_external_id: "" },
    DurableTaskRunAckEntry { node_id: 3, branch_id: 1, workflow_run_external_id: "" },
    DurableTaskRunAckEntry { node_id: 4, branch_id: 1, workflow_run_external_id: "" }]})
```

ack 지연: v0.107.0 12–48 ms, v0.80.0 8–18 ms.

### Probe B — 자식 결과의 모양

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 완료의 `ref`가 run entry의 `node_id`/`branch_id`와 같은가 | **같다.** `ref`는 `{durable_task_external_id: 부모 task run, invocation_count, branch_id, node_id}`로 run entry의 node/branch를 그대로 쓴다 | **같다** |
| 자식이 실제로 만들어지는가(대조) | 만들어진다 — 자식 액션이 워커에 배정된다 | **만들어진다** — ack의 id가 비어 있어도 자식 실행은 생기고 배정된다 |
| 성공한 자식의 `payload` **원문 전체** | `{"from":"child","n":0}` — 워커가 보낸 `event_payload` **그대로**. 봉투가 **없다**(`{"run": …}`도 `{"CREATE": …}`도 아니다) | `{"from":"child","n":0}` — 같다 |
| 실패한 자식의 `is_failure` / `error_message` 원문 | `is_failure=true`, `error_message=Some("the child said no")`(워커가 보낸 실패 문자열 그대로), `payload`는 빈 바이트열 | **`is_failure=false`, `error_message=None`, `payload`가 빈 바이트열** — 실패가 실패로 오지 않는다 |
| 완료가 띄운 순서대로 오는가 / 지연 | **아니다 — 끝난 순서대로 온다**(먼저 끝난 자식의 노드가 먼저 왔다). 첫 완료까지 193 ms | 같다(끝난 순서) |
| `worker_status` 없이도 오는가(대조: P6 결론 (d)) | 미실측(항상 1 Hz로 알렸다) | 미실측 |
| 같은 엔트리가 **다시** 오는가 | **온다.** `worker_status`가 이미 끝난 엔트리를 계속 알리면 **알릴 때마다(여기서는 1 Hz) 같은 `entry_completed`가 다시 온다**. 알림은 level-triggered다 | 같다 |
| 재전송된 payload의 바이트 | **첫 전달만 원문**이고, 재전송분은 Postgres `jsonb`로 정규화된다(`{"n": 0, "from": "child"}`) → **바이트 동등성에 기대면 안 된다** | 같다 |

### Probe C — eviction 한 바퀴

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `eviction_ack`의 지연 / 모양 | **5.58 ms** / `EvictionAck(DurableTaskEvictionAckResponse { invocation_count: 1, durable_task_external_id: "297b4d09-…" })` — `ref` 없음 | **4.74 ms** / 같은 모양 |
| eviction 직후 `details()`의 실행 상태 / `is_evicted` | `status=Running`, `is_evicted=true` | `status=Running`, `is_evicted=true` |
| 작업(`TaskRunDetail`)의 상태 / `is_evicted` | 작업 `run`: `status=Running`, `is_evicted=true` | 같다 |
| eviction 뒤 20초 동안 스트림에 온 것(**`server_evict`?**) | **아무것도 오지 않았다.** `server_evict`는 이 흐름에서 관찰되지 않았다 | **아무것도 오지 않았다** |
| 대기를 풀었을 때 재배정 여부 / 지연 / `invocation_count` / `retry_count` | **재배정된다.** 이벤트 push 뒤 **57 ms**, `invocation_count=2`, `retry_count=0`, 같은 `task_run_external_id` | **재배정된다.** **40 ms**, `invocation_count=2`, `retry_count=0`, 같은 id |
| 재실행에서 끝난 대기가 즉시 답해지는가 | **즉시.** 새 invocation에서 같은 `wait_for`를 보내면 `ref{invocation_count: 2, node_id: 1}`로 ack되고 **11.9 ms 만에** `entry_completed`가 온다. payload는 `{"CREATE": {"<namespace>approve": [{"by": "spike"}]}}` | **즉시**(5.5 ms), 같은 payload 모양 |
| 재배정 뒤 `details()` | `status=Running`, **`is_evicted=false`** — 플래그가 도로 내려간다 | 같다 |
| 대기가 **없는** invocation을 evict하면(Probe A 1차 실행의 대조) | **120초 안에 재배정되지 않았다** — 깨울 것이 없으면 돌아오지 않는다 | 미실측 |

### Probe D — `RestoreEvictedTask`

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 쫓겨난 작업에 부른 결과(`requeued` / 오류 코드) | `requeued=true`(오류 없음) | `requeued=true` |
| 부른 뒤 재배정이 일어나는가 / 지연 | **일어난다 — 21.9 ms 뒤**, `invocation_count=2`, `retry_count=0`, 같은 `task_run`. **600초짜리 sleep이 아직 걸린 채로도** 돌아온다 | **일어난다 — 18.9 ms 뒤**, 같은 값 |
| 쫓겨나지 않은(없는) id로 불렀을 때 | **무작위 UUID에도 `requeued=true`** 를 돌려준다(오류가 아니다) → **`requeued`는 판단 근거가 못 된다** | 같다 |

### Probe E — `trigger_runs` 게이트

| 관찰 | v0.107.0 | v0.100.0 | v0.95.0 | v0.90.0 | v0.85.0 | v0.80.0 |
|---|---|---|---|---|---|---|
| `trigger_runs`에 대한 응답 | `TriggerRunsAck`, `workflow_run_external_id` **채워짐** | 미실측 | `TriggerRunsAck`, id **채워짐**(`79ae1d20-…`) | `TriggerRunsAck`, id **채워짐**(`7f0e5873-…`) | `TriggerRunsAck`, id **채워짐**(`d0844669-…`) | `TriggerRunsAck`, **id가 빈 문자열** |
| 그 **뒤에** 보낸 `wait_for`가 ack되는가(스트림 생존) | ack된다(`node_id=3`) | 미실측 | ack된다(`node_id=3`) | ack된다(`node_id=3`) | ack된다(`node_id=3`) | **ack된다**(`node_id=3`) — **스트림은 죽지 않는다** |

> **P6 결론 (h)를 실측으로 뒤집는다.** P6은 "v0.80.0에서 `trigger_runs`가 스트림을 통째로 죽인다"고 적었지만, 이 스파이크에서 v0.80.0은 요청을 받아 **노드를 소비하고 ack까지 보내며 스트림을 유지**한다. 다른 것은 **ack의 `workflow_run_external_id`가 비어 있다**는 것뿐이다(자식 실행 자체는 만들어진다 — Probe B). 곧 v0.80.0의 문제는 "죽는다"가 아니라 **"조용히 쓸모가 없다"** 이다: SDK가 자식의 실행 id를 알 수 없다.

### 결론 (뒤 태스크가 이 줄들을 근거로 삼는다)

- **(a) `trigger_runs`의 노드 소비와 ack 짝짓기** — **`trigger_opts` 항목마다 로그 노드 하나**를 소비하고, `run_entries`는 **입력과 같은 순서**로 같은 개수만큼 온다(자식 셋 → `node_id` 2,3,4). ack는 `(durable_task_external_id, invocation_count)`로만 라우팅할 수 있다(`ref`가 없다). → 목의 기본 규칙(Task 2)은 **항목마다 `next_ref`를 한 번씩**(「Corrections」 12번의 기본안 그대로), `spawn_many`(Task 3)는 **ack의 `run_entries`를 입력 순서로 1:1** 짝짓고 길이가 다르면 오류로 본다.
- **(b) 재실행 결정성의 축** — **재실행은 노드 위치로 재생된다.** 새 invocation에서 같은 위치에 같은 요청을 보내면 **`child_index`를 바꿔도(+100) 같은 `workflow_run_external_id`가 그대로** 돌아왔다. `child_index`는 그 위에 얹힌 **같은 invocation 안의 중복 제거**로만 작동한다(같은 `child_index`를 새 위치에 다시 보내면 v0.107.0은 원래 노드·원래 id를 돌려준다; v0.80.0은 그 중복 제거가 없다). → `DurableContext::spawn`의 정확성은 **"재실행이 같은 순서로 같은 개수의 요청을 보낸다"** 에 달려 있고 `child_index` 수열 재현은 **두 번째 안전망**이다. rustdoc·테스트의 무게는 여기에 둔다(「Corrections」 7번의 문구는 그대로 두되 이유를 이 줄로 바꾼다).
- **(c) 자식 결과의 모양** — `entry_completed`의 `ref`는 run entry의 `node_id`/`branch_id` **그대로**이고, `payload`는 **자식의 출력 JSON 원문**이다(봉투 없음). 실패는 v0.107.0에서 `is_failure=true` + `error_message`(워커가 보낸 문자열 그대로), payload 비어 있음. → `DurableRunHandle::result`는 **payload를 통째로 `O`로 역직렬화**하고(작업 이름으로 한 겹 벗기지 않는다), 실패는 기존 `Error::DurableEntryFailed`에 `error_message`를 싣는다. **주의 두 가지:** (1) 같은 엔트리를 계속 `worker_status`에 실으면 **완료가 반복해서 온다** — 소비한 엔트리는 알림에서 빼야 한다(P6의 `claim_entry`/완료 처리가 이미 하는 일인지 Task 1에서 확인할 것); (2) 재전송분은 `jsonb` 정규화를 거치므로 **바이트 동등성 단언 금지**.
- **(d) eviction 뒤의 엔진 동작** — `eviction_ack`는 **5 ms 안에** 오고 `ref`가 없다(새 표가 필요하다 — 「Corrections」 2번 확정). 쫓겨난 작업은 `details()`에서 **`status=Running` + `is_evicted=true`** 로 보인다(「Corrections」 6번 확정, 합격 기준 7은 `is_evicted`만 단언한다). **대기가 끝나면 엔진이 같은 작업을 `invocation_count+1`로 다시 배정한다** — v0.107.0 57 ms, v0.80.0 40 ms(이벤트 push 기준), 재배정 뒤 `is_evicted`는 다시 `false`. 대기가 **없는** invocation을 evict하면 120초 안에 돌아오지 않았다(깨울 것이 없다). **`server_evict`는 이 흐름 어디에서도 오지 않았다**(20초 관찰, 두 버전) → carryover `:26`은 **닫지 못한다**; "워커가 보낸 eviction의 응답으로는 오지 않는다"로 좁혀 다시 적는다.
- **(e) `RestoreEvictedTask`** — **쓸모가 있다.** 쫓겨난 작업에 부르면 **두 버전 모두** 20 ms 안에 재배정이 일어난다(600초 sleep이 아직 걸린 채로도). 다만 **`requeued`는 판단 근거가 못 된다**: 존재하지도 않는 무작위 UUID에도 `true`를 돌려준다. → 「Corrections」 11번의 **긍정 분기**: Task 6에서 `RunsClient::restore_evicted(task_run_id) -> Result<bool>`를 만들되, rustdoc에 **"엔진은 대상이 없어도 `true`를 돌려준다 — 반환값을 성공 판정에 쓰지 말 것"** 을 적는다.
- **(f) spawn 게이트의 임계값** — v0.80.0은 **스트림을 죽이지 않는다**(P6 결론 (h) 정정). 대신 **ack의 `workflow_run_external_id`가 빈 문자열**로 와서 SDK가 자식 실행을 가리킬 수 없다(자식은 실제로 만들어진다). id가 채워지는 **가장 낮은 실측 버전은 v0.85.0** 이고(v0.90.0·v0.95.0·v0.107.0도 채워진다), v0.81.0–v0.84.0은 **미실측**이다. → `DURABLE_SPAWN_MIN_ENGINE_VERSION = "v0.85.0"`(실측된 상한; 그 아래 네 태그는 재지 않았다 — `IDEMPOTENCY_MIN_ENGINE_VERSION`과 같은 선례), rustdoc은 **"v0.80.0은 요청을 받고 ack까지 주지만 자식 실행 id를 비워 보낸다 — 거절하는 편이 조용히 쓸모없는 것보다 낫다"** 로 적는다(스트림이 죽는다는 문구는 쓰지 않는다). 게이트 미만이면 **요청을 만들지도 않고** `Error::UnsupportedFeature`(비-재시도).
- **(g) v0.80.0에서 eviction이 쓸모 있는가** — **쓸모 있다.** v0.80.0에서도 `evict_invocation`은 4.7 ms 안에 ack되고, 대기가 끝나면 **40 ms 만에** `invocation_count=2`로 재배정되며, 재실행에서 끝난 대기가 즉시 답해진다. `details()`의 `is_evicted`도 두 버전이 같다. → eviction 정책에는 **버전 경고가 필요 없다**(「Corrections」 3번의 "게이트는 구조적으로 도달 불가"가 그대로 맞다). README의 Known limitations에는 **"v0.80.0에서는 durable 자식 spawn만 막힌다"** 만 적는다.

---
### Task 1: `DurableStream`의 세 확장 — `trigger_runs`, `evict_invocation`+ack, `claim_entry`

**왜:** P7의 두 기능이 모두 이 스트림의 아직 안 쓰는 분기에 있다(`stream.rs:1010-1016`이 둘 다 읽고 버린다). 셋을 한 태스크로 묶는 이유는 **셋 다 같은 표 구조를 건드리기 때문**이다: `trigger_runs`는 ack 표에 새 변형을 더하고, `eviction_ack`는 **ref가 없어 새 표가 필요하며**(「Corrections」 2번), `claim_entry`는 대기 표에 **동기 등록**하는 문을 낸다(「Corrections」 4번). 하나씩 나누면 중간 상태가 컴파일되지 않거나 테스트가 서로를 가린다.

**Files**
- modify: `crates/hatchet-client/src/durable/stream.rs`

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **먼저 실패하는 테스트.** `durable/stream.rs`의 `mod tests` 끝에 붙인다. 기존 헬퍼(`scripted`, `Opened`, `joined`, `reference`, `response`, `wait_for_ack`, `entry_completed`, `until`)를 그대로 쓴다:
  ```rust
  fn trigger_runs_ack(
      task_id: &str,
      invocation: i32,
      entries: &[(i64, i64, &str)],
  ) -> DurableTaskResponse {
      response(durable_task_response::Message::TriggerRunsAck(
          DurableTaskEventTriggerRunsAckResponse {
              durable_task_external_id: task_id.to_string(),
              invocation_count: invocation,
              run_entries: entries
                  .iter()
                  .map(|(node, branch, run_id)| DurableTaskRunAckEntry {
                      node_id: *node,
                      branch_id: *branch,
                      workflow_run_external_id: (*run_id).to_string(),
                  })
                  .collect(),
          },
      ))
  }

  fn eviction_ack(task_id: &str, invocation: i32) -> DurableTaskResponse {
      response(durable_task_response::Message::EvictionAck(
          DurableTaskEvictionAckResponse {
              invocation_count: invocation,
              durable_task_external_id: task_id.to_string(),
          },
      ))
  }

  #[tokio::test(start_paused = true)]
  async fn trigger_runs_is_answered_with_the_entries_the_engine_named() {
      let (stream, mut opened, _stop) = scripted();
      stream.start();
      let spawning = tokio::spawn({
          let stream = stream.clone();
          async move {
              stream
                  .send_trigger_runs(
                      "run-1".to_string(),
                      1,
                      vec![
                          hatchet_proto::v1::TriggerWorkflowRequest {
                              name: "dev_child".to_string(),
                              ..Default::default()
                          },
                          hatchet_proto::v1::TriggerWorkflowRequest {
                              name: "dev_child".to_string(),
                              ..Default::default()
                          },
                      ],
                  )
                  .await
          }
      });

      // The request goes out as one `trigger_runs` carrying both triggers —
      // one log entry's worth of work, as both official SDKs send it
      // (`sdks/go/durable_child.go:111-137`).
      let sent = opened.requests(0, 2).await;
      let Some(durable_task_request::Message::TriggerRuns(request)) = &sent[1].message else {
          panic!("the second request is a trigger_runs: {:?}", sent[1].message);
      };
      assert_eq!(request.durable_task_external_id, "run-1");
      assert_eq!(request.invocation_count, 1);
      assert_eq!(request.trigger_opts.len(), 2);

      opened.push(
          0,
          trigger_runs_ack("run-1", 1, &[(7, 1, "child-a"), (8, 1, "child-b")]),
      );
      let entries = joined(spawning).await.expect("the ack answers the caller");
      let ids: Vec<&str> = entries
          .iter()
          .map(|entry| entry.workflow_run_external_id.as_str())
          .collect();
      assert_eq!(ids, ["child-a", "child-b"]);
      assert_eq!(entries[0].node_id, 7);
      assert_eq!(entries[1].node_id, 8);
  }

  /// The ack table is keyed by `(task, invocation)` and nothing else, so an
  /// ack of the wrong *kind* must be an error rather than a silent hang or a
  /// wrong value handed to the caller.
  #[tokio::test(start_paused = true)]
  async fn a_wait_ack_does_not_answer_a_trigger_runs_request() {
      let (stream, mut opened, _stop) = scripted();
      stream.start();
      let spawning = tokio::spawn({
          let stream = stream.clone();
          async move { stream.send_trigger_runs("run-1".to_string(), 1, Vec::new()).await }
      });
      let _ = opened.requests(0, 2).await;
      opened.push(0, wait_for_ack(reference("run-1", 1, 1, 1)));
      let error = joined(spawning).await.unwrap_err();
      assert!(error.to_string().contains("wrong kind"), "{error}");
  }

  #[tokio::test(start_paused = true)]
  async fn evict_waits_for_the_engines_eviction_ack() {
      let (stream, mut opened, _stop) = scripted();
      stream.start();
      let evicting = tokio::spawn({
          let stream = stream.clone();
          async move {
              stream
                  .send_evict("run-1", 2, Some("Worker at capacity".to_string()))
                  .await
          }
      });
      let sent = opened.requests(0, 2).await;
      let Some(durable_task_request::Message::EvictInvocation(request)) = &sent[1].message else {
          panic!("the second request is an evict_invocation: {:?}", sent[1].message);
      };
      assert_eq!(request.durable_task_external_id, "run-1");
      assert_eq!(request.invocation_count, 2);
      assert_eq!(request.reason.as_deref(), Some("Worker at capacity"));

      // An ack for another invocation is not this one's.
      opened.push(0, eviction_ack("run-1", 1));
      tokio::task::yield_now().await;
      assert!(!evicting.is_finished(), "an ack for invocation 1 answered invocation 2");

      opened.push(0, eviction_ack("run-1", 2));
      joined(evicting).await.expect("the ack answers the evictor");
  }

  #[tokio::test(start_paused = true)]
  async fn an_eviction_that_is_never_acknowledged_fails_rather_than_hangs() {
      let (stream, mut opened, _stop) = scripted();
      stream.start();
      let evicting = tokio::spawn({
          let stream = stream.clone();
          async move { stream.send_evict("run-1", 1, None).await }
      });
      let _ = opened.requests(0, 2).await;
      tokio::time::advance(EVICTION_ACK_TIMEOUT + Duration::from_secs(1)).await;
      let error = joined(evicting).await.unwrap_err();
      assert!(error.to_string().contains("evict"), "{error}");
  }

  /// What `spawn_many` needs: the waiters are registered while the ack is
  /// being read, so a completion that arrives for the *second* child while
  /// the caller is still awaiting the first is delivered rather than left to
  /// expire in the ten-second buffer.
  #[tokio::test(start_paused = true)]
  async fn claimed_entries_are_waited_for_from_the_moment_they_are_claimed() {
      let (stream, mut opened, _stop) = scripted();
      stream.start();
      let first = stream.claim_entry(reference("run-1", 1, 1, 7)).expect("a fresh entry");
      let second = stream.claim_entry(reference("run-1", 1, 1, 8)).expect("a fresh entry");
      // Both are announced: the engine only delivers what the worker says it
      // is waiting for (P6 conclusion (d)).
      let sent = opened.requests(0, 2).await;
      let announced: Vec<i64> = match &sent[1].message {
          Some(durable_task_request::Message::WorkerStatus(status)) => {
              let mut nodes: Vec<i64> = status.waiting_entries.iter().map(|entry| entry.node_id).collect();
              nodes.sort_unstable();
              nodes
          }
          other => panic!("the second request announces the waits: {other:?}"),
      };
      assert_eq!(announced, [7, 8]);

      // The second completes first, and well past the buffer's TTL: with the
      // waiter already registered that is fine.
      opened.push(0, entry_completed(reference("run-1", 1, 1, 8), br#"{"n":2}"#));
      tokio::time::advance(COMPLETION_TTL * 3).await;
      opened.push(0, entry_completed(reference("run-1", 1, 1, 7), br#"{"n":1}"#));
      assert_eq!(second.completed().await.unwrap(), br#"{"n":2}"#.to_vec());
      assert_eq!(first.completed().await.unwrap(), br#"{"n":1}"#.to_vec());
  }

  #[tokio::test(start_paused = true)]
  async fn a_dropped_claim_stops_waiting() {
      let (stream, _opened, _stop) = scripted();
      stream.start();
      let claimed = stream.claim_entry(reference("run-1", 1, 1, 7)).expect("a fresh entry");
      drop(claimed);
      // The same entry can be claimed again, which it could not be if the
      // first claim were still in the table.
      stream
          .claim_entry(reference("run-1", 1, 1, 7))
          .expect("the dropped claim gave the entry up");
  }
  ```
  ```sh
  cargo test -p hatchet-client durable::stream 2>&1 | tail -20   # 컴파일 실패 = 아직 없다
  ```

- [ ] **`Ack`에 변형을 더하고 `evictions` 표와 상수를 만든다**(`stream.rs`):
  ```rust
  /// How long the worker waits for the engine to acknowledge an eviction
  /// before giving up on it.
  ///
  /// The official Python SDK's value for this one request
  /// (`durable_event_listener.py:792-812`), and deliberately shorter than
  /// [`ACK_TIMEOUT`]: an eviction that is not acknowledged must not keep a
  /// durable slot occupied for a whole minute — the run it would have freed
  /// is still parked.
  const EVICTION_ACK_TIMEOUT: Duration = Duration::from_secs(30);
  ```
  ```rust
  enum Ack {
      Wait(DurableEventLogEntryRef),
      Memo(MemoAck),
      /// The entries the engine made for one `trigger_runs`: one per
      /// trigger, in the order they were sent.
      Trigger(Vec<DurableTaskRunAckEntry>),
  }
  ```
  `State`에 표를 하나 더한다:
  ```rust
      /// Waiting for the engine to confirm an eviction, by
      /// `(task, invocation)`.
      ///
      /// A table of its own rather than a variant of `acks`, for two
      /// reasons: `eviction_ack` carries no `ref`
      /// (`api-contracts/v1/dispatcher.proto:69-72`), so it cannot be
      /// routed the way every other ack is; and an eviction is sent by the
      /// worker's eviction manager, which knows nothing about the durable
      /// request the handler may be in the middle of — sharing one slot
      /// would let them steal each other's answers.
      evictions: HashMap<(String, i32), oneshot::Sender<()>>,
  ```

- [ ] **`send_trigger_runs`를 더한다**(`send_memo` 아래):
  ```rust
      /// Sends `trigger_runs` and hands back the log entries the engine made,
      /// one per trigger and in the order they were sent.
      ///
      /// Bounded by [`ACK_TIMEOUT`] like every other ack. Waiting for those
      /// entries to *complete* — which is how a durable child's result comes
      /// back — is [`claim_entry`](DurableStream::claim_entry).
      pub(crate) async fn send_trigger_runs(
          &self,
          task_id: String,
          invocation_count: i32,
          trigger_opts: Vec<hatchet_proto::v1::TriggerWorkflowRequest>,
      ) -> crate::Result<Vec<DurableTaskRunAckEntry>> {
          let request = request(durable_task_request::Message::TriggerRuns(
              DurableTaskTriggerRunsRequest {
                  invocation_count,
                  durable_task_external_id: task_id.clone(),
                  trigger_opts,
              },
          ));
          match self.acked(&task_id, invocation_count, request).await? {
              Ack::Trigger(entries) => Ok(entries),
              Ack::Wait(_) | Ack::Memo(_) => Err(mismatched_ack(&task_id, invocation_count)),
          }
      }
  ```
  그리고 `send_wait_for`·`send_memo`의 `match`에 `Ack::Trigger(_)`를 같은 `mismatched_ack`로 더한다(`_ =>`로 뭉개지 않는다 — 분기가 늘면 컴파일러가 알려 주어야 한다).

- [ ] **`send_evict`에서 `#[cfg(test)]`를 떼고 ack를 기다리게 한다**:
  ```rust
      /// Sends `evict_invocation` — this worker is giving up one invocation's
      /// place — and waits for the engine to record it.
      ///
      /// The caller cancels the run only once this returns: evicting locally
      /// while the engine still believes the worker holds the invocation
      /// would leave the run parked on nothing at all. Bounded by
      /// [`EVICTION_ACK_TIMEOUT`]; a timeout leaves the run alone.
      ///
      /// The request survives a reconnect ([`Shared::fail_acks`] keeps it),
      /// and so does this waiter: the engine may well answer it on the next
      /// connection.
      pub(crate) async fn send_evict(
          &self,
          task_id: &str,
          invocation_count: i32,
          reason: Option<String>,
      ) -> crate::Result<()> {
          let key = (task_id.to_string(), invocation_count);
          let answered = {
              let mut state = self.shared.lock();
              if state.stopped {
                  return Err(stopped());
              }
              if state.evictions.contains_key(&key) {
                  return Err(overlapping_eviction(task_id, invocation_count));
              }
              let (answer, answered) = oneshot::channel();
              state.evictions.insert(key.clone(), answer);
              state
                  .outgoing
                  .push_back(request(durable_task_request::Message::EvictInvocation(
                      DurableTaskEvictInvocationRequest {
                          invocation_count,
                          durable_task_external_id: task_id.to_string(),
                          reason,
                      },
                  )));
              answered
          };
          self.shared.work.notify_one();
          let _registered = EvictionGuard {
              shared: Arc::clone(&self.shared),
              key,
          };
          match tokio::time::timeout(EVICTION_ACK_TIMEOUT, answered).await {
              Ok(Ok(())) => Ok(()),
              Ok(Err(_)) => Err(stopped()),
              Err(_) => Err(eviction_timed_out(task_id, invocation_count)),
          }
      }
  ```
  `EvictionGuard`는 `AckGuard`(`:718-726`)와 같은 모양으로 `evictions`에서 지운다. 오류 둘은 `ack_timed_out`(`:752-760`) 옆에 같은 문체로 쓴다.

- [ ] **`wait_for_entry`를 `claim_entry` + `EntryWait`로 쪼갠다.** 기존 본문을 거의 그대로 옮기고, `await`만 밖으로 뺀다:
  ```rust
      /// Registers a waiter for one log entry **now**, and hands back the
      /// future that yields its payload.
      ///
      /// Splitting registration from the wait is what makes several
      /// outstanding children safe: a caller that spawns three and then
      /// awaits them one at a time would otherwise be registering the second
      /// waiter long after its completion arrived, and an unclaimed
      /// completion only lives [`COMPLETION_TTL`].
      pub(crate) fn claim_entry(
          &self,
          reference: DurableEventLogEntryRef,
      ) -> crate::Result<EntryWait> {
          let answered = {
              let mut state = self.shared.lock();
              if state.stopped {
                  return Err(stopped());
              }
              state.prune_expired();
              if let Some((completed, _)) = state.unclaimed.remove(&reference) {
                  return Ok(EntryWait::Completed(Box::new(
                      completed.into_payload(&reference),
                  )));
              }
              if state.waits.contains_key(&reference) {
                  return Err(duplicate_wait(&reference));
              }
              let (answer, answered) = oneshot::channel();
              state.waits.insert(reference.clone(), answer);
              state.announce = true;
              answered
          };
          self.shared.work.notify_one();
          Ok(EntryWait::Pending {
              answered,
              reference: reference.clone(),
              _registered: WaitGuard {
                  shared: Arc::clone(&self.shared),
                  reference,
              },
          })
      }

      /// [`claim_entry`](DurableStream::claim_entry) and the wait in one, for
      /// the callers that do nothing in between.
      pub(crate) async fn wait_for_entry(
          &self,
          reference: DurableEventLogEntryRef,
      ) -> crate::Result<Vec<u8>> {
          self.claim_entry(reference)?.completed().await
      }
  ```
  ```rust
  /// One registered wait for a log entry, until its payload is asked for.
  ///
  /// Dropping it gives the wait up — the engine's entry is untouched, and a
  /// completion that arrives afterwards expires out of the buffer.
  pub(crate) enum EntryWait {
      /// The engine had already completed the entry when it was claimed.
      Completed(Box<crate::Result<Vec<u8>>>),
      Pending {
          answered: oneshot::Receiver<crate::Result<Completed>>,
          reference: DurableEventLogEntryRef,
          _registered: WaitGuard,
      },
  }

  impl EntryWait {
      /// The entry's payload, or the failure the engine recorded for it.
      ///
      /// No time limit: a durable wait takes as long as its condition takes.
      pub(crate) async fn completed(self) -> crate::Result<Vec<u8>> {
          match self {
              Self::Completed(payload) => *payload,
              Self::Pending { answered, reference, _registered } => match answered.await {
                  Ok(completed) => completed?.into_payload(&reference),
                  Err(_) => Err(stopped()),
              },
          }
      }
  }
  ```

- [ ] **`deliver`의 두 분기를 실제로 처리한다**(`stream.rs:1010-1016`을 대체):
  ```rust
          Some(durable_task_response::Message::TriggerRunsAck(ack)) => {
              // No `ref` on this one: it is routed by the pair the request
              // named, and each entry carries its own node
              // (`api-contracts/v1/dispatcher.proto:45-49`).
              answer_by_key(
                  shared,
                  (ack.durable_task_external_id.clone(), ack.invocation_count),
                  Ok(Ack::Trigger(ack.run_entries)),
              );
          }
          Some(durable_task_response::Message::EvictionAck(ack)) => {
              let key = (ack.durable_task_external_id, ack.invocation_count);
              let answer = shared.lock().evictions.remove(&key);
              match answer {
                  Some(answer) => drop(answer.send(())),
                  None => tracing::debug!(
                      task_run_id = %key.0,
                      invocation_count = key.1,
                      "an eviction ack arrived for an eviction nobody is waiting for",
                  ),
              }
          }
  ```
  `answer_ack`(`:1041`)는 ref에서 키를 만든 뒤 같은 일을 하므로, **키를 직접 받는 `answer_by_key`를 추출하고 `answer_ack`가 그것을 부르게** 한다(중복을 만들지 않는다).

- [ ] **`fail_all`·`stop`·`cleanup`이 `evictions`도 다룬다**:
  - `fail_all`(`:647`): `evictions`를 비우고 각 `oneshot`을 **드롭**한다(수신자는 `Err(_)` → `stopped()`로 읽는다).
  - `Shared::cleanup`(`:674`): 그 `(task, invocation)` 이하의 eviction 대기도 지운다 — `server_evict`가 왔다는 것은 엔진이 이미 그 invocation을 끝냈다는 뜻이므로 우리가 보낸 evict의 ack를 더 기다릴 이유가 없다.
  - `fail_acks`(`:621`)는 **건드리지 않는다**: `evict_invocation` 요청 자체가 재연결을 넘어 살아남게 이미 유지되고 있으므로(`:626-633`), 그 ack 대기도 함께 살려 두는 것이 짝이 맞는다. 주석 한 줄로 그 이유를 적는다.

- [ ] **모든 새 공개 항목(크레이트 내부 포함)에 rustdoc**을 달고, 위 테스트가 통과할 때까지 돌린다:
  ```sh
  cargo test -p hatchet-client durable::stream 2>&1 | tail -20
  cargo clippy -p hatchet-client --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  ```

- [ ] **P6 테스트가 그대로 통과하는지 확인한다**(리팩터가 대기 경로를 바꾸지 않았다는 증거):
  ```sh
  cargo test -p hatchet-client --all-features --locked 2>&1 | tail -5
  ```

- [ ] 검사 + `git add -A`

---
### Task 2: 목 엔진이 `trigger_runs`·`evict_invocation`·`RestoreEvictedTask`를 답한다

**왜:** 합격 기준 1–5가 전부 목 서버 테스트인데, 지금 목은 `trigger_runs`에 **아무 답도 하지 않고**(`state.rs:831`) `RestoreEvictedTask`에는 `Unimplemented`를 준다(`dispatcher.rs:174-180`). 답하지 않는 목 위에서는 `spawn` 테스트를 한 줄도 쓸 수 없다. `eviction_ack`는 **이미 기본 규칙에 있으므로**(`state.rs:825-830`) 기다리는 쪽만 만든다.

**Files**
- modify: `crates/hatchet-testkit/src/state.rs`
- modify: `crates/hatchet-testkit/src/lib.rs`
- modify: `crates/hatchet-testkit/src/dispatcher.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트**(`state.rs`의 `mod tests`에 붙인다). 이 확장에서 틀리기 쉬운 것은 **한 요청이 몇 개의 노드를 쓰는가**와 **id를 다 쓰면 어떻게 되는가** 둘이다:
  ```rust
  #[test]
  fn trigger_runs_is_acked_with_one_entry_and_one_node_per_trigger() {
      let state = Arc::new(State::new("v0.107.0"));
      state.set_trigger_run_ids(vec!["child-a".to_string(), "child-b".to_string()]);
      let replies = DurableReplies {
          state: Arc::clone(&state),
      };
      let ack = replies.default_reply(&request(durable_task_request::Message::TriggerRuns(
          DurableTaskTriggerRunsRequest {
              invocation_count: 1,
              durable_task_external_id: "run-1".to_string(),
              trigger_opts: vec![
                  TriggerWorkflowRequest::default(),
                  TriggerWorkflowRequest::default(),
              ],
          },
      )));
      let Some(durable_task_response::Message::TriggerRunsAck(ack)) = ack.and_then(|r| r.message)
      else {
          panic!("a trigger_runs ack");
      };
      assert_eq!(ack.durable_task_external_id, "run-1");
      assert_eq!(ack.invocation_count, 1);
      let ids: Vec<&str> = ack
          .run_entries
          .iter()
          .map(|entry| entry.workflow_run_external_id.as_str())
          .collect();
      assert_eq!(ids, ["child-a", "child-b"]);
      // Node ids come from the same counter every other node-creating
      // request draws on, one per trigger — Task 0 conclusion (a).
      assert_eq!(ack.run_entries[0].node_id, FIRST_NODE_ID);
      assert_eq!(ack.run_entries[1].node_id, FIRST_NODE_ID + 1);
      assert!(ack.run_entries.iter().all(|entry| entry.branch_id == DEFAULT_BRANCH_ID));
  }

  #[test]
  fn a_trigger_runs_with_no_ids_left_still_gets_an_answer() {
      let state = Arc::new(State::new("v0.107.0"));
      let replies = DurableReplies {
          state: Arc::clone(&state),
      };
      let ack = replies.default_reply(&request(durable_task_request::Message::TriggerRuns(
          DurableTaskTriggerRunsRequest {
              invocation_count: 1,
              durable_task_external_id: "run-1".to_string(),
              trigger_opts: vec![TriggerWorkflowRequest::default()],
          },
      )));
      let Some(durable_task_response::Message::TriggerRunsAck(ack)) = ack.and_then(|r| r.message)
      else {
          panic!("a trigger_runs ack");
      };
      assert!(
          !ack.run_entries[0].workflow_run_external_id.is_empty(),
          "a test that does not care about ids still gets usable ones",
      );
  }
  ```
  ```sh
  cargo test -p hatchet-testkit 2>&1 | tail -20   # 컴파일 실패 = 아직 없다
  ```

- [ ] **`State`에 `trigger_run_ids`를 더한다**(`durable_nodes` 옆):
  ```rust
      /// The run ids the mock's `trigger_runs` ack hands out, oldest first.
      ///
      /// A test that cares which child is which fixes them with
      /// [`MockEngine::durable_trigger_run_ids`]; one that does not gets
      /// generated ids rather than empty strings, so it can still tell the
      /// entries apart.
      trigger_run_ids: Mutex<VecDeque<String>>,
      /// How many ids have been generated, so the generated ones differ.
      generated_run_ids: AtomicUsize,
  ```
  그리고 `set_trigger_run_ids`와 `next_run_id`:
  ```rust
      pub(crate) fn set_trigger_run_ids(&self, ids: Vec<String>) {
          *lock(&self.trigger_run_ids) = ids.into();
          self.changed.notify_waiters();
      }

      fn next_run_id(&self) -> String {
          lock(&self.trigger_run_ids).pop_front().unwrap_or_else(|| {
              let nth = self.generated_run_ids.fetch_add(1, Ordering::SeqCst);
              format!("mock-child-run-{nth}")
          })
      }
  ```

- [ ] **기본 규칙에 `trigger_runs`를 더한다**(`default_reply`의 `EvictInvocation` 분기 옆):
  ```rust
              durable_task_request::Message::TriggerRuns(trigger) => {
                  // One log node per trigger, in the order they were sent —
                  // what the engine was measured doing (Task 0 conclusion
                  // (a)); `run_entries` is what the SDK pairs its handles
                  // with, so the order is part of the contract.
                  durable_task_response::Message::TriggerRunsAck(
                      DurableTaskEventTriggerRunsAckResponse {
                          durable_task_external_id: trigger.durable_task_external_id.clone(),
                          invocation_count: trigger.invocation_count,
                          run_entries: trigger
                              .trigger_opts
                              .iter()
                              .map(|_| {
                                  let reference = self.next_ref(
                                      &trigger.durable_task_external_id,
                                      trigger.invocation_count,
                                  );
                                  DurableTaskRunAckEntry {
                                      node_id: reference.node_id,
                                      branch_id: reference.branch_id,
                                      workflow_run_external_id: self.state.next_run_id(),
                                  }
                              })
                              .collect(),
                      },
                  )
              }
  ```
  그리고 `default_reply`의 doc 주석(`:792-800`)을 고친다 — 이제 답하지 않는 것은 `worker_status`와 `complete_memo`뿐이다.
  > **Task 0 (a)가 "요청 하나에 노드 하나"로 나오면** `next_ref`를 한 번만 부르고 모든 항목에 같은 node를 싣도록 고친다. 어느 쪽이든 **관찰을 인용하는 주석**을 남긴다.

- [ ] **`MockEngine`의 겉면 셋**(`lib.rs`, `durable_respond` 근처):
  ```rust
      /// Fixes the `workflow_run_external_id`s the mock's `trigger_runs` ack
      /// hands out, oldest first. Ids beyond the list are generated.
      pub fn durable_trigger_run_ids(&self, ids: impl IntoIterator<Item = impl Into<String>>) {
          self.state
              .set_trigger_run_ids(ids.into_iter().map(Into::into).collect());
      }

      /// Waits for the worker to send one `evict_invocation`, and returns it.
      ///
      /// The answer is the default rules' business — they already reply with
      /// `eviction_ack` — so this is only the "has it asked yet?" half.
      pub async fn expect_evict_invocation(&self) -> DurableTaskEvictInvocationRequest {
          loop {
              let notified = self.state.changed.notified();
              if let Some(request) = self
                  .durable_requests()
                  .into_iter()
                  .filter_map(|request| match request.message {
                      Some(durable_task_request::Message::EvictInvocation(evict)) => Some(evict),
                      _ => None,
                  })
                  .next()
              {
                  return request;
              }
              notified.await;
          }
      }

      /// What the mock's `Dispatcher/RestoreEvictedTask` answers. `true` by
      /// default.
      pub fn set_restore_evicted(&self, requeued: bool) {
          self.state.set_restore_evicted(requeued);
      }
  ```
  **함정:** `notified()`를 **먼저 등록하고 나서** 요청을 보는 순서를 지킨다(먼저 보고 나서 기다리면 그 사이에 온 요청을 놓친다 — `wait_for_calls`가 이미 그 모양이다, `lib.rs:759`).

- [ ] **`restore_evicted_task`가 답하게 한다**(`dispatcher.rs:174-180`):
  ```rust
      async fn restore_evicted_task(
          &self,
          request: Request<RestoreEvictedTaskRequest>,
      ) -> Result<Response<RestoreEvictedTaskResponse>, Status> {
          // Recorded by `enter`, so a test reads it back with
          // `requests_to::<RestoreEvictedTaskRequest>("RestoreEvictedTask")`.
          self.state.enter("RestoreEvictedTask", &request)?;
          Ok(Response::new(RestoreEvictedTaskResponse {
              requeued: self.state.restore_evicted(),
          }))
      }
  ```

- [ ] 목의 머리말(`lib.rs:30-38`)에 한 줄을 더한다: **`trigger_runs`의 ack는 요청을 보낸 그 스트림에만 가고, 완료는 여전히 모든 스트림에 간다.**

- [ ] ```sh
  cargo test -p hatchet-testkit 2>&1 | tail -10
  cargo clippy -p hatchet-testkit --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  ```

- [ ] 검사 + `git add -A`

---
### Task 3: `DurableContext::spawn`/`spawn_many`와 `DurableRunHandle<O>` (합격 기준 1·2·3)

**왜:** P7의 첫 기능이다. 핵심은 세 가지다 — (1) **요청을 하나로 묶어** 보낸다(자식 셋이면 `trigger_opts` 셋), (2) **ack가 준 run entry의 node/branch로 대기자를 곧바로 등록**한다(실행 리스너가 아니라 durable 로그로 기다려야 재실행에서 재생된다), (3) **`MIN_ENGINE_VERSION`보다 높은 게이트**로 낮은 엔진에서는 **요청을 보내지 않는다**(보내면 스트림이 죽는다 — Task 0 (f)).

**Files**
- modify: `crates/hatchet-client/src/version.rs`
- modify: `crates/hatchet-client/src/context.rs`
- modify: `crates/hatchet-client/src/durable/mod.rs`
- modify: `crates/hatchet-client/src/worker/runner.rs`, `src/worker/mod.rs`
- modify: `crates/hatchet-client/src/lib.rs`
- modify: `crates/hatchet-client/tests/durable.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트**(`crates/hatchet-client/tests/durable.rs` 끝에 붙인다). 합격 기준 1·2·3을 그대로 옮긴 것이다:
  ```rust
  /// Every `trigger_runs` the SDK has sent, in arrival order.
  fn trigger_runs(engine: &MockEngine) -> Vec<DurableTaskTriggerRunsRequest> {
      engine
          .durable_requests()
          .into_iter()
          .filter_map(|request| match request.message {
              Some(durable_task_request::Message::TriggerRuns(trigger)) => Some(trigger),
              _ => None,
          })
          .collect()
  }

  /// Criterion 1 and 2: a durable spawn goes out as one `trigger_runs`
  /// carrying the child's wire name and this run's parent fields, the child
  /// indices count up across calls, and the ack's run ids come back on the
  /// handles.
  #[tokio::test]
  async fn a_durable_spawn_sends_one_trigger_runs_and_hands_back_the_engines_run_ids() {
      let engine = MockEngine::start().await;
      engine.durable_trigger_run_ids(["child-a", "child-b", "child-c"]);
      let client = client_for(&engine);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let child = TaskBuilder::<Value, Value>::new("Child")
          .handler(|_ctx, _input| async { Ok(json!({})) });
      let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
          let child = child.clone();
          move |ctx, _input| {
              let (child, observed) = (child.clone(), observed.clone());
              async move {
                  let first = ctx.spawn(&child, &json!({"n": 0}), RunOpts::default()).await?;
                  let rest = ctx
                      .spawn_many(&child, &[json!({"n": 1}), json!({"n": 2})], RunOpts::default())
                      .await?;
                  let ids: Vec<String> = std::iter::once(first.run_id().to_string())
                      .chain(rest.iter().map(|handle| handle.run_id().to_string()))
                      .collect();
                  let _ = observed.send(ids);
                  ctx.cancelled().await;
                  Ok(json!({}))
              }
          }
      });

      let worker = client
          .worker("spawner")
          .register(&parent)
          .register(&child)
          .build()
          .await
          .expect("the mock accepts the registration");
      let running = spawn(worker);
      engine.wait_for_durable_streams(1).await;
      engine.push_action(AssignedAction {
          workflow_run_id: "wf-run-1".to_string(),
          durable_task_invocation_count: Some(1),
          ..start_action("run-1", "dev_parent:run")
      });

      let ids = within(observations.recv()).await.expect("the handler reported");
      assert_eq!(ids, ["child-a", "child-b", "child-c"]);

      let sent = trigger_runs(&engine);
      assert_eq!(sent.len(), 2, "one request per call, not per child");
      assert_eq!(sent[0].trigger_opts.len(), 1);
      assert_eq!(sent[1].trigger_opts.len(), 2, "spawn_many sends one request");
      for request in &sent {
          assert_eq!(request.durable_task_external_id, "run-1");
          assert_eq!(request.invocation_count, 1);
      }
      let triggers: Vec<_> = sent.iter().flat_map(|request| &request.trigger_opts).collect();
      assert!(
          triggers.iter().all(|trigger| trigger.name == "dev_child"),
          "the child's wire name is namespaced and lowercased: {:?}",
          triggers.iter().map(|trigger| &trigger.name).collect::<Vec<_>>(),
      );
      assert!(triggers.iter().all(|trigger| {
          trigger.parent_id.as_deref() == Some("wf-run-1")
              && trigger.parent_task_run_external_id.as_deref() == Some("run-1")
      }));
      // One sequence across both calls, and one index per child.
      let indices: Vec<i32> = triggers.iter().filter_map(|trigger| trigger.child_index).collect();
      assert_eq!(indices, [0, 1, 2]);

      running.stop().await.expect("the worker stops cleanly");
  }

  /// Criterion 3: the result comes from the durable log entry the ack
  /// named — not from a run subscription — and a failed child is an error
  /// carrying the engine's message.
  #[tokio::test]
  async fn a_durable_child_result_comes_from_its_log_entry() {
      let engine = MockEngine::start().await;
      engine.durable_trigger_run_ids(["child-a", "child-b"]);
      let client = client_for(&engine);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let child = TaskBuilder::<Value, Value>::new("child")
          .handler(|_ctx, _input| async { Ok(json!({})) });
      let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
          let child = child.clone();
          move |ctx, _input| {
              let (child, observed) = (child.clone(), observed.clone());
              async move {
                  let handles = ctx
                      .spawn_many(&child, &[json!({"n": 0}), json!({"n": 1})], RunOpts::default())
                      .await?;
                  let mut handles = handles.into_iter();
                  let good: Value = handles.next().expect("two handles").result().await?;
                  let _ = observed.send(Ok(good));
                  let bad = handles.next().expect("two handles").result().await;
                  let _ = observed.send(bad.map_err(|error| error.message().to_string()));
                  ctx.cancelled().await;
                  Ok(json!({}))
              }
          }
      });

      let worker = client
          .worker("spawner")
          .register(&parent)
          .register(&child)
          .build()
          .await
          .expect("the mock accepts the registration");
      let running = spawn(worker);
      engine.wait_for_durable_streams(1).await;
      engine.push_action(AssignedAction {
          workflow_run_id: "wf-run-1".to_string(),
          durable_task_invocation_count: Some(1),
          ..start_action("run-1", "dev_parent:run")
      });

      // The mock hands out node ids from one, so the two children are nodes
      // 1 and 2 of invocation 1 — and the SDK must wait on *those*, whatever
      // order they complete in.
      engine
          .wait_until("the trigger_runs request", |engine| !trigger_runs(engine).is_empty())
          .await;
      engine.complete_durable_entry(reference("run-1", 1, 1, 1), br#"{"ok":true}"#.to_vec(), false);
      engine.fail_durable_entry(reference("run-1", 1, 1, 2), "the child said no".to_string());

      let good = within(observations.recv()).await.expect("the first result");
      assert_eq!(good, Ok(json!({"ok": true})));
      let bad = within(observations.recv()).await.expect("the second result");
      let message = bad.expect_err("the failed child is an error");
      assert!(message.contains("the child said no"), "{message}");

      running.stop().await.expect("the worker stops cleanly");
  }

  /// The gate: below the measured minimum the SDK refuses without putting
  /// anything on the stream, because the request is what kills it.
  #[tokio::test]
  async fn spawning_below_the_minimum_engine_version_is_refused_without_sending_anything() {
      let engine = MockEngine::start().await;
      engine.set_version("v0.80.0");
      let client = client_for(&engine);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let child = TaskBuilder::<Value, Value>::new("child")
          .handler(|_ctx, _input| async { Ok(json!({})) });
      let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
          let child = child.clone();
          move |ctx, _input| {
              let (child, observed) = (child.clone(), observed.clone());
              async move {
                  let refused = ctx.spawn(&child, &json!({}), RunOpts::default()).await;
                  let _ = observed.send(refused.err().map(|error| {
                      (error.is_retryable(), error.message().to_string())
                  }));
                  // The control: the stream is still usable afterwards.
                  ctx.sleep_for(Duration::from_secs(5)).await?;
                  Ok(json!({"still": "here"}))
              }
          }
      });

      let worker = client
          .worker("spawner")
          .register(&parent)
          .register(&child)
          .build()
          .await
          .expect("v0.80.0 is a supported engine");
      let running = spawn(worker);
      engine.wait_for_durable_streams(1).await;
      engine.push_action(AssignedAction {
          durable_task_invocation_count: Some(1),
          ..start_action("run-1", "dev_parent:run")
      });

      let (retryable, message) = within(observations.recv())
          .await
          .expect("the handler reported")
          .expect("the spawn was refused");
      assert!(!retryable, "the same engine would refuse it again: {message}");
      assert!(message.contains("v0.80.0"), "{message}");
      assert!(message.contains(hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION), "{message}");

      // Nothing was put on the wire, and the durable stream still works.
      assert!(trigger_runs(&engine).is_empty(), "a refused spawn sends nothing");
      let waits = wait_fors_reaching(&engine, 1).await;
      assert_eq!(waits.len(), 1, "the stream is still usable after the refusal");

      running.stop().await.expect("the worker stops cleanly");
  }
  ```
  ```sh
  cargo test -p hatchet-client --test durable 2>&1 | tail -20   # 컴파일 실패 = 아직 없다
  ```

- [ ] **버전 상수**(`src/version.rs`, `IDEMPOTENCY_MIN_ENGINE_VERSION` 옆):
  ```rust
  /// The oldest engine a durable handler may spawn a child run on.
  ///
  /// Measured, and the measurement is why this is not the minimum the
  /// official SDKs use (`sdks/go/engine_version.go:17` gates durable child
  /// spawns on `v0.80.0`): on v0.80.0 a `trigger_runs` request is not
  /// refused, it **ends the whole `DurableTask` stream** with a stream-level
  /// `Internal` — taking every durable wait on that worker with it. So this
  /// gate refuses the call rather than sending it, and it sits above
  /// [`MIN_ENGINE_VERSION`] rather than at it.
  ///
  /// <!-- Task 0 결론 (f)가 임계값을 좁혔으면 이 줄을 그 값과 관찰로 바꾼다. -->
  pub const DURABLE_SPAWN_MIN_ENGINE_VERSION: &str = "v0.107.0";
  ```
  `lib.rs:181`의 재노출에 더한다.

- [ ] **`Context`가 자식 인덱스를 내준다**(`src/context.rs`, `trigger_child`가 쓰는 자리 `:812` 옆):
  ```rust
      /// The `child_index` the next child run claims, and moves the sequence
      /// on.
      ///
      /// One sequence per task run, shared by [`Context::spawn`],
      /// [`Context::run`] and `DurableContext::spawn`: the engine
      /// deduplicates a child on `(parent run, parent task run, index)`
      /// (`api-contracts/v1/shared/trigger.proto:56-63`), so two children of
      /// one run must never claim the same one.
      pub(crate) fn claim_child_index(&self) -> i32 {
          self.inner.next_child_index.fetch_add(1, Ordering::Relaxed)
      }
  ```
  그리고 `trigger_child`(`:812`)가 이 메서드를 부르게 바꾼다(수열이 한 곳에서만 움직인다).

- [ ] **`DurableInvocation`에 엔진 버전을 실어 준다**(`src/durable/mod.rs`): 필드 `engine_version: Arc<str>`와 생성자 인자. rustdoc:
  ```rust
      /// What `Dispatcher/GetVersion` said when this worker was built.
      ///
      /// Kept per invocation because the gate that needs it —
      /// [`DurableContext::spawn`] — can only be checked when it is called:
      /// whether a handler ever spawns is not knowable from its declaration.
      engine_version: Arc<str>,
  ```
  `runner.rs`의 `Inner`에 `engine_version: Arc<str>`를 더하고 `Runner::new`의 인자로 받아 `execute`(`:483-488`)에서 넘긴다. `worker/mod.rs::build`는 이미 `engine_version`을 읽어 두었으므로(`:290`) `Arc::from(engine_version.as_str())`를 넘긴다. **러너의 기존 단위 테스트**는 `"v0.107.0".into()`를 넘기도록 고친다.

- [ ] **`task_error`에 게이트 분기를 더한다**(`durable/mod.rs:33-38`):
  ```rust
  pub(crate) fn task_error(error: Error) -> TaskError {
      match error {
          // A run that diverged from its log fails the same way however
          // often it is retried…
          Error::Nondeterminism { .. }
          // …and so does a call the engine is too old for.
          | Error::UnsupportedFeature { .. } => TaskError::non_retryable(error.to_string()),
          other => TaskError::new(other.to_string()),
      }
  }
  ```
  단위 테스트를 하나 더한다(`a_call_the_engine_is_too_old_for_is_never_retried`).

- [ ] **`spawn`/`spawn_many`와 `DurableRunHandle`을 쓴다**(`durable/mod.rs`):
  ```rust
      /// Starts a run of `task` as a child of this one, deterministically.
      ///
      /// Unlike [`Context::spawn`](crate::Context::spawn) — which triggers
      /// the run over the workflow service — this goes through the durable
      /// event log: the engine records which runs this spawn started, and an
      /// attempt that reaches the same spawn again is handed **the same
      /// runs** rather than starting new ones. That is also why the result
      /// comes back on [`DurableRunHandle::result`] rather than on a run
      /// subscription: a subscription is this process's, and the log is the
      /// run's.
      ///
      /// The child's index in this run's spawn order is claimed here, from
      /// the same sequence [`Context::spawn`] draws on. A replay reproduces
      /// it by reaching the same spawns in the same order — the same rule
      /// every durable operation keeps.
      ///
      /// # Errors
      ///
      /// [`TaskError`], non-retryable when the engine is older than
      /// [`DURABLE_SPAWN_MIN_ENGINE_VERSION`](crate::DURABLE_SPAWN_MIN_ENGINE_VERSION)
      /// (nothing is sent: on an older engine the request ends the worker's
      /// durable stream), when `input` cannot be serialized, or when the
      /// options are not usable for a child; retryable for a stream that
      /// ended or an ack that never came.
      pub async fn spawn<I, O>(
          &self,
          task: &Task<I, O>,
          input: &I,
          opts: RunOpts,
      ) -> Result<DurableRunHandle<O>, TaskError>
      where
          I: Serialize,
          O: DeserializeOwned,
      {
          let mut handles = self
              .spawn_all(task.name(), std::slice::from_ref(input), &opts)
              .await?;
          Ok(handles.pop().expect("one input, one handle"))
      }

      /// [`spawn`](Self::spawn) for several children of the same task, in
      /// **one** request — one log entry's worth of work, and one ack.
      ///
      /// The handles come back in the order of `inputs`, and every one of
      /// them is already waiting for its result: awaiting them one after
      /// another is safe.
      ///
      /// # Errors
      ///
      /// Those of [`spawn`](Self::spawn), plus non-retryable when `inputs`
      /// is empty, when `opts` carries a
      /// [`child_key`](crate::RunOpts::child_key) — one key for several
      /// children is how the engine is asked to fold them into one run
      /// (`api-contracts/v1/shared/trigger.proto:56-63`), which is never
      /// what this method means — or when the engine answers with a
      /// different number of entries than it was given triggers.
      pub async fn spawn_many<I, O>(
          &self,
          task: &Task<I, O>,
          inputs: &[I],
          opts: RunOpts,
      ) -> Result<Vec<DurableRunHandle<O>>, TaskError>
      where
          I: Serialize,
          O: DeserializeOwned,
      { … }
  ```
  공통 본문(`spawn_all`)의 순서는 **이 순서를 지킨다**:
  ```rust
      async fn spawn_all<I, O>(
          &self,
          name: &str,
          inputs: &[I],
          opts: &RunOpts,
      ) -> Result<Vec<DurableRunHandle<O>>, TaskError>
      where
          I: Serialize,
          O: DeserializeOwned,
      {
          // 1. The gate, before anything is built: on an engine below it the
          //    request does not fail, it takes the stream down.
          crate::version::ensure_feature(
              "spawning a child run from a durable handler",
              crate::version::DURABLE_SPAWN_MIN_ENGINE_VERSION,
              &self.durable.engine_version,
          )
          .map_err(task_error)?;
          if inputs.is_empty() { /* non-retryable error */ }
          if inputs.len() > 1 && opts.has_child_key() { /* non-retryable error */ }

          // 2. The requests, with one child index each, claimed in order.
          let namespace = self.namespace()?;
          let mut requests = Vec::with_capacity(inputs.len());
          for input in inputs {
              requests.push(
                  crate::trigger::request(
                      &namespace,
                      name,
                      input,
                      opts,
                      Some(ParentRef {
                          workflow_run_id: self.context.workflow_run_id(),
                          task_run_external_id: self.context.task_run_id(),
                          child_index: self.context.claim_child_index(),
                          worker_id: self.context.worker_id(),
                      }),
                  )
                  .map_err(task_error)?,
              );
          }

          // 3. One request, one ack — under the same lock every durable
          //    request takes, for the same reason (the ack names only
          //    `(task, invocation)`).
          let entries = {
              let _sending = self.durable.sending.lock().await;
              self.durable
                  .stream
                  .send_trigger_runs(
                      self.durable.task_id.clone(),
                      self.durable.invocation_count,
                      requests,
                  )
                  .await
          }
          .map_err(task_error)?;
          if entries.len() != inputs.len() { /* non-retryable error naming both counts */ }

          // 4. Claim every waiter **now**, before any of them is awaited:
          //    an unclaimed completion only lives ten seconds, and the
          //    caller may await the children one at a time.
          entries
              .into_iter()
              .map(|entry| {
                  let reference = DurableEventLogEntryRef {
                      durable_task_external_id: self.durable.task_id.clone(),
                      invocation_count: self.durable.invocation_count,
                      branch_id: entry.branch_id,
                      node_id: entry.node_id,
                  };
                  Ok(DurableRunHandle {
                      run_id: entry.workflow_run_external_id,
                      task_name: name.to_string(),
                      wait: self.durable.stream.claim_entry(reference).map_err(task_error)?,
                      context: self.context.clone(),
                  })
              })
              .collect()
      }
  ```
  `RunOpts::has_child_key()`는 `pub(crate)` 한 줄이다(`trigger.rs`).

- [ ] **`DurableRunHandle<O>`**(`durable/mod.rs`):
  ```rust
  /// A child run a durable handler started, and the result it is already
  /// waiting for.
  ///
  /// Dropping it gives that wait up; the child goes on running.
  #[must_use = "a durable run handle waits for nothing until `result` is awaited"]
  pub struct DurableRunHandle<O> {
      run_id: String,
      task_name: String,
      wait: crate::durable::stream::EntryWait,
      context: Context,
      _output: PhantomData<fn() -> O>,
  }

  impl<O> DurableRunHandle<O> {
      /// The engine's id for the child run. Readable before the result is
      /// waited for — logging it is the point.
      #[must_use]
      pub fn run_id(&self) -> &str { &self.run_id }
  }

  impl<O: DeserializeOwned> DurableRunHandle<O> {
      /// Waits for the child to finish and hands back its output.
      ///
      /// Takes `self` rather than `&self` — unlike
      /// [`RunHandle::result`](crate::RunHandle::result) — because a log
      /// entry completes **once**: the wait was registered when the child
      /// was spawned, and there is nothing for a second call to wait for.
      ///
      /// There is no time limit. A child that must not be waited for for
      /// ever needs a deadline of its own (a `cancel_if` on the child, say),
      /// not a `tokio::time::timeout` here: cutting a durable wait short
      /// changes what the next attempt does and is answered with
      /// [`Error::Nondeterminism`](crate::Error::Nondeterminism).
      ///
      /// # Errors
      ///
      /// [`TaskError`] — the child failed (carrying the engine's message),
      /// the run was cancelled while it waited, the stream ended, or the
      /// child's output is not an `O`.
      pub async fn result(self) -> Result<O, TaskError> { … }
  }
  ```
  `result`의 본문은 `DurableContext::wait`(`durable/mod.rs:486-501`)의 취소 `select!`를 **그대로** 따른다(한 줄 주석으로 그 이유를 잇는다).

- [ ] **자식 출력 파싱은 한 함수에 모은다**(`durable/mod.rs`), **Task 0 (c)가 잰 모양을 1차 경로로**:
  ```rust
  /// One child run's output, as the handler's own type.
  ///
  /// The engine completes a spawned child's log entry with <…Task 0 (c)의
  /// 관찰을 여기에 적는다…>. Anything that does not fit that shape is tried
  /// as the output itself before failing, so an engine that changes the
  /// wrapping costs a log line rather than every handler's result.
  fn child_output<O: DeserializeOwned>(
      run_id: &str,
      task_name: &str,
      payload: &[u8],
  ) -> Result<O, TaskError> { … }
  ```
  단위 테스트를 셋 둔다: 측정된 모양, **다른** 모양(대체 경로가 값을 건진다), 빈 페이로드(`{}`로 읽는다 — Go가 `map[string]any{}`를 돌려주는 자리, `durable_child.go:232-234`).

- [ ] **`WorkerBuilder::build`에 경고 한 줄**(`worker/mod.rs`, `engine_version`을 읽은 직후):
  ```rust
          if serves_durable
              && version::ensure_feature(
                  "spawning a child run from a durable handler",
                  version::DURABLE_SPAWN_MIN_ENGINE_VERSION,
                  &engine_version,
              )
              .is_err()
          {
              // Not an error: whether a durable handler ever spawns is not
              // knowable from its declaration, and refusing the whole worker
              // for a capability it may never use would be worse than a
              // handler that is told when it asks. The official SDKs do not
              // refuse registration either.
              tracing::warn!(
                  engine_version,
                  required = version::DURABLE_SPAWN_MIN_ENGINE_VERSION,
                  "this engine is too old for durable child spawns; \
                   `DurableContext::spawn` will be refused on this worker",
              );
          }
  ```

- [ ] `lib.rs`에 `DurableRunHandle`을 재노출하고, 크레이트 문서의 durable 문단에 한 문장을 더한다.

- [ ] 테스트를 통과시킨다:
  ```sh
  cargo test -p hatchet-client --test durable 2>&1 | tail -20
  cargo test -p hatchet-client --all-features --locked 2>&1 | tail -5
  ```

- [ ] 검사(+`RUSTDOCFLAGS="-D warnings" cargo doc …`) + `git add -A`

---
### Task 4: `EvictionPolicy`와 장부 — 규칙을 순수 함수로 (합격 기준 4·5의 절반)

**왜:** eviction 판정은 **시간·우선순위·용량이 얽힌 규칙**이고, 그것을 스트림·러너·워커에 흩뿌리면 시험할 수 없다. Go도 판정만 따로 떼어 두었다(`internal/eviction/cache.go`). 우리는 한 걸음 더 간다: **후보 선택을 순수 함수**로 두어 가짜 시계도 목 서버도 없이 단위 테스트로 규칙을 고정하고, **대기 진입/이탈은 RAII 가드**로 세어 취소·패닉에도 장부가 새지 않게 한다(Go의 `defer MarkActive`는 취소된 future에서는 돌지 않는 모양이다).

**Files**
- create: `crates/hatchet-client/src/durable/eviction.rs`
- modify: `crates/hatchet-client/src/durable/mod.rs` (`pub(crate) mod eviction;`)
- modify: `crates/hatchet-client/src/declare/task.rs`, `src/declare/workflow.rs`
- modify: `crates/hatchet-client/src/lib.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트**(`durable/eviction.rs`의 `mod tests`). 규칙 다섯 개를 그대로 옮긴다:
  ```rust
  use std::time::{Duration, Instant};

  use super::*;

  fn at(base: Instant, secs: u64) -> Instant {
      base + Duration::from_secs(secs)
  }

  /// A book with `runs` registered, each waiting since the given offset.
  fn book(base: Instant, runs: &[(&str, EvictionPolicy, Option<u64>)]) -> EvictionBook {
      let book = EvictionBook::default();
      for (id, policy, waiting_since) in runs {
          book.register(id, 1, Some(policy.clone()));
          if let Some(offset) = waiting_since {
              book.mark_waiting_at(id, "user_event", "approve", at(base, *offset));
          }
      }
      book
  }

  #[test]
  fn nothing_is_evicted_while_nothing_is_waiting() {
      let base = Instant::now();
      let book = book(base, &[("run-1", EvictionPolicy::ttl(Duration::from_secs(1)), None)]);
      assert!(book.candidate(at(base, 600), 1, CONFIG).is_none());
  }

  #[test]
  fn a_wait_past_its_ttl_is_evicted_and_the_reason_says_so() {
      let base = Instant::now();
      let book = book(base, &[("run-1", EvictionPolicy::ttl(Duration::from_secs(30)), Some(0))]);
      assert!(book.candidate(at(base, 29), 1000, CONFIG).is_none());
      let chosen = book.candidate(at(base, 30), 1000, CONFIG).expect("past the TTL");
      assert_eq!(chosen.task_id, "run-1");
      assert_eq!(chosen.invocation_count, 1);
      assert!(chosen.reason.contains("TTL"), "{}", chosen.reason);
      assert!(chosen.reason.contains("approve"), "{}", chosen.reason);
  }

  /// A TTL of zero means "never on time alone" — the Go default for a task
  /// with no policy at all, and the way to ask for capacity-only eviction.
  #[test]
  fn a_zero_ttl_is_never_evicted_on_time() {
      let base = Instant::now();
      let policy = EvictionPolicy::ttl(Duration::ZERO);
      let book = book(base, &[("run-1", policy, Some(0))]);
      assert!(book.candidate(at(base, 86_400), 1000, CONFIG).is_none());
  }

  #[test]
  fn capacity_pressure_evicts_only_once_the_slots_are_all_waiting_and_only_after_the_floor() {
      let base = Instant::now();
      let long = EvictionPolicy::ttl(Duration::from_secs(3600));
      let book = book(base, &[("run-1", long.clone(), Some(0)), ("run-2", long, Some(5))]);
      // Three durable slots, two waiting: no pressure.
      assert!(book.candidate(at(base, 60), 3, CONFIG).is_none());
      // Two slots, two waiting, but run-2 has not waited the floor yet…
      let chosen = book.candidate(at(base, 11), 2, CONFIG).expect("under pressure");
      assert_eq!(chosen.task_id, "run-1", "the one that has waited longest and long enough");
      assert!(chosen.reason.contains("capacity"), "{}", chosen.reason);
      // …and a run that forbids it is never a capacity candidate.
      let book = book(
          base,
          &[("run-1", EvictionPolicy::ttl(Duration::from_secs(3600)).allow_capacity_eviction(false), Some(0))],
      );
      assert!(book.candidate(at(base, 600), 1, CONFIG).is_none());
  }

  #[test]
  fn the_lowest_priority_goes_first_and_ties_break_on_the_longest_wait() {
      let base = Instant::now();
      let ttl = Duration::from_secs(10);
      let book = book(
          base,
          &[
              ("high", EvictionPolicy::ttl(ttl).priority(5), Some(0)),
              ("low", EvictionPolicy::ttl(ttl).priority(1), Some(5)),
              ("low-older", EvictionPolicy::ttl(ttl).priority(1), Some(2)),
          ],
      );
      let chosen = book.candidate(at(base, 60), 1000, CONFIG).expect("all three are past the TTL");
      assert_eq!(chosen.task_id, "low-older");
  }

  /// The reference count: a run in two waits at once is still one waiting
  /// run, and its clock starts at the *first* of them.
  #[test]
  fn nested_waits_count_once_and_date_from_the_outer_one() {
      let base = Instant::now();
      let book = EvictionBook::default();
      book.register("run-1", 1, Some(EvictionPolicy::ttl(Duration::from_secs(10))));
      let outer = book.mark_waiting_at("run-1", "spawn_child", "dev_child", at(base, 0));
      let inner = book.mark_waiting_at("run-1", "sleep", "sleep:5000ms", at(base, 5));
      drop(inner);
      // Still waiting, and still dated from the outer wait.
      let chosen = book.candidate(at(base, 10), 1000, CONFIG).expect("ten seconds since the outer wait");
      assert_eq!(chosen.task_id, "run-1");
      drop(outer);
      assert!(book.candidate(at(base, 600), 1000, CONFIG).is_none(), "no longer waiting");
  }

  #[test]
  fn a_run_with_no_policy_is_never_a_candidate() {
      let base = Instant::now();
      let book = EvictionBook::default();
      book.register("run-1", 1, None);
      let _waiting = book.mark_waiting_at("run-1", "sleep", "sleep:1000ms", at(base, 0));
      assert!(book.candidate(at(base, 86_400), 1, CONFIG).is_none());
  }

  #[test]
  fn an_unregistered_run_leaves_nothing_behind() {
      let base = Instant::now();
      let book = book(base, &[("run-1", EvictionPolicy::ttl(Duration::from_secs(1)), Some(0))]);
      book.unregister("run-1");
      assert!(book.candidate(at(base, 600), 1, CONFIG).is_none());
  }

  #[test]
  fn eviction_is_supported_from_the_version_the_official_sdks_gate_on() {
      assert!(!supported("v0.79.0"));
      assert!(supported(crate::version::MIN_ENGINE_VERSION));
      assert!(supported("v0.107.0"));
      // An engine that will not say is treated as capable, as Go does
      // (`sdks/go/client.go:503-510`): the check is skipped, not failed.
      assert!(supported("not a version"));
  }
  ```
  ```sh
  cargo test -p hatchet-client durable::eviction 2>&1 | tail -20
  ```

- [ ] **`EvictionPolicy`(공개)를 쓴다**(`durable/eviction.rs`). 밀레스톤의 모양 그대로, 기본값은 Go의 것:
  ```rust
  /// When a durable run that is waiting may be taken off this worker.
  ///
  /// A durable run that is parked on the engine — sleeping, waiting for an
  /// event, waiting for a child — is doing no work, but it is still holding
  /// one of the worker's `durable` slots
  /// ([`WorkerBuilder::durable_slots`](crate::WorkerBuilder::durable_slots)).
  /// An eviction policy lets the worker hand such a run back to the engine:
  /// the slot is freed at once, and the engine assigns the task again when
  /// what it was waiting for happens. The handler then runs **from the top**
  /// with a new invocation count, replaying its durable log — which is why
  /// eviction is safe exactly when a replay is (see [`DurableContext`]).
  ///
  /// Worker-side only: nothing about the policy reaches the engine except
  /// the eviction itself.
  ///
  /// ```
  /// use std::time::Duration;
  /// use hatchet_client::{EvictionPolicy, TaskBuilder};
  ///
  /// let approve = TaskBuilder::<(), ()>::new("approve")
  ///     .eviction_policy(EvictionPolicy::ttl(Duration::from_secs(5 * 60)).priority(-1))
  ///     .durable_handler(|ctx, _input| async move {
  ///         ctx.wait_for_event("approved").await?;
  ///         Ok(())
  ///     });
  /// # let _ = approve;
  /// ```
  #[derive(Clone, Debug, PartialEq, Eq)]
  #[must_use = "an eviction policy changes nothing until a task is declared with it"]
  pub struct EvictionPolicy {
      ttl: Duration,
      allow_capacity_eviction: bool,
      priority: i32,
  }

  impl EvictionPolicy {
      /// Evict this run once it has been waiting for `ttl` without a break.
      ///
      /// The clock starts when the run enters a wait and is reset when it
      /// leaves one; nested waits count as one. [`Duration::ZERO`] means
      /// "never on time alone", leaving only capacity eviction.
      pub fn ttl(ttl: Duration) -> Self { … }

      /// Whether this run may also be evicted when every durable slot is
      /// taken by a waiting run. `true` by default.
      pub fn allow_capacity_eviction(mut self, yes: bool) -> Self { … }

      /// Which runs go first when several are eligible: **lower goes
      /// first**. `0` by default.
      pub fn priority(mut self, priority: i32) -> Self { … }
  }

  impl Default for EvictionPolicy {
      /// Fifteen minutes, capacity eviction allowed, priority zero — the
      /// official Go SDK's defaults
      /// (`sdks/go/eviction_policy.go:21-25`).
      fn default() -> Self { … }
  }
  ```
  그리고 매니저 설정(내부 상수, Go의 `DefaultDurableEvictionConfig`):
  ```rust
  /// How the eviction manager runs. Go's defaults
  /// (`sdks/go/internal/eviction/manager.go:19-23`), kept as constants
  /// because nothing has asked to tune them yet.
  pub(crate) struct Config {
      /// How often the book is looked at.
      pub(crate) interval: Duration,
      /// Durable slots kept free of waiting runs. Zero, as in Go.
      pub(crate) reserve_slots: usize,
      /// How long a run must have been waiting before capacity pressure may
      /// evict it, so a burst of quick waits is not mistaken for congestion.
      pub(crate) min_wait_for_capacity: Duration,
  }
  ```

- [ ] **`EvictionBook`·`Record`·`WaitingGuard`·`candidate`를 쓴다.** 규칙은 위 「사전 확인한 사실」의 Go 절 그대로이고, 구조만 우리 것이다:
  - `EvictionBook { runs: Mutex<HashMap<String, Record>> }`, `Arc`로 공유.
  - `register(task_id, invocation_count, policy)` / `unregister(task_id)`.
  - `mark_waiting(task_id, kind, resource) -> WaitingGuard` — `Instant::now()`판. 테스트용 `mark_waiting_at(…, at: Instant)`는 `#[cfg(test)]`가 아니라 **같은 함수의 인자**로 둔다(`mark_waiting`이 `mark_waiting_at(.., Instant::now())`를 부른다) — 시간을 인자로 받는 코드는 테스트가 시계를 흉내 내지 않아도 된다.
  - `WaitingGuard`의 `Drop`이 참조 계수를 줄이고 0이면 `waiting_since = None`.
  - `candidate(now: Instant, durable_slots: usize, config: Config) -> Option<Candidate>` — 순수 판정(장부를 읽기만 한다), `Candidate { task_id, invocation_count, reason }`.
  - `supported(engine_version: &str) -> bool` — `version::ensure_feature("durable eviction", EVICTION_MIN_ENGINE_VERSION, …)`가 `Err(UnsupportedFeature)`일 때만 `false`, **읽을 수 없는 버전은 `true`**(Go가 버전을 못 읽으면 검사를 건너뛴다 — `sdks/go/client.go:503-510`).
  - `EVICTION_MIN_ENGINE_VERSION`은 `version.rs`에 두고 rustdoc에 **「Corrections」 3번**(이 게이트는 `MIN_ENGINE_VERSION`과 같은 값이라 실제로는 도달 불가)을 적는다.

- [ ] **선언에 정책을 붙인다**(`declare/task.rs`):
  ```rust
      /// Attaches an [`EvictionPolicy`] to this task.
      ///
      /// Only durable tasks are ever evicted, and a policy on an ordinary
      /// task is ignored — with a warning at
      /// [`WorkerBuilder::build`](crate::WorkerBuilder::build), since it
      /// almost always means the handler was meant to be
      /// [`durable_handler`](Self::durable_handler).
      pub fn eviction_policy(mut self, policy: EvictionPolicy) -> Self { … }
  ```
  `TaskOptions`에 `eviction_policy: Option<EvictionPolicy>`, `TaskDef`·`RegisteredAction`으로 그대로 흘려보낸다(`declare/workflow.rs::actions`). **와이어에는 아무것도 나가지 않는다** — `task_opts`는 건드리지 않는다.
  단위 테스트: 정책을 단 durable 작업의 `CreateTaskOpts`가 **정책 없는 것과 바이트 단위로 같다**(와이어에 새지 않는다는 증명).

- [ ] `lib.rs`에 `EvictionPolicy`를 재노출한다.

- [ ] ```sh
  cargo test -p hatchet-client durable::eviction 2>&1 | tail -10
  cargo test -p hatchet-client --all-features --locked 2>&1 | tail -5
  ```

- [ ] 검사 + `git add -A`

---
### Task 5: 워커의 eviction 매니저 — 장부를 실제로 채우고, 쫓아내고, 슬롯을 비운다 (합격 기준 4·5)

**왜:** Task 4는 규칙만 만들었다. 규칙이 **무엇을 보고 언제 도는지**, 그리고 쫓아낸 뒤 **슬롯이 정말 비는지**는 워커 배선의 일이다. 슬롯을 비우는 경로는 새로 만들 것이 없다 — 러너의 취소가 이미 (a) 핸들러를 깨우고(`context.cancelled()`, durable 대기는 그 `select!`로 깨어난다 — `durable/mod.rs:493-500`), (b) **터미널 이벤트를 억제하고**(`runner.rs:431-439`), (c) 실행 future가 풀리면서 **`SlotGuard`가 퍼밋을 돌려준다**(`runner.rs:559-565`). eviction은 그 경로를 **`eviction_ack`를 받은 뒤에** 부르기만 하면 된다.

**Files**
- modify: `crates/hatchet-client/src/durable/eviction.rs` (매니저 루프)
- modify: `crates/hatchet-client/src/durable/mod.rs` (대기 가드)
- modify: `crates/hatchet-client/src/worker/runner.rs`, `src/worker/mod.rs`
- modify: `crates/hatchet-client/tests/durable.rs`

- [ ] 디스크를 본다(`df -h /`).

- [ ] **먼저 실패하는 테스트**(`tests/durable.rs`). 합격 기준 4가 요구하는 세 가지를 **한 테스트에서 따로따로** 단언한다 — 요청이 나갔는가, 핸들러가 멈췄는가(그리고 **보고되지 않았는가**), 슬롯이 비었는가:
  ```rust
  /// Criterion 4: a durable run that sits in a wait past its TTL is handed
  /// back to the engine — and what that frees is a real slot, not just a
  /// number.
  #[tokio::test]
  async fn a_wait_past_its_ttl_is_evicted_the_run_is_dropped_and_the_slot_comes_back() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let parked = TaskBuilder::<Value, Value>::new("parked")
          // Well under the manager's one-second tick, so the first tick
          // after the wait begins already finds it eligible.
          .eviction_policy(EvictionPolicy::ttl(Duration::from_millis(200)))
          .durable_handler(move |ctx, _input| {
              let observed = observed.clone();
              async move {
                  let _ = observed.send(("started", ctx.task_run_id().to_string()));
                  let event = ctx.wait_for_event("approve").await;
                  // Unreachable in this test: the wait ends with the run's
                  // cancellation, and a cancelled run reports nothing.
                  let _ = observed.send(("woke", format!("{event:?}")));
                  Ok(json!({}))
              }
          });

      let worker = client
          .worker("evicting")
          // One slot, so "the slot came back" is observable: the second run
          // cannot start until the first gives it up.
          .durable_slots(1)
          .register(&parked)
          .build()
          .await
          .expect("the mock accepts the registration");
      let running = spawn(worker);
      engine.wait_for_durable_streams(1).await;
      engine.push_action(AssignedAction {
          durable_task_invocation_count: Some(1),
          ..start_action("run-1", "dev_parked:run")
      });
      assert_eq!(within(observations.recv()).await.unwrap(), ("started", "run-1".to_string()));

      // 1. The worker asks the engine to take the invocation back.
      let evict = within(engine.expect_evict_invocation()).await;
      assert_eq!(evict.durable_task_external_id, "run-1");
      assert_eq!(evict.invocation_count, 1);
      let reason = evict.reason.unwrap_or_default();
      assert!(reason.contains("TTL"), "{reason}");
      assert!(reason.contains("approve"), "the reason names what it was waiting on: {reason}");

      // 2. The run is dropped without a terminal event — an evicted run
      //    belongs to the engine, exactly as a cancelled one does. The
      //    control is the second run below, which *does* report.
      engine.push_action(AssignedAction {
          durable_task_invocation_count: Some(1),
          ..start_action("run-2", "dev_parked:run")
      });
      // 3. …and it only starts because the first gave its slot back.
      assert_eq!(within(observations.recv()).await.unwrap(), ("started", "run-2".to_string()));
      assert!(
          !reported(&engine, "run-1", StepActionEventType::StepEventTypeCompleted),
          "an evicted run reports no completion",
      );
      assert!(
          !reported(&engine, "run-1", StepActionEventType::StepEventTypeFailed),
          "an evicted run reports no failure either",
      );

      running.stop().await.expect("the worker stops cleanly");
  }

  /// The manager acts on policies and nothing else: a durable task with no
  /// policy waits for ever, and the control is the run above that did not.
  #[tokio::test]
  async fn a_durable_task_with_no_eviction_policy_is_never_evicted() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let parked = TaskBuilder::<Value, Value>::new("parked").durable_handler(move |ctx, _input| {
          let observed = observed.clone();
          async move {
              let _ = observed.send(ctx.task_run_id().to_string());
              ctx.wait_for_event("approve").await?;
              Ok(json!({}))
          }
      });
      let worker = client
          .worker("patient")
          .register(&parked)
          .build()
          .await
          .expect("the mock accepts the registration");
      let running = spawn(worker);
      engine.wait_for_durable_streams(1).await;
      engine.push_action(AssignedAction {
          durable_task_invocation_count: Some(1),
          ..start_action("run-1", "dev_parked:run")
      });
      assert_eq!(within(observations.recv()).await.unwrap(), "run-1");
      // Several manager ticks' worth of real time, and the wait is still
      // the only thing on the wire.
      tokio::time::sleep(Duration::from_secs(3)).await;
      assert!(
          engine
              .durable_requests()
              .iter()
              .all(|request| !matches!(
                  request.message,
                  Some(durable_task_request::Message::EvictInvocation(_))
              )),
          "nothing was evicted without a policy",
      );
      assert_eq!(wait_fors(&engine).len(), 1, "the wait itself did go out");

      running.stop().await.expect("the worker stops cleanly");
  }

  /// Criterion 5, rewritten (「Corrections」 3): this SDK's floor *is* the
  /// eviction minimum, so an engine too old for eviction is refused before
  /// a policy could be ignored — a stronger guarantee than a warning.
  #[tokio::test]
  async fn an_engine_below_the_sdks_floor_is_refused_rather_than_run_without_eviction() {
      let engine = MockEngine::start().await;
      engine.set_version("v0.79.0");
      let client = client_for(&engine);
      let parked = TaskBuilder::<Value, Value>::new("parked")
          .eviction_policy(EvictionPolicy::default())
          .durable_handler(|ctx, _input: Value| async move {
              ctx.cancelled().await;
              Ok(json!({}))
          });
      let error = client
          .worker("old-engine")
          .register(&parked)
          .build()
          .await
          .expect_err("v0.79.0 is below the SDK's minimum");
      assert!(
          matches!(error, hatchet_client::Error::UnsupportedEngine { .. }),
          "{error:?}",
      );
  }
  ```
  ```sh
  cargo test -p hatchet-client --test durable 2>&1 | tail -20
  ```

- [ ] **대기 가드를 durable 경로에 건다**(`durable/mod.rs`). `DurableInvocation`에 `book: Option<Arc<EvictionBook>>`를 더하고:
  - `DurableContext::wait`(`:458`)의 맨 앞에서 `let _waiting = self.durable.mark_waiting(kind, resource);` — `kind`/`resource`는 `ConditionSet`에서 뽑는다(전부 sleep이면 `"sleep"`, 전부 이벤트면 `"user_event"`, 섞이면 `"wait_for"`; `resource`는 **readable key들을 정렬해 첫 번째**, 이미 결정적인 값이다). 사유 문자열에 그대로 실려 대시보드·로그에서 "무엇을 기다리다 쫓겨났는가"가 보인다(Go와 같은 정보 — `cache.go:298-321`).
  - `DurableRunHandle::result`에서 `let _waiting = … mark_waiting("spawn_child", &self.task_name);` — 공식 SDK 둘 다 이 이름을 쓴다(`durable_child.go:216`, `context.py:1085-1086`).
  - **`memo`에는 걸지 않는다**(왕복이 짧고, Go도 걸지 않는다).
  - 가드는 `Option<WaitingGuard>`이고 `book`이 없으면 `None`이다 — 정책이 하나도 없는 워커는 장부 자체를 만들지 않는다.

- [ ] **러너가 실행을 장부에 올린다**(`worker/runner.rs`):
  - `RegisteredAction`에 `eviction_policy: Option<EvictionPolicy>`(Task 4에서 이미 흘러온다).
  - `Inner`에 `eviction: Option<Arc<EvictionBook>>`.
  - `execute`(`:472-491`)에서 durable 액션이면 `book.register(task_run_external_id, invocation_count, registered.eviction_policy.clone())`를 부르고, **해제는 `DurableInvocation`이 드롭될 때**(`Drop` 구현 또는 `RegistrationGuard` 필드)로 둔다 — 핸들러가 어떻게 끝나든(완료·실패·취소·패닉) 장부가 비는 유일한 방법이다.
  - **정책이 없는 액션도 등록한다**(정책은 `None`): 용량 압박은 "대기 중인 실행 수"를 세는데, 정책 없는 실행도 **슬롯을 차지하므로** 세어야 압박 판정이 맞다. 다만 `candidate`는 정책 없는 실행을 **후보로 고르지 않는다**(Task 4의 테스트 `a_run_with_no_policy_is_never_a_candidate`). Go와 같다(`cache.go:188-196`은 후보에서만 거른다).

- [ ] **매니저 루프**(`durable/eviction.rs`):
  ```rust
  /// Looks at the book once every [`Config::interval`] and hands back the
  /// runs that have waited too long, or that a full worker cannot afford.
  ///
  /// One eviction at a time and in the engine's own order: the request is
  /// sent, its `eviction_ack` awaited, and only then is the run cancelled —
  /// dropping it first would leave a run that nothing is coming back for.
  /// A tick keeps choosing until the book offers nothing new, so a worker
  /// that is badly over-subscribed sheds several runs in one pass (Go does
  /// the same — `manager.go:141-182`).
  pub(crate) async fn run(
      book: Arc<EvictionBook>,
      stream: DurableStream,
      cancel: impl Fn(&str) + Send + 'static,
      durable_slots: usize,
      config: Config,
      stop: CancellationToken,
  ) {
      let mut ticker = tokio::time::interval(config.interval);
      ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
      loop {
          tokio::select! {
              () = stop.cancelled() => return,
              _ = ticker.tick() => {}
          }
          let mut tried: HashSet<String> = HashSet::new();
          while let Some(candidate) = book.candidate(Instant::now(), durable_slots, config) {
              if !tried.insert(candidate.task_id.clone()) {
                  break;
              }
              tracing::info!(
                  task_run_external_id = %candidate.task_id,
                  invocation_count = candidate.invocation_count,
                  reason = %candidate.reason,
                  "handing a waiting durable run back to the engine",
              );
              match stream
                  .send_evict(
                      &candidate.task_id,
                      candidate.invocation_count,
                      Some(candidate.reason.clone()),
                  )
                  .await
              {
                  Ok(()) => {
                      // The engine has recorded it; now the local half —
                      // the same cancellation an engine-sent one takes, so
                      // the handler stops, no terminal event is reported,
                      // and the durable slot goes back.
                      book.unregister(&candidate.task_id);
                      cancel(&candidate.task_id);
                  }
                  Err(error) => {
                      tracing::warn!(
                          task_run_external_id = %candidate.task_id,
                          %error,
                          "the engine did not acknowledge an eviction; leaving the run alone",
                      );
                      break;
                  }
              }
          }
      }
  }
  ```
  **주의:** `send_evict`를 `select!`의 분기 안에서 기다리지 않는다 — `stop`이 그 사이에 떨어지면 `Worker::run`의 `durable_stop`이 스트림을 닫고 `send_evict`가 `stopped()`로 깨어난다(경로가 이미 있다).

- [ ] **워커가 장부와 매니저를 배선한다**(`worker/mod.rs`):
  - `build`: 등록된 durable 액션 중 정책이 하나라도 있으면 그리고 `eviction::supported(&engine_version)`이면 `Arc<EvictionBook>`를 만든다. **지원하지 않으면** `tracing::warn!(engine_version, required = …, tasks = …, "engine does not support durable eviction; the configured policies are ignored")`를 남기고 정책을 버린다(Go·Python과 같은 문구 — 「Corrections」 3번대로 실제로는 도달 불가하다는 주석을 함께 단다).
  - **durable이 아닌 작업에 정책이 달려 있으면** `tracing::warn!`(정책이 조용히 죽는 흔한 실수다).
  - `Worker` 구조체에 `eviction: Option<Arc<EvictionBook>>`와 durable 슬롯 수를 들고, `run`(`:522-524`, durable 스트림을 `start`하는 자리)에서 매니저를 스폰한다. 취소 훅은 `on_server_evict`(`:331-349`)와 **같은 모양의 약한 참조**다(러너가 스트림을 소유하므로 강한 참조는 순환이다).
  - 매니저는 `durable_stop` 토큰으로 멈춘다 — **드레인보다 먼저 멈추지 않는다**(`:597`에서 함께 꺼진다): 드레인 중에 쫓아내면 정상 종료가 기다려 주려던 실행을 빼앗는다(「Corrections」 10번).

- [ ] 테스트를 통과시킨다. **이 테스트들은 실제 시간으로 몇 초 걸린다**(1 Hz 틱) — `NEVER`(10초) 안이면 정상이다:
  ```sh
  cargo test -p hatchet-client --test durable 2>&1 | tail -20
  cargo test -p hatchet-client --all-features --locked 2>&1 | tail -5
  ```

- [ ] 검사 + `git add -A`

---
### Task 6: `RestoreEvictedTask` — 스파이크가 쓸모를 보였을 때만 (**Task 0 결론 (e)에 따라 분기**)

**왜:** 공식 저장소에 **호출자가 없다**(전수 grep: proto와 Go 목뿐). 호출자가 없는 RPC를 공개 API로 만드는 것은 추측을 굳히는 일이므로, **실측이 긍정일 때만** 만든다.

**Files**
- modify: `crates/hatchet-client/src/runs/client.rs`, `src/runs/mod.rs`(문서), `crates/hatchet-client/tests/`(해당 테스트 파일)
- 또는 (부정일 때) `docs/plans/carryover.md`만

- [ ] **결론 (e)가 부정이면**(거부되거나, `requeued`가 무의미하거나, 불러도 재배정이 달라지지 않으면): **아무 코드도 만들지 않는다.** 이월에 관찰을 한 문단으로 적고(무엇을 불렀고 무엇이 왔는지, 어느 버전에서), Task 8의 README "Not yet supported"에 한 줄을 남긴다. **이 태스크는 여기서 끝난다.**

- [ ] **결론 (e)가 긍정이면** — 먼저 실패하는 테스트(목 서버):
  ```rust
  #[tokio::test]
  async fn restoring_an_evicted_task_asks_the_engine_to_requeue_it() {
      let engine = MockEngine::start().await;
      engine.set_restore_evicted(true);
      let client = client_for(&engine);
      assert!(client.runs().restore_evicted("task-run-1").await.unwrap());
      let asked = engine.requests_to::<RestoreEvictedTaskRequest>("RestoreEvictedTask");
      assert_eq!(asked.len(), 1);
      assert_eq!(asked[0].task_run_external_id, "task-run-1");

      engine.set_restore_evicted(false);
      assert!(!client.runs().restore_evicted("task-run-1").await.unwrap());
  }
  ```

- [ ] `RunsClient::restore_evicted`를 쓴다(`runs/client.rs`, `cancel`/`replay`와 같은 모양 — `retry::unary`로 감싸고 같은 오류 문서를 단다):
  ```rust
      /// Asks the engine to queue an **evicted** task run again.
      ///
      /// A task is evicted when the worker holding it handed it back while
      /// it waited ([`EvictionPolicy`](crate::EvictionPolicy)); the engine
      /// normally queues it again by itself when what it was waiting for
      /// happens, so this is for the case where it should be picked up
      /// **now** — an operator unsticking a run, say.
      ///
      /// `true` when the engine queued it, `false` when it had nothing to
      /// queue. <!-- Task 0 결론 (e)의 관찰을 여기에 한 문장으로 적는다. -->
      ///
      /// # Errors
      ///
      /// [`Error::Grpc`] when the call fails.
      pub async fn restore_evicted(&self, task_run_id: &str) -> Result<bool> { … }
  ```
  **`run_id`가 아니라 `task_run_id`다**(`RestoreEvictedTaskRequest.task_run_external_id` — `api-contracts/dispatcher/dispatcher.proto:490-492`): rustdoc에 `RunDetails::tasks()`로 그 id를 얻는 법을 한 줄로 적는다.

- [ ] 검사 + `git add -A`

---
### Task 7: 통합 테스트 — 합격 기준 6·7·8 (**Docker 필요**)

**왜:** 목은 "SDK가 무엇을 보내는가"만 증명한다. **엔진이 정말 같은 자식을 재생해 주는가, 쫓겨난 작업을 정말 돌려주는가**는 실제 엔진에서만 알 수 있다 — P1–P6이 계속 가르친 **수용 ≠ 동작**이다. 그리고 이 단계에는 **버전이 갈리는 기능**이 있으므로, 전 단계 공통 규칙(`:36`)대로 낮은 버전에는 **게이트 테스트**가 있어야 한다.

**Files**
- modify: `crates/hatchet-integration-tests/tests/engine/durable.rs`

- [ ] 디스크를 본다(`df -h /`). **엔진 이미지 둘을 다 받아야 한다.**

- [ ] **파일 머리말에 P7 문단을 잇고, 상수 둘을 더한다**(기존 상수 `:56-71` 아래):
  ```rust
  /// How long the worker's eviction manager is given to notice a wait that
  /// is past its TTL and hand the run back.
  ///
  /// The manager looks once a second; this is twenty times that, because a
  /// scan that is merely late must not read as one that never happened.
  const EVICT_LIMIT: Duration = Duration::from_secs(20);

  /// How long a run that was evicted is given to come back and finish once
  /// what it was waiting for has happened: the engine's re-assignment
  /// (28.7–30.2 s measured in P6) plus the replay's own work.
  const RESTORE_LIMIT: Duration = Duration::from_secs(180);
  ```

- [ ] **합격 기준 6 (v0.107.0 — spawn이 되는 버전)**: 부모가 자식 셋을 띄우고 셋을 모은다.
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn a_durable_parent_spawns_three_children_and_collects_every_result() {
      let engine = harness::engine().await;
      if !spawn_supported(engine) {
          // The gate test below is this version's half of criterion 6.
          eprintln!("skipping the durable fan-out on {}", engine.version());
          return;
      }
      let namespace = harness::namespace("durable_fanout");
      let client = engine.client(&namespace);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let child = TaskBuilder::<Value, Value>::new("child")
          .handler(|_ctx, input: Value| async move {
              Ok(json!({"doubled": input["n"].as_i64().unwrap_or(0) * 2}))
          });
      let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
          let child = child.clone();
          move |ctx, _input| {
              let (child, observed) = (child.clone(), observed.clone());
              async move {
                  let handles = ctx
                      .spawn_many(
                          &child,
                          &[json!({"n": 1}), json!({"n": 2}), json!({"n": 3})],
                          RunOpts::default(),
                      )
                      .await?;
                  // The ids are readable before anything is awaited, which
                  // is what makes the fan-out observable at all.
                  let ids: Vec<String> = handles.iter().map(|h| h.run_id().to_string()).collect();
                  let _ = observed.send(Seen::Spawned(ctx.invocation_count(), ids));
                  let mut doubled = Vec::new();
                  // Awaited one at a time on purpose: every handle has been
                  // waiting since it was spawned, so a slow first child may
                  // not cost the others their results.
                  for handle in handles {
                      let output: Value = handle.result().await?;
                      doubled.push(output["doubled"].as_i64().unwrap_or_default());
                  }
                  Ok(json!({"doubled": doubled}))
              }
          }
      });

      // Two workers' worth of slots on one worker: the parent holds a
      // durable slot while the children hold default ones.
      let worker = harness::spawn(
          client
              .worker("fanout")
              .slots(4)
              .register(&parent)
              .register(&child)
              .build()
              .await
              .unwrap(),
      );
      let handle = parent
          .run_no_wait(&client, &json!({}), RunOpts::default())
          .await
          .unwrap();
      let Seen::Spawned(invocation, ids) =
          harness::within_for("the parent spawns its children", START_LIMIT, observations.recv())
              .await
              .unwrap()
      else {
          panic!("the first observation is the spawn")
      };
      assert_eq!(invocation, 1);
      assert_eq!(ids.len(), 3);
      assert_eq!(
          ids.iter().collect::<std::collections::HashSet<_>>().len(),
          3,
          "three children, three run ids: {ids:?}",
      );

      let output: Value =
          harness::within_for("the parent collects its children", RUN_LIMIT * 3, handle.result())
              .await
              .unwrap();
      assert_eq!(output, json!({"doubled": [2, 4, 6]}));
      worker.stop().await;
  }

  /// Whether this engine is new enough for `DurableContext::spawn`, by the
  /// same rule the SDK applies — so the test and the SDK cannot disagree.
  fn spawn_supported(engine: &harness::Engine) -> bool {
      // A crude compare is enough here: both are `vMAJOR.MINOR.PATCH`.
      engine.version() == hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION
          || engine.version() > hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION
  }
  ```
  > **구현자에게:** `spawn_supported`를 문자열 비교로 두지 말고, **`hatchet_client`가 공개한 것으로 판정할 수 있으면 그것을 쓴다**(예: `Client::check_engine_version`류가 있으면). 없다면 하네스에 `requested_version()`을 파싱하는 작은 헬퍼(`semver` 없이 `split('.')` 세 조각)를 쓰고, 그 함수에 **"SDK의 게이트와 같은 규칙을 두 번 쓰고 있다"**는 주석을 단다.

- [ ] **합격 기준 6의 나머지 절반 — 게이트 테스트 (v0.80.0)**: `spawn`이 거절되고 **스트림은 살아 있다.**
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn spawning_on_an_engine_that_cannot_take_it_is_refused_and_the_stream_survives() {
      let engine = harness::engine().await;
      if spawn_supported(engine) {
          eprintln!("skipping the spawn gate test on {}", engine.version());
          return;
      }
      // Why this test exists: on this engine a `trigger_runs` request is
      // not refused by the engine, it ends the whole durable stream with an
      // `Internal` — taking every durable wait on the worker with it (P6
      // Task 0, conclusion (h)). The SDK must therefore refuse the call
      // itself, and the proof is not the error but what happens *after* it.
      let namespace = harness::namespace("durable_spawn_gate");
      let client = engine.client(&namespace);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let child = TaskBuilder::<Value, Value>::new("child")
          .handler(|_ctx, _input| async { Ok(json!({})) });
      let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
          let child = child.clone();
          move |ctx, _input| {
              let (child, observed) = (child.clone(), observed.clone());
              async move {
                  let refused = ctx.spawn(&child, &json!({}), RunOpts::default()).await;
                  let _ = observed.send(Seen::Refused(
                      refused.err().map(|error| error.message().to_string()),
                  ));
                  // The control: the very next durable step still works, so
                  // the refusal cost this worker nothing.
                  ctx.sleep_for(Duration::from_secs(5)).await?;
                  Ok(json!({"stream": "alive"}))
              }
          }
      });

      let worker = harness::spawn(
          client
              .worker("spawn-gate")
              .register(&parent)
              .register(&child)
              .build()
              .await
              .unwrap(),
      );
      let handle = parent
          .run_no_wait(&client, &json!({}), RunOpts::default())
          .await
          .unwrap();
      let Seen::Refused(message) =
          harness::within_for("the spawn is refused", START_LIMIT, observations.recv())
              .await
              .unwrap()
      else {
          panic!("the first observation is the refusal")
      };
      let message = message.expect("the SDK refused the spawn rather than sending it");
      assert!(message.contains(engine.version()), "{message}");

      let output: Value =
          harness::within_for("the durable run finishes anyway", RUN_LIMIT * 2, handle.result())
              .await
              .unwrap();
      assert_eq!(output, json!({"stream": "alive"}));
      worker.stop().await;
  }
  ```

- [ ] **합격 기준 7 (v0.107.0)**: TTL을 넘긴 대기가 쫓겨나고, 이벤트가 오면 돌아와 끝난다.
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn a_wait_past_its_ttl_is_evicted_and_the_run_comes_back_when_the_event_arrives() {
      let engine = harness::engine().await;
      if harness::requested_version() != "v0.107.0" {
          // Gated on Task 0 결론 (d)/(g): whether an evicted task is
          // re-assigned at all was only <…채울 것…> on this version.
          eprintln!("skipping the eviction round trip on {}", engine.version());
          return;
      }
      let namespace = harness::namespace("durable_eviction");
      let client = engine.client(&namespace);
      let (observed, mut observations) = mpsc::unbounded_channel();

      let approve = TaskBuilder::<Value, Value>::new("approve")
          // Long enough that the first attempt is certainly parked and not
          // merely slow, short enough to keep the test honest.
          .eviction_policy(EvictionPolicy::ttl(Duration::from_secs(5)))
          .durable_handler(move |ctx, _input| {
              let observed = observed.clone();
              async move {
                  let _ = observed.send(Seen::Started(
                      ctx.task_run_id().to_string(),
                      ctx.invocation_count(),
                  ));
                  let event = ctx.wait_for_event("approve").await?;
                  Ok(json!({"invocation": ctx.invocation_count(), "by": event.payload["by"]}))
              }
          });

      let worker = harness::spawn(
          client.worker("evicting").durable_slots(4).register(&approve).build().await.unwrap(),
      );
      let handle = approve.run_no_wait(&client, &json!({}), RunOpts::default()).await.unwrap();
      let Seen::Started(task_run_id, first) =
          harness::within_for("the durable task starts", START_LIMIT, observations.recv())
              .await
              .unwrap()
      else {
          panic!("the first observation is the start")
      };
      assert_eq!(first, 1);

      // The eviction itself, seen from the engine's side rather than from
      // the worker's logs.
      harness::within_for("the engine marks the task evicted", EVICT_LIMIT, async {
          loop {
              let details = client.runs().details(handle.id()).await.unwrap();
              let evicted = details
                  .tasks()
                  .any(|(_, task)| task.id() == task_run_id && task.is_evicted());
              if evicted {
                  // Recorded rather than asserted: the proto says the status
                  // stays RUNNING (`workflows.proto:225`), and Task 0 (d)
                  // measured what really comes back.
                  eprintln!("evicted: run status {:?}", details.status());
                  return;
              }
              tokio::time::sleep(Duration::from_millis(250)).await;
          }
      })
      .await;

      // And the return: the event releases the wait, the engine hands the
      // task out again, and the handler runs from the top with a new
      // invocation count.
      client.events().push("approve", &json!({"by": "ops"})).await.unwrap();
      let Seen::Started(again, second) = harness::within_for(
          "the evicted task is assigned again",
          RESTORE_LIMIT,
          observations.recv(),
      )
      .await
      .unwrap() else {
          panic!("the next observation is the second start")
      };
      assert_eq!(again, task_run_id, "the same task run came back");
      assert!(second > first, "a new attempt: {first} → {second}");

      let output: Value =
          harness::within_for("the restored run finishes", RESTORE_LIMIT, handle.result())
              .await
              .unwrap();
      assert_eq!(output["by"], json!("ops"));
      assert_eq!(output["invocation"], json!(second));
      worker.stop().await;
  }
  ```

- [ ] **합격 기준 8 (두 버전)**: durable 슬롯 하나, durable 실행 둘 — 용량 압박으로 대기 중인 쪽이 쫓겨나 **둘 다 진행한다**. 대조군(정책 없는 쪽)은 **같은 테스트 안에** 둔다.
  ```rust
  #[tokio::test(flavor = "multi_thread")]
  #[ignore = "needs Docker"]
  async fn one_durable_slot_holds_two_runs_only_when_a_policy_lets_the_waiting_one_go() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("durable_capacity");
      let client = engine.client(&namespace);

      // A. The control: no policy, one slot, two runs. The second never
      //    starts — and the first having started in the same window is what
      //    makes that a fact rather than a slow engine.
      let (patient_observed, mut patient) = mpsc::unbounded_channel();
      let patient_task = TaskBuilder::<Value, Value>::new("patient").durable_handler(move |ctx, _input| {
          let observed = patient_observed.clone();
          async move {
              let _ = observed.send(ctx.task_run_id().to_string());
              ctx.wait_for_event("release").await?;
              Ok(json!({}))
          }
      });
      let control = harness::spawn(
          client.worker("patient").durable_slots(1).register(&patient_task).build().await.unwrap(),
      );
      let first = patient_task.run_no_wait(&client, &json!({}), RunOpts::default()).await.unwrap();
      let second = patient_task.run_no_wait(&client, &json!({}), RunOpts::default()).await.unwrap();
      let started = harness::within_for("the first run starts", START_LIMIT, patient.recv())
          .await
          .unwrap();
      // Well past the capacity floor (10 s) and several manager ticks: with
      // no policy nothing gives.
      tokio::time::sleep(Duration::from_secs(20)).await;
      assert!(
          patient.try_recv().is_err(),
          "the second run cannot start while the first holds the only durable slot",
      );
      client.events().push("release", &json!({})).await.unwrap();
      let _ = harness::within_for("the first run finishes", RUN_LIMIT * 2, first.result()).await;
      control.stop().await;
      drop(second);
      eprintln!("control: the run that held the slot was {started}");

      // B. The same shape with a policy that allows capacity eviction and
      //    nothing else — `ttl(ZERO)` means "never on time alone", so this
      //    can only be the capacity rule firing.
      let (observed, mut observations) = mpsc::unbounded_channel();
      let sheddable = TaskBuilder::<Value, Value>::new("sheddable")
          .eviction_policy(EvictionPolicy::ttl(Duration::ZERO))
          .durable_handler(move |ctx, _input| {
              let observed = observed.clone();
              async move {
                  let _ = observed.send((ctx.task_run_id().to_string(), ctx.invocation_count()));
                  ctx.wait_for_event("release").await?;
                  Ok(json!({"ok": true}))
              }
          });
      let worker = harness::spawn(
          client.worker("shedding").durable_slots(1).register(&sheddable).build().await.unwrap(),
      );
      let a = sheddable.run_no_wait(&client, &json!({}), RunOpts::default()).await.unwrap();
      let b = sheddable.run_no_wait(&client, &json!({}), RunOpts::default()).await.unwrap();
      let (first_id, _) = harness::within_for("the first sheddable run starts", START_LIMIT, observations.recv())
          .await
          .unwrap();
      // The capacity floor is ten seconds, the manager looks once a second.
      let (second_id, _) = harness::within_for(
          "the waiting run is shed and the other starts",
          EVICT_LIMIT + Duration::from_secs(20),
          observations.recv(),
      )
      .await
      .unwrap();
      assert_ne!(first_id, second_id, "the slot went to the other run");

      client.events().push("release", &json!({})).await.unwrap();
      // Both finish: the one that kept the slot, and the one that was shed
      // and came back. <!-- Task 0 결론 (g)가 v0.80.0에서 재배정을 보지
      // 못했다면, 이 두 줄은 v0.107.0에서만 돌리고 v0.80.0에서는 "슬롯이
      // 넘어갔다"까지만 단언한 뒤 이유를 주석과 carryover에 적는다. -->
      let _: Value = harness::within_for("run A finishes", RESTORE_LIMIT, a.result()).await.unwrap();
      let _: Value = harness::within_for("run B finishes", RESTORE_LIMIT, b.result()).await.unwrap();
      worker.stop().await;
  }
  ```

- [ ] `Seen`에 새 변형(`Spawned`, `Refused`)을 더한다(기존 enum, `durable.rs`).

- [ ] 두 버전을 백그라운드로 돌리고 로그를 본다:
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4 > /tmp/p7-it-107.log 2>&1' &
  bash -c 'HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored durable:: --test-threads=4 > /tmp/p7-it-80.log 2>&1' &
  # 몇 분마다
  tail -40 /tmp/p7-it-107.log /tmp/p7-it-80.log
  ```
  **비결정적으로 실패하면 테스트를 느슨하게 만들지 말고 원인을 찾는다** — 관찰이 모자라면 관찰을 더한다.

- [ ] 검사 + `git add -A`

---
### Task 8: 문서, 예제, Sacho, 이월, 밀레스톤

**Files**
- modify: `crates/hatchet-client/src/durable/{mod.rs,eviction.rs}`(rustdoc 마무리), `src/lib.rs`
- create: `crates/hatchet-client/examples/durable_fanout.rs`
- modify: `crates/hatchet-client/examples/durable_approval.rs`, `examples/README.md`
- modify: `README.md`, `crates/hatchet-client/README.md`
- create: `changes.d/hatchet-client/*.md`
- modify: `docs/plans/carryover.md`, `docs/2026-09-22-hatchet-rs-post-mvp.md`

- [ ] **`DurableContext`의 「Determinism」 절에 spawn을 넣는다**(`durable/mod.rs:103-129`). 규칙은 늘어나지 않고 **예가 하나 는다**:
  ```text
  * A spawn is a durable operation like any other: reach the same spawns,
    in the same order, on every attempt. The engine hands a replayed spawn
    the runs it started the first time, so the children are not started
    twice — but only if the spawn is in the same place in the log.
  ```
  그리고 **eviction을 한 문단으로** 더한다: 대기 중에 쫓겨날 수 있다는 것, 쫓겨나면 핸들러가 취소되고 **엔진이 다시 배정하면 처음부터 다시 돈다**는 것, 그래서 **replay가 안전한 핸들러만 정책을 달아야 한다**는 것.

- [ ] **`examples/durable_fanout.rs`**(새 예제, **v0.107.0에서 실제로 돌려 보고** 마지막 줄을 `examples/README.md`에 적는다):
  ```rust
  //! A durable fan-out: the parent spawns three children in one request,
  //! collects their outputs, and survives being restarted in the middle —
  //! the engine hands the replayed spawn the same three runs instead of
  //! starting three more.
  //!
  //! Needs an engine that can take `trigger_runs`; older ones refuse the
  //! spawn rather than losing the worker's durable stream.
  //!
  //! ```sh
  //! HATCHET_CLIENT_TOKEN=… cargo run -p hatchet-client --example durable_fanout
  //! ```
  ```
  본문은 `spawn_many` → `run_id()`를 로그에 찍고 → 차례로 `result()`를 모으는 모양이고, **`tokio::time::timeout`으로 자식을 잘라 내지 않는다**는 것이 드러나야 한다.

- [ ] **`examples/durable_approval.rs`에 정책 한 줄**을 더한다(`.eviction_policy(EvictionPolicy::ttl(Duration::from_secs(15 * 60)))`)와, 그것이 무엇을 뜻하는지 주석 두 줄(슬롯을 놓아 주고, 이벤트가 오면 돌아온다).

- [ ] **README 둘**:
  - "Supported scope": durable 행(`:172`)에 **`spawn`/`spawn_many`와 `EvictionPolicy`**를 더한다.
  - "Not yet supported / roadmap": `:179-181`의 항목에서 **durable 자식 spawn과 워커 시작 eviction을 지우고 `durable branching`(`AdminService.BranchDurableTask`)만 남긴다.** (`RestoreEvictedTask`를 만들지 않았다면 그 한 줄을 여기에 더한다.)
  - "Intentional design differences"(`:197-263`, 지금 **일곱** 항목이고 머리 문장이 `:199`의 "Seven"이다): **두 항목**을 더한다 — (8) **`DurableContext::spawn`의 엔진 최소 버전이 Go보다 높다**(Go는 `DurableEviction`(v0.80.0)으로 가르지만 — `sdks/go/durable_child.go:37-40` — 거기서는 요청이 스트림을 죽인다는 실측), (9) **정상 종료가 대기 중인 durable 실행을 쫓아내지 않는다**(Go의 `EvictAllWaiting` — `sdks/go/internal/eviction/manager.go:207-236` — 과 다르다; 이 SDK의 정상 종료는 진행 중인 작업을 기다린다는 기존 1번과 한 몸이다). **머리 문장을 "Nine"으로 고치고, 이어지는 "Other user-visible behavioural differences"(`:264-404`)의 번호를 8–30 → 10–32로 민다**(두 절은 번호를 이어 쓴다). `AGENTS.md`의 의도적 차이 목록에도 두 줄을 더한다.
  - "Known limitations": Task 0의 관찰 중 사용자가 알아야 하는 것 — **쫓겨난 작업의 상태는 `RUNNING`으로 보이고 `is_evicted`만 참**, 재배정까지 대략 30초, (필요하면) v0.80.0에서 eviction이 어떠한지.

- [ ] **Sacho 조각**(사용자에게 보이는 변화마다 하나; 깨는 변경 없음):
  ```sh
  sacho add --section hatchet-client durable-child-runs      # spawn / spawn_many / DurableRunHandle + 버전 게이트
  sacho add --section hatchet-client durable-eviction        # EvictionPolicy / TaskBuilder::eviction_policy / 워커의 매니저
  # (Task 6이 긍정일 때만)
  sacho add --section hatchet-client restore-evicted-task    # RunsClient::restore_evicted
  sacho fmt && sacho check
  ```

- [ ] **이월 정리**(`docs/plans/carryover.md`의 `## P6 이후`):
  - **`server_evict`가 관찰되지 않았다**(`:26`): Task 0 (d)가 보았으면 **닫고**(무엇이 보냈는지 한 문장), 또 못 보았으면 **"P7에서도 여러 프로브로 보지 못했다"**로 갱신하고 남긴다(후보를 좁힌 만큼 적는다).
  - **`trigger_runs`가 v0.80.0에서 스트림을 죽인다**(`:27`): **닫는다** — 실측한 게이트 값과 `DURABLE_SPAWN_MIN_ENGINE_VERSION`을 적고, 임계값을 좁히지 못했으면 **"중간 버전에서 다시 좁힐 것"**을 새 항목으로 남긴다.
  - **durable 슬롯 기본 1000과 `durable_slots(1)`**(`:31`): **닫는다**(합격 기준 8이 그대로 썼다).
  - **더한다(P7 이후):** Task 0에서 `미실측`으로 남은 칸, `RestoreEvictedTask`의 관찰, **종료 시 eviction을 하지 않기로 한 결정**(원하는 사용자가 생기면 재검토), `spawn_workflow`의 durable 짝이 없다는 것(자식이 워크플로면 결과 타입을 줄 수 없다 — 필요해지면 `DurableWorkflowRunHandle`을 검토), **`branch_id`는 여전히 1만 관찰되었다**(`BranchDurableTask`는 P7도 부르지 않았다).

- [ ] **밀레스톤 문서를 갱신한다.** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 P7 절 제목을 `## P7. durable 확장 — 하위 실행 spawn, eviction policy — **완료 (YYYY-MM-DD)**`로 바꾸고, 바로 아래에 인용 문단으로 **계획과 달라진 점**을 적는다(최소한: spawn의 버전 게이트가 Go보다 높다는 것과 그 이유, `eviction_ack`에 표를 따로 둔 것, 대기자를 spawn 시점에 등록하는 것, `result(self)`, 쫓겨난 작업의 상태가 `RUNNING`이라는 것, eviction 게이트가 도달 불가라 기준 5를 다시 쓴 것, 종료 시 eviction을 하지 않는 것, Task 0의 결론 (a)–(g) 요지). `:6`의 상태 줄에 "**P7 완료**"를 더한다.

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

## P7 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** 목 서버: `ctx.spawn(&child, &input, opts)` → `trigger_runs{trigger_opts:[TriggerWorkflowRequest{name:"dev_child", parent_id, parent_task_run_external_id, child_index:0}]}` **하나**가 나가고, 두 번째 spawn의 `child_index`가 1이다. `spawn_many`는 자식 셋을 **요청 하나**에 담고 인덱스를 하나씩 소비한다.
- [ ] **기준 2** 목 서버: `trigger_runs_ack`의 `workflow_run_external_id`가 `DurableRunHandle::run_id()`로 나오고, **결과를 기다리기 전에** 읽을 수 있다.
- [ ] **기준 3** 목 서버: `handle.result().await`가 **그 run entry의 node/branch를 ref로 하는 `entry_completed`**로 답해지고, `is_failure: true`면 `error_message`를 담은 오류가 된다. 자식 셋을 **순서대로** await해도 완료를 잃지 않는다(대기자는 spawn 시점에 등록된다).
- [ ] **기준 4** 목 서버: `eviction_policy(ttl(짧게))`를 단 durable 작업이 대기에 머물면 워커가 `evict_invocation`(사유에 TTL과 기다리던 대상이 들어 있다)을 보내고, `eviction_ack` 뒤 **그 실행의 핸들러가 취소되고 COMPLETED도 FAILED도 보고되지 않으며**, **durable 슬롯이 비어** 다음 실행이 시작한다(대조군이 같은 테스트 안에 있다).
- [ ] **기준 5**(「Corrections」 3번대로 고쳐 읽는다): `set_version("v0.79.0")`이면 `WorkerBuilder::build`가 **`Error::UnsupportedEngine`으로 거절한다**(정책이 무시될 여지 자체가 없다). 그리고 `eviction::supported`의 단위 테스트가 v0.79.0 → `false`, `MIN_ENGINE_VERSION` → `true`, **읽을 수 없는 버전 → `true`**(Go와 같이 검사를 건너뛴다)를 고정한다. 정책이 없는 durable 작업은 **아무리 오래 기다려도 쫓겨나지 않는다**(대조군 포함).
- [ ] **기준 6** 통합: **spawn이 되는 버전**에서 durable 부모가 자식 셋을 띄우고 셋 다 모아 완료한다(자식 run id 셋이 서로 다르다). **spawn이 안 되는 버전**에서는 `spawn`이 `UnsupportedFeature`로 거절되고 **와이어에 아무것도 나가지 않으며**, 같은 핸들러의 다음 durable 단계가 정상 완료한다(= 스트림이 살아 있다).
- [ ] **기준 7** 통합(**v0.107.0**): TTL을 넘긴 durable 대기가 쫓겨나 `details()`의 해당 작업이 **`is_evicted == true`**가 되고, 이벤트를 push하면 **같은 task run이 더 큰 `invocation_count`로 다시 시작해** 완료한다. 실행 상태가 무엇으로 보이는지는 **관찰로 기록**되어 있다(proto는 `RUNNING`이라고 적는다).
- [ ] **기준 8** 통합(**두 버전**, Task 0 결론 (g)가 v0.80.0을 제한하면 그 이유가 코드에 적혀 있다): durable 슬롯 하나짜리 워커에 durable 실행 둘 → **정책이 없으면** 둘째가 시작하지 않고(첫째가 같은 창에서 시작했다는 대조군과 함께), **용량 eviction을 허용하는 정책이 있으면** 대기 중인 쪽이 쫓겨나 둘째가 시작하고 둘 다 끝난다.
- [ ] **함정 확인** 새 의존성이 없다(`git diff`에 `Cargo.toml`·`Cargo.lock` 변경이 없다). `EvictionPolicy`는 **와이어에 나가지 않는다**(정책을 단 작업과 안 단 작업의 `CreateTaskOpts`가 같다). 스파이크 파일과 `tests/engine.rs`의 그 모듈 선언이 지워졌다. README 로드맵에서 durable 자식 spawn과 eviction이 **사라지고 branching은 남았다**(`grep -n -i "durable" README.md`).
- [ ] **Task 0 확인** 결과 절의 표가 **두 버전 모두** 채워져 있고, `미실측`으로 남은 칸은 carryover에 이유와 함께 올라가 있다. 결론 (a)–(g)가 전부 채워져 있고, **뒤 태스크가 그 결론과 어긋나게 구현되어 있지 않다**(특히 (a)의 노드 소비 ↔ 목의 기본 규칙, (b)의 결정성 축 ↔ `child_index` 수열의 rustdoc, (c)의 페이로드 모양 ↔ `child_output`, (f)의 임계값 ↔ `DURABLE_SPAWN_MIN_ENGINE_VERSION`).
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] 두 버전의 통합 테스트 **전체**가 통과: `HATCHET_LITE_VERSION=v0.107.0 …`와 `HATCHET_LITE_VERSION=v0.80.0 … -- --ignored --test-threads=4`.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked` 경고 없음, `cargo build -p hatchet-client --examples --locked` 통과.
- [ ] Sacho: 조각이 있고 깨는 변경이 없다는 것이 적혀 있다. `sacho check` 통과.
- [ ] `examples/durable_fanout.rs`가 **실제로 v0.107.0에서 돌아간 마지막 줄**과 함께 `examples/README.md`에 적혀 있다.
- [ ] 구현자가 커밋하지 않았다(`git log`의 HEAD가 `9459050` 그대로이고, 변경은 인덱스/작업 트리에만 있다).
