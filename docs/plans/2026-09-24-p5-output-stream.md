# P5 실행 출력 스트림 구독 — `SubscribeToWorkflowEvents`, `StreamChunk`, `OutputStream` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** MVP가 만든 `Context::put_stream`의 **읽는 쪽**을 연다. 핸들러가 올린 조각을 트리거 쪽에서 `futures_core::Stream<Item = Result<StreamChunk>>`으로 받아, `event_index`로 순서를 지키고, 빠진 조각은 조용히 넘기지 않고 `Error::StreamGap`으로 한 번 알리고, `hangup`이 오면 정상 종료하고, 그 밖의 끊김은 MVP의 스트림 백오프로 재구독한다. 공개 표면은 `RunsClient::stream(run_id)`·`RunsClient::stream_by_metadata(key, value)`·`RunHandle::stream()`·`WorkflowRunHandle::stream()` 넷이고 모두 같은 `OutputStream`을 돌려준다. `run_no_wait` → `stream()` 사이의 경쟁은 **메타데이터 구독을 트리거 전에 여는 패턴**을 권장 경로로 만들어 없앤다.

**Architecture:** 새 RPC는 하나(`/Dispatcher/SubscribeToWorkflowEvents`)이고 **이미 생성되어 있다**(`hatchet_proto::root::dispatcher_client::DispatcherClient::subscribe_to_workflow_events`) — `hatchet-proto`는 손대지 않는다.

- 새 모듈 `src/runs/stream.rs` 하나에 전부 모은다: 공개 타입 `StreamChunk`·`OutputStream`, 구독 루프 `run`, 순서 정리기 `Ordering`. 본보기는 `src/runs/listener.rs`다 — **네트워크에 무지한 루프**(`connect` 함수를 받는다), `with_backoff` 시험 이음매, `retry::{classify_stream_end, full_jitter, stream_backoff_cap}` 재사용, 백그라운드 태스크 + `mpsc` 채널.
- **`RunListener`와 달리 공유하지 않는다.** 결과 구독은 요청이 **스트림**(`SubscribeToWorkflowRunsRequest`가 계속 들어간다)이라 한 연결에 여러 실행을 얹을 수 있지만, 이벤트 구독은 요청이 **단발**(`SubscribeToWorkflowEventsRequest` 하나가 필터 전체)이다 → 필터 하나당 연결 하나. 그래서 `Client` 안에 상주하는 것이 없고, `OutputStream` 하나가 자기 태스크와 자기 연결을 소유한다. **드롭하면 태스크가 취소되고 구독이 닫힌다**(`tokio_util::sync::DropGuard`, `Client`가 리스너를 끄는 것과 같은 장치 — `src/client.rs:73`).
- 소비자에게 주는 타입은 `impl Stream + '_`가 아니라 **이름 있는 구조체 `OutputStream`**이다(「Corrections」 2번). `mpsc::Receiver`를 감싸고 `tokio_stream::Stream`(= `futures_core::Stream`의 재노출)을 구현하며, 트레이트를 import하지 않고도 쓸 수 있게 고유 메서드 `next()`도 준다.
- 순서 정리는 **한 곳**(`Ordering::accept`)에만 있고 순수 함수다 — 소켓 없이 단위 테스트한다. 작업 실행 id(`resource_id`)별로 다음에 내보낼 인덱스를 들고, 앞선 것이 안 왔으면 `REORDER_BUFFER`까지 보관, 넘치면 `Error::StreamGap`을 한 번 흘리고 인덱스 순으로 비운다. `event_index`가 `None`인 조각은 정리에서 빼고 즉시 흘린다.
- 공개 표면 넷은 전부 `src/runs/stream.rs`의 같은 생성 함수(`open`)를 부른다. `RunsClient`는 `src/runs/client.rs`에 메서드 둘이 붙고, 핸들 둘은 `src/runs/mod.rs`에 하나씩 붙는다.

**Tech Stack:** **새 의존성이 없다.** `tokio-stream`은 이미 `hatchet-client`의 정식 의존성이고(`crates/hatchet-client/Cargo.toml:38`), **`tokio_stream::Stream`은 `futures_core::Stream`의 재노출**이라 밀레스톤이 요구한 "`futures_core::Stream`을 쓰고 `futures` 전체에 의존하지 않는다"가 의존성 추가 없이 그대로 성립한다(「Corrections」 3번). 그 밖에 필요한 것도 전부 트리에 있다 — `tokio::sync::mpsc`, `tokio_util::sync::{CancellationToken, DropGuard}`, `hatchet_proto::root::{SubscribeToWorkflowEventsRequest, WorkflowEvent, ResourceEventType, ResourceType}`, `retry::*`. `Cargo.toml`·`Cargo.lock` 변경 없음.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」(`:16-41`)과 「P5」(`:380-441`). 설계 §5(와이어 동작)·§5.4(스트림 오류 분류표). 이월: `docs/plans/carryover.md`에는 P5가 **닫는** 항목이 없다(P5는 로드맵 18번 "실행 출력 스트림 구독"을 닫는다 — `docs/2026-09-22-hatchet-rs-post-mvp.md:905`). 새 관찰은 Task 6이 carryover에 **더한다**.

**Baseline:** `main`의 `d42254d`(P1–P4 완료, 작업 트리 깨끗함). P4가 만든 `RunsClient`(값 타입 하위 클라이언트)·`Client::runs()`/`Client::run_listener()`의 이름 분리·`RunHandle`/`WorkflowRunHandle`이 `Client`를 들고 있는 것·`Error::RunCancelled`·`src/runs/{client,details,filter}.rs`의 모듈 배치를 전제로 한다.

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃과 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`git describe --tags` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이고, `api-contracts/` 아래는 이 저장소의 사본과 **줄 번호까지 같다**(`diff`로 확인했다). **이 절의 사실은 전부 직접 읽어 확인한 것이다 — 밀레스톤 문서의 인용을 그대로 옮긴 것이 아니다.**

**proto — dispatcher (`api-contracts/dispatcher/dispatcher.proto`)**
- `rpc SubscribeToWorkflowEvents(SubscribeToWorkflowEventsRequest) returns (stream WorkflowEvent) {}` — `:19`. **요청이 단발이고 응답만 스트림이다**(`SubscribeToWorkflowRuns`는 `:21`에서 양쪽이 스트림 — 둘을 헷갈리지 않는다).
- `SubscribeToWorkflowEventsRequest` — `:359-368`: `optional string workflow_run_id = 1`(`:361`), `optional string additional_meta_key = 2`(`:364`), `optional string additional_meta_value = 3`(`:367`). **셋 다 optional이고, 어느 조합이 유효한지 proto는 말하지 않는다** — 공식 SDK 둘은 실행 id 하나만, 또는 메타 쌍만 채운다(아래). 셋 다 비운 요청이 무엇을 뜻하는지는 아무 데도 적혀 있지 않다 → Task 0 Probe C4.
- `enum ResourceType` — `:375-379`: `UNKNOWN=0`, `STEP_RUN=1`, `WORKFLOW_RUN=2`.
- `enum ResourceEventType` — `:381-389`: `UNKNOWN=0`, `STARTED=1`, `COMPLETED=2`, `FAILED=3`, `CANCELLED=4`, `TIMED_OUT=5`, **`STREAM=6`**.
- `WorkflowEvent` — `:391-417`: `workflow_run_id=1`(`:393`), `resource_type=2`(`:395`), `event_type=3`(`:397`), `resource_id=4`(`:399`), `event_timestamp=5`(`:401`), **`event_payload=6`은 `string`**(`:404`), `hangup=7`(`:408`, 주석 "whether this is the last event for the workflow run - server will hang up the connection but clients might want to case"), `task_retries=8`(`:411`), `retry_count=9`(`:414`), **`optional int64 event_index = 10`**(`:416`).
- **보내는 쪽과 받는 쪽의 타입이 다르다:** `PutStreamEventRequest.message`는 **`bytes`**(`api-contracts/events/events.proto:77`)인데 `WorkflowEvent.event_payload`는 **`string`**이다(`:404`). 즉 엔진이 어딘가에서 바이트를 문자열로 바꾼다 — UTF-8이 아닌 바이트를 올리면 무슨 일이 나는지 proto는 말하지 않는다 → Task 0 Probe H.
- `PutStreamEventRequest` — `events.proto:69-83`: `task_run_external_id=1`, `created_at=2`, `message=3`(bytes), `metadata=5`, **`optional int64 event_index = 6`**(`:82`). 필드 4가 없다(건너뛴 번호).

**Go SDK**
- `pkg/worker/context.go:613-622` — `StreamEvent`: `streamEventIndex`를 뮤텍스로 읽고 **0부터 1씩 올린다**(`:274` 필드 선언, 제로값 0에서 시작). `PutStreamEvent(..., client.WithStreamEventIndex(currentIndex))` — 곧 **인덱스는 0-based이고 Go도 우리와 같다**(우리 `Context::put_stream`은 `src/context.rs:578`에서 `next_event_index.fetch_add(1)`).
- `pkg/client/listener.go:402-430` — `Stream(ctx, workflowRunId, handler)`: `SubscribeToWorkflowEvents{WorkflowRunId: &id}`로 열고, **`grpc_retry.Disable()`**, `io.EOF`면 `nil`로 끝, 그 밖의 오류는 그대로 올린다. 필터는 **`event.EventType != RESOURCE_EVENT_TYPE_STREAM`이면 `continue`** 하나뿐 — **`resource_type`을 보지 않는다**(「Corrections」 5번). 핸들러에 넘기는 것은 `StreamEvent{Message: []byte(event.EventPayload)}` 뿐이다: **인덱스도, 작업 실행 id도, 실행 id도 주지 않는다.**
- `pkg/client/listener.go:367-399` — `On(...)`: 같은 구독을 열고 **STREAM만 `continue`** 한다(정반대 필터). 즉 한 구독에 **조각과 상태 이벤트가 섞여 온다**는 것이 SDK의 전제다.
- **재연결:** 실행 id로 여는 `Stream`은 재연결하지 않는다(단발 스트림, EOF면 끝). **메타데이터 구독만** `newReconnectingStreamWithLifecycle`로 감싼다(`:434-450`), 분류기는 `metadataStreamClassifier()`(`:452-460`)로 **`verdictNoProgress`를 `verdictStopError`로 승격**한다 — 곧 분류 안 되는 오류에서 즉시 포기한다(우리는 10회까지 본다).
- **`hangup`을 Go는 무시한다.** `pkg/client/listener.go:62`에서 deprecated 구조체 필드로 옮기기만 하고(`:512`), 어디에서도 읽지 않는다(저장소 전체 grep: `Hangup` 사용처는 그 둘과 테스트 주석뿐).
- **`event_index`를 Go는 쓰지 않는다.** `:56`·`:515`에서 `EventIndex *int64`로 옮기기만 하고 정렬하지 않는다 — **공식 SDK 어디에도 재정렬 코드가 없다**(전수 grep).
- `sdks/go/features/runs.go:200-225` — 새 SDK의 `SubscribeToStream(ctx, workflowRunId) <-chan string`: 위 `Stream`을 감싸 **payload 문자열만** 채널로 흘린다. 실패하면 로그만 찍고 채널을 닫는다.

**Python SDK**
- `sdks/python/hatchet_sdk/clients/listeners/run_event_listener.py:148-208` — `RunEventListener._generator`: 실행 id **또는** 메타 쌍으로 구독하고, `resource_type`이 `STEP_RUN`이면 step 이벤트로, `WORKFLOW_RUN`이면 workflow 이벤트로 매핑해 **둘 다 내보낸다**(STREAM 포함). 모르는 `event_type`은 **예외**.
- **`hangup`을 읽는 유일한 공식 SDK다** — `:187-189`: `if workflow_event.hangup: listener = None; break` (재구독 없이 끝낸다).
- 재구독: `retry_subscribe`(`:210-251`)는 **`UNAVAILABLE`만** 5초 간격 5회, 그 밖은 즉시 포기. `DEADLINE_EXCEEDED`면 `continue`.
- **`stream_by_additional_metadata`에 경고가 붙어 있다** — `:269-276`: *"Streaming by additional metadata is currently not supported on the V1 engine, and thus not supported on the V1 SDK (for now). This method will be removed in v2.0.0."* → **밀레스톤 합격 기준 7이 위험하다**(「Corrections」 7번, Task 0 Probe D가 실측한다).
- 현행 공개 API는 `sdks/python/hatchet_sdk/features/runs.py:888-896`의 `subscribe_to_stream(workflow_run_id) -> AsyncIterator[str]`: STREAM 타입만 걸러 **payload 문자열만** 내보낸다. 인덱스도 id도 주지 않는다.
- `sdks/python/hatchet_sdk/clients/events.py:403` — 올리는 쪽은 `event_index=index`를 채운다.

**엔진 쪽 구현은 이 체크아웃에 없다.** `SubscribeToWorkflowEvents`를 구현하는 서버 코드는 공식 저장소(OSS)에 포함되어 있지 않다(전수 grep: proto·SDK·SDK 테스트뿐). **그래서 순서·중복·hangup·메타데이터 구독의 동작은 읽어서 알 수 없고 반드시 실측해야 한다** — Task 0이 존재하는 이유다.

**이 저장소의 현재 코드 (구현자가 고칠 지점)**
- `src/context.rs:555-586` — `put_stream`. 인덱스는 `Inner.next_event_index: AtomicI64`(`:109`)를 `fetch_add(1, Relaxed)`로 claim하며 **0부터**, **재시도 바깥에서** 한 번만 집는다(`:575-578`의 주석이 이유를 적어 두었다). `Context`의 클론은 같은 시퀀스를 공유한다(`:106-109`, `:33-35`). 곧 **한 작업 실행의 조각은 0,1,2,… 로 빈틈없이 번호가 붙어 나간다** — 클라이언트가 빈틈을 보면 그것은 전송·엔진 쪽 사건이다.
- `src/runs/listener.rs` — 재연결 스트림의 본보기. `RunListener::with_backoff`(`:102-115`, 시험 이음매), 루프 `run`(`:365-461`: `attempt`·`consecutive_other`, `classify_stream_end` 분기 `:421-432`, 백오프 후 `stop` 선택 `:455-458`), `serve`(`:492-531`), 로그 `log_reconnect`(`:578-600`: 첫 번째와 5의 배수만 `warn`). 단위 테스트 스타일은 `:602-` (`NEVER = 10분`, 스크립트된 스트림 `ReceiverStream`, `with_backoff`에 고정 지연).
- `src/runs/client.rs` — `RunsClient`(값 타입, `Client` 클론 보유, `:34-42`), 선검증 본보기 `checked_ids`(`:228-245`)와 `details`의 빈 문자열 거부(`:177-181`).
- `src/runs/filter.rs:216` — `additional_metadata` 키에 `':'`가 들어가면 거부하는 규칙(테스트 `:343`). P5의 메타데이터 구독은 **키와 값이 별개 필드**라 와이어 인코딩 모호성이 없다 → 같은 금지를 그대로 옮기지 않는다(「Corrections」 8번, Task 0 Probe D3이 근거).
- `src/runs/mod.rs` — `RunHandle`(`:300-380`: 필드 `run_id`/`task_name`/`client`, `id()`, `cancel()`), `WorkflowRunHandle`(`:435-`), 모듈 선언·재노출(`:19-27`).
- `src/client.rs` — `dispatcher_grpc()`(`:195-197`, `pub(crate)`, gzip 분기는 `dispatcher_grpc` 자유 함수 `:277-284`), `runs()`(`:252-255`), `run_listener()`(`:204-206`), `subscribing`(`:296-312`, 결과 구독의 connect 함수 본보기).
- `src/retry.rs` — `STREAM_MAX_CONSECUTIVE_OTHER_FAILURES = 10`(`:19`), `stream_backoff_cap`(`:32-34`, 1s·2ⁿ, 상한 30s), `full_jitter`(`:41-44`), `StreamErrorClass`(`:55-66`), `classify_stream_end`(`:69-86`).
- `src/error.rs` — `Error`는 `#[non_exhaustive]`(`:5`). `ResultStream(Box<Status>)`(`:167-168`)가 "스트림을 포기했다"는 뜻으로 이미 있다.
- `src/lib.rs` — 크레이트 문서 머리말(`:1-24`), 재노출 목록(`:140-165`).
- `MockEngine`: `crates/hatchet-testkit/src/dispatcher.rs:82-88`의 `subscribe_to_workflow_events`가 **지금 `enter`로 요청을 기록한 뒤 `unsupported`를 돌려준다** — 요청 기록은 이미 되고 있고, 스트림만 돌려주면 된다. `crates/hatchet-testkit/src/state.rs`에 결과 구독 쪽 기계가 전부 있다: `RunSubscriber`(`:71-80`, 종료 상태용 예약 슬롯), `open_run_subscriber`(`:395-417`), `send_run_event`(`:434-445`), `disconnect_run_subscribers`(`:449-462`), `run_subscriber_count`(`:465-467`), `RunEventStream`+`RunSubscriberGuard`(`:482-509`). `MockEngine`의 겉면: `send_run_event`·`disconnect_run_subscribers[_with]`·`run_subscriber_count`·`wait_for_run_subscribers`·`wait_for_calls`·`wait_until`.
- 통합 하네스: `crates/hatchet-integration-tests/tests/engine/harness.rs` — `engine()`(`:97`), `requested_version()`(`:129`), `namespace(test)`(`:137`), `within`(`:156`)/`within_for`(`:166`), `spawn`(`:183`)→`Running::{stop, ask_to_stop, wait}`, `RUN_LIMIT`(`:71`), `START_LIMIT`(`:70`). 모듈 선언은 `crates/hatchet-integration-tests/tests/engine.rs`.
- 통합 테스트 스타일: `crates/hatchet-integration-tests/tests/engine/run_control.rs:1-11`의 머리말 네 줄(관찰은 mpsc로, 실행별 사실은 id로 짝, 부정 증명에는 대조군, 모든 대기는 `within`)이 P5에도 그대로 적용된다.
- `crates/hatchet-proto/tests/grpc_paths.rs:58,66` — `/Dispatcher/Register`·`/Dispatcher/ListenV2` 경로 테스트. P5는 `/Dispatcher/SubscribeToWorkflowEvents`를 더한다.
- README: 로드맵 항목 `README.md:186-187` — "Subscribing to a run's output stream. `Context::put_stream` publishes chunks; nothing here reads them back." (P5가 지운다). "Supported scope"의 Client 행은 `:175`, Task context 행은 `:174`. "Intentional design differences"는 지금 **다섯 개**(`:196`의 "Five, recorded in …").

---

## Corrections to the milestone doc

P5 절(`docs/2026-09-22-hatchet-rs-post-mvp.md:380-441`)을 공식 체크아웃·이 저장소의 현재 코드와 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **`StreamChunk`에 실행 id가 있어야 한다.** 밀레스톤(`:387-391`)은 `{ index, task_run_id, payload }` 셋만 적었다. 그런데 합격 기준 7은 **실행 두 개의 조각을 한 구독에서 받는 것**이고, `WorkflowEvent`에는 `workflow_run_id`(필드 1)가 실려 온다. 실행 id가 없으면 메타데이터 구독의 소비자는 어느 조각이 어느 실행 것인지 **알 수 없고**, 테스트도 "실행별 사실은 실행 id로 짝지어 증명한다"(P3에서 확립한 규칙)를 지킬 수 없다. → 필드 넷: `run_id`, `task_run_id`, `index`, `payload`.
2. **`index`는 `i64`가 아니라 `Option<i64>`다.** 밀레스톤(`:388`)은 `pub index: i64`를 적었지만 와이어는 `optional int64`(`dispatcher.proto:416`)이고, 밀레스톤 스스로 "`event_index`가 v0.80.0에 없으면 재정렬을 건너뛴다"(`:416-417`)고 적었다. 없는 것을 `0`으로 채우면 **모든 조각이 0번이 되어** 순서 정리가 거짓말을 한다. → `Option<i64>`. `None`인 조각은 정리에서 빼고 즉시 흘린다.
3. **`futures_core`를 새 의존성으로 넣지 않는다.** 밀레스톤(`:404`)은 "`futures_core::Stream`을 쓰고 `futures` 전체에 의존하지 않는다"고 적었다. **`tokio_stream::Stream`은 `futures_core::Stream`의 재노출**이고 `tokio-stream`은 이미 `hatchet-client`의 정식 의존성이다(`Cargo.toml:38`, 코드에서 이미 `use tokio_stream::Stream`을 다섯 곳에서 쓴다). → `impl tokio_stream::Stream for OutputStream`이 곧 `futures_core::Stream` 구현이다. **`Cargo.toml`을 건드리지 않는다.** `futures-core`를 직접 의존성으로 올리는 것은 같은 트레이트를 두 경로로 부르는 일이라 얻는 것이 없다.
4. **반환 타입은 `impl Stream + '_`가 아니라 이름 있는 `OutputStream`이다.** 밀레스톤(`:393-402`)의 `impl Stream<Item = Result<StreamChunk>> + '_`는 (a) 수명이 핸들에 묶여 `let s = handle.stream();` 뒤에 핸들을 움직일 수 없고, (b) 사용자가 그 타입을 **구조체 필드에 담거나 함수 시그니처에 적을 수 없으며**(TAIT 없이), (c) `Box::pin` 없이는 저장도 못 한다. `OutputStream`은 `'static`이고 `Unpin`이며 `Send`다 — 태스크로 넘길 수 있다. 비용은 `mpsc` 채널 하나와 태스크 하나로, 어차피 재연결 루프가 필요해 **어느 설계에서도 태스크는 있어야 한다**.
5. **필터는 `event_type == STREAM` 하나다 — `resource_type`은 보지 않는다.** 밀레스톤(`:412`)은 "`resource_type == STEP_RUN` **그리고** `event_type == STREAM`"을 요구한다. 공식 Go는 `event_type`만 본다(`pkg/client/listener.go:422`). 엔진 구현이 이 저장소에 없으므로 STREAM 이벤트가 항상 `STEP_RUN`으로 오는지 **읽어서 알 수 없고**, 조건을 하나 더 걸면 엔진이 `resource_type`을 채우지 않거나 바꾸는 날 **조각이 조용히 사라진다**. → `event_type == STREAM`만 본다. Task 0 Probe E가 실제 `resource_type` 값을 기록하고, 그 값은 **문서로만** 남긴다. 합격 기준 4의 목 테스트도 이에 맞춰 고친다(아래 12번).
6. **실행 id로 연 구독도 재연결한다 — Go와 다르다.** Go의 `Stream`은 단발이고(`grpc_retry.Disable()`, EOF면 조용히 끝, `listener.go:402-412`) 메타데이터 구독만 재연결한다(`:434-450`). 우리는 **둘 다** MVP의 스트림 백오프로 재연결한다: 조각을 흘리는 쪽은 장시간 실행이고, 네트워크가 한 번 끊겼다고 남은 출력을 통째로 잃는 것은 이 SDK가 `RunListener`에서 이미 거부한 모양이다(`listener.rs:356-364`). 재연결이 **중복 조각**을 만들 수 있으므로 `Ordering`이 이미 내보낸 인덱스를 기억해 중복을 버린다(15번). 이것은 **의도적 차이**이므로 README에 적는다.
7. **합격 기준 7(메타데이터 구독)은 "안 되면 게이트"까지 계획에 넣는다.** 밀레스톤(`:430`)은 v0.107.0에서 두 실행의 조각이 오는 것을 요구한다. 그런데 공식 Python이 **"메타데이터 구독은 V1 엔진에서 지원되지 않는다"**고 명시한다(`run_event_listener.py:271`). → Task 0 Probe D가 먼저 실측한다. 되면 계획대로. **안 되면**: `stream_by_metadata`는 공개하되 rustdoc·README에 "이 엔진에서는 조각이 오지 않는 것을 관찰했다"를 적고, 합격 기준 7의 통합 테스트는 **관찰을 고정하는 테스트**(구독은 받아들여지고 조각은 오지 않는다 + 같은 창에서 실행 id 구독은 조각을 받는 대조군)로 바꾼다. **기능을 조용히 빼지 않고, 통과하지 않는 기준을 통과한 척하지도 않는다.**
8. **메타데이터 키·값에 `':'` 금지를 옮기지 않는다.** P4의 `TasksFilter`는 `"k:v"` **한 문자열**로 인코딩하므로 키의 `':'`가 모호해서 거부했다(`filter.rs:216`). 여기서는 키와 값이 **별개 proto 필드**(`:364`, `:367`)라 그 모호성이 없다. → 기본은 허용하고, **빈 문자열만** 거부한다(`details`의 blank 규칙과 같은 근거). Task 0 Probe D3이 `':'`가 든 값으로 실제 구독을 걸어 보고, 엔진이 그것을 깨뜨리면 그때 거부를 더한다.
9. **`stream*()`은 `async fn`이고 `Result`를 돌려준다.** 밀레스톤(`:393-402`)은 동기 `fn stream(&self)`다. 구독을 **트리거보다 먼저** 여는 것이 권장 패턴인데(`:441`), 동기로 만들어 태스크를 spawn만 하면 "열렸다"를 확인할 방법이 사용자에게 없다. → `open`은 **첫 연결을 제한 시간(`OPEN_TIMEOUT`, 5초) 안에서 기다린다**: 열리면 그 스트림을 그대로 태스크에 넘기고(다시 열지 않는다), 시간 안에 응답 헤더가 오지 않으면 **기다리지 않고** 태스크에게 맡긴다(P4의 교훈: 할 말이 없는 엔진은 헤더를 영영 보내지 않을 수 있다 — 무한정 기다리면 안 된다). 첫 연결이 **Fatal 분류**로 실패하면 그 자리에서 `Err`다(잘못된 토큰이 조용한 빈 스트림이 되지 않는다). 그 밖의 실패는 태스크가 재시도한다.
10. **`RunHandle::stream`/`WorkflowRunHandle::stream`도 `async`이지만 `Result`를 돌려준다.** 9번과 같은 함수를 지나기 때문이다(핸들의 id는 검증이 필요 없지만, 첫 연결의 Fatal은 똑같이 알려야 한다).
11. **재정렬 버퍼 크기는 상수이고 빌더를 만들지 않는다.** 밀레스톤(`:414`)은 "기본 64개"를 적었다. 빌더로 노출하면 **측정 없이 늘린 공개 표면**이 된다(P3·P4에서 거부한 모양). → `const REORDER_BUFFER: usize`를 Task 0 결론 (b)가 정한다: 뒤집힘이 관찰되면 64, 관찰되지 않으면 **1**(밀레스톤의 "버퍼 1" 주석, `:438`) — 어느 쪽이든 **빈틈 감지는 남는다**. 상수 하나만 바뀌고 코드는 같다. 사용자가 조절해야 할 근거가 생기면 그때 `StreamOpts`를 만든다(carryover에 적는다).
12. **합격 기준 4의 문구를 5번에 맞춘다.** 밀레스톤(`:427`)은 "`resource_type=WORKFLOW_RUN`이거나 `event_type=COMPLETED`인 이벤트는 걸러진다"이다. 우리 필터는 `event_type`만 보므로 `resource_type=WORKFLOW_RUN` + `event_type=STREAM`인 이벤트는 **걸러지지 않는다**(그리고 그것이 맞다 — 조각을 잃지 않는다). → 기준 4를 "**`event_type`이 STREAM이 아닌 이벤트는 전부 걸러진다**(STARTED·COMPLETED·FAILED·CANCELLED·TIMED_OUT·UNKNOWN, `resource_type`이 무엇이든), 그리고 `resource_type=WORKFLOW_RUN`인 STREAM 이벤트는 **통과한다**"로 읽는다. 테스트가 둘 다 고정한다.
13. **`hangup`은 "그 이벤트까지 처리한 뒤" 끝낸다.** 밀레스톤(`:418-419`)은 "`hangup=true`면 재연결하지 않는다"만 적었다. `hangup`이 실린 이벤트가 **동시에 STREAM 조각일 수도 있다**(proto가 금지하지 않는다). → 이벤트를 먼저 필터·정리에 통과시키고, 그다음 버퍼에 남은 것을 인덱스 순으로 비우고, 그다음 스트림을 정상 종료한다. 순서를 뒤집으면 마지막 조각을 잃는다.
14. **`Error::StreamGap`의 필드에 `run_id`는 넣지 않는다.** 빈틈은 **작업 실행 단위의 시퀀스**에 대한 사실이고(인덱스는 `Context`별 = 작업 실행별), `task_run_id`만으로 유일하게 지목된다. 밀레스톤(`:406`)의 `{ task_run_id, expected, got }`를 그대로 쓴다.
15. **중복 조각은 오류가 아니라 버린다.** 밀레스톤에 규칙이 없다. 재연결(6번)이 같은 조각을 다시 보낼 수 있고, 엔진이 다시 보낼 수도 있다(Task 0 Probe B가 본다). 이미 내보낸 인덱스보다 **작거나 같은** 인덱스가 오면 `tracing::debug!` 한 줄을 남기고 버린다 — 사용자에게 같은 조각을 두 번 주는 것이 `StreamGap`보다 나쁘다.
16. **목 확장은 결과 구독 기계를 일반화해서 만든다.** 밀레스톤(`:420-423`)은 네 가지 API만 적었다. `state.rs`에는 구독자 관리가 **이미 한 벌** 있고(예약 슬롯 트릭까지), 똑같은 것을 손으로 한 벌 더 쓰면 두 곳이 갈라진다. → `Subscribers<T>` 제네릭으로 뽑아 `WorkflowRunEvent`용과 `WorkflowEvent`용이 같은 코드를 쓴다. 겉면은 밀레스톤대로 넷(`push_workflow_event`, `disconnect_event_subscribers[_with]`, `event_subscriber_count`, `wait_for_event_subscribers`).
17. **버전 게이트는 없다 — 대신 "저하 동작"을 두 버전에서 확인한다.** 밀레스톤(`:415-417`)의 추측("v0 Dispatcher부터 있던 RPC라 게이트가 필요 없을 것")은 proto만으로는 확인되지 않는다. Task 0이 **v0.80.0에서 실제로 구독이 열리고 조각이 오는지** 본다. 열리면 게이트 없음(코드 분기 없음), `event_index`만 없으면 `index: None` + 도착 순서(밀레스톤이 허용한 기능 저하)로 문서화한다. 구독 자체가 안 되면 그때 `Error::UnsupportedFeature` 번역을 더한다(P4 `details`의 `Unimplemented` 번역이 본보기 — `runs/client.rs:191-219`).
18. **시퀀스의 시작점은 "처음 본 인덱스"다 — 그래서 합격 기준 3의 문구가 조금 달라진다.** 밀레스톤(`:426`)은 "1만 꽂고 0이 안 오면 막혀 있다가, 버퍼 상한을 넘기면 1이 나온다"이다. 그런데 구독은 **실행 도중에 열리는 것이 보통**이고(트리거 → 구독), 그때 처음 보는 인덱스는 0이 아니다. 시작점을 항상 0으로 잡으면 **평범한 사용마다 "0..40번 조각을 잃었다"는 빈틈 오류가 나간다** — 그것은 거짓말이다(우리가 없을 때 지나간 것이지 잃은 것이 아니다). → **처음 본 인덱스가 그 작업 실행의 시작점**이고, 빈틈은 **이미 흐르기 시작한 시퀀스 안에서만** 보고한다. 기준 3의 테스트는 그래서 "0을 먼저 흘린 뒤 1을 건너뛴다"로 쓴다(`a_chunk_that_never_arrives_does_not_stall_the_stream`). 지켜야 할 성질 — **무한 대기가 없다** — 은 그대로다.
19. **정리기 타입의 이름은 `Reorder`다.** `Ordering`은 `std::cmp::Ordering`·`std::sync::atomic::Ordering`과 같은 이름이라 같은 모듈의 테스트가 원자적 `Ordering`을 import하는 순간 가려진다. 밀레스톤에는 이름이 없으므로 충돌하지 않는 쪽을 고른다.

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
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored output_stream:: --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored output_stream:: --test-threads=4
    ```
    마지막에는 필터 없이 전체를 두 버전에서 한 번씩 돌린다.
  - **오래 걸리는 실행은 백그라운드로 로그 파일에 흘리고 주기적으로 확인한다.** 전경에서 5분 넘게 기다리는 명령은 **금지**(WATCHDOG):
    ```sh
    bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p5 --test-threads=1 --nocapture > /tmp/p5-spike-107.log 2>&1' &
    ```
    그리고 `tail -20 /tmp/p5-spike-107.log`를 몇 분마다 본다.
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - **원시 구독은 반드시 시간 제한 안에서 연다**(P4의 교훈): 실제 엔진에서 새로 연 서버 스트림은 **할 말이 생길 때까지 응답 헤더를 보내지 않을 수 있다**. 스파이크에서 `dispatcher.subscribe_to_workflow_events(..)`를 부를 때도 `tokio::time::timeout(..)`으로 감싸고, 시간이 지나면 `"subscribe never answered within Ns"`를 기록하고 넘어간다(관찰이지 실패가 아니다).
  - **시간에 예민한 테스트의 규칙(P2·P3·P4에서 확립, 그대로 적용):** (a) "언제 무엇이 일어났나"는 벽시계가 아니라 **핸들러가 mpsc로 보내는 관찰**로 판정한다, (b) 하한은 **트리거 시각** 기준으로 재고 여유 있게 본다, (c) 상한은 `within_for`로 넉넉히, (d) **부정 증명("조각이 오지 않았다")은 반드시 같은 창에서 발동했어야 할 관찰 가능한 대조군과 함께 둔다**, (e) 잠·창은 **5초 이상**.
  - **실행별 사실은 실행 id로 짝지어 증명한다**: 어느 실행의 조각인지는 `StreamChunk::run_id`와 `RunHandle::id()`를 맞춰 본다. 세어서 맞히지 않는다.
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`.
  - **`wait_for_event_subscribers`는 edge-triggered라 재연결을 세는 데 쓰지 않는다**(`wait_for_listeners`의 rustdoc이 적은 함정과 같다). 재연결은 `wait_for_calls("SubscribeToWorkflowEvents", n)`으로 센다 — 호출 수는 줄지 않으므로 건너뛸 수 없다.
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- **P1–P4에서 관찰된 사실(테스트를 짤 때 쓴다):** 엔진은 등록을 거의 무엇이든 받아들인다 → **수용 ≠ 동작, 기능마다 행동 프로브가 따로 있어야 한다.** v0.80.0은 실행의 첫 작업을 배정하는 데 십수 초가 걸릴 수 있다. 1초짜리 sleep 조건은 두 버전에서 발동하지 않았다(창은 5초 이상). 취소는 취소 시점에 없던 작업에 닿지 않는다.
- 공개 항목에는 rustdoc(**컴파일되는** 예제 포함), 빌더·핸들·스트림에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **디스크:** 태스크를 시작할 때마다 `df -h /`. **여유가 10 GiB 미만이면 멈추고 보고한다.** 필요하면 `cargo clean -p hatchet-integration-tests`.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`).
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행은 백그라운드로 로그에 흘리고 주기적으로 확인하며, 중간 보고(스파이크 결과 표를 조금씩 채우는 것 포함)를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <kebab-topic>`로 조각을 추가한다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다. **이 단계에는 깨는 변경이 없다**(전부 추가). 단, `Error`에 변형이 하나 늘어나는 것은 `#[non_exhaustive]` 덕분에 깨지 않는다는 점을 조각에 적는다.

## 목 엔진(`MockEngine`) 확장

전부 Task 1에서 한다. 결과 구독(`SubscribeToWorkflowRuns`)의 기계를 **제네릭으로 뽑아** 두 구독이 같은 코드를 쓰게 한다(「Corrections」 16번).

1. **`state.rs`에 `Subscribers<T>`를 뽑는다.** 지금 `RunSubscriber`/`open_run_subscriber`/`send_run_event`/`disconnect_run_subscribers`/`run_subscriber_count`/`remove_run_subscriber`/`RunEventStream`/`RunSubscriberGuard`가 하는 일을 타입 매개변수 하나로 일반화한다. **예약 슬롯 트릭(`ending`)과 드롭 순서(가드가 리시버보다 먼저 드롭된다)는 그대로 지킨다** — 둘 다 이미 회귀 테스트가 있다(`state.rs:583-644`).
2. **`State`에 이벤트 구독자 한 벌을 더한다**: `events: Subscribers<WorkflowEvent>`. 결과 구독과 **완전히 독립**이다(한쪽을 끊어도 다른 쪽은 산다) — 테스트가 그것을 확인한다.
3. **`MockDispatcher::subscribe_to_workflow_events`가 스트림을 돌려준다**(`dispatcher.rs:82-88`의 `unsupported`를 대체). `enter`가 요청을 기록하는 것은 지금과 같다 → `requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents")`로 **`workflow_run_id`인지 메타 쌍인지 단언할 수 있다**(밀레스톤 `:422`가 요구한 "요청 기록"이 이미 충족된다는 뜻이다. 테스트로 고정한다).
4. **`MockEngine`의 겉면 넷**: `push_workflow_event(WorkflowEvent)`, `disconnect_event_subscribers()`, `disconnect_event_subscribers_with(Status)`, `event_subscriber_count()`, `wait_for_event_subscribers(n)`.
5. **라우팅은 하지 않는다.** `push_workflow_event`는 열려 있는 **모든** 이벤트 구독자에게 간다 — 결과 구독의 `send_run_event`와 같은 정책이고, 목의 머리말(`lib.rs:30-38`, "No routing of run events")에 이 문장을 한 줄 더한다. 테스트는 "SDK가 무엇을 구독했는가"를 **기록된 요청**으로 단언한다.
6. **`Drop`에서 이벤트 구독도 끊는다**(`lib.rs`의 `impl Drop for MockEngine`) — 열린 스트림이 graceful shutdown을 붙잡지 않게.

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/runs/stream.rs` | (생성) `StreamChunk`, `OutputStream`, `open`, 구독 루프 `run`, 순서 정리기 `Ordering`, 상수 `REORDER_BUFFER`·`CHUNK_BUFFER`·`OPEN_TIMEOUT`, 단위 테스트 |
| `src/runs/mod.rs` | `mod stream;` 선언과 `pub use stream::{OutputStream, StreamChunk};`, `RunHandle::stream`, `WorkflowRunHandle::stream` |
| `src/runs/client.rs` | `RunsClient::stream`, `RunsClient::stream_by_metadata`(빈 문자열 선검증) |
| `src/error.rs` | `Error::StreamGap { task_run_id, expected, got }` |
| `src/lib.rs` | `OutputStream`·`StreamChunk` 재노출, 크레이트 문서에 출력 스트림 한 문장 |
| `src/context.rs` | `put_stream` rustdoc에 읽는 쪽(`RunsClient::stream`) 링크와 인덱스 규약 한 줄 |
| `crates/hatchet-testkit/src/state.rs` | `Subscribers<T>` 일반화, `events` 구독자, `push_workflow_event`/`disconnect_event_subscribers`/`event_subscriber_count` |
| `crates/hatchet-testkit/src/dispatcher.rs` | `subscribe_to_workflow_events`가 스트림을 돌려준다 |
| `crates/hatchet-testkit/src/lib.rs` | `MockEngine`의 새 겉면 넷, `Debug`·`Drop`, 머리말 한 줄 |
| `crates/hatchet-proto/tests/grpc_paths.rs` | `/Dispatcher/SubscribeToWorkflowEvents` 경로 테스트 |
| `tests/output_stream.rs` | (생성) 목 서버: 합격 기준 1–5 전부 |
| `examples/output_stream.rs` | (생성) 핸들러가 진행 상황을 흘리고 트리거 쪽이 출력 — **경쟁 없는 패턴**으로 |
| `examples/README.md` | 새 예제 설명 한 줄 |
| `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap(해당 줄 삭제) / Differences / Known limitations |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | P5가 남기는 새 관찰 추가 |
| `docs/2026-09-22-hatchet-rs-post-mvp.md` | P5 절을 "완료"로 표시 |
| `crates/hatchet-integration-tests/tests/engine.rs` | 새 모듈 선언 |
| `…/tests/engine/spike_p5.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/output_stream.rs` | (생성) 합격 기준 6·7과 경쟁 패턴, 버전 저하 확인 |

---
### Task 0: 실제 엔진 스파이크 — 조각은 어떤 모양·순서로 오는가, 구독은 언제 열 수 있는가 (**Docker 필요**)

**왜:** P5에서 **와이어가 말해 주지 않는 것이 거의 전부**다. `SubscribeToWorkflowEvents`를 구현하는 **엔진 코드가 공식 저장소에 없고**, 공식 SDK 셋 중 **누구도 `event_index`를 쓰지 않으며**(전수 grep), Go는 `hangup`마저 무시한다. 즉 밀레스톤이 P5의 핵심으로 적은 **재정렬**은 "필요할지도 모른다"는 추측 위에 서 있다. 구체적으로 모르는 것:

1. **`event_index`가 오는가, 그리고 `put_stream`이 보낸 값과 같은가.** 두 버전 모두. 안 오면 재정렬은 v0.107.0 전용 기능이 되고, 값이 다르면(예: 엔진이 1-based로 다시 붙인다) 우리 rustdoc이 거짓말을 한다.
2. **엔진이 순서를 뒤집거나 조각을 두 번 보내는가.** 뒤집지 않으면 64칸 버퍼는 **복잡도만 늘리는 코드**다(밀레스톤 `:438`이 스스로 그렇게 적었다).
3. **구독을 트리거 **전에** 열 수 있는가.** 실행 id는 트리거 전에 존재하지 않는다 → 메타데이터 구독이 유일한 경쟁 없는 경로인데, **공식 Python이 "V1 엔진에서 지원되지 않는다"고 적어 두었다.** 그 한 줄이 맞으면 합격 기준 7과 권장 패턴이 통째로 바뀐다.
4. **한 구독에 무엇이 섞여 오는가.** STARTED/COMPLETED가 오는지, `resource_type`이 무엇인지, `hangup`이 실제로 오는지, 오면 언제인지, 그 뒤 서버가 닫는지. 필터·종료·재연결 정책이 전부 여기에 달려 있다.
5. **payload의 타입이 보내는 쪽(`bytes`)과 받는 쪽(`string`)에서 다르다.** 큰 조각과 UTF-8이 아닌 조각이 어떻게 되는지는 어디에도 적혀 있지 않다.

P1–P4의 교훈이 그대로 걸린다: **수용 ≠ 동작**, **부정 증명에는 대조군**, **실행별 사실은 id로 짝짓는다**, **원시 구독은 반드시 시간 제한 안에서 연다**(엔진은 할 말이 없으면 응답 헤더를 보내지 않는다).

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일을 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다. 뒤 태스크들은 그 절의 **결론 (a)–(h)** 를 근거로 분기한다.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/spike_p5.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: 이 계획 파일의 「Task 0 스파이크 결과」 절 (**남긴다**)

- [ ] 디스크를 본다. 10 GiB 미만이면 멈추고 보고한다.
  ```sh
  df -h /
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(알파벳 순서, `scheduling` 앞):
  ```rust
  #[path = "engine/spike_p5.rs"]
  mod spike_p5;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p5.rs`를 만든다. 공통 헬퍼부터 — **원시 채널·인증 헤더는 P4 스파이크와 같은 모양**이고, `tonic`은 `hatchet_client::tonic`으로 들어온다(`Cargo.toml`을 건드리지 않는다):
  ```rust
  //! P5 Task 0 spike: what the engine really sends on
  //! `Dispatcher/SubscribeToWorkflowEvents` — whether `event_index` arrives
  //! and matches what `put_stream` claimed, whether chunks can arrive out of
  //! order or twice, what a subscription opened before or after the trigger
  //! sees, whether a metadata subscription works at all on this engine, which
  //! non-STREAM events share the stream, and whether `hangup` ever comes.
  //! Deleted once its findings are recorded in
  //! `docs/plans/2026-09-24-p5-output-stream.md`.

  use std::collections::{BTreeMap, BTreeSet};
  use std::time::{Duration, Instant};

  use hatchet_client::{
      Client, Context, RunOpts, TaskBuilder, TaskError, Workflow,
      hatchet_proto::root::{
          SubscribeToWorkflowEventsRequest, WorkflowEvent, dispatcher_client::DispatcherClient,
      },
      tonic::{Request, Streaming, transport::Channel},
  };
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

  /// How long a raw subscription is given to answer with response headers.
  ///
  /// Not a failure budget: a fresh server stream on a real engine has been
  /// observed never answering until the engine has something to say (P4), so
  /// "never answered" is one of the observations this spike is here to make.
  const OPEN_BUDGET: Duration = Duration::from_secs(20);

  /// How long a probe reads events for before it reports what it saw.
  const COLLECT_BUDGET: Duration = Duration::from_secs(60);

  /// How long a handler waits before its first chunk, so a subscription
  /// opened *after* the trigger is comfortably in place first. Well past the
  /// five-second floor P2 established for anything time-sensitive.
  const WARM_UP: u64 = 8;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Job {
      label: String,
      chunks: usize,
      /// Seconds the handler waits before its first chunk.
      delay_secs: u64,
      /// Milliseconds between chunks; 0 means "as fast as it can".
      gap_ms: u64,
      /// `"text"`, `"big"` (64 KiB) or `"binary"` (not valid UTF-8).
      kind: String,
  }

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Done {
      pushed: usize,
  }

  fn job(label: &str, chunks: usize, delay_secs: u64, gap_ms: u64, kind: &str) -> Job {
      Job {
          label: label.to_string(),
          chunks,
          delay_secs,
          gap_ms,
          kind: kind.to_string(),
      }
  }

  /// A raw, authenticated channel to the engine — what every probe that has
  /// to go around the SDK uses.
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

  /// Opens one raw subscription, bounded by [`OPEN_BUDGET`], and reports how
  /// long the call took to answer.
  async fn subscribe(
      engine: &harness::Engine,
      client: &Client,
      what: &str,
      request: SubscribeToWorkflowEventsRequest,
  ) -> Result<Streaming<WorkflowEvent>, String> {
      let mut dispatcher = DispatcherClient::new(channel(engine).await);
      let started = Instant::now();
      let call = dispatcher.subscribe_to_workflow_events(authed(request, client));
      match tokio::time::timeout(OPEN_BUDGET, call).await {
          Ok(Ok(response)) => {
              println!("[{what}] subscribe answered in {:?}", started.elapsed());
              Ok(response.into_inner())
          }
          Ok(Err(status)) => Err(format!("ERR {:?}: {}", status.code(), status.message())),
          Err(_) => Err(format!("subscribe never answered within {OPEN_BUDGET:?}")),
      }
  }

  fn by_run_id(run_id: &str) -> SubscribeToWorkflowEventsRequest {
      SubscribeToWorkflowEventsRequest {
          workflow_run_id: Some(run_id.to_string()),
          additional_meta_key: None,
          additional_meta_value: None,
      }
  }

  fn by_metadata(key: &str, value: &str) -> SubscribeToWorkflowEventsRequest {
      SubscribeToWorkflowEventsRequest {
          workflow_run_id: None,
          additional_meta_key: Some(key.to_string()),
          additional_meta_value: Some(value.to_string()),
      }
  }

  /// One event, flattened to what the findings table needs.
  #[derive(Clone, Debug)]
  struct Seen {
      run_id: String,
      resource_type: i32,
      event_type: i32,
      resource_id: String,
      index: Option<i64>,
      /// The first 48 characters, and the full length beside it: a 64 KiB
      /// chunk must not be printed in full.
      payload_head: String,
      payload_len: usize,
      hangup: bool,
      at: Duration,
  }

  impl Seen {
      fn new(event: WorkflowEvent, since: Instant) -> Self {
          let payload = event.event_payload;
          Self {
              run_id: event.workflow_run_id,
              resource_type: event.resource_type,
              event_type: event.event_type,
              resource_id: event.resource_id,
              index: event.event_index,
              payload_head: payload.chars().take(48).collect(),
              payload_len: payload.len(),
              hangup: event.hangup,
              at: since.elapsed(),
          }
      }

      /// `event_type == RESOURCE_EVENT_TYPE_STREAM` (6).
      fn is_chunk(&self) -> bool {
          self.event_type == 6
      }
  }

  /// Reads events until `hangup`, the end of the stream, an error, or
  /// `budget`. Every event is printed as it arrives, so a probe that is
  /// killed still leaves its observations in the log.
  async fn drain(stream: &mut Streaming<WorkflowEvent>, budget: Duration) -> (Vec<Seen>, String) {
      let since = Instant::now();
      let mut seen = Vec::new();
      let ended = loop {
          let left = budget.saturating_sub(since.elapsed());
          match tokio::time::timeout(left, stream.message()).await {
              Err(_) => break format!("budget ({budget:?}) ran out"),
              Ok(Ok(None)) => break "end of stream".to_string(),
              Ok(Err(status)) => {
                  break format!("stream error {:?}: {}", status.code(), status.message());
              }
              Ok(Ok(Some(event))) => {
                  let one = Seen::new(event, since);
                  println!("  {one:?}");
                  let hangup = one.hangup;
                  seen.push(one);
                  if hangup {
                      break "hangup".to_string();
                  }
              }
          }
      };
      (seen, ended)
  }

  /// What the stream does after a `hangup`: does the engine close it, or must
  /// the client drop it? Bounded, so "nothing happened" is an answer.
  async fn after_hangup(stream: &mut Streaming<WorkflowEvent>) -> String {
      match tokio::time::timeout(Duration::from_secs(10), stream.message()).await {
          Err(_) => "still open after 10s (the client has to drop it)".to_string(),
          Ok(Ok(None)) => "the engine closed the stream".to_string(),
          Ok(Ok(Some(event))) => format!("another event arrived: {:?}", Seen::new(event, Instant::now())),
          Ok(Err(status)) => format!("ended with {:?}: {}", status.code(), status.message()),
      }
  }

  /// Everything the findings table wants from one probe, in a few lines.
  fn summarise(what: &str, seen: &[Seen], ended: &str) {
      let chunks: Vec<&Seen> = seen.iter().filter(|one| one.is_chunk()).collect();
      let indexes: Vec<Option<i64>> = chunks.iter().map(|one| one.index).collect();
      let known: Vec<i64> = indexes.iter().flatten().copied().collect();
      let ascending = known.windows(2).all(|pair| pair[0] < pair[1]);
      let unique: BTreeSet<i64> = known.iter().copied().collect();
      let mut by_type: BTreeMap<(i32, i32), usize> = BTreeMap::new();
      for one in seen {
          *by_type.entry((one.resource_type, one.event_type)).or_default() += 1;
      }
      let resources: BTreeSet<&str> = seen.iter().map(|one| one.resource_id.as_str()).collect();
      let runs: BTreeSet<&str> = seen.iter().map(|one| one.run_id.as_str()).collect();
      println!("[{what}] ended: {ended}");
      println!("[{what}] events: {} (chunks: {})", seen.len(), chunks.len());
      println!("[{what}] (resource_type, event_type) -> count: {by_type:?}");
      println!("[{what}] run ids: {runs:?}");
      println!("[{what}] resource ids: {resources:?}");
      println!("[{what}] chunk indexes in arrival order: {indexes:?}");
      println!(
          "[{what}] indexes present: {}/{}, strictly ascending: {ascending}, duplicates: {}",
          known.len(),
          chunks.len(),
          known.len() - unique.len(),
      );
      println!(
          "[{what}] payloads in arrival order: {:?}",
          chunks
              .iter()
              .map(|one| format!("{}({}B)", one.payload_head, one.payload_len))
              .collect::<Vec<_>>(),
      );
      println!(
          "[{what}] hangup: {:?}",
          seen.iter().position(|one| one.hangup).map(|at| format!(
              "event #{at} of {}, {:?} after the first event",
              seen.len(),
              seen[at].at
          )),
      );
  }
  ```

- [ ] **Probe A·B·E·G·H: 한 작업이 올린 조각이 어떤 모양·순서로 오는가.** 같은 파일에 덧붙인다. 네 가지 일감을 **한 워커**로 돌려 시간을 아낀다(5조각 / 100조각 / 64 KiB / 비-UTF-8):
  ```rust
  /// The task every probe here triggers: it waits, then pushes `chunks`
  /// chunks whose payload carries its own number — so a chunk that arrives
  /// out of order is recognisable whatever `event_index` says.
  fn emitter(
      started: mpsc::UnboundedSender<(String, String)>,
      finished: mpsc::UnboundedSender<String>,
  ) -> hatchet_client::Task<Job, Done> {
      TaskBuilder::<Job, Done>::new("emit")
          .execution_timeout(Duration::from_secs(120))
          .handler(move |ctx: Context, input: Job| {
              let started = started.clone();
              let finished = finished.clone();
              async move {
                  let _ = started.send((input.label.clone(), ctx.task_run_id().to_string()));
                  tokio::time::sleep(Duration::from_secs(input.delay_secs)).await;
                  for n in 0..input.chunks {
                      let payload: Vec<u8> = match input.kind.as_str() {
                          // 64 KiB, with the chunk number still in front.
                          "big" => format!("chunk-{n}-{}", "x".repeat(64 * 1024)).into_bytes(),
                          // Not valid UTF-8: the engine has to fit this into a
                          // proto `string` field on the way out.
                          "binary" => vec![0xff, 0xfe, 0x00, b'0' + u8::try_from(n).unwrap_or(0)],
                          _ => format!("chunk-{n}").into_bytes(),
                      };
                      if let Err(error) = ctx.put_stream(payload).await {
                          let _ = finished.send(format!("{}: put_stream failed: {error}", input.label));
                          return Err(TaskError::new(error.to_string()));
                      }
                      if input.gap_ms > 0 {
                          tokio::time::sleep(Duration::from_millis(input.gap_ms)).await;
                      }
                  }
                  let _ = finished.send(format!("{}: pushed {} chunk(s)", input.label, input.chunks));
                  Ok(Done { pushed: input.chunks })
              }
          })
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn spike_p5_chunk_shape_and_order() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("p5-shape");
      let client = engine.client(&namespace);
      let (started, mut starts) = mpsc::unbounded_channel::<(String, String)>();
      let (finished, mut finishes) = mpsc::unbounded_channel::<String>();
      let emit = emitter(started, finished);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&emit)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      for one in [
          job("five", 5, WARM_UP, 200, "text"),
          job("hundred", 100, WARM_UP, 0, "text"),
          job("big", 2, WARM_UP, 0, "big"),
          job("binary", 2, WARM_UP, 0, "binary"),
      ] {
          let label = one.label.clone();
          let handle = harness::within(
              "triggering the run",
              emit.run_no_wait(&client, &one, RunOpts::default()),
          )
          .await
          .expect("the trigger succeeds");
          println!("[{label}] workflow run id: {}", handle.id());

          // Opened straight after the trigger, which is the shape the
          // milestone's `RunHandle::stream()` has. The handler waits WARM_UP
          // seconds before its first chunk, so nothing is lost to the gap
          // between the two here — Probe C measures that gap on purpose.
          let mut stream = match subscribe(&engine, &client, &label, by_run_id(handle.id())).await {
              Ok(stream) => stream,
              Err(why) => {
                  println!("[{label}] subscription: {why}");
                  continue;
              }
          };
          let (seen, ended) = drain(&mut stream, COLLECT_BUDGET).await;
          summarise(&label, &seen, &ended);
          println!("[{label}] after the stream ended: {}", after_hangup(&mut stream).await);
          println!(
              "[{label}] handler start: {:?}",
              harness::within_for("the handler starting", Duration::from_secs(5), starts.recv()).await,
          );
          println!(
              "[{label}] handler finish: {:?}",
              tokio::time::timeout(Duration::from_secs(5), finishes.recv()).await,
          );
      }

      running.stop().await;
  }
  ```

- [ ] 돌린다(먼저 v0.107.0, **백그라운드**로 로그에 흘리고 몇 분마다 본다):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p5_chunk_shape_and_order --test-threads=1 --nocapture > /tmp/p5-shape-107.log 2>&1' &
  sleep 60; tail -30 /tmp/p5-shape-107.log
  ```

- [ ] **Probe C·F: 구독을 언제 열 수 있고, 늦게 열면 무엇을 잃는가.** 같은 파일에 덧붙인다:
  ```rust
  /// C1–C4 and F. Four questions the milestone leaves open: can a
  /// subscription be opened for a run id that does not exist yet (which is
  /// what "before the trigger" would need), what does an empty request mean,
  /// how much is lost by opening one *after* the trigger, and what does a
  /// subscription to an already-finished run see?
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn spike_p5_subscription_timing() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("p5-timing");
      let client = engine.client(&namespace);
      let (started, mut starts) = mpsc::unbounded_channel::<(String, String)>();
      let (finished, _finishes) = mpsc::unbounded_channel::<String>();
      let emit = emitter(started, finished);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&emit)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // C1: a run id the engine has never seen. If this is refused, opening a
      // subscription before the trigger is impossible by construction.
      let unknown = "00000000-0000-0000-0000-000000000000";
      match subscribe(&engine, &client, "c1-unknown-id", by_run_id(unknown)).await {
          Ok(mut stream) => {
              let (seen, ended) = drain(&mut stream, Duration::from_secs(15)).await;
              println!("[c1] accepted an unknown run id; {} event(s), ended: {ended}", seen.len());
          }
          Err(why) => println!("[c1] {why}"),
      }

      // C4: nothing set at all.
      match subscribe(
          &engine,
          &client,
          "c4-empty",
          SubscribeToWorkflowEventsRequest {
              workflow_run_id: None,
              additional_meta_key: None,
              additional_meta_value: None,
          },
      )
      .await
      {
          Ok(mut stream) => {
              let (seen, ended) = drain(&mut stream, Duration::from_secs(15)).await;
              println!("[c4] accepted an empty request; {} event(s), ended: {ended}", seen.len());
          }
          Err(why) => println!("[c4] {why}"),
      }

      // C3: the handler's first chunk goes out the moment it starts, so
      // anything the subscription misses is measurable. Chunks 1..=3 follow a
      // second apart, well inside the subscription's life.
      let racy = job("racy", 4, 0, 1_000, "text");
      let triggered = Instant::now();
      let handle = harness::within(
          "triggering the racy run",
          emit.run_no_wait(&client, &racy, RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      println!("[c3] workflow run id: {}", handle.id());
      match subscribe(&engine, &client, "c3-after-trigger", by_run_id(handle.id())).await {
          Ok(mut stream) => {
              println!("[c3] subscribed {:?} after the trigger", triggered.elapsed());
              let (seen, ended) = drain(&mut stream, COLLECT_BUDGET).await;
              summarise("c3", &seen, &ended);
          }
          Err(why) => println!("[c3] {why}"),
      }
      println!(
          "[c3] handler start: {:?}",
          tokio::time::timeout(Duration::from_secs(5), starts.recv()).await,
      );

      // F: the same run, subscribed to once it is over.
      let result = harness::within("the racy run finishing", handle.result()).await;
      println!("[f] the run ended as {result:?}");
      match subscribe(&engine, &client, "f-finished-run", by_run_id(handle.id())).await {
          Ok(mut stream) => {
              let (seen, ended) = drain(&mut stream, Duration::from_secs(20)).await;
              summarise("f", &seen, &ended);
          }
          Err(why) => println!("[f] {why}"),
      }

      running.stop().await;
  }
  ```

- [ ] **Probe D: 메타데이터 구독이 이 엔진에서 되는가.** 공식 Python이 "V1 엔진에서는 안 된다"고 적어 둔 바로 그것이다. **대조군이 핵심**이다 — 같은 실행에 실행 id 구독도 함께 열어, "메타 구독에 아무것도 오지 않았다"가 "그 실행이 조각을 안 올렸다"가 아님을 증명한다:
  ```rust
  /// D1–D3. The metadata subscription is the only race-free pattern there
  /// is — it can be opened *before* the trigger — so whether it works decides
  /// what P5 can recommend. Every negative here is paired with a control on
  /// the same runs.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn spike_p5_metadata_subscription() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("p5-meta");
      let client = engine.client(&namespace);
      let (started, mut starts) = mpsc::unbounded_channel::<(String, String)>();
      let (finished, mut finishes) = mpsc::unbounded_channel::<String>();
      let emit = emitter(started, finished);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&emit)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // Opened BEFORE anything is triggered: this is the pattern P5 wants to
      // recommend, and the only one with no window to lose a chunk in.
      let plain = subscribe(&engine, &client, "d1-metadata", by_metadata("spike", "dee")).await;
      let colon = subscribe(&engine, &client, "d2-colon-value", by_metadata("spike", "co:lon")).await;
      let colon_key = subscribe(&engine, &client, "d3-colon-key", by_metadata("spi:ke", "dee")).await;

      // Two runs carry the metadata, one does not (the control for "only the
      // matching runs arrive"), and one carries the colon value.
      let mut ids = Vec::new();
      for (label, meta) in [
          ("meta-one", Some(("spike", "dee"))),
          ("meta-two", Some(("spike", "dee"))),
          ("no-meta", None),
          ("colon", Some(("spike", "co:lon"))),
      ] {
          let opts = match meta {
              Some((key, value)) => RunOpts::default().metadata(key, value),
              None => RunOpts::default(),
          };
          let handle = harness::within(
              "triggering a run",
              emit.run_no_wait(&client, &job(label, 3, WARM_UP, 500, "text"), opts),
          )
          .await
          .expect("the trigger succeeds");
          println!("[d] {label} is run {}", handle.id());
          ids.push((label, handle));
      }

      // The control: a run-id subscription on the first metadata run. If this
      // sees chunks and the metadata subscription does not, the difference is
      // the engine's, not the runs'.
      let control = subscribe(&engine, &client, "d-control", by_run_id(ids[0].1.id())).await;

      for (label, stream) in [
          ("d1", plain),
          ("d2", colon),
          ("d3", colon_key),
          ("d-control", control),
      ] {
          match stream {
              Ok(mut stream) => {
                  let (seen, ended) = drain(&mut stream, COLLECT_BUDGET).await;
                  summarise(label, &seen, &ended);
              }
              Err(why) => println!("[{label}] {why}"),
          }
      }

      for _ in 0..4 {
          println!(
              "[d] handler start: {:?}",
              tokio::time::timeout(Duration::from_secs(5), starts.recv()).await,
          );
          println!(
              "[d] handler finish: {:?}",
              tokio::time::timeout(Duration::from_secs(5), finishes.recv()).await,
          );
      }

      running.stop().await;
  }
  ```
  **함정:** 네 구독을 다 열어 둔 채 순서대로 `drain` 하면 뒤의 것은 이미 지나간 이벤트를 못 본다 — 그래서 `COLLECT_BUDGET`은 **구독마다 다시 시작**하고, 핸들러의 `WARM_UP`(8초)과 조각 간격(500ms)이 그 창 안에 들어오도록 잡았다. 그래도 `d1`이 60초를 다 쓰면 `d2`·`d3`는 늦게 읽기 시작한다 — **그래서 판정은 "조각이 왔는가"이지 "몇 개 왔는가"가 아니다.** 실행이 이미 끝난 뒤 열린 구독이 무엇을 보는지는 Probe F가 따로 답한다.

- [ ] **Probe E2: 한 구독에 작업 둘의 조각이 섞여 올 때 인덱스가 어떻게 되는가.** 순서 정리기를 **작업 실행 id별**로 만들지, 실행별로 만들지가 여기서 결정된다:
  ```rust
  /// Two tasks in one workflow, both streaming. Answers the question the
  /// ordering design turns on: does one subscription carry both tasks'
  /// chunks, and does each task have its own 0-based `event_index` sequence
  /// (so the reorder state has to be keyed by `resource_id`) or one shared
  /// sequence for the run?
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn spike_p5_two_streaming_tasks_in_one_run() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("p5-two-tasks");
      let client = engine.client(&namespace);
      let (started, mut starts) = mpsc::unbounded_channel::<(String, String)>();

      let task = |name: &str| {
          let started = started.clone();
          let name = name.to_string();
          TaskBuilder::<Job, Done>::new(&name)
              .execution_timeout(Duration::from_secs(120))
              .handler(move |ctx: Context, input: Job| {
                  let started = started.clone();
                  let name = name.clone();
                  async move {
                      let _ = started.send((name.clone(), ctx.task_run_id().to_string()));
                      tokio::time::sleep(Duration::from_secs(input.delay_secs)).await;
                      for n in 0..3 {
                          ctx.put_stream(format!("{name}-{n}"))
                              .await
                              .map_err(|error| TaskError::new(error.to_string()))?;
                          tokio::time::sleep(Duration::from_millis(300)).await;
                      }
                      Ok(Done { pushed: 3 })
                  }
              })
      };
      let lead = task("lead");
      let tail = task("tail");
      let workflow = Workflow::new("pair").task(&lead).task(&tail);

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

      let handle = harness::within(
          "triggering the workflow",
          workflow.run_no_wait(&client, &job("pair", 3, WARM_UP, 300, "text"), RunOpts::default()),
      )
      .await
      .expect("the trigger succeeds");
      println!("[e2] workflow run id: {}", handle.id());
      match subscribe(&engine, &client, "e2", by_run_id(handle.id())).await {
          Ok(mut stream) => {
              let (seen, ended) = drain(&mut stream, COLLECT_BUDGET).await;
              summarise("e2", &seen, &ended);
              // The one thing `summarise` cannot show: the index sequence per
              // task run.
              let mut per_task: BTreeMap<String, Vec<Option<i64>>> = BTreeMap::new();
              for one in seen.iter().filter(|one| one.is_chunk()) {
                  per_task
                      .entry(one.resource_id.clone())
                      .or_default()
                      .push(one.index);
              }
              println!("[e2] indexes per resource_id: {per_task:?}");
          }
          Err(why) => println!("[e2] {why}"),
      }
      for _ in 0..2 {
          println!(
              "[e2] handler start (name, task run id): {:?}",
              tokio::time::timeout(Duration::from_secs(30), starts.recv()).await,
          );
      }

      running.stop().await;
  }
  ```

- [ ] v0.107.0에서 나머지 셋을 돌린다(**백그라운드**, 하나씩):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p5_subscription_timing --test-threads=1 --nocapture > /tmp/p5-timing-107.log 2>&1' &
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p5_metadata_subscription --test-threads=1 --nocapture > /tmp/p5-meta-107.log 2>&1' &
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p5_two_streaming_tasks --test-threads=1 --nocapture > /tmp/p5-two-107.log 2>&1' &
  ```
  **한 번에 하나씩** 띄우고(엔진 하나를 공유하므로 동시에 돌리면 관찰이 섞인다) `tail -40 /tmp/…`으로 확인한다. 각 로그의 `[label]` 줄을 그대로 결과 표에 옮긴다.

- [ ] **v0.80.0에서 네 테스트를 전부 다시 돌린다.** 명령은 같고 `HATCHET_LITE_VERSION`과 로그 이름만 `-80`으로 바꾼다. v0.80.0은 첫 작업 배정이 십수 초 걸릴 수 있으므로 **로그에 `subscribe answered in …`과 `handler start`가 찍힐 때까지 기다린다**.

- [ ] **표를 채우고 결론 (a)–(h)를 쓴다.** 돌리지 못한 칸은 `미실측`. **수용과 동작을 한 줄에 섞지 않는다**(구독이 열렸다 ≠ 조각이 왔다).

- [ ] 스파이크를 지운다:
  ```sh
  rm crates/hatchet-integration-tests/tests/engine/spike_p5.rs
  ```
  그리고 `crates/hatchet-integration-tests/tests/engine.rs`에서 `spike_p5` 모듈 선언을 되돌린다. 확인:
  ```sh
  git status --short
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  ```

- [ ] `git add -A`

---

## Task 0 스파이크 결과

> **채우는 규칙:** 관찰만 적는다. 돌리지 못한 칸은 `미실측`. **수용(`구독이 열렸다`)과 동작(`조각이 왔다`)을 절대 한 줄에 섞지 않는다.** 결론 (a)–(h)는 뒤 태스크가 근거로 삼으므로 **관찰에서 곧바로 따라 나오는 것만** 적는다.

> 실측: 2026-09-22, `hatchet-lite` v0.107.0과 v0.80.0 각각 한 대를 동시에 띄워
> `crates/hatchet-integration-tests/tests/engine/spike_p5.rs`(태스크 끝에 삭제)로 돌렸다.
> 아래 수치는 전부 로그 원문이다. 계획에 적혀 있던 프로브 D3(키의 `':'`)와 Probe H의
> 크기 문항은 **처음 설계대로는 결론이 나지 않아**(대조 실행이 없었다 / 크기가 원인이 아니었다)
> 프로브를 더 만들어 다시 쟀다 — 어느 프로브가 무엇을 말하는지 각 표 아래에 적었다.

### Probe A — 5조각(200ms 간격), 실행 id 구독

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `subscribe`가 응답 헤더를 준 시각 | 40.7ms | 19.5s |
| 도착한 이벤트 수 / 그중 STREAM | 8 / 5 | 7 / 5 |
| `(resource_type, event_type)` 별 개수 | `{(1,1):1, (1,2):1, (1,6):5, (2,2):1}` | `{(1,2):1, (1,6):5, (2,2):1}` |
| STREAM 이벤트의 `resource_id`가 `RunHandle::id()`와 같은가 | 같다(**단일 작업이라 작업 실행 id = 실행 id**, `Context::task_run_id()`도 같은 값) | 같다(같은 이유) |
| `event_index`가 실려 오는가 (몇/몇) | 5/5 | 5/5 |
| 인덱스 값이 `put_stream`이 보낸 것(0..4)과 같은가 | 같다 (`0,1,2,3,4`) | 같다 (`0,1,2,3,4`) |
| payload 원문(도착 순서) | `chunk-0 … chunk-4`(각 7B) | `chunk-0 … chunk-4`(각 7B) |
| `hangup`이 왔는가 / 몇 번째 이벤트인가 | 왔다 / **마지막**(8개 중 #7), 첫 이벤트로부터 12.36s | 왔다 / **마지막**(7개 중 #6), 1.97s |
| 스트림이 끝난 이유 | `hangup` → 그 직후 `after the stream ended: the engine closed the stream` | 같음 |

`event_index`는 **STREAM 이벤트에만** 실린다 — 상태 이벤트는 전부 `None`이다(두 버전).

### Probe B — 100조각(간격 없음), 실행 id 구독

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 도착한 STREAM 이벤트 수 | 100 | 100 |
| 인덱스가 **엄격히 증가**했는가 | 그렇다 (`strictly ascending: true`) | 그렇다 |
| 중복 인덱스 개수 | 0 | 0 |
| 빠진 인덱스(0..99 중) | 없다 | 없다 |
| 뒤집힘이 있었다면 최대 어긋남 폭 | 뒤집힘 없음 | 뒤집힘 없음 |
| payload 순서가 인덱스 순서와 일치했는가 | 일치 | 일치 |

**한 작업 실행 안에서는 어느 프로브에서도 뒤집힘을 보지 못했다**(100조각·간격 0, 16개의 서로 다른
크기, 재구독 후 수신까지 전부). 다만 **STEP_RUN/COMPLETED가 남은 조각보다 먼저 왔다** —
v0.107.0은 92번과 93번 사이, v0.80.0은 96번과 97번 사이, `big`(v0.80.0)은 0번과 1번 사이.
곧 **상태 이벤트는 "조각이 더 없다"는 표시가 아니다.**

### Probe C — 구독 시점

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| C1 없는 실행 id로 구독: 요청이 받아들여지는가 | **거부된다** — `NotFound: workflow run 00000000-0000-0000-0000-000000000000 not found` | 같은 오류 |
| C1 받아들여졌다면 무엇이 오는가 (15초 창) | 해당 없음(거부). 헤더 기한 없이 75초를 기다려도 같은 `NotFound` | 해당 없음 |
| C4 빈 요청(셋 다 없음): 받아들여지는가 / 무엇이 오는가 | **거부된다** — `InvalidArgument: either workflow run id or additional meta key-value must be provided` | 같은 오류 |
| C3 트리거 직후 구독까지 걸린 시간 | 59.7ms | 4.06s |
| C3 즉시 올린 0번 조각이 도착했는가 | 도착했다 | **놓쳤다** |
| C3 도착한 인덱스 전체 | `[0,1,2,3]` | `[1,2,3]` |

`subscribe` 호출은 **엔진이 보낼 이벤트가 생길 때까지 응답 헤더를 주지 않는다**: 관찰된 값이
20.8ms부터 19.5s까지 걸쳐 있고, 할 말이 없으면(예: 조건에 맞는 실행이 아직 없는 메타데이터 구독)
**75초를 기다려도 헤더가 오지 않았다.**

### Probe D — 메타데이터 구독

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| D1 구독이 **열리는가**(응답 헤더) | 열린다 — 첫 매칭 실행이 이벤트를 낸 순간(3.04s) | 열린다 (3.05s) |
| D1 두 실행의 조각이 **오는가** / 어느 실행 id로 | **온다** — 6조각, `run ids: {ade8fb4c…, f2dec848…}` 둘 다 | **온다** — 6조각, `{81e1c258…, 3da6b96e…}` 둘 다 |
| D1 메타데이터가 없는 대조 실행의 조각이 섞여 왔는가 | 오지 않았다(`no-meta` 실행 `36d03a23…`은 한 번도 나타나지 않는다) | 오지 않았다 |
| **대조군** — 같은 실행의 실행 id 구독은 조각을 받았는가 | 받았다(3조각, 인덱스 0,1,2) | 받았다(3조각) |
| D2 값에 `':'`가 있을 때 | **정상** — `("spike","co:lon")` 구독이 그 실행의 3조각만 받는다 | 미실측(구독은 열렸다) |
| D3 키에 `':'`가 있을 때 | **정상** — `("spi:ke","dee")`를 **실제로 단 실행**을 만들어 재측정: 3조각, 평범한 키 대조군과 이벤트 구성이 동일 | 미실측(실행이 끝나기 전에 창이 닫혔다) |

**공식 Python의 경고("메타데이터 스트리밍은 V1 엔진에서 지원되지 않는다",
`run_event_listener.py:271`)는 `hatchet-lite` v0.107.0에 해당하지 않는다** — 두 버전 모두 동작한다.

**처음 설계대로 돌린 D는 결론이 나지 않았다**: 헬퍼가 트리거 전에 응답 헤더를 기다렸기 때문에
세 구독 모두 20초 뒤 버려졌고, 매칭 실행이 생기기도 전이었다. 위 수치는 **구독을 태스크에 맡겨
트리거를 가로질러 살려 둔** 재측정 값이다. D3도 마찬가지로 `spi:ke`를 **실제로 단 실행**이
없어서 처음에는 "아무것도 오지 않았다"가 나왔는데, 그것은 필터가 정확하다는 뜻일 뿐이었다.

**메타데이터 구독의 `hangup`:** 매칭 실행 둘의 이벤트가 섞여 오고, 마지막 실행의
WORKFLOW_RUN/COMPLETED에 `hangup=true`가 붙어 **스트림이 끝난다**(두 버전 동일). 앞선 실행의
COMPLETED에는 `hangup=false`다. 곧 **나중에 매칭될 실행이 더 있어도 스트림은 닫힌다.**

### Probe E / E2 — 한 구독에 무엇이 섞여 오는가

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 한 실행의 **전체 이벤트 순서**(종류만, 도착 순) | `STEP_RUN STARTED → STREAM×5 → STEP_RUN COMPLETED → WORKFLOW_RUN COMPLETED(hangup)` | `STREAM×5 → STEP_RUN COMPLETED → WORKFLOW_RUN COMPLETED(hangup)`(구독이 늦어 STARTED를 놓쳤다) |
| STARTED/COMPLETED 같은 상태 이벤트가 오는가 | 온다(STARTED=1, COMPLETED=2) | 온다 |
| 그 상태 이벤트의 `resource_type` | STARTED·COMPLETED는 `1`(STEP_RUN), 마지막 COMPLETED는 `2`(WORKFLOW_RUN) | 같다 |
| STREAM 이벤트의 `resource_type` | 항상 `1`(STEP_RUN) | 항상 `1` |
| E2 작업 둘의 조각이 **한 구독에** 오는가 | **온다**(6조각, 두 작업분) | **오지 않는다** — 아래 참조 |
| E2 작업별 인덱스 시퀀스(`resource_id` → 인덱스들) | `{82f2f8c8…: [0,1,2], fb89b56f…: [0,1,2]}` — **작업마다 0부터 따로** | 해당 없음 |
| E2 `resource_id`가 작업마다 다른가 | **다르다.** STREAM의 `resource_id`는 **작업 실행 id**이고 `Context::task_run_id()`와 정확히 일치한다. 실행 id는 workflow 수준 이벤트에만 나온다 | 해당 없음 |

E2의 도착 순서는 두 시퀀스가 **섞인** 모양이다: 인덱스만 보면 `[0,0,1,1,2,2]`, 다른 실행에서는
`[0,1,0,2,1,2]`(payload `tail-0, tail-1, lead-0, tail-2, lead-1, lead-2`)도 나왔다.
**전역으로는 증가하지 않고 "중복"으로 보이지만, `resource_id`별로 나누면 언제나 0,1,2 오름차순이다.**

**v0.80.0의 다중 작업 워크플로:** 실행 id 구독도 메타데이터 구독도 조각을 하나도 받지 못한다.
메타데이터 구독으로 보면 이유가 보인다 — 두 작업의 STARTED가 온 뒤
**핸들러가 아직 조각을 올리기 전(4.93초)** WORKFLOW_RUN/COMPLETED + `hangup=true`가 오고
스트림이 닫힌다. 필터·조회 문제가 아니라 **조기 hangup**이다. 같은 엔진에서 단일 작업은 멀쩡하다.
**끊긴 자리에서 곧바로 재구독하면 6조각이 전부 온다**(아래 Probe G 표).

### Probe F — 이미 끝난 실행에 구독

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 구독이 열리는가 | 열린다 | 열린다 |
| 무엇이 오는가(지난 조각 재생? 즉시 hangup? 아무것도 없음?) | **즉시 hangup** — WORKFLOW_RUN/COMPLETED 하나(32µs), 지난 조각 재생 없음 | **아무것도 없이 즉시 종료**(`end of stream`, 이벤트 0개) |
| 20초 창에서 스트림이 끝났는가 | 끝났다(바로) | 끝났다(바로) |

### Probe G — `hangup` 이후

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| `hangup` 뒤 서버가 스트림을 닫는가 | **닫는다** — 다음 `message()`가 `None`(`the engine closed the stream`) | **닫는다** |
| 닫지 않으면 10초 창에서 무엇이 오는가 | 해당 없음 | 해당 없음 |
| 조기 hangup 뒤 **재구독**하면 무엇이 오는가 | 미실측(조기 hangup을 보지 못했다) | **조각이 전부 온다.** 1차 구독: `hangup`만(조각 0). 즉시 2차 구독: 6조각(`[0,0,1,1,2,2]`) + COMPLETED ×2 + `hangup`. 3·4차: 이벤트 0개로 즉시 종료 |

### Probe H — 큰 조각과 UTF-8이 아닌 조각

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 64 KiB 조각: `put_stream`이 성공하는가 | 성공한다 | 성공한다 |
| 64 KiB 조각: 그대로 도착하는가(길이) | **조건부.** 200ms 간격으로 하나씩 올리면 `65500 / 65535 / 65536 / 65537 / 65544 / 70000 / 131072` **전부 길이 그대로** 도착한다. 그런데 **65544B 두 개를 간격 없이 연달아** 올린 프로브에서는 **둘 다 조용히 사라졌다**(`put_stream`은 Ok, 구독에는 STREAM 이벤트 0개) | 그대로 도착한다(65544B 두 개 연달아 올려도 둘 다 도착) |
| 비-UTF-8 조각: `put_stream`이 성공하는가 | 성공한다 | 성공한다 |
| 비-UTF-8 조각: 무엇으로 도착하는가(길이·앞부분) | **도착하지 않는다. 구독이 죽는다** — `stream error Internal: grpc: error while marshaling: string field contains invalid UTF-8`. 그 앞의 정상 조각들은 다 받은 뒤 그 자리에서 끊기고 `hangup`은 오지 않는다 | 같은 오류. 조각이 이미 쌓여 있으면 **`subscribe` 호출 자체가** 그 `Internal`로 실패한다 |

크기 상한은 **아니다**: 64B부터 128 KiB까지 하나씩 올린 프로브(16가지 + 경계 7가지)가 두 버전에서
전부 길이 그대로 도착했다. v0.107.0의 유실은 **크기 × 속도**가 걸린 것으로 보이나
**정확한 기전은 미확정**이다(크기 스윕과 64 KiB 경계 스윕으로는 재현되지 않았다).
확실한 것 하나: **엔진은 `put_stream`이 받아들인 조각을 조용히 버릴 수 있다.**

### 스파이크에서 발견한 함정 (제품 코드 문제는 아님)

- **`subscribe`를 "열렸다"의 증거로 쓰면 안 된다.** 응답 헤더는 엔진이 보낼 이벤트가 생겨야 온다
  (관찰 범위 20.8ms–19.5s, 그리고 매칭 실행이 없으면 75초에도 오지 않는다). 계획에 적혀 있던
  Probe D는 이 때문에 결론이 나지 않았다 — 트리거 전에 헤더를 기다리다 20초 만에 구독을 버렸고,
  그때는 매칭 실행이 아직 없었다. **트리거를 가로질러 살아 있어야 하는 구독은 태스크에 맡기고
  드레인까지 한 몸으로 돌려야 한다.**
- **부정 증명에는 "발동했어야 할" 대조군이 실제로 발동해야 한다.** 계획의 D3는 `spi:ke` 키로
  구독하면서 **그 키를 단 실행을 만들지 않았다** — "아무것도 오지 않았다"는 필터가 정확하다는
  말일 뿐이었다. 키를 실제로 단 실행을 만들어야 답이 나온다.
- v0.80.0은 첫 작업 배정이 느리다(실측 4–19.5초). 창을 20초 이상 잡아야 한다.
- 한 테스트 바이너리가 엔진 하나를 공유하므로 **버전별로 프로세스를 따로** 띄우면 두 버전을
  동시에 돌릴 수 있다(소유자 라벨 덕분에 서로의 컨테이너를 쓸지 않는다). 실제로 그렇게 돌렸고
  끝난 뒤 `docker ps -a --filter label=hatchet-rs-it -q`는 비어 있었다.
- 64 KiB 조각을 그대로 찍으면 로그가 못 쓰게 된다 — 앞 48자와 길이만 찍는다.

### 결론 (뒤 태스크가 이 줄들을 근거로 삼는다)

- **(a) `event_index`: (a1)** — 두 버전 모두 실려 오고, `put_stream`이 보낸 0-based 값과 정확히
  같다(5/5, 100/100, 16/16). `StreamChunk::index`는 STREAM 조각에서 사실상 항상 `Some`이고,
  **비어 있는 경우는 상태 이벤트뿐인데 그것들은 필터가 이미 걸러낸다.**
  그래도 `Option<i64>`는 그대로 둔다(와이어가 `optional`이고, 우리가 만든 엔진이 아니다).
  재정렬·빈틈 감지가 두 버전에서 동작한다. 버전 게이트는 필요 없다(「Corrections」 17번 확인).
- **(b) 순서·중복: (b1) + (b3)** — **한 작업 실행 안에서 뒤집힘도 중복도 한 번도 관찰되지 않았다**
  (100조각 간격 0 포함). → **`REORDER_BUFFER = 1`**. 빈틈 감지와 중복 버리기는 그대로 남는다.
  (b3)도 함께 성립한다: v0.107.0에서 **엔진이 조각을 조용히 버리는 것을 관찰했다**(Probe H).
  덧붙여 **정리기는 반드시 `resource_id`(작업 실행)별이어야 한다** — 한 구독에 작업 둘의
  0-based 시퀀스가 섞여 오고, 전역으로 보면 `[0,0,1,1,2,2]`처럼 "중복"으로 보인다.
- **(c) 구독 시점: (c1) + (c3, 놓쳤다) + (c4)**
  - (c1) 없는 실행 id는 `NotFound`로 **거부된다** → 트리거 전에 실행 id로 구독하는 것은 불가능.
    경쟁 없는 경로는 **메타데이터 구독뿐**이고, (d)가 그것을 열어 준다.
  - (c3) 트리거 직후 구독은 **v0.80.0에서 실제로 0번 조각을 놓쳤다**(도착 인덱스 `[1,2,3]`).
    rustdoc과 예제는 이 경쟁을 사실로 적고 메타데이터 패턴을 권한다.
    같은 관찰이 「Corrections」 18번(처음 본 인덱스가 시작점)을 **실측으로 뒷받침한다** —
    0부터 세는 정리기였다면 여기서 거짓 빈틈을 보고했을 것이다.
  - (c4) 응답 헤더는 **엔진이 할 말이 생겨야** 온다(20.8ms–19.5s, 없으면 75초에도 안 온다).
    → `OPEN_TIMEOUT`(5초)은 "열렸다"의 판정 기준이 될 수 없다. 계획대로 **시간이 지나면 기다리지
    말고 태스크에 맡기고**, Fatal 분류만 그 자리에서 `Err`로 올린다.
- **(d) 메타데이터 구독: (d1) + (d4 문제없음)** — 두 버전 모두 동작한다. 매칭 실행 둘의 조각이
  한 구독에 오고 `run_id`로 갈라진다. 매칭되지 않는 실행은 오지 않는다. 키에도 값에도 `':'`가
  문제되지 않는다 → **검증을 더하지 않는다**(빈 문자열만 거부, 「Corrections」 8번 그대로).
  「Corrections」 7번의 후퇴안은 **필요 없다** — 합격 기준 7을 그대로 간다.
  **단, 단서 하나:** 메타데이터 구독도 본 실행들이 끝나면 `hangup`으로 닫힌다 → 「(e)」 참조.
- **(e) 한 구독의 이벤트 구성: (e1) + (e3), 단 `hangup`은 "출력이 끝났다"가 아니다**
  - 상태 이벤트가 섞여 온다: STEP_RUN STARTED/COMPLETED, 그리고 마지막에 WORKFLOW_RUN COMPLETED.
    STREAM의 `resource_type`은 항상 `1`(STEP_RUN)이었다 — **그래도 필터는 `event_type`만 본다**
    (「Corrections」 5번 유지). 기준 4는 그대로.
  - `hangup`은 실제로 온다(두 버전, 늘 마지막 이벤트) → **(e1)**: 정상 종료 경로가 쓰인다.
  - **그러나 `hangup`이 "더 나올 조각이 없다"를 뜻하지는 않는다.** v0.80.0의 다중 작업
    워크플로는 조각이 올라오기 전에 `hangup`을 받고, **재구독하면 6조각이 전부 온다.**
    메타데이터 구독도 본 실행들이 끝나면 닫힌다. → **`hangup`에서 스트림을 정상 종료하되
    (Python과 같다), 그 한계를 rustdoc·README에 관찰로 적는다.** 소비자가 더 받고 싶으면
    다시 `stream()`을 부른다. 자동 재구독을 `hangup` 뒤에 넣지 않는다 — 끝난 실행에 다시
    붙으면 v0.107.0은 즉시 또 `hangup`, v0.80.0은 빈 스트림이라 **무한 루프가 된다.**
  - 「Corrections」 13번(“`hangup` 이벤트까지 처리한 뒤 끝낸다”)이 옳다는 근거도 나왔다:
    STEP_RUN/COMPLETED가 남은 조각보다 **먼저** 오는 것을 세 번 관찰했다.
- **(f) 끝난 실행 구독: (f1)** — v0.107.0은 즉시 `hangup`, v0.80.0은 이벤트 없이 즉시 종료.
  **지난 조각을 재생하지 않는다.** `stream()`이 늦게 열려도 매달리지 않는다.
- **(g) `hangup` 이후: (g1)** — 서버가 닫는다(두 버전, `message()`가 `None`).
  우리 루프는 `hangup`을 보고 끝내면 되고, 연결이 샐 일은 없다. 그래도 `hangup`에서
  **먼저 정리기 버퍼를 비우고** 끝내는 순서는 지킨다.
- **(h) payload: (h1) + 새 관찰 둘**
  - (h1) 128 KiB까지 길이 그대로 온다 → `CHUNK_BUFFER`(64)의 메모리 상한을 rustdoc에 적는다.
  - **엔진은 조각을 조용히 버릴 수 있다**(v0.107.0에서 65544B 두 개를 간격 없이 올렸을 때).
    기전은 미확정. `put_stream`과 `OutputStream` rustdoc에 "전달은 보장되지 않는다,
    빈틈은 `Error::StreamGap`으로 알린다"를 적는다.
  - **(h3) 비-UTF-8은 구독을 죽인다**: `Internal: grpc: error while marshaling: string field
    contains invalid UTF-8`. `put_stream`은 `Vec<u8>`을 받지만 와이어의 수신 쪽은 `string`이라
    **UTF-8이 아닌 조각을 올리면 그 실행의 출력 스트림이 복구 불가능하게 깨진다**(재구독해도
    같은 이벤트에서 또 깨진다). → **`put_stream` rustdoc에 "UTF-8이어야 한다"를 경고로 적고**,
    `Internal`은 우리 재연결 분류에서 `other`라 10회를 돌다 포기한다. 그 10회가 같은 오류를
    되풀이하는 것을 막을 근거가 여기 있다 → **carryover에 "비-UTF-8 조각 감지/거부"를 적는다**
    (P5에서 `put_stream`을 깨는 변경은 하지 않는다).

---
### Task 1: 목 엔진이 `SubscribeToWorkflowEvents`를 답한다 (합격 기준 1–5의 전제)

**왜:** P5의 합격 기준 다섯 개가 전부 목 서버 테스트다(`:425-429`). 지금 목의 `subscribe_to_workflow_events`는 **요청을 기록하고 `unsupported`를 돌려준다**(`dispatcher.rs:82-88`) — 그 위에서는 아무 테스트도 쓸 수 없다. 결과 구독(`SubscribeToWorkflowRuns`)의 기계는 이미 **까다로운 부분까지 다 되어 있다**(읽지 않는 구독자에게도 종료 상태가 반드시 닿게 하는 예약 슬롯, 떠나는 구독자가 자기 것만 지우는 id, 가드가 리시버보다 먼저 드롭되는 필드 순서) — 손으로 한 벌 더 쓰면 두 곳이 갈라지므로 **제네릭으로 뽑아 나눠 쓴다**(「Corrections」 16번).

**Files**
- modify: `crates/hatchet-testkit/src/state.rs`
- modify: `crates/hatchet-testkit/src/dispatcher.rs`
- modify: `crates/hatchet-testkit/src/lib.rs`
- modify: `crates/hatchet-proto/tests/grpc_paths.rs`

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **먼저 실패하는 테스트.** `crates/hatchet-testkit/src/state.rs`의 `mod tests` 끝에 붙인다. 두 구독 집합이 **서로 독립**이라는 것이 이 확장에서 유일하게 틀리기 쉬운 부분이다:
  ```rust
  /// The two kinds of subscription are separate: pushing to one does not
  /// reach the other, and disconnecting one leaves the other alive. They
  /// share their implementation, which is exactly why this is worth pinning.
  #[tokio::test]
  async fn event_subscribers_and_run_subscribers_are_independent() {
      use tokio_stream::StreamExt;

      let state = Arc::new(State::new("v0.107.0"));
      let mut events = state.open_event_subscriber();
      let mut runs = state.open_run_subscriber();
      assert_eq!(state.event_subscriber_count(), 1);
      assert_eq!(state.run_subscriber_count(), 1);

      state.push_workflow_event(WorkflowEvent {
          workflow_run_id: "run-1".to_string(),
          event_payload: "chunk".to_string(),
          ..Default::default()
      });
      state.send_run_event(WorkflowRunEvent {
          workflow_run_id: "run-1".to_string(),
          ..Default::default()
      });

      let event = events.next().await.expect("an event").expect("not a status");
      assert_eq!(event.event_payload, "chunk");
      let run_event = runs.next().await.expect("a run event").expect("not a status");
      assert_eq!(run_event.workflow_run_id, "run-1");

      state.disconnect_event_subscribers(Some(Status::unauthenticated("token revoked")));

      let status = events
          .next()
          .await
          .expect("the disconnect status")
          .expect_err("a disconnect with a status is an error");
      assert_eq!(status.code(), Code::Unauthenticated);
      assert!(events.next().await.is_none(), "and then the stream ends");
      // The run subscription is untouched.
      assert_eq!(state.run_subscriber_count(), 1);
      state.send_run_event(WorkflowRunEvent {
          workflow_run_id: "run-2".to_string(),
          ..Default::default()
      });
      let run_event = runs.next().await.expect("a run event").expect("not a status");
      assert_eq!(run_event.workflow_run_id, "run-2");
  }
  ```
  `WorkflowEvent`를 `state.rs`의 import에 더한다(`hatchet_proto::root::{AssignedAction, SubscribeToWorkflowRunsRequest, WorkflowEvent, WorkflowRunEvent}`).
  ```sh
  cargo test -p hatchet-testkit --locked 2>&1 | tail -20   # 컴파일 실패로 빨강
  ```

- [ ] **구독자 관리를 제네릭으로 뽑는다.** `crates/hatchet-testkit/src/state.rs`의 `RunSubscriber`(`:71-80`)와 그 주변을 다음으로 **대체**한다. 주석의 근거(예약 슬롯·드롭 순서)는 문구 그대로 옮긴다 — 둘 다 회귀 테스트가 지키고 있는 불변식이다:
  ```rust
  /// One open server-streaming subscription.
  struct Subscriber<T> {
      events: mpsc::Sender<Result<T, Status>>,
      /// A slot reserved while the channel was still empty, so ending this
      /// subscription with a status never has to wait for room. A client can
      /// be subscribed without reading, and then nothing frees a slot: the
      /// status would be dropped — leaving the client with a clean end of
      /// stream — for exactly the subscribers a test is most likely to script
      /// a failure for.
      ending: Option<mpsc::OwnedPermit<Result<T, Status>>>,
  }

  /// Every open subscription of one kind, by subscription number, so a
  /// departing subscriber removes its own entry and never one that opened
  /// after it.
  ///
  /// Shared by the two server streams the mock serves — run results and
  /// workflow events — because the awkward parts (the reserved slot above,
  /// and never blocking a test that pushes to a subscriber which is not
  /// reading) are the same for both and must not drift apart.
  struct Subscribers<T> {
      open: Mutex<HashMap<u64, Subscriber<T>>>,
      next: AtomicU64,
  }

  impl<T> Default for Subscribers<T> {
      fn default() -> Self {
          Self {
              open: Mutex::new(HashMap::new()),
              next: AtomicU64::new(0),
          }
      }
  }

  impl<T: Clone> Subscribers<T> {
      /// Registers one subscription and hands back its number and the stream
      /// to answer with.
      fn open(&self, buffer: usize) -> (u64, ReceiverStream<Result<T, Status>>) {
          // One slot more than the buffer: the extra one is reserved below
          // for the status a disconnect ends this subscription with.
          let (tx, rx) = mpsc::channel(buffer + 1);
          // Reserved while the channel is still empty, so it cannot fail —
          // asserted rather than shrugged off, because a `None` here would
          // silently turn a scripted fatal status into a clean end of stream.
          let ending = Some(
              tx.clone()
                  .try_reserve_owned()
                  .expect("a fresh channel has room for the terminal status"),
          );
          let id = self.next.fetch_add(1, Ordering::SeqCst);
          lock(&self.open).insert(id, Subscriber { events: tx, ending });
          (id, ReceiverStream::new(rx))
      }

      /// Sends `event` to every subscription open right now.
      fn send(&self, event: &T) {
          let senders: Vec<_> = lock(&self.open)
              .values()
              .map(|subscriber| subscriber.events.clone())
              .collect();
          for sender in senders {
              // Never waits: a subscriber that is not reading loses the event
              // rather than blocking the test that sent it.
              let _ = sender.try_send(Ok(event.clone()));
          }
      }

      /// Ends every subscription open right now, with `status` if given and
      /// with end-of-stream otherwise.
      fn disconnect(&self, status: Option<Status>) {
          // Taken out of the lock before anything is sent or dropped, so
          // nothing this wakes can run while the map is locked.
          let subscribers = std::mem::take(&mut *lock(&self.open));
          for subscriber in subscribers.into_values() {
              if let (Some(status), Some(ending)) = (status.clone(), subscriber.ending) {
                  // Into the slot reserved when the subscription opened, so
                  // the status arrives behind whatever is already buffered
                  // however full that buffer is — and never goes missing.
                  drop(ending.send(Err(status)));
              }
          }
      }

      fn count(&self) -> usize {
          lock(&self.open).len()
      }

      fn remove(&self, id: u64) {
          let subscriber = lock(&self.open).remove(&id);
          drop(subscriber);
      }
  }
  ```

- [ ] **`State`의 필드를 바꾼다.** `run_subscribers`/`run_subscriptions`(`:60-61`) 둘을 `Subscribers<WorkflowRunEvent>` 하나로 줄이고, 이벤트용을 더한다:
  ```rust
      /// The `SubscribeToWorkflowRuns` streams open right now.
      run_subscribers: Subscribers<WorkflowRunEvent>,
      /// The `SubscribeToWorkflowEvents` streams open right now. Separate
      /// from the run subscriptions in every way: a test can disconnect one
      /// without touching the other.
      event_subscribers: Subscribers<WorkflowEvent>,
  ```
  `State::new`(`:84-101`)에서 두 줄로 초기화한다(`run_subscribers: Subscribers::default(), event_subscribers: Subscribers::default(),`, 기존 `run_subscriptions` 줄은 삭제).
  버퍼 상수도 하나 더 둔다(`RUN_EVENT_BUFFER`(`:36`) 옆):
  ```rust
  /// How many workflow events the mock holds for a subscriber that is not
  /// reading.
  ///
  /// Larger than [`RUN_EVENT_BUFFER`] because a stream test pushes chunks in
  /// bursts — a hundred of them in the acceptance criteria — and
  /// [`MockEngine::push_workflow_event`](crate::MockEngine::push_workflow_event)
  /// is not async, so it cannot wait for room. The channel holds one slot
  /// more, reserved for the status a disconnect ends the subscription with.
  const WORKFLOW_EVENT_BUFFER: usize = 256;
  ```

- [ ] **`State`의 메서드를 고친다.** `open_run_subscriber`(`:395-417`)·`send_run_event`(`:434-445`)·`disconnect_run_subscribers`(`:449-462`)·`run_subscriber_count`(`:465-467`)·`remove_run_subscriber`(`:470-474`)를 아래로 바꾸고, 이벤트 쪽 다섯을 나란히 더한다. `open_run_subscription`(`:379-390`)은 그대로 두되 `open_run_subscriber`를 부른다:
  ```rust
      /// [`State::open_run_subscription`] without the client's request
      /// stream, which only the recording half needs — so the delivery half
      /// can be tested without a socket.
      pub(crate) fn open_run_subscriber(self: &Arc<Self>) -> SubscriberStream<WorkflowRunEvent> {
          let (id, events) = self.run_subscribers.open(RUN_EVENT_BUFFER);
          self.changed.notify_waiters();
          SubscriberStream {
              _subscribed: SubscriberGuard {
                  state: Arc::clone(self),
                  id,
                  remove: State::remove_run_subscriber,
              },
              events,
          }
      }

      /// Opens a `SubscribeToWorkflowEvents` subscription and returns the
      /// stream of workflow events to answer with.
      pub(crate) fn open_event_subscriber(self: &Arc<Self>) -> SubscriberStream<WorkflowEvent> {
          let (id, events) = self.event_subscribers.open(WORKFLOW_EVENT_BUFFER);
          self.changed.notify_waiters();
          SubscriberStream {
              _subscribed: SubscriberGuard {
                  state: Arc::clone(self),
                  id,
                  remove: State::remove_event_subscriber,
              },
              events,
          }
      }

      /// Sends `event` to every run subscription open right now.
      pub(crate) fn send_run_event(&self, event: WorkflowRunEvent) {
          self.run_subscribers.send(&event);
          self.changed.notify_waiters();
      }

      /// Sends `event` to every workflow-event subscription open right now.
      pub(crate) fn push_workflow_event(&self, event: WorkflowEvent) {
          self.event_subscribers.send(&event);
          self.changed.notify_waiters();
      }

      pub(crate) fn disconnect_run_subscribers(&self, status: Option<Status>) {
          self.run_subscribers.disconnect(status);
          self.changed.notify_waiters();
      }

      pub(crate) fn disconnect_event_subscribers(&self, status: Option<Status>) {
          self.event_subscribers.disconnect(status);
          self.changed.notify_waiters();
      }

      pub(crate) fn run_subscriber_count(&self) -> usize {
          self.run_subscribers.count()
      }

      pub(crate) fn event_subscriber_count(&self) -> usize {
          self.event_subscribers.count()
      }

      fn remove_run_subscriber(&self, id: u64) {
          self.run_subscribers.remove(id);
          self.changed.notify_waiters();
      }

      fn remove_event_subscriber(&self, id: u64) {
          self.event_subscribers.remove(id);
          self.changed.notify_waiters();
      }
  ```

- [ ] **`RunEventStream`/`RunSubscriberGuard`(`:477-509`)를 제네릭으로 바꾼다.** 타입 이름이 바뀌므로 `dispatcher.rs`의 `open_run_subscription` 반환 타입도 따라간다:
  ```rust
  /// The events one server-streaming subscription is answered with.
  ///
  /// tonic drops this stream when the RPC ends — including when the client
  /// goes away — and the subscription is forgotten with it, so the subscriber
  /// counts follow the clients that are really there.
  pub(crate) struct SubscriberStream<T> {
      // Declared before `events`: fields drop in declaration order, and the
      // guard's unregister must run before the receiver is dropped, so a
      // departing subscriber is never observed as still registered in the
      // moment between the two.
      _subscribed: SubscriberGuard,
      events: ReceiverStream<Result<T, Status>>,
  }

  impl<T> Stream for SubscriberStream<T> {
      type Item = Result<T, Status>;

      fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
          Pin::new(&mut self.events).poll_next(cx)
      }
  }

  /// Keeps one subscription registered for as long as its stream lives.
  ///
  /// `remove` is what tells the two kinds apart; everything else about them
  /// is the same.
  struct SubscriberGuard {
      state: Arc<State>,
      id: u64,
      remove: fn(&State, u64),
  }

  impl Drop for SubscriberGuard {
      fn drop(&mut self) {
          (self.remove)(&self.state, self.id);
      }
  }
  ```
  `ReceiverStream<T>`와 `SubscriberGuard`가 모두 `Unpin`이라 `SubscriberStream<T>`도 `Unpin`이고 위 `poll_next`가 그대로 컴파일된다. 컴파일러가 반대로 말하면 `impl<T: Unpin> Stream …`로 좁힌다(두 이벤트 타입 모두 `Unpin`이라 호출 쪽은 달라지지 않는다).

- [ ] **`dispatcher.rs`를 고친다.** import에 이미 `SubscribeToWorkflowEventsRequest`와 `WorkflowEvent`가 있다(`:12-14`). `subscribe_to_workflow_events`(`:82-88`)를 바꾼다:
  ```rust
      async fn subscribe_to_workflow_events(
          &self,
          request: Request<SubscribeToWorkflowEventsRequest>,
      ) -> Result<Response<Self::SubscribeToWorkflowEventsStream>, Status> {
          // `enter` records the request body, so a test can assert on what
          // the SDK subscribed to — a run id or a metadata pair — with
          // `requests_to::<SubscribeToWorkflowEventsRequest>(..)`.
          self.state.enter("SubscribeToWorkflowEvents", &request)?;
          Ok(Response::new(Box::pin(self.state.open_event_subscriber())))
      }
  ```
  `open_run_subscription`을 쓰는 `subscribe_to_workflow_runs`(`:90-98`)는 그대로다.

- [ ] **`MockEngine`의 겉면을 더한다.** `crates/hatchet-testkit/src/lib.rs`, `send_run_event`/`disconnect_run_subscribers*`(`:407-435` 부근) 바로 뒤에:
  ```rust
      /// Sends `event` to every `SubscribeToWorkflowEvents` stream open right
      /// now.
      ///
      /// Nobody listening means nobody hears it: like
      /// [`send_run_event`](MockEngine::send_run_event) and unlike
      /// [`push_action`](MockEngine::push_action), a workflow event is not
      /// queued for a later subscriber. **It also goes to every open
      /// subscription whatever that subscription asked for** — the mock does
      /// not route by run id or metadata — so a test proves the SDK
      /// subscribed to the right thing by looking at the recorded request,
      /// not at what it received.
      pub fn push_workflow_event(&self, event: WorkflowEvent) {
          self.state.push_workflow_event(event);
      }

      /// Ends every `SubscribeToWorkflowEvents` stream open right now with
      /// end-of-stream, which is what the SDK treats as a reconnectable drop.
      pub fn disconnect_event_subscribers(&self) {
          self.state.disconnect_event_subscribers(None);
      }

      /// Ends every `SubscribeToWorkflowEvents` stream open right now with
      /// `status`.
      ///
      /// The status is delivered even to a subscriber that has stopped
      /// reading and filled its buffer, so a test can script a fatal stream
      /// error without also having to drain the events it sent earlier.
      pub fn disconnect_event_subscribers_with(&self, status: Status) {
          self.state.disconnect_event_subscribers(Some(status));
      }

      /// How many `SubscribeToWorkflowEvents` streams are open right now.
      pub fn event_subscriber_count(&self) -> usize {
          self.state.event_subscriber_count()
      }

      /// Waits until exactly `count` `SubscribeToWorkflowEvents` streams are
      /// open.
      ///
      /// The count is exact and the wait is edge-triggered, with the same
      /// trap as [`wait_for_listeners`](MockEngine::wait_for_listeners): a
      /// client that drops one stream and opens the next in between two
      /// looks takes the count 1 → 0 → 1 without this ever seeing the 0. To
      /// wait for a *reconnect*, count the calls instead —
      /// `wait_for_calls("SubscribeToWorkflowEvents", 2)` only ever grows.
      ///
      /// # Panics
      ///
      /// If that has not happened within five seconds.
      pub async fn wait_for_event_subscribers(&self, count: usize) {
          self.wait_until(
              &format!("{count} open SubscribeToWorkflowEvents stream(s)"),
              |engine| engine.event_subscriber_count() == count,
          )
          .await;
      }
  ```
  `WorkflowEvent`를 `lib.rs`의 import에 더한다. `impl Drop for MockEngine`에 `self.disconnect_event_subscribers();`를 한 줄 더한다(열린 스트림이 graceful shutdown을 붙잡지 않게 — 기존 두 줄과 같은 이유). `impl fmt::Debug for MockEngine`에 `.field("event_subscribers", &self.event_subscriber_count())`를 더한다. 목 머리말의 "What the mock does not model"(`:30-32`)에 한 줄:
  ```rust
  //! - **No routing of workflow events either.**
  //!   [`push_workflow_event`](MockEngine::push_workflow_event) goes to every
  //!   open `SubscribeToWorkflowEvents` stream, whatever run id or metadata
  //!   pair those subscribers asked about.
  ```

- [ ] 테스트가 통과한다:
  ```sh
  cargo test -p hatchet-testkit --locked 2>&1 | tail -10
  ```

- [ ] **`/Dispatcher/SubscribeToWorkflowEvents` 경로 테스트.** `crates/hatchet-proto/tests/grpc_paths.rs`의 `dispatcher_listen_v2`(`:62-67`) 뒤에:
  ```rust
  #[tokio::test]
  async fn dispatcher_subscribe_to_workflow_events() {
      let recorder = PathRecorder::default();
      let mut client = DispatcherClient::new(recorder.clone());
      let _ = client
          .subscribe_to_workflow_events(root::SubscribeToWorkflowEventsRequest::default())
          .await;
      assert_eq!(recorder.path(), "/Dispatcher/SubscribeToWorkflowEvents");
  }
  ```

- [ ] 검사하고 `git add -A`:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  ```

---

### Task 2: `StreamChunk`·`OutputStream`과 구독 루프 (합격 기준 1·4·5)

**왜:** 여기가 P5의 본체다. 밀레스톤이 요구하는 성질 넷 — **조각만 걸러 내고**, **`hangup`이면 정상 종료하고**, **그 밖의 끊김은 재구독하고**, **드롭하면 구독이 닫힌다** — 은 전부 "스트림을 어떻게 소유하는가"의 문제이고, 그 답은 이미 `RunListener`에 있다: **네트워크에 무지한 루프 + `connect` 함수 + `with_backoff` 이음매**. 순서 정리는 Task 3에서 얹는다 — 그래야 이 태스크의 테스트가 "필터·종료·재연결"만 보고, 다음 태스크의 테스트가 "순서"만 본다.

**Files**
- create: `crates/hatchet-client/src/runs/stream.rs`
- modify: `crates/hatchet-client/src/runs/mod.rs`
- modify: `crates/hatchet-client/src/error.rs`
- modify: `crates/hatchet-client/src/lib.rs`
- create: `crates/hatchet-client/tests/output_stream.rs`

- [ ] **Task 0의 결론 (e)·(g)를 먼저 읽는다.** (e2)("`hangup`이 오지 않는다")여도 **코드는 그대로 쓴다** — 엔진이 언제든 보낼 수 있고 목 테스트가 그 경로를 고정한다. 달라지는 것은 rustdoc의 문구뿐(실행이 끝나도 스트림이 열려 있을 수 있다). (g2)("서버가 닫지 않는다")면 `hangup`에서 **반드시 스트림을 드롭**해야 하며, 아래 루프가 이미 그렇게 한다(`break` 뒤 `events`가 드롭된다).

- [ ] **먼저 실패하는 테스트.** `crates/hatchet-client/tests/output_stream.rs`를 만든다. 머리말은 `tests/runs.rs:1-10`의 규칙을 P5용으로 옮긴 것이다:
  ```rust
  //! Reading a run's output stream against the mock engine: the P5 acceptance
  //! criteria.
  //!
  //! The rules these tests follow. One `Client` per test. Never an exact mock
  //! id. Every await is bounded, so a regression fails the test instead of
  //! hanging the suite. Engine-side state is waited for with `wait_until` or
  //! `wait_for_calls` — never `wait_for_event_subscribers` for a *reconnect*,
  //! which is edge-triggered and can step over the 1 → 0 → 1 a reconnect
  //! makes. And the mock does not route: what proves the SDK subscribed to
  //! the right thing is the recorded request, not what came back.

  use std::time::Duration;

  use hatchet_client::hatchet_proto::root::{
      ResourceEventType, ResourceType, SubscribeToWorkflowEventsRequest, WorkflowEvent,
  };
  use hatchet_client::tonic::{Code, Status};
  use hatchet_client::{Client, Error, StreamChunk, TlsStrategy};
  use hatchet_testkit::{MockEngine, pin_paused_clock};

  /// Nothing here may block for ever: a regression should fail the test
  /// rather than hang the suite. Far past anything a passing test waits for.
  const NEVER: Duration = Duration::from_secs(10);

  fn client_for(engine: &MockEngine) -> Client {
      Client::builder()
          .token(engine.token())
          .namespace("dev")
          .tls(TlsStrategy::None)
          .build()
          .expect("the mock engine's token is well formed")
  }

  /// One STREAM event carrying `payload` as chunk number `index` of task run
  /// `task_run_id`.
  fn chunk(run_id: &str, task_run_id: &str, index: i64, payload: &str) -> WorkflowEvent {
      WorkflowEvent {
          workflow_run_id: run_id.to_string(),
          resource_type: ResourceType::StepRun as i32,
          event_type: ResourceEventType::Stream as i32,
          resource_id: task_run_id.to_string(),
          event_payload: payload.to_string(),
          event_index: Some(index),
          ..WorkflowEvent::default()
      }
  }

  /// A non-STREAM event of the kind the engine mixes into the same stream.
  fn status_event(run_id: &str, resource: ResourceType, event: ResourceEventType) -> WorkflowEvent {
      WorkflowEvent {
          workflow_run_id: run_id.to_string(),
          resource_type: resource as i32,
          event_type: event as i32,
          resource_id: run_id.to_string(),
          event_payload: "{\"not\":\"a chunk\"}".to_string(),
          ..WorkflowEvent::default()
      }
  }

  /// The next chunk, bounded.
  async fn next(stream: &mut hatchet_client::OutputStream) -> StreamChunk {
      tokio::time::timeout(NEVER, stream.next())
          .await
          .expect("timed out waiting for a chunk")
          .expect("the stream ended early")
          .expect("the chunk is not an error")
  }

  /// Criterion 1: chunks pushed in order come out in order, with the fields
  /// the wire carried.
  #[tokio::test(start_paused = true)]
  async fn chunks_arrive_in_order_with_their_ids_and_indexes() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-7").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      for n in 0..3 {
          engine.push_workflow_event(chunk("run-7", "task-1", n, &format!("chunk-{n}")));
      }

      for n in 0..3 {
          let chunk = next(&mut stream).await;
          assert_eq!(chunk.payload, format!("chunk-{n}"));
          assert_eq!(chunk.index, Some(n));
          assert_eq!(chunk.task_run_id, "task-1");
          assert_eq!(chunk.run_id, "run-7");
      }

      // And the SDK asked about the run it was given, by id rather than by
      // metadata — what the mock received is the only proof of that.
      let requests =
          engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
      assert_eq!(requests.len(), 1);
      assert_eq!(requests[0].workflow_run_id.as_deref(), Some("run-7"));
      assert_eq!(requests[0].additional_meta_key, None);
      assert_eq!(requests[0].additional_meta_value, None);
  }
  ```
  ```sh
  cargo test -p hatchet-client --test output_stream --locked 2>&1 | tail -20   # 컴파일 실패로 빨강
  ```

- [ ] **`Error::StreamGap`을 더한다.** `crates/hatchet-client/src/error.rs`의 `ResultStream`(`:163-168`) 바로 앞에:
  ```rust
      /// A run's output stream skipped a chunk: the engine sent an
      /// `event_index` further along than the one expected next, and the
      /// chunks in between did not turn up.
      ///
      /// Yielded **as one item of the stream**, once per gap, and the stream
      /// carries on from where the engine is — losing part of the output is
      /// not a reason to stop delivering the rest, but it is not something to
      /// hide either. A consumer that must have everything should treat this
      /// as fatal itself.
      ///
      /// Chunks are numbered per *task run*, by
      /// [`Context::put_stream`](crate::Context::put_stream), so `task_run_id`
      /// names the sequence with the gap in it.
      ///
      /// ```
      /// use hatchet_client::Error;
      ///
      /// fn report(item: Result<hatchet_client::StreamChunk, Error>) {
      ///     match item {
      ///         Ok(chunk) => println!("{}", chunk.payload),
      ///         // The stream goes on; this is one hole in it, not the end.
      ///         Err(Error::StreamGap { expected, got, .. }) => {
      ///             println!("missed chunks {expected}..{got}");
      ///         }
      ///         Err(other) => println!("the stream failed: {other}"),
      ///     }
      /// }
      /// ```
      #[error(
          "the output stream of task run {task_run_id} skipped chunks {expected}..{got}"
      )]
      StreamGap {
          /// The task run whose chunk sequence has the gap.
          task_run_id: String,
          /// The index that was expected next.
          expected: i64,
          /// The index that arrived instead.
          got: i64,
      },
  ```

- [ ] **`src/runs/stream.rs`를 만든다.** 이 단계에서는 **순서 정리 없이**(도착 순서 그대로) 필터·종료·재연결·드롭만 구현한다. Task 3이 `Ordering`을 끼워 넣는다:
  ```rust
  //! Reading a run's output stream: the chunks
  //! [`Context::put_stream`](crate::Context::put_stream) publishes.
  //!
  //! One [`OutputStream`] owns one `SubscribeToWorkflowEvents` subscription
  //! and one background task. That is the opposite of the run *result*
  //! listener next door, which multiplexes every wait on one client onto a
  //! single stream — and the difference is in the wire, not in taste: a
  //! result subscription takes a *stream* of run ids, so more runs can be
  //! added to one connection, while an event subscription's filter is a
  //! single request message, so one filter needs one connection.
  //!
  //! Like the result listener, the loop here is network-agnostic: [`run`] is
  //! handed a function that opens one stream, so the filter, the reconnect
  //! policy and the give-up rule can be tested against a scripted stream
  //! rather than a socket.

  use std::pin::Pin;
  use std::task::{Context as TaskContext, Poll};
  use std::time::Duration;

  use hatchet_proto::root::{
      ResourceEventType, SubscribeToWorkflowEventsRequest, WorkflowEvent,
      dispatcher_client::DispatcherClient,
  };
  use tokio::sync::mpsc;
  use tokio_stream::Stream;
  use tokio_util::sync::{CancellationToken, DropGuard};
  use tonic::Status;

  use crate::error::{Error, Result};
  use crate::retry::{
      STREAM_MAX_CONSECUTIVE_OTHER_FAILURES, StreamErrorClass, classify_stream_end, full_jitter,
      stream_backoff_cap,
  };
  use crate::transport::GrpcService;
  use crate::Client;

  /// How many chunks are held for a consumer that is not reading.
  ///
  /// Beyond this the background task waits, which stops reading the socket,
  /// which is what applies back pressure to the engine — the alternative is
  /// an unbounded queue that a slow consumer turns into unbounded memory.
  const CHUNK_BUFFER: usize = 64;

  /// How long [`open`] waits for the engine to answer the subscribe call
  /// before handing back a stream that is still being opened in the
  /// background.
  ///
  /// It is a *courtesy*, not a guarantee: a subscription the engine answers
  /// straight away is open before the caller triggers anything, which is
  /// what makes "subscribe, then trigger" worth recommending. A real engine
  /// has been observed not sending response headers on a fresh stream until
  /// it has something to say, so waiting for them without a bound would hang
  /// the caller.
  const OPEN_TIMEOUT: Duration = Duration::from_secs(5);

  /// One chunk of a run's output, as
  /// [`Context::put_stream`](crate::Context::put_stream) published it.
  ///
  /// The payload is whatever the handler wrote. It goes out as bytes and
  /// comes back as a `String`, because that is what the two sides of the wire
  /// are (`PutStreamEventRequest.message` is `bytes`,
  /// `WorkflowEvent.event_payload` is `string`); see
  /// [`put_stream`](crate::Context::put_stream) for what that does to bytes
  /// that are not UTF-8.
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub struct StreamChunk {
      /// The run the chunk belongs to. Worth reading when one subscription
      /// covers several runs — see
      /// [`RunsClient::stream_by_metadata`](crate::RunsClient::stream_by_metadata).
      pub run_id: String,
      /// The *task* run that published it. A workflow run has one sequence
      /// of chunks per task, so this is what tells two interleaved outputs
      /// apart.
      pub task_run_id: String,
      /// The chunk's number in its task run's sequence, counted from zero,
      /// when the engine sent one. `None` means the engine did not — the
      /// field is optional on the wire — and such chunks are handed over in
      /// arrival order without any ordering guarantee.
      pub index: Option<i64>,
      /// What the handler published.
      pub payload: String,
  }

  /// A run's output stream: the chunks its handlers publish, in order.
  ///
  /// Made by [`RunsClient::stream`](crate::RunsClient::stream),
  /// [`RunsClient::stream_by_metadata`](crate::RunsClient::stream_by_metadata),
  /// [`RunHandle::stream`](crate::RunHandle::stream) and
  /// [`WorkflowRunHandle::stream`](crate::WorkflowRunHandle::stream).
  ///
  /// It implements [`futures_core::Stream`](tokio_stream::Stream), so every
  /// combinator that takes one works; [`next`](OutputStream::next) is here
  /// too so the common case needs no extra crate and no trait import.
  ///
  /// **Dropping it ends the subscription.** The background task that owns the
  /// connection is cancelled, and the engine sees the stream close.
  ///
  /// ```no_run
  /// # async fn example(client: hatchet_client::Client) -> hatchet_client::Result<()> {
  /// let mut chunks = client.runs().stream("d627fab0-385f-4eb4-98f9-59a783bc8631").await?;
  /// while let Some(chunk) = chunks.next().await {
  ///     match chunk {
  ///         Ok(chunk) => print!("{}", chunk.payload),
  ///         // One hole in the output; the rest still arrives.
  ///         Err(hatchet_client::Error::StreamGap { .. }) => print!("…"),
  ///         Err(error) => return Err(error),
  ///     }
  /// }
  /// # Ok(())
  /// # }
  /// ```
  #[must_use = "an output stream delivers nothing until it is read"]
  #[derive(Debug)]
  pub struct OutputStream {
      chunks: mpsc::Receiver<Result<StreamChunk>>,
      /// Cancels the background task when this stream is dropped. Holding
      /// the receiver alone would not: the task would keep the subscription
      /// open until it next tried to send.
      _cancel: DropGuard,
  }

  impl OutputStream {
      /// The next chunk, or `None` once the stream is over — the engine hung
      /// up, or it failed in a way reconnecting cannot fix (and then the last
      /// item was that error).
      ///
      /// Cancel-safe: dropping the returned future loses nothing.
      pub async fn next(&mut self) -> Option<Result<StreamChunk>> {
          self.chunks.recv().await
      }
  }

  impl Stream for OutputStream {
      type Item = Result<StreamChunk>;

      fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
          self.chunks.poll_recv(cx)
      }
  }

  /// The events one subscription is answered with.
  type EventStream = Pin<Box<dyn Stream<Item = std::result::Result<WorkflowEvent, Status>> + Send>>;

  /// Opens one subscription with `request` and hands back the stream it
  /// feeds.
  ///
  /// The first connection is awaited for at most [`OPEN_TIMEOUT`] so that a
  /// subscription the engine answers promptly is really open when this
  /// returns; if it is not answered in time the background task takes it
  /// over. A first connection that fails in a way reconnecting cannot fix
  /// (a rejected token, most of all) is returned as an error rather than
  /// becoming a stream that quietly yields nothing.
  pub(crate) async fn open(
      client: &Client,
      request: SubscribeToWorkflowEventsRequest,
  ) -> Result<OutputStream> {
      // `dispatcher_grpc` already applies the client's gzip setting and the
      // auth header, so nothing about this connection is special.
      let connect = connecting(client.dispatcher_grpc(), request);
      open_with(connect, |attempt| {
          full_jitter(stream_backoff_cap(attempt), &mut rand::rng())
      })
      .await
  }

  /// [`open`] with the delay before reconnect number `attempt` (0-based)
  /// chosen by `backoff` rather than by the SDK's policy.
  ///
  /// The seam exists for the tests, exactly as it does on the result
  /// listener: under full jitter the real delay may be any length including
  /// zero, so no assertion on elapsed time can tell a backoff that is there
  /// from one that was deleted.
  async fn open_with<C, Fut, S, B>(mut connect: C, backoff: B) -> Result<OutputStream>
  where
      C: FnMut() -> Fut + Send + 'static,
      Fut: Future<Output = std::result::Result<S, Status>> + Send,
      S: Stream<Item = std::result::Result<WorkflowEvent, Status>> + Send + Unpin + 'static,
      B: FnMut(u32) -> Duration + Send + 'static,
  {
      let first = match tokio::time::timeout(OPEN_TIMEOUT, connect()).await {
          Ok(Ok(stream)) => Some(stream),
          Ok(Err(status)) if classify_stream_end(Some(&status)) == StreamErrorClass::Fatal => {
              return Err(Error::ResultStream(Box::new(status)));
          }
          // Worth another attempt, and the background task is where attempts
          // live.
          Ok(Err(_)) => None,
          // The engine has not answered yet. Not an error: it may simply have
          // nothing to say about this run so far.
          Err(_) => None,
      };
      let (chunks, received) = mpsc::channel(CHUNK_BUFFER);
      let cancel = CancellationToken::new();
      tokio::spawn(run(connect, first, chunks, cancel.clone(), backoff));
      Ok(OutputStream {
          chunks: received,
          _cancel: cancel.drop_guard(),
      })
  }

  /// The connect function for a real engine: opens one
  /// `SubscribeToWorkflowEvents` stream with the same request every time.
  ///
  /// No `set_timeout` and no [`retry::unary`], for the same reasons as the
  /// other two streams in this SDK: a deadline would cut off a run that is
  /// simply taking its time, and reconnecting is this loop's own job.
  fn connecting(
      dispatcher: DispatcherClient<GrpcService>,
      request: SubscribeToWorkflowEventsRequest,
  ) -> impl FnMut() -> Pin<Box<dyn Future<Output = std::result::Result<EventStream, Status>> + Send>>
  {
      move || {
          let mut dispatcher = dispatcher.clone();
          let request = request.clone();
          Box::pin(async move {
              let events = dispatcher
                  .subscribe_to_workflow_events(request)
                  .await?
                  .into_inner();
              Ok(Box::pin(events) as EventStream)
          })
      }
  }

  /// Holds one subscription open, reopening it for as long as the engine
  /// keeps dropping it, until the engine hangs up, the consumer goes away, or
  /// a failure that reconnecting cannot fix.
  ///
  /// `first` is the connection [`open`] already made, so a subscription that
  /// was answered promptly is not opened twice.
  async fn run<C, Fut, S, B>(
      mut connect: C,
      first: Option<S>,
      chunks: mpsc::Sender<Result<StreamChunk>>,
      cancel: CancellationToken,
      mut backoff: B,
  ) where
      C: FnMut() -> Fut,
      Fut: Future<Output = std::result::Result<S, Status>>,
      S: Stream<Item = std::result::Result<WorkflowEvent, Status>> + Unpin,
      B: FnMut(u32) -> Duration,
  {
      // The backoff exponent and the run of unclassified failures. Both are
      // reset by a single delivered chunk: a stream that delivered output was
      // healthy, whatever it did afterwards.
      let mut attempt: u32 = 0;
      let mut consecutive_other: u32 = 0;
      let mut first = first;

      loop {
          let connected = match first.take() {
              Some(stream) => Ok(stream),
              None => {
                  tokio::select! {
                      () = cancel.cancelled() => return,
                      connected = connect() => connected,
                  }
              }
          };
          let outcome = match connected {
              Ok(events) => serve(events, &chunks, &cancel).await,
              // No difference, for what happens next, between "the stream
              // could not be opened" and "it closed immediately".
              Err(status) => Outcome::Ended {
                  status: Some(status),
                  received: false,
              },
          };
          let (status, received) = match outcome {
              // The consumer dropped the stream, or the engine hung up:
              // either way this subscription is over for good.
              Outcome::Done => return,
              Outcome::Ended { status, received } => (status, received),
          };
          if received {
              attempt = 0;
              consecutive_other = 0;
          }

          let give_up = match classify_stream_end(status.as_ref()) {
              // `Cancelled` is a clean stop for the worker's listener, which
              // shares `classify_stream_end`; here a cancelled subscription
              // the consumer still holds is just one more stream to reopen.
              StreamErrorClass::StopClean | StreamErrorClass::Transient => false,
              StreamErrorClass::Fatal => true,
              StreamErrorClass::Other => {
                  consecutive_other += 1;
                  consecutive_other >= STREAM_MAX_CONSECUTIVE_OTHER_FAILURES
              }
          };
          if give_up {
              let status =
                  status.unwrap_or_else(|| Status::unknown("the output stream ended"));
              tracing::warn!(
                  code = ?status.code(),
                  message = status.message(),
                  consecutive_other,
                  "giving up on a run's output stream",
              );
              // The last thing the consumer is told, so the failure is not
              // indistinguishable from a run that produced nothing.
              let _ = chunks.send(Err(Error::ResultStream(Box::new(status)))).await;
              return;
          }

          let delay = backoff(attempt);
          attempt = attempt.saturating_add(1);
          log_reconnect(attempt, consecutive_other, delay, status.as_ref());
          tokio::select! {
              () = cancel.cancelled() => return,
              () = tokio::time::sleep(delay) => {}
          }
      }
  }

  /// How one connection ended.
  enum Outcome {
      /// Nothing more will be delivered: the engine hung up, or the consumer
      /// went away.
      Done,
      /// The stream ended; `status` is `None` when it ended cleanly.
      Ended {
          status: Option<Status>,
          /// Whether this connection delivered at least one chunk.
          received: bool,
      },
  }

  /// Hands every chunk on `events` to the consumer until the stream ends, the
  /// engine hangs up, or the consumer goes away.
  async fn serve<S>(
      mut events: S,
      chunks: &mpsc::Sender<Result<StreamChunk>>,
      cancel: &CancellationToken,
  ) -> Outcome
  where
      S: Stream<Item = std::result::Result<WorkflowEvent, Status>> + Unpin,
  {
      use tokio_stream::StreamExt;

      let mut received = false;
      loop {
          let item = tokio::select! {
              () = cancel.cancelled() => return Outcome::Done,
              item = events.next() => item,
          };
          match item {
              Some(Ok(event)) => {
                  // The hang-up flag is read before the event is consumed,
                  // and acted on after it is delivered: the engine is allowed
                  // to put it on a chunk, and dropping that chunk would lose
                  // the last thing the run said.
                  let hangup = event.hangup;
                  if let Some(chunk) = chunk_of(event) {
                      received = true;
                      if chunks.send(Ok(chunk)).await.is_err() {
                          return Outcome::Done;
                      }
                  }
                  if hangup {
                      tracing::debug!("the engine hung up on a run's output stream");
                      return Outcome::Done;
                  }
              }
              Some(Err(status)) => {
                  return Outcome::Ended {
                      status: Some(status),
                      received,
                  };
              }
              None => {
                  return Outcome::Ended {
                      status: None,
                      received,
                  };
              }
          }
      }
  }

  /// The chunk in `event`, or `None` for an event that is not one.
  ///
  /// The filter is the event *type* alone, as the official Go SDK's is
  /// (`pkg/client/listener.go:422`): the same subscription carries a run's
  /// lifecycle events (STARTED, COMPLETED, …) and this is what tells them
  /// apart. `resource_type` is deliberately not looked at — the engine
  /// decides what it puts there, and a second condition could only ever make
  /// chunks disappear.
  fn chunk_of(event: WorkflowEvent) -> Option<StreamChunk> {
      if event.event_type != ResourceEventType::Stream as i32 {
          return None;
      }
      Some(StreamChunk {
          run_id: event.workflow_run_id,
          task_run_id: event.resource_id,
          index: event.event_index,
          payload: event.event_payload,
      })
  }

  /// Reconnecting is normal, so only the first attempt and every fifth one
  /// are worth a warning; the rest would drown a long outage in log lines.
  fn log_reconnect(attempt: u32, consecutive_other: u32, delay: Duration, status: Option<&Status>) {
      let code = status.map(Status::code);
      let message = status.map(Status::message).unwrap_or_default();
      if attempt == 1 || attempt.is_multiple_of(5) {
          tracing::warn!(
              attempt,
              consecutive_other,
              ?delay,
              ?code,
              message,
              "reconnecting to a run's output stream",
          );
      } else {
          tracing::debug!(
              attempt,
              consecutive_other,
              ?delay,
              ?code,
              message,
              "reconnecting to a run's output stream",
          );
      }
  }
  ```
  **`retry`는 `full_jitter`/`stream_backoff_cap`만 쓰므로** `use crate::{Client, retry};`의 `retry`가 미사용이면 지운다(clippy가 잡는다).

- [ ] **`src/client.rs`는 바꾸지 않는다.** `connecting`이 필요로 하는 `DispatcherClient<GrpcService>`는 이미 있는 `pub(crate) fn dispatcher_grpc(&self)`(`src/client.rs:195-197`)가 gzip 분기까지 마쳐서 준다. 새 접근자를 만들지 않는다. 확인:
  ```sh
  grep -rn "fn dispatcher_grpc" crates/hatchet-client/src/client.rs
  ```

- [ ] **모듈을 선언하고 재노출한다.** `src/runs/mod.rs`의 모듈 목록(`:19-27`)에 알파벳 순으로:
  ```rust
  pub(crate) mod stream;
  ```
  그리고 재노출:
  ```rust
  pub use stream::{OutputStream, StreamChunk};
  ```
  `src/lib.rs`의 `pub use runs::{…}` 목록에 `OutputStream`과 `StreamChunk`를 알파벳 순으로 더한다.

- [ ] **임시 진입점.** Task 4가 공개 표면을 만들기 전까지 테스트가 부를 것이 필요하다. `src/runs/client.rs`에 `RunsClient::stream`의 **최소판**을 먼저 넣는다(rustdoc은 Task 4에서 채운다):
  ```rust
      /// The output stream of the run called `run_id`.
      ///
      /// # Errors
      ///
      /// [`Error::InvalidArgument`] when `run_id` is blank, and
      /// [`Error::ResultStream`] when the engine refuses the subscription in
      /// a way reconnecting cannot fix.
      pub async fn stream(&self, run_id: &str) -> Result<crate::OutputStream> {
          if run_id.trim().is_empty() {
              return Err(Error::InvalidArgument(
                  "a run id must not be blank".to_string(),
              ));
          }
          crate::runs::stream::open(
              &self.client,
              hatchet_proto::root::SubscribeToWorkflowEventsRequest {
                  workflow_run_id: Some(run_id.to_string()),
                  additional_meta_key: None,
                  additional_meta_value: None,
              },
          )
          .await
      }
  ```

- [ ] 첫 테스트가 통과한다:
  ```sh
  cargo test -p hatchet-client --test output_stream --locked 2>&1 | tail -10
  ```

- [ ] **합격 기준 4·5의 테스트를 더한다**(`tests/output_stream.rs`):
  ```rust
  /// Criterion 4: everything that is not a STREAM event is dropped, whatever
  /// its resource type — and a STREAM event *is* a chunk whatever its
  /// resource type, which is the deliberate difference from the milestone's
  /// wording (a second condition could only make chunks disappear).
  #[tokio::test(start_paused = true)]
  async fn only_stream_events_become_chunks() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-9").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      for (resource, event) in [
          (ResourceType::StepRun, ResourceEventType::Started),
          (ResourceType::StepRun, ResourceEventType::Completed),
          (ResourceType::WorkflowRun, ResourceEventType::Completed),
          (ResourceType::WorkflowRun, ResourceEventType::Failed),
          (ResourceType::Unknown, ResourceEventType::Unknown),
      ] {
          engine.push_workflow_event(status_event("run-9", resource, event));
      }
      // A chunk whose resource type is the *workflow* run: still a chunk.
      let mut odd = chunk("run-9", "task-1", 0, "kept");
      odd.resource_type = ResourceType::WorkflowRun as i32;
      engine.push_workflow_event(odd);

      // The five events before it were dropped, so this is the first thing
      // the consumer sees.
      let chunk = next(&mut stream).await;
      assert_eq!(chunk.payload, "kept");
  }

  /// Criterion 5, first half: `hangup` ends the stream cleanly and nothing is
  /// resubscribed.
  #[tokio::test(start_paused = true)]
  async fn a_hangup_ends_the_stream_without_resubscribing() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-3").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      // The hang-up rides on a chunk, which the engine is allowed to do:
      // the chunk must still be delivered.
      let mut last = chunk("run-3", "task-1", 0, "bye");
      last.hangup = true;
      engine.push_workflow_event(last);

      assert_eq!(next(&mut stream).await.payload, "bye");
      assert!(
          tokio::time::timeout(NEVER, stream.next())
              .await
              .expect("timed out waiting for the end of the stream")
              .is_none(),
          "a hang-up ends the stream",
      );
      // The control: one subscribe call, ever. A resubscribe would be a
      // second one, and call counts never go down.
      assert_eq!(engine.calls_to("SubscribeToWorkflowEvents").len(), 1);
  }

  /// Criterion 5, second half: a plain drop is reconnected — and the SDK
  /// asks about the same run again.
  #[tokio::test(start_paused = true)]
  async fn a_dropped_stream_is_resubscribed() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-4").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      engine.push_workflow_event(chunk("run-4", "task-1", 0, "before"));
      assert_eq!(next(&mut stream).await.payload, "before");

      engine.disconnect_event_subscribers();

      // Counted rather than waited for as a subscriber count: a reconnect
      // takes the count 1 → 0 → 1 and an edge-triggered wait can step over
      // the 0.
      engine.wait_for_calls("SubscribeToWorkflowEvents", 2).await;
      engine.push_workflow_event(chunk("run-4", "task-1", 1, "after"));
      assert_eq!(next(&mut stream).await.payload, "after");

      let requests =
          engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
      assert_eq!(requests.len(), 2, "the run id goes out again on the new stream");
      assert!(
          requests
              .iter()
              .all(|request| request.workflow_run_id.as_deref() == Some("run-4")),
          "{requests:?}",
      );
  }

  /// A failure reconnecting cannot fix is the stream's last item, and then
  /// the stream ends. Silence would look exactly like a run with no output.
  #[tokio::test(start_paused = true)]
  async fn a_fatal_error_is_yielded_and_ends_the_stream() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-5").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      engine.disconnect_event_subscribers_with(Status::unauthenticated("token revoked"));

      let error = tokio::time::timeout(NEVER, stream.next())
          .await
          .expect("timed out waiting for the error")
          .expect("the stream ends with the error, not before it")
          .expect_err("an unauthenticated stream is an error");
      let Error::ResultStream(status) = error else {
          panic!("{error:?}")
      };
      assert_eq!(status.code(), Code::Unauthenticated);
      assert!(
          tokio::time::timeout(NEVER, stream.next())
              .await
              .expect("timed out waiting for the end of the stream")
              .is_none(),
      );
      assert_eq!(engine.calls_to("SubscribeToWorkflowEvents").len(), 1);
  }

  /// Dropping the stream cancels the subscription: the engine sees it close.
  #[tokio::test(start_paused = true)]
  async fn dropping_the_stream_closes_the_subscription() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let stream = client.runs().stream("run-6").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;

      drop(stream);

      engine.wait_for_event_subscribers(0).await;
      // And nothing reopened it.
      assert_eq!(engine.calls_to("SubscribeToWorkflowEvents").len(), 1);
  }

  /// A blank run id is refused before any call is made.
  #[tokio::test]
  async fn a_blank_run_id_is_refused_without_a_call() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let error = client.runs().stream("  ").await.expect_err("a blank id is refused");
      assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
      assert!(engine.calls_to("SubscribeToWorkflowEvents").is_empty());
  }
  ```
  **함정:** `wait_for_event_subscribers(0)`은 edge-triggered이지만 **여기서는 안전하다** — 다시 열리지 않으므로 1 → 0에서 멈춰 있다. 재연결을 기다릴 때만 호출 수를 센다.

- [ ] **루프의 단위 테스트를 `src/runs/stream.rs`에 더한다.** 목 서버를 거치지 않고 `open_with`에 스크립트된 스트림을 넘긴다 — 백오프가 **실제로 있는지**는 이렇게만 확인할 수 있다(`listener.rs:96-101`이 같은 이유를 적어 두었다). 헬퍼의 모양은 `listener.rs`의 `mod tests`(`:602-760`)와 같고, `connect`가 인자를 받지 않는 것만 다르다:
  ```rust
  #[cfg(test)]
  mod tests {
      use super::*;
      use std::collections::VecDeque;
      use std::sync::atomic::{AtomicUsize, Ordering};
      use std::sync::{Arc, Mutex};
      use tokio::sync::mpsc;
      use tokio::time::Instant;
      use tokio_stream::wrappers::ReceiverStream;

      /// Nothing here may block for ever: a regression should fail the test
      /// rather than hang the suite. The clock is paused, so a wait that is
      /// going to be answered costs no real time.
      const NEVER: Duration = Duration::from_secs(10 * 60);

      type ScriptedStream = ReceiverStream<std::result::Result<WorkflowEvent, Status>>;
      type ScriptedSender = mpsc::Sender<std::result::Result<WorkflowEvent, Status>>;

      /// One scripted connection: a stream the test drives, or a failure to
      /// connect at all.
      enum Step {
          Stream(mpsc::Receiver<std::result::Result<WorkflowEvent, Status>>),
          Fail(Status),
      }

      /// A connection the test drives: the script's step, and the sender
      /// that feeds it. Dropping the sender ends that connection cleanly.
      fn connection() -> (ScriptedSender, Step) {
          let (tx, rx) = mpsc::channel(8);
          (tx, Step::Stream(rx))
      }

      /// A `connect` function driven by a script, which also records when
      /// each connection was opened. Once the script runs out it blocks for
      /// ever, so the loop sits waiting rather than spinning.
      #[derive(Clone)]
      struct Script {
          steps: Arc<Mutex<VecDeque<Step>>>,
          calls: Arc<AtomicUsize>,
          opened: mpsc::UnboundedSender<Instant>,
      }

      impl Script {
          fn new(steps: Vec<Step>) -> (Self, mpsc::UnboundedReceiver<Instant>) {
              let (opened, opens) = mpsc::unbounded_channel();
              (
                  Self {
                      steps: Arc::new(Mutex::new(steps.into())),
                      calls: Arc::new(AtomicUsize::new(0)),
                      opened,
                  },
                  opens,
              )
          }

          async fn connect(self) -> std::result::Result<ScriptedStream, Status> {
              self.calls.fetch_add(1, Ordering::SeqCst);
              let _ = self.opened.send(Instant::now());
              let step = self.steps.lock().unwrap().pop_front();
              match step {
                  Some(Step::Stream(events)) => Ok(ReceiverStream::new(events)),
                  Some(Step::Fail(status)) => Err(status),
                  None => std::future::pending().await,
              }
          }

          fn calls(&self) -> usize {
              self.calls.load(Ordering::SeqCst)
          }
      }

      /// An output stream over `steps`, whose reconnect delay is
      /// `backoff(attempt)` instead of the policy's jittered one.
      async fn opened(
          steps: Vec<Step>,
          backoff: impl FnMut(u32) -> Duration + Send + 'static,
      ) -> (OutputStream, Script, mpsc::UnboundedReceiver<Instant>) {
          let (script, opens) = Script::new(steps);
          let stream = open_with(
              {
                  let script = script.clone();
                  move || script.clone().connect()
              },
              backoff,
          )
          .await
          .expect("a scripted first connection is never fatal");
          (stream, script, opens)
      }

      fn chunk(index: i64, payload: &str) -> WorkflowEvent {
          WorkflowEvent {
              workflow_run_id: "run-1".to_string(),
              resource_id: "task-1".to_string(),
              event_type: ResourceEventType::Stream as i32,
              event_payload: payload.to_string(),
              event_index: Some(index),
              ..WorkflowEvent::default()
          }
      }

      /// When the next connection was opened, or a failed test rather than a
      /// hung one.
      async fn next_open(opens: &mut mpsc::UnboundedReceiver<Instant>) -> Instant {
          tokio::time::timeout(NEVER, opens.recv())
              .await
              .expect("timed out waiting for a connection")
              .expect("the loop dropped the recording channel")
      }

      /// The next item, or a failed test rather than a hung one.
      async fn next_item(stream: &mut OutputStream) -> Option<Result<StreamChunk>> {
          tokio::time::timeout(NEVER, stream.next())
              .await
              .expect("timed out waiting for the stream")
      }

      /// Under full jitter the real delay may be any length including zero,
      /// so only a fixed backoff can tell a reconnect delay that is there
      /// from one that was deleted.
      #[tokio::test(start_paused = true)]
      async fn a_reconnect_waits_for_the_backoff() {
          let (first, one) = connection();
          let (second, two) = connection();
          let (mut chunks, _script, mut opens) =
              opened(vec![one, two], |_| Duration::from_secs(7)).await;
          let opened_at = next_open(&mut opens).await;

          // A clean end of stream: worth reconnecting, after the backoff.
          drop(first);

          let reopened_at = next_open(&mut opens).await;
          assert!(
              reopened_at.duration_since(opened_at) >= Duration::from_secs(7),
              "reconnected after {:?}",
              reopened_at.duration_since(opened_at),
          );
          second
              .send(Ok(chunk(0, "after")))
              .await
              .expect("the second connection is open");
          let chunk = next_item(&mut chunks)
              .await
              .expect("a chunk")
              .expect("not an error");
          assert_eq!(chunk.payload, "after");
      }

      /// Ten unclassified failures in a row is the SDK's give-up rule
      /// (`STREAM_MAX_CONSECUTIVE_OTHER_FAILURES`), and giving up is told to
      /// the consumer rather than looking like a run with no output.
      #[tokio::test(start_paused = true)]
      async fn ten_unclassified_failures_in_a_row_give_up() {
          let (first, one) = connection();
          let mut steps = vec![one];
          steps.extend((0..10).map(|_| Step::Fail(Status::unknown("what?"))));
          let (mut chunks, script, _opens) = opened(steps, |_| Duration::ZERO).await;

          // A clean end is transient, so it does not count towards the ten.
          drop(first);

          let error = next_item(&mut chunks)
              .await
              .expect("the give-up is the last item")
              .expect_err("giving up is an error");
          assert!(matches!(error, Error::ResultStream(_)), "{error:?}");
          assert!(next_item(&mut chunks).await.is_none(), "and then it ends");
          assert_eq!(script.calls(), 11, "one good connection and ten failures");
      }

      /// A connection that delivered a chunk was healthy, whatever it did
      /// afterwards: the give-up counter starts again from it.
      #[tokio::test(start_paused = true)]
      async fn a_delivered_chunk_resets_the_give_up_counter() {
          let (first, one) = connection();
          let (middle, two) = connection();
          let (last, three) = connection();
          let mut steps = vec![one];
          steps.extend((0..9).map(|_| Step::Fail(Status::unknown("what?"))));
          steps.push(two);
          steps.extend((0..9).map(|_| Step::Fail(Status::unknown("what?"))));
          steps.push(three);
          let (mut chunks, script, _opens) = opened(steps, |_| Duration::ZERO).await;

          drop(first);
          middle
              .send(Ok(chunk(0, "healthy")))
              .await
              .expect("the middle connection is open");
          assert_eq!(
              next_item(&mut chunks)
                  .await
                  .expect("a chunk")
                  .expect("not an error")
                  .payload,
              "healthy",
          );
          drop(middle);

          // Nine more failures after that: still under the limit, so the
          // stream is alive and the last connection delivers.
          last.send(Ok(chunk(1, "still here")))
              .await
              .expect("the last connection is open");
          assert_eq!(
              next_item(&mut chunks)
                  .await
                  .expect("a chunk")
                  .expect("not an error")
                  .payload,
              "still here",
          );
          assert_eq!(script.calls(), 21);
      }
  }
  ```

- [ ] 검사하고 `git add -A`:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  ```

---
### Task 3: 순서 정리와 `Error::StreamGap` (합격 기준 2·3)

**왜:** `Context::put_stream`은 한 작업 실행의 조각에 **0부터 빈틈없이** 번호를 붙인다(`src/context.rs:575-578`). 그러므로 클라이언트가 보는 빈틈이나 뒤집힘은 **전송·엔진 쪽 사건**이고, 그것을 소비자에게 조용히 넘기면 "토큰 스트리밍"이 말없이 글자를 잃는다. 공식 SDK는 **셋 다 `event_index`를 쓰지 않으므로** 여기는 이 SDK가 혼자 결정하는 부분이고, 결정의 근거는 Task 0 결론 (a)·(b)다. 정리기는 **순수 함수**로 두어 소켓 없이 전부 시험한다.

**Files**
- modify: `crates/hatchet-client/src/runs/stream.rs`
- modify: `crates/hatchet-client/tests/output_stream.rs`

- [ ] **Task 0의 결론 (a)·(b)를 먼저 읽고 상수를 정한다.**
  - (b1) 뒤집힘도 중복도 없다 → `const REORDER_BUFFER: usize = 1;`
  - (b2) 뒤집힌다 → `const REORDER_BUFFER: usize = 64;` (관찰된 최대 어긋남 폭을 주석에 적는다)
  - (a2) v0.80.0에 인덱스가 없다 → **코드는 같다**(`None`은 정리에서 빠진다). rustdoc에 버전별 저하를 적는다.
  어느 쪽이든 **빈틈 감지와 중복 버리기는 남는다.**

- [ ] **먼저 실패하는 테스트.** `src/runs/stream.rs`의 `mod tests`에 정리기 단위 테스트를 먼저 쓴다(아직 `Reorder`이 없으므로 컴파일이 깨진다):
  ```rust
      /// The ordering state, and what one call to `accept` released.
      fn accepted(ordering: &mut Reorder, chunk: StreamChunk) -> Vec<Result<StreamChunk>> {
          let mut out = Vec::new();
          ordering.accept(chunk, &mut out);
          out
      }

      /// The payloads of the chunks in `items`, and a `"gap(expected..got)"`
      /// marker for each gap — so a test can assert on one flat sequence.
      fn shape(items: Vec<Result<StreamChunk>>) -> Vec<String> {
          items
              .into_iter()
              .map(|item| match item {
                  Ok(chunk) => chunk.payload,
                  Err(Error::StreamGap { expected, got, .. }) => format!("gap({expected}..{got})"),
                  Err(other) => format!("error({other})"),
              })
              .collect()
      }

      fn numbered(task: &str, index: i64) -> StreamChunk {
          StreamChunk {
              run_id: "run-1".to_string(),
              task_run_id: task.to_string(),
              index: Some(index),
              payload: format!("chunk-{index}"),
          }
      }

      #[test]
      fn chunks_that_arrive_in_order_pass_straight_through() {
          let mut ordering = Reorder::default();
          for n in 0..3 {
              assert_eq!(
                  shape(accepted(&mut ordering, numbered("task-1", n))),
                  [format!("chunk-{n}")],
              );
          }
      }

      /// Criterion 2, without a socket: 2, 0, 1 comes out 0, 1, 2.
      #[test]
      fn an_early_chunk_waits_for_the_ones_before_it() {
          let mut ordering = Reorder::default();
          // The first index seen is where the sequence starts, so this test
          // begins at 0 on purpose: 2 arriving first would simply *be* the
          // start (see `a_late_subscription_starts_where_it_joined`).
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 0))),
              ["chunk-0"],
          );
          assert!(shape(accepted(&mut ordering, numbered("task-1", 2))).is_empty());
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 1))),
              ["chunk-1", "chunk-2"],
          );
      }

      /// Criterion 3: a chunk that never comes does not block the stream for
      /// ever. Once more than `REORDER_BUFFER` chunks are waiting behind the
      /// hole, the hole is reported and what was held is released in order.
      #[test]
      fn a_hole_is_reported_once_the_buffer_is_over_full_and_the_rest_follows() {
          let mut ordering = Reorder::default();
          accepted(&mut ordering, numbered("task-1", 0));
          // Index 1 never arrives. Everything after it waits…
          let mut released = Vec::new();
          for n in 2..=(2 + REORDER_BUFFER as i64) {
              released.extend(shape(accepted(&mut ordering, numbered("task-1", n))));
          }
          // …until the buffer is over full, and then the gap is reported once
          // and the held chunks follow it in index order.
          let expected: Vec<String> = std::iter::once("gap(1..2)".to_string())
              .chain((2..=(2 + REORDER_BUFFER as i64)).map(|n| format!("chunk-{n}")))
              .collect();
          assert_eq!(released, expected);
          // And the sequence carries on from where the engine is.
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 3 + REORDER_BUFFER as i64))),
              [format!("chunk-{}", 3 + REORDER_BUFFER as i64)],
          );
      }

      /// A chunk that was already delivered is dropped rather than handed
      /// over twice — reconnecting can replay, and a duplicate is worse for a
      /// consumer than a reported gap.
      #[test]
      fn a_chunk_that_was_already_delivered_is_dropped() {
          let mut ordering = Reorder::default();
          accepted(&mut ordering, numbered("task-1", 0));
          accepted(&mut ordering, numbered("task-1", 1));
          assert!(shape(accepted(&mut ordering, numbered("task-1", 0))).is_empty());
          assert!(shape(accepted(&mut ordering, numbered("task-1", 1))).is_empty());
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 2))),
              ["chunk-2"],
          );
      }

      /// Indexes are per task run, so two tasks streaming at once do not
      /// hold each other up.
      #[test]
      fn each_task_run_has_its_own_sequence() {
          let mut ordering = Reorder::default();
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 0))),
              ["chunk-0"],
          );
          // Task two's 0 is not task one's 1, and does not wait for anything.
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-2", 0))),
              ["chunk-0"],
          );
          assert!(shape(accepted(&mut ordering, numbered("task-1", 2))).is_empty());
          // Task two is unaffected by task one's hole.
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-2", 1))),
              ["chunk-1"],
          );
      }

      /// An engine that does not fill `event_index` still delivers: those
      /// chunks go straight through, and they neither wait for nor disturb a
      /// sequence.
      #[test]
      fn a_chunk_without_an_index_goes_straight_through() {
          let mut ordering = Reorder::default();
          accepted(&mut ordering, numbered("task-1", 0));
          assert!(shape(accepted(&mut ordering, numbered("task-1", 2))).is_empty());
          let unnumbered = StreamChunk {
              index: None,
              payload: "no index".to_string(),
              ..numbered("task-1", 0)
          };
          assert_eq!(shape(accepted(&mut ordering, unnumbered)), ["no index"]);
          // The held chunk is still held, and 1 still completes it.
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 1))),
              ["chunk-1", "chunk-2"],
          );
      }

      /// A subscription opened after the run started joins at whatever index
      /// it first sees. Reporting everything before that as a gap would make
      /// the ordinary case — subscribe after trigger — look broken.
      #[test]
      fn a_late_subscription_starts_where_it_joined() {
          let mut ordering = Reorder::default();
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 40))),
              ["chunk-40"],
          );
          assert_eq!(
              shape(accepted(&mut ordering, numbered("task-1", 41))),
              ["chunk-41"],
          );
      }

      /// The end of the stream releases what is still held, gap and all:
      /// chunks that did arrive are not thrown away because one did not.
      #[test]
      fn flushing_releases_what_is_held_and_reports_the_hole() {
          let mut ordering = Reorder::default();
          accepted(&mut ordering, numbered("task-1", 0));
          accepted(&mut ordering, numbered("task-1", 2));
          let mut out = Vec::new();
          ordering.flush(&mut out);
          assert_eq!(shape(out), ["gap(1..2)", "chunk-2"]);
          // Flushing twice releases nothing more.
          let mut out = Vec::new();
          ordering.flush(&mut out);
          assert!(out.is_empty());
      }
  ```
  `mod tests`의 import에 `use std::collections::BTreeMap;`은 필요 없고, `Error`는 이미 `super::*`로 들어온다.
  ```sh
  cargo test -p hatchet-client --lib runs::stream --locked 2>&1 | tail -20   # 컴파일 실패로 빨강
  ```

- [ ] **`Reorder`을 `src/runs/stream.rs`에 더한다**(`chunk_of` 아래):
  ```rust
  /// How many chunks of one task run are held back while an earlier one is
  /// missing.
  ///
  /// Measured rather than guessed: see the P5 plan's Task 0 conclusion (b).
  /// Holding chunks costs latency and memory, so the buffer is only as deep
  /// as the engine was observed to need — and the gap report below is what
  /// makes a shallow buffer safe, because a hole is then *said* rather than
  /// waited out.
  const REORDER_BUFFER: usize = 1;

  /// One task run's chunk sequence.
  struct Sequence {
      /// The index to deliver next.
      next: i64,
      /// Chunks that arrived before their turn, by index.
      held: BTreeMap<i64, StreamChunk>,
  }

  /// Puts the chunks of one subscription back into `event_index` order, per
  /// task run.
  ///
  /// It lives across reconnects on purpose: a new subscription may replay
  /// chunks this one has already delivered, and remembering where each task
  /// run got to is what turns those into duplicates to drop rather than
  /// output to hand over twice.
  ///
  /// Three rules, and the reasons they are not the obvious ones:
  ///
  /// * **The first index seen starts the sequence.** A subscription opened
  ///   after the run started has not "lost" the chunks before it — it was
  ///   never there for them — and reporting them as a gap would make the
  ///   ordinary case look broken.
  /// * **An index at or below the last one delivered is dropped.** Handing a
  ///   consumer the same chunk twice is worse than telling it one is missing.
  /// * **A hole is waited out only so far.** Past [`REORDER_BUFFER`] chunks
  ///   behind it, the hole is reported once as
  ///   [`Error::StreamGap`](crate::Error::StreamGap) and what was held is
  ///   released in index order. Nothing waits for ever.
  #[derive(Default)]
  struct Reorder {
      tasks: HashMap<String, Sequence>,
  }

  impl Reorder {
      /// Takes one chunk and appends whatever is now ready, in order, to
      /// `out`.
      fn accept(&mut self, chunk: StreamChunk, out: &mut Vec<Result<StreamChunk>>) {
          let Some(index) = chunk.index else {
              // Nothing to order it by, and nothing it can be ordered
              // against: an engine that does not fill `event_index` gets
              // arrival order, which is what it gave us.
              out.push(Ok(chunk));
              return;
          };
          let task_run_id = chunk.task_run_id.clone();
          let sequence = self.tasks.entry(task_run_id).or_insert(Sequence {
              next: index,
              held: BTreeMap::new(),
          });
          if index < sequence.next {
              tracing::debug!(
                  task_run_id = %chunk.task_run_id,
                  index,
                  expected = sequence.next,
                  "dropping a chunk of a run's output stream that was already delivered",
              );
              return;
          }
          if index == sequence.next {
              out.push(Ok(chunk));
              sequence.next += 1;
              // Whatever was waiting behind it can go now.
              while let Some(next) = sequence.held.remove(&sequence.next) {
                  out.push(Ok(next));
                  sequence.next += 1;
              }
              return;
          }
          let task_run_id = chunk.task_run_id.clone();
          sequence.held.insert(index, chunk);
          if sequence.held.len() > REORDER_BUFFER {
              release(&task_run_id, sequence, out);
          }
      }

      /// Appends everything still held, in index order, to `out` — what the
      /// end of a subscription releases.
      fn flush(&mut self, out: &mut Vec<Result<StreamChunk>>) {
          for (task_run_id, sequence) in &mut self.tasks {
              release(task_run_id, sequence, out);
          }
      }
  }

  /// Reports the hole in `sequence` once and releases everything held behind
  /// it, in index order.
  fn release(task_run_id: &str, sequence: &mut Sequence, out: &mut Vec<Result<StreamChunk>>) {
      let Some(&first) = sequence.held.keys().next() else {
          return;
      };
      if first > sequence.next {
          tracing::warn!(
              task_run_id,
              expected = sequence.next,
              got = first,
              "a run's output stream skipped chunks",
          );
          out.push(Err(Error::StreamGap {
              task_run_id: task_run_id.to_string(),
              expected: sequence.next,
              got: first,
          }));
      }
      // `BTreeMap` iterates in key order, which is index order.
      for (index, chunk) in std::mem::take(&mut sequence.held) {
          sequence.next = index + 1;
          out.push(Ok(chunk));
      }
  }
  ```
  import에 `use std::collections::{BTreeMap, HashMap};`를 더한다.

- [ ] **`serve`가 정리기를 지나가게 한다.** `run`이 `Reorder`을 소유해 **재연결을 넘어 살아 있게** 하고, `serve`에 `&mut`로 넘긴다:
  ```rust
  // `run`의 앞쪽, `let mut attempt` 옆:
      // Kept across reconnects: a new subscription may replay chunks the old
      // one delivered, and this is what remembers them.
      let mut ordering = Reorder::default();
  ```
  ```rust
  // `run`의 연결 루프: serve 호출과 give-up 분기
          let outcome = match connected {
              Ok(events) => serve(events, &chunks, &cancel, &mut ordering).await,
              Err(status) => Outcome::Ended { status: Some(status), received: false },
          };
  ```
  ```rust
  // give-up 직전: 들고 있던 것을 먼저 내보낸다. 포기했다고 이미 받은 조각을
  // 버릴 이유는 없다.
          if give_up {
              let mut out = Vec::new();
              ordering.flush(&mut out);
              for item in out {
                  if chunks.send(item).await.is_err() {
                      return;
                  }
              }
              let status = status.unwrap_or_else(|| Status::unknown("the output stream ended"));
              // …(기존 warn! + send(Err(ResultStream)) + return)
          }
  ```
  `serve`를 고친다:
  ```rust
  async fn serve<S>(
      mut events: S,
      chunks: &mpsc::Sender<Result<StreamChunk>>,
      cancel: &CancellationToken,
      ordering: &mut Reorder,
  ) -> Outcome
  where
      S: Stream<Item = std::result::Result<WorkflowEvent, Status>> + Unpin,
  {
      use tokio_stream::StreamExt;

      let mut received = false;
      // Reused rather than allocated per event: the ordinary chunk releases
      // exactly one item.
      let mut ready: Vec<Result<StreamChunk>> = Vec::new();
      loop {
          let item = tokio::select! {
              () = cancel.cancelled() => return Outcome::Done,
              item = events.next() => item,
          };
          match item {
              Some(Ok(event)) => {
                  let hangup = event.hangup;
                  ready.clear();
                  if let Some(chunk) = chunk_of(event) {
                      ordering.accept(chunk, &mut ready);
                  }
                  if hangup {
                      // Everything held goes out before the stream ends —
                      // the hang-up is the last chance to release it.
                      ordering.flush(&mut ready);
                  }
                  for item in ready.drain(..) {
                      received |= item.is_ok();
                      if chunks.send(item).await.is_err() {
                          return Outcome::Done;
                      }
                  }
                  if hangup {
                      tracing::debug!("the engine hung up on a run's output stream");
                      return Outcome::Done;
                  }
              }
              Some(Err(status)) => return Outcome::Ended { status: Some(status), received },
              None => return Outcome::Ended { status: None, received },
          }
      }
  }
  ```
  **`received`의 뜻이 바뀌지 않게 주의한다**: 재연결 백오프와 give-up 카운터를 되돌리는 것은 "이 연결이 조각을 하나라도 **내보냈다**"는 사실이다 — 빈틈 오류는 그 증거가 아니므로 `item.is_ok()`만 센다.

- [ ] 단위 테스트가 통과한다:
  ```sh
  cargo test -p hatchet-client --lib runs::stream --locked 2>&1 | tail -10
  ```

- [ ] **합격 기준 2·3의 목 서버 테스트를 더한다**(`tests/output_stream.rs`). 여기서는 `REORDER_BUFFER`가 보이지 않으므로(크레이트 내부 상수) **버퍼가 1이든 64든 통과하도록** 넉넉히 밀어 넣는다:
  ```rust
  /// Criterion 2: pushed 2, 0, 1 — delivered 0, 1, 2.
  #[tokio::test(start_paused = true)]
  async fn chunks_that_arrive_out_of_order_are_put_back_in_order() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-8").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      // 0 first, so the sequence starts where the run did; then 2 before 1.
      engine.push_workflow_event(chunk("run-8", "task-1", 0, "chunk-0"));
      assert_eq!(next(&mut stream).await.payload, "chunk-0");
      engine.push_workflow_event(chunk("run-8", "task-1", 2, "chunk-2"));
      engine.push_workflow_event(chunk("run-8", "task-1", 1, "chunk-1"));

      assert_eq!(next(&mut stream).await.payload, "chunk-1");
      assert_eq!(next(&mut stream).await.payload, "chunk-2");
  }

  /// Criterion 3: a chunk that never arrives does not block the stream. The
  /// hole is reported once, and what was waiting behind it follows.
  ///
  /// The reorder buffer's depth is a crate constant this test cannot see, so
  /// it pushes far more than any depth the SDK would choose: what is pinned
  /// here is "the stream never stalls", not the exact depth.
  #[tokio::test(start_paused = true)]
  async fn a_chunk_that_never_arrives_does_not_stall_the_stream() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-10").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      engine.push_workflow_event(chunk("run-10", "task-1", 0, "chunk-0"));
      assert_eq!(next(&mut stream).await.payload, "chunk-0");
      // Index 1 is never pushed.
      for n in 2..200 {
          engine.push_workflow_event(chunk("run-10", "task-1", n, &format!("chunk-{n}")));
      }

      let gap = tokio::time::timeout(NEVER, stream.next())
          .await
          .expect("timed out waiting for the gap")
          .expect("the stream is still going")
          .expect_err("a skipped chunk is reported as an error");
      let Error::StreamGap { task_run_id, expected, got } = gap else {
          panic!("{gap:?}")
      };
      assert_eq!(task_run_id, "task-1");
      assert_eq!((expected, got), (1, 2));
      // And the held chunks follow, in order, starting at the one that was
      // waiting.
      assert_eq!(next(&mut stream).await.payload, "chunk-2");
      assert_eq!(next(&mut stream).await.payload, "chunk-3");
  }

  /// A chunk delivered once is not delivered again when the subscription is
  /// reopened — which is what a reconnect can make the engine do.
  #[tokio::test(start_paused = true)]
  async fn a_replayed_chunk_is_not_delivered_twice() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client.runs().stream("run-11").await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      engine.push_workflow_event(chunk("run-11", "task-1", 0, "chunk-0"));
      assert_eq!(next(&mut stream).await.payload, "chunk-0");

      engine.disconnect_event_subscribers();
      engine.wait_for_calls("SubscribeToWorkflowEvents", 2).await;
      // The new subscription starts from the beginning, as an engine that
      // replays would.
      engine.push_workflow_event(chunk("run-11", "task-1", 0, "chunk-0"));
      engine.push_workflow_event(chunk("run-11", "task-1", 1, "chunk-1"));

      // The replayed 0 is dropped; the next thing the consumer sees is 1.
      assert_eq!(next(&mut stream).await.payload, "chunk-1");
  }
  ```
  **`pin_paused_clock`이 필요한 이유:** 가짜 시계가 재연결 백오프를 한 번에 뛰어넘으면 목 엔진의 실제 소켓 왕복이 따라오지 못한다(`hatchet-testkit`의 머리말 `:17-18`).

- [ ] 검사하고 `git add -A`:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  ```

---
### Task 4: 공개 표면 넷과 경쟁 없는 패턴

**왜:** 여기까지는 `RunsClient::stream`의 최소판 하나로 테스트를 돌렸다. 사용자가 실제로 잡는 손잡이는 넷이고(핸들 둘, 클라이언트 둘), **그중 하나만이 경쟁 없이 쓸 수 있다** — 실행 id는 트리거하기 전에는 존재하지 않으므로, 트리거 전에 열 수 있는 구독은 **메타데이터 구독뿐**이다. 그 사실을 rustdoc이 숨기지 않고 **권장 패턴으로 앞세우는 것**이 이 태스크의 값이다(밀레스톤 `:441`이 요구한 것).

**Files**
- modify: `crates/hatchet-client/src/runs/client.rs`
- modify: `crates/hatchet-client/src/runs/mod.rs`
- modify: `crates/hatchet-client/src/context.rs`
- modify: `crates/hatchet-client/tests/output_stream.rs`

- [ ] **Task 0의 결론 (c)·(d)를 먼저 읽는다.**
  - (d1) 메타데이터 구독이 된다 → 아래 rustdoc의 권장 패턴을 그대로 쓴다.
  - (d2)·(d3) 안 된다 → **API는 그대로 만들되** rustdoc의 첫 문단을 관찰로 바꾼다: "이 SDK가 시험한 엔진(v0.107.0·v0.80.0)에서는 이 구독이 조각을 받지 못했다(구독은 열렸다 / 거부됐다). 공식 Python SDK도 같은 것을 적어 두었다(`run_event_listener.py:271`). 실행 id로 구독하라." 권장 패턴 문단은 `RunsClient::stream`의 "무엇을 잃는가"로 옮긴다.
  - (c3) 트리거 직후 구독이 앞 조각을 놓쳤다/놓치지 않았다 → `stream`의 "경쟁" 문단에 **관찰한 그대로** 적는다.

- [ ] **먼저 실패하는 테스트**(`tests/output_stream.rs`):
  ```rust
  /// A metadata subscription goes out as the metadata pair and nothing else
  /// — the two ways of subscribing are exclusive on the wire.
  #[tokio::test(start_paused = true)]
  async fn a_metadata_subscription_asks_by_the_pair() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      let mut stream = client
          .runs()
          .stream_by_metadata("job", "alpha")
          .await
          .expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      // The mock does not route, so what proves the SDK asked the right
      // thing is the recorded request — and chunks from two runs arriving on
      // one subscription is what this call is for.
      engine.push_workflow_event(chunk("run-a", "task-a", 0, "from a"));
      engine.push_workflow_event(chunk("run-b", "task-b", 0, "from b"));

      let first = next(&mut stream).await;
      let second = next(&mut stream).await;
      assert_eq!(
          [first.run_id.as_str(), second.run_id.as_str()],
          ["run-a", "run-b"],
      );
      assert_eq!(first.payload, "from a");
      assert_eq!(second.payload, "from b");

      let requests =
          engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
      assert_eq!(requests.len(), 1);
      assert_eq!(requests[0].workflow_run_id, None);
      assert_eq!(requests[0].additional_meta_key.as_deref(), Some("job"));
      assert_eq!(requests[0].additional_meta_value.as_deref(), Some("alpha"));
  }

  /// A blank key or value is refused before any call: the engine would have
  /// to decide what an empty half of the pair means, and a subscription that
  /// silently matches everything (or nothing) is the worst answer.
  #[tokio::test]
  async fn a_blank_metadata_key_or_value_is_refused_without_a_call() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      for (key, value) in [("", "alpha"), ("job", " "), ("  ", "")] {
          let error = client
              .runs()
              .stream_by_metadata(key, value)
              .await
              .expect_err("a blank half of the pair is refused");
          assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
      }
      assert!(engine.calls_to("SubscribeToWorkflowEvents").is_empty());
  }

  /// A handle streams its own run: the id the SDK subscribes to is the one
  /// the handle names, and nothing else.
  #[tokio::test(start_paused = true)]
  async fn a_handle_streams_the_run_it_names() {
      let _pin = pin_paused_clock();
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let task = hatchet_client::TaskBuilder::<(), ()>::new("emit")
          .handler(|_ctx, _input| async { Ok(()) });

      let run = task
          .run_no_wait(&client, &(), hatchet_client::RunOpts::default())
          .await
          .expect("the trigger succeeds");
      let mut stream = run.stream().await.expect("the subscription opens");
      engine.wait_for_event_subscribers(1).await;
      engine.push_workflow_event(chunk(run.id(), "task-1", 0, "from the handle"));

      assert_eq!(next(&mut stream).await.payload, "from the handle");
      let requests =
          engine.requests_to::<SubscribeToWorkflowEventsRequest>("SubscribeToWorkflowEvents");
      assert_eq!(requests.len(), 1);
      assert_eq!(requests[0].workflow_run_id.as_deref(), Some(run.id()));
  }
  ```
  ```sh
  cargo test -p hatchet-client --test output_stream --locked 2>&1 | tail -20   # 컴파일 실패로 빨강
  ```

- [ ] **`RunsClient::stream`의 rustdoc을 채우고 `stream_by_metadata`를 더한다**(`src/runs/client.rs`, `details` 뒤). Task 2가 넣은 최소판을 이것으로 **대체**한다:
  ```rust
      /// The output stream of the run called `run_id`: the chunks its
      /// handlers publish with
      /// [`Context::put_stream`](crate::Context::put_stream), in order.
      ///
      /// Chunks are not replayed, so a subscription only ever sees what is
      /// published after the engine registers it. Opening one needs a run id,
      /// and a run id only exists once the run has been triggered — so this
      /// call cannot be made before the run starts, and a handler that
      /// publishes immediately may be a chunk or two ahead by the time the
      /// subscription is in place. When that matters, subscribe by metadata
      /// *before* triggering: see
      /// [`stream_by_metadata`](RunsClient::stream_by_metadata).
      ///
      /// The stream ends when the engine hangs up, when it fails in a way
      /// reconnecting cannot fix (the failure is the last item), or when it
      /// is dropped. Anything else — a dropped connection, a restarting
      /// engine — is resubscribed under the SDK's stream backoff, and chunks
      /// already delivered are not delivered again.
      ///
      /// ```no_run
      /// # async fn example(client: hatchet_client::Client) -> hatchet_client::Result<()> {
      /// # let run_id = "d627fab0-385f-4eb4-98f9-59a783bc8631";
      /// let mut chunks = client.runs().stream(run_id).await?;
      /// while let Some(chunk) = chunks.next().await {
      ///     print!("{}", chunk?.payload);
      /// }
      /// # Ok(())
      /// # }
      /// ```
      ///
      /// # Errors
      ///
      /// [`Error::InvalidArgument`] when `run_id` is blank — checked before
      /// any call — and [`Error::ResultStream`] when the engine refuses the
      /// subscription in a way reconnecting cannot fix (a rejected token,
      /// most of all). A failure that is worth retrying is not reported
      /// here: the stream is handed back and retries in the background.
      pub async fn stream(&self, run_id: &str) -> Result<OutputStream> {
          if run_id.trim().is_empty() {
              return Err(Error::InvalidArgument(
                  "a run id must not be blank".to_string(),
              ));
          }
          stream::open(
              &self.client,
              SubscribeToWorkflowEventsRequest {
                  workflow_run_id: Some(run_id.to_string()),
                  additional_meta_key: None,
                  additional_meta_value: None,
              },
          )
          .await
      }

      /// The output streams of every run whose additional metadata has
      /// `key` set to `value`, on one subscription.
      ///
      /// This is the race-free way to read a run's output, because it does
      /// not need a run id: open the subscription, *then* trigger, and
      /// nothing can be published before the engine knows you are listening.
      /// [`StreamChunk::run_id`](crate::StreamChunk::run_id) is what tells
      /// the runs apart.
      ///
      /// ```no_run
      /// # use hatchet_client::{Client, RunOpts, TaskBuilder};
      /// # async fn example(client: Client) -> hatchet_client::Result<()> {
      /// # let summarise = TaskBuilder::<String, ()>::new("summarise")
      /// #     .handler(|_ctx, _input| async { Ok(()) });
      /// // A tag only this call will use, so the subscription matches this
      /// // run and no other.
      /// let tag = uuid_of_your_choosing();
      ///
      /// // Listening first is the whole point: chunks are not replayed.
      /// let mut chunks = client.runs().stream_by_metadata("job", &tag).await?;
      /// let run = summarise
      ///     .run_no_wait(
      ///         &client,
      ///         &"the document".to_string(),
      ///         RunOpts::default().metadata("job", tag.as_str()),
      ///     )
      ///     .await?;
      ///
      /// while let Some(chunk) = chunks.next().await {
      ///     let chunk = chunk?;
      ///     if chunk.run_id == run.id() {
      ///         print!("{}", chunk.payload);
      ///     }
      /// }
      /// # Ok(())
      /// # }
      /// # fn uuid_of_your_choosing() -> String { "3f2a…".to_string() }
      /// ```
      ///
      /// `value` is matched as text against the run's metadata value, so a
      /// metadata value that is not a string (a number, an object) has no
      /// text form to give here.
      ///
      /// Nothing ends this stream on its own: it covers runs that have not
      /// been triggered yet, so there is no point at which the engine can
      /// say there will be no more. Drop it when you are done — and keep a
      /// time limit of your own around a wait for a chunk that may never
      /// come.
      ///
      /// # Errors
      ///
      /// [`Error::InvalidArgument`] when `key` or `value` is blank, and
      /// [`Error::ResultStream`] as for [`stream`](RunsClient::stream).
      pub async fn stream_by_metadata(&self, key: &str, value: &str) -> Result<OutputStream> {
          if key.trim().is_empty() || value.trim().is_empty() {
              return Err(Error::InvalidArgument(format!(
                  "a metadata subscription needs both halves of the pair; got key {key:?} and \
                   value {value:?}"
              )));
          }
          stream::open(
              &self.client,
              SubscribeToWorkflowEventsRequest {
                  workflow_run_id: None,
                  additional_meta_key: Some(key.to_string()),
                  additional_meta_value: Some(value.to_string()),
              },
          )
          .await
      }
  ```
  import을 더한다: `use hatchet_proto::root::SubscribeToWorkflowEventsRequest;`, `use crate::runs::stream::{self, OutputStream};`.
  **`':'`는 거부하지 않는다**(「Corrections」 8번) — 결론 (d4)가 깨진다고 말하면 그때만 `key.contains(':')` 검사를 더하고, 근거를 주석에 적는다(`filter.rs:216`이 본보기).

- [ ] **핸들 둘에 `stream()`을 더한다**(`src/runs/mod.rs`). `RunHandle`의 `cancel`(`:378` 부근) 뒤, `WorkflowRunHandle`의 `cancel` 뒤:
  ```rust
      /// The output stream of this run: the chunks its handler publishes
      /// with [`Context::put_stream`](crate::Context::put_stream).
      ///
      /// Exactly [`RunsClient::stream`] for this run's id, which documents
      /// what a subscription opened after the trigger can miss and what
      /// ends the stream.
      ///
      /// ```no_run
      /// # use hatchet_client::{Client, RunOpts, TaskBuilder};
      /// # async fn example(client: &Client) -> hatchet_client::Result<()> {
      /// # let task = TaskBuilder::<(), u32>::new("count")
      /// #     .handler(|_ctx, _input| async { Ok(1) });
      /// let run = task.run_no_wait(client, &(), RunOpts::default()).await?;
      /// let mut chunks = run.stream().await?;
      /// while let Some(chunk) = chunks.next().await {
      ///     println!("{}", chunk?.payload);
      /// }
      /// // The output is separate from the result: this still waits for it.
      /// let count = run.result().await?;
      /// # let _ = count;
      /// # Ok(())
      /// # }
      /// ```
      ///
      /// # Errors
      ///
      /// Those of [`RunsClient::stream`].
      pub async fn stream(&self) -> Result<OutputStream> {
          self.client.runs().stream(&self.run_id).await
      }
  ```
  `WorkflowRunHandle` 쪽은 첫 문단을 "…the chunks **its tasks** publish"로, 예제를 `workflow.run_no_wait(..)`로 바꾸고 **작업마다 시퀀스가 따로 있다**는 한 줄을 더한다:
  ```rust
      /// A workflow run has one chunk sequence per task, so
      /// [`StreamChunk::task_run_id`](crate::StreamChunk::task_run_id) is
      /// what tells two tasks' outputs apart when they stream at once.
  ```
  `src/runs/mod.rs`의 import에 `use crate::runs::stream::OutputStream;`(또는 재노출된 `crate::OutputStream`)을 더한다.

- [ ] **`Context::put_stream`의 rustdoc에 읽는 쪽을 잇는다**(`src/context.rs:555-567`). 문단 하나를 더한다:
  ```rust
      /// The other end is [`RunsClient::stream`](crate::RunsClient::stream)
      /// (or [`RunHandle::stream`](crate::RunHandle::stream)), which puts the
      /// chunks back in this order for the reader. Chunks are not stored:
      /// only a subscription that is already open when a chunk is published
      /// receives it.
  ```
  Task 0 결론 (h3)이 "비-UTF-8이 손실 변환된다"면 한 문단 더:
  ```rust
      /// A chunk goes out as bytes and comes back as text — the wire types
      /// differ on the two sides — so bytes that are not UTF-8 arrive
      /// <결론 (h3)이 관찰한 대로>. Send text unless you have measured
      /// otherwise.
  ```

- [ ] 테스트가 통과한다. rustdoc 예제도 컴파일된다:
  ```sh
  cargo test -p hatchet-client --test output_stream --locked 2>&1 | tail -10
  cargo test -p hatchet-client --doc --locked 2>&1 | tail -10
  ```

- [ ] 검사하고 `git add -A`:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings 2>&1 | tail -5
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  ```

---

### Task 5: 통합 테스트 — 합격 기준 6·7과 경쟁 패턴 (**Docker 필요**)

**왜:** 목 서버는 "SDK가 무엇을 보내고 받은 것을 어떻게 다루는가"만 고정한다. **핸들러가 올린 조각이 정말 트리거 쪽에 도착하는가, 100개가 다 오는가, 두 버전이 같은가**는 실제 엔진에서만 알 수 있다. 밀레스톤의 기준 6은 **두 버전 모두**, 기준 7은 v0.107.0이다(`:429-430`).

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/output_stream.rs`
- modify: `crates/hatchet-integration-tests/tests/engine.rs`

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(알파벳 순서, `lifecycle` 뒤):
  ```rust
  #[path = "engine/output_stream.rs"]
  mod output_stream;
  ```

- [ ] **기준 6의 테스트.** `crates/hatchet-integration-tests/tests/engine/output_stream.rs`를 만든다:
  ```rust
  //! Reading a run's output stream against a real engine (P5 criteria 6 and
  //! 7).
  //!
  //! How these tests avoid guessing:
  //!
  //! - what the handler published is reported through an mpsc channel of the
  //!   test's own, never inferred from timing;
  //! - every per-run fact is paired with the run id that produced it;
  //! - every negative claim sits beside a control that must have been
  //!   observable in the same window;
  //! - every await is bounded by `harness::within`/`within_for`;
  //! - what is asserted about *order* is only what Task 0 measured the
  //!   engine to guarantee — see the comments on each assertion.

  use std::time::Duration;

  use hatchet_client::{Context, RunOpts, StreamChunk, TaskBuilder, TaskError};
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Job {
      label: String,
      chunks: usize,
  }

  #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
  struct Done {
      pushed: usize,
  }

  /// How long the whole hundred-chunk exchange is given. Far past the
  /// five-second floor for anything time-sensitive, and past the dozen
  /// seconds v0.80.0 can take to place a run's first task.
  const STREAM_BUDGET: Duration = Duration::from_secs(90);

  /// How long the handler waits before its first chunk, so the subscription
  /// opened after the trigger is comfortably in place. This is the margin
  /// Task 0 conclusion (c) measured; it is not a guess.
  const WARM_UP: Duration = Duration::from_secs(5);

  /// The task these tests trigger: it waits, then publishes `chunks`
  /// numbered chunks as fast as it can.
  fn emitter(published: mpsc::UnboundedSender<(String, String)>) -> hatchet_client::Task<Job, Done> {
      TaskBuilder::<Job, Done>::new("emit")
          .execution_timeout(Duration::from_secs(120))
          .handler(move |ctx: Context, input: Job| {
              let published = published.clone();
              async move {
                  tokio::time::sleep(WARM_UP).await;
                  for n in 0..input.chunks {
                      ctx.put_stream(format!("{}-{n}", input.label))
                          .await
                          .map_err(|error| TaskError::new(error.to_string()))?;
                  }
                  // The run id is not knowable here, but the task run id is
                  // — and that is what a chunk carries.
                  let _ = published.send((input.label.clone(), ctx.task_run_id().to_string()));
                  Ok(Done {
                      pushed: input.chunks,
                  })
              }
          })
  }

  /// Criterion 6: a handler publishes a hundred chunks and the trigger side
  /// receives all hundred.
  ///
  /// Order is asserted **only as far as Task 0 measured it**: the payload
  /// carries its own number, so the test can state what it got either way,
  /// and the engine's own guarantee decides which assertion is fair. See the
  /// comment on the order assertion below.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn a_hundred_chunks_all_reach_the_trigger_side() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("stream-hundred");
      let client = engine.client(&namespace);
      let (published, mut publishes) = mpsc::unbounded_channel::<(String, String)>();
      let emit = emitter(published);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(2)
              .register(&emit)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let run = harness::within(
          "triggering the run",
          emit.run_no_wait(
              &client,
              &Job {
                  label: "chunk".to_string(),
                  chunks: 100,
              },
              RunOpts::default(),
          ),
      )
      .await
      .expect("the trigger succeeds");
      // Opened straight after the trigger; the handler's WARM_UP is what
      // makes that safe here (Task 0 conclusion (c)).
      let mut chunks = harness::within("opening the output stream", run.stream())
          .await
          .expect("the subscription opens");

      let mut received: Vec<StreamChunk> = Vec::new();
      while received.len() < 100 {
          let chunk = harness::within_for("the next chunk", STREAM_BUDGET, chunks.next())
              .await
              .expect("the stream ended before all hundred chunks arrived")
              .expect("a chunk rather than a stream error");
          received.push(chunk);
      }

      // Every chunk belongs to this run and to the task run the handler
      // reported — paired by id, not counted.
      let (_, task_run_id) = harness::within("the handler reporting", publishes.recv())
          .await
          .expect("the handler published");
      assert!(
          received
              .iter()
              .all(|chunk| chunk.run_id == run.id() && chunk.task_run_id == task_run_id),
          "chunks from somewhere else: {:?}",
          received
              .iter()
              .filter(|chunk| chunk.run_id != run.id())
              .collect::<Vec<_>>(),
      );

      // All hundred, whatever order they came in.
      let mut payloads: Vec<&str> = received.iter().map(|chunk| chunk.payload.as_str()).collect();
      payloads.sort_by_key(|payload| {
          payload
              .rsplit_once('-')
              .and_then(|(_, n)| n.parse::<usize>().ok())
              .expect("every payload carries its number")
      });
      let expected: Vec<String> = (0..100).map(|n| format!("chunk-{n}")).collect();
      assert_eq!(payloads, expected, "every chunk arrived exactly once");

      // And in order — the SDK reorders by `event_index`, so this holds
      // whatever the engine's own order was, as long as the engine sends the
      // index. Task 0 conclusion (a) says which versions do; on one that
      // does not, this assertion is replaced by the comment saying so.
      let in_arrival_order: Vec<&str> =
          received.iter().map(|chunk| chunk.payload.as_str()).collect();
      assert_eq!(in_arrival_order, expected, "delivered in index order");

      running.stop().await;
  }
  ```
  **(a2)인 경우**(v0.80.0에 인덱스가 없다): 마지막 단언을 버전으로 가른다 —
  ```rust
      if engine.version().starts_with("v0.107") {
          assert_eq!(in_arrival_order, expected, "delivered in index order");
      } else {
          // v0.80.0 does not send `event_index` (Task 0 conclusion (a2)), so
          // the SDK has nothing to order by and hands chunks over as they
          // arrive. Recorded rather than asserted, and documented in the
          // README.
          println!("v0.80.0 arrival order: {in_arrival_order:?}");
          assert!(received.iter().all(|chunk| chunk.index.is_none()));
      }
  ```

- [ ] **기준 7의 테스트와 경쟁 없는 패턴** — 같은 파일에 덧붙인다. Task 0 결론 (d)가 **어느 쪽이든** 이 테스트는 남고, 단언만 관찰대로 쓴다:
  ```rust
  /// Criterion 7 and the race-free pattern in one: the subscription is
  /// opened by metadata **before** anything is triggered, and two runs'
  /// chunks arrive on it, told apart by `run_id`.
  ///
  /// The control is the run-id subscription on one of the same runs: if the
  /// metadata subscription sees nothing while the control sees chunks, the
  /// difference is the engine's and not the runs'. Task 0 conclusion (d)
  /// says which of those this engine does, and the assertions below follow
  /// it.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn a_metadata_subscription_opened_before_the_trigger_sees_both_runs() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("stream-metadata");
      let client = engine.client(&namespace);
      let (published, mut publishes) = mpsc::unbounded_channel::<(String, String)>();
      let emit = emitter(published);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&emit)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // A tag no other test uses, so the subscription cannot match anything
      // this test did not trigger.
      let tag = namespace.clone();
      let mut chunks = harness::within(
          "opening the metadata subscription",
          client.runs().stream_by_metadata("job", &tag),
      )
      .await
      .expect("the subscription opens");

      let mut runs = Vec::new();
      for label in ["one", "two"] {
          let run = harness::within(
              "triggering a run",
              emit.run_no_wait(
                  &client,
                  &Job {
                      label: label.to_string(),
                      chunks: 3,
                  },
                  RunOpts::default().metadata("job", tag.as_str()),
              ),
          )
          .await
          .expect("the trigger succeeds");
          runs.push((label, run));
      }
      // The control: the same first run, subscribed to by id.
      let mut control = harness::within("opening the control subscription", runs[0].1.stream())
          .await
          .expect("the subscription opens");

      // Both handlers publish; the ids they report are how the chunks are
      // matched, rather than counted.
      let mut reported = Vec::new();
      while reported.len() < 2 {
          reported.push(
              harness::within_for("a handler publishing", STREAM_BUDGET, publishes.recv())
                  .await
                  .expect("the handler published"),
          );
      }

      // The control first: it proves the runs really produced output.
      let control_chunk = harness::within_for("a chunk on the control", STREAM_BUDGET, control.next())
          .await
          .expect("the control stream ended early")
          .expect("a chunk rather than a stream error");
      assert_eq!(control_chunk.run_id, runs[0].1.id());

      // Six chunks, three from each run — collected by run id.
      let mut by_run: std::collections::BTreeMap<String, Vec<String>> = Default::default();
      while by_run.values().map(Vec::len).sum::<usize>() < 6 {
          let chunk = harness::within_for("the next metadata chunk", STREAM_BUDGET, chunks.next())
              .await
              .expect("the metadata stream ended early")
              .expect("a chunk rather than a stream error");
          by_run.entry(chunk.run_id).or_default().push(chunk.payload);
      }
      for (label, run) in &runs {
          let mine = by_run
              .get(run.id())
              .unwrap_or_else(|| panic!("no chunks for the {label} run ({})", run.id()));
          assert_eq!(
              mine,
              &(0..3).map(|n| format!("{label}-{n}")).collect::<Vec<_>>(),
          );
      }

      running.stop().await;
  }
  ```
  **(d2)·(d3)인 경우**(메타데이터 구독이 조각을 주지 않는다): 테스트 이름을 `a_metadata_subscription_is_accepted_but_delivers_nothing_on_these_engines`로 바꾸고, 뒷부분을 **관찰을 고정하는 형태**로 바꾼다 — 대조군이 조각을 받는 동안 메타데이터 쪽은 **정해진 창(`STREAM_BUDGET`)에서 아무것도 받지 않는다**를 단언하고, 주석에 공식 Python의 같은 경고(`run_event_listener.py:271`)를 인용한다. (d3)이면 `stream_by_metadata`가 `Err`로 끝나는 것을 단언한다.

- [ ] **경쟁을 실제로 재는 테스트**(결론 (c3)을 회귀로 고정한다):
  ```rust
  /// What a subscription opened *after* the trigger misses, measured rather
  /// than assumed — and the pattern that does not miss it, side by side.
  ///
  /// The handler publishes its first chunk the moment it starts, so the
  /// window is real. Whichever way this comes out, it is what the rustdoc
  /// on `RunsClient::stream` says, and this test is what keeps the two
  /// together.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  #[ignore = "needs Docker"]
  async fn subscribing_before_the_trigger_is_the_way_not_to_miss_the_first_chunk() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("stream-race");
      let client = engine.client(&namespace);
      let (published, mut publishes) = mpsc::unbounded_channel::<(String, String)>();
      // No warm-up: this task publishes as it starts.
      let eager = TaskBuilder::<Job, Done>::new("eager")
          .execution_timeout(Duration::from_secs(120))
          .handler(move |ctx: Context, input: Job| {
              let published = published.clone();
              async move {
                  for n in 0..input.chunks {
                      ctx.put_stream(format!("{}-{n}", input.label))
                          .await
                          .map_err(|error| TaskError::new(error.to_string()))?;
                      tokio::time::sleep(Duration::from_secs(1)).await;
                  }
                  let _ = published.send((input.label.clone(), ctx.task_run_id().to_string()));
                  Ok(Done { pushed: input.chunks })
              }
          });

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(2)
              .register(&eager)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let tag = namespace.clone();
      // The race-free half: listening before there is anything to listen to.
      let mut early = harness::within(
          "opening the metadata subscription",
          client.runs().stream_by_metadata("job", &tag),
      )
      .await
      .expect("the subscription opens");

      let run = harness::within(
          "triggering the run",
          eager.run_no_wait(
              &client,
              &Job {
                  label: "eager".to_string(),
                  chunks: 6,
              },
              RunOpts::default().metadata("job", tag.as_str()),
          ),
      )
      .await
      .expect("the trigger succeeds");
      // The racy half: opened after the trigger, as `RunHandle::stream`
      // must be.
      let mut late = harness::within("opening the run subscription", run.stream())
          .await
          .expect("the subscription opens");

      let first_early = harness::within_for("the first chunk on the early stream", STREAM_BUDGET, early.next())
          .await
          .expect("the early stream ended early")
          .expect("a chunk rather than a stream error");
      let first_late = harness::within_for("the first chunk on the late stream", STREAM_BUDGET, late.next())
          .await
          .expect("the late stream ended early")
          .expect("a chunk rather than a stream error");
      println!(
          "early saw {:?} first, late saw {:?} first",
          first_early.payload, first_late.payload,
      );
      // The early subscription cannot have missed the first chunk: it was
      // open before the run existed.
      assert_eq!(first_early.payload, "eager-0");
      assert_eq!(first_early.run_id, run.id());
      // What the late one saw is recorded rather than asserted — it is the
      // engine's timing, and Task 0 conclusion (c3) is what the rustdoc
      // quotes. The one thing it must not do is invent a chunk.
      assert!(first_late.payload.starts_with("eager-"));

      let _ = harness::within_for("the handler finishing", STREAM_BUDGET, publishes.recv()).await;
      running.stop().await;
  }
  ```

- [ ] **두 버전에서 돌린다.** 오래 걸리므로 백그라운드로:
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored output_stream:: --test-threads=4 > /tmp/p5-it-107.log 2>&1' &
  sleep 90; tail -30 /tmp/p5-it-107.log
  bash -c 'HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked -- --ignored output_stream:: --test-threads=4 > /tmp/p5-it-80.log 2>&1' &
  sleep 90; tail -30 /tmp/p5-it-80.log
  ```
  기준 7이 v0.107.0 전용으로 판명되면(결론 (d)) v0.80.0에서는 **버전 게이트 대신 관찰 고정**이다 — 같은 테스트가 두 버전에서 각자의 관찰을 단언하거나, v0.80.0에서 건너뛰는 대신 "여기서도 같다"를 단언한다. **게이트 없는 버전 전용 테스트를 남기지 않는다**(공통 규칙 `:37-38`).

- [ ] **마지막으로 필터 없이 전체를 두 버전에서 한 번씩 돌린다**(다른 테스트를 깨지 않았는지):
  ```sh
  bash -c 'HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4 > /tmp/p5-all-107.log 2>&1' &
  # 몇 분마다 tail. 끝나면 v0.80.0도 같은 식으로.
  ```

- [ ] `git add -A`

---
### Task 6: 문서, 예제, Sacho, 이월, 밀레스톤 (합격 기준 8)

**왜:** 이 SDK에서 기능이 "있다"는 것은 **README의 표에 있고, rustdoc에 컴파일되는 예제가 있고, `examples/`에 실제로 돌려 본 예제가 있다**는 뜻이다. 그리고 P5는 로드맵의 한 줄(`README.md:186-187`)을 지우는 단계이므로, **그 줄을 지우는 것 자체가 산출물**이다.

**Files**
- modify: `crates/hatchet-client/src/lib.rs`
- create: `crates/hatchet-client/examples/output_stream.rs`
- modify: `crates/hatchet-client/examples/README.md`
- modify: `README.md`, `crates/hatchet-client/README.md`
- create: `changes.d/hatchet-client/*.md`
- modify: `docs/plans/carryover.md`, `docs/2026-09-22-hatchet-rs-post-mvp.md`

- [ ] **크레이트 문서.** `src/lib.rs:1-24`의 소개 문단에 한 문장을 더한다 — `put_stream`이 "반쪽"이던 것이 닫혔다는 것이 요지다:
  ```rust
  //! Also here: reading a run's output back — [`Client::runs`] subscribes to
  //! the chunks a handler publishes with [`Context::put_stream`], by run id
  //! ([`RunsClient::stream`]) or, to be sure of catching the first one, by a
  //! metadata pair opened before the trigger
  //! ([`RunsClient::stream_by_metadata`]); the chunks come back in order as
  //! [`StreamChunk`]s, with a skipped one reported rather than hidden
  //! ([`Error::StreamGap`]).
  ```
  같은 문단의 "Durable tasks are not implemented, and neither is the REST management API" 앞뒤를 읽고 **출력 스트림이 아직 없다는 식으로 읽히는 문구가 남아 있지 않은지** 확인한다.

- [ ] **README "Supported scope".** 두 행을 고친다(`README.md:174-175`):
  - Task context 행의 `put_stream` 뒤에 `(read back with Client::runs().stream)`를 넣는다.
  - Client 행 끝에 `; runs().stream/stream_by_metadata and RunHandle::stream/WorkflowRunHandle::stream to read a run's output chunks in order`를 더한다.

- [ ] **README "Not yet supported / roadmap"에서 항목을 지운다.** `README.md:186-187`의 두 줄을 **통째로 삭제**한다:
  ```
  - Subscribing to a run's output stream. `Context::put_stream` publishes
    chunks; nothing here reads them back.
  ```
  확인:
  ```sh
  grep -n "output stream" README.md crates/hatchet-client/README.md
  ```
  남는 로드맵은 durable·배치, REST, OTel, v0.80.0 미만 넷이다.

- [ ] **README "Differences from the official Go SDK".** 지금 **다섯**이다(`:196`의 "Five, recorded in …"). P5가 더하는 것은 **둘**이고, 둘 다 실제 차이다 — 머리 숫자를 **일곱**으로 고치고 항목을 더한다:
  ```markdown
  6. **A run's output stream is reordered, deduplicated and reconnected.**
     The official SDKs hand over `event_payload` in arrival order and nothing
     else: Go's `Stream` (`pkg/client/listener.go:402-430`) filters on the
     event type, drops the `event_index` the engine sends, does not
     reconnect, and ignores `hangup`; Python's listener reads `hangup` but
     also ignores the index. This SDK puts chunks back in `event_index`
     order per task run, drops a chunk it has already delivered, reports a
     chunk that never arrived as `Error::StreamGap` rather than hiding it,
     and resubscribes under the same stream backoff the rest of the SDK
     uses. Verified against real engines: <Task 0 결론 (a)·(b)를 한 문장으로>.
  7. **A chunk carries its ids.** `StreamChunk` has `run_id`, `task_run_id`
     and `index` beside the payload, where the official SDKs' stream
     callbacks receive the payload alone — without them a subscription that
     covers several runs (`stream_by_metadata`) cannot say which run said
     what.
  ```
  `AGENTS.md`의 "Wire behaviour follows design doc §5. Intentional differences from the Go SDK:" 목록에도 같은 두 가지를 한 절씩 더한다(그 문장이 README와 같은 목록을 가리킨다).

- [ ] **README "Known limitations"**에 Task 0이 밝힌 것 중 사용자가 알아야 할 것을 적는다. 최소한:
  - **구독은 지난 조각을 받지 못한다**(결론 (c3)·(f)) — 그래서 트리거 전에 메타데이터 구독을 여는 패턴이 권장이다.
  - **메타데이터 구독이 이 엔진들에서 되는지**(결론 (d)) — 되면 "두 버전에서 확인", 안 되면 관찰과 공식 Python의 같은 경고를 인용.
  - **`event_index`의 버전별 가용성**(결론 (a)) — v0.80.0에서 없으면 "그 엔진에서는 도착 순서이고 `index`가 `None`이다".
  - **`hangup`이 오는가**(결론 (e)) — 오지 않으면 "실행이 끝나도 스트림은 닫히지 않는다. 드롭하거나 시간 제한을 두라".
  - **payload의 크기·인코딩**(결론 (h)).
  `crates/hatchet-client/README.md`도 읽고 같은 항목이 있는 곳만 같은 식으로 고친다. **quick start 절은 `examples/standalone_task.rs`와 바이트 단위로 묶여 있으므로**(`xtask/src/package_files.rs`의 테스트) 그 예제를 고치지 않는 한 손대지 않는다.

- [ ] **예제 `examples/output_stream.rs`를 만든다.** 밀레스톤 기준 8(`:431`). 다른 예제들과 같은 모양이다 — 한 프로세스가 워커와 트리거 양쪽을 하고, 마지막에 한 줄을 찍고 끝난다. **경쟁 없는 패턴을 보여 주는 것이 이 예제의 요점**이다:
  ```rust
  //! Reading a run's output while it runs: the handler publishes progress
  //! with `Context::put_stream`, and the client side reads it back with
  //! `Client::runs().stream_by_metadata(..)`.
  //!
  //!     cargo run -p hatchet-client --example output_stream
  //!
  //! The subscription is opened **before** the run is triggered, and that is
  //! the point of the example. Chunks are not stored: the engine sends each
  //! one to whoever is subscribed at that moment, so a subscription opened
  //! after the trigger can miss the first chunks of a handler that starts
  //! publishing straight away. A run id does not exist until the run is
  //! triggered, so "subscribe first" is only possible by metadata — a tag
  //! this process puts on the run and subscribes to.
  //!
  //! Each chunk carries the run it belongs to (`run_id`), the task run that
  //! published it (`task_run_id`) and its place in that task's sequence
  //! (`index`), so one subscription can cover several runs and still say
  //! which said what.

  use std::time::Duration;

  use hatchet_client::{Client, Context, Error, RunOpts, TaskBuilder, TaskError};
  use serde::{Deserialize, Serialize};

  #[derive(Debug, Deserialize, Serialize)]
  struct Document {
      title: String,
      words: usize,
  }

  #[derive(Debug, Deserialize, Serialize)]
  struct Summary {
      words: usize,
  }

  #[tokio::main]
  async fn main() -> hatchet_client::Result<()> {
      tracing_subscriber::fmt::init();
      let client = Client::from_env()?;

      let summarise = TaskBuilder::<Document, Summary>::new("summarise").handler(
          |ctx: Context, input: Document| async move {
              for word in 0..input.words {
                  // Whatever the run has before it has an answer. A chunk
                  // that does not reach the engine is not worth failing the
                  // whole task over, so no `?`.
                  if let Err(error) = ctx.put_stream(format!("word {word} of {}", input.words)).await
                  {
                      tracing::warn!(%error, "a chunk was not published");
                  }
                  tokio::time::sleep(Duration::from_millis(300)).await;
              }
              Ok(Summary {
                  words: input.words,
              })
          },
      );

      let worker = client
          .worker("output-stream-example")
          .register(&summarise)
          .build()
          .await?;
      let shutdown = worker.shutdown_handle();
      let running = tokio::spawn(worker.run());

      // A tag this process invents, so the subscription matches this run and
      // nothing else on the tenant.
      let tag = format!("example-{}", std::process::id());

      // Subscribe first. Nothing can be published before the engine knows we
      // are here.
      let mut chunks = client.runs().stream_by_metadata("job", tag.as_str()).await?;

      let run = summarise
          .run_no_wait(
              &client,
              &Document {
                  title: "the report".to_string(),
                  words: 5,
              },
              RunOpts::default().metadata("job", tag.as_str()),
          )
          .await?;
      println!("started run {}", run.id());

      let mut seen = 0;
      while seen < 5 {
          // The stream covers runs that do not exist yet, so nothing ends it
          // on its own: the time limit is this caller's own.
          let chunk = tokio::time::timeout(Duration::from_secs(60), chunks.next())
              .await
              .expect("the run produced no chunk for a minute");
          match chunk {
              Some(Ok(chunk)) if chunk.run_id == run.id() => {
                  println!("  [{:?}] {}", chunk.index, chunk.payload);
                  seen += 1;
              }
              // Another run with the same tag; not ours to print.
              Some(Ok(_)) => {}
              // One chunk did not make it. The rest still will.
              Some(Err(Error::StreamGap { expected, got, .. })) => {
                  println!("  (missed chunks {expected}..{got})");
              }
              Some(Err(error)) => return Err(error),
              None => break,
          }
      }
      // Dropping the stream closes the subscription.
      drop(chunks);

      let summary = run.result().await?;
      shutdown.shutdown();
      running.await.expect("the worker task panicked")?;
      println!(
          "read {seen} chunk(s) of run {} while it worked; it summarised {} word(s)",
          run.id(),
          summary.words,
      );
      Ok(())
  }
  ```
  확인:
  ```sh
  cargo build -p hatchet-client --examples --locked 2>&1 | tail -5
  ```

- [ ] **예제를 실제로 돌린다**(v0.107.0). `examples/README.md`의 1–3절대로 엔진을 띄우고:
  ```sh
  HATCHET_CLIENT_TOKEN=… HATCHET_CLIENT_HOST_PORT=127.0.0.1:7077 HATCHET_CLIENT_TLS_STRATEGY=none \
    cargo run -p hatchet-client --example output_stream
  ```
  마지막 줄을 그대로 복사해 `examples/README.md`에 적는다. **돌려 보지 않은 "Expected final line"을 적지 않는다.**

- [ ] **`examples/README.md`를 고친다.** 머리말의 "These seven examples"를 **eight**으로 바꾸고, 4절에 한 블록을 더한다(다른 예제들과 같은 형식):
  ````markdown
  ```sh
  cargo run -p hatchet-client --example output_stream
  ```
  Expected final line (the run id is different every run):
  `read 5 chunk(s) of run <run id> while it worked; it summarised 5 word(s)`
  (the example subscribes by a metadata tag *before* triggering, which is the
  only way to be sure of catching the first chunk, then prints each chunk's
  index and payload as it arrives)
  ````
  실제 출력과 다르면 **실제 출력**을 적는다.

- [ ] **rustdoc 예제가 전부 컴파일된다.** `StreamChunk`·`OutputStream`·`OutputStream::next`·`RunsClient::stream`·`RunsClient::stream_by_metadata`·`RunHandle::stream`·`WorkflowRunHandle::stream`·`Error::StreamGap`에 예제가 하나씩 있다:
  ```sh
  cargo test -p hatchet-client --doc --locked 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  ```

- [ ] **`docs/plans/carryover.md`를 정리한다.** P5는 **닫는 이월 항목이 없다**(로드맵 18번을 닫는 것이고, 그것은 carryover가 아니라 밀레스톤의 대응표에 있다). 대신 Task 0이 밝힌 것 중 **뒤 단계가 다시 볼 것을 새 항목으로 더한다**(각 항목에 "P5 Task 0에서 관찰/미실측"을 붙인다). 후보:
  - 메타데이터 구독이 되는지(결론 (d)) — 안 되면 **새 엔진에서 다시 확인할 것**, 공식 Python의 경고와 함께.
  - `event_index`의 버전별 가용성과 값(결론 (a)).
  - 엔진이 순서를 뒤집는지·중복을 보내는지(결론 (b)) — `REORDER_BUFFER`를 그 관찰 위에 세웠다는 것과 함께.
  - `hangup`이 오는지, 그 뒤 서버가 닫는지(결론 (e)·(g)).
  - 이미 끝난 실행에 구독하면 무엇이 오는지(결론 (f)).
  - payload의 크기 상한과 비-UTF-8 처리(결론 (h)).
  - **재정렬 버퍼를 사용자가 조절할 근거가 생기면 `StreamOpts`를 만든다**(「Corrections」 11번) — 지금은 측정 위에 선 상수 하나다.
  - **P6(durable)이 같은 구독을 쓰는지 볼 것** — `V1Dispatcher`의 durable 스트림은 별개이지만, 진행 상황 보고가 이 스트림으로도 오는지는 P6에서 확인한다.

- [ ] **밀레스톤 문서를 갱신한다.** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 P5 절 제목을 P1–P4와 같은 형식으로 바꾸고(`## P5. 실행 출력 스트림 구독 — **완료 (YYYY-MM-DD)**`), 바로 아래에 같은 꼴의 인용 문단으로 **계획과 달라진 점**을 적는다(최소한: `StreamChunk`에 `run_id`가 붙은 것과 `index`가 `Option`인 것, 반환 타입이 이름 있는 `OutputStream`인 것, `stream*()`이 `async`이고 첫 연결을 제한 시간 안에서 기다리는 것, 필터가 `event_type` 하나인 것, 실행 id 구독도 재연결하는 것, `REORDER_BUFFER`를 측정으로 정한 것, 메타데이터 구독의 실제 동작, `event_index`의 버전별 가용성, 새 의존성이 없다는 것). `:6`의 상태 줄에도 "**P5 완료**"를 더한다. 대응표 18번 줄(`:905`)의 비고에 결과를 한 문장으로 더한다.

- [ ] **Sacho 조각.** 사용자에게 보이는 변화마다 하나씩. **깨는 변경은 없다** — `Error`에 변형이 하나 느는 것은 `#[non_exhaustive]` 덕분에 깨지 않는다는 점을 조각에 적는다:
  ```sh
  sacho add --section hatchet-client output-stream-subscription   # runs().stream / stream_by_metadata / 핸들 둘
  sacho add --section hatchet-client stream-chunk-ordering        # event_index 재정렬·중복 제거·StreamGap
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

## P5 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** 목 서버: 인덱스 0·1·2를 순서대로 꽂으면 그대로 나오고, 각 조각이 `run_id`·`task_run_id`·`index`·`payload`를 실어 온다. 구독 요청은 `workflow_run_id`만 채워 나간다(메타 쌍은 비어 있다) — `tests/output_stream.rs::chunks_arrive_in_order_with_their_ids_and_indexes`.
- [ ] **기준 2** 목 서버: 2·0·1 순서로 꽂아도 0·1·2로 나온다 — `chunks_that_arrive_out_of_order_are_put_back_in_order`, 그리고 정리기 단위 테스트 `an_early_chunk_waits_for_the_ones_before_it`.
- [ ] **기준 3** 목 서버: 빠진 조각이 스트림을 **영원히 막지 않는다** — 버퍼를 넘기면 `Error::StreamGap { task_run_id, expected, got }`이 **한 번** 나오고 들고 있던 조각이 인덱스 순으로 따라 나온다. 「Corrections」 18번대로 "0을 먼저 흘린 뒤 1을 건너뛴" 모양으로 쓰여 있다.
- [ ] **기준 4** 목 서버: `event_type`이 STREAM이 아닌 이벤트는 `resource_type`이 무엇이든 전부 걸러지고, `resource_type=WORKFLOW_RUN`인 STREAM 이벤트는 **통과한다**(「Corrections」 5·12번의 의도적 차이이고 그 이유가 코드 주석에 있다).
- [ ] **기준 5** 목 서버: `hangup=true` 뒤에 스트림이 정상 종료하고 **재구독하지 않는다**(구독 호출 수가 1로 남는다). 그냥 끊기면 재구독하고 **같은 실행 id가 다시 나간다**. Fatal이면 오류가 **스트림의 마지막 항목**으로 나오고 끝난다. 스트림을 드롭하면 구독이 닫힌다.
- [ ] **기준 6** 통합(**v0.80.0·v0.107.0 둘 다**): 핸들러가 100조각을 올리고 트리거 쪽이 **100개 전부**를 받는다. 순서 단언은 결론 (a)가 인덱스를 준다고 말한 버전에서만 걸려 있고, 주지 않는 버전에서는 **그 사실이 테스트 주석·README·rustdoc에 적혀 있다**(기능 저하의 문서화 — 밀레스톤 `:429`가 요구한 것).
- [ ] **기준 7** 통합(**v0.107.0**): `stream_by_metadata("job", tag)`를 **트리거 전에** 열고 실행 둘을 띄우면 두 실행의 조각이 모두 오고 `run_id`로 갈린다. 대조군(같은 실행의 실행 id 구독)이 같은 창에서 조각을 받는다. 결론 (d2)·(d3)이면 **그 관찰을 고정하는 테스트**가 대신 있고, rustdoc·README·밀레스톤 완료 문단이 같은 말을 한다. v0.80.0에서도 게이트 없이 같은 테스트가 돌거나, 버전별 관찰이 단언돼 있다(**게이트 없는 버전 전용 테스트를 남기지 않는다**).
- [ ] **기준 8** `examples/output_stream.rs`가 있고 **실제로 돌려 본 마지막 줄**이 `examples/README.md`에 적혀 있으며, 그 예제가 **경쟁 없는 패턴**(구독 먼저, 트리거 나중)을 보여 준다. `cargo build -p hatchet-client --examples --locked` 통과.
- [ ] **경쟁 패턴** 통합 테스트가 "트리거 전에 연 구독은 첫 조각을 놓치지 않는다"를 단언하고, 트리거 뒤에 연 구독이 무엇을 보는지는 **관찰로 기록**돼 있다.
- [ ] **함정 확인** 새 의존성이 없다(`git diff`에 `Cargo.toml`·`Cargo.lock` 변경이 없다). `OutputStream`이 `futures_core::Stream`을 구현하고(=`tokio_stream::Stream`), `'static`·`Send`·`Unpin`이다. 스파이크 파일과 `tests/engine.rs`의 그 모듈 선언이 지워졌다. README 로드맵에서 "Subscribing to a run's output stream" 두 줄이 **사라졌다**(`grep -n "output stream" README.md`).
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] 두 버전의 통합 테스트 전체가 통과: `HATCHET_LITE_VERSION=v0.107.0 …`와 `HATCHET_LITE_VERSION=v0.80.0 … -- --ignored --test-threads=4`.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked` 경고 없음.
- [ ] Sacho: 조각 둘이 있고 깨는 변경이 없다는 것이 적혀 있다. `sacho check` 통과.
- [ ] Task 0 결과 절의 표가 **두 버전 모두** 채워져 있고, `미실측`으로 남은 칸은 carryover에 이유와 함께 올라가 있다.
- [ ] 구현자가 커밋하지 않았다(`git log`의 HEAD가 `d42254d` 그대로이고, 변경은 인덱스/작업 트리에만 있다).
