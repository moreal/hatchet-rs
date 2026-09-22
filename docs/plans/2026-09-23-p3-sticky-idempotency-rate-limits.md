# P3 sticky · 멱등성 · 속도 제한 식 · `PutRateLimit` · gzip 끄기 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 등록 와이어에서 MVP·P1·P2가 남겨 둔 마지막 필드들을 채운다 — 워크플로의 `sticky`(필드 10), `idempotency`(필드 15), 작업의 동적 `rate_limits`(`key_expr`/`units_expr`/`limit_values_expr`/`duration`) — 그리고 그 셋이 만들어 내는 **클라이언트 쪽 표면**을 함께 만든다: 하위 실행을 부모와 같은 워커에 붙이는 `RunOpts::sticky()`/`desired_worker_id`, 멱등성 충돌을 알아보는 오류 변형(`AlreadyExists` + `google.rpc.Status` details 디코딩), 테넌트 속도 제한 상한을 올리는 `client.rate_limits().put(..)`(v0 `WorkflowService/PutRateLimit`), 그리고 연결 옵션 `ClientBuilder::gzip(bool)` + 새 환경변수. 여기까지 하면 `CreateWorkflowVersionRequest`와 `CreateTaskOpts`에서 durable·batch·`input_json_schema`·`default_filters`를 뺀 모든 필드를 쓴다.

**Architecture:** 새 스트림은 없고, 새 RPC는 하나(`PutRateLimit`)다.
- 선언 쪽은 전부 `crates/hatchet-client/src/declare/`다. `sticky`와 `idempotency`는 **워크플로 수준** 필드이므로 `WorkflowOptions`(`declare/task.rs:51-71`)에 얹힌다 — `Workflow::sticky`/`Workflow::idempotency`가 직접 쓰고, `TaskBuilder::sticky`/`TaskBuilder::idempotency`는 단독 작업의 암시적 워크플로용으로 같은 자리에 쓴다(기존 `on_events`·`default_priority`와 똑같은 "standalone-only option" 취급을 그대로 물려받는다). `RateLimit`은 `declare/options.rs`의 기존 구조체를 **필드 추가**로 넓히고 새 생성자 `dynamic`을 단다.
- 검증은 기존 한 곳(`WorkflowDef::validate`, `declare/workflow.rs:396-539`)에 규칙을 더한다. 전부 `Error::InvalidDeclaration`이고 패닉이 없다.
- 트리거 쪽은 `src/trigger.rs`의 `RunOpts`에 `sticky`/`desired_worker_id`가 붙고, `ParentRef`가 **현재 워커 id를 함께 들고 간다**(Python이 `desired_worker_id = (explicit or worker_id) if sticky`로 계산하는 자리를 그대로 옮긴 것이다 — `sdks/python/hatchet_sdk/clients/admin.py:388-390`).
- 멱등성 충돌은 **새 I/O가 아니라 기존 트리거 경로의 오류 후처리**다. `tonic::Status::details()`(= `grpc-status-details-bin` 트레일러의 `google.rpc.Status`)를 디코딩해 `v1.IdempotencyCollisionError`/`v1.BulkTriggerIdempotencyCollisionError`를 꺼낸다. 트리거 호출 지점 세 곳(`context.rs`의 `trigger_child`, `runs/mod.rs`, `runs/bulk.rs`)이 같은 변환 함수를 거친다.
- `RateLimitsClient`는 `EventsClient`(`src/events.rs:36-105`)를 그대로 본뜬 얇은 래퍼다: `Client`를 들고, `retry::unary` + `retry::timed`로 한 번 부른다.
- gzip은 **연결이 아니라 생성된 클라이언트의 옵션**이다. 지금 `send_compressed`/`accept_compressed`를 부르는 곳은 `src/client.rs`의 네 곳(`:202-206`, `:210-214`, `:218-222`, `:249-253`)뿐이고, 전부 `ClientConfig`를 읽을 수 있거나(메서드) 인자로 받으면 된다(자유 함수 `dispatcher_grpc`).

**Tech Stack:** **기존 의존성만.** `google.rpc.Status`를 디코딩할 작은 prost 메시지 하나가 필요한데, `prost-derive` 0.14는 **`#[prost_path = "..."]` 속성**을 지원하므로(`prost-derive-0.14.3/src/lib.rs:548-573`, 기본값은 `::prost`) `#[prost_path = "::hatchet_proto::prost"]`로 재노출 경로를 가리킬 수 있다 — **새 의존성 없이** 파생된다. 그것이 컴파일되지 않으면(그때만) `hatchet-client`의 `[dependencies]`에 `prost.workspace = true` 한 줄을 더한다(워크스페이스 의존성에 이미 있고 `hatchet-proto`를 통해 이미 트리에 있으므로 새로 빌드되는 크레이트는 없다). `prost_types::Any`는 `hatchet_proto::prost_types`로 이미 닿고, `runs/bulk.rs:11`이 이미 `use hatchet_proto::prost;`로 같은 길을 쓴다. **`tonic-types`는 쓰지 않는다**(설계 §3.1의 예고와 다른 선택 — 「Corrections」 8번 참조). 새 크레이트는 없다.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」과 「P3」(`:198-288`). 설계 §5. 이월: `docs/plans/carryover.md`의 `## MVP 이후` 중 **gzip 끄기 옵션** 항목(`:10`).

**Baseline:** 브랜치 `p2-conditions`의 작업 트리(P2 완료, 인덱스에 스테이지된 상태). P2가 만든 `Condition`/`ConditionSet`/`Gates`, `task_opts(namespace, workflow_wire_name, task)`, `Context::was_skipped`, `WorkflowResult::was_skipped`를 전제로 한다.

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃과 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`git describe --tags` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이다. **이 절의 사실은 전부 직접 읽어 확인한 것이다 — 밀레스톤 문서의 인용을 그대로 옮긴 것이 아니다.**

**proto — v1 (`api-contracts/v1/workflows.proto`, 이 저장소의 사본과 같은 줄 번호)**
- `enum StickyStrategy { SOFT = 0; HARD = 1; }` — `:71-74`.
- `enum RateLimitDuration { SECOND=0; MINUTE=1; HOUR=2; DAY=3; WEEK=4; MONTH=5; YEAR=6; }` — `:76-84`.
- `CreateWorkflowVersionRequest`: `optional StickyStrategy sticky = 10`(`:109`), `optional IdempotencyConfig idempotency = 15`(`:115`). 그 사이의 필드는 `default_priority=11`, `concurrency_arr=12`, `default_filters=13`, `input_json_schema=14`(`:110-113`) — 13·14는 P3 범위 밖이다.
- `enum IdempotencyMethod { TTL = 0; STATUS = 1; }` — `:118-121`.
- `IdempotencyConfig { string expression = 1; int64 ttl_ms = 2; optional IdempotencyMethod method = 3; }` — `:123-127`. `ttl_ms` 주석: "if the method is `STATUS`, this is a \"fallback\" - the longest the key can live before it's evicted"(`:125`). **`expression`과 `ttl_ms`는 optional이 아니다** — 보내지 않으면 `""`/`0`이 간다.
- `IdempotencyCollisionError { string existing_run_external_id = 1; string colliding_run_external_id = 2; }` — `:129-132`.
- `BulkTriggerIdempotencyCollisionError { repeated string successful_workflow_run_external_ids = 1; repeated IdempotencyCollisionError collisions = 2; }` — `:134-137`.
- `CreateTaskRateLimit { string key = 1; optional int32 units = 2; optional string key_expr = 3; optional string units_expr = 4; optional string limit_values_expr = 5; optional RateLimitDuration duration = 6; }` — `:200-207`. **`key`는 optional이 아니다**(항상 나간다, 비면 `""`).
- `CreateTaskOpts.rate_limits` = 필드 7(`:188`). MVP는 `key`+`units`만 채운다.

**proto — 하위 실행(`api-contracts/v1/shared/trigger.proto`)**
- `TriggerWorkflowRequest.desired_worker_id` = **필드 8**, `optional string`, 주석 "(optional) desired worker id for the workflow run, **requires the workflow definition to have a sticky strategy**" — `:66-70`. `TriggerWorkflowRequest`에 멱등성 키 필드는 **없다**(`:43-77` 전체 확인).

**proto — v0(`api-contracts/workflows/workflows.proto`)**
- `rpc PutRateLimit(PutRateLimitRequest) returns (PutRateLimitResponse)` on `WorkflowService` — `:14`.
- `PutRateLimitRequest { string key = 1; int32 limit = 2; RateLimitDuration duration = 3; }` — `:182-190`; 주석은 `key`가 "the global key", `limit`이 "the max limit for the rate limit (per unit of time)". 응답은 빈 메시지 `PutRateLimitResponse` — `:193`.
- v0에도 `enum RateLimitDuration`(`:172-180`)과 `enum StickyStrategy`(`:21`)가 따로 있다. `hatchet-proto`는 둘 다 생성해 두었다(`root::RateLimitDuration`과 `v1::RateLimitDuration`은 **다른 타입**이다 — `PutRateLimit`에는 `root::RateLimitDuration`을 써야 한다).

**Go SDK — sticky**
- `StickyStrategy`는 `types.StickyStrategy`의 별칭, 값은 `StickyStrategySoft`/`StickyStrategyHard` — `sdks/go/workflow.go:106-114`.
- 워크플로 옵션 `WithWorkflowStickyStrategy(stickyStrategy)` — `sdks/go/workflow.go:330-335`; `workflowConfig.stickyStrategy`(`:256`)가 `CreateOpts.StickyStrategy`로(`:383`), 거기서 `req.Sticky = &stickyStrategy`로 간다 — `sdks/go/internal/declaration.go:797-800`. **작업 수준 sticky 옵션은 없다**(sticky는 워크플로 필드다).
- 하위 실행: `runOpts.Sticky *bool`(`sdks/go/workflow.go:127`), 옵션은 `WithRunSticky(sticky bool)`(`:148-152`). `Sticky`는 `SpawnWorkflowOpts.Sticky`로 전달되고(`:1030-1038`), 거기서 **현재 워커 id가 채워진다**: `pkg/worker/context.go:717-725` —
  ```go
  if opts.Sticky != nil {
      if _, exists := h.w.worker.registered_workflows[workflowName]; !exists {
          return nil, fmt.Errorf("cannot run with sticky: workflow %s is not registered on this worker", workflowName)
      }
      desiredWorker = h.w.id
  }
  ```
  그리고 `ChildWorkflowOpts.DesiredWorkerId`(`pkg/client/admin.go:35, 62`)로 `desired_worker_id`에 들어간다. **같은 가드가 `pkg/worker/context.go:788-794`(durable 경로)에도 있다.** → 하위 워크플로가 이 워커에 등록돼 있지 않으면 **Go는 엔진에 묻지 않고 즉시 오류**다.

**Go SDK — 멱등성**
- `IdempotencyConfig { Expression string; TTL time.Duration; Method IdempotencyMethod }`, 주석 "runs triggered with the same computed key return an IdempotencyCollisionError instead of creating a new run" — `sdks/go/workflow.go:231-246`. `IdempotencyMethodTTL`/`IdempotencyMethodStatus` — `:219-228`.
- 옵션 `WithWorkflowIdempotency(config)` — `:337-341`. 매핑 — `sdks/go/internal/declaration.go:802-812`: method는 기본 `TTL`, `Method == IdempotencyMethodStatus`일 때만 `STATUS`; `TtlMs: w.Idempotency.TTL.Milliseconds()`. **method를 언제나 채운다**(기본값도 명시적으로 보낸다).
- 예제: `sdks/go/examples/idempotency/worker.go` — `Expression: "input.id", TTL: time.Minute`(TTL 방식), `Expression: "input.id", Method: IdempotencyMethodStatus, TTL: 10*time.Second`(STATUS 방식). **CEL 루트는 `input`**이다.
- 충돌 오류: 트리거가 gRPC `AlreadyExists`로 실패하고, details에서 `*v1contracts.IdempotencyCollisionError`를 찾으면 `IdempotencyViolationErr{ExistingRunExternalId}`로, 못 찾으면 `DedupeViolationErr`로 떨어진다 — `pkg/client/admin.go:477-491`(top-level), `:640-654`(하위 실행), `:209-230`(`parseBulkTriggerErr`, `AlreadyExists`가 아니면 일반 오류). v1 표면에서 `IdempotencyCollisionError`/`BulkTriggerIdempotencyCollisionError`로 다시 감싼다 — `sdks/go/errors.go:76-115`, `sdks/go/workflow.go:1044-1052`(단건), `:1109-1128`(대량). **대량은 `SuccessfulRunExternalIds`와 `Collisions`를 함께 준다.**
- e2e가 고정한 동작 — `sdks/go/e2e/idempotency_test.go`: 같은 키로 두 번 트리거하면 두 번째가 `IsIdempotencyCollisionError`이고 `ExistingRunExternalId == ref1.RunId`(`:148-153`), 실행 목록에는 **한 건만** 남는다(`:165-167`). TTL 2초짜리로 1.5초·2.5초·3.5초 간격을 주면 3건이 생긴다(`:170-210`). **이벤트 트리거도 멱등성을 탄다**: 이벤트 두 개를 밀어도 실행은 하나(`:213-266`) — 그리고 그때는 **오류가 올라올 곳이 없다**(이벤트 push 자체는 성공한다). 대량 트리거는 `BulkTriggerIdempotencyCollisionError{SuccessfulRunExternalIds: 1, Collisions: 1}`(`:282-295`).

**Go SDK — 속도 제한**
- `RateLimit = types.RateLimit`, `RateLimitDuration = types.RateLimitDuration`, 값은 `Second`…`Year` — `sdks/go/workflow.go:89-104`. 작업 옵션 `WithRateLimits(rateLimits ...*RateLimit)` — `:512-516`.
- 구조체 — `pkg/client/types/file.go:165-172`: `Key string`, `KeyExpr *string`, `Units *int`, `UnitsExpr *string`, `LimitValueExpr *string`, `Duration *RateLimitDuration`.
- 매핑 — `sdks/go/internal/task/task.go:149-186`: 네 문자열은 **그대로** 옮기고(`Key`, `KeyExpr`, `UnitsExpr`, `LimitValuesExpr`), `Units`/`Duration`은 설정됐을 때만 채운다. `Duration`의 알 수 없는 값은 `MINUTE`로 떨어진다(`:178-179`).
- **Go는 속도 제한 조합을 전혀 검증하지 않는다.** 저장소 전체에서 `KeyExpr`/`UnitsExpr`/`LimitValuesExpr`가 나오는 곳은 위 매핑과 v0 YAML 경로(`pkg/worker/workflow.go:552-554`, `pkg/client/admin.go:885-887`)뿐이고, 어느 쪽에도 `if` 하나 없다. → **검증의 근거는 Python이다**(아래).
- `sdks/go/features/ratelimits.go`는 REST `RateLimitList`만 부른다 — gRPC `PutRateLimit`을 Go v1 표면은 노출하지 않는다.

**Go SDK — gzip**
- `pkg/client/client.go:16`: `_ "google.golang.org/grpc/encoding/gzip" // Register gzip compression codec` — **코덱은 언제나 등록된다**(= 받는 쪽은 언제나 gzip을 받아들인다).
- `pkg/client/client.go:352-358`: `if !opts.disableGzipCompression { grpcOpts = append(grpcOpts, grpc.WithDefaultCallOptions(grpc.UseCompressor("gzip"))) }` — 끄는 것은 **보내는 쪽뿐**이다. v1 클라이언트도 같다 — `pkg/client/v1/grpc-client.go:13`(blank import), `:131-136`.
- 설정 필드는 `ClientConfig.DisableGzipCompression`(`pkg/client/client.go:153`, `:315`), v1 옵션은 `WithDisableGzipCompression(disable bool)`(`pkg/client/v1/grpc-client.go:63`), 로더는 설정 파일에서만 읽는다(`pkg/client/loader/loader.go:154`). **환경변수는 없다** — `grep -rn "DISABLE_GZIP\|disable_gzip\|HATCHET_CLIENT_DISABLE" .`이 Go/Python/TS 어디서도 환경변수 이름을 내놓지 않는다.

**Python SDK**
- sticky: 워크플로/작업 선언의 `sticky: StickyStrategy | None`(`sdks/python/hatchet_sdk/hatchet.py:329, 353, 376, 455, …`), 값은 `StickyStrategy(str, Enum)` — `types/sticky.py:4`.
- 하위 실행: `TriggerWorkflowOptions`에 **`desired_worker_id: str | None`과 `sticky: bool = False`가 둘 다 있다** — `types/trigger.py:20-27`. 계산은 `clients/admin.py:388-390`:
  ```python
  desired_worker_id = (options.desired_worker_id or worker_id) if options.sticky else None
  ```
  → **`sticky`가 꺼져 있으면 명시한 `desired_worker_id`도 버린다.** Go와 달리 "이 워커에 등록됐는가" 가드는 없다.
- 멱등성: `types/idempotency.py` — **두 개의 타입**으로 나눠 놓았다. `TTLBasedIdempotencyConfig{key_expression, ttl}` → `method=TTL`, `StatusBasedIdempotencyConfig{key_expression, fallback_ttl}` → `method=STATUS`. 둘 다 `ttl_ms`를 **반드시** 채우고 `method`를 **언제나** 보낸다. "ttl 없는 STATUS"를 만들 수 없는 모양이다.
- 속도 제한: `types/rate_limit.py`. `RateLimit{static_key, dynamic_key, units: str|int = 1, limit: int|str|None, duration = MINUTE}`. 검증(`:60-73`):
  - `dynamic_key`와 `static_key`를 **둘 다** 주면 `ValueError("Cannot have both static key and dynamic key set")`,
  - `dynamic_key`인데 `limit`이 없으면 `ValueError("CEL based keys requires limit to be set")`,
  - `limit is None`이면 `-1`로 채운다.
  `to_proto`(`:75-92`)는 `key = static_key or dynamic_key`(**동적일 때 `key`에도 식을 넣는다**), `units`는 int일 때만, `units_expr`는 str일 때만, `limit_values_expr = str(limit)`(= 정적이면 `"-1"`), `duration`은 언제나. **Go와 정적 속도 제한의 와이어가 다르다**(Go는 `limit_values_expr`와 `duration`을 비워 둔다).
- **`PutRateLimit`은 Python이 노출한다** — `features/rate_limits.py:32-65`의 `RateLimitsClient.put(key, limit, duration=RateLimitDuration.SECOND)`가 v0 `WorkflowServiceStub.PutRateLimit`을 부르고, `aio_put`도 있다(`:68-`). 네임스페이스는 **붙이지 않는다**(키를 그대로 보낸다).
- gzip 설정은 `ClientConfig`에도 환경변수에도 없다(Python `config.py` 전수 확인).

**이 저장소의 현재 코드 (구현자가 고칠 지점)**
- `TaskOptions`: `crates/hatchet-client/src/declare/task.rs:31-46`. `WorkflowOptions`: `:51-71`(`is_empty`가 `:61-71`). `TaskBuilder`의 빌더 메서드: `:152-`(standalone-only 옵션들의 rustdoc 목록이 `:90-99`).
- `Workflow`: `declare/workflow.rs:68-80`(필드), `:107-286`(빌더), `WorkflowDef`: `:321-331`, `to_request`: `:354-394`, `validate`: `:396-539`, `task_opts`: `:665-701`, `leaf_names`: `:611-621`, `check_conditions`: `:642-663`.
- `RateLimit`: `declare/options.rs:154-176`(구조체 + `new` + `to_proto`), 단위 테스트 `static_rate_limit_maps_key_and_units`(`:434-444`). `Concurrency::validate`(`:114-126`)가 검증 함수의 본보기다(`Result<(), String>`). `saturating_i32`(`:321-323`).
- `declare/mod.rs`: 재노출 목록 `:11-19`, `timeout_string`(`:24-26`), `wire_name`(`:38-40`).
- `RunOpts`/`ParentRef`/`request`: `src/trigger.rs:31-129`. `desired_worker_id: None`을 **이미 자리만 잡아 두었다** — `:125`.
- `Context`: `src/context.rs`. `worker_id`는 inner 필드(`:100`)와 접근자(`:404-406`), `trigger_child`가 `ParentRef`를 만드는 곳이 `:758-785`, 테스트용 생성자의 `worker_id` 인자가 `:812`·`:824`.
- `Client`: `src/client.rs`. gzip을 켜는 네 곳 — `admin_grpc`(`:202-206`), `events_grpc`(`:210-214`), `workflows_grpc`(`:218-222`), 자유 함수 `dispatcher_grpc`(`:249-253`). `Inner`(`:61-72`)가 `config`를 들고 있고, `subscribing`(`:265-280`)이 자유 함수 `dispatcher_grpc`를 부른다. `events()`(`:225-227`)가 하위 클라이언트 접근자의 본보기다.
- `ClientConfig`/`ClientBuilder`: `src/config/mod.rs`. 환경변수 상수 `:13-22`, 필드 `:65-76`, `Debug` `:78-93`, 접근자 `:111-166`, 빌더 필드 `:188-199`, 빌더 메서드 `:201-261`, `resolve` `:293-354`(`env` 클로저가 빈 문자열을 unset으로 거르는 것이 `:294`, `TlsStrategy` 파싱이 `:322-328`).
- `Error`: `src/error.rs`. **이미 `#[non_exhaustive]`(`:5`)** — 변형 추가는 깨는 변경이 아니다. `TaskFailure`(`:135-141`)가 공개 보조 구조체의 본보기다.
- `version.rs`: `MIN_ENGINE_VERSION`(`:6`), `ensure_supported`(`:10-20`), `parse`(`:23-34`).
- `WorkerBuilder::build`: `src/worker/mod.rs:155-215`. 엔진 버전 확인이 `:186`(`self.client.check_engine_version().await?`), 등록이 `:187-189`.
- 트리거 호출 지점: `context.rs:779-784`(`trigger_child`), `runs/mod.rs:620` 부근, `runs/bulk.rs:83` 부근.
- `retry::unary`(`src/retry.rs:103`)와 `retry::timed`(`:94`).
- `MockEngine`: `crates/hatchet-testkit/src/lib.rs`. **`Call.metadata`가 이미 요청 헤더 전부를 들고 있다**(`:173-174`) → gzip 검증에 목 확장이 필요 없을 수 있다(Task 0 Probe E가 확인한다). `fail_next(rpc, Status)`(`:354`)는 임의의 `Status`를 받으므로 **details가 실린 `Status`도 그대로 주입된다** → `fail_next_with_details`를 새로 만들 필요가 없다. `WorkflowService::put_rate_limit`은 지금 `unsupported("PutRateLimit")`이다 — `crates/hatchet-testkit/src/services.rs:146-152`. 서버는 네 서비스 모두 `accept_compressed`/`send_compressed`(`lib.rs:252-263`).
- 통합 하네스: `crates/hatchet-integration-tests/tests/engine/harness.rs` — `engine()`(`:100`), `requested_version()`(`:130`), `namespace(test)`(`:142`), `within`(`:156`)/`within_for`(`:166`), `spawn`(`:183`)→`Running::{stop, ask_to_stop, has_stopped, wait}`, `Engine::{version(:249), grpc_host_port(:259), client(:269)}`, `RUN_LIMIT`(`:72`, 60초). 모듈 선언은 `tests/engine.rs`에 알파벳 순서로.
- 통합 테스트 본보기: `tests/engine/conditions.rs`(P2 — 머리말의 "어떻게 추측을 피하는가" 주석, mpsc 관찰, `SLEEP`/`SILENCE`/`RUN` 상수, `awaiting`/`finished` 헬퍼), `tests/engine/declaration.rs`(원시 `AdminServiceClient` 사용법), `tests/engine/scheduling.rs`.

---

## Corrections to the milestone doc

P3 절(`docs/2026-09-22-hatchet-rs-post-mvp.md:198-288`)을 공식 체크아웃·이 저장소의 현재 코드와 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **`Error`는 이미 `#[non_exhaustive]`다.** 밀레스톤(`:247`)은 "`Error`에 variant가 추가되므로 `#[non_exhaustive]`가 아니면 깨는 변경 — `Error`를 `#[non_exhaustive]`로 바꾼다(한 번만)"라고 적었는데, `src/error.rs:5`에 **이미 붙어 있다**(MVP부터). → **이 단계에 깨는 변경은 없다.** Sacho 조각에 `breaking` 표시를 달 항목도 없다.
2. **`PutRateLimit`은 Python이 v1 표면에 노출한다.** 밀레스톤(`:256`)은 "Go·Python SDK의 v1 표면에는 노출되지 않는다"고 적었다. Python에는 `RateLimitsClient.put/aio_put`이 있다 — `sdks/python/hatchet_sdk/features/rate_limits.py:32-65`. → 우리 `client.rate_limits().put(..)`은 **Python과 이름·인자 순서까지 같은 것**이고, "gRPC 경로가 있으니 우리가 새로 노출한다"가 아니라 "Python을 따른다"가 근거다. Python의 기본 `duration`은 `SECOND`다.
3. **속도 제한 검증의 근거는 Go가 아니라 Python이다.** 밀레스톤의 위험 항목과 이 단계의 지시가 "Go가 일부 검증한다"고 본 것과 달리, **Go는 속도 제한을 전혀 검증하지 않는다**(`sdks/go/internal/task/task.go:149-186`에 분기가 없다). 검증은 Python의 `RateLimit.validate_rate_limit`(`sdks/python/hatchet_sdk/types/rate_limit.py:60-73`)뿐이다. → 우리가 옮기는 규칙은 **"동적 키에는 `limit_expr`가 반드시 있어야 한다"** 하나다(정적/동적 동시 지정은 생성자가 둘로 나뉘어 있어 애초에 만들 수 없다).
4. **정적 속도 제한의 와이어는 Go를 따른다(지금 그대로).** Python은 정적 제한에도 `limit_values_expr = "-1"`과 `duration = MINUTE`를 보낸다(`rate_limit.py:75-92`). Go는 둘 다 비운다. 우리의 현재 `RateLimit::to_proto`(`options.rs:169-175`)는 Go와 같고, **바꾸지 않는다** — 공통 규칙("와이어 기본값은 Go SDK 동작을 따른다")과 기존 동작 보존 둘 다에 맞다.
5. **동적 키일 때 `key`를 비울지 식을 넣을지는 Go와 Python이 다르다 → 실측한다.** Go는 `Key`를 그대로 두므로 `""`가 나가고(`task.go:151`), Python은 `key = static_key or dynamic_key`로 **식을 그대로 `key`에도 넣는다**(`rate_limit.py:76-78`). 밀레스톤 합격 기준 3(`:272`)은 `key: ""`를 전제한다. → **기본은 Go(`key: ""`)**, Task 0 Probe C가 엔진이 빈 `key`의 동적 제한을 실제로 **적용**하는지 본다. 적용하지 않으면 Python을 따른다(그 경우 단위 테스트의 기대값을 함께 바꾼다).
6. **`Idempotency`의 모양은 밀레스톤의 빌더가 아니라 Python의 "두 생성자"를 따른다.** 밀레스톤(`:213-217`)은 `Idempotency::expr(cel).ttl(d).method(m)`을 적었는데, 그 모양은 **`ttl` 없는 `method(Status)`**(= `ttl_ms: 0`)를 만들 수 있고 `ttl_ms = 0`의 의미는 proto 주석에 없다. Python은 아예 두 타입으로 갈라 두 쪽 모두 기간을 필수로 받는다(`types/idempotency.py`). → 우리도 **`Idempotency::ttl(expr, ttl)`과 `Idempotency::until_run_ends(expr, fallback_ttl)`** 두 연관 함수만 둔다. `method`는 Go·Python처럼 **언제나** 채워 보낸다. 빈 식·0 기간은 `Error::InvalidDeclaration`(fail-closed; Task 0 Probe B가 `ttl_ms = 0`의 의미를 밝히면 완화한다).
7. **`IdempotencyCollision`은 proto가 주는 두 id를 모두 들고 간다.** 밀레스톤(`:224`)은 `existing_run_id` 하나만 적었고 Go도 그렇다(`sdks/go/errors.go:78-80`). proto에는 `colliding_run_external_id`도 있다(`workflows.proto:131`) — 정보를 버릴 이유가 없으므로 둘 다 담는다. 대량 쪽은 `BulkIdempotencyCollision { started, collisions }`이고, `collisions`의 원소는 공개 구조체 `IdempotencyCollision`(= `TaskFailure`와 같은 급의 보조 타입)이다.
8. **details 디코딩에 `tonic-types`를 쓰지 않는다.** 밀레스톤(`:254`)은 설계 §3.1이 예고한 `tonic-types`를 쓸 자리라고 적었다. 실제로 필요한 것은 `google.rpc.Status`의 필드 3(`repeated google.protobuf.Any`)뿐이고, `tonic-types`는 **표준 오류 상세 타입**을 다루는 크레이트라 `v1.IdempotencyCollisionError` 같은 사설 `Any`를 꺼내는 데 보태 주는 것이 없다. → 새 크레이트 대신 열 줄짜리 `RpcStatus`를 직접 파생시키고 `type_url`로 분기한다. `tonic::Status`가 그 바이트를 그대로 준다는 것은 확인했다 — `Status::details() -> &[u8]`, `Status::with_details(code, message, Bytes)`, 헤더는 `grpc-status-details-bin`(base64는 tonic이 알아서 한다) — `tonic-0.14.6/src/status.rs:476, 524, 565, 574, 622`.
9. **`ClientBuilder::gzip(bool)`(양수형)을 쓰고, 환경변수만 부정형으로 둔다.** 밀레스톤 산출물(`:243`)이 `gzip(self, enabled: bool)`, 기본 `true`다. 이 단계의 지시서가 적은 `disable_gzip(bool)`은 Rust에서 이중 부정(`disable_gzip(false)`)을 만들므로 쓰지 않는다. 환경변수는 **`HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION`**(부정형) 그대로 — Go의 설정 필드 이름 `DisableGzipCompression`을 그대로 옮긴 것이라 Go에서 넘어온 사용자가 찾을 이름이고, **공식 SDK에는 이 환경변수가 없다**는 사실을 README "Differences"에 적는다. 이 SDK가 도입하는 이름임을 rustdoc에도 적는다.
10. **gzip을 끄는 것은 "보내는 쪽"뿐이다.** 밀레스톤은 그냥 "gzip 끄기"라고만 적었다. Go는 코덱을 blank import로 **언제나 등록**하고 `UseCompressor`만 건너뛴다(`pkg/client/client.go:16, 352-358`). → 우리도 `gzip(false)`일 때 `send_compressed`만 건너뛰고 **`accept_compressed(Gzip)`은 그대로 둔다**. 목 엔진 테스트가 이 둘을 각각 확인한다(요청에 `grpc-encoding: gzip`이 없고, `grpc-accept-encoding`에는 여전히 `gzip`이 있다).
11. **`MockEngine` 확장은 밀레스톤이 적은 것보다 작다.** 밀레스톤(`:264-267`)은 세 가지를 적었다. 실제로는 (a) `fail_next_with_details`는 **필요 없다** — `fail_next(rpc, Status)`가 임의의 `Status`를 받고 `tonic::Status::with_details`로 details를 실을 수 있다; (b) `grpc-encoding` 기록도 **필요 없을 가능성이 높다** — `Call.metadata`가 이미 요청 헤더 전부를 들고 있다(`testkit/src/lib.rs:173-174`), 다만 tonic 서버가 이 헤더를 `MetadataMap`에 남기는지는 Task 0 Probe E가 확인하고 남기지 않으면 그때 목을 확장한다; (c) `PutRateLimit` 핸들러만 **확실히 필요하다**(지금 `unsupported`).
12. **sticky는 작업 수준 와이어 필드가 아니다.** 밀레스톤 산출물(`:209`)의 `TaskBuilder::sticky`는 "단독 작업"용이라고 적혀 있는데, 이 SDK에서 그것은 **`WorkflowOptions`에 들어가는 standalone-only 옵션**이라는 뜻이다(`on_events`·`default_priority`와 같은 취급). 워크플로에 들어간 작업에 `sticky`를 달면 기존 `tasks_with_standalone_options` 검증이 `Error::InvalidDeclaration`으로 잡는다. `idempotency`도 똑같다.
13. **`RunOpts::sticky()`는 부모가 없으면 오류다.** 밀레스톤(`:251`)은 "`RunOpts::sticky()`(현재 워커에 붙임)와 `RunOpts::desired_worker_id(id)`(명시) 두 가지를 준다"까지만 적었다. 최상위 트리거에는 붙일 워커가 없다 — Python은 그 경우 **조용히 버린다**(`sticky`가 켜져 있어도 `worker_id`가 없으면 `desired_worker_id = None`). P2의 교훈("조용히 아무것도 하지 않는 선언은 최악")에 따라 **`Error::InvalidArgument`로 막는다**. 반대로 `desired_worker_id(id)`는 최상위에서도 그대로 보낸다(명시한 사람은 무엇을 하는지 안다). **Python은 `sticky`가 꺼져 있으면 명시한 `desired_worker_id`까지 버리는데, 우리는 버리지 않는다** — 그 동작은 옵션을 조용히 삼키는 쪽이라 같은 이유로 따르지 않는다. README "Differences"에 적는다.
14. **새 공개 열거형에 `#[non_exhaustive]`를 붙이지 않는다.** `StickyStrategy`(2)·`IdempotencyMethod`(2)·`RateLimitDuration`(7)은 모두 proto 열거형을 그대로 비추는 닫힌 집합이고, 이 크레이트의 같은 성격 공개 열거형 — `ConcurrencyLimitStrategy`(`options.rs:7-15`), `Priority`(`:301-309`), `TlsStrategy`(`config/mod.rs:33-46`) — 은 하나도 `#[non_exhaustive]`가 아니다. 새 것에만 붙이면 일관성이 깨지고 사용자는 `match`에 `_` 팔을 강요당한다. **성장이 실제로 일어나는 곳(`Error`)은 이미 `#[non_exhaustive]`다.**
15. **합격 기준 9의 선언은 이 SDK에서 만들 수 없다 — 기준을 다시 쓴다.** 밀레스톤(`:278`)은 `put_rate_limit("k", 1, Second)` 뒤 `RateLimit::dynamic("'k'").units_expr("1")`을 쓰라고 적었는데, (a) 그 선언은 `limit_expr`가 없어 우리 검증이 `Error::InvalidDeclaration`으로 막고(「Corrections」 3번), (b) 정적 상한 등록(`put_rate_limit`)과 동적 키를 섞은 모양이라 어느 쪽이 물었는지 구분되지 않으며, (c) **1초 창은 P2가 정한 "5초 이상" 규칙을 어긴다**(1초짜리 시간 조건이 두 엔진에서 발동하지 않는 것을 관찰했다). → 기준 9를 **두 갈래로 나눈다**: (9a) 정적 — `rate_limits().put(key, 1, Minute)` 뒤 `RateLimit::new(key, 1)`을 단 작업을 두 번 트리거하면 **관찰 창 안에서 한 번만** 돈다(대조군: 제한 없는 형제 작업이 같은 창에서 돈다); (9b) 동적 — 상한 등록 없이 `RateLimit::dynamic("input.tenant").limit_expr("1").duration(Minute)`을 단 작업을 같은 tenant로 두 번, 다른 tenant로 한 번 트리거하면 **같은 tenant는 한 번, 다른 tenant는 돈다**(대조군이 선언 안에 들어 있다). Task 0 결론 (e)가 "동적이 물지 않는다"면 9b는 **그 관찰을 고정하는 테스트**로 바뀐다.
16. **엔진 버전 게이팅은 Task 0 전까지 결론이 없다.** 밀레스톤(`:259-262`)도 미확인이라고 적었다. **어떤 태스크도 "게이트 없음"을 전제하지 않는다.** Task 8이 게이트를 만들지 말지는 Task 0의 결론 (f)·(g)가 정한다. 게이트가 필요하면 조용한 무시가 아니라 **등록 시점의 명확한 오류**다(멱등성이 조용히 안 걸리는 것은 최악의 결과다).

---

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. **새 크레이트는 없고**, `hatchet-client`의 `[dependencies]`에 워크스페이스 의존성 `prost`가 한 줄 는다(Task 3).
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
  - 통합 테스트는 엔진 하나를 공유한다 → 테스트마다 **소문자** 고유 네임스페이스(`harness::namespace("my_test")` → `it-my-test-k3f9qz`)와 고유 워커 이름. 테스트 하나당 `Client` 하나 — **단, sticky 테스트만은 워커 둘이 필요하다. 그래도 `Client`는 하나로 두고 `client.worker(..)`를 두 번 부른다**(워커 이름만 다르게).
  - **함정: `harness::namespace`가 돌려주는 문자열에는 끝의 `_`가 없다.** `Client::builder().namespace(..)`가 `config::namespace::normalize`로 `_`를 붙인다. 원시 proto로 같은 이름을 만들 때는 **`format!("{namespace}_{name}")`**여야 한다.
  - **함정: 속도 제한 키에는 네임스페이스가 붙지 않는다**(Python도 그렇다 — `features/rate_limits.py`). 엔진 하나를 모든 테스트가 공유하므로 **속도 제한 키에 네임스페이스를 손으로 넣어야 한다**: `format!("{namespace}-limit")`.
  - 실행 명령(버전마다 따로, 필터로 좁혀서):
    ```sh
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored idempotency:: --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored idempotency:: --test-threads=4
    ```
    마지막에는 필터 없이 전체를 두 버전에서 한 번씩 돌린다. **오래 걸리는 실행은 백그라운드로 로그 파일에 흘리고 주기적으로 확인한다**(아래 WATCHDOG).
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - **시간에 예민한 테스트의 규칙(P2에서 확립, 그대로 적용):** (a) "언제 시작했나"는 벽시계가 아니라 **핸들러가 mpsc로 보내는 관찰**로 판정한다, (b) 하한은 **트리거 시각**을 기준으로 재고 여유 있게 본다, (c) 상한은 `within_for`로 넉넉히(최소 30초), (d) **부정 증명("아직 시작하지 않았다")은 반드시 같은 시간 창에서 발동했어야 할 관찰 가능한 대조군과 함께 둔다.** 잠·창은 **5초 이상**으로 잡는다(1초 조건이 발동하지 않는 것을 P2가 두 버전 모두에서 관찰했다).
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`.
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- **P1·P2에서 관찰된 사실(테스트를 짤 때 쓴다):** 엔진은 등록을 거의 무엇이든 받아들인다(모르는 필드·잘못된 CEL을 거부하지 않는다) → **수용 ≠ 동작. 기능마다 행동 프로브가 따로 있어야 한다.** 명시적 `strategy` 없는 `Concurrency`는 대기가 아니라 취소다. 엔진이 취소한 실행은 `Error::RunFailed`에 빈 메시지로 온다. v0.80.0은 실행의 첫 작업을 배정하는 데 십수 초가 걸릴 수 있다.
- 공개 항목에는 rustdoc(**컴파일되는** 예제 포함), 빌더·핸들에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **디스크:** 태스크를 시작할 때마다 `df -h /`. **여유가 10 GiB 미만이면 멈추고 보고한다**(`target/`이 19 GiB까지 간 적이 있다). 필요하면 `cargo clean -p hatchet-integration-tests`로 줄인다.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`). 인라인 `docker run $FLAGS …` 형태로 쓰지 않는다.
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행은 백그라운드로 로그에 흘리고 주기적으로 확인하며, 중간 보고(스파이크 결과 표를 조금씩 채우는 것 포함)를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <kebab-topic>`로 조각을 추가한다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다. **이 단계에 깨는 변경은 없다**(「Corrections」 1번).

## 목 엔진(`MockEngine`) 확장

1. **`WorkflowService::put_rate_limit` 구현**(Task 5). 지금은 `unsupported("PutRateLimit")`(`crates/hatchet-testkit/src/services.rs:146-152`). 같은 파일의 `trigger_workflow`(`:121-130`)와 똑같이 `state.enter("PutRateLimit", request)`로 기록하고 `PutRateLimitResponse {}`를 돌려준다.
2. **그 밖에는 없다(예정).** 멱등성 충돌은 `MockEngine::fail_next("TriggerWorkflow", Status::with_details(..))`로 주입하고, gzip은 `Call.metadata`로 읽는다. **단 Task 0 Probe E가 `grpc-encoding`이 `Call.metadata`에 없다고 밝히면**, `MockEngine`에 요청 헤더를 그대로 남기는 수단을 더한다(그때의 정확한 설계는 Probe E의 결론이 정한다 — 가장 단순한 것은 `tonic::service::Interceptor`를 서버 쪽에 얹어 `State`에 헤더를 기록하는 것이다).

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/declare/options.rs` | `StickyStrategy`, `RateLimitDuration`, `RateLimit`의 새 필드·`dynamic`·`units_expr`·`limit_expr`·`duration`·`validate` (이 모듈의 문서가 "작업을 어떻게 스케줄할지 다듬는 옵션"이라 둘 다 여기가 집이다) |
| `src/declare/idempotency.rs` | (생성) `IdempotencyMethod`, `Idempotency`와 그 검증·매핑 |
| `src/declare/mod.rs` | 새 모듈 선언과 재노출 |
| `src/declare/task.rs` | `WorkflowOptions`의 `sticky`·`idempotency` 필드와 `is_empty`, `TaskBuilder::{sticky, idempotency}`, standalone-only 목록 rustdoc |
| `src/declare/workflow.rs` | `Workflow::{sticky, idempotency}`, `to_request`의 두 새 필드, `validate`의 새 규칙(멱등성·속도 제한) |
| `src/trigger.rs` | `RunOpts::{sticky, desired_worker_id}`, `ParentRef.worker_id`, `request`의 `desired_worker_id` 계산과 부모 없는 `sticky` 거부 |
| `src/context.rs` | `trigger_child`가 `ParentRef`에 워커 id를 싣는다 (+ Task 0 결론 (c)가 요구하면 "이 워커에 등록되지 않은 하위 워크플로" 가드) |
| `src/collision.rs` | (생성) `google.rpc.Status` details 디코딩과 `Error` 변환 |
| `src/error.rs` | `Error::{IdempotencyCollision, BulkIdempotencyCollision}`, 공개 구조체 `IdempotencyCollision` |
| `src/runs/mod.rs`, `src/runs/bulk.rs` | 트리거 오류를 충돌 변환기에 통과시킨다 |
| `src/rate_limits.rs` | (생성) `RateLimitsClient::put` |
| `src/client.rs` | `Client::rate_limits()`, gzip 여부에 따른 네 클라이언트 생성 |
| `src/config/mod.rs` | `ClientConfig::gzip()`, `ClientBuilder::gzip(bool)`, `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` 해석 |
| `src/version.rs` | (Task 0 결론이 요구할 때만) 기능별 최소 엔진 버전과 검사 |
| `src/worker/mod.rs` | (같은 조건) `build`에서 기능 게이트 확인 |
| `src/lib.rs` | 새 공개 항목 재노출, 크레이트 문서의 "sticky는 없다" 문장 정정 |
| `crates/hatchet-client/Cargo.toml` | (Task 3의 `#[prost_path]`가 컴파일되지 않을 때만) `prost` 직접 의존성 |
| `crates/hatchet-testkit/src/services.rs` | `PutRateLimit` 핸들러 |
| `tests/worker.rs` | sticky·멱등성이 등록 요청에 실리는지(목 엔진) |
| `tests/client.rs` 또는 새 `tests/gzip.rs` | gzip on/off의 요청 헤더(목 엔진) |
| `examples/sticky_children.rs` | (생성) sticky + 하위 실행 시연 |
| `examples/README.md` | 새 예제 설명 |
| `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap / Configuration 표 / Differences / Known limitations |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | gzip 항목 삭제, 새 관찰 추가 |
| `docs/2026-09-22-hatchet-rs-post-mvp.md` | P3 절을 "완료"로 표시 |
| `crates/hatchet-integration-tests/tests/engine.rs` | 새 모듈 선언 |
| `…/tests/engine/spike_p3.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/idempotency.rs` | (생성) 합격 기준 6·7 |
| `…/tests/engine/sticky.rs` | (생성) 합격 기준 8 |
| `…/tests/engine/rate_limits.rs` | (생성) 합격 기준 9 |

---

### Task 0: 실제 엔진 스파이크 — sticky·멱등성·속도 제한·gzip은 두 엔진에서 무엇을 하는가 (**Docker 필요**)

**왜:** P3의 네 기능 중 **셋이 "수용은 되는데 동작은 모르는" 모양**이다. P1·P2가 두 번 확인한 사실이 여기에 그대로 걸린다 — **엔진은 등록을 거의 무엇이든 받아들인다**(모르는 CEL, 없는 이름, 빈 필드). 그러므로 "`PutWorkflow`가 `ACCEPTED`였다"는 어떤 기능의 증거도 되지 못한다. 특히 멱등성은 **조용히 안 걸리는 것이 최악의 실패 모양**이고(중복 실행이 그냥 생긴다), 동적 속도 제한은 Go와 Python의 와이어가 서로 달라(`key`를 비우느냐 식을 넣느냐) 둘 중 하나는 엔진이 무시할 수 있다. sticky는 아예 **두 워커를 띄워야만** 무엇이 달라지는지 보이고, gzip은 실제 엔진에서 관찰할 방법이 사실상 없어 **목 엔진이 관찰 가능한지부터** 확인해야 한다.

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일을 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다. 뒤 태스크들은 그 절의 **결론 (a)–(i)** 를 근거로 분기한다.

**Files**
- create: `crates/hatchet-client/tests/spike_p3_gzip.rs` (**Probe E 뒤 삭제**, Docker 불필요)
- create: `crates/hatchet-integration-tests/tests/engine/spike_p3.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: 이 계획 파일의 「Task 0 스파이크 결과」 절 (**남긴다**)

- [ ] 디스크를 본다. 10 GiB 미만이면 멈추고 보고한다.
  ```sh
  df -h /
  ```

- [ ] **Probe E를 먼저 한다 — Docker가 필요 없고, Task 7의 설계를 정한다.** `crates/hatchet-client/tests/spike_p3_gzip.rs`:
  ```rust
  //! P3 Task 0 Probe E: can a MockEngine test see whether a request was
  //! gzip-compressed? Deleted once the answer is in the plan's findings.

  use hatchet_client::{Client, TaskBuilder, TlsStrategy};
  use hatchet_testkit::MockEngine;

  #[tokio::test]
  async fn spike_what_the_mock_engine_sees_of_compression() {
      let engine = MockEngine::start().await;
      let client = Client::builder()
          .token(engine.token())
          .host_port(engine.host_port())
          .tls(TlsStrategy::None)
          .build()
          .unwrap();
      let task = TaskBuilder::<(), ()>::new("t").handler(|_ctx, _input| async { Ok(()) });
      let _worker = client.worker("w").register(&task).build().await.unwrap();

      for rpc in ["PutWorkflow", "Register"] {
          for call in engine.calls_to(rpc) {
              let keys: Vec<String> = call
                  .metadata
                  .keys()
                  .map(|key| format!("{key:?}"))
                  .collect();
              println!("{rpc} metadata keys: {keys:?}");
              println!(
                  "{rpc} grpc-encoding = {:?}, grpc-accept-encoding = {:?}",
                  call.metadata.get("grpc-encoding"),
                  call.metadata.get("grpc-accept-encoding"),
              );
          }
      }
  }
  ```

- [ ] 돌려서 출력을 본다:
  ```sh
  cargo test -p hatchet-client --test spike_p3_gzip -- --nocapture 2>&1 | tail -20
  ```
  기대: `grpc-encoding = Some("gzip")`, `grpc-accept-encoding`에 `gzip`이 들어 있다. **둘 중 하나라도 `None`이면 결론 (i)에 그 사실을 적고**, Task 7이 목을 확장해야 한다는 뜻이다(요청 헤더를 `State`에 기록하는 tonic `Interceptor`). `keys()`가 없는 API라면 컴파일 오류를 보고 `tonic::metadata::MetadataMap`의 실제 API(`iter()`/`keys()`)에 맞춰 고친다 — 이 프로브의 목적은 **어떤 헤더가 보이는가**를 찍는 것뿐이다.

- [ ] Probe E 파일을 지운다. `rm crates/hatchet-client/tests/spike_p3_gzip.rs`

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(기존 `#[path = …] mod …;` 목록의 알파벳 순서를 지킨다 — `scheduling` 뒤):
  ```rust
  #[path = "engine/spike_p3.rs"]
  mod spike_p3;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p3.rs`를 만든다. 공통 헬퍼부터:
  ```rust
  //! P3 Task 0 spike: what the engine does with `sticky`, `idempotency`,
  //! dynamic rate limits and `PutRateLimit`. Deleted once its findings are
  //! recorded in `docs/plans/2026-09-23-p3-sticky-idempotency-rate-limits.md`.

  use std::collections::HashMap;
  use std::time::{Duration, Instant};

  use hatchet_client::{
      Client, Context, RunOpts, TaskBuilder, Workflow,
      hatchet_proto::{
          root::{
              PutRateLimitRequest, RateLimitDuration as V0Duration,
              workflow_service_client::WorkflowServiceClient,
          },
          v1::{
              CreateTaskOpts, CreateTaskRateLimit, CreateWorkflowVersionRequest,
              IdempotencyConfig, IdempotencyMethod, RateLimitDuration, StickyStrategy,
              TriggerWorkflowRequest, admin_service_client::AdminServiceClient,
          },
      },
      tonic::{Request, transport::Channel},
  };
  use serde::{Deserialize, Serialize};
  use serde_json::json;
  use tokio::sync::mpsc;

  use crate::harness;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Job {
      id: String,
  }

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Done {
      ok: bool,
  }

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

  /// Sends one `PutWorkflow` and reports what came back, as a line for the
  /// spike's findings table.
  async fn put(engine: &harness::Engine, client: &Client, request: CreateWorkflowVersionRequest) -> String {
      let mut admin = AdminServiceClient::new(channel(engine).await);
      match admin.put_workflow(authed(request, client)).await {
          Ok(response) => format!("ACCEPTED workflow_id={}", response.into_inner().workflow_id),
          Err(status) => format!("REJECTED {:?}: {}", status.code(), status.message()),
      }
  }

  fn task_opts(workflow: &str, task: &str) -> CreateTaskOpts {
      CreateTaskOpts {
          readable_id: task.to_string(),
          action: format!("{workflow}:{task}"),
          inputs: "{}".to_string(),
          slot_requests: HashMap::from([("default".to_string(), 1)]),
          ..Default::default()
      }
  }

  /// A one-task request shaped exactly as this SDK shapes one today, so a
  /// probe differs from the control in one field only.
  fn base(name: &str) -> CreateWorkflowVersionRequest {
      CreateWorkflowVersionRequest {
          name: name.to_string(),
          tasks: vec![task_opts(name, "work")],
          ..Default::default()
      }
  }

  /// The gRPC error details, as text. The encoded `google.rpc.Status` carries
  /// the `Any`'s `type_url` and the run ids as plain ASCII, so a lossy decode
  /// shows both without pulling in a protobuf decoder here.
  fn details_text(status: &hatchet_client::tonic::Status) -> String {
      let bytes = status.details();
      if bytes.is_empty() {
          return "<no details>".to_string();
      }
      format!("{} bytes: {:?}", bytes.len(), String::from_utf8_lossy(bytes))
  }
  ```

- [ ] **Probe A: 무엇을 받아들이는가** (두 버전 모두, 빠르다 — 실행 없이 등록만 한다). 같은 파일에 덧붙인다:
  ```rust
  /// Probe A: which shapes of `sticky`, `idempotency` and `rate_limits` the
  /// engine accepts. Each registration differs from the control in exactly one
  /// way and uses its own workflow name, so a rejection cannot be blamed on a
  /// previous version of the same workflow.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_what_the_engine_accepts() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-accepts");
      let client = engine.client(&namespace);

      let name = |label: &str| format!("{namespace}_{label}");
      let idempotency = |ttl_ms: i64, method: Option<IdempotencyMethod>, expression: &str| {
          IdempotencyConfig {
              expression: expression.to_string(),
              ttl_ms,
              method: method.map(|m| m as i32),
          }
      };
      let dynamic = |key: &str, key_expr: Option<&str>, limit: Option<&str>, units_expr: Option<&str>| {
          CreateTaskRateLimit {
              key: key.to_string(),
              units: None,
              key_expr: key_expr.map(str::to_string),
              units_expr: units_expr.map(str::to_string),
              limit_values_expr: limit.map(str::to_string),
              duration: Some(RateLimitDuration::Minute as i32),
          }
      };

      let mut probes: Vec<(&str, CreateWorkflowVersionRequest)> = Vec::new();
      probes.push(("control", base(&name("control"))));

      let mut soft = base(&name("sticky-soft"));
      soft.sticky = Some(StickyStrategy::Soft as i32);
      probes.push(("sticky=SOFT", soft));

      let mut hard = base(&name("sticky-hard"));
      hard.sticky = Some(StickyStrategy::Hard as i32);
      probes.push(("sticky=HARD", hard));

      let mut idem_ttl = base(&name("idem-ttl"));
      idem_ttl.idempotency = Some(idempotency(60_000, Some(IdempotencyMethod::Ttl), "input.id"));
      probes.push(("idempotency TTL 60s", idem_ttl));

      let mut idem_status = base(&name("idem-status"));
      idem_status.idempotency =
          Some(idempotency(10_000, Some(IdempotencyMethod::Status), "input.id"));
      probes.push(("idempotency STATUS 10s", idem_status));

      let mut idem_no_method = base(&name("idem-no-method"));
      idem_no_method.idempotency = Some(idempotency(60_000, None, "input.id"));
      probes.push(("idempotency without method", idem_no_method));

      let mut idem_zero_ttl = base(&name("idem-zero-ttl"));
      idem_zero_ttl.idempotency = Some(idempotency(0, Some(IdempotencyMethod::Ttl), "input.id"));
      probes.push(("idempotency ttl_ms=0", idem_zero_ttl));

      let mut idem_nonsense = base(&name("idem-nonsense"));
      idem_nonsense.idempotency =
          Some(idempotency(60_000, Some(IdempotencyMethod::Ttl), "this is not cel ("));
      probes.push(("idempotency with broken CEL", idem_nonsense));

      let mut idem_meta = base(&name("idem-meta"));
      idem_meta.idempotency = Some(idempotency(
          60_000,
          Some(IdempotencyMethod::Ttl),
          "additional_metadata.order",
      ));
      probes.push(("idempotency over additional_metadata", idem_meta));

      let mut rl_static = base(&name("rl-static"));
      rl_static.tasks[0].rate_limits = vec![CreateTaskRateLimit {
          key: "spike-static".to_string(),
          units: Some(1),
          ..Default::default()
      }];
      probes.push(("rate_limit static key+units", rl_static));

      let mut rl_go = base(&name("rl-go"));
      rl_go.tasks[0].rate_limits = vec![dynamic("", Some("input.id"), Some("1"), Some("1"))];
      probes.push(("rate_limit dynamic, key=\"\" (Go shape)", rl_go));

      let mut rl_python = base(&name("rl-python"));
      rl_python.tasks[0].rate_limits =
          vec![dynamic("input.id", Some("input.id"), Some("1"), Some("1"))];
      probes.push(("rate_limit dynamic, key=expr (Python shape)", rl_python));

      let mut rl_no_limit = base(&name("rl-no-limit"));
      rl_no_limit.tasks[0].rate_limits = vec![dynamic("", Some("input.id"), None, None)];
      probes.push(("rate_limit key_expr without limit_values_expr", rl_no_limit));

      let mut rl_both = base(&name("rl-both"));
      rl_both.tasks[0].rate_limits = vec![CreateTaskRateLimit {
          key: "spike-static".to_string(),
          units: Some(1),
          key_expr: Some("input.id".to_string()),
          limit_values_expr: Some("1".to_string()),
          ..Default::default()
      }];
      probes.push(("rate_limit static key AND key_expr", rl_both));

      let mut report = Vec::new();
      for (label, request) in probes {
          report.push(format!("| {label} | {} |", put(&engine, &client, request).await));
      }
      println!("PROBE A on {}\n{}", engine.version(), report.join("\n"));
  }

  /// Probe A2: does `PutRateLimit` (v0 `WorkflowService`) work at all?
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_put_rate_limit_is_accepted() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-put-rl");
      let client = engine.client(&namespace);
      let mut workflows = WorkflowServiceClient::new(channel(&engine).await);

      for (label, key, limit, duration) in [
          ("first upsert", format!("{namespace}-k"), 1, V0Duration::Minute),
          ("second upsert (same key)", format!("{namespace}-k"), 5, V0Duration::Minute),
          ("second duration", format!("{namespace}-k"), 5, V0Duration::Second),
          ("limit 0", format!("{namespace}-zero"), 0, V0Duration::Minute),
          ("empty key", String::new(), 1, V0Duration::Minute),
      ] {
          let request = PutRateLimitRequest {
              key,
              limit,
              duration: duration as i32,
          };
          let outcome = match workflows.put_rate_limit(authed(request, &client)).await {
              Ok(_) => "ACCEPTED".to_string(),
              Err(status) => format!("REJECTED {:?}: {}", status.code(), status.message()),
          };
          println!("PROBE A2 {} | {label} | {outcome}", engine.version());
      }
  }
  ```

- [ ] 두 버전으로 돌린다. **백그라운드로 돌리고 주기적으로 확인한다**(첫 실행은 이미지 pull 때문에 길다):
  ```sh
  SP=/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored spike_p3::spike_what --test-threads=1 --nocapture > $SP/p3-a-107.log 2>&1 &
  ```
  그다음 `tail -40 $SP/p3-a-107.log`로 진행을 확인하고, 끝나면 `v0.80.0`으로 같은 명령(로그 이름만 `p3-a-80.log`). 결과를 결론 (a)·(d)·(e)의 표에 적는다.

- [ ] **Probe B: 멱등성은 실제로 걸리는가.** P2 Task 0과 같은 골격이다 — SDK로 등록해 워커가 action id를 서비스하게 한 뒤, **같은 이름으로** 원시 `PutWorkflow`를 보내 `idempotency`를 얹고, SDK로 트리거한다.
  ```rust
  /// Probe B: two triggers whose expression yields the same key — what comes
  /// back, and does a second run exist?
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_does_idempotency_bite() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-idem");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel::<String>();
      let work = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("work").handler(move |_ctx, input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send(input.id.clone());
                  Ok(Done { ok: true })
              }
          })
      };
      let flow = Workflow::new("idem").task(&work);
      let worker = client
          .worker("spike-idem-worker")
          .register(&flow)
          .build()
          .await
          .expect("the worker registers");
      let running = harness::spawn(worker);

      // Re-register the same workflow name with idempotency on it. The task
      // list is byte-identical to what the SDK just sent, so the worker keeps
      // serving the action.
      let wire = format!("{namespace}_idem");
      let mut request = base(&wire);
      request.idempotency = Some(IdempotencyConfig {
          expression: "input.id".to_string(),
          ttl_ms: 8_000,
          method: Some(IdempotencyMethod::Ttl as i32),
      });
      println!("PROBE B {} | re-register with idempotency | {}", engine.version(), put(&engine, &client, request).await);

      let job = Job { id: "same".to_string() };
      let first = flow.run_no_wait(&client, &json!({"id": "same"}), RunOpts::default()).await;
      let first_id = match &first {
          Ok(handle) => format!("{:?}", handle.run_id()),
          Err(error) => format!("ERROR {error:?}"),
      };
      println!("PROBE B {} | first trigger | {first_id}", engine.version());

      match flow.run_no_wait(&client, &json!({"id": "same"}), RunOpts::default()).await {
          Ok(handle) => println!(
              "PROBE B {} | second trigger | ACCEPTED run_id={:?} (same as first? {})",
              engine.version(),
              handle.run_id(),
              format!("{:?}", handle.run_id()) == first_id,
          ),
          Err(hatchet_client::Error::Grpc(status)) => println!(
              "PROBE B {} | second trigger | REJECTED {:?}: {} | details {}",
              engine.version(),
              status.code(),
              status.message(),
              details_text(&status),
          ),
          Err(error) => println!("PROBE B {} | second trigger | OTHER {error:?}", engine.version()),
      }

      // A different key must still start a run: the control that proves the
      // rejection above belongs to the key and not to the engine being unwell.
      match flow.run_no_wait(&client, &json!({"id": "other"}), RunOpts::default()).await {
          Ok(handle) => println!("PROBE B {} | different key | ACCEPTED {:?}", engine.version(), handle.run_id()),
          Err(error) => println!("PROBE B {} | different key | ERROR {error:?}", engine.version()),
      }

      // After the TTL, the key must be free again.
      tokio::time::sleep(Duration::from_secs(12)).await;
      match flow.run_no_wait(&client, &json!({"id": "same"}), RunOpts::default()).await {
          Ok(handle) => println!("PROBE B {} | after TTL | ACCEPTED {:?}", engine.version(), handle.run_id()),
          Err(error) => println!("PROBE B {} | after TTL | ERROR {error:?}", engine.version()),
      }

      let mut seen = Vec::new();
      while let Ok(Some(id)) =
          tokio::time::timeout(Duration::from_secs(20), arrivals.recv()).await
      {
          seen.push(id);
      }
      println!("PROBE B {} | handler arrivals | {seen:?}", engine.version());
      running.stop().await;
  }
  ```
  **주의:** `Workflow::run_no_wait`와 `RunHandle::run_id()`의 실제 이름·시그니처를 `crates/hatchet-client/src/runs/mod.rs`에서 먼저 확인하고 맞춘다(없으면 `Task::run_no_wait`를 쓰고 워크플로 대신 단독 작업으로 프로브를 짠다). 이 프로브가 답해야 하는 것은 **네 가지**다: (1) 두 번째 트리거가 오류인가 같은 id인가 다른 id인가, (2) 오류라면 정확한 code와 details의 유무·모양, (3) TTL이 지나면 풀리는가, (4) 핸들러가 몇 번 도는가.

- [ ] Probe B를 두 버전으로 돌린다. **v0.80.0에서 `REJECTED`도 `ACCEPTED 같은 id`도 아니고 그냥 새 실행이 생기면, 그것이 "옛 엔진은 조용히 무시한다"의 증거**이고 Task 8의 게이트가 확정된다.

- [ ] **Probe C: 속도 제한은 실제로 미루는가.** 정적(상한을 `PutRateLimit`으로 올린 뒤 소비)과 동적(Go 모양·Python 모양)을 한 테스트에서 본다.
  ```rust
  /// Probe C: does the engine actually hold a run back on a rate limit?
  /// `SHAPE` is switched by the caller between the Go shape (`key: ""`) and
  /// the Python shape (`key` = the expression) to see whether both bite.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_do_rate_limits_bite() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-rl");
      let client = engine.client(&namespace);
      let key = format!("{namespace}-k");

      // 1 unit per minute, so a second consumer cannot possibly slip through
      // on timing alone.
      let mut workflows = WorkflowServiceClient::new(channel(&engine).await);
      let put_limit = workflows
          .put_rate_limit(
              authed(
                  PutRateLimitRequest {
                      key: key.clone(),
                      limit: 1,
                      duration: V0Duration::Minute as i32,
                  },
                  &client,
              ),
          )
          .await;
      println!("PROBE C {} | put_rate_limit | {:?}", engine.version(), put_limit.map(|_| "ACCEPTED"));

      let origin = Instant::now();
      let (reports, mut arrivals) = mpsc::unbounded_channel::<(&'static str, String, Duration)>();
      let limited = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("limited").handler(move |_ctx, input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send(("limited", input.id.clone(), origin.elapsed()));
                  Ok(Done { ok: true })
              }
          })
      };
      let free = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("free").handler(move |_ctx, input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send(("free", input.id.clone(), origin.elapsed()));
                  Ok(Done { ok: true })
              }
          })
      };
      let worker = client
          .worker("spike-rl-worker")
          .register(&limited)
          .register(&free)
          .build()
          .await
          .expect("the worker registers");
      let running = harness::spawn(worker);

      // Put the static limit on `limited` by re-registering its implicit
      // workflow with the rate limit attached.
      let wire = format!("{namespace}_limited");
      let mut request = base(&wire);
      request.tasks = vec![CreateTaskOpts {
          rate_limits: vec![CreateTaskRateLimit {
              key: key.clone(),
              units: Some(1),
              ..Default::default()
          }],
          ..task_opts(&wire, "limited")
      }];
      println!("PROBE C {} | re-register static | {}", engine.version(), put(&engine, &client, request).await);

      for id in ["a", "b"] {
          let _ = limited
              .run_no_wait(&client, &Job { id: id.to_string() }, RunOpts::default())
              .await
              .expect("the trigger is accepted");
      }
      let _ = free
          .run_no_wait(&client, &Job { id: "control".to_string() }, RunOpts::default())
          .await
          .expect("the trigger is accepted");

      let mut seen = Vec::new();
      while let Ok(Some(arrival)) =
          tokio::time::timeout(Duration::from_secs(25), arrivals.recv()).await
      {
          seen.push(arrival);
      }
      println!("PROBE C {} | static: arrivals in 25s | {seen:?}", engine.version());
      running.stop().await;
  }
  ```
  그리고 같은 파일에 **동적 프로브를 하나 더** 둔다: `limited`를 `key_expr: "input.id"`, `limit_values_expr: "1"`, `units_expr: "1"`, `duration: MINUTE`로 재등록하고(한 번은 `key: ""`, 한 번은 `key: "input.id"` — 워크플로 이름을 달리해 두 벌), `id: "x"`를 **두 번**, `id: "y"`를 **한 번** 트리거한다. 기대하는 관찰은 `x`가 한 번만, `y`가 한 번 도는 것이다. 어느 모양이 그렇게 되는지가 결론 (e)다.
  - **`PutRateLimit` 없이 동적 제한이 동작하는지도 함께 본다**(`limit_values_expr`가 상한을 주므로 상한 등록이 필요 없어야 한다). 필요하다면 결론 (e)에 "동적에도 상한 등록이 필요하다"로 적는다.

- [ ] Probe C를 두 버전으로 돌리고 결과를 표에 적는다.

- [ ] **Probe D: sticky는 무엇을 하는가** (두 워커). 이 프로브가 가장 비싸므로 마지막에 둔다.
  ```rust
  /// Probe D: with two workers, does a sticky workflow keep one run's tasks on
  /// one worker — and does `desired_worker_id` on a child trigger work?
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_what_sticky_does() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-sticky");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel::<(&'static str, String)>();
      let first = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("first").handler(move |ctx: Context, _input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send(("first", ctx.worker_id().to_string()));
                  Ok(Done { ok: true })
              }
          })
      };
      let second = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("second").handler(move |ctx: Context, _input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send(("second", ctx.worker_id().to_string()));
                  Ok(Done { ok: true })
              }
          })
      };
      let second = second.parent(&first);
      let chain = Workflow::new("chain").task(&first).task(&second);

      let mut workers = Vec::new();
      for name in ["spike-sticky-a", "spike-sticky-b"] {
          let worker = client
              .worker(name)
              .register(&chain)
              .build()
              .await
              .expect("the worker registers");
          workers.push(harness::spawn(worker));
      }

      let wire = format!("{namespace}_chain");
      for (label, strategy) in [("SOFT", StickyStrategy::Soft), ("HARD", StickyStrategy::Hard)] {
          let mut request = CreateWorkflowVersionRequest {
              name: wire.clone(),
              tasks: vec![
                  task_opts(&wire, "first"),
                  CreateTaskOpts {
                      parents: vec!["first".to_string()],
                      ..task_opts(&wire, "second")
                  },
              ],
              sticky: Some(strategy as i32),
              ..Default::default()
          };
          request.tasks[1].parents = vec!["first".to_string()];
          println!("PROBE D {} | re-register {label} | {}", engine.version(), put(&engine, &client, request).await);

          for round in 0..4 {
              let _ = chain
                  .run_no_wait(&client, &json!({"id": round.to_string()}), RunOpts::default())
                  .await
                  .expect("the trigger is accepted");
          }
          let mut seen = Vec::new();
          while let Ok(Some(arrival)) =
              tokio::time::timeout(Duration::from_secs(20), arrivals.recv()).await
          {
              seen.push(arrival);
          }
          println!("PROBE D {} | {label}: (task, worker_id) | {seen:?}", engine.version());
      }

      for worker in workers {
          worker.stop().await;
      }
  }
  ```
  판정: `first`와 `second`의 `worker_id`가 **실행마다 같은지**를 본다(같으면 sticky가 무는 것이다). 네 번 돌리는 것은 두 워커가 실제로 나뉘는 것을 볼 확률을 높이기 위함이다. **sticky 없이도 같은 워커에 몰린다면 이 프로브는 아무것도 증명하지 못한다** — 그러므로 sticky를 달지 않은 대조 라운드를 하나 더 앞에 둔다(같은 코드에서 `sticky: None`).

- [ ] **Probe D2: 하위 실행의 `desired_worker_id`.** 부모 핸들러가 자기 `worker_id`를 넣어 하위 워크플로를 원시 `TriggerWorkflow`로 띄우고, 하위 핸들러가 자기 `worker_id`를 보고한다. 세 가지를 본다:
  1. 부모의 워커 id를 넣었을 때 하위가 **그 워커에서** 도는가,
  2. 부모의 워크플로에 sticky가 **없을** 때도 `desired_worker_id`가 먹히는가(proto 주석은 "requires the workflow definition to have a sticky strategy"라고 말한다 — 부모 쪽인지 하위 쪽인지 모호하다),
  3. **그 워커에 등록되지 않은 하위 워크플로**를 가리켰을 때 무엇이 일어나는가 — Go는 SDK에서 즉시 오류를 낸다(`pkg/worker/context.go:719-722`). 엔진이 어떻게 하는지(영영 대기? `schedule_timeout`? 다른 워커로?)를 **40초 상한**으로 관찰한다.
  하위 실행 요청은 이렇게 만든다(부모 핸들러 안):
  ```rust
  let request = TriggerWorkflowRequest {
      name: child_wire.clone(),
      input: "{}".to_string(),
      parent_id: Some(ctx.workflow_run_id().to_string()),
      parent_task_run_external_id: Some(ctx.task_run_id().to_string()),
      child_index: Some(0),
      desired_worker_id: Some(ctx.worker_id().to_string()),
      ..Default::default()
  };
  ```
  **주의:** `Context::workflow_run_id`/`task_run_id`의 실제 이름을 `src/context.rs`에서 확인하고 맞춘다. 채널과 토큰은 핸들러 밖에서 만들어 `move`로 들여보낸다.

- [ ] Probe D·D2를 두 버전으로 돌린다. **v0.80.0에서 시간 예산이 부족하면 Probe A·B를 우선한다**(게이트 결정이 거기 달려 있다). 돌리지 못한 칸은 표에 **`미실측`**이라고 적는다 — 추측으로 채우지 않는다.

- [ ] **이 계획 파일의 「Task 0 스파이크 결과」 절을 채운다.** 판단이 아니라 관찰을 적고, 마지막에 뒤 태스크를 위한 결론 (a)–(i)를 적는다.

- [ ] **되돌린다:** `crates/hatchet-integration-tests/tests/engine/spike_p3.rs` 삭제, `tests/engine.rs`의 `spike_p3` 모듈 선언 삭제, `crates/hatchet-client/tests/spike_p3_gzip.rs`가 남아 있지 않은지 확인. 확인:
  ```sh
  git status --porcelain
  ```
  → `docs/plans/2026-09-23-p3-sticky-idempotency-rate-limits.md` 하나만 바뀌어 있어야 한다.

- [ ] 남은 컨테이너가 없는지 본다:
  ```sh
  docker ps -a --filter label=hatchet-rs-it --format '{{.Names}}\t{{.Status}}'
  ```

- [ ] 전체 검사:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
  cargo test --workspace --all-features --locked 2>&1 | tail -5
  ```

- [ ] `git add -A`

---

## Task 0 스파이크 결과

> **채우는 규칙:** 관찰만 적는다. 돌리지 못한 칸은 `미실측`. `ACCEPTED`/`REJECTED`는 `PutWorkflow`의 응답이고, 그 아래 행동 표가 **실제로 무슨 일이 일어났는지**다. 수용과 동작을 절대 한 줄에 섞지 않는다.

실행: `HATCHET_LITE_VERSION=<v> cargo test -p hatchet-integration-tests --locked -- --ignored spike_p3 --test-threads=1 --nocapture`,
두 버전 각각 9개 프로브 전부 통과(v0.107.0 280s, v0.80.0 293s). 애매했던 세 프로브(D·D2·A3)는
관찰을 실행 id로 짝짓고 대조군을 넣어 두 버전에서 다시 돌렸다.

### Probe E — 목 엔진이 압축에 대해 보는 것 (Docker 불필요)

| 관찰 | 값 |
|---|---|
| `Call.metadata`의 키 목록 | `grpc-timeout`, `te`, `content-type`, `grpc-encoding`, `grpc-accept-encoding`, `authorization`, `user-agent` |
| 기본 클라이언트의 `grpc-encoding` | `Some("gzip")` |
| 기본 클라이언트의 `grpc-accept-encoding` | `Some("gzip,identity")` |

`MetadataMap`에 `keys()`는 없다 — `iter()`가 `KeyAndValueRef`를 준다.

### Probe A — `PutWorkflow` 수용 여부

| 모양 | v0.107.0 | v0.80.0 |
|---|---|---|
| control | ACCEPTED | ACCEPTED |
| `sticky = SOFT` | ACCEPTED | ACCEPTED |
| `sticky = HARD` | ACCEPTED | ACCEPTED |
| `idempotency` TTL 60s | ACCEPTED | ACCEPTED |
| `idempotency` STATUS 10s | ACCEPTED | ACCEPTED |
| `idempotency` method 없음 | ACCEPTED | ACCEPTED |
| `idempotency` `ttl_ms = 0` | REJECTED `InvalidArgument` — `'CreateWorkflowVersionOpts.Idempotency.TTLMs': on condition 'required'` | ACCEPTED |
| `idempotency` 깨진 CEL | REJECTED `InvalidArgument` — `'…Idempotency.Expression': Invalid CEL expression` | ACCEPTED |
| `idempotency` 빈 식 | REJECTED `InvalidArgument` — `'…Idempotency.Expression': on condition 'required'` | ACCEPTED |
| `idempotency` over `additional_metadata` | ACCEPTED | ACCEPTED |
| rate limit 정적 `key`+`units` (키 미등록) | REJECTED `Internal: An internal error occurred.` (details 없음) | 같음 |
| rate limit 동적, `key = ""` (Go 모양) | REJECTED `InvalidArgument` — `'…Tasks[0].RateLimits[0].Key': on condition 'required'` | 같음 |
| rate limit 동적, `key = 식` (Python 모양) | ACCEPTED | ACCEPTED |
| rate limit `key_expr`만(상한 식 없음) | REJECTED — 그 요청의 `key`도 비어 있었으므로 `Key: required`로 걸린다(상한 식의 필요 여부를 가리지 못함 → Probe A3가 가린다) | 같음 |
| rate limit `key` + `key_expr` 동시 | ACCEPTED | ACCEPTED |

### Probe A3 — 속도 제한 모양별 등록(모두 `key`가 비어 있지 않다)

| 모양 | v0.107.0 | v0.80.0 |
|---|---|---|
| 정적, 키를 `PutRateLimit`으로 먼저 등록 | ACCEPTED | ACCEPTED |
| 정적, 키를 등록하지 않음 | REJECTED `Internal: An internal error occurred.` | REJECTED `Internal: An internal error occurred.` |
| 정적 + `duration`, 키를 등록하지 않음 | REJECTED `Internal` | REJECTED `Internal` |
| Python 모양 전체(`key`=식, `key_expr`, `units_expr`, `limit_values_expr`, `duration`) | ACCEPTED | ACCEPTED |
| `key_expr` + `key`, `limit_values_expr` 없음 | ACCEPTED | ACCEPTED |
| `key_expr` + `key` + 상한 식, `units_expr` 없음 | ACCEPTED | ACCEPTED |
| 상한 식만(등록 안 된 정적 키 + `limit_values_expr`) | ACCEPTED | ACCEPTED |
| `key_expr`이 깨진 CEL | REJECTED `InvalidArgument` — `'…RateLimits[0].KeyExpr': Invalid CEL expression` | REJECTED `InvalidArgument` — 같은 메시지 |

엔진의 등록 규칙(두 버전 공통):
1. `key`는 **언제나** 비어 있으면 안 된다.
2. `key_expr`은 있으면 유효한 CEL이어야 한다(**두 버전 모두** — 멱등성 CEL과 달리 v0.80.0도 이것은 검사한다).
3. **순수 정적**(상한 식 없음) 제한의 키가 `PutRateLimit`으로 올라 있지 않으면 `Internal`(설명 없는 불투명 오류)로 거절된다. 먼저 올리면 같은 요청이 통과한다.
4. `limit_values_expr`이 있으면 등록되지 않은 키도 통과한다.
5. `limit_values_expr`·`units_expr`은 등록 단계에서는 **선택**이다(Python의 "CEL 키에는 상한이 필요하다"는 클라이언트 규칙이지 엔진 규칙이 아니다).

### Probe A2 — `PutRateLimit` 수용 여부

| 호출 | v0.107.0 | v0.80.0 |
|---|---|---|
| 첫 등록 (`limit=1`, MINUTE) | ACCEPTED | ACCEPTED |
| 같은 키 재등록 (`limit=5`) | ACCEPTED | ACCEPTED |
| 같은 키 다른 duration | ACCEPTED | ACCEPTED |
| `limit = 0` | ACCEPTED | ACCEPTED |
| `limit = -1` | ACCEPTED | ACCEPTED |
| 빈 키 | REJECTED `InvalidArgument: key is required` | 같음 |

### Probe B — 멱등성의 실제 동작

`input.id`에 `ttl_ms = 8000`, `method = TTL`. 워커는 SDK로 등록하고 같은 이름에 원시 `PutWorkflow`로 멱등성만 얹었다.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 두 번째 트리거의 결과 | **오류** | **새 실행 id**(조용히 무시) |
| 오류라면 gRPC code와 메시지 | `AlreadyExists` / `idempotency key collision` | 해당 없음 |
| details의 유무와 `type_url` | 121바이트 `google.rpc.Status`(code=6, 같은 메시지), `details[0].type_url = "type.googleapis.com/v1.IdempotencyCollisionError"` | 없음 |
| details에서 읽히는 기존 실행 id | 필드 1만 실려 있고 첫 실행 id와 일치(`colliding_run_external_id`는 **비어 있다**) | 해당 없음 |
| 다른 키(대조군)의 결과 | ACCEPTED | ACCEPTED |
| TTL(8s) 경과 뒤의 결과 | ACCEPTED, **첫 실행과 다른 id** | ACCEPTED |
| 핸들러가 돈 횟수 | 3 (`["same","other","same"]`) | 4 |
| CEL 루트로 `additional_metadata`가 먹히는가 | **그렇다** — `additional_metadata.order`로 같은 값 두 번이 충돌, 다른 값은 통과 | 아니다(전부 통과) |
| `ttl_ms = 0` 워크플로의 동작 | 등록이 거절되므로 해당 없음 | 등록은 되지만 멱등성이 걸리지 않는다 |

v0.107.0 충돌 details 원문(hex):

```
080612196964656d706f74656e6379206b657920636f6c6c6973696f6e1a5a0a30747970652e676f6f676c65617069732e636f6d2f76312e4964656d706f74656e6379436f6c6c6973696f6e4572726f7212260a2462653636306539332d653538632d343530652d623162332d353865373062363562636237
```

### Probe C — 속도 제한의 실제 동작

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 정적: 관찰 창에서 `limited`가 돈 횟수 | 2회 트리거 중 **1회** | 2회 트리거 중 **1회** |
| 정적: 대조군 `free`가 돌았는가 | 돌았다 | 돌았다 |
| 동적 Go 모양(`key=""`) | **등록이 거절되어 실측 불가** — 제한 없는 옛 버전이 남아 3회 전부 돌았다(대조군) | 같음 |
| 동적 Python 모양(`key=식`): 같은 키 2회 중 몇 번 | **1회** | **1회** |
| 동적: 다른 키(대조군)가 돌았는가 | 돌았다 | 돌았다 |
| 동적에 `PutRateLimit` 상한이 필요한가 | **아니다** — 상한 등록 없이 `limit_values_expr`만으로 물었다 | 아니다 |

### Probe D — sticky의 실제 동작 (워커 둘, 실행 id로 짝지음, 실행 4회씩)

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| sticky 없음(대조군): `first`/`second`가 같은 워커였는가 | 4회 중 **2회만** 같음(2회는 갈렸다) | 4회 **전부 갈렸다**(매번 다른 워커) |
| `SOFT`: 같은 워커였는가 | **4/4 같음** | **4/4 같음** |
| `HARD`: 같은 워커였는가 | **4/4 같음** | **4/4 같음**(네 실행 모두 워커 `b`) |
| 워커가 사라졌을 때 `HARD`의 행동 | `first`가 돈 워커를 graceful shutdown 시키면 `second`는 **40초 동안 돌지 않았고** 실행도 끝나지 않았다(다른 워커가 같은 action을 서비스하고 있는데도) | 같음(40초 동안 아무것도 돌지 않았다) |

### Probe D2 — 하위 실행의 `desired_worker_id`

부모는 워커 `a`에만 등록, 하위 셋(`shared` = 양쪽 등록·sticky 없음, `stickyc` = 양쪽 등록·자기 정의에 `SOFT`, `onlyb` = 워커 `b`에만 등록)을 각각 **`a`에 핀 고정한 것과 고정하지 않은 대조군** 두 번씩 원시 `TriggerWorkflow`로 띄운다.

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 하위 실행이 전부 돌았는가 | 6/6 돌았다 | 6/6 돌았다 |
| `shared`(sticky 없음) 핀 고정 | `a`·`b` 한 번씩(고정한 쪽이 먼저 트리거되고 `a`에서 돌았다 — 정황이지 증명은 아니다) | **둘 다 `b`** — 핀이 먹히지 않았다 |
| `stickyc`(자기 정의에 SOFT) 핀 고정 | `a`·`b` 한 번씩 | `a`·`b` 한 번씩 |
| 그 워커에 없는 하위 워크플로(`onlyb`)를 가리켰을 때 | **그대로 돌았다** — 두 번 다 `b`에서. 대기도 실패도 없다 | 같음 |

v0.80.0의 `shared`가 두 번 다 `b`에서 돈 것은 proto 주석("requires the workflow definition to have a sticky strategy")과 맞는다 — sticky 전략이 없는 하위 워크플로에서는 `desired_worker_id`가 버려진다. v0.107.0에서 같은 결론을 내리기에는 관찰이 모자란다(**부분 실측**).

### 결론 (뒤 태스크가 이 줄들을 근거로 삼는다)

- **(a) sticky 수용:** `sticky = SOFT`·`HARD` 모두 두 버전에서 `PutWorkflow`가 받는다. **Task 1에 버전 게이트가 필요 없다.**
- **(b) sticky 동작:** 두 버전 모두 `SOFT`에서 한 실행의 두 작업이 **4/4 같은 워커**에 붙었고, 대조군(sticky 없음)은 v0.80.0에서 4/4, v0.107.0에서 2/4 갈렸다 → **대조군을 낀 `SOFT` 테스트가 두 버전에서 성립한다.** `HARD`는 v0.107.0에서 4/4 같음. **워커가 사라지면 `HARD`는 다른 워커로 넘어가지 않고 실행이 멈춘다** — Task 9는 이것을 그대로 고정하고, rustdoc에 "HARD는 그 워커가 사라지면 실행이 멈춘다"를 적는다.
- **(c) `desired_worker_id`:** 엔진은 **그 워커에 등록되지 않은 하위 워크플로를 가리켜도 조용히 다른 워커에서 돌린다**(두 버전 모두, 대기도 오류도 없다). → Task 6은 Go의 "이 워커에 등록되지 않았다" 가드를 **넣지 않아도 실행이 멈추지 않는다**. 다만 사용자가 sticky를 요청했는데 엔진이 조용히 무시하는 결과가 되므로, 가드는 "영영 대기를 막기 위해"가 아니라 "조용한 무시를 막기 위해" 넣는 선택이다(Task 6에서 판단). v0.80.0은 하위 워크플로 정의에 sticky가 없으면 `desired_worker_id`를 버린다 → `RunOpts::sticky()`의 rustdoc은 **하위 워크플로에도 sticky를 달아야 한다**고 적는다.
- **(d) 멱등성 수용과 동작:** v0.107.0은 등록도 검증하고(아래 (h)) 동작도 한다: 두 번째 트리거가 `AlreadyExists` + `google.rpc.Status` details(`type.googleapis.com/v1.IdempotencyCollisionError`, 필드 1 = 기존 실행 id, 필드 2는 비어 있다)로 거절되고, TTL이 지나면 풀리며, `additional_metadata`도 CEL 루트로 쓸 수 있다. **v0.80.0은 등록을 받고 전부 무시한다** — 중복 실행이 그냥 생긴다. → Task 3의 `IdempotencyCollision`은 `existing_run_id`만 실제로 채워지고 `colliding_run_id`는 빈 문자열로 온다(그래도 proto에 있으니 들고 간다).
- **(e) 동적 속도 제한의 와이어:** **Python 모양이다.** Go 모양(`key = ""`)은 **두 버전 모두 `PutWorkflow`가 거절한다**(`'RateLimits[0].Key': on condition 'required'`). Python 모양(`key`에도 식을 넣는다)은 받아들여지고 **실제로 문다**(같은 키 2회 중 1회, 다른 키는 돈다), `PutRateLimit` 상한 등록도 필요 없다. → Task 4의 `RateLimit::to_proto`는 동적일 때 `key = key_expr`를 채운다(「Corrections」 5번의 기본값 "Go 모양"을 **뒤집는다**). **정적 제한은 지금 그대로 Go 모양이지만**, 키가 `PutRateLimit`에 올라 있지 않으면 `Internal`로 거절되므로 rustdoc·README에 "정적 키는 먼저 `rate_limits().put(..)`으로 올려야 한다"를 적고, 합격 기준 9a는 그 순서를 지킨다.
- **(f) `PutRateLimit`:** 두 버전 모두 동작한다 — 같은 키 재등록(상한·duration 변경)도, `limit = 0`·`-1`도 받는다. 빈 키만 `InvalidArgument: key is required`. → **Task 5는 그대로 간다**(후퇴 계획 불필요). `RateLimitsClient::put`은 빈 키를 `Error::InvalidArgument`로 먼저 막는 편이 낫다.
- **(g) 버전 게이트: 필요하다 — 멱등성에만.** v0.80.0은 `idempotency`를 조용히 무시한다(최악의 실패 모양). → **Task 8을 한다**: `Idempotency`가 붙은 선언을 워커가 등록할 때, 엔진 버전이 v0.107.0 미만이면 **등록 시점에 명확한 오류**. sticky·속도 제한·`PutRateLimit`에는 게이트가 필요 없다(두 버전에서 같게 동작한다). 정확한 하한은 이 스파이크가 실측한 두 점(v0.80.0 = 무시, v0.107.0 = 동작) 사이 어디인지 모른다 → **게이트 값은 v0.107.0**으로 두고, "그 사이의 어느 버전에서 들어왔는지는 실측하지 않았다"를 주석에 남긴다.
- **(h) `ttl_ms = 0`과 깨진 CEL:** v0.107.0이 **둘 다 등록 단계에서 거절한다**(`TTLMs: required`, `Expression: Invalid CEL expression`, 빈 식은 `Expression: required`). v0.80.0은 전부 받는다(무시하므로 의미 없다). → **Task 2의 검증은 fail-closed 그대로 둔다**: 빈 식·0 기간을 `Error::InvalidDeclaration`으로 막는 것은 v0.107.0의 동작을 그대로 옮긴 것이고, v0.80.0에서도 조용한 무시를 한 겹 더 막아 준다. CEL 자체의 유효성은 우리가 검사하지 않는다(엔진이 한다).
- **(i) gzip 관찰 가능성:** `Call.metadata`가 `grpc-encoding`·`grpc-accept-encoding`을 그대로 들고 있다. → **Task 7은 목 엔진을 확장하지 않는다.** `gzip(false)`일 때 `grpc-encoding`이 없고 `grpc-accept-encoding`에는 여전히 `gzip`이 있는 것을 `Call.metadata`로 단언한다.

---

### Task 1: `StickyStrategy`와 `Workflow::sticky` / `TaskBuilder::sticky` (합격 기준 1)

**왜:** 등록 와이어의 필드 10. sticky는 **워크플로 수준 필드**이므로 이 SDK에서는 `WorkflowOptions`에 들어가고, 단독 작업은 자기 암시적 워크플로에 단다. Task 6의 하위 실행 sticky는 **이것이 먼저 있어야** 의미가 있다(proto 주석: `desired_worker_id`는 "requires the workflow definition to have a sticky strategy").

**Files**
- modify: `crates/hatchet-client/src/declare/options.rs` (`StickyStrategy`)
- modify: `crates/hatchet-client/src/declare/task.rs` (`WorkflowOptions.sticky`, `TaskBuilder::sticky`)
- modify: `crates/hatchet-client/src/declare/workflow.rs` (`Workflow::sticky`, `to_request`)
- modify: `crates/hatchet-client/src/declare/mod.rs`, `crates/hatchet-client/src/lib.rs` (재노출)

- [ ] **Task 0의 결론 (a)를 먼저 읽는다.** v0.80.0이 `sticky`를 거부했다면 Task 8이 게이트를 만들어야 한다는 뜻이고, 이 태스크의 코드는 그대로 간다.

- [ ] 실패하는 테스트부터. `crates/hatchet-client/src/declare/options.rs`의 `mod tests` 끝에:
  ```rust
  #[test]
  fn every_sticky_strategy_maps_to_its_proto_value() {
      assert_eq!(StickyStrategy::Soft.to_proto(), v1::StickyStrategy::Soft as i32);
      assert_eq!(StickyStrategy::Hard.to_proto(), v1::StickyStrategy::Hard as i32);
  }
  ```

- [ ] 그리고 `crates/hatchet-client/src/declare/workflow.rs`의 `mod tests`에(합격 기준 1):
  ```rust
  #[test]
  fn a_sticky_workflow_carries_its_strategy() {
      let request = Workflow::new("pipeline")
          .sticky(StickyStrategy::Hard)
          .task(&task("work"))
          .into_def()
          .to_request("dev_")
          .unwrap();
      assert_eq!(request.sticky, Some(v1::StickyStrategy::Hard as i32));
  }

  #[test]
  fn a_workflow_without_sticky_leaves_the_field_unset() {
      let request = Workflow::new("pipeline")
          .task(&task("work"))
          .into_def()
          .to_request("dev_")
          .unwrap();
      assert_eq!(request.sticky, None);
  }

  #[test]
  fn a_standalone_task_carries_its_own_sticky_strategy() {
      let solo = TaskBuilder::<(), ()>::new("solo")
          .sticky(StickyStrategy::Soft)
          .handler(|_ctx, _input| async { Ok(()) });
      let request = solo.into_def().to_request("dev_").unwrap();
      assert_eq!(request.sticky, Some(v1::StickyStrategy::Soft as i32));
  }

  #[test]
  fn sticky_on_a_task_inside_a_workflow_is_a_standalone_only_option() {
      let work = TaskBuilder::<(), ()>::new("work")
          .sticky(StickyStrategy::Hard)
          .handler(|_ctx, _input| async { Ok(()) });
      let error = Workflow::new("pipeline")
          .task(&work)
          .into_def()
          .to_request("dev_")
          .unwrap_err();
      assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
      assert!(error.to_string().contains("standalone-only"), "{error}");
  }
  ```
  **주의:** `into_def()`가 이 크레이트에서 `WorkflowDef`를 얻는 실제 이름인지 `declare/workflow.rs`의 기존 테스트를 읽고 맞춘다(P1·P2 테스트가 쓰는 헬퍼를 그대로 쓴다 — 같은 `mod tests`에 `task(&str)` 헬퍼가 이미 있다). `StickyStrategy`는 `use crate::{…, StickyStrategy}`로 들여온다.

- [ ] 돌려서 실패를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare:: 2>&1 | tail -10
  ```
  → `no method named \`sticky\``.

- [ ] 구현 1 — `crates/hatchet-client/src/declare/options.rs`의 `ConcurrencyLimitStrategy` 바로 뒤에:
  ```rust
  /// How a workflow's runs are pinned to the worker that started them.
  ///
  /// Set it with [`Workflow::sticky`](crate::Workflow::sticky), or with
  /// [`TaskBuilder::sticky`](crate::TaskBuilder::sticky) for a standalone
  /// task. It is also what makes
  /// [`RunOpts::sticky`](crate::RunOpts::sticky) meaningful on a child run:
  /// the engine's own comment on `desired_worker_id` says it "requires the
  /// workflow definition to have a sticky strategy".
  ///
  /// ```
  /// use hatchet_client::{StickyStrategy, Workflow, TaskBuilder};
  ///
  /// let load = TaskBuilder::<(), ()>::new("load").handler(|_ctx, _input| async { Ok(()) });
  /// let index = TaskBuilder::<(), ()>::new("index").handler(|_ctx, _input| async { Ok(()) });
  /// // Both tasks want the same machine's warm cache.
  /// let build = Workflow::new("build-index")
  ///     .sticky(StickyStrategy::Soft)
  ///     .task(&load)
  ///     .task(&index);
  /// # let _ = build;
  /// ```
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub enum StickyStrategy {
      /// Prefer the worker that ran the first task of the run, and fall back
      /// to another when it cannot be used.
      Soft,
      /// Only that worker may run the rest of the run.
      Hard,
  }

  impl StickyStrategy {
      pub(crate) fn to_proto(self) -> i32 {
          let proto = match self {
              Self::Soft => v1::StickyStrategy::Soft,
              Self::Hard => v1::StickyStrategy::Hard,
          };
          proto as i32
      }
  }
  ```
  **rustdoc의 `Soft`/`Hard` 설명은 Task 0의 결론 (b)로 고친다.** 위 문장은 proto의 이름에서 읽히는 기대일 뿐이므로, 실측이 다르면 **실측대로 다시 쓴다**(P2가 `cancel_if`에서 한 것과 같은 규칙: 문서는 관찰을 적는다).

- [ ] 구현 2 — `crates/hatchet-client/src/declare/task.rs`:
  - `WorkflowOptions`(`:51-59`)에 필드를 더한다: `pub(crate) sticky: Option<StickyStrategy>,`
  - `WorkflowOptions::is_empty`(`:62-70`)에 `&& self.sticky.is_none()`을 더한다.
  - 파일 머리의 `use super::{…}`에 `StickyStrategy`를 더한다.
  - `TaskBuilder`의 `default_priority`(`:371-374`) 뒤에:
    ```rust
    /// Pins this task's runs to one worker. Standalone registration only;
    /// inside a [`Workflow`](crate::Workflow), use
    /// [`Workflow::sticky`](crate::Workflow::sticky).
    ///
    /// ```
    /// use hatchet_client::{StickyStrategy, TaskBuilder};
    ///
    /// let warm = TaskBuilder::<(), ()>::new("warm")
    ///     .sticky(StickyStrategy::Soft)
    ///     .handler(|_ctx, _input| async { Ok(()) });
    /// # let _ = warm;
    /// ```
    pub fn sticky(mut self, strategy: StickyStrategy) -> Self {
        self.standalone.sticky = Some(strategy);
        self
    }
    ```
  - `TaskBuilder`의 구조체 rustdoc에 있는 standalone-only 목록(`:90-99`)에 `[`sticky`](TaskBuilder::sticky)`를 더한다.

- [ ] 구현 3 — `crates/hatchet-client/src/declare/workflow.rs`:
  - `Workflow::default_priority`(`:160-163`) 뒤에:
    ```rust
    /// Pins each run's tasks to one worker.
    ///
    /// ```
    /// use hatchet_client::{StickyStrategy, TaskBuilder, Workflow};
    ///
    /// let load = TaskBuilder::<(), ()>::new("load").handler(|_ctx, _input| async { Ok(()) });
    /// let build = Workflow::new("build").sticky(StickyStrategy::Hard).task(&load);
    /// # let _ = build;
    /// ```
    pub fn sticky(mut self, strategy: StickyStrategy) -> Self {
        self.options.sticky = Some(strategy);
        self
    }
    ```
  - `to_request`(`:370-393`)의 구조체 리터럴에 `sticky: options.sticky.map(StickyStrategy::to_proto),`를 더한다(`default_priority` 줄 옆).
  - 파일 머리의 `use super::{…}`에 `StickyStrategy`를 더한다.

- [ ] 구현 4 — 재노출. `declare/mod.rs:13-15`의 `pub use options::{…}`에 `StickyStrategy`를 알파벳 순서로 더하고, `lib.rs:131-134`의 `pub use declare::{…}`에도 더한다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare:: 2>&1 | tail -5
  ```
  → `test result: ok.`

- [ ] 문서 예제가 컴파일되는지 본다:
  ```sh
  cargo test -p hatchet-client --doc 2>&1 | tail -5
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

### Task 2: `Idempotency`와 `Workflow::idempotency` / `TaskBuilder::idempotency` (합격 기준 2)

**왜:** 등록 와이어의 필드 15. **로드맵의 "top-level run의 멱등성 키"의 실체가 이것이다** — 실행마다 키를 넘기는 API가 아니라, 선언에 CEL 식을 달아 엔진이 입력에서 키를 계산한다(`TriggerWorkflowRequest`에 멱등성 키 필드가 없다는 것을 「사전 확인한 사실」에서 확인했다). 그 차이를 문서가 분명히 말해야 한다.

**Files**
- create: `crates/hatchet-client/src/declare/idempotency.rs`
- modify: `crates/hatchet-client/src/declare/{mod.rs,task.rs,workflow.rs}`, `crates/hatchet-client/src/lib.rs`

- [ ] **Task 0의 결론 (d)·(h)를 먼저 읽는다.** 아래 코드는 (1) `method`를 언제나 채워 보내고, (2) 빈 식과 0 기간을 `Error::InvalidDeclaration`으로 막는 것을 기본으로 한다. 결론 (h)가 "`ttl_ms = 0`도 의미가 있다"고 밝히면 **0 기간 거부만 빼고** 나머지는 그대로 간다. 결론 (d)가 "v0.80.0은 조용히 무시한다"면 Task 8이 게이트를 만든다 — **이 태스크는 그대로 진행한다**.

- [ ] 실패하는 테스트부터. `crates/hatchet-client/src/declare/idempotency.rs`를 만들고 파일 끝의 `mod tests`를 먼저 쓴다:
  ```rust
  #[cfg(test)]
  mod tests {
      use super::*;
      use hatchet_proto::v1;

      #[test]
      fn a_ttl_config_sends_the_expression_the_window_and_the_method() {
          assert_eq!(
              Idempotency::ttl("input.order_id", Duration::from_secs(600)).to_proto(),
              v1::IdempotencyConfig {
                  expression: "input.order_id".to_string(),
                  ttl_ms: 600_000,
                  method: Some(v1::IdempotencyMethod::Ttl as i32),
              }
          );
      }

      #[test]
      fn a_status_config_sends_its_fallback_as_the_ttl() {
          assert_eq!(
              Idempotency::until_run_ends("input.order_id", Duration::from_secs(10)).to_proto(),
              v1::IdempotencyConfig {
                  expression: "input.order_id".to_string(),
                  ttl_ms: 10_000,
                  method: Some(v1::IdempotencyMethod::Status as i32),
              }
          );
      }

      #[test]
      fn sub_millisecond_windows_are_rounded_to_whole_milliseconds() {
          let config = Idempotency::ttl("input.id", Duration::from_micros(1_500));
          assert_eq!(config.to_proto().ttl_ms, 1);
      }

      #[test]
      fn an_empty_expression_is_invalid() {
          let reason = Idempotency::ttl("   ", Duration::from_secs(60))
              .validate()
              .unwrap_err();
          assert!(reason.contains("expression"), "{reason}");
      }

      #[test]
      fn a_zero_window_is_invalid() {
          let reason = Idempotency::ttl("input.id", Duration::ZERO)
              .validate()
              .unwrap_err();
          assert!(reason.contains("zero"), "{reason}");
      }

      #[test]
      fn a_window_longer_than_i64_milliseconds_saturates_rather_than_panicking() {
          let config = Idempotency::ttl("input.id", Duration::MAX);
          assert_eq!(config.to_proto().ttl_ms, i64::MAX);
      }
  }
  ```

- [ ] 돌려서 실패를 본다(컴파일 실패):
  ```sh
  cargo test -p hatchet-client --lib declare::idempotency 2>&1 | tail -10
  ```

- [ ] 구현한다. 같은 파일의 머리에:
  ```rust
  //! Idempotency: letting the engine compute a key from a run's input and
  //! refuse a second run that computes the same one.

  use std::time::Duration;

  use hatchet_proto::v1;

  /// How long an idempotency key stays claimed.
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub enum IdempotencyMethod {
      /// The key is released a fixed window after it was claimed.
      Ttl,
      /// The key is held until the run that claimed it reaches a terminal
      /// state, with the window as a cap on how long that can take.
      Status,
  }

  /// Makes the engine compute a key from each run's input and refuse a
  /// second run that computes the same one.
  ///
  /// The key is **not** something a caller passes per run — there is no
  /// idempotency key field on the trigger request. It is declared here, as a
  /// CEL expression the engine evaluates against the run's input, and a
  /// trigger whose key is already claimed fails with
  /// [`Error::IdempotencyCollision`](crate::Error::IdempotencyCollision)
  /// naming the run that holds it. This is the shape the official Go and
  /// Python SDKs have too.
  ///
  /// ```
  /// use std::time::Duration;
  ///
  /// use hatchet_client::{Idempotency, TaskBuilder};
  ///
  /// // One charge per order, however many times the caller retries.
  /// let charge = TaskBuilder::<(), ()>::new("charge")
  ///     .idempotency(Idempotency::ttl("input.order_id", Duration::from_secs(600)))
  ///     .handler(|_ctx, _input| async { Ok(()) });
  /// # let _ = charge;
  /// ```
  #[derive(Clone, Debug, PartialEq, Eq)]
  #[must_use = "an idempotency config does nothing until it is given to a declaration"]
  pub struct Idempotency {
      expression: String,
      window: Duration,
      method: IdempotencyMethod,
  }

  impl Idempotency {
      /// The key computed by `expression` is held for `window`, whatever
      /// happens to the run that claimed it.
      ///
      /// `expression` is CEL over the run's input, e.g. `"input.order_id"`.
      pub fn ttl(expression: impl Into<String>, window: Duration) -> Self {
          Self {
              expression: expression.into(),
              window,
              method: IdempotencyMethod::Ttl,
          }
      }

      /// The key computed by `expression` is held until the run that claimed
      /// it ends, and in no case longer than `fallback`.
      pub fn until_run_ends(expression: impl Into<String>, fallback: Duration) -> Self {
          Self {
              expression: expression.into(),
              window: fallback,
              method: IdempotencyMethod::Status,
          }
      }

      /// Checks that this configuration can be sent to the engine.
      pub(crate) fn validate(&self) -> Result<(), String> {
          if self.expression.trim().is_empty() {
              return Err("an idempotency expression must not be empty; it is CEL over the \
                          run's input, such as `input.order_id`"
                  .to_string());
          }
          if self.window.is_zero() {
              return Err("an idempotency window must not be zero; what the engine does with \
                          `ttl_ms = 0` is not documented, so the SDK refuses it rather than \
                          letting idempotency quietly not apply"
                  .to_string());
          }
          Ok(())
      }

      pub(crate) fn to_proto(&self) -> v1::IdempotencyConfig {
          let method = match self.method {
              IdempotencyMethod::Ttl => v1::IdempotencyMethod::Ttl,
              IdempotencyMethod::Status => v1::IdempotencyMethod::Status,
          };
          v1::IdempotencyConfig {
              expression: self.expression.clone(),
              ttl_ms: i64::try_from(self.window.as_millis()).unwrap_or(i64::MAX),
              // Always sent, as Go and Python both do, so the engine's own
              // default can never differ from what was declared.
              method: Some(method as i32),
          }
      }
  }
  ```

- [ ] `WorkflowOptions`에 얹는다(Task 1과 같은 자리):
  - `declare/task.rs`의 `WorkflowOptions`에 `pub(crate) idempotency: Option<Idempotency>,`와 `is_empty`의 `&& self.idempotency.is_none()`.
  - `TaskBuilder::sticky` 바로 뒤에:
    ```rust
    /// Makes the engine refuse a second run whose key matches a claimed one.
    /// Standalone registration only; inside a [`Workflow`](crate::Workflow),
    /// use [`Workflow::idempotency`](crate::Workflow::idempotency).
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use hatchet_client::{Idempotency, TaskBuilder};
    ///
    /// let send = TaskBuilder::<(), ()>::new("send-receipt")
    ///     .idempotency(Idempotency::until_run_ends("input.order_id", Duration::from_secs(60)))
    ///     .handler(|_ctx, _input| async { Ok(()) });
    /// # let _ = send;
    /// ```
    pub fn idempotency(mut self, idempotency: Idempotency) -> Self {
        self.standalone.idempotency = Some(idempotency);
        self
    }
    ```
    그리고 구조체 rustdoc의 standalone-only 목록에도 더한다.
  - `declare/workflow.rs`의 `Workflow::sticky` 뒤에 같은 모양의 `Workflow::idempotency`(rustdoc 예제는 `Workflow`로).
  - `to_request`에 `idempotency: options.idempotency.as_ref().map(Idempotency::to_proto),`.

- [ ] **검증을 붙인다.** `WorkflowDef::validate`의 워크플로 수준 `concurrency` 검사(`declare/workflow.rs:518-522`) 바로 뒤에:
  ```rust
  if let Some(idempotency) = &self.options.idempotency {
      idempotency.validate().map_err(|reason| {
          Error::InvalidDeclaration(format!("workflow `{name}`: {reason}"))
      })?;
  }
  ```

- [ ] 매핑·검증 테스트를 `declare/workflow.rs`의 `mod tests`에 더한다(합격 기준 2):
  ```rust
  #[test]
  fn an_idempotent_workflow_carries_its_config() {
      let request = Workflow::new("checkout")
          .idempotency(Idempotency::until_run_ends(
              "input.order_id",
              Duration::from_secs(600),
          ))
          .task(&task("charge"))
          .into_def()
          .to_request("dev_")
          .unwrap();
      assert_eq!(
          request.idempotency,
          Some(v1::IdempotencyConfig {
              expression: "input.order_id".to_string(),
              ttl_ms: 600_000,
              method: Some(v1::IdempotencyMethod::Status as i32),
          })
      );
  }

  #[test]
  fn an_empty_idempotency_expression_is_an_invalid_declaration_not_a_panic() {
      let error = Workflow::new("checkout")
          .idempotency(Idempotency::ttl("", Duration::from_secs(60)))
          .task(&task("charge"))
          .into_def()
          .to_request("dev_")
          .unwrap_err();
      assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
      assert!(error.to_string().contains("checkout"), "{error}");
  }
  ```

- [ ] 모듈 선언과 재노출: `declare/mod.rs`에 `mod idempotency;`와 `pub use idempotency::{Idempotency, IdempotencyMethod};`(알파벳 순서), `lib.rs`의 `pub use declare::{…}`에도.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare:: 2>&1 | tail -5
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```

- [ ] **목 엔진 테스트 하나.** `crates/hatchet-client/tests/worker.rs`에 sticky와 멱등성이 등록 요청에 실려 나가는지 보는 테스트를 더한다(기존 테스트의 이름·형태를 먼저 읽고 맞춘다):
  ```rust
  #[tokio::test]
  async fn registration_carries_sticky_and_idempotency() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let task = TaskBuilder::<(), ()>::new("charge")
          .sticky(StickyStrategy::Hard)
          .idempotency(Idempotency::ttl("input.order_id", Duration::from_secs(60)))
          .handler(|_ctx, _input| async { Ok(()) });
      let _worker = client.worker("w").register(&task).build().await.unwrap();

      let request = &engine.requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")[0];
      assert_eq!(request.sticky, Some(v1::StickyStrategy::Hard as i32));
      assert_eq!(
          request.idempotency.as_ref().map(|c| c.expression.as_str()),
          Some("input.order_id")
      );
  }
  ```
  `client_for`는 그 파일의 기존 헬퍼 이름으로 바꾼다.

- [ ] 태스크 검사(Task 1과 같은 네 줄) + `git add -A`.

---

### Task 3: 멱등성 충돌 오류 — `AlreadyExists` + `google.rpc.Status` details (합격 기준 4)

**왜:** Task 2가 없으면 멱등성은 반쪽이다. 충돌이 일반 `Error::Grpc(AlreadyExists)`로만 올라오면 호출자는 **어느 실행이 키를 쥐고 있는지** 알 수 없고, "이미 한 일이니 그 실행을 따라가면 된다"는 이 기능의 유일한 쓸모를 못 쓴다. Go도 이것 때문에 details를 디코딩한다(`pkg/client/admin.go:477-491`).

**Files**
- create: `crates/hatchet-client/src/collision.rs`
- modify: `crates/hatchet-client/src/error.rs`, `src/lib.rs`, `src/runs/mod.rs`, `src/runs/bulk.rs`, `src/context.rs`
- modify: `crates/hatchet-client/tests/worker.rs` 또는 새 `tests/idempotency.rs` (목 엔진 테스트)

- [ ] **Task 0의 결론 (d)를 먼저 읽는다.** 아래 코드는 (1) 충돌이 `AlreadyExists`로 오고 (2) details에 `type.googleapis.com/v1.IdempotencyCollisionError`가 실린다는 것을 전제로 한다. **실측이 다르면 상수와 분기를 실측대로 고친다**(구조는 그대로 쓴다). 실측에서 details가 전혀 오지 않았다면 이 태스크는 **목 엔진 테스트만으로 검증**되고, 그 사실을 README "Known limitations"와 rustdoc에 "이 엔진들에서는 details가 오지 않는 것을 관찰했다"로 적는다(Task 10).

- [ ] 실패하는 테스트부터. `crates/hatchet-client/src/collision.rs`를 만들고 `mod tests`를 먼저 쓴다:
  ```rust
  #[cfg(test)]
  mod tests {
      use super::*;
      use hatchet_proto::prost::Message as _;
      use tonic::{Code, Status, codegen::Bytes};

      fn status_with(type_url: &str, value: Vec<u8>) -> Status {
          let details = RpcStatus {
              code: Code::AlreadyExists as i32,
              message: "already exists".to_string(),
              details: vec![hatchet_proto::prost_types::Any {
                  type_url: type_url.to_string(),
                  value,
              }],
          };
          Status::with_details(
              Code::AlreadyExists,
              "already exists",
              Bytes::from(details.encode_to_vec()),
          )
      }

      #[test]
      fn a_single_collision_becomes_its_own_error() {
          let detail = v1::IdempotencyCollisionError {
              existing_run_external_id: "run-1".to_string(),
              colliding_run_external_id: "run-2".to_string(),
          };
          let error = from_trigger(Error::Grpc(Box::new(status_with(
              IDEMPOTENCY_TYPE_URL,
              detail.encode_to_vec(),
          ))));
          let Error::IdempotencyCollision(collision) = error else {
              panic!("{error:?}")
          };
          assert_eq!(collision.existing_run_id, "run-1");
          assert_eq!(collision.colliding_run_id, "run-2");
      }

      #[test]
      fn a_bulk_collision_keeps_the_runs_that_did_start() {
          let detail = v1::BulkTriggerIdempotencyCollisionError {
              successful_workflow_run_external_ids: vec!["run-1".to_string()],
              collisions: vec![v1::IdempotencyCollisionError {
                  existing_run_external_id: "run-0".to_string(),
                  colliding_run_external_id: "run-9".to_string(),
              }],
          };
          let error = from_trigger(Error::Grpc(Box::new(status_with(
              BULK_IDEMPOTENCY_TYPE_URL,
              detail.encode_to_vec(),
          ))));
          let Error::BulkIdempotencyCollision { started, collisions } = error else {
              panic!("{error:?}")
          };
          assert_eq!(started, vec!["run-1".to_string()]);
          assert_eq!(collisions.len(), 1);
          assert_eq!(collisions[0].existing_run_id, "run-0");
      }

      #[test]
      fn already_exists_without_details_stays_a_plain_grpc_error() {
          let error = from_trigger(Error::Grpc(Box::new(Status::already_exists("dedupe"))));
          assert!(matches!(error, Error::Grpc(_)), "{error:?}");
      }

      #[test]
      fn already_exists_with_details_of_another_type_stays_a_plain_grpc_error() {
          let error = from_trigger(Error::Grpc(Box::new(status_with(
              "type.googleapis.com/google.rpc.BadRequest",
              Vec::new(),
          ))));
          assert!(matches!(error, Error::Grpc(_)), "{error:?}");
      }

      #[test]
      fn another_code_is_never_touched_however_its_details_look() {
          let error = from_trigger(Error::Grpc(Box::new(Status::internal("boom"))));
          assert!(matches!(error, Error::Grpc(_)), "{error:?}");
      }

      #[test]
      fn details_that_do_not_decode_are_left_alone() {
          let error = from_trigger(Error::Grpc(Box::new(Status::with_details(
              Code::AlreadyExists,
              "already exists",
              Bytes::from_static(&[0xff, 0xff, 0xff, 0xff]),
          ))));
          assert!(matches!(error, Error::Grpc(_)), "{error:?}");
      }

      #[test]
      fn errors_that_are_not_grpc_pass_through() {
          let error = from_trigger(Error::Json("nope".to_string()));
          assert!(matches!(error, Error::Json(_)), "{error:?}");
      }

      #[test]
      fn the_message_names_both_runs() {
          let error = Error::IdempotencyCollision(IdempotencyCollision {
              existing_run_id: "run-1".to_string(),
              colliding_run_id: "run-2".to_string(),
          });
          let message = error.to_string();
          assert!(message.contains("run-1"), "{message}");
          assert!(message.contains("run-2"), "{message}");
      }
  }
  ```

- [ ] 돌려서 실패를 본다:
  ```sh
  cargo test -p hatchet-client --lib collision:: 2>&1 | tail -10
  ```

- [ ] 구현한다. `crates/hatchet-client/src/collision.rs`의 머리:
  ```rust
  //! Reading an idempotency collision out of a failed trigger.
  //!
  //! The engine reports one as gRPC `AlreadyExists` with a `google.rpc.Status`
  //! in the `grpc-status-details-bin` trailer, carrying a
  //! `v1.IdempotencyCollisionError` (or, for a bulk trigger, a
  //! `v1.BulkTriggerIdempotencyCollisionError`) as a `google.protobuf.Any`.
  //! Hatchet's `api-contracts/` do not vendor `google/rpc/status.proto`, and
  //! the only field that matters here is the repeated `Any`, so the wrapper is
  //! declared rather than generated.

  use hatchet_proto::prost::Message;
  use hatchet_proto::prost_types::Any;
  use hatchet_proto::v1;
  use tonic::Code;

  use crate::error::{Error, IdempotencyCollision};

  const IDEMPOTENCY_TYPE_URL: &str = "type.googleapis.com/v1.IdempotencyCollisionError";
  const BULK_IDEMPOTENCY_TYPE_URL: &str =
      "type.googleapis.com/v1.BulkTriggerIdempotencyCollisionError";

  /// The part of `google.rpc.Status` this needs. Unknown fields are skipped by
  /// prost, so a status carrying more than this decodes fine.
  #[derive(Clone, PartialEq, hatchet_proto::prost::Message)]
  #[prost_path = "::hatchet_proto::prost"]
  struct RpcStatus {
      #[prost(int32, tag = "1")]
      code: i32,
      #[prost(string, tag = "2")]
      message: ::hatchet_proto::prost::alloc::string::String,
      #[prost(message, repeated, tag = "3")]
      details: ::hatchet_proto::prost::alloc::vec::Vec<Any>,
  }

  /// Turns the error of a trigger call into a collision error when the engine
  /// said `AlreadyExists` and named the run that already holds the key.
  ///
  /// Anything else is handed straight back: a plain `AlreadyExists` is the
  /// engine's *deduplication* answer (a child key that was already used), not
  /// an idempotency collision, and must keep its own shape.
  pub(crate) fn from_trigger(error: Error) -> Error {
      let Error::Grpc(status) = &error else {
          return error;
      };
      if status.code() != Code::AlreadyExists {
          return error;
      }
      let Ok(rpc) = RpcStatus::decode(status.details()) else {
          return error;
      };
      for detail in &rpc.details {
          match detail.type_url.as_str() {
              IDEMPOTENCY_TYPE_URL => {
                  if let Ok(one) = v1::IdempotencyCollisionError::decode(&detail.value[..]) {
                      return Error::IdempotencyCollision(collision(&one));
                  }
              }
              BULK_IDEMPOTENCY_TYPE_URL => {
                  if let Ok(bulk) =
                      v1::BulkTriggerIdempotencyCollisionError::decode(&detail.value[..])
                  {
                      return Error::BulkIdempotencyCollision {
                          started: bulk.successful_workflow_run_external_ids,
                          collisions: bulk.collisions.iter().map(collision).collect(),
                      };
                  }
              }
              _ => {}
          }
      }
      error
  }

  fn collision(one: &v1::IdempotencyCollisionError) -> IdempotencyCollision {
      IdempotencyCollision {
          existing_run_id: one.existing_run_external_id.clone(),
          colliding_run_id: one.colliding_run_external_id.clone(),
      }
  }
  ```
  **`#[prost_path = "::hatchet_proto::prost"]`이 컴파일되지 않으면**(prost-derive의 이 속성은 0.14에서 지원되지만 파생 매크로 경로와 함께 쓸 때의 동작은 확인하지 않았다): `crates/hatchet-client/Cargo.toml`의 `[dependencies]`에 `prost.workspace = true`를 더하고, `#[derive(Clone, PartialEq, prost::Message)]` + `#[prost(…)]` 기본 경로로 바꾼다. 나머지 코드는 그대로다. **어느 쪽을 골랐는지 보고서에 적는다.**

- [ ] `crates/hatchet-client/src/error.rs`에 변형과 보조 구조체를 더한다. `Error::BulkTriggerMismatch` 바로 뒤:
  ```rust
      /// A trigger was refused because its idempotency key is already held by
      /// another run. The workflow declared the key with
      /// [`Workflow::idempotency`](crate::Workflow::idempotency) or
      /// [`TaskBuilder::idempotency`](crate::TaskBuilder::idempotency); no run
      /// was started by the call that got this.
      #[error(
          "a run with the same idempotency key already exists: {} (this trigger would have been {})",
          .0.existing_run_id,
          .0.colliding_run_id
      )]
      IdempotencyCollision(IdempotencyCollision),

      /// A [`run_many`](crate::Task::run_many) call in which some requests were
      /// refused on their idempotency key. The ones in `started` really were
      /// triggered.
      #[error(
          "a bulk trigger started {} run(s) and hit {} idempotency collision(s)",
          .started.len(),
          .collisions.len()
      )]
      BulkIdempotencyCollision {
          /// The runs the same call did start, in the engine's order.
          started: Vec<String>,
          /// One entry per refused request.
          collisions: Vec<IdempotencyCollision>,
      },
  ```
  그리고 `TaskFailure` 옆에:
  ```rust
  /// One idempotency-key collision, as the engine reported it.
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub struct IdempotencyCollision {
      /// The run that already holds the key.
      pub existing_run_id: String,
      /// The run the refused trigger would have created. The engine sends it
      /// too; the official Go SDK drops it.
      pub colliding_run_id: String,
  }
  ```

- [ ] 세 트리거 지점을 변환기에 통과시킨다. **각 지점의 현재 코드를 먼저 읽고** 아래대로 고친다:
  - `src/runs/mod.rs`의 `trigger`(`:612-626`): `.await?` 를
    ```rust
    .await
    .map_err(|status| crate::collision::from_trigger(Error::from(status)))?;
    ```
    로 바꾼다.
  - `src/runs/bulk.rs`의 `trigger_many`(`:82-88`): `.map_err(Error::from)`를 `.map_err(|status| crate::collision::from_trigger(Error::from(status)))`로 바꾼다. **`PartialBulkTrigger`로 감싸는 기존 로직은 그대로 둔다** — 충돌 오류도 "이미 시작한 id가 있으면 그것과 함께 돌려준다"는 같은 규칙을 받는다.
  - `src/context.rs`의 `trigger_child`(`:779-784`): `send(..).await?`의 결과에 같은 변환을 건다. `send`가 이미 `crate::Result`를 돌려주므로 `.map_err(crate::collision::from_trigger)?` 한 줄이면 된다.
- [ ] `src/lib.rs`에 `mod collision;`을 더하고(알파벳 순서), `pub use error::{Error, IdempotencyCollision, Result, TaskFailure};`로 재노출을 넓힌다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib collision:: 2>&1 | tail -5
  cargo test -p hatchet-client --lib 2>&1 | tail -5
  ```

- [ ] **목 엔진 테스트(합격 기준 4).** `crates/hatchet-client/tests/` 아래 기존 파일 하나(트리거를 다루는 것)를 읽고 그 모양에 맞춰 세 테스트를 더한다. 목에 오류를 주입하는 법은 **이미 있다** — `MockEngine::fail_next("TriggerWorkflow", status)`:
  ```rust
  #[tokio::test]
  async fn an_idempotency_collision_is_its_own_error() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let detail = v1::IdempotencyCollisionError {
          existing_run_external_id: "run-1".to_string(),
          colliding_run_external_id: "run-2".to_string(),
      };
      engine.fail_next("TriggerWorkflow", collision_status(&detail));

      let task = TaskBuilder::<(), ()>::new("charge").handler(|_ctx, _input| async { Ok(()) });
      let error = task
          .run_no_wait(&client, &(), RunOpts::default())
          .await
          .unwrap_err();
      let Error::IdempotencyCollision(collision) = error else {
          panic!("{error:?}")
      };
      assert_eq!(collision.existing_run_id, "run-1");
  }
  ```
  `collision_status`는 이 테스트 파일이 스스로 만든다(위 `mod tests`의 `status_with`와 같은 `RpcStatus` 선언을 테스트 파일에도 둔다 — 크레이트 내부 타입은 통합 테스트에서 보이지 않는다). 나머지 둘: **details 없는 `AlreadyExists`는 `Error::Grpc`로 남는다**, **대량 트리거(`run_many`)의 충돌은 `BulkIdempotencyCollision`이다**(`fail_next("BulkTriggerWorkflow", …)`). RPC 이름은 `crates/hatchet-testkit/src/services.rs`에서 실제로 기록하는 문자열을 확인해 맞춘다.

- [ ] 태스크 검사 + `git add -A`.

---

### Task 4: 동적 속도 제한 — `RateLimitDuration`, `RateLimit::dynamic` (합격 기준 3)

**왜:** README 로드맵의 "Rate-limit *expressions*" 항목 그 자체. 정적 제한은 상한을 먼저 `PutRateLimit`으로 올려 둬야 하지만, 동적 제한은 `limit_values_expr`가 상한까지 식으로 주므로 **선언만으로 완결된다** — 테넌트별·사용자별 제한을 쓰는 유일한 길이다.

**Files**
- modify: `crates/hatchet-client/src/declare/options.rs`
- modify: `crates/hatchet-client/src/declare/workflow.rs` (검증)
- modify: `crates/hatchet-client/src/declare/mod.rs`, `src/lib.rs` (재노출)

- [ ] **Task 0의 결론 (e)를 먼저 읽는다.** 아래 코드는 **Go 모양**(`key: ""`, 식은 `key_expr`에만)을 기본으로 한다. 실측에서 Go 모양이 물지 않고 Python 모양(`key`에도 식)이 물었다면, `to_proto`에서 `key: self.key_expr.clone().unwrap_or_default()`로 바꾸고 **아래 단위 테스트의 기대값도 함께 바꾼다**. 둘 다 물지 않았다면 동적 제한은 이 엔진들에서 동작하지 않는 것이므로, 공개 API는 그대로 두되 **rustdoc·README에 "두 지원 엔진에서 실제로 적용되는 것을 확인하지 못했다"는 관찰을 적고** 통합 테스트(기준 9)는 정적 제한만으로 만족시킨다.

- [ ] 실패하는 테스트부터. `crates/hatchet-client/src/declare/options.rs`의 `mod tests`에(기존 `static_rate_limit_maps_key_and_units`는 **그대로 둔다** — 정적 와이어가 바뀌지 않았다는 증거다):
  ```rust
  #[test]
  fn a_dynamic_rate_limit_maps_every_expression_and_the_window() {
      let limit = RateLimit::dynamic("input.tenant")
          .units_expr("input.cost")
          .limit_expr("5")
          .duration(RateLimitDuration::Minute);
      assert_eq!(
          limit.to_proto(),
          v1::CreateTaskRateLimit {
              key: String::new(),
              units: None,
              key_expr: Some("input.tenant".to_string()),
              units_expr: Some("input.cost".to_string()),
              limit_values_expr: Some("5".to_string()),
              duration: Some(v1::RateLimitDuration::Minute as i32),
          }
      );
  }

  #[test]
  fn a_static_rate_limit_may_also_take_a_units_expression_and_a_window() {
      let limit = RateLimit::new("github-api", 2)
          .units_expr("input.cost")
          .duration(RateLimitDuration::Hour);
      let proto = limit.to_proto();
      assert_eq!(proto.key, "github-api");
      assert_eq!(proto.units, Some(2));
      assert_eq!(proto.units_expr, Some("input.cost".to_string()));
      assert_eq!(proto.duration, Some(v1::RateLimitDuration::Hour as i32));
      assert_eq!(proto.key_expr, None);
  }

  #[test]
  fn every_rate_limit_duration_maps_to_its_proto_value() {
      use RateLimitDuration::*;
      for (ours, theirs) in [
          (Second, v1::RateLimitDuration::Second),
          (Minute, v1::RateLimitDuration::Minute),
          (Hour, v1::RateLimitDuration::Hour),
          (Day, v1::RateLimitDuration::Day),
          (Week, v1::RateLimitDuration::Week),
          (Month, v1::RateLimitDuration::Month),
          (Year, v1::RateLimitDuration::Year),
      ] {
          assert_eq!(ours.to_proto(), theirs as i32);
      }
  }

  #[test]
  fn a_dynamic_rate_limit_without_a_limit_expression_is_invalid() {
      let reason = RateLimit::dynamic("input.tenant").validate().unwrap_err();
      assert!(reason.contains("limit_expr"), "{reason}");
  }

  #[test]
  fn a_static_rate_limit_needs_no_limit_expression() {
      assert!(RateLimit::new("github-api", 1).validate().is_ok());
  }

  #[test]
  fn an_empty_static_key_is_invalid() {
      let reason = RateLimit::new("  ", 1).validate().unwrap_err();
      assert!(reason.contains("key"), "{reason}");
  }
  ```

- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib declare::options 2>&1 | tail -10`.

- [ ] 구현한다. `RateLimit`(`options.rs:153-176`)을 통째로 바꾼다:
  ```rust
  /// The window a rate limit's allowance refills over.
  ///
  /// The engine's own default when nothing is sent was not measured; the
  /// official Go SDK leaves it unset too, and the official Python SDK always
  /// sends `MINUTE`.
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub enum RateLimitDuration {
      /// Per second.
      Second,
      /// Per minute.
      Minute,
      /// Per hour.
      Hour,
      /// Per day.
      Day,
      /// Per week.
      Week,
      /// Per month.
      Month,
      /// Per year.
      Year,
  }

  impl RateLimitDuration {
      pub(crate) fn to_proto(self) -> i32 {
          let proto = match self {
              Self::Second => v1::RateLimitDuration::Second,
              Self::Minute => v1::RateLimitDuration::Minute,
              Self::Hour => v1::RateLimitDuration::Hour,
              Self::Day => v1::RateLimitDuration::Day,
              Self::Week => v1::RateLimitDuration::Week,
              Self::Month => v1::RateLimitDuration::Month,
              Self::Year => v1::RateLimitDuration::Year,
          };
          proto as i32
      }
  }

  /// How much of a rate limit one run of a task consumes.
  ///
  /// Two kinds, and a task may carry several of either:
  ///
  /// * [`new`](RateLimit::new) names a **static** limit — one the tenant
  ///   already has, which
  ///   [`RateLimitsClient::put`](crate::RateLimitsClient::put) creates or
  ///   raises. Without that upsert there is no allowance to spend.
  /// * [`dynamic`](RateLimit::dynamic) computes the key from the run's input
  ///   with CEL, which is how one limit per tenant or per user is expressed.
  ///   A dynamic limit must also say what the allowance *is*, with
  ///   [`limit_expr`](RateLimit::limit_expr) — there is no stored limit to
  ///   look up for a key nobody registered. A dynamic limit without one is an
  ///   [`Error::InvalidDeclaration`](crate::Error::InvalidDeclaration) at
  ///   registration, which is the rule the official Python SDK enforces too;
  ///   the official Go SDK does not check it at all.
  ///
  /// ```
  /// use hatchet_client::{RateLimit, RateLimitDuration, TaskBuilder};
  ///
  /// let call_api = TaskBuilder::<(), ()>::new("call-api")
  ///     // Five calls per customer per minute, whoever the customer is.
  ///     .rate_limit(
  ///         RateLimit::dynamic("input.customer_id")
  ///             .limit_expr("5")
  ///             .duration(RateLimitDuration::Minute),
  ///     )
  ///     .handler(|_ctx, _input| async { Ok(()) });
  /// # let _ = call_api;
  /// ```
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub struct RateLimit {
      key: String,
      key_expr: Option<String>,
      units: Option<u32>,
      units_expr: Option<String>,
      limit_expr: Option<String>,
      duration: Option<RateLimitDuration>,
  }

  impl RateLimit {
      /// Each run consumes `units` of the rate limit named `key`, which must
      /// already exist on the tenant.
      pub fn new(key: impl Into<String>, units: u32) -> Self {
          Self {
              key: key.into(),
              key_expr: None,
              units: Some(units),
              units_expr: None,
              limit_expr: None,
              duration: None,
          }
      }

      /// Takes the limit's key from a CEL expression over the run's input,
      /// such as `"input.customer_id"`. Needs
      /// [`limit_expr`](RateLimit::limit_expr).
      pub fn dynamic(key_expr: impl Into<String>) -> Self {
          Self {
              key: String::new(),
              key_expr: Some(key_expr.into()),
              units: None,
              units_expr: None,
              limit_expr: None,
              duration: None,
          }
      }

      /// Takes the units consumed from a CEL expression instead of a fixed
      /// number.
      pub fn units_expr(mut self, expression: impl Into<String>) -> Self {
          self.units_expr = Some(expression.into());
          self
      }

      /// The allowance itself, as a CEL expression — the engine's
      /// `limit_values_expr`. A constant is written as one: `"5"`.
      pub fn limit_expr(mut self, expression: impl Into<String>) -> Self {
          self.limit_expr = Some(expression.into());
          self
      }

      /// The window the allowance refills over.
      pub fn duration(mut self, duration: RateLimitDuration) -> Self {
          self.duration = Some(duration);
          self
      }

      /// Checks that this rate limit can be sent to the engine.
      pub(crate) fn validate(&self) -> Result<(), String> {
          match &self.key_expr {
              Some(_) if self.limit_expr.is_none() => Err(
                  "a dynamic rate limit needs its allowance too; add `limit_expr(..)`, since \
                   there is no stored limit for a key that is computed per run"
                      .to_string(),
              ),
              None if self.key.trim().is_empty() => {
                  Err("a rate limit key must not be empty".to_string())
              }
              _ => Ok(()),
          }
      }

      pub(crate) fn to_proto(&self) -> v1::CreateTaskRateLimit {
          v1::CreateTaskRateLimit {
              key: self.key.clone(),
              units: self.units.map(saturating_i32),
              key_expr: self.key_expr.clone(),
              units_expr: self.units_expr.clone(),
              limit_values_expr: self.limit_expr.clone(),
              duration: self.duration.map(RateLimitDuration::to_proto),
          }
      }
  }
  ```

- [ ] **검증을 붙인다.** `declare/workflow.rs`의 `validate`에서 작업별 `concurrency`를 도는 루프(`:523-532`) 바로 뒤에 같은 모양으로 `rate_limits` 루프를 더하고, 훅 검사 루프(`:464-471`의 concurrency 검사 옆)에도 같은 것을 더한다:
  ```rust
  for task in &self.tasks {
      for limit in &task.options.rate_limits {
          limit.validate().map_err(|reason| {
              Error::InvalidDeclaration(format!(
                  "task `{}` in workflow `{name}`: {reason}",
                  task.name
              ))
          })?;
      }
  }
  ```

- [ ] 검증 테스트를 `declare/workflow.rs`의 `mod tests`에:
  ```rust
  #[test]
  fn a_dynamic_rate_limit_without_a_limit_is_an_invalid_declaration() {
      let work = TaskBuilder::<(), ()>::new("work")
          .rate_limit(RateLimit::dynamic("input.tenant"))
          .handler(|_ctx, _input| async { Ok(()) });
      let error = Workflow::new("pipeline")
          .task(&work)
          .into_def()
          .to_request("dev_")
          .unwrap_err();
      assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
      assert!(error.to_string().contains("limit_expr"), "{error}");
  }
  ```

- [ ] 재노출: `declare/mod.rs`의 `pub use options::{…}`와 `lib.rs`의 `pub use declare::{…}`에 `RateLimitDuration`을 알파벳 순서로 더한다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare:: 2>&1 | tail -5
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```

- [ ] 태스크 검사 + `git add -A`.

---

### Task 5: `client.rate_limits().put(..)` — v0 `PutRateLimit`

**왜:** 정적 속도 제한(`RateLimit::new`)은 **상한이 이미 테넌트에 있어야** 뜻이 있는데, MVP의 SDK에는 상한을 만드는 길이 없었다. Python은 같은 gRPC로 같은 일을 한다(`features/rate_limits.py:32-65`).

**Files**
- create: `crates/hatchet-client/src/rate_limits.rs`
- modify: `crates/hatchet-client/src/client.rs`, `src/lib.rs`
- modify: `crates/hatchet-testkit/src/services.rs`
- modify: `crates/hatchet-client/tests/` 의 적절한 파일(목 엔진 테스트)

- [ ] **Task 0의 결론 (f)를 먼저 읽는다.** `PutRateLimit`이 어느 한 버전에서라도 거부됐다면(`Unimplemented` 등) **이 태스크를 하지 말고** 밀레스톤의 후퇴 계획대로 "REST `rate-limits`만 노출, P9로 이동"을 기록한 뒤 Task 9의 기준 9를 그에 맞게 줄인다. 그 결정을 보고서와 밀레스톤 완료 문단에 적는다.

- [ ] 먼저 목 엔진을 고친다. `crates/hatchet-testkit/src/services.rs:146-152`:
  ```rust
      async fn put_rate_limit(
          &self,
          request: Request<PutRateLimitRequest>,
      ) -> Result<Response<PutRateLimitResponse>, Status> {
          self.state.enter("PutRateLimit", &request)?;
          Ok(Response::new(PutRateLimitResponse {}))
      }
  ```
  그 위의 `unsupported` import가 여전히 쓰이는지 확인한다(다른 메서드들이 쓰고 있으므로 그대로 남는다).

- [ ] 실패하는 테스트부터. `crates/hatchet-client/tests/` 의 클라이언트 테스트 파일(`events`를 다루는 것이 가장 가깝다 — 파일 이름과 헬퍼를 먼저 읽는다)에:
  ```rust
  #[tokio::test]
  async fn put_rate_limit_sends_the_key_limit_and_duration() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);

      client
          .rate_limits()
          .put("github-api", 100, RateLimitDuration::Minute)
          .await
          .unwrap();

      let request = &engine.requests_to::<PutRateLimitRequest>("PutRateLimit")[0];
      assert_eq!(request.key, "github-api");
      assert_eq!(request.limit, 100);
      assert_eq!(request.duration, root::RateLimitDuration::Minute as i32);
  }

  /// Rate limit keys are tenant-global: the official Python SDK does not
  /// namespace them either, and a namespaced key would not match what a task
  /// declares with `RateLimit::new`.
  #[tokio::test]
  async fn put_rate_limit_does_not_apply_the_namespace() {
      let engine = MockEngine::start().await;
      let client = client_with_namespace(&engine, "dev");

      client
          .rate_limits()
          .put("github-api", 1, RateLimitDuration::Second)
          .await
          .unwrap();

      assert_eq!(
          engine.requests_to::<PutRateLimitRequest>("PutRateLimit")[0].key,
          "github-api"
      );
  }

  #[tokio::test]
  async fn put_rate_limit_retries_a_retryable_failure() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      engine.fail_next("PutRateLimit", Status::unavailable("try again"));

      client
          .rate_limits()
          .put("k", 1, RateLimitDuration::Second)
          .await
          .unwrap();

      assert_eq!(engine.calls_to("PutRateLimit").len(), 2);
  }
  ```
  헬퍼 이름(`client_for`, `client_with_namespace`)은 그 파일의 기존 것에 맞춘다.

- [ ] 돌려서 실패를 본다(컴파일 실패: `no method named \`rate_limits\``).

- [ ] 구현한다. `crates/hatchet-client/src/rate_limits.rs`:
  ```rust
  //! Raising a tenant's rate-limit allowances.

  use hatchet_proto::root::{PutRateLimitRequest, RateLimitDuration as WireDuration};

  use crate::declare::{RateLimitDuration, saturating_i32};
  use crate::error::Result;
  use crate::{Client, retry};

  /// Creates and raises the tenant's rate limits.
  ///
  /// Get one from [`Client::rate_limits`]. A *static*
  /// [`RateLimit`](crate::RateLimit) on a task spends an allowance that has to
  /// exist first, and this is what creates it — the official Python SDK's
  /// `rate_limits().put(..)` over the same gRPC call. A *dynamic* rate limit
  /// carries its own allowance in
  /// [`limit_expr`](crate::RateLimit::limit_expr) and needs nothing here.
  ///
  /// Keys are **tenant-global and not namespaced**: the client's namespace is
  /// not applied, so two test suites or two environments sharing a tenant
  /// share these keys.
  ///
  /// ```no_run
  /// # async fn example(client: hatchet_client::Client) -> hatchet_client::Result<()> {
  /// use hatchet_client::RateLimitDuration;
  ///
  /// client
  ///     .rate_limits()
  ///     .put("github-api", 5_000, RateLimitDuration::Hour)
  ///     .await
  /// # }
  /// ```
  #[derive(Clone, Debug)]
  pub struct RateLimitsClient {
      client: Client,
  }

  impl RateLimitsClient {
      pub(crate) fn new(client: Client) -> Self {
          Self { client }
      }

      /// Sets the allowance for `key` to `limit` per `duration`, creating it
      /// if it is new and replacing whatever it was before.
      ///
      /// # Errors
      ///
      /// [`Error::Grpc`](crate::Error::Grpc) when the call fails.
      pub async fn put(
          &self,
          key: impl AsRef<str>,
          limit: u32,
          duration: RateLimitDuration,
      ) -> Result<()> {
          let request = PutRateLimitRequest {
              key: key.as_ref().to_string(),
              limit: saturating_i32(limit),
              duration: wire_duration(duration) as i32,
          };
          retry::unary(|| {
              let mut workflows = self.client.workflows_grpc();
              let request = retry::timed(request.clone());
              async move { workflows.put_rate_limit(request).await }
          })
          .await?;
          Ok(())
      }
  }

  /// The v0 `WorkflowService` has its own `RateLimitDuration` enum, distinct
  /// from the v1 one a declaration uses, with the same values in the same
  /// order.
  fn wire_duration(duration: RateLimitDuration) -> WireDuration {
      match duration {
          RateLimitDuration::Second => WireDuration::Second,
          RateLimitDuration::Minute => WireDuration::Minute,
          RateLimitDuration::Hour => WireDuration::Hour,
          RateLimitDuration::Day => WireDuration::Day,
          RateLimitDuration::Week => WireDuration::Week,
          RateLimitDuration::Month => WireDuration::Month,
          RateLimitDuration::Year => WireDuration::Year,
      }
  }
  ```
  **주의:** `saturating_i32`는 지금 `declare::options`의 `pub(crate)`다 — `declare/mod.rs`에서 `pub(crate) use options::saturating_i32;`로 내보내거나, 같은 한 줄을 `rate_limits.rs`에 복제하지 말고 **재노출한다**.

- [ ] `src/client.rs`에 접근자를 더한다(`events()` 바로 뒤, `:225-227`):
  ```rust
  /// Creates and raises the tenant's rate limits.
  pub fn rate_limits(&self) -> RateLimitsClient {
      RateLimitsClient::new(self.clone())
  }
  ```
  그리고 `use crate::rate_limits::RateLimitsClient;`.

- [ ] `src/lib.rs`에 `mod rate_limits;`(알파벳 순서)와 `pub use rate_limits::RateLimitsClient;`.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client 2>&1 | tail -5
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```

- [ ] 태스크 검사 + `git add -A`.

---

### Task 6: 하위 실행을 부모와 같은 워커에 — `RunOpts::sticky` / `desired_worker_id` (합격 기준 8의 절반)

**왜:** `TriggerWorkflowRequest.desired_worker_id`는 MVP가 `None`으로 자리만 잡아 둔 필드다(`trigger.rs:125`). sticky의 실제 쓸모 — "부모가 데워 놓은 캐시를 자식도 쓴다" — 는 이 옵션이 있어야 닿는다. **사용자가 워커 id를 손으로 옮기지 않게** 하는 것이 설계의 핵심이다: `RunOpts::sticky()`는 `Context`가 아는 자기 워커 id를 읽는다.

**Files**
- modify: `crates/hatchet-client/src/trigger.rs`
- modify: `crates/hatchet-client/src/context.rs`
- modify: `crates/hatchet-client/tests/` 의 목 엔진 테스트

- [ ] **Task 0의 결론 (c)를 먼저 읽는다.** 마지막 단계("등록되지 않은 하위 워크플로 가드")를 넣을지가 거기서 갈린다.

- [ ] 실패하는 테스트부터. `crates/hatchet-client/src/trigger.rs`의 `mod tests`에:
  ```rust
  #[test]
  fn sticky_takes_the_current_workers_id_from_the_parent() {
      let opts = RunOpts::default().sticky();
      let parent = ParentRef {
          workflow_run_id: "run-1",
          task_run_external_id: "task-run-1",
          child_index: 0,
          worker_id: "worker-7",
      };
      let request = request("dev_", "child", &json!({}), &opts, Some(parent)).unwrap();
      assert_eq!(request.desired_worker_id, Some("worker-7".to_string()));
  }

  #[test]
  fn an_explicit_worker_id_wins_over_sticky() {
      let opts = RunOpts::default().sticky().desired_worker_id("worker-9");
      let parent = ParentRef {
          workflow_run_id: "run-1",
          task_run_external_id: "task-run-1",
          child_index: 0,
          worker_id: "worker-7",
      };
      let request = request("dev_", "child", &json!({}), &opts, Some(parent)).unwrap();
      assert_eq!(request.desired_worker_id, Some("worker-9".to_string()));
  }

  #[test]
  fn an_explicit_worker_id_needs_no_parent() {
      let opts = RunOpts::default().desired_worker_id("worker-9");
      let request = request("dev_", "child", &json!({}), &opts, None).unwrap();
      assert_eq!(request.desired_worker_id, Some("worker-9".to_string()));
  }

  /// A top-level trigger has no worker to stick to, and silently ignoring the
  /// request would be the worst of both worlds: the caller believes the run is
  /// pinned and it is not.
  #[test]
  fn sticky_without_a_parent_is_an_invalid_argument() {
      let opts = RunOpts::default().sticky();
      let error = request("dev_", "child", &json!({}), &opts, None).unwrap_err();
      assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
      assert!(error.to_string().contains("desired_worker_id"), "{error}");
  }

  #[test]
  fn without_either_option_the_field_stays_unset() {
      let parent = ParentRef {
          workflow_run_id: "run-1",
          task_run_external_id: "task-run-1",
          child_index: 0,
          worker_id: "worker-7",
      };
      let request = request("dev_", "child", &json!({}), &RunOpts::default(), Some(parent)).unwrap();
      assert_eq!(request.desired_worker_id, None);
  }
  ```
  기존 테스트 `a_parent_carries_its_ids_index_and_child_key`가 `ParentRef`를 리터럴로 만들고 있으므로 **거기에도 `worker_id` 필드를 더해야 컴파일된다** — 그 테스트도 함께 고친다.

- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib trigger:: 2>&1 | tail -10`.

- [ ] 구현한다. `src/trigger.rs`:
  - `RunOpts`(`:31-36`)에 두 필드: `sticky: bool,` `desired_worker_id: Option<String>,`
  - `child_key`(`:64-67`) 뒤에:
    ```rust
    /// Asks for the triggered run to go to the worker running *this* task.
    ///
    /// Only meaningful for a child run — a run started from inside a handler
    /// with [`Context::spawn`](crate::Context::spawn),
    /// [`Context::spawn_workflow`](crate::Context::spawn_workflow) or
    /// [`Context::run`](crate::Context::run). There is no worker to stick to
    /// when a run is triggered from a plain client, and asking for one there
    /// is an [`Error::InvalidArgument`](crate::Error::InvalidArgument) rather
    /// than a request that quietly does nothing; name the worker with
    /// [`desired_worker_id`](RunOpts::desired_worker_id) if you really have
    /// its id.
    ///
    /// The engine's own note on the field says it "requires the workflow
    /// definition to have a sticky strategy", so the workflow being triggered
    /// should carry [`Workflow::sticky`](crate::Workflow::sticky). What the
    /// engine does when it does not is recorded in the repository's README.
    pub fn sticky(mut self) -> Self {
        self.sticky = true;
        self
    }

    /// Asks for the triggered run to go to one named worker, whatever is
    /// running this code. [`sticky`](RunOpts::sticky) is the same thing
    /// without having to carry the id around; an id given here wins over it.
    pub fn desired_worker_id(mut self, worker_id: impl Into<String>) -> Self {
        self.desired_worker_id = Some(worker_id.into());
        self
    }
    ```
  - `ParentRef`(`:72-76`)에 `pub(crate) worker_id: &'a str,`
  - `request`(`:85-129`)의 `parent` 해체 뒤에:
    ```rust
    let desired_worker_id = match (&opts.desired_worker_id, opts.sticky, parent_worker_id) {
        (Some(explicit), _, _) => Some(explicit.clone()),
        (None, true, Some(worker_id)) => Some(worker_id.to_string()),
        (None, true, None) => {
            return Err(Error::InvalidArgument(
                "`RunOpts::sticky` only means something for a run started from inside a \
                 task handler, which is what knows the worker to stick to; from a client, \
                 name the worker with `RunOpts::desired_worker_id` instead"
                    .to_string(),
            ));
        }
        (None, false, _) => None,
    };
    ```
    `parent_worker_id`는 기존 `match parent { … }`가 뽑는 값에 하나 더 붙여 얻는다(튜플이 다섯 칸이 된다). 그리고 리터럴의 `desired_worker_id: None`(`:125`)을 `desired_worker_id`로 바꾼다.
- [ ] `src/context.rs`의 `trigger_child`(`:766-778`)의 `ParentRef` 리터럴에 `worker_id: self.worker_id(),`를 더한다. **`self.worker_id()`가 `&str`을 돌려주고 `ParentRef<'a>`가 같은 수명을 받으므로 추가 복사가 없다** — 컴파일러가 수명을 불평하면 `ParentRef`를 만드는 식을 `let worker_id = self.worker_id();`로 한 줄 앞당긴다.

- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib trigger:: 2>&1 | tail -5`.

- [ ] **목 엔진 테스트 하나.** 하위 실행이 정말로 `desired_worker_id`를 싣는지는 단위 테스트가 이미 보지만, **`Context::spawn`이 그 값을 채우는 경로**는 목이 필요하다. `crates/hatchet-client/tests/`의 컨텍스트/스폰 테스트 파일을 읽고 그 모양대로:
  ```rust
  #[tokio::test]
  async fn a_sticky_child_is_asked_for_this_worker() {
      // … the existing spawn test's setup: a worker whose handler spawns a
      // child with `RunOpts::default().sticky()` …
      let request = &engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow")[0];
      assert_eq!(request.desired_worker_id.as_deref(), Some(worker_id.as_str()));
  }
  ```
  `worker_id`는 목이 `Register`에 돌려준 id다(그 테스트 파일이 이미 알고 있는 값이 있으면 그것을 쓴다).

- [ ] **(Task 0의 결론 (c)가 "엔진이 조용히 영영 기다린다"일 때만)** Go의 가드를 옮긴다 — `pkg/worker/context.go:719-722`. 그러려면 `Context`가 **이 워커가 서비스하는 워크플로 이름**을 알아야 한다:
  - `src/worker/mod.rs`의 `Runner::new`가 이미 `handlers: HashMap<String, ErasedHandler>`(키가 action id = `workflow:task`)를 받는다. 거기서 워크플로 이름 집합(`action.rsplit_once(':')`의 앞부분)을 한 번 계산해 `Arc<HashSet<String>>`으로 들고, `Context`를 만드는 곳에서 함께 넘긴다.
  - `Context::trigger_child`에서 `opts.sticky || opts.desired_worker_id.is_some()`일 때 `wire_name(namespace, name)`이 그 집합에 없으면 `Error::InvalidArgument`로 막는다. 메시지는 Go와 같은 뜻으로: "cannot run `{name}` on this worker: it is not registered here".
  - 단위 테스트 하나(`context.rs`의 `mod tests`, `context_for` 헬퍼를 확장)로 고정한다.
  **결론 (c)가 "다른 워커로 간다" 또는 "schedule_timeout으로 실패한다"면 가드를 만들지 않고**, 그 관찰을 `RunOpts::sticky`의 rustdoc과 README에 적는다(Task 10).

- [ ] 태스크 검사 + `git add -A`.

---

### Task 7: gzip 끄기 — `ClientBuilder::gzip(bool)`과 `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` (합격 기준 5)

**왜:** `carryover.md:10`의 이월 항목. 지금은 송수신 모두 언제나 gzip이다. 프록시·사이드카가 압축을 이해하지 못하거나, CPU를 아끼고 싶거나, 캡처한 트래픽을 읽고 싶을 때 끌 방법이 없다.

**Files**
- modify: `crates/hatchet-client/src/config/mod.rs`
- modify: `crates/hatchet-client/src/client.rs`
- modify: `crates/hatchet-client/tests/` 의 목 엔진 테스트 (또는 새 `tests/gzip.rs`)

- [ ] **Task 0의 결론 (i)를 먼저 읽는다.** `Call.metadata`에 `grpc-encoding`이 보이지 않았다면 이 태스크는 **먼저 `MockEngine`을 확장**해야 한다(「목 엔진 확장」 2번).

- [ ] 실패하는 테스트부터 — 설정 해석. `src/config/mod.rs`의 `mod tests`에:
  ```rust
  #[test]
  fn gzip_is_on_by_default() {
      let config = ClientConfig::builder()
          .token(full_token())
          .resolve(&no_env)
          .unwrap();
      assert!(config.gzip());
  }

  #[test]
  fn the_environment_can_turn_gzip_off() {
      for value in ["true", "TRUE", "1", "yes", "on"] {
          let env = env_of(&[("HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION", value)]);
          let config = ClientConfig::builder()
              .token(full_token())
              .resolve(&env)
              .unwrap();
          assert!(!config.gzip(), "{value}");
      }
      for value in ["false", "0", "no", "off"] {
          let env = env_of(&[("HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION", value)]);
          let config = ClientConfig::builder()
              .token(full_token())
              .resolve(&env)
              .unwrap();
          assert!(config.gzip(), "{value}");
      }
  }

  #[test]
  fn an_explicit_gzip_setting_overrides_the_environment() {
      let env = env_of(&[("HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION", "true")]);
      let config = ClientConfig::builder()
          .token(full_token())
          .gzip(true)
          .resolve(&env)
          .unwrap();
      assert!(config.gzip());
  }

  #[test]
  fn an_unparseable_gzip_value_is_a_config_error_naming_the_variable() {
      let env = env_of(&[("HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION", "maybe")]);
      let err = ClientConfig::builder()
          .token(full_token())
          .resolve(&env)
          .unwrap_err();
      assert!(matches!(err, Error::Config(_)), "{err:?}");
      assert!(
          err.to_string()
              .contains("HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION"),
          "{err}"
      );
      assert!(err.to_string().contains("maybe"), "{err}");
  }

  #[test]
  fn debug_output_shows_the_gzip_setting() {
      let config = ClientConfig::builder()
          .token(full_token())
          .gzip(false)
          .resolve(&no_env)
          .unwrap();
      assert!(format!("{config:?}").contains("gzip"), "{config:?}");
  }
  ```

- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib config:: 2>&1 | tail -10`.

- [ ] 구현한다. `src/config/mod.rs`:
  - 상수: `const ENV_DISABLE_GZIP: &str = "HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION";`
  - `ClientConfig`에 `gzip: bool`, `Debug`에 `.field("gzip", &self.gzip)`, 접근자:
    ```rust
    /// Whether requests are sent gzip-compressed. Responses are always
    /// accepted compressed, whatever this says.
    pub fn gzip(&self) -> bool {
        self.gzip
    }
    ```
  - `ClientBuilder`에 `gzip: Option<bool>`와:
    ```rust
    /// Whether to gzip outgoing requests (`HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION`
    /// — note the negation — default: on).
    ///
    /// Turning it off stops this client *sending* compressed requests; it
    /// still accepts compressed responses, which is exactly what the official
    /// Go SDK's `DisableGzipCompression` does. **The official SDKs have no
    /// environment variable for this at all** — the name above is this SDK's
    /// own, chosen to match Go's configuration field.
    pub fn gzip(mut self, enabled: bool) -> Self {
        self.gzip = Some(enabled);
        self
    }
    ```
  - `resolve`에:
    ```rust
    let gzip = match self.gzip {
        Some(enabled) => enabled,
        None => match env(ENV_DISABLE_GZIP) {
            Some(value) => !parse_bool(&value, ENV_DISABLE_GZIP)?,
            None => true,
        },
    };
    ```
    그리고 구조체 리터럴에 `gzip,`.
  - 파일 아래쪽에:
    ```rust
    /// The boolean spellings this SDK accepts in an environment variable.
    /// Deliberately narrow: a typo must be an error, not a silent `false`.
    fn parse_bool(value: &str, variable: &str) -> Result<bool> {
        match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Ok(true),
            "false" | "0" | "no" | "off" => Ok(false),
            _ => Err(Error::Config(format!(
                "{variable} is {value:?}; expected true or false"
            ))),
        }
    }
    ```

- [ ] `src/client.rs`를 고친다. 네 곳이 조건부가 된다:
  ```rust
  pub(crate) fn admin_grpc(&self) -> AdminServiceClient<GrpcService> {
      let client =
          AdminServiceClient::new(self.inner.service.clone()).accept_compressed(CompressionEncoding::Gzip);
      if self.inner.config.gzip() {
          client.send_compressed(CompressionEncoding::Gzip)
      } else {
          client
      }
  }
  ```
  `events_grpc`·`workflows_grpc`도 같은 모양. 자유 함수는 인자를 받는다:
  ```rust
  fn dispatcher_grpc(service: GrpcService, gzip: bool) -> DispatcherClient<GrpcService> {
      let client = DispatcherClient::new(service).accept_compressed(CompressionEncoding::Gzip);
      if gzip {
          client.send_compressed(CompressionEncoding::Gzip)
      } else {
          client
      }
  }
  ```
  호출자 둘을 고친다: `Client::dispatcher_grpc`(`:192-194`)는 `dispatcher_grpc(self.inner.service.clone(), self.inner.config.gzip())`, `subscribing`(`:265-280`)은 `gzip: bool`을 인자로 받아 클로저에 들여보내고 `Client::new`(`:138`)에서 `subscribing(service.clone(), config.gzip())`으로 부른다 — **`config`는 `Inner`로 옮겨지기 전에 읽어야 한다**(`let gzip = config.gzip();`을 `Client::new` 머리에 둔다).
  **`accept_compressed`는 끄지 않는다** — Go가 코덱을 언제나 등록하는 것과 같다(「Corrections」 10번).

- [ ] **목 엔진 테스트(합격 기준 5).** 새 파일 `crates/hatchet-client/tests/gzip.rs`(또는 기존 클라이언트 테스트 파일):
  ```rust
  //! What the engine sees of a client's compression setting.

  use hatchet_client::{Client, TaskBuilder, TlsStrategy};
  use hatchet_testkit::MockEngine;

  async fn register(client: &Client) {
      let task = TaskBuilder::<(), ()>::new("t").handler(|_ctx, _input| async { Ok(()) });
      let _worker = client.worker("w").register(&task).build().await.unwrap();
  }

  #[tokio::test]
  async fn by_default_requests_are_gzip_encoded() {
      let engine = MockEngine::start().await;
      let client = Client::builder()
          .token(engine.token())
          .host_port(engine.host_port())
          .tls(TlsStrategy::None)
          .build()
          .unwrap();
      register(&client).await;

      let call = &engine.calls_to("PutWorkflow")[0];
      assert_eq!(call.metadata.get("grpc-encoding").unwrap(), "gzip");
  }

  #[tokio::test]
  async fn gzip_off_sends_uncompressed_but_still_accepts_compressed_answers() {
      let engine = MockEngine::start().await;
      let client = Client::builder()
          .token(engine.token())
          .host_port(engine.host_port())
          .tls(TlsStrategy::None)
          .gzip(false)
          .build()
          .unwrap();
      register(&client).await;

      for rpc in ["PutWorkflow", "Register"] {
          let call = &engine.calls_to(rpc)[0];
          assert_eq!(call.metadata.get("grpc-encoding"), None, "{rpc}");
          let accepted = call
              .metadata
              .get("grpc-accept-encoding")
              .expect("the client still advertises what it can read")
              .to_str()
              .unwrap()
              .to_string();
          assert!(accepted.contains("gzip"), "{rpc}: {accepted}");
      }
  }

  /// The environment variable is this SDK's own; the official SDKs have only a
  /// configuration field. Resolved through `ClientConfig`, not the process
  /// environment, so the test does not have to mutate it.
  #[tokio::test]
  async fn the_environment_variable_turns_it_off_too() {
      let engine = MockEngine::start().await;
      let config = Client::builder()
          .token(engine.token())
          .host_port(engine.host_port())
          .tls(TlsStrategy::None)
          .build_config_with_env(&|key| {
              (key == "HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION").then(|| "true".to_string())
          })
          .unwrap();
      let client = Client::new(config).unwrap();
      register(&client).await;

      assert_eq!(engine.calls_to("PutWorkflow")[0].metadata.get("grpc-encoding"), None);
  }
  ```
  **마지막 테스트의 `build_config_with_env`는 지금 없다.** `ClientBuilder::resolve`는 `pub(crate)`이므로 통합 테스트에서 보이지 않는다. 두 길 중 하나를 고른다:
  1. 환경변수 경로는 **단위 테스트**(`config::tests`, 위에서 이미 썼다)로만 덮고, 이 목 엔진 테스트는 빼는 것 — **기본 선택**. 합격 기준 5의 "환경변수로도 같은 결과"는 `resolve` 단위 테스트 + `Client::new`가 `config.gzip()`을 읽는다는 사실(위 두 테스트)로 나뉘어 증명된다.
  2. 정 한 프로세스에서 보고 싶으면 `#[tokio::test]` 안에서 `unsafe { std::env::set_var(..) }`를 쓰는 것 — **쓰지 않는다**(edition 2024에서 `unsafe`이고, 테스트가 병렬로 돌면 다른 테스트를 망친다).

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client 2>&1 | tail -5
  ```

- [ ] 태스크 검사 + `git add -A`.

---

### Task 8: (Task 0이 요구할 때만) 엔진 버전 게이트 (합격 기준 7)

**왜:** 멱등성은 **조용히 안 걸리면 안 된다**. 옛 엔진이 `idempotency` 필드를 무시하면 사용자는 "중복이 막힌다"고 믿고 중복을 만든다. 공통 규칙이 요구하는 것도 그것이다 — 버전 전용 기능에는 **게이트 동작 자체를 검증하는 테스트**가 있어야 한다.

**이 태스크를 하는 조건:** Task 0 결론 (g)가 "v0.80.0이 `idempotency`(또는 `sticky`, 또는 동적 속도 제한)를 **받아들이지만 적용하지 않는다**"일 때. 옛 엔진이 **거부**했다면 게이트 없이도 사용자가 알 수 있으므로(등록이 실패한다) 게이트 대신 그 사실만 문서화하고 이 태스크는 건너뛴다. 옛 엔진이 **제대로 동작**한다면 역시 건너뛴다. **어느 쪽이든 보고서와 밀레스톤 완료 문단에 근거를 적는다.**

**Files**
- modify: `crates/hatchet-client/src/version.rs`, `src/error.rs`, `src/worker/mod.rs`, `src/client.rs`
- modify: `crates/hatchet-integration-tests/tests/engine/idempotency.rs`

- [ ] 실패하는 테스트부터. `src/version.rs`의 `mod tests`에:
  ```rust
  #[test]
  fn a_feature_gate_names_the_feature_the_engine_and_the_minimum() {
      let err = ensure_feature("idempotency", IDEMPOTENCY_MIN_ENGINE_VERSION, "v0.80.0").unwrap_err();
      assert!(matches!(err, Error::UnsupportedFeature { .. }), "{err:?}");
      let message = err.to_string();
      assert!(message.contains("idempotency"), "{message}");
      assert!(message.contains("v0.80.0"), "{message}");
      assert!(message.contains(IDEMPOTENCY_MIN_ENGINE_VERSION), "{message}");
  }

  #[test]
  fn a_new_enough_engine_passes_the_gate() {
      ensure_feature("idempotency", IDEMPOTENCY_MIN_ENGINE_VERSION, "v0.107.0").unwrap();
  }

  #[test]
  fn an_unparseable_engine_version_is_its_own_error_at_the_gate_too() {
      let err = ensure_feature("idempotency", IDEMPOTENCY_MIN_ENGINE_VERSION, "latest").unwrap_err();
      assert!(matches!(err, Error::InvalidEngineVersion(_)), "{err:?}");
  }
  ```

- [ ] 구현한다. `src/version.rs`:
  ```rust
  /// The oldest engine that honours a workflow's `idempotency` config.
  ///
  /// Measured, not guessed: on v0.80.0 the field is (accepted / rejected —
  /// fill in from the spike) and idempotency (does / does not) apply.
  pub const IDEMPOTENCY_MIN_ENGINE_VERSION: &str = "v0.107.0";

  /// Fails unless `reported` is at least `minimum`, naming `feature`.
  pub(crate) fn ensure_feature(feature: &str, minimum: &str, reported: &str) -> Result<()> {
      let found = parse(reported)?;
      let wanted = parse(minimum).expect("a feature minimum is valid");
      if found < wanted {
          return Err(Error::UnsupportedFeature {
              feature: feature.to_string(),
              found: reported.to_string(),
              minimum: minimum.to_string(),
          });
      }
      Ok(())
  }
  ```
  `src/error.rs`에:
  ```rust
      /// The engine is new enough for this SDK, but not for one thing a
      /// declaration asked for. Reported when the worker registers, rather
      /// than letting the engine quietly ignore the field.
      #[error(
          "this engine ({found}) does not support {feature}; it needs at least {minimum}"
      )]
      UnsupportedFeature {
          /// What was asked for, e.g. `"idempotency"`.
          feature: String,
          /// The version the engine reported.
          found: String,
          /// The oldest version that supports it.
          minimum: String,
      },
  ```

- [ ] 게이트를 등록 경로에 건다. `src/worker/mod.rs:186`의 한 줄을 셋으로 바꾼다:
  ```rust
  let engine_version = self.client.engine_version().await?;
  version::ensure_supported(&engine_version)?;
  for declaration in &self.declarations {
      declaration.check_engine_features(&engine_version)?;
  }
  ```
  `WorkflowDef::check_engine_features`는 `declare/workflow.rs`에 둔다:
  ```rust
  /// Fails when this declaration asks for something `engine_version` does
  /// not do. Checked once, at registration, because the alternative is the
  /// engine silently ignoring the field.
  pub(crate) fn check_engine_features(&self, engine_version: &str) -> Result<()> {
      if self.options.idempotency.is_some() {
          version::ensure_feature(
              "idempotency",
              version::IDEMPOTENCY_MIN_ENGINE_VERSION,
              engine_version,
          )?;
      }
      Ok(())
  }
  ```
  **`check_engine_version`은 지우지 않는다** — 공개 API이고 클라이언트 전용 프로세스가 쓴다.
  `MIN_ENGINE_VERSION` 옆에 `IDEMPOTENCY_MIN_ENGINE_VERSION`도 `lib.rs`에서 재노출한다(사용자가 `cfg` 없이 비교할 수 있게).

- [ ] 게이트 테스트를 `crates/hatchet-integration-tests/tests/engine/idempotency.rs`에 더한다(Task 9가 만든 파일):
  ```rust
  /// Criterion 7: on an engine that would ignore it, an idempotent
  /// declaration is refused at registration rather than registered and
  /// quietly ignored.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn an_old_engine_refuses_an_idempotent_declaration() {
      let engine = harness::engine().await;
      if engine.version() >= hatchet_client::IDEMPOTENCY_MIN_ENGINE_VERSION {
          eprintln!(
              "skipped: {} supports idempotency; the gate is only observable below {}",
              engine.version(),
              hatchet_client::IDEMPOTENCY_MIN_ENGINE_VERSION
          );
          return;
      }
      let namespace = harness::namespace("idem-gate");
      let client = engine.client(&namespace);
      let charge = TaskBuilder::<Job, Done>::new("charge")
          .idempotency(Idempotency::ttl("input.id", Duration::from_secs(60)))
          .handler(|_ctx, _input| async { Ok(Done { ok: true }) });

      let error = client
          .worker("idem-gate-worker")
          .register(&charge)
          .build()
          .await
          .expect_err("an old engine must refuse it");
      assert!(
          matches!(error, Error::UnsupportedFeature { .. }),
          "{error:?}"
      );
      assert!(error.to_string().contains("idempotency"), "{error}");
  }
  ```
  **주의:** 버전 비교를 문자열 `>=`로 하면 `"v0.80.0" >= "v0.107.0"`이 참이 되는 함정이 있다(사전순). `harness`에 작은 비교 헬퍼를 두거나, **엔진 버전이 `v0.107.0`인지 문자열 동등 비교**로 건너뛴다(통합 테스트는 두 버전만 돈다). 후자가 단순하고 틀릴 여지가 없다.

- [ ] 두 버전에서 `idempotency::`를 돌린다. 기대: v0.107.0에서 게이트 테스트가 건너뛰고 나머지가 통과, v0.80.0에서 게이트 테스트가 통과하고 나머지가 건너뛴다.

- [ ] 태스크 검사 + `git add -A`.

---

### Task 9: 통합 테스트 — 합격 기준 6·8·9와 gzip 연기 시험 (**Docker 필요**)

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/idempotency.rs`
- create: `crates/hatchet-integration-tests/tests/engine/sticky.rs`
- create: `crates/hatchet-integration-tests/tests/engine/rate_limits.rs`
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 셋, 알파벳 순서)

- [ ] 디스크를 본다(`df -h /`). 10 GiB 미만이면 멈추고 보고한다.

- [ ] **Task 0의 결론 (b)·(c)·(d)·(e)·(f)를 먼저 읽는다.** 아래 테스트들의 단언은 그 관찰에 맞춰 쓴다 — **실측과 다른 것을 단언하지 않는다.** 실측이 "이 엔진에서는 안 된다"였다면, 테스트는 **그 관찰을 고정하는 테스트**가 된다(P2가 `release_slot`에서 한 것과 같다: 엔진이 나중에 고치면 테스트가 깨져서 알려 준다).

- [ ] 세 파일 모두 `conditions.rs`의 머리말 주석 형식을 따른다 — **"이 테스트들이 어떻게 추측을 피하는가"를 먼저 적는다.** P3판 규칙:
  * "돌았다"는 언제나 핸들러가 mpsc로 보낸 값으로만 판정한다.
  * "아직 돌지 않았다"는 **같은 창에서 돌았어야 할 대조군**과 함께 둔다(제한 없는 형제 작업, 또는 다른 키의 같은 작업).
  * 속도 제한 창은 `MINUTE`을 쓴다 — 관찰 창(20–25초)보다 훨씬 길어, 통과했다면 그것은 타이밍 운이 아니다.
  * 어느 워커가 돌았는지는 `Context::worker_id()`를 핸들러가 보고해 판정한다. 워커 이름이 아니라 엔진이 준 id다.

- [ ] **기준 6 — 멱등성.** `idempotency.rs`:
  ```rust
  /// Criterion 6: two triggers whose expression yields the same key — the
  /// second is refused and names the run that holds it — and after the window
  /// the key is free again.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_second_run_with_the_same_idempotency_key_is_refused() {
      let engine = harness::engine().await;
      if engine.version() != "v0.107.0" {
          eprintln!("skipped on {}: see the gate test", engine.version());
          return;
      }
      let namespace = harness::namespace("idem");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel::<String>();
      let charge = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("charge").handler(move |_ctx, input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send(input.id.clone());
                  Ok(Done { ok: true })
              }
          })
      }
      .idempotency(Idempotency::ttl("input.id", WINDOW));
      let worker = client
          .worker("idem-worker")
          .register(&charge)
          .build()
          .await
          .expect("the worker registers");
      let running = harness::spawn(worker);

      let first = charge
          .run_no_wait(&client, &Job { id: "order-1".to_string() }, RunOpts::default())
          .await
          .expect("the first trigger starts a run");

      let error = charge
          .run_no_wait(&client, &Job { id: "order-1".to_string() }, RunOpts::default())
          .await
          .expect_err("the second trigger is refused");
      let Error::IdempotencyCollision(collision) = &error else {
          panic!("{error:?}")
      };
      assert_eq!(collision.existing_run_id, first.run_id());

      // The control: a different key is not refused, so the rejection above
      // belongs to the key and not to the engine being unwell.
      let other = charge
          .run_no_wait(&client, &Job { id: "order-2".to_string() }, RunOpts::default())
          .await
          .expect("a different key starts a run");
      assert_ne!(other.run_id(), first.run_id());

      // …and after the window the key is free again.
      tokio::time::sleep(WINDOW + Duration::from_secs(4)).await;
      let again = charge
          .run_no_wait(&client, &Job { id: "order-1".to_string() }, RunOpts::default())
          .await
          .expect("the key is free once the window has passed");
      assert_ne!(again.run_id(), first.run_id());

      let mut seen = Vec::new();
      while let Ok(Some(id)) = tokio::time::timeout(SETTLE, arrivals.recv()).await {
          seen.push(id);
      }
      assert_eq!(seen.iter().filter(|id| *id == "order-1").count(), 2, "{seen:?}");
      running.stop().await;
  }
  ```
  상수: `const WINDOW: Duration = Duration::from_secs(8);`(5초 규칙 + 여유), `const SETTLE: Duration = Duration::from_secs(20);`. **`TaskBuilder::idempotency`를 부르는 자리**(`.handler(..)` 앞)를 실제 빌더 순서에 맞춘다 — 위 코드의 `}.idempotency(..)`는 컴파일되지 않는다. 그대로 이어서 쓰면 된다:
  ```rust
  let charge = TaskBuilder::<Job, Done>::new("charge")
      .idempotency(Idempotency::ttl("input.id", WINDOW))
      .handler(move |_ctx, input: Job| { /* … */ });
  ```
  `RunHandle::run_id()`의 실제 이름을 `src/runs/mod.rs`에서 확인하고 맞춘다.

- [ ] **기준 8 — sticky와 하위 실행.** `sticky.rs`:
  ```rust
  /// Criterion 8: with two workers alive, a child spawned with
  /// `RunOpts::sticky()` runs on the same worker as its parent.
  ///
  /// Two workers matter: with one, "the same worker" is not an observation.
  /// The parent reports the worker it ran on, the child reports its own, and
  /// several rounds are run so that "they happened to match once" is not the
  /// explanation. The control is the round with plain `RunOpts::default()`,
  /// where the child may land anywhere.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_sticky_child_runs_where_its_parent_ran() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("sticky");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel::<(&'static str, String)>();
      let child = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("child")
              .sticky(StickyStrategy::Hard)
              .handler(move |ctx: Context, _input: Job| {
                  let reports = reports.clone();
                  async move {
                      let _ = reports.send(("child", ctx.worker_id().to_string()));
                      Ok(Done { ok: true })
                  }
              })
      };
      let parent = {
          let reports = reports.clone();
          let child = child.clone();
          TaskBuilder::<Job, Done>::new("parent")
              .sticky(StickyStrategy::Hard)
              .handler(move |ctx: Context, _input: Job| {
                  let reports = reports.clone();
                  let child = child.clone();
                  async move {
                      let _ = reports.send(("parent", ctx.worker_id().to_string()));
                      ctx.spawn(&child, &Job { id: "c".to_string() }, RunOpts::default().sticky())
                          .await?;
                      Ok(Done { ok: true })
                  }
              })
      };

      let mut workers = Vec::new();
      for name in ["sticky-a", "sticky-b"] {
          let worker = client
              .worker(name)
              .slots(4)
              .register(&parent)
              .register(&child)
              .build()
              .await
              .expect("the worker registers");
          workers.push(harness::spawn(worker));
      }

      for round in 0..ROUNDS {
          parent
              .run_no_wait(&client, &Job { id: round.to_string() }, RunOpts::default())
              .await
              .expect("the trigger is accepted");
      }

      let mut parents = Vec::new();
      let mut children = Vec::new();
      let deadline = Instant::now() + RUN;
      while parents.len() < ROUNDS || children.len() < ROUNDS {
          let left = deadline.saturating_duration_since(Instant::now());
          let Ok(Some((what, worker))) = tokio::time::timeout(left, arrivals.recv()).await else {
              break;
          };
          match what {
              "parent" => parents.push(worker),
              _ => children.push(worker),
          }
      }
      assert_eq!(parents.len(), ROUNDS, "parents: {parents:?}");
      assert_eq!(children.len(), ROUNDS, "children: {children:?}");
      // Every worker that ran a child also ran a parent, and the multiset of
      // worker ids matches: the only shape that holds when each child went to
      // its own parent's worker.
      parents.sort();
      children.sort();
      assert_eq!(parents, children, "a child did not land on its parent's worker");

      for worker in workers {
          worker.stop().await;
      }
  }
  ```
  `const ROUNDS: usize = 6;`, `const RUN: Duration = Duration::from_secs(120);`.
  **함정 둘:** (1) **두 워커가 실제로 나뉘는지** 먼저 확인해야 이 단언에 뜻이 있다 — 위 정렬 비교는 "모든 부모가 한 워커에 몰렸을" 때도 통과한다. 그래서 테스트 끝에 `if parents.iter().collect::<HashSet<_>>().len() < 2 { eprintln!("note: every parent ran on one worker; this run proves less than it looks") }`를 남기고, **그 사실을 보고서에 적는다.** 두 워커로 갈리게 하려면 `ROUNDS`를 늘리거나 부모에 짧은 대기(예: 2초)를 넣어 슬롯이 겹치게 한다. (2) 부모가 자식을 **기다리지 않는다**(`spawn`, `run`이 아니다) — 같은 워커에서 부모가 자식을 기다리면 슬롯 교착이 될 수 있다(`Context::run`의 rustdoc). `slots(4)`도 그 보험이다.
  **Task 0 결론 (b)가 "sticky가 물지 않는다"면** 이 테스트는 `RunOpts::sticky()`가 `desired_worker_id`를 **싣는다는 것**(목 엔진이 이미 본다)과 실제 엔진이 그것을 **어떻게 다루는지의 관찰**로 바뀐다. 단언을 실측에 맞춰 낮추고, 낮춘 이유를 파일 머리말에 적는다.

- [ ] **기준 9 — 속도 제한.** `rate_limits.rs`에 두 테스트(「Corrections」 15번의 9a·9b):
  ```rust
  /// Criterion 9a: a static rate limit of one per minute lets exactly one of
  /// two runs through, while an unlimited sibling runs in the same window.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_static_rate_limit_holds_the_second_run_back() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("rate-static");
      let client = engine.client(&namespace);
      // Rate limit keys are tenant-global — the namespace is not applied, so
      // it goes in the key by hand or the whole suite shares one allowance.
      let key = format!("{namespace}-static");

      client
          .rate_limits()
          .put(&key, 1, RateLimitDuration::Minute)
          .await
          .expect("the allowance is created");

      let (reports, mut arrivals) = mpsc::unbounded_channel::<(&'static str, String)>();
      let limited = { /* TaskBuilder "limited" .rate_limit(RateLimit::new(&key, 1)) … */ };
      let free = { /* TaskBuilder "free", no rate limit — the control … */ };
      let worker = client
          .worker("rate-static-worker")
          .slots(4)
          .register(&limited)
          .register(&free)
          .build()
          .await
          .expect("the worker registers");
      let running = harness::spawn(worker);

      for id in ["a", "b"] {
          limited
              .run_no_wait(&client, &Job { id: id.to_string() }, RunOpts::default())
              .await
              .expect("the trigger is accepted");
      }
      free.run_no_wait(&client, &Job { id: "control".to_string() }, RunOpts::default())
          .await
          .expect("the trigger is accepted");

      let mut seen = Vec::new();
      while let Ok(Some(arrival)) = tokio::time::timeout(WINDOW, arrivals.recv()).await {
          seen.push(arrival);
      }
      assert!(
          seen.iter().any(|(what, _)| *what == "free"),
          "the control never ran, so this window proves nothing: {seen:?}"
      );
      assert_eq!(
          seen.iter().filter(|(what, _)| *what == "limited").count(),
          1,
          "{seen:?}"
      );
      running.stop().await;
  }
  ```
  `const WINDOW: Duration = Duration::from_secs(25);` — 관찰 창. 제한 창이 1분이므로 **창이 지나서 두 번째가 새는 일은 없다.**
  9b는 같은 골격에, `limited`를 `RateLimit::dynamic("input.tenant").limit_expr("1").duration(RateLimitDuration::Minute)`로 선언하고 `put`을 **부르지 않으며**, 트리거를 `tenant: "x"` 두 번 + `tenant: "y"` 한 번으로 한다. 단언: `x`가 1회, `y`가 1회. **대조군이 선언 안에 있으므로 `free` 작업이 필요 없다.** (`Job`에 `tenant` 필드를 더한다.)
  두 테스트 모두 마지막에 **아직 도는 중인 실행이 남는다** — `running.stop()`은 진행 중인 것만 기다린다. 남은 큐는 엔진이 알아서 정리하고, 네임스페이스가 고유하므로 다른 테스트를 방해하지 않는다.

- [ ] **gzip 연기 시험(두 버전).** `rate_limits.rs`가 아니라 `sticky.rs`도 아닌, 기존 `basics.rs`에 한 줄짜리로 더하는 것이 가장 싸다 — 하지만 **클라이언트를 하나 더 만들어야** 하므로 새 테스트로 둔다. `crates/hatchet-integration-tests/tests/engine/basics.rs`에:
  ```rust
  /// A client that does not compress its requests still registers and runs a
  /// task: `hatchet-lite` accepts uncompressed gRPC on both supported
  /// versions.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_client_with_gzip_turned_off_still_works() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("no-gzip");
      let client = hatchet_client::Client::builder()
          .token(/* the harness's token — add an `Engine::client_with(namespace, f)` or a
                    `token()` accessor if there is none; read harness.rs first */)
          .host_port(engine.grpc_host_port())
          .namespace(&namespace)
          .tls(hatchet_client::TlsStrategy::None)
          .gzip(false)
          .build()
          .expect("the client builds");
      // … register one task, trigger it, await the result …
  }
  ```
  **하네스에 손을 대야 한다:** `Engine::client`(`harness.rs:269-277`)는 gzip을 끌 길이 없다. 가장 작은 변경은 `Engine::client_builder(&self, namespace: &str) -> ClientBuilder`를 더하고 `client`가 그것을 쓰게 하는 것이다(기존 호출자는 그대로). 그 변경을 하고 이 테스트는 `engine.client_builder(&namespace).gzip(false).build()`로 쓴다.

- [ ] `tests/engine.rs`에 세 모듈을 알파벳 순서로 더한다(`idempotency`는 `harness` 앞, `rate_limits`·`sticky`는 `lifecycle`·`scheduling` 사이/뒤 — 실제 순서를 보고 맞춘다).

- [ ] **v0.107.0에서 먼저 돌린다.** 백그라운드로:
  ```sh
  SP=/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4 > $SP/p3-it-107.log 2>&1 &
  ```
  주기적으로 `tail -30 $SP/p3-it-107.log`.

- [ ] **v0.80.0에서 돌린다**(로그 이름만 바꿔 같은 명령).

- [ ] 남은 컨테이너가 없는지 본다:
  ```sh
  docker ps -a --filter label=hatchet-rs-it --format '{{.Names}}\t{{.Status}}'
  ```

- [ ] 태스크 검사 + `git add -A`.

---

### Task 10: 문서, 예제, Sacho, 이월 정리, 밀레스톤

**Files**
- modify: `README.md`, `crates/hatchet-client/README.md`, `crates/hatchet-client/src/lib.rs`
- create: `crates/hatchet-client/examples/sticky_children.rs`, `changes.d/hatchet-client/*.md`
- modify: `crates/hatchet-client/examples/README.md`, `docs/plans/carryover.md`, `docs/2026-09-22-hatchet-rs-post-mvp.md`

- [ ] **크레이트 문서를 고친다.** `src/lib.rs:3-11`의 소개 문단이 지금 "**Durable tasks, sticky workers** and the REST management API are not implemented"라고 말한다 — sticky를 빼고, 새로 생긴 것(sticky, idempotency, 동적 속도 제한, `rate_limits().put`, gzip 스위치)을 한 문장으로 더한다.

- [ ] **README "Supported scope" 표**(`:165-171`):
  - "Configuration and connection" 행: "gzip"을 "gzip (switchable off)"로.
  - "Declaration and registration" 행: "static rate limits"를 "static and dynamic (CEL) rate limits"로 고치고, "sticky workers, idempotency keys computed from a run's input"을 더한다.
  - "Client" 행에 "`rate_limits().put`"과 "sticky child runs (`RunOpts::sticky`)"를 더한다.

- [ ] **README "Not yet supported / roadmap"**(`:173-196`)에서 **정확히 이 세 줄을 지운다**:
  - `- Idempotency keys for top-level runs, and sticky workers.`
  - `- Rate-limit *expressions* (static rate limits are supported).`
  - `` - A switch to turn gzip off (the Go SDK's `DisableGzipCompression`). gzip is `` + 다음 줄 `  always on, in both directions.`
  다른 줄은 건드리지 않는다. 첫 줄의 "Durable tasks … and batch tasks."는 그대로 남는다.
  **주의:** 멱등성에 버전 게이트가 생겼다면(Task 8), 로드맵에서 지우는 대신 "Supported scope"에 "(v0.107.0 and newer)"를 붙인다.

- [ ] **README "Configuration" 표**(`:128-137`)에 한 줄을 더한다(맨 끝):
  ```
  | `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` | `.gzip(..)` (note the negation) | Stops this client *sending* gzip-compressed requests; it still accepts compressed answers. Accepts `true`/`false`/`1`/`0`/`yes`/`no`/`on`/`off`. **Not an official variable** — see Differences. |
  ```

- [ ] **README "Differences from the official Go SDK"**. 항목 번호 매김과 "Four, recorded in …"/"These are implementation choices" 문단을 **실제 파일에서 읽고** 개수를 맞춰 고친다. 더할 항목(사실이 요구하는 것만):
  1. **`HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` is this SDK's own name.** The official Go SDK has a configuration field `DisableGzipCompression` (`pkg/client/client.go:153`, v1 option `WithDisableGzipCompression`) and **no environment variable at all**; Python and TypeScript have neither. Turning it off stops sending compressed requests and keeps accepting compressed answers, which is exactly what Go does (it registers the gzip codec unconditionally and only skips `UseCompressor`).
  2. **`RunOpts::desired_worker_id` is honoured on its own.** The official Python SDK drops a `desired_worker_id` unless `sticky` is also set (`clients/admin.py:388-390`); the official Go SDK has no explicit id at all, only `WithRunSticky`. Naming a worker here sends it, because an option that is silently dropped is worse than one that fails.
  3. **`RunOpts::sticky()` from a client is an error, not a no-op** — there is no worker to stick to.
  4. (Task 0의 결론이 요구하면) **정적 속도 제한의 와이어**: Python always sends `limit_values_expr = "-1"` and `duration = MINUTE` for a static limit; this SDK leaves both unset, as Go does.
  **그 밖의 "Differences" 항목은 사실이 없으면 만들지 않는다.**

- [ ] **README "Known limitations"**(`:308-`)에 Task 0이 밝힌 사실 중 사용자가 알아야 할 것을 적는다. 최소한:
  - sticky가 무엇을 보장하고 무엇을 보장하지 않는지(결론 (b)).
  - `desired_worker_id`가 그 워커에 등록되지 않은 워크플로를 가리켰을 때 무엇이 일어나는지(결론 (c)).
  - 멱등성의 CEL 스코프와, **이벤트로 트리거된 실행의 충돌은 오류가 올라올 곳이 없다**는 것(Go e2e가 고정한 사실: 이벤트 두 개 → 실행 하나, 조용히).
  - 동적 속도 제한이 실제로 적용되는지(결론 (e)).
  - 게이트가 생겼다면 그 사실과 최소 버전.

- [ ] `crates/hatchet-client/README.md`를 읽고, 위 내용 중 그 파일에도 있는 것만 같은 식으로 고친다. **quick start 절은 `examples/standalone_task.rs`와 바이트 단위로 묶여 있으므로**(`xtask/src/package_files.rs`의 테스트) 그 예제를 고치지 않는 한 손대지 않는다.

- [ ] **예제를 하나 만든다.** `crates/hatchet-client/examples/sticky_children.rs` — 기존 예제(`dag_workflow.rs`가 가장 가깝다)의 머리말·`main`·워커 기동 형태를 그대로 따른다. 내용: sticky `Soft`를 단 워크플로에서 부모 작업이 `ctx.spawn(&child, .., RunOpts::default().sticky())`로 하위 실행을 띄우고, 하위가 `ctx.worker_id()`를 찍는다. 머리말 주석에 **왜 sticky가 필요한지**(부모가 데운 로컬 캐시·체크아웃) 한 문단.

- [ ] `crates/hatchet-client/examples/README.md`에 새 예제를 한 줄로 더한다(기존 항목들의 형식을 그대로 따른다).

- [ ] **rustdoc 예제를 확인한다.** `StickyStrategy`·`Idempotency`·`RateLimit`·`RateLimitsClient`·`Workflow::sticky`·`Workflow::idempotency`·`TaskBuilder::{sticky, idempotency}`·`ClientBuilder::gzip`에 예제가 있어야 한다(Task 1–7이 이미 넣었다). `RunOpts::{sticky, desired_worker_id}`와 `Error::IdempotencyCollision`에는 아직 없으면 **각각 컴파일되는 예제를 하나씩 둔다.** 확인:
  ```sh
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked 2>&1 | tail -5
  ```

- [ ] **`docs/plans/carryover.md`를 정리한다:**
  - `## MVP 이후`의 **gzip 항목(`:10`)을 지운다** — P3이 해소했다.
  - Task 0이 밝힌 것 중 뒤 단계가 다시 볼 것을 **새 항목으로 더한다**(예: sticky `HARD`의 워커 소실 동작 미실측, 동적 속도 제한의 실효성, 이벤트 트리거 충돌이 조용한 것, `ttl_ms = 0`의 의미). 각 항목에 "P3 Task 0에서 관찰/미실측"을 붙인다.

- [ ] **밀레스톤 문서를 갱신한다.** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 P3 절 제목을 P1·P2와 같은 형식으로 바꾸고(`— **완료 (YYYY-MM-DD)**`), 바로 아래에 같은 꼴의 인용 문단으로 **계획과 달라진 점**을 적는다(최소한: `Error`가 이미 `#[non_exhaustive]`였던 것, `Idempotency`의 생성자 모양, `PutRateLimit`이 Python에도 있다는 것, 동적 속도 제한의 와이어 선택과 그 근거, `ClientBuilder::gzip`의 부호, 게이트 필요 여부, 기준 9의 재작성). `:6`의 상태 줄에도 "**P3 완료**"를 더한다.

- [ ] **Sacho 조각.** 사용자에게 보이는 변화마다 하나씩(깨는 변경 없음):
  ```sh
  sacho add --section hatchet-client sticky-workers
  sacho add --section hatchet-client idempotency
  sacho add --section hatchet-client dynamic-rate-limits
  sacho add --section hatchet-client rate-limit-upserts
  sacho add --section hatchet-client gzip-switch
  ```
  각 조각에 **무엇이 생겼는지와 짧은 코드 한 토막**을 적는다. 그다음:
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

## P3 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** `Workflow::sticky(StickyStrategy::Hard)` → `CreateWorkflowVersionRequest.sticky == Some(HARD)`; sticky 없는 워크플로는 `None`; 단독 작업도 자기 값을 싣고; 워크플로 안의 작업에 달면 `Error::InvalidDeclaration` — `declare::workflow` 단위 테스트 네 개.
- [ ] **기준 2** `Idempotency::ttl("input.order_id", 10분)` → `idempotency { expression, ttl_ms: 600000, method: Some(TTL) }`, `until_run_ends`는 `Some(STATUS)`; 빈 식과 0 기간은 `Error::InvalidDeclaration`(패닉 아님) — `declare::idempotency`·`declare::workflow` 단위 테스트.
- [ ] **기준 3** `RateLimit::dynamic("input.tenant").units_expr("input.cost").limit_expr("5").duration(Minute)` → Task 0 결론 (e)가 고른 와이어(기본: `key: ""`, `key_expr`/`units_expr`/`limit_values_expr`/`duration` 채움); `limit_expr` 없는 동적 제한은 `Error::InvalidDeclaration`; **정적 제한의 와이어는 P2 이전과 바이트 단위로 같다**(`static_rate_limit_maps_key_and_units`가 그대로 통과) — `declare::options` 단위 테스트.
- [ ] **기준 4** 목 서버: `AlreadyExists` + `IdempotencyCollisionError` details → `Error::IdempotencyCollision{existing_run_id, colliding_run_id}`; details 없는 `AlreadyExists`는 `Error::Grpc`로 남는다; 대량 트리거는 `Error::BulkIdempotencyCollision{started, collisions}`.
- [ ] **기준 5** 목 서버: `gzip(false)`로 만든 클라이언트의 요청에 `grpc-encoding`이 **없고**, `grpc-accept-encoding`에는 **여전히 `gzip`이 있다**; 기본 클라이언트는 `grpc-encoding: gzip`이다. 환경변수 경로는 `config` 단위 테스트가 덮는다(`true`/`false`/오타 셋 다).
- [ ] **기준 6** 통합(v0.107.0): 같은 키로 두 번 트리거 → 두 번째가 `Error::IdempotencyCollision`이고 `existing_run_id`가 첫 번째 실행 id다; 다른 키는 통과한다(대조군); 창이 지난 뒤에는 새 실행이 만들어진다; 핸들러는 그 키로 정확히 두 번 돈다.
- [ ] **기준 7** 통합(v0.80.0): Task 0 결론 (g)에 따라 — 게이트가 필요했다면 같은 선언이 `Error::UnsupportedFeature`로 거절되고 그 사실이 `version.rs`·README에 적혀 있다; 필요 없었다면 v0.80.0에서도 기준 6과 같은 결과가 나오고, 그 사실이 밀레스톤 완료 문단에 적혀 있다.
- [ ] **기준 8** 통합(v0.107.0; v0.80.0은 결과 기록만): 워커 둘을 띄운 상태에서 `RunOpts::sticky()`로 띄운 하위 실행이 부모와 같은 `worker_id`에서 돈다 — 그리고 **그 실행에서 부모들이 정말 두 워커로 갈렸는지**가 보고서에 적혀 있다(갈리지 않았다면 이 테스트가 증명하는 것이 줄어든다는 사실도 함께).
- [ ] **기준 9a** 통합(두 버전): `rate_limits().put(key, 1, Minute)` 뒤 `RateLimit::new(key, 1)`을 단 작업을 두 번 트리거하면 25초 창에서 **한 번만** 돈다 — 그리고 제한 없는 형제 작업이 **같은 창에서 돌았다**(대조군).
- [ ] **기준 9b** 통합(두 버전): 상한 등록 없는 `RateLimit::dynamic(..).limit_expr("1").duration(Minute)`에서 같은 tenant는 한 번, 다른 tenant는 돈다 — 또는 Task 0 결론 (e)가 밝힌 대로의 관찰이 테스트로 고정돼 있다.
- [ ] **gzip 연기 시험** 통합(두 버전): `gzip(false)` 클라이언트가 등록하고 실행을 돌려 결과를 받는다.
- [ ] **이월 해소** `carryover.md`에서 gzip 항목이 사라졌고, Task 0의 새 관찰이 항목으로 들어갔다.
- [ ] **함정 확인** 새 의존성이 늘지 않았다(`git diff` 에 `Cargo.toml` 변경이 없거나, 있다면 `prost` 한 줄이고 그 이유가 보고서에 적혀 있다). `Cargo.lock`이 바뀌지 않았다.
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `cargo build -p hatchet-client --examples --locked` 통과, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked` 경고 없음.
- [ ] 구현자가 커밋하지 않았다(`git log`의 HEAD가 `17a65ba` 그대로이고, 변경은 인덱스/작업 트리에만 있다).
