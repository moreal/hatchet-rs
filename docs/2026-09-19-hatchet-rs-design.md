# hatchet-rs: Rust용 Hatchet SDK 설계

- 작성일: 2026-09-19
- 상태: 설계 확정 (범위·시작 방식·이름은 대표 결정, 세부는 비서 추천안)
- 저장소: `hatchet-rs` (신규, 대표가 생성) / 크레이트: `hatchet-client`, `hatchet-proto`
- 상위 맥락: 에이전트 본부 아키텍처(별도 저장소 exp-helper의 `docs/superpowers/specs/2026-09-18-agent-hq-architecture.md`)의 실행 뼈대가 Hatchet으로 바뀌면서, Rust로 쓰는 fleet-worker가 Hatchet과 통신하기 위한 SDK가 필요해졌다. 이 SDK는 플릿과 독립된 범용 오픈소스 라이브러리로 만든다.

## 1. 목적과 범위

Hatchet(셀프 호스팅 작업 큐·워크플로 엔진)에 Rust로 워커를 붙이고 작업을 트리거하는 SDK. Hatchet 공식 SDK는 Go·Python·TypeScript·Ruby뿐이고, 커뮤니티 Rust SDK 두 개는 워커 재연결 버그·기능 누락·라이선스 부재 때문에 쓰지 않는다. 공식 SDK와 proto만 참고해 **처음부터 새로** 작성한다 (커뮤니티 코드 복사 금지).

### MVP에 포함

| 영역 | 내용 |
|---|---|
| 설정·연결 | 토큰(JWT 클레임) 해석, `HATCHET_CLIENT_*` 환경변수, 네임스페이스, TLS(none·tls·mtls), keepalive·gzip·인증 헤더를 가진 tonic 채널 |
| 선언·등록 | 단독 작업과 워크플로(부모 작업으로 DAG), 재시도·백오프, 실행·스케줄 제한 시간, CEL 동시성, 정적 속도 제한, **작업 단위 워커 라벨**(Go SDK의 v1 작업 옵션에는 없음 — deprecated v0 API에는 단계별 라벨이 있었다), cron·이벤트 트리거, cron 입력, 기본 우선순위, `v1.AdminService/PutWorkflow` 등록 |
| 워커 런타임 | `Register`(라벨·slot_config·runtime_info), `ListenV2` 재연결 루프(백오프·오류 분류), 4초 heartbeat, 슬롯 세마포어, 작업별 취소 토큰, 패닉 포착, STARTED·COMPLETED·FAILED 보고, 재시도 불가 오류, 정상 종료(수신 중단 → Unsubscribe → 진행 중 작업 대기) |
| 작업 컨텍스트 | 입력·부모 결과·메타데이터·재시도 횟수·ID 조회, `refresh_timeout`, `release_slot`, `log`, `put_stream`, `upsert_labels`, 하위 실행 트리거 |
| 클라이언트 | 이벤트 `push`·`bulk_push`, 실행 `run_no_wait`·`run`(결과 대기)·`run_many`, 실행별 원하는 워커 라벨 |

### MVP 이후

durable 작업(`V1Dispatcher.DurableTask` 양방향 스트림), 배치 작업, wait_for·skip_if·cancel_if 조건, on_failure·on_success, 멱등성, sticky, 속도 제한 식, REST 관리 기능(runs·crons·schedules·workers·filters·webhooks·logs·metrics — `openapi.yaml`에서 생성), 출력 스트림 구독, OpenTelemetry, 구버전 엔진 호환(`Listen` v1, 레거시 `slots`, `START_GET_GROUP_KEY`).

### 비목표

- 커뮤니티 SDK와의 API 호환.
- v0.80.0 미만 엔진 지원 (`GetVersion`으로 확인하고 미만이면 명확한 오류). 2026-09-23 대표 결정으로 MVP 이후에도 하지 않는다.

## 2. 기준 버전과 호환성 정책

- 기준: Hatchet **v0.107.0** (태그가 가리키는 커밋 `22e6fc9`). proto는 이 버전의 `api-contracts/`를 그대로 복사해 저장소에 둔다.
- 최소 엔진: **v0.80.0** (slot_config는 v0.78.23+, DurableTask 스트림은 v0.80.0+). `GetVersion`은 정수가 아니라 `"v0.80.0"` 같은 semver 문자열을 돌려준다(`sdks/go/engine_version.go`).
- proto 갱신 절차: `xtask vendor-protos <tag>` → `xtask codegen` → 단위·목 서버·통합 테스트(최소 지원 버전과 최신 버전) 통과 후 병합. 생성 코드는 커밋한다.

## 3. 저장소 구조

```
hatchet-rs/
├─ Cargo.toml                 워크스페이스 (edition 2024)
├─ api-contracts/             v0.107.0에서 복사한 proto (수정 금지)
├─ crates/
│  ├─ hatchet-proto/          생성된 prost·tonic 코드 (커밋됨, build.rs 없음 → 사용자에게 protoc 불필요)
│  └─ hatchet-client/         공개 SDK
│     └─ src/{config, transport, retry, declare, worker, context, client, error}.rs(또는 디렉터리)
├─ xtask/                     vendor-protos, codegen (protoc-bin-vendored 사용)
├─ tests/ 또는 crates/hatchet-client/tests/   통합 테스트 (testcontainers + hatchet-lite)
├─ examples/                  단독 작업, 워크플로, 이벤트 트리거, 장시간 작업
└─ docs/                      이 설계 문서와 작업 계획 사본
```

라이선스는 Rust 관례대로 **MIT OR Apache-2.0** 이중 라이선스.

### 3.1 proto 코드 생성

- 7개 파일을 `api-contracts/`를 include 경로로 한 번에 컴파일: `dispatcher/dispatcher.proto`, `events/events.proto`, `workflows/workflows.proto`, `v1/workflows.proto`, `v1/dispatcher.proto`, `v1/shared/condition.proto`, `v1/shared/trigger.proto`. 외부 의존은 `google/protobuf/timestamp.proto`뿐 (`prost-types`).
- `dispatcher`·`events`·`workflows`(v0) 세 파일은 **package 선언이 없어** prost가 `_.rs`로 생성하고, `workflows.proto`가 `.v1.*` 타입을 참조한다. 따라서 `v1` 모듈을 `_.rs`를 include하는 모듈의 하위에 둔다(추론, 컴파일로 확인):
  ```rust
  pub mod root {
      include!("gen/_.rs");
      pub mod v1 { include!("gen/v1.rs"); }
  }
  ```
- gRPC 경로: 패키지 없는 서비스는 `/Dispatcher/…`, `/EventsService/…`, `/WorkflowService/…`, v1은 `/v1.AdminService/…`, `/v1.V1Dispatcher/…`.
- 멱등성 충돌 등은 `google.rpc.Status` details로 오므로 `tonic-types`로 디코딩한다(MVP에서는 원문 보존만).

## 4. 공개 API 스케치

아래는 방향을 정하는 스케치이고, 최종 시그니처는 구현 계획에서 확정한다.

```rust
// 설정과 클라이언트
let client = hatchet_client::Client::from_env()?;            // HATCHET_CLIENT_TOKEN 등
let client = hatchet_client::Client::builder()
    .token(t).host_port("localhost:7077").namespace("dev").tls(Tls::None).build()?;

// 작업 선언
#[derive(Deserialize, Serialize)] struct In { repo: String }
#[derive(Deserialize, Serialize)] struct Out { pr: Option<String> }

let task = client.task::<In, Out>("agent-run")
    .retries(1)
    .execution_timeout(Duration::from_secs(2 * 3600))
    .concurrency(Concurrency::expr("input.device_id").max_runs(1).strategy(GroupRoundRobin))
    .worker_label("os", DesiredLabel::eq("macos").required())
    .on_events(["approval.granted"])
    .handler(|ctx: Context, input: In| async move { /* ... */ Ok(Out { pr: None }) });

let wf = client.workflow("pipeline").cron("0 * * * *")
    .task(&a).task(&b);

// 워커
let worker = client.worker("mac-studio-1")
    .slots(2)
    .label("os", "macos").label("xcode", "16")
    .register(&task).register(&wf)
    .build().await?;
worker.run_until_shutdown().await?;                            // SIGINT·SIGTERM → 정상 종료

// 작업 안에서
ctx.refresh_timeout("30m").await?;
ctx.log("building").await?;
ctx.upsert_labels([("busy", "true")]).await?;
if ctx.is_cancelled() { /* ... */ }
Err(TaskError::non_retryable("bad input"))

// 트리거와 이벤트
let run = task.run_no_wait(&client, &In { .. }, RunOpts::default()).await?;
let out: Out = task.run(&client, &In { .. }, RunOpts::default()).await?;   // 결과 대기
client.events().push("approval.granted", &json!({"issue": "BLOG-12"}), PushOpts::default()).await?;
```

- 핸들러: `Fn(Context, I) -> impl Future<Output = Result<O, TaskError>> + Send` (`I: DeserializeOwned`, `O: Serialize`).
- 비동기 런타임: tokio. 로그: `tracing`. 오류: `thiserror` 기반 `hatchet_client::Error`.

> **구현된 API가 위 스케치와 다른 점** (스케치는 그대로 두고, 실제 시그니처는 rustdoc이 기준이다):
> - `ctx.refresh_timeout(Duration::from_secs(30 * 60))` — 문자열이 아니라 `Duration`을 받는다(엔진이 받는 `"30m"` 문자열은 SDK가 만든다).
> - 부모 지정은 `b.parents([&a])`가 아니라 `b.parent(&a)`이고, 부모마다 한 번씩 호출한다.
> - `Task::run(&client, …)`·`Task::run_no_wait(&client, …)`는 스케치대로 유지했다(선언이 클라이언트에 묶이지 않는다).
> - 핸들러 안에서 `ctx.log(..).await?`처럼 `?`를 쓰지 않는다 — 로그 한 줄이 못 나갔다고 작업 전체를 실패·재시도시킬 이유는 없다. 오류는 `tracing`으로 남기고 넘어간다.
> - 이벤트는 `client.events()`가 돌려주는 `EventsClient`의 `push`·`bulk_push`로 보낸다.

## 5. 와이어 규칙 (공식 Go SDK와 맞출 동작)

근거 파일은 Hatchet v0.107.0 기준 경로다.

### 5.1 토큰·환경변수·네임스페이스
- 토큰은 JWT이며 **서명을 검증하지 않고** payload만 base64 디코딩해 `sub`(테넌트 ID), `server_url`, `grpc_broadcast_address`를 읽는다 (`pkg/client/loader/loader.go:72-98`, `sdks/typescript/src/util/config-loader/token.ts`).
- 환경변수 `HATCHET_CLIENT_` 접두: `TOKEN`, `HOST_PORT`, `SERVER_URL`, `TENANT_ID`, `NAMESPACE`, `TLS_STRATEGY`(none·tls·mtls, 기본 tls), `TLS_CERT_FILE`, `TLS_KEY_FILE`, `TLS_ROOT_CA_FILE`, `TLS_SERVER_NAME` (`sdks/python/hatchet_sdk/config.py:25-34, 242-279`). 명시 설정 > 환경변수 > 토큰 클레임.
- TLS 서버 이름 기본값은 host_port의 호스트 부분 (`loader.go:100-118`).
- 네임스페이스는 소문자로 바꾸고 `_`를 붙여, 이미 붙어 있지 않으면 워크플로 이름(따라서 action id)·이벤트 키·트리거하는 실행 이름 앞에 붙인다. cron 식에는 붙이지 않는다 (`loader.go:120-124`, `sdks/go/internal/declaration.go:168-183`).

### 5.2 연결
- 모든 gRPC 호출 메타데이터: `authorization: Bearer <token>` (`pkg/client/context.go:23-31`).
- keepalive 10초, keepalive timeout 60초, 스트림이 없어도 ping 허용, gzip 송수신 (`pkg/client/client.go:342-358`).
- 단항 호출 재시도: `ResourceExhausted·DeadlineExceeded·Internal·Unavailable`에 대해 최대 5회, 시도당 30초, full jitter `5s·2ⁿ` 상한 80초 (`pkg/client/retry/grpc.go:14-44`, `backoff.go:12-20`).

### 5.3 등록
- 순서: 모든 워크플로 `v1.AdminService/PutWorkflow` → `Dispatcher/Register` → `ListenV2` + heartbeat (`sdks/go/client.go:301-305`).
- action id = `lower(<ns><workflow>:<task>)` (`sdks/go/internal/task/task.go:404-406`). 단독 작업은 작업 이름이 곧 워크플로 이름.
- 제한 시간은 `"<초>s"` 문자열 (`task.go:354-360`), `RefreshTimeout` 증가분은 h·m·s 단위만 허용.
- `slot_requests`: 일반 작업 `{"default": 1}` (MVP는 durable 없음).
- `CreateWorkflowVersionRequest`: `name`, `description`, `version`, `event_triggers`(네임스페이스 적용), `cron_triggers`, `cron_input`(JSON), `concurrency_arr`(단수 `concurrency`는 쓰지 않음), `default_priority`. 작업(`CreateTaskOpts`): `readable_id`, `action`, `timeout`, `schedule_timeout`, `retries`, `backoff_factor`, `backoff_max_seconds`, `parents`, `rate_limits`, `concurrency[]{expression, max_runs, limit_strategy}`, `worker_labels`(map → `DesiredWorkerLabels{str_value|int_value, required, comparator, weight}`), `slot_requests`, `inputs="{}"` (Python과 동일) (`admin.go:300-314`, `declaration.go:715-813`, `task.go:143-387`, `sdks/python/hatchet_sdk/runnables/task.py:493-505`).
- `Register`: `worker_name`(기본 호스트명), `actions`, `labels`(문자열·정수만), `slot_config`(`{"default": slots}`), `runtime_info{os, sdk_version, extra="rust"}` — `language`는 **보내지 않는다**(SDKS enum에 Rust가 없고, `UNKNOWN`을 보내면 엔진이 `invalid sdk: UNKNOWN`으로 `Register`를 거부한다 — 2026-09-21 hatchet-lite v0.107.0에서 확인), `language_version`도 생략(빌드 스크립트 없이 알 수 있는 정직한 값이 없다) → 응답 `worker_id` (`pkg/client/dispatcher.go:297-337`).

### 5.4 작업 수신 루프
- `ListenV2(worker_id)` 서버 스트림. 끊기면 **같은 worker_id로 ListenV2만 다시 연다** (Register 재호출 없음) (`action_listener.go:179-205`).
- 백오프: full jitter `1s·2ⁿ`, 상한 30초 (`retry/stream.go:27-47`).
- 오류 분류 (`stream_classify.go:45-68`, `retry/stream.go:58-85`):

| 분류 | 코드 | 동작 |
|---|---|---|
| 일시적 | 스트림 종료(EOF), Unavailable, Internal, DeadlineExceeded, ResourceExhausted | 무한 재시도 |
| 치명적 | Unauthenticated, PermissionDenied, InvalidArgument, FailedPrecondition, NotFound, Unimplemented | 워커 종료, 오류 반환 |
| 그 밖 | 나머지 | 연속 10회 실패 시 종료 |

- heartbeat: 즉시 한 번, 이후 4초마다 `{worker_id, heartbeat_at=now}`. 실패는 로그만 남기고 계속 (`action_listener.go:61-109`).
- `AssignedAction.action_type`: `START_STEP_RUN`, `CANCEL_STEP_RUN` 처리. `START_BATCH`·`START_GET_GROUP_KEY`는 MVP에서 로그 후 무시.
- `action_payload`는 JSON 문자열 `{"input", "parents": {작업: 출력}, "triggers", "user_data", "step_run_errors", "triggered_by"}`, `additional_metadata`는 JSON 객체 문자열 (`pkg/worker/context.go:247-255, 897-919`). 후속 RPC의 키는 `task_run_external_id`.

### 5.5 결과 보고와 취소
- `SendStepActionEvent`: worker_id·job_id·job_run_id·task_id·task_run_external_id·action_id·retry_count를 action에서 복사하고 timestamp는 현재 (`dispatcher.go:378-425`).
  - STARTED: 비동기, 30초 제한.
  - COMPLETED: `event_payload = json(output)`.
  - FAILED: `event_payload = json(error message 문자열)`, 재시도 불가 오류면 `should_not_retry = true`. 패닉도 FAILED로 보고 (`worker.go:1106-1140`, `middleware.go:45-75`).
  - 보고 자체는 단항 재시도 규칙으로 재전송.
- `CANCEL_STEP_RUN`: `task_run_external_id`의 취소 토큰을 발동하고 **이벤트는 보내지 않는다** (`worker.go:738-744, 1043-1067`).

### 5.6 정상 종료
Go는 진행 중 작업을 기다리지 않지만 Python은 기다린다 (`sdks/python/hatchet_sdk/worker/worker.py:702-723`). hatchet-rs는 Python 방식을 따른다: 수신 루프 중단 → `Unsubscribe{worker_id}` → 진행 중 작업을 제한 시간(기본 30초, 설정 가능)까지 기다림 → 남은 작업은 취소 토큰 발동.

### 5.7 트리거·결과·이벤트
- 실행 트리거: `WorkflowService/TriggerWorkflow{name(네임스페이스), input(JSON), additional_metadata(JSON), priority, desired_worker_labels}` → `workflow_run_id`. 하위 실행은 `parent_id`, `parent_task_run_external_id`, `child_index`, `child_key` 추가 (`admin.go:42-98, 454-506`).
- 대량 트리거: `BulkTriggerWorkflow`, 1000건 또는 3 MiB 단위로 나눔 (엔진 gRPC 한도 4 MB) (`admin.go:558-628`).
- 결과: 공유 `SubscribeToWorkflowRuns` 양방향 스트림 하나에 `{workflow_run_id}`를 보내고 `WorkflowRunEvent(FINISHED).results[]{task_name, output(JSON), error}`를 받는다. 재연결하면 구독 중인 ID를 모두 다시 보낸다. 결과 중 하나라도 error가 있으면 실패 (`listener.go:158-268`, `pkg/client/workflow.go:137-145`).
- 이벤트: `EventsService/Push{key(네임스페이스), payload(JSON), event_timestamp, additional_metadata(JSON), priority, scope}`, `BulkPush` 동일 (`event.go:166-291`).
- 로그: `PutLog`, 메시지 1만 자 제한, level "INFO", `task_retry_count` 포함 (`context.go:542-587`). 스트림: `PutStreamEvent`, `event_index` 단조 증가 (`context.go:615-626`).

## 6. 테스트 전략

| 층 | 대상 | 방법 |
|---|---|---|
| 단위 | 토큰·환경변수·네임스페이스, 백오프 계산, 오류 분류, 제한 시간 문자열, 선언 → `CreateWorkflowVersionRequest` 매핑 | 순수 함수 테스트, 매핑은 기대 proto 메시지와 비교 |
| 목 서버 | 워커 런타임 전체 | 생성된 tonic 서버 트레이트로 `Dispatcher`·`AdminService`·`EventsService`·`WorkflowService` 가짜 서버를 테스트에서 띄운다. **스트림이 끊겼을 때 재연결해 작업을 계속 받는지**(커뮤니티 SDK의 실제 버그 회귀 테스트), 치명적 오류 시 종료, heartbeat 주기, 취소 시 이벤트 없음, 패닉 → FAILED, 정상 종료 순서, 슬롯 한도 |
| 통합 | 실제 엔진과 왕복 | testcontainers로 Postgres 15 + `ghcr.io/hatchet-dev/hatchet/hatchet-lite:<버전>` 실행 |
| 버전 행렬 | 최소 지원(v0.80.x)과 최신 | CI에서 두 버전으로 통합 테스트 |

통합 테스트 환경 사실 (문서·커뮤니티 테스트 코드에서 확인, 코드 복사는 하지 않음):
- hatchet-lite 환경변수: `DATABASE_URL`, `SERVER_AUTH_COOKIE_DOMAIN=localhost`, `SERVER_AUTH_COOKIE_INSECURE=t`, `SERVER_GRPC_BIND_ADDRESS=0.0.0.0`, `SERVER_GRPC_INSECURE=t`, `SERVER_GRPC_BROADCAST_ADDRESS=localhost:7077`, `SERVER_GRPC_PORT=7077`, `SERVER_URL=http://localhost:8888`, `SERVER_AUTH_SET_EMAIL_VERIFIED=t`, `SERVER_INTERNAL_CLIENT_INTERNAL_GRPC_BROADCAST_ADDRESS=localhost:7077`. Hatchet `AGENTS.md`에 따라 CI에서는 `SERVER_SECURITY_CHECK_ENABLED=false`.
- 포트: 8888(API·UI), 7077(gRPC).
- 기본 테넌트 ID `707d0855-80ab-4e1f-a156-f1c4546cbf52`, 준비 완료 로그 "created tenant <ID>".
- 토큰 발급: 컨테이너 안에서 `/hatchet-admin token create --config /config --tenant-id <ID>`.
- 토큰의 `grpc_broadcast_address`는 `localhost:7077`이므로, 테스트는 컨테이너의 매핑된 포트로 `host_port`를 **덮어써야** 한다 (설정 우선순위 검증도 겸함).

## 7. 우리 플릿에서의 쓰임 (참고)

fleet-worker가 이 SDK로 필요로 하는 것: 머신 능력 라벨로 등록, 작업 단위 원하는 라벨(`os`, `tool`, `device`), 디바이스 ID를 키로 한 동시성 1, 장시간 에이전트 작업의 `refresh_timeout`, 취소, `approval.granted` 이벤트로 시작하는 결재 워크플로, Jira 브리지 cron, 이벤트 push. MVP 범위가 이를 모두 포함한다.
