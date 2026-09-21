# hatchet-rs MVP 작업 계획

> **실행하는 에이전트에게:** 이 문서는 단계(H0–H9)별 작업 분해다. 각 단계를 시작할 때 superpowers:writing-plans로 **코드 수준 계획**(파일·테스트 코드·구현 코드·명령)을 `docs/plans/`에 먼저 쓰고, superpowers:subagent-driven-development(권장) 또는 superpowers:executing-plans로 실행한다. 단계 순서를 지키고, 각 단계의 합격 기준을 모두 통과해야 다음 단계로 간다.

**Goal:** Hatchet v0.107.0 엔진에 Rust 워커를 붙이고 작업을 트리거할 수 있는 SDK(`hatchet-client`, `hatchet-proto`)의 MVP.

**Spec:** `docs/2026-09-19-hatchet-rs-design.md` (원본: exp-helper `docs/superpowers/specs/2026-09-19-hatchet-rs-design.md`)

## Global Constraints

- Rust edition 2024, tokio, tonic·prost(같은 메이저 버전 계열), `tracing`, `thiserror`, `serde`/`serde_json`.
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 복사하지 않는다.** 참고는 공식 Hatchet 저장소(v0.107.0)의 Go·Python·TypeScript SDK와 proto만.
- proto는 v0.107.0의 `api-contracts/`를 수정 없이 복사한다. 생성 코드는 커밋하고 사용자 빌드에 `protoc`를 요구하지 않는다.
- 최소 지원 엔진 v0.80.0. 미만이면 연결 시 명확한 오류.
- 와이어 동작은 설계 문서 §5를 따른다. 의도적으로 Go와 다르게 하는 것은 정상 종료(Python 방식, 진행 중 작업 대기)와 작업 단위 워커 라벨 지원뿐이다.
- 라이선스 MIT OR Apache-2.0.
- crates.io 게시, GitHub 공개 설정 변경, 태그 푸시는 **대표 승인 없이 하지 않는다**.
- 모든 단계에서 `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`가 통과해야 한다.

---

## H0. 저장소 준비

- **산출물:** 워크스페이스 `Cargo.toml`(members `crates/*`, `xtask`), `LICENSE-MIT`, `LICENSE-APACHE`, `README.md`(목적·상태: pre-alpha), `AGENTS.md`(이 계획의 Global Constraints 요약과 테스트 명령), `docs/`에 설계 문서·이 계획 사본, CI 워크플로(fmt, clippy, 단위 테스트; 통합 테스트는 H8에서 추가), `.gitignore`.
- **합격 기준:** 빈 크레이트 두 개(`hatchet-proto`, `hatchet-client`)와 `xtask`가 빌드되고 CI 명령 3종이 통과.

## H1. `hatchet-proto`: proto 복사와 코드 생성

- **산출물:**
  - `xtask vendor-protos <tag>`: 공식 저장소의 해당 태그에서 `api-contracts/` 7개 proto를 복사하고 `api-contracts/VERSION`에 태그·커밋을 기록.
  - `xtask codegen`: `protoc-bin-vendored` + tonic/prost 빌드 도구로 `crates/hatchet-proto/src/gen/`에 생성, 클라이언트와 **서버** 코드 모두 생성(목 서버용, 서버는 feature `server`로 분리).
  - `crates/hatchet-proto/src/lib.rs`: 설계 §3.1의 모듈 배치(`root` 안에 `v1`), 공개 재노출.
- **합격 기준:**
  - `xtask codegen`을 다시 돌려도 diff가 없음(결정성).
  - 테스트: 생성된 클라이언트의 gRPC 경로가 `/Dispatcher/Register`, `/Dispatcher/ListenV2`, `/EventsService/Push`, `/WorkflowService/TriggerWorkflow`, `/v1.AdminService/PutWorkflow`와 일치.
  - 테스트: `WorkflowService` 요청이 참조하는 `v1` 타입이 컴파일되고 prost 인코딩·디코딩 왕복이 됨.
- **참고:** `sdks/python/generate.sh:65-87`(컴파일 대상과 include 경로).

## H2. 설정과 연결

- **산출물:** `config`(토큰 JWT payload 디코딩, 환경변수, 우선순위 명시 > 환경변수 > 클레임, 네임스페이스 정규화·적용 함수, TLS 전략), `transport`(tonic 채널: TLS·SNI 또는 평문, keepalive 10s/60s·유휴 중 ping, gzip, `authorization: Bearer` 인터셉터), `retry`(단항 재시도 정책과 스트림 백오프·오류 분류 순수 함수), `GetVersion`으로 최소 버전 확인.
- **합격 기준 (단위 테스트):**
  - 세 클레임이 있는 토큰 → 테넌트·서버 URL·gRPC 주소. 잘린 토큰·클레임 누락 → 명확한 오류.
  - 환경변수·명시 설정이 클레임을 덮어씀.
  - 네임스페이스 `Dev` → `dev_`, 이미 접두가 있으면 중복하지 않음, cron 식은 그대로.
  - 스트림 오류 분류 표(설계 §5.4)의 각 코드가 올바른 분류로 매핑.
  - 백오프: 시도 n의 상한이 `min(30s, 1s·2ⁿ)`이고 결과가 `[0, 상한]` 안(시드 고정).
  - 버전 비교: `"v0.79.9"` 거부, `"v0.80.0"`·`"v0.107.0"` 허용, 파싱 불가 문자열 오류.
- **참고:** `pkg/client/loader/loader.go`, `sdks/typescript/src/util/config-loader/token.ts`, `sdks/python/hatchet_sdk/config.py`, `pkg/client/client.go:342-403`, `pkg/client/retry/*`, `pkg/client/stream_classify.go`, `sdks/go/engine_version.go`.

## H3. 선언 API와 등록 매핑

- **산출물:** `declare` 모듈 — 단독 작업·워크플로 빌더(설계 §4 스케치 기준으로 최종 시그니처 확정), 옵션(재시도·백오프·두 제한 시간·동시성·정적 속도 제한·작업 단위 원하는 라벨·cron·이벤트·cron 입력·기본 우선순위·부모), 선언 → `v1::CreateWorkflowVersionRequest` 변환 함수, action id·제한 시간 문자열 규칙.
- **합격 기준 (단위 테스트, 기대 proto 메시지와 비교):**
  - 단독 작업 `Agent-Run`(네임스페이스 `dev`) → 워크플로 이름 `dev_agent-run`, action `dev_agent-run:agent-run`, timeout `"7200s"`, `slot_requests {"default":1}`, `inputs "{}"`.
  - 두 작업 DAG에서 `parents`가 readable id로 채워짐.
  - 동시성 `expression "input.device_id", max_runs 1, strategy GROUP_ROUND_ROBIN` 매핑.
  - 작업 단위 라벨 `os = "macos" (required)`, `mem >= 8 (weight 50)` 매핑.
  - 이벤트 트리거 키에 네임스페이스 적용, cron 식에는 미적용.
  - 같은 워크플로 안 작업 이름 중복은 **패닉이 아니라 오류**.
- **참고:** `sdks/go/internal/declaration.go:715-813`, `sdks/go/internal/task/task.go:143-406`, `sdks/python/hatchet_sdk/runnables/task.py:493-505`, `pkg/client/types/file.go`.

## H4. 목 서버 테스트 도구

- **산출물:** 테스트 전용 크레이트 또는 `hatchet-client`의 `dev-dependencies`용 모듈 `testkit` — 생성된 서버 트레이트로 `Dispatcher`·`AdminService`·`EventsService`·`WorkflowService`를 구현한 가짜 서버. 기능: 받은 요청 기록, 테스트가 `AssignedAction`을 밀어 넣기, 스트림을 임의로 끊기, 특정 RPC에 지정한 gRPC 상태 반환, 버전 문자열 지정.
- **합격 기준:** testkit 자체 테스트 — 클라이언트가 연결해 `GetVersion`·`Register`를 호출하면 기록되고, 밀어 넣은 action이 `ListenV2` 스트림으로 전달되고, 끊기 명령으로 스트림이 종료됨.

## H5. 워커 런타임

- **산출물:** `worker` 모듈 — 빌더(이름·슬롯·라벨·등록할 작업/워크플로·종료 대기 시간), 시작 순서(버전 확인 → PutWorkflow 전부 → Register), `ListenV2` 재연결 루프, 4초 heartbeat, 슬롯 세마포어, 작업 실행(입력 역직렬화, 핸들러 호출, 패닉 포착), STARTED·COMPLETED·FAILED 보고와 재시도, 취소 처리, `run_until_shutdown`(SIGINT·SIGTERM)과 `shutdown()`.
- **합격 기준 (목 서버 테스트):**
  - **스트림을 끊은 뒤 새 action을 밀어 넣으면 워커가 다시 연결해 실행한다** (같은 worker_id, Register 재호출 없음).
  - Unauthenticated로 끊으면 워커가 오류와 함께 종료.
  - heartbeat가 시작 직후 1회, 이후 약 4초 간격(시간 제어 가능한 tokio 테스트 시계 사용).
  - 성공 핸들러 → STARTED 후 COMPLETED(payload = JSON 출력). 오류 → FAILED(payload = JSON 문자열), `TaskError::non_retryable`이면 `should_not_retry=true`. 패닉 → FAILED.
  - 입력 JSON이 타입과 맞지 않으면 FAILED(재시도 불가)로 보고하고 워커는 계속 동작.
  - `CANCEL_STEP_RUN` → 핸들러의 취소 신호 발동, 완료·실패 이벤트를 보내지 않음.
  - 슬롯 2인 워커에 action 3개 → 동시에 최대 2개 실행.
  - 정상 종료: 수신 중단 → `Unsubscribe` → 진행 중 작업 완료 대기, 대기 시간 초과 시 취소.
- **참고:** `pkg/client/action_listener.go`, `pkg/client/dispatcher.go:297-425`, `pkg/worker/worker.go:537-779, 1043-1140`, `pkg/worker/middleware.go`, `sdks/python/hatchet_sdk/worker/worker.py:702-723`.

## H6. 작업 컨텍스트

- **산출물:** `Context` — 입력(이미 역직렬화된 값 외 원문 접근), `parent_output::<T>(task)`, `additional_metadata`, `retry_count`, ID들, `is_cancelled()`/`cancelled()` future, `refresh_timeout(dur)`(h·m·s 문자열 변환), `release_slot()`, `log(msg)`(1만 자 절단), `put_stream(bytes)`(인덱스 증가), `upsert_labels(..)`, 하위 실행 트리거(`parent_id` 등 설정).
- **합격 기준 (목 서버 테스트):** 각 메서드가 설계 §5.5·§5.7의 필드로 RPC를 호출. `refresh_timeout(90분)` → `"90m"` 또는 `"5400s"`(엔진 허용 단위). `log`에 2만 자 → 1만 자로 잘림. `put_stream` 세 번 → 인덱스 0,1,2. 부모 출력이 없으면 명확한 오류.
- **참고:** `pkg/worker/context.go:43-632`.

## H7. 클라이언트: 이벤트와 실행

- **산출물:** `client.events().push/bulk_push`, 작업·워크플로의 `run_no_wait`·`run`·`run_many`, 실행 옵션(메타데이터·우선순위 1–3·원하는 라벨), 공유 결과 구독 스트림(재연결 시 구독 ID 재전송), 대량 트리거 분할(1000건·3 MiB).
- **합격 기준 (목 서버 테스트):** push 요청의 키 네임스페이스·payload·metadata JSON 문자열. `run`이 FINISHED 결과의 출력 JSON을 타입으로 돌려줌, 결과에 error가 있으면 실패 오류. 결과 대기 중 스트림을 끊어도 재구독 후 결과를 받음. 2500건 대량 트리거 → 3회 호출.
- **참고:** `pkg/client/event.go:166-291`, `pkg/client/admin.go:42-98, 454-628`, `pkg/client/listener.go:134-268`, `pkg/client/workflow.go:137-145`.

## H8. 통합 테스트 (실제 엔진)

- **산출물:** testcontainers 기반 하네스(Postgres 15 + hatchet-lite, 설계 §6 환경변수·포트·기본 테넌트·토큰 발급, 매핑 포트로 `host_port` 덮어쓰기, 테스트 간 컨테이너 공유), `HATCHET_LITE_VERSION` 환경변수로 버전 선택, CI 통합 테스트 잡(최소 지원 v0.80.x와 v0.107.0 두 버전).
- **합격 기준 (통합 테스트):**
  1. 단독 작업 등록 → `run` → 출력 일치.
  2. 두 작업 DAG → 자식이 부모 출력을 읽음.
  3. 이벤트 트리거 워크플로 → `push` 후 실행됨.
  4. 실패 작업 `retries(1)` → 두 번 시도 후 실패, `non_retryable`은 한 번만.
  5. 실행 취소(REST 대신 테스트에서 엔진 API 또는 `CancelTasks` 사용) → 핸들러가 취소 신호를 받음.
  6. 원하는 라벨 `os=linux` 작업은 `os=linux` 워커에만 배정 (라벨이 다른 워커 둘을 띄워 확인).
  7. 동시성 키 한도 1 → 같은 키 작업 두 개가 겹치지 않음.
  8. 장시간 작업이 `refresh_timeout`으로 원래 제한 시간을 넘겨 완료.
  9. 정상 종료 중 진행 중 작업이 완료 보고됨.

## H9. 예제·문서·출시 준비

- **산출물:** `examples/`(단독 작업, DAG, 이벤트 트리거, 장시간 작업+취소, 라벨 배정), 공개 API rustdoc(모든 공개 항목), README(설치·빠른 시작·지원 범위·최소 엔진 버전·Go SDK와의 차이), `CHANGELOG.md`(이후 Sacho가 관리하는 `CHANGES.md` + `changes.d/`로 대체), crates.io 메타데이터.
- **합격 기준:** `cargo doc --no-deps` 경고 없음, 예제가 hatchet-lite 상대로 실행됨(수동 확인 절차를 README에 기록), `cargo publish --dry-run` 통과. **실제 게시는 대표 승인 후.**

---

## 이후 단계 (MVP 이후, 우선순위 순)

1. REST 클라이언트 생성(`openapi.yaml`) — runs 조회·취소·재실행, crons·schedules CRUD, workers 목록.
2. 조건(wait_for·skip_if·cancel_if), on_failure·on_success.
3. durable 작업 (`V1Dispatcher.DurableTask`, 결정성 요구 — 별도 설계 필요).
4. 배치 작업, 멱등성, sticky, 속도 제한 식.
5. OpenTelemetry, 출력 스트림 구독.
