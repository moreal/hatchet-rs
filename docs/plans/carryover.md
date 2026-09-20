# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

## H5에서
- 수신 루프는 `retry::StreamErrorClass`의 네 분류를 모두 처리한다: `Transient`(무한 재연결), `Fatal`(오류 반환), `Other`(연속 10회 후 오류), `StopClean`(`Cancelled` — 오류 없이 종료). `retry`의 항목별 `#[allow(dead_code)]`를 제거한다.
- 워커 시작 순서의 첫 단계로 `Client::check_engine_version`을 호출한다.

- `Task<I, O>`·`TaskBuilder<I, O>`·`Workflow`에 핸들러를 생략하는 수동 `Debug` 구현을 추가한다(C-COMMON-TRAITS).
- `WorkflowDef::actions`/`to_request`/`wire_name`과 `Context::placeholder`의 `#[allow(dead_code)]`를 제거한다. 워커는 `PutWorkflow`용 `to_request`와 핸들러 연결용 `actions`를 같은 `WorkflowDef`에서 얻는다(둘 다 같은 `validate()`를 거친다).

## H5·H7에서 (RPC 호출부 공통)
- `retry::unary`로 감싸는 호출은 `tonic::Request::set_timeout(retry::UNARY_ATTEMPT_TIMEOUT)`로 `grpc-timeout` 헤더도 보낸다 — 로컬 타임아웃만으로는 엔진이 버려진 호출을 계속 처리한다(Go의 `WithPerRetryTimeout`은 서버에도 기한을 전달).
- `/v1.V1Dispatcher/…` 경로 테스트를 `crates/hatchet-proto/tests/grpc_paths.rs`에 추가 (처음 그 서비스를 쓰는 단계에서).

## H7에서
- 워커 없이 트리거만 하는 사용자는 버전 확인을 거치지 않는다. 첫 RPC 전에 한 번 확인할지(지연 1회) 문서로만 안내할지 결정한다.
- 트리거하는 실행 이름은 `declare::wire_name(namespace, name)`으로 만든다(등록 때와 같은 소문자화·네임스페이스 규칙). 하위 실행 트리거(H6)도 같다.

- 목 엔진의 `send_run_event`는 실행 ID별 라우팅 없이 모든 구독자에게 방송하고(읽지 않는 구독자는 32개 초과분을 버림), 구독 요청을 읽는 태스크는 `disconnect_run_subscribers` 뒤에도 기록을 계속한다. 따라서 "재연결 시 구독 ID 재전송" 기준은 이벤트 도착이 아니라 **기록된 요청**(`requests_to::<SubscribeToWorkflowRunsRequest>("SubscribeToWorkflowRuns")`)으로 단언한다. 필요하면 H7에서 testkit에 ID별 라우팅과 "구독 스트림을 `Status`로 끝내기"를 추가한다.
- `start_paused` + `MockEngine` 테스트는 `hatchet_testkit::pin_paused_clock()`을 잡는다(H4에서 실측한 가짜 시계 도약 플레이크 방지). 소켓 없는 순수 타이머 테스트는 잡지 않는다.

## H8에서
- 통합 테스트는 feature 또는 `#[ignore]`로 분리해 `check` 잡의 `cargo test --workspace`가 Docker를 요구하지 않게 한다.
- hatchet-lite가 돌려주는 실제 버전 문자열이 `version::ensure_supported`의 파서를 통과하는지 확인한다(Go SDK는 파싱 실패를 "지원함"으로 취급하지만 우리는 오류다 — `+build` 접미사 등).

- 실제 엔진에서 확인: (1) `timeout`을 빈 문자열로 등록한 작업의 실효 제한 시간(엔진 기본값; Python SDK는 항상 `60s`를 보낸다), (2) `cron_input` 없이 cron 트리거를 등록한 워크플로(Go는 `"{}"`를 채운다), (3) Rust가 등록한 `dev_agent-run`과 Go/Python이 등록한 `dev_Agent-Run`이 엔진에서 서로 다른 워크플로인지(대소문자 구분).

## H9에서
- 각 크레이트 패키지에 라이선스 파일·README 포함, `readme`·`keywords`·`categories`·`documentation` 메타데이터, `hatchet-proto` path 의존성에 `version` 병기.
- `hatchet-proto` 패키지에 상위 Hatchet MIT 고지(`api-contracts/LICENSE`)를 포함한다 — 생성 코드가 상위 proto 주석을 그대로 담은 파생물이다.
- CI에 `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features` 잡, `[package.metadata.docs.rs] all-features = true`.
- README/CHANGELOG에 "`hatchet-proto`는 prost·tonic을 재노출하므로 그 메이저 버전 변경은 breaking"을 명시. 복사한 Hatchet 버전을 `pub const`로 노출할지 검토.
- README의 "Go SDK와의 차이"에 네임스페이스 규칙을 적는다: 이미 `_`로 끝나면 덧붙이지 않는다(Python·TypeScript와 같음, Go는 `dev_` → `dev__`).
- `hatchet-client`의 TLS를 feature로 노출한다: `tls`(기본 켜짐) / `tls-ring` / `tls-aws-lc` / `tls-webpki-roots`. gzip 끄기 옵션(Go의 `DisableGzipCompression`)은 MVP 이후.
- `hatchet-client`의 `hatchet-testkit` dev-의존성은 **version 없는 path 의존성으로 유지**한다(cargo는 그런 dev-dep만 게시 때 제거한다; `version`을 붙이면 게시가 막힌다). 게시되는 `.crate`에 `tests/`가 들어가면 testkit 없이 컴파일되지 않으므로 `exclude = ["tests/**"]`를 검토한다.
- `examples/` 위치 결정 (`crates/hatchet-client/examples/` 또는 워크스페이스 멤버).

## MVP 이후
- 단독 작업에 워크플로 수준 동시성(`concurrency_arr`)을 지정하는 방법(Go의 `WithWorkflowConcurrency`에 해당). 지금은 `Task::concurrency`가 항상 작업 수준이다.

## 언제든 (유지보수자 전용 경로, 낮은 우선순위)
- `xtask`의 `vendor::install`·`codegen::run`은 대상 디렉터리를 먼저 지운다. 중간 실패 시 부분 상태가 남는다(git으로 복구 가능). 고친다면 임시 디렉터리에 만든 뒤 교체.
- `vendor-protos`의 PID 기반 임시 디렉터리 이름 → `tempfile::TempDir`.
- `cargo test --workspace`는 `protoc-bin-vendored`가 지원하는 호스트가 필요하다(신선도 테스트). musl/BSD 기여자가 생기면 AGENTS.md에 기록.
- `Client::new`는 TLS 자료(시스템 루트·인증서 파일)를 동기 I/O로 읽는다. 비동기 생성자가 필요해지면 `spawn_blocking`.
