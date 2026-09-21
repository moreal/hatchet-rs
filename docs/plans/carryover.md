# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

## H8에서
- 통합 테스트는 feature 또는 `#[ignore]`로 분리해 `check` 잡의 `cargo test --workspace`가 Docker를 요구하지 않게 한다.
- hatchet-lite가 돌려주는 실제 버전 문자열이 `version::ensure_supported`의 파서를 통과하는지 확인한다(Go SDK는 파싱 실패를 "지원함"으로 취급하지만 우리는 오류다 — `+build` 접미사 등).

- 정상 종료 순서를 실제 엔진으로 확인한다: 우리는 설계 §5.6대로 `Unsubscribe` → 드레인인데, 현재 Python SDK는 드레인 → `Unsubscribe`다. `Unsubscribe`만으로 엔진이 아직 끝나지 않은 실행을 재배정하지 않는지 본다(목 엔진은 답할 수 없다).
- 치명적 스트림 오류 경로를 좁힐지 결정한다: 지금은 Fatal 분류 전체(`NotFound`·`Unimplemented`·`InvalidArgument`·`FailedPrecondition` 포함)에서 보고 없이 진행 중 작업을 중단한다. 인증 계열(`Unauthenticated`·`PermissionDenied`)만 즉시 중단하고 나머지는 제한된 드레인을 주는 편이 작업 손실이 적다.
- 실제 엔진에서 하위 실행의 중복 제거를 확인한다: 같은 부모에서 같은 `child_key`(또는 같은 `child_index`)로 두 번 `spawn`하면 엔진이 첫 번째 실행의 ID를 돌려주는지(목 엔진은 중복 제거를 하지 않는다), 그리고 `release_slot` 뒤 엔진이 그 워커에 추가 action을 실제로 배정하는지.
- `Error::Json`은 지금 직렬화 실패 전용이다(Display: "could not serialize to JSON"). H7에서 출력 역직렬화 실패는 `Error::RunOutput`을 쓰고 `Error::Json`을 재사용하지 않는다.
- 실제 엔진에서 확인: (1) `timeout`을 빈 문자열로 등록한 작업의 실효 제한 시간(엔진 기본값; Python SDK는 항상 `60s`를 보낸다), (2) `cron_input` 없이 cron 트리거를 등록한 워크플로(Go는 `"{}"`를 채운다), (3) Rust가 등록한 `dev_agent-run`과 Go/Python이 등록한 `dev_Agent-Run`이 엔진에서 서로 다른 워크플로인지(대소문자 구분).
- 단독 작업의 `StepRunResult.task_name`이 작업 이름과 같은지(결과 선택 규칙의 전제), 실제 엔진에서 `run`의 결과 구독 순서(트리거 후 구독)로 결과를 놓치지 않는지, `BulkTriggerWorkflow`가 ID를 입력 순서로 돌려주는지 확인.

## H9에서
- 각 크레이트 패키지에 라이선스 파일·README 포함, `readme`·`keywords`·`categories`·`documentation` 메타데이터, `hatchet-proto` path 의존성에 `version` 병기.
- `hatchet-proto` 패키지에 상위 Hatchet MIT 고지(`api-contracts/LICENSE`)를 포함한다 — 생성 코드가 상위 proto 주석을 그대로 담은 파생물이다.
- CI에 `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features` 잡, `[package.metadata.docs.rs] all-features = true`.
- README/CHANGELOG에 "`hatchet-proto`는 prost·tonic을 재노출하므로 그 메이저 버전 변경은 breaking"을 명시. 복사한 Hatchet 버전을 `pub const`로 노출할지 검토.
- README의 "Go SDK와의 차이"에 네임스페이스 규칙을 적는다: 이미 `_`로 끝나면 덧붙이지 않는다(Python·TypeScript와 같음, Go는 `dev_` → `dev__`).
- `hatchet-client`의 TLS를 feature로 노출한다: `tls`(기본 켜짐) / `tls-ring` / `tls-aws-lc` / `tls-webpki-roots`. gzip 끄기 옵션(Go의 `DisableGzipCompression`)은 MVP 이후.
- `hatchet-client`의 `hatchet-testkit` dev-의존성은 **version 없는 path 의존성으로 유지**한다(cargo는 그런 dev-dep만 게시 때 제거한다; `version`을 붙이면 게시가 막힌다). 게시되는 `.crate`에 `tests/`가 들어가면 testkit 없이 컴파일되지 않으므로 `exclude = ["tests/**"]`를 검토한다.
- `examples/` 위치 결정 (`crates/hatchet-client/examples/` 또는 워크스페이스 멤버).

- README의 "Go SDK와의 차이"에: `run_many`는 실패한 묶음에서 멈추고 이미 시작된 ID를 `Error::PartialBulkTrigger`로 돌려준다(Go는 남은 묶음도 모두 보내고 오류를 합친다 — 대신 ID와 입력의 위치 대응이 깨진다).
- `AGENTS.md` 또는 `hatchet-testkit` 크레이트 문서에 테스트 규칙을 남긴다: `start_paused` + `MockEngine`(실제 소켓) 테스트는 `hatchet_testkit::pin_paused_clock()`을 잡고, 소켓 없는 순수 타이머 테스트는 잡지 않는다.

## MVP 이후
- 단독 작업에 워크플로 수준 동시성(`concurrency_arr`)을 지정하는 방법(Go의 `WithWorkflowConcurrency`에 해당). 지금은 `Task::concurrency`가 항상 작업 수준이다.
- `/v1.V1Dispatcher/…` 경로 테스트를 `crates/hatchet-proto/tests/grpc_paths.rs`에 추가 — durable 작업에서 처음 그 서비스를 쓴다(MVP는 쓰지 않는다).

## 언제든 (유지보수자 전용 경로, 낮은 우선순위)
- `xtask`의 `vendor::install`·`codegen::run`은 대상 디렉터리를 먼저 지운다. 중간 실패 시 부분 상태가 남는다(git으로 복구 가능). 고친다면 임시 디렉터리에 만든 뒤 교체.
- `vendor-protos`의 PID 기반 임시 디렉터리 이름 → `tempfile::TempDir`.
- `cargo test --workspace`는 `protoc-bin-vendored`가 지원하는 호스트가 필요하다(신선도 테스트). musl/BSD 기여자가 생기면 AGENTS.md에 기록.
- `Client::new`는 TLS 자료(시스템 루트·인증서 파일)를 동기 I/O로 읽는다. 비동기 생성자가 필요해지면 `spawn_blocking`.
