# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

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
- **치명적 스트림 오류 경로를 좁힐지 결정한다**(H8에서 이월 — H8은 정책을 바꾸지 말고 관찰만 하기로 했고, 실제 엔진에서 이 경로가 한 번도 발동하지 않아 새 근거가 없다). 지금은 Fatal 분류 전체(`NotFound`·`Unimplemented`·`InvalidArgument`·`FailedPrecondition` 포함)에서 보고 없이 진행 중 작업을 중단한다. 인증 계열(`Unauthenticated`·`PermissionDenied`)만 즉시 중단하고 나머지는 제한된 드레인을 주는 편이 작업 손실이 적다.
- **대소문자 구분 확인**(H8에서 이월 — 미검증): Rust가 등록한 `dev_agent-run`과 Go/Python이 등록한 `dev_Agent-Run`이 엔진에서 서로 다른 워크플로인지. H8 하네스에는 Go·Python SDK가 없어 실제로 두 SDK가 같은 테넌트에 등록하는 상황을 만들 수 없었다. 확인하려면 통합 테스트에 공식 SDK 컨테이너를 하나 더 띄워야 한다.
- **`release_slot`이 엔진에서는 슬롯을 비우지 않는다**(H8에서 관찰): `Dispatcher/ReleaseSlot`은 v0.80.0·v0.107.0 모두 `OK`를 돌려주지만, 그 워커의 마지막 슬롯을 기다리던 실행은 **해제한 실행이 실제로 끝날 때까지** 배정되지 않는다(90초 관찰 후 미배정, 실행 종료 77ms 뒤 시작). 로컬 세마포어를 비우는 절반만 유효하다. `Context::release_slot`·`Context::run`의 문서를 그에 맞게 고쳤고 `lifecycle::release_slot_is_accepted_but_does_not_free_the_worker`가 이 동작을 고정한다. 상위 저장소에 문의하거나 새 엔진 버전에서 다시 확인할 것.
- **`execution_timeout` 없는 작업의 실효 제한 시간**(H8에서 이월 — 부분 검증): 빈 `timeout`으로 등록하고 실행하는 것은 두 엔진 버전에서 모두 받아들여졌지만(`lifecycle::a_task_without_an_execution_timeout_runs`), 엔진이 그때 적용하는 기본값이 얼마인지는 재지 않았다(Python SDK는 항상 `60s`를 보낸다). 문서에 적으려면 기본값보다 긴 실행 한 번이 필요하다.
- 단독 작업에 워크플로 수준 동시성(`concurrency_arr`)을 지정하는 방법(Go의 `WithWorkflowConcurrency`에 해당). 지금은 `Task::concurrency`가 항상 작업 수준이다.
- `/v1.V1Dispatcher/…` 경로 테스트를 `crates/hatchet-proto/tests/grpc_paths.rs`에 추가 — durable 작업에서 처음 그 서비스를 쓴다(MVP는 쓰지 않는다).

## 언제든 (유지보수자 전용 경로, 낮은 우선순위)
- `xtask`의 `vendor::install`·`codegen::run`은 대상 디렉터리를 먼저 지운다. 중간 실패 시 부분 상태가 남는다(git으로 복구 가능). 고친다면 임시 디렉터리에 만든 뒤 교체.
- `vendor-protos`의 PID 기반 임시 디렉터리 이름 → `tempfile::TempDir`.
- `cargo test --workspace`는 `protoc-bin-vendored`가 지원하는 호스트가 필요하다(신선도 테스트). musl/BSD 기여자가 생기면 AGENTS.md에 기록.
- `Client::new`는 TLS 자료(시스템 루트·인증서 파일)를 동기 I/O로 읽는다. 비동기 생성자가 필요해지면 `spawn_blocking`.
