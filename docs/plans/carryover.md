# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

## MVP 이후
- **치명적 스트림 오류 경로를 좁힐지 결정한다**(H8에서 이월 — H8은 정책을 바꾸지 말고 관찰만 하기로 했고, 실제 엔진에서 이 경로가 한 번도 발동하지 않아 새 근거가 없다). 지금은 Fatal 분류 전체(`NotFound`·`Unimplemented`·`InvalidArgument`·`FailedPrecondition` 포함)에서 보고 없이 진행 중 작업을 중단한다. 인증 계열(`Unauthenticated`·`PermissionDenied`)만 즉시 중단하고 나머지는 제한된 드레인을 주는 편이 작업 손실이 적다.
- **`release_slot`이 엔진에서는 슬롯을 비우지 않는다**(H8에서 관찰): `Dispatcher/ReleaseSlot`은 v0.80.0·v0.107.0 모두 `OK`를 돌려주지만, 그 워커의 마지막 슬롯을 기다리던 실행은 **해제한 실행이 실제로 끝날 때까지** 배정되지 않는다(90초 관찰 후 미배정, 실행 종료 77ms 뒤 시작). 로컬 세마포어를 비우는 절반만 유효하다. `Context::release_slot`·`Context::run`의 문서를 그에 맞게 고쳤고 `lifecycle::release_slot_is_accepted_but_does_not_free_the_worker`가 이 동작을 고정한다. 상위 저장소에 문의하거나 새 엔진 버전에서 다시 확인할 것.
- **`execution_timeout` 없는 작업의 실효 제한 시간**(H8에서 이월 — 부분 검증): 빈 `timeout`으로 등록하고 실행하는 것은 두 엔진 버전에서 모두 받아들여졌지만(`lifecycle::a_task_without_an_execution_timeout_runs`), 엔진이 그때 적용하는 기본값이 얼마인지는 재지 않았다(Python SDK는 항상 `60s`를 보낸다). 문서에 적으려면 기본값보다 긴 실행 한 번이 필요하다.
- `/v1.V1Dispatcher/…` 경로 테스트를 `crates/hatchet-proto/tests/grpc_paths.rs`에 추가 — durable 작업에서 처음 그 서비스를 쓴다(MVP는 쓰지 않는다).
- **공개 취소 API**(H9 Task 1에서 이월): `Context::cancelled()`는 취소를 *관찰*만 한다. 실행을 취소하려면 생성된 `AdminService::CancelTasks`를 직접 쓰거나 대시보드를 써야 한다(통합 테스트가 그렇게 한다). 장시간 작업 예제처럼 취소가 가장 중요한 모양에서 특히 아쉽다. REST 관리 기능과 함께 검토.
- **취소된 실행이 `Error::RunFailed { message: "" }`로 온다**(P1 Task 5에서 관찰): 동시성 한도에 걸려 엔진이 취소한 실행은 빈 메시지의 `RunFailed`로 올라온다 — 실패와 취소를 호출자가 구분할 수 없다. 공개 취소 API(위 항목)와 함께 **P4**에서 별도 오류 변형(`Error::RunCancelled` 등)을 준다. 지금은 `Concurrency` rustdoc에 관찰 사실로 적어 두었다.
- **엔진은 조건을 만족시킨 이벤트의 페이로드를 워커에 전달하지 않는다**(P2 Task 0에서 v0.80.0·v0.107.0 모두 실측): Go는 `Context.TriggerData`(`pkg/worker/context.go:377-384`), Python은 `Context.trigger_data`로 노출하지만, 워커가 받는 `triggers`는 조건이 없는 평범한 실행과 똑같이 `{"filter_payload": null}` 하나뿐이었다. 그래서 P2는 `Context::trigger_data`를 만들지 않았다(언제나 빈 값을 주는 API가 된다). 새 엔진 버전에서 다시 확인하고, 전달되기 시작하면 접근자를 더한다. **P6**의 durable 대기는 같은 조건 proto를 쓰므로, 그쪽은 페이로드를 돌려주는지 따로 볼 것(Go의 `WaitResult`는 키별로 값을 준다).
- **CANCEL 조건이 이미 실행 중인 핸들러를 중단시키는지 미실측**(P2에서 이월): 실측한 것은 "시작 전에 취소된다"뿐이다 — 조건이 발동하면 핸들러는 아예 돌지 않고 `Context::cancelled`도 발동하지 않으며, 기다리던 쪽은 빈 메시지의 `Error::RunFailed`를 받는다. `cancel_if` rustdoc과 README에 "미실측"으로 적어 두었다. 공개 취소 API(**P4**)를 만들 때 함께 재본다.
- **`Condition::since`를 `scope` 없이 보냈을 때의 엔진 동작 미실측**(P2에서 이월): 지금은 `Error::InvalidDeclaration`으로 막는다(Go 문서가 "`WithEventScope`도 함께 필요하다"고 적은 것을 근거로 한 fail-closed 결정). Python은 허용한다. 엔진이 단독 `consider_events_since`를 존중한다면 우리 검증이 유효한 선언을 막고 있는 것이므로 완화한다.
- **1초짜리 sleep 조건이 발동하지 않는 것을 관찰했다**(P2 Task 0, 두 버전 모두 — 5초는 정상): 원인을 더 파지 않았다. 통합 테스트와 예제는 5초 이상만 쓰고, rustdoc·README에 관찰로 적어 두었다. SDK는 밀리초로 0이 되는 sleep만 거부한다. 새 엔진에서 다시 확인할 것.
- **멱등성이 실제로 언제부터 걸리는지 미실측**(P3 Task 0에서 관찰/미실측): v0.80.0은 조용히 무시하고 v0.107.0은 걸린다는 것만 실측했고, 그 사이 어느 버전에서 들어왔는지는 보지 않았다. `IDEMPOTENCY_MIN_ENGINE_VERSION`을 실측한 상한(v0.107.0)에 두었다. 두 버전 사이의 엔진을 볼 수 있게 되면 좁힌다.
- **`HARD` sticky가 워커 소실 시 다른 워커로 넘어가는지 미실측**(P3 Task 0에서 관찰/미실측): 40초 동안 관찰한 것이 전부이고, 그보다 오래 기다리면 회복되는지, 새 엔진 버전에서 동작이 바뀌었는지는 재보지 않았다. 새 엔진에서 다시 확인할 것.
- **`desired_worker_id`가 sticky 없는 하위 워크플로에서 어떻게 되는지 버전마다 다르게 관찰했다**(P3 Task 0, Probe D2에서 관찰/미실측): v0.80.0은 핀을 버리고 항상 다른 워커에서 돌았다(proto 주석과 일치); v0.107.0은 핀 고정 쪽·대조군 쪽이 각각 한 번씩 다른 워커에서 돌아 결론을 내리기에 관찰이 모자랐다(부분 실측, 정황만). v0.107.0에서 더 많은 반복으로 다시 볼 것.

## 언제든 (유지보수자 전용 경로, 낮은 우선순위)
- `xtask`의 `vendor::install`·`codegen::run`은 대상 디렉터리를 먼저 지운다. 중간 실패 시 부분 상태가 남는다(git으로 복구 가능). 고친다면 임시 디렉터리에 만든 뒤 교체.
- `vendor-protos`의 PID 기반 임시 디렉터리 이름 → `tempfile::TempDir`.
- `cargo test --workspace`는 `protoc-bin-vendored`가 지원하는 호스트가 필요하다(신선도 테스트). musl/BSD 기여자가 생기면 AGENTS.md에 기록.
- `Client::new`는 TLS 자료(시스템 루트·인증서 파일)를 동기 I/O로 읽는다. 비동기 생성자가 필요해지면 `spawn_blocking`.
