# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

## MVP 이후
- **`release_slot`이 엔진에서는 슬롯을 비우지 않는다**(H8에서 관찰, **P4에서 v0.107.0 재확인** — 같은 관찰): `Dispatcher/ReleaseSlot`은 v0.80.0·v0.107.0 모두 `OK`를 돌려주지만, 그 워커의 마지막 슬롯을 기다리던 실행은 **해제한 실행이 실제로 끝날 때까지** 배정되지 않는다. 로컬 세마포어를 비우는 절반만 유효하다. `lifecycle::release_slot_is_accepted_but_does_not_free_the_worker`가 이 동작을 고정한다. 상위 저장소에 문의하거나 다음 새 엔진 버전에서 다시 확인할 것.
- `/v1.V1Dispatcher/…` 경로 테스트를 `crates/hatchet-proto/tests/grpc_paths.rs`에 추가 — durable 작업에서 처음 그 서비스를 쓴다(MVP는 쓰지 않는다).
- **엔진은 조건을 만족시킨 이벤트의 페이로드를 워커에 전달하지 않는다**(P2 Task 0에서 v0.80.0·v0.107.0 모두 실측): Go는 `Context.TriggerData`(`pkg/worker/context.go:377-384`), Python은 `Context.trigger_data`로 노출하지만, 워커가 받는 `triggers`는 조건이 없는 평범한 실행과 똑같이 `{"filter_payload": null}` 하나뿐이었다. 그래서 P2는 `Context::trigger_data`를 만들지 않았다(언제나 빈 값을 주는 API가 된다). 새 엔진 버전에서 다시 확인하고, 전달되기 시작하면 접근자를 더한다. **P6**의 durable 대기는 같은 조건 proto를 쓰므로, 그쪽은 페이로드를 돌려주는지 따로 볼 것(Go의 `WaitResult`는 키별로 값을 준다).
- **`Condition::since`를 `scope` 없이 보냈을 때의 엔진 동작 미실측**(P2에서 이월): 지금은 `Error::InvalidDeclaration`으로 막는다(Go 문서가 "`WithEventScope`도 함께 필요하다"고 적은 것을 근거로 한 fail-closed 결정). Python은 허용한다. 엔진이 단독 `consider_events_since`를 존중한다면 우리 검증이 유효한 선언을 막고 있는 것이므로 완화한다.
- **1초짜리 sleep 조건이 발동하지 않는 것을 관찰했다**(P2 Task 0, 두 버전 모두 — 5초는 정상): 원인을 더 파지 않았다. 통합 테스트와 예제는 5초 이상만 쓰고, rustdoc·README에 관찰로 적어 두었다. SDK는 밀리초로 0이 되는 sleep만 거부한다. 새 엔진에서 다시 확인할 것.
- **멱등성이 실제로 언제부터 걸리는지 미실측**(P3 Task 0에서 관찰/미실측): v0.80.0은 조용히 무시하고 v0.107.0은 걸린다는 것만 실측했고, 그 사이 어느 버전에서 들어왔는지는 보지 않았다. `IDEMPOTENCY_MIN_ENGINE_VERSION`을 실측한 상한(v0.107.0)에 두었다. 두 버전 사이의 엔진을 볼 수 있게 되면 좁힌다.
- **`HARD` sticky가 워커 소실 시 다른 워커로 넘어가는지 미실측**(P3 Task 0에서 관찰/미실측): 40초 동안 관찰한 것이 전부이고, 그보다 오래 기다리면 회복되는지, 새 엔진 버전에서 동작이 바뀌었는지는 재보지 않았다. 새 엔진에서 다시 확인할 것.
- **`desired_worker_id`가 sticky 없는 하위 워크플로에서 어떻게 되는지 버전마다 다르게 관찰했다**(P3 Task 0, Probe D2에서 관찰/미실측): v0.80.0은 핀을 버리고 항상 다른 워커에서 돌았다(proto 주석과 일치); v0.107.0은 핀 고정 쪽·대조군 쪽이 각각 한 번씩 다른 워커에서 돌아 결론을 내리기에 관찰이 모자랐다(부분 실측, 정황만). v0.107.0에서 더 많은 반복으로 다시 볼 것.
- **단독 작업(`Task::run_no_wait`, 워크플로가 아닌)에 건 sleep `wait_for`가 150초 안에 풀리지 않는 것을 관찰했다**(P4 Task 0에서 v0.80.0·v0.107.0 모두 관찰): 작업 여럿짜리 `Workflow`의 자식에 건 sleep `wait_for`는 정상 작동한다(`conditions.rs`는 항상 이 모양으로만 게이트를 건다). 단독 작업에 건 것만 대조군이 없어 판정 불가였다 — 원인 미상. 재확인/조사할 것.
- **`TasksFilter::statuses`가 엔진 자신의 실행-상태 기록에 맞춰지는데, 그 기록이 핸들러보다 늦게 따라온다**(P4 Task 7에서 관찰): 핸들러가 이미 시작했다고 보고해도(mpsc로 관찰) 엔진의 내부 상태 행이 아직 `RUNNING`으로 따라오지 않은 경우가 있었다 — `additional_metadata`로 좁히는 편이 방금 트리거한 실행을 바로 다루는 테스트나 도구에는 더 안전하다. AGENTS.md의 테스트 규칙에 적어 두었다.
- **취소가 취소 시점에 아직 만들어지지 않은 작업에는 닿지 않는다**(P4 Task 0, Probe A에서 v0.80.0·v0.107.0 모두 관찰, 엔진 동작): 워크플로 실행 id로 취소한 뒤에 새로 생긴 작업(QUEUED에서 다음 작업으로 넘어간 경우)이 끝까지 돌았다. `RunHandle::cancel`/`RunsClient::cancel`의 rustdoc과 README Known limitations에 적어 두었다 — 시간에 걸쳐 새 작업을 만드는 실행은 취소를 한 번 이상 걸어야 할 수 있다. 엔진이 이 동작을 바꾸는지 새 버전에서 재확인할 것.

## 언제든 (유지보수자 전용 경로, 낮은 우선순위)
- `xtask`의 `vendor::install`·`codegen::run`은 대상 디렉터리를 먼저 지운다. 중간 실패 시 부분 상태가 남는다(git으로 복구 가능). 고친다면 임시 디렉터리에 만든 뒤 교체.
- `vendor-protos`의 PID 기반 임시 디렉터리 이름 → `tempfile::TempDir`.
- `cargo test --workspace`는 `protoc-bin-vendored`가 지원하는 호스트가 필요하다(신선도 테스트). musl/BSD 기여자가 생기면 AGENTS.md에 기록.
- `Client::new`는 TLS 자료(시스템 루트·인증서 파일)를 동기 I/O로 읽는다. 비동기 생성자가 필요해지면 `spawn_blocking`.
