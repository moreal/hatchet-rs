# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

## MVP 이후
- **`release_slot`이 엔진에서는 슬롯을 비우지 않는다**(H8에서 관찰, **P4에서 v0.107.0 재확인** — 같은 관찰): `Dispatcher/ReleaseSlot`은 v0.80.0·v0.107.0 모두 `OK`를 돌려주지만, 그 워커의 마지막 슬롯을 기다리던 실행은 **해제한 실행이 실제로 끝날 때까지** 배정되지 않는다. 로컬 세마포어를 비우는 절반만 유효하다. `lifecycle::release_slot_is_accepted_but_does_not_free_the_worker`가 이 동작을 고정한다. 상위 저장소에 문의하거나 다음 새 엔진 버전에서 다시 확인할 것.
- **엔진은 조건을 만족시킨 이벤트의 페이로드를 워커에 전달하지 않는다**(P2 Task 0에서 v0.80.0·v0.107.0 모두 실측): Go는 `Context.TriggerData`(`pkg/worker/context.go:377-384`), Python은 `Context.trigger_data`로 노출하지만, 워커가 받는 `triggers`는 조건이 없는 평범한 실행과 똑같이 `{"filter_payload": null}` 하나뿐이었다. 그래서 P2는 `Context::trigger_data`를 만들지 않았다(언제나 빈 값을 주는 API가 된다). 새 엔진 버전에서 다시 확인하고, 전달되기 시작하면 접근자를 더한다. **P6에서 답이 나왔다(Task 0 결론 (c)):** durable 대기는 다르다 — `{"CREATE": {<readable_data_key>: [<push한 본문 그대로>]}}`로 이벤트 페이로드를 **그대로 돌려준다**(두 버전 모두). `DurableContext::wait_for_event`/`wait_for`가 이를 쓴다.
- **`Condition::since`를 `scope` 없이 보냈을 때의 엔진 동작 미실측**(P2에서 이월): 지금은 `Error::InvalidDeclaration`으로 막는다(Go 문서가 "`WithEventScope`도 함께 필요하다"고 적은 것을 근거로 한 fail-closed 결정). Python은 허용한다. 엔진이 단독 `consider_events_since`를 존중한다면 우리 검증이 유효한 선언을 막고 있는 것이므로 완화한다.
- **1초짜리 sleep 조건이 발동하지 않는 것을 관찰했다**(P2 Task 0, 두 버전 모두 — 5초는 정상): 원인을 더 파지 않았다. 통합 테스트와 예제는 5초 이상만 쓰고, rustdoc·README에 관찰로 적어 두었다. SDK는 밀리초로 0이 되는 sleep만 거부한다. 새 엔진에서 다시 확인할 것.
- **멱등성이 실제로 언제부터 걸리는지 미실측**(P3 Task 0에서 관찰/미실측): v0.80.0은 조용히 무시하고 v0.107.0은 걸린다는 것만 실측했고, 그 사이 어느 버전에서 들어왔는지는 보지 않았다. `IDEMPOTENCY_MIN_ENGINE_VERSION`을 실측한 상한(v0.107.0)에 두었다. 두 버전 사이의 엔진을 볼 수 있게 되면 좁힌다.
- **`HARD` sticky가 워커 소실 시 다른 워커로 넘어가는지 미실측**(P3 Task 0에서 관찰/미실측): 40초 동안 관찰한 것이 전부이고, 그보다 오래 기다리면 회복되는지, 새 엔진 버전에서 동작이 바뀌었는지는 재보지 않았다. 새 엔진에서 다시 확인할 것.
- **`desired_worker_id`가 sticky 없는 하위 워크플로에서 어떻게 되는지 버전마다 다르게 관찰했다**(P3 Task 0, Probe D2에서 관찰/미실측): v0.80.0은 핀을 버리고 항상 다른 워커에서 돌았다(proto 주석과 일치); v0.107.0은 핀 고정 쪽·대조군 쪽이 각각 한 번씩 다른 워커에서 돌아 결론을 내리기에 관찰이 모자랐다(부분 실측, 정황만). v0.107.0에서 더 많은 반복으로 다시 볼 것.
- **단독 작업(`Task::run_no_wait`, 워크플로가 아닌)에 건 sleep `wait_for`가 150초 안에 풀리지 않는 것을 관찰했다**(P4 Task 0에서 v0.80.0·v0.107.0 모두 관찰): 작업 여럿짜리 `Workflow`의 자식에 건 sleep `wait_for`는 정상 작동한다(`conditions.rs`는 항상 이 모양으로만 게이트를 건다). 단독 작업에 건 것만 대조군이 없어 판정 불가였다 — 원인 미상. 재확인/조사할 것.
- **`TasksFilter::statuses`가 엔진 자신의 실행-상태 기록에 맞춰지는데, 그 기록이 핸들러보다 늦게 따라온다**(P4 Task 7에서 관찰): 핸들러가 이미 시작했다고 보고해도(mpsc로 관찰) 엔진의 내부 상태 행이 아직 `RUNNING`으로 따라오지 않은 경우가 있었다 — `additional_metadata`로 좁히는 편이 방금 트리거한 실행을 바로 다루는 테스트나 도구에는 더 안전하다. AGENTS.md의 테스트 규칙에 적어 두었다.
- **취소가 취소 시점에 아직 만들어지지 않은 작업에는 닿지 않는다**(P4 Task 0, Probe A에서 v0.80.0·v0.107.0 모두 관찰, 엔진 동작): 워크플로 실행 id로 취소한 뒤에 새로 생긴 작업(QUEUED에서 다음 작업으로 넘어간 경우)이 끝까지 돌았다. `RunHandle::cancel`/`RunsClient::cancel`의 rustdoc과 README Known limitations에 적어 두었다 — 시간에 걸쳐 새 작업을 만드는 실행은 취소를 한 번 이상 걸어야 할 수 있다. 엔진이 이 동작을 바꾸는지 새 버전에서 재확인할 것.

## P5 이후
- **`put_stream`의 비-UTF-8 거부는 시그니처 변경(깨는 변경)이 필요하다**(P5 Task 0/4에서 관찰): 지금은 `impl Into<Vec<u8>>`을 받으므로 컴파일 타임에 UTF-8을 강제할 수 없고, 비-UTF-8 바이트를 올리면 `put_stream` 자체는 `Ok`를 돌려주면서 그 실행의 구독을 `Internal` 오류로 죽인다(rustdoc 경고만 있다). `impl Into<String>`으로 바꾸면 컴파일 타임에 막을 수 있지만 기존 호출자를 깨므로, 0.2 버전에서 검토할 것.
- **엔진이 크고 연속된 조각을 조용히 버리는 문제를 다시 볼 것**(P5 Task 0에서 관찰, 기전 미확정): v0.107.0에서 간격 없이 연달아 올린 ~64 KiB 조각 두 개가 둘 다 사라졌다(`put_stream`은 `Ok`, 구독은 STREAM 이벤트 0개). 64 B~128 KiB 크기 스윕과 64 KiB 경계 스윕으로는 재현되지 않아 크기 상한이 아니다 — 크기×속도 상호작용으로 보이나 확인되지 않았다. 새 엔진 버전에서 재확인하고, 재현 조건을 좁힐 것.
- **메타데이터 구독이 되는지, `event_index`가 오는지, 재정렬 버퍼(`REORDER_BUFFER = 1`)가 여전히 맞는지 새 엔진 버전에서 다시 확인할 것**(P5 Task 0, 결론 (a)·(b)·(d)): 두 지원 버전(v0.80.0, v0.107.0)에서는 메타데이터 구독이 동작하고 `event_index`가 0-based·정확하게 오며 한 작업 실행 안에서 뒤집힘·중복이 관찰되지 않았다. 사용자가 재정렬 버퍼를 조절해야 할 근거가 생기면(예: 새 엔진이 뒤집힌 순서로 보낸다는 것이 관찰되면) `StreamOpts` 빌더를 만든다 — 지금은 측정 위에 선 상수 하나뿐이다.
- **`hangup`이 오는지, 그 뒤 서버가 스트림을 닫는지 새 엔진 버전에서 다시 확인할 것**(P5 Task 0, 결론 (e)·(g)): 두 지원 버전 모두 `hangup` 뒤 서버가 스트림을 닫는다. v0.80.0은 다중 작업 워크플로에서 `hangup`이 조각보다 먼저 오는 것(조기 `hangup`)이 관찰되었다 — 그 워크플로 유형에서 새 버전이 이 순서를 고쳤는지 볼 것.
- **이미 끝난 실행에 구독하면 무엇이 오는지는 버전마다 다르다**(P5 Task 0, 결론 (f)): v0.107.0은 즉시 `hangup` 하나(지난 조각 재생 없음), v0.80.0은 이벤트 없이 즉시 종료. 새 엔진에서 재확인할 것.
- ~~**P6(durable)이 같은 구독(`SubscribeToWorkflowEvents`)을 쓰는지 볼 것**~~ — **닫힘 (P6 Task 0):** durable 스트림은 완전히 별개다. `V1Dispatcher.DurableTask`(양방향, 워커당 하나)이고, 진행 상황도 그 스트림 자체의 `wait_for`/`entry_completed`로 온다 — `SubscribeToWorkflowEvents`(`RunsClient::stream`)와는 아무것도 공유하지 않는다.

## P6 이후
- ~~**`server_evict`는 실제 엔진에서 한 번도 관찰되지 않았다**~~ — **P7에서도 여러 프로브로 보지 못했다, 갱신하고 남긴다:** P7 Task 0의 스파이크와 Task 7의 여섯 개 통합 테스트(TTL eviction·capacity eviction·restore 포함) 전부에서 `server_evict`가 한 번도 오지 않았다. `DurableStream`은 이 분기를 proto와 목 서버에 맞춰 구현했을 뿐이다. 후보는 두 프로브로 좁혔다: 워커 자신의 eviction 요청에 대한 응답은 `eviction_ack`이지 `server_evict`가 아니다(별개 분기로 확인됨), 그리고 대시보드에서의 수동 조작이나 취소 경로는 이 SDK가 시험할 수단이 없다 — 남은 후보는 그쪽뿐이다. 새 진입점이 생기면(운영 콘솔 접근 등) 다시 볼 것.
- ~~**`trigger_runs`는 v0.80.0에서 스트림 전체를 죽인다**~~ — **닫힘 (P7):** 정정되었다. 스트림은 죽지 않고, v0.80.0은 `trigger_runs_ack`를 `workflow_run_external_id`가 빈 채로 돌려준다(P6의 실측이 틀렸다 — 아마 그 세션에서 다른 원인의 스트림 종료와 겹쳐 관찰됐을 것). 빈 id로는 SDK가 어떤 run을 시작했는지 알 수 없으므로 게이트는 여전히 필요했고, 실측한 값에 `DURABLE_SPAWN_MIN_ENGINE_VERSION = "v0.85.0"`을 두었다(v0.90.0·v0.95.0·v0.107.0도 채워 줌을 확인). **새 항목으로 남긴다:** v0.81.0–v0.84.0은 미실측이라 v0.85.0보다 낮은 실제 임계값이 있을 수 있다 — 그 사이 버전에 접근할 수 있게 되면 좁힐 것.
- **재배정(재실행) 지연은 두 버전 모두 대략 30초다**(P6 Task 0 결론 (f), 28.7–30.2 s, 네 번 측정; Task 6이 실제 워커 재시작으로 재확인, 28.7 s/30.7 s) — 이것은 SDK가 아니라 엔진의 스케줄링 지연이다. 새 엔진 버전에서 달라지는지 볼 것. (eviction에 의한 재배정은 별개로 훨씬 빠르다 — 0.7–1.5초, 이벤트가 오자마자 배정되기 때문이다. 아래 P7 이후 참조.)
- **`branch_id`는 항상 1로만 관찰되었다.** 분기를 만드는 `AdminService.BranchDurableTask`는 P6도 P7도 부르지 않았으므로(더 만들 방법이 없다), branch가 2 이상인 ref가 실제로 어떻게 생기는지는 여전히 미실측이다. `durable branching`을 다룰 미래 마일스톤이 다시 볼 것.
- **`DurableStream`이 Fatal(재연결 불능)에서 대기를 전부 실패시키는 정책은 목 서버로만 검증했다** — 실제 엔진에서 스트림이 영영 재연결되지 않는 상황(예: 인증 실패)을 만들어 재확인한 적은 없다. 새 엔진 버전이나 인증 변경이 있으면 다시 볼 것.
- ~~**durable 슬롯의 기본값 1000과 `durable_slots(1)`**~~ — **닫힘 (P7):** 합격 기준 8이 `durable_slots(1)`로 등록해 eviction을 유발했고 실제 엔진에서도 동작을 재확인했다(`one_durable_slot_holds_two_runs_only_when_a_policy_lets_the_waiting_one_go`, 두 버전).

## P7 이후
- **Task 0에서 「미실측」으로 남은 칸.** v0.81.0–v0.84.0에서 `trigger_runs`가 언제부터 id를 채우는지(위 `trigger_runs` 항목과 같은 것) — v0.85.0보다 낮은 실제 임계값이 있을 수 있다.
- **`RestoreEvictedTask`의 관찰.** 공식 저장소의 어느 SDK도(Go·Python·TypeScript, `sdks/`·`pkg/`) 이 RPC를 부르지 않는다 — proto 정의와 Go의 목 서버 코드(`pkg/client/mocks_test.go`)뿐이다. 이 SDK는 `RunsClient::restore_evicted`로 노출했고 v0.107.0에서 실제로 쫓겨난 작업을 약 1.2초 만에 재배정하는 것을 확인했지만(v0.80.0에서도 스파이크로는 동작을 봤으나 표준 통합 테스트는 v0.107.0에만 있다), 이것이 "official 지원 API"인지 엔진의 내부/운영 전용 경로인지는 공식 SDK 소스로는 알 수 없다. 엔진이 이 RPC를 deprecate하거나 동작을 바꾸면 이 SDK만 알아챌 것이다.
- **정상 종료 시 eviction을 하지 않기로 한 결정.** Go의 `EvictAllWaiting`은 종료 직전에 대기 중인 durable 실행을 전부 쫓아낸다; 이 SDK는 정상 종료가 진행 중인 작업을 기다린다는 기존 원칙과 부딪히므로 하지 않기로 했다(`AGENTS.md`의 의도적 차이 목록·README Differences #9). **재검토 조건:** 종료 직전에 대기 중인 durable 실행을 최대한 빨리 다른 워커로 넘기고 싶은 사용자가 생기면 — 예를 들어 롤링 배포에서 재배정 지연(TTL eviction 없이는 15분 기본 정책이 만료될 때까지 대기하게 된다)을 줄이고 싶은 경우 — 옵트인 플래그(`WorkerBuilder::evict_waiting_on_shutdown` 같은 것)를 검토한다.
- **`spawn_workflow`의 durable 짝이 없다.** `Context::spawn_workflow`(워크플로 전체를 자식으로 띄우는 것)에 대응하는 `DurableContext::spawn_workflow`는 만들지 않았다 — 자식이 워크플로면(태스크가 아니라) 결과 타입 하나로 역직렬화할 대상이 없다(워크플로의 출력은 태스크별로 나뉜다). 필요해지면 `DurableWorkflowRunHandle`(태스크별 출력을 주는 핸들) 같은 것을 검토한다.
- **`branch_id`는 여전히 1만 관찰되었다**(위 P6 이후 항목과 같음 — `BranchDurableTask`는 P7도 부르지 않았다).

## P8 이후
- **`run_control::cancel_matching_hits_the_tagged_run_and_spares_the_control` 플레이크(v0.80.0)**(P8 Task 5에서 관찰): 전체 스위트 첫 실행에서 필터가 한 번도 매치되지 않아 실패했고(`"the filter must have matched the tagged run's task"`), 같은 테스트를 격리해 재실행하니 통과했다(`run_control.rs:448`). P8이 건드리지 않은 파일이라 배치 작업과 무관한 기존 타이밍 플레이크로 보인다 — `TasksFilter::statuses`가 핸들러보다 늦게 따라오는 엔진 자신의 기록에 맞춰진다는 기존 관찰(`## MVP 이후`의 `TasksFilter::statuses` 항목)과 같은 종류일 가능성이 높다. **제안하는 고침:** `cancel_matching`을 걸기 전에 그 필터가 매치할 실행의 엔진 쪽 상태 기록이 따라잡을 때까지 기다리거나(짧은 폴링), 태그된 실행을 좁게 잡는 대신 `additional_metadata`만으로 단언을 좁힌다.
- **배치 게이트 임계값을 v0.81.0–v0.97.0 전 구간에서 실측했다**(Task 0 스파이크: v0.80.0, v0.88.0, v0.88.1, v0.90, v0.95, v0.96, v0.97.0, v0.98.0, v0.101, v0.105, v0.107.0 — 열한 개 태그). v0.80.0부터 v0.97.0까지는 `batch` 등록 필드를 받아들이되 조용히 무시하고 실행을 하나씩 배정하며, v0.98.0부터 실제로 한 액션으로 묶는다. `BATCH_MIN_ENGINE_VERSION = "v0.98.0"`은 실측한 정확한 경계이지 상한 추정이 아니다 — 더 좁힐 미실측 구간이 남아 있지 않다.
- **배치 항목의 재시도가 무엇으로 돌아오는지는 엔진 동작만 관찰했고 SDK는 그 경로를 쓰지 않는다**(Task 0 결론 (g)): `retries: 1`을 강제로 건 배치 작업에서 실패한 항목이 새 `batch_id`의 단일 항목짜리 `START_BATCH`로 돌아오는 것을 실측했지만, 이 SDK는 배치 작업에 `retries`를 선언하는 것 자체를 `Error::InvalidDeclaration`으로 거절하므로(README Differences #11) 이 경로는 실제 사용자 코드에서는 닿지 않는다. 정책을 바꾸게 되면(예: 배치 작업의 `retries`를 허용하기로 한다면) 이 실측을 다시 확인할 것.
- **`batch_group_max_runs`의 효과는 관찰하지 않았다.** `BatchConfig::group_max_runs`는 등록해서 보내기만 했고, 그것이 그룹당 배치 크기를 실제로 제한하는지는 통합 테스트로 확인하지 않았다.
- **배치 작업을 워크플로 안에 넣고 부모를 달았을 때의 동작은 실측하지 않았다.** P8의 모든 통합 테스트는 단독(`standalone`) 배치 작업만 썼다 — 부모 출력이 배치 항목의 입력에 어떻게 섞이는지, 부모가 있는 배치 작업의 `on_success`/`on_failure` 상호작용은 미확인.
- **배치 핸들러의 `Context`에서 무의미한 메서드(`log`, `put_stream`, `refresh_timeout`, `release_slot`)를 지금은 문서로만 경고하고 런타임에 거절하지 않는다.** 실제로 호출하면 빈 식별자(`task_run_id`가 빈 문자열 등)로 엔진에 요청을 보내고 조용히 실패하거나 아무 효과가 없다 — 컴파일 타임에 막을 수 없는 한, 배치 컨텍스트를 별도 타입으로 좁히거나 런타임에 `Err`를 돌려주는 안을 검토할 것.
- **한 배치의 항목 하나만 취소하는 경로가 없다.** 장부 키가 `batch:<batch_id>`이므로 개별 멤버의 실행 id로 취소를 걸어도 아무것도 매치하지 않는다(무시된다) — 배치 전체를 취소하거나(그 배치를 지원하는 워커를 종료하거나) 기다리는 수밖에 없다. 엔진이 항목 단위 취소를 지원하게 되면 다시 볼 것.

## P9 이후
- **v0.80.0–v0.107.0 사이(v0.81.0–v0.106.x)는 REST 오퍼레이션을 하나도 재보지 않았다.** Task 0과 Task 10은 두 지원 버전만 쟀다 — 37개 전부 두 버전에서 서빙된다는 것(R1)이 그 사이에서도 유지되는지는 확인되지 않았다.
- **429는 실제 엔진에서 curl 스파이크로만 관찰했다.** Task 0의 curl 스파이크는 60건 연속 호출 중 37건에서 429를 받았고(두 버전 모두, `Retry-After` 없음), Task 10의 통합 테스트(두 버전 모두, 500 ms 폴링)에서는 한 번도 429가 오지 않았다 — 재시도-후-성공 경로(`429`/`502`/`503`/`504`, `Retry-After` 처리)는 `hatchet-testkit`의 목 서버로만 검증되었다.
- **`branch_durable_task`는 durable 작업이나 실제 branch/node id에 대해 한 번도 보내지 않았다.** P6·P7의 "`branch_id`는 1만 관찰" 이월 항목과 같은 원인(분기를 만드는 `AdminService.BranchDurableTask`를 어느 태스크도 부르지 않았다) — REST의 `v1-durable-task:branch`도 비-durable 작업에 대해서만 불렀고, 두 엔진 모두 `500`을 돌려주는 것만 확인했다(엔진 결함으로 기록, README Known limitations).
- **`restore`는 쫓겨난 적이 없는 작업에만 REST로 불렀다.** `Ok(true)`를 두 엔진에서 확인했지만, 실제로 쫓겨난 작업에 대한 REST `restore`는 시험하지 않았다(gRPC `RunsClient::restore_evicted`는 P7에서 쫓겨난 작업으로 검증됨).
- **`worker:list`의 `labels` 쿼리가 `"key:value"` 모양을 받는지 엔진으로 확인하지 않았다.** 다른 모든 `key:value` 메타데이터 쿼리와의 유추로 그렇게 보낼 뿐이다.
- **라우터 수준 404/501 → `Error::NotSupportedByEngine` 경로는 실제로 시험하지 못했다.** 이 크레이트에 원시 요청을 보낼 API가 없어서, 존재하지 않는 라우트에 대해 무엇이 오는지는 Task 0의 curl 스파이크로만 확인했고 통합 테스트로는 재현하지 못했다.
- **`metrics().workflow`(`workflow:get:metrics`)가 성공하는 모습을 한 번도 보지 못했다.** Task 0과 Task 10 모두, 방금 등록한 워크플로에 대해 `500`만 받았다 — 성공 응답의 실제 모양(`WorkflowMetrics`)은 스펙만 보고 구현했다.
- **Python에만 있는 REST 기능은 범위 밖으로 남겼다.** `tenant_get_task_stats`, `v1_task_list_status_metrics`, 스케줄의 bulk delete/update, `workflow_update`로 일시정지, Prometheus 스크랩 — 이 계획은 Go의 37개만 다룬다(Corrections 8번).
- **`includeOrchestratorEvents`(v0.107.0의 `v1-workflow-run:get` 쿼리)는 노출하지 않았다.** v0.80.0에는 없는 쿼리라, 버전 게이트 없이 이 크레이트에 추가하면 바이트가 버전마다 달라진다 — 필요해지면 옵션으로 추가하고 v0.80.0 대조군으로 재확인할 것.
- **`Pagination`의 의미는 두 버전 모두 같았다(실측).** `pagination`이 아예 없는 응답(v0.80.0의 `worker:list`, 두 버전의 `webhook:list`)만 `Option::None`으로 내렸을 뿐, 있는 곳에서는 필드 이름·의미가 버전 사이에 달라지지 않았다.

## P10 이후
- **엔진 수집기로의 전송은 만들지 않았고 시험하지도 않았다.** Go·Python의 계측기는 기본으로 엔진의 OTLP 수집기에 보낸다(`sdks/go/opentelemetry/instrumentor.go:80-117`, `exporter.go:54-74`). 필요해지면 `otel-collector` 같은 별도 피처로 `opentelemetry-otlp`를 검토한다(자체 tonic 줄과의 맞물림을 먼저 볼 것).
- **이벤트의 `hatchet__source_workflow_run_id`/`hatchet__source_step_run_id`를 넣지 않는다**(`pkg/client/event.go:331-344`). `EventsClient::push`가 자신이 어느 실행 안에서 불렸는지 모른다 — 핸들러에서 부르는 푸시(`Context`에 `push_event` 같은 것)를 만들 때 함께 볼 것. 엔진은 이 키로 이벤트가 트리거한 실행의 trace id를 정한다(`pkg/repository/trigger.go:631-635`).
- **Go의 `HatchetAttributeSpanProcessor`를 따라 하지 않았다**(`span_processor.go:23-37` — 실행 안의 모든 자식 스팬에 `hatchet.*` 속성을 복사). 우리 쪽 자식 스팬은 실행 스팬의 자식이라 트레이스로는 묶이지만 `hatchet.step_run_id`로는 검색되지 않는다.
- **Python에만 있는 것은 옮기지 않았다**: `hatchet.payload`·`hatchet.workflow_name`·`hatchet.triggering_event_*` 액션 속성, `HATCHET_CLIENT_OPENTELEMETRY_*` 설정(`config.py:79-100`), `hatchet.durable.wait_for` 스팬(`instrumentor.py:1143-1180`), 대량 트리거의 항목별 스팬.
- **스팬이 `INFO`라 필터가 전파까지 끈다.** Go에는 레벨이 없다. 불만이 나오면 트리거·실행 스팬만 필터와 무관하게 전파하는 길(스팬이 꺼져도 들어온 traceparent를 그대로 넘기는 것)을 검토한다.
- **`opentelemetry`/`tracing-opentelemetry` 짝을 함께 올려야 한다.** `opentelemetry 0.33`이 나왔지만 그 위의 `tracing-opentelemetry`가 아직 없다. 새 짝이 나오면 두 줄을 함께 올리고 README·CHANGES에 짝을 적는다(공개 API는 그대로이므로 우리 semver를 깨지 않는다 — 다만 사용자의 레이어 버전은 바뀐다).
- **v0.81.0–v0.106.x는 재보지 않았다.** Task 0의 스파이크와 Task 5의 통합 테스트 모두 v0.80.0과 v0.107.0 두 버전만 쟀다 — 엔진이 traceparent가 없거나 손상된 값을 언제부터/어디까지 자기 것으로 대체하기 시작했는지(v0.107.0의 동작이 그 사이 어느 버전부터인지)는 미실측. 그리고 durable 재생이 첫 시도의 traceparent를 유지하는 것도 v0.107.0만 확인했다(v0.80.0은 durable spawn 자체가 `DURABLE_SPAWN_MIN_ENGINE_VERSION`(v0.85.0) 게이트 밖이라 애초에 시험 대상이 아니다).
- **(해결됨) `Context::run`이 실제 엔진에 대해 걸리던 현상.** 원인은 `Context`가 아니라 공유 `RunListener`였다: 엔진은 `SubscribeToWorkflowRuns` 스트림에 보낼 이벤트가 생길 때까지 응답 헤더를 보내지 않는데, 리스너는 연결 직전에 한 번만 id를 요청 채널에 넣고 `connect`가 끝나기(=헤더 도착)를 기다리는 동안에는 새로 등록된 id를 보내지 않았다(`runs/listener.rs`의 `run`). 부모의 결과를 워커와 같은 `Client`로 기다리면 첫 연결이 부모 id로 열려 부모가 끝나기 전엔 답이 없고, 핸들러의 자식 id는 그동안 `unsent`에 머물러 부모는 영원히 기다린다. 중첩과 무관하게 한 클라이언트에서 진행 중인 실행을 기다리는 동안 두 번째 `Task::run`도 같은 이유로 걸렸다. 연결을 여는 동안에도 등록마다 요청 채널에 id를 넣도록 고쳤고, 단위 테스트 `a_run_waited_for_while_the_stream_is_opening_is_subscribed_to_at_once`와 통합 테스트 `tests/engine/child_run.rs`(v0.107.0·v0.80.0)가 고정한다. `examples/otel.rs`는 여전히 `ctx.spawn` + 폴링으로 짜여 있다 — 동작에는 문제가 없으나 `ctx.run`으로 되돌릴지는 따로 정할 것.

## 언제든 (유지보수자 전용 경로, 낮은 우선순위)
- `xtask`의 `vendor::install`·`codegen::run`은 대상 디렉터리를 먼저 지운다. 중간 실패 시 부분 상태가 남는다(git으로 복구 가능). 고친다면 임시 디렉터리에 만든 뒤 교체.
- `vendor-protos`의 PID 기반 임시 디렉터리 이름 → `tempfile::TempDir`.
- `cargo test --workspace`는 `protoc-bin-vendored`가 지원하는 호스트가 필요하다(신선도 테스트). musl/BSD 기여자가 생기면 AGENTS.md에 기록.
- `Client::new`는 TLS 자료(시스템 루트·인증서 파일)를 동기 I/O로 읽는다. 비동기 생성자가 필요해지면 `spawn_blocking`.
- **durable `wait_for`의 `or_group_id`가 재실행마다 새로 난수화된다**(P6 최종 리뷰): 재생된 `wait_for`는 로그의 것과 다른 group id를 싣는다. 두 엔진 모두 통과하지만(엔진이 group id를 결정성 비교에 쓰지 않는 것으로 보임) 확인되지 않은 가정이다. 결정적 group id(노드 순서 기반)로 바꿀지 검토.
- **`DurableStream::send_pending`이 응답 읽기 `select!` 밖에서 `reserve()`를 기다린다**(P6 최종 리뷰 M1): 요청 큐(64)가 가득 차고 상대가 읽기를 멈추면 완료와 `worker_status`가 막힌다. 별도 전송 태스크로 분리 검토.
- **배치 COMPLETED 보고가 전송 실패로 유실되면 모든 항목이 엔진에서 `Running`으로 남는다**(P8 최종 리뷰): 일반 작업의 단일 이벤트와 같은 노출이지만 배치는 항목 수만큼 영향이 크다. 보고 재시도 뒤에도 실패하면 로그만 남는다. 재전송 큐를 둘지 검토.

## 하지 않기로 한 것
- **v0.80.0 미만 엔진 지원**(P11, 2026-09-23 대표 결정): 지원 범위는 Hatchet v0.80.0 이상이며, `Listen` v1 폴백·레거시 `slots`·`START_GET_GROUP_KEY`·v0 등록 경로는 만들지 않는다. README "Requirements"에 명시했다. 로드맵에서 뺐다.

## E1 이후
- **CI의 e2e 이미지 빌드는 매번 콜드 컴파일이다**(E1 「Corrections」 4): BuildKit 캐시 마운트는 `type=gha`로 내보내지지 않는다. 측정값은 E1 계획의 결과 절. 매트릭스 한 칸이 15분을 넘거나 CI 비용이 문제가 되면 `cargo-chef`(1.88에서 설치되는지부터) 또는 캐시 마운트를 내보내는 방법(`buildkit-cache-dance` 류)을 검토한다.
- **진행 중인 실행이 있을 때의 정상 종료(드레인)는 E1이 시험하지 않는다** — `run.sh`는 체크가 끝난 뒤, 아무 실행도 없을 때 워커를 멈춘다. 드레인은 `hatchet-integration-tests`의 `lifecycle` 모듈이 두 버전에서 증명한다. 컨테이너에서도 증명하고 싶어지면 `hold` 실행을 걸어 둔 채 `stop`하고 그 실행이 끝났는지(또는 유예가 지나 취소되었는지) 보는 시나리오를 `run.sh`에 더한다.
- **`cargo xtask e2e` 래퍼를 두지 않았다**(E1 「Corrections」 7). 진입점은 `bash e2e/run.sh` 하나. 원하면 스크립트를 `exec`하는 부명령을 더한다.
- **v0.80.0의 hatchet-lite는 `SIGTERM`에 반응하지 않는다**(이미지의 `entrypoint.sh`가 엔진을 `exec`하지 않는다, v0.107.0은 고쳐졌다) — `docker compose down`이 그 버전에서 유예 시간을 다 쓴다. 엔진 쪽이고 우리가 고칠 것은 없다; 정리 시간이 문제가 되면 `hatchet` 서비스에 `stop_grace_period`를 짧게 준다.
- **E1이 쓰지 않은 길**: 대시보드(호스트 포트를 열지 않는다), TLS(`HATCHET_CLIENT_TLS_STRATEGY=none`만), 워커 여러 대(스티키·레이블·슬롯 경쟁), 워커 재시작 뒤의 durable 재배정. 필요하면 compose에 서비스를 더하는 시나리오로.

## 릴리스 이후
- docs.rs 빌드 결과 확인
- **`otel::a_replayed_durable_spawn_keeps_the_first_attempts_trace_in_the_child`가 부하 상태에서 4회 중 2회 실패한 것을 한 번 관찰했다**(v0.107.0, 재실행의 trace id가 첫 시도와 다름, `otel.rs:840`). 이후 격리·모듈·전체 스위트·두 엔진 동시 실행에 CPU 부하까지 걸어 19회 이상 돌렸으나 재현되지 않았고, 재현된 실행에서는 엔진이 재배정 시 첫 시도의 traceparent를 그대로 넘겼다. 남은 가설: 테스트별 `set_default` 구독자와 tracing-core의 전역 callsite Interest 캐시 상호작용(구독자 없는 스레드에서 먼저 닿은 callsite가 비활성으로 캐시되면 `start_step_run` 스팬이 루트가 된다). 다시 실패하면 그 실행의 스팬 덤프(부모·remote 여부·worker id)를 먹여 판정할 것.
