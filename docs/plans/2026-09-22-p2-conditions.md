# P2 조건 — `wait_for` · `skip_if` · `cancel_if` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 작업이 **언제 시작되는지**(`wait_for`), **언제 건너뛰는지**(`skip_if`), **언제 취소되는지**(`cancel_if`)를 선언으로 표현한다. 세 가지는 와이어에서 `CreateTaskOpts.conditions`(필드 12, `TaskConditions`) 하나로 합쳐지고 `BaseMatchCondition.action`(QUEUE/SKIP/CANCEL)으로만 구분된다. 여기에 더해 조건이 만들어 내는 **새 런타임 상태**를 읽을 수 있게 한다: 건너뛴 부모(`Context::was_skipped`, 건너뛴 부모의 출력을 읽으려 할 때의 명확한 오류), 조건을 만족시킨 이벤트의 페이로드(`Context::trigger_data`), 그리고 실행 결과에서 건너뛴 작업(`WorkflowResult::was_skipped`).

**Architecture:** 새 RPC도 새 스트림도 없다. 선언 쪽은 `crates/hatchet-client/src/declare/`, 런타임 쪽은 `src/context.rs`와 `src/runs/mod.rs`.
- 새 파일 `src/declare/condition.rs`가 `Condition`·`OrGroup`·`ConditionSet`과 셋을 `v1::TaskConditions`로 접는 함수를 든다. `Condition`은 필드가 전부 비공개이고 구성자가 연관 함수뿐이라 그 자체로 봉인된다(별도 sealed trait 불필요).
- `TaskOptions`(`declare/task.rs`)에 `wait_for`/`skip_if`/`cancel_if` 세 `Vec<Condition>`이 붙는다. `TaskBuilder`의 세 메서드는 기존 `concurrency`·`on_events`처럼 **누적**한다(여러 번 부르면 조건이 쌓이고, 서로 다른 or-group이므로 AND).
- 매핑 지점은 `declare/workflow.rs`의 `task_opts` 하나다. 다만 사용자 이벤트 키에 네임스페이스를 붙여야 하므로 `task_opts(workflow_wire_name, task)`가 **`task_opts(namespace, workflow_wire_name, task)`로 바뀐다**(호출자는 `to_request` 안의 세 곳뿐).
- 검증 지점도 기존 `WorkflowDef::validate` 하나다. 새 규칙은 전부 `Error::InvalidDeclaration`이고 패닉이 없다.
- `Context`는 이미 파싱하는 `ActionPayload`에 `triggers` 필드를 더하고, `parents`의 값이 `{"skipped": true}` 꼴인지 보는 판정 함수를 더한다. 새 I/O 없음.
- `WorkflowResult`는 이미 들고 있는 `Vec<StepRunResult>`를 다르게 읽을 뿐이다(건너뛴 작업 판정). 새 필드 없음.

**Tech Stack:** 기존 의존성만. **새 크레이트를 더하지 않는다** — `or_group_id`에 필요한 UUID v4 문자열은 이미 `hatchet-client`의 의존성인 `rand`(0.9, `rand::rng()`는 `src/retry.rs:118`·`src/worker/listener.rs:78`에서 이미 쓴다)로 16바이트를 뽑아 직접 만든다. 통합 테스트는 기존 `crates/hatchet-integration-tests` 하네스 + `hatchet_client::{tonic, hatchet_proto}` 재노출.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」과 「P2」. 설계 §5. 이월: `docs/plans/carryover.md`의 `## MVP 이후` 중 2개 항목(`on_failure` 훅에 조건 거부, `on_success`와 건너뛴 잎 작업).

**Baseline:** 브랜치 `p1-declaration-extensions`의 `0bee03c`(P1 완료, 최종 리뷰 대기 — 리뷰 수정은 작을 것으로 본다). P1이 만든 `Workflow::{on_failure,on_success}`, `Workflow::task(&Task)`, `Context::step_run_errors()`를 전제로 한다.

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃과 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`git describe` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이다.

**proto (이 저장소의 사본과 바이트 동일 — `api-contracts/v1/shared/condition.proto` 49줄 전체를 두 쪽에서 비교했다)**
- `enum Action { CREATE=0; QUEUE=1; CANCEL=2; SKIP=3; }` — `condition.proto:9-14`.
- `BaseMatchCondition { readable_data_key=1; action=2; or_group_id=3; expression=4; }` — `:16-21`. `or_group_id` 주석: "a UUID defining the OR group for this condition" — `:19`.
- `ParentOverrideMatchCondition { base=1; parent_readable_id=2; }` — `:23-26`.
- `SleepMatchCondition { base=1; sleep_for=2; }`, `sleep_for` 주석 "a duration string indicating how long to sleep" — `:28-31`.
- `UserEventMatchCondition { base=1; user_event_key=2; optional event_scope=3; optional consider_events_since=4(Timestamp); }` — `:33-38`.
- `TaskConditions { parent_override_conditions=1; sleep_conditions=2; user_event_conditions=3; }` — `:40-44`. **종류별 배열이고 action별이 아니다.**
- `CreateTaskOpts.conditions` = **필드 12**, `optional TaskConditions` — `api-contracts/v1/workflows.proto:193`(이 저장소 사본에서도 같은 줄).
- `DurableEventListenerConditions`(`:46-49`)는 durable 작업용이며 **P2 범위 밖**이다.

**Go SDK (v1) — `sdks/go`**
- 세 조건을 하나의 `TaskConditions`로 접는 곳: `sdks/go/internal/task/task.go:317-349`. `WaitFor`→`Action_QUEUE`(`:322-323`), `SkipIf`→`Action_SKIP`(`:330-331`), `CancelIf`→`Action_CANCEL`(`:338-339`). 셋의 결과를 종류별로 이어 붙여 `base.Conditions`에 넣는다(`:345-349`).
- **on-failure 작업은 조건을 싣지 않는다** — `OnFailureTaskDeclaration.Dump`(`task.go:375-387`)는 `makeContractTaskOpts`(`:143-`)가 만든 기본값에 `ReadableId`/`Action`/`IsDurable`/`SlotRequests`만 덮어쓰고 `Conditions`를 **끝까지 건드리지 않는다**(`makeContractTaskOpts`도 `RateLimits`·`Concurrency`만 채운다). 이월 항목의 근거다.
- 조건 구현체: `pkg/worker/condition/condition.go`(패키지는 "deprecated v0"로 표시돼 있지만 v1 SDK가 그대로 재노출한다 — `sdks/go/hatchet.go:119-160`).
  - `SleepCondition`: `readableDataKey: "sleep:" + duration.String()`, `orGroupID: uuid.New()` — `condition.go:59-67`. **`SleepFor`는 `fmt.Sprintf("%dms", d.Milliseconds())`** — `:76`.
  - `UserEventCondition(eventKey, expression, opts...)`: `readableDataKey = eventKey`, `orGroupID = uuid.New()` — `:117-132`. `ToPB`는 **`UserEventKey: u.eventKey`를 그대로 보낸다 — 네임스페이스를 붙이지 않는다** — `:134-139`.
  - `WithEventScope(scope)`, `WithConsiderEventsSince(since)` — `:97-111`. 후자의 주석: "Requires WithEventScope to be set as well"(`sdks/go/hatchet.go:143-144`에도 같은 문장).
  - `ParentCondition(parent, expression)`: `readableDataKey = parent.GetName()`(**타임스탬프 없음**), `parentReadableId = parent.GetName()` — `:166-175`.
  - `Or(conditions...)`: 그룹 UUID 하나를 만들어 **멤버 전원의 `Base.OrGroupId`를 덮어쓴다** — `:198-234`. 주석: "By default, conditions are evaluated as an intersection (AND). … use Or to create a group … evaluated as a union (OR)" — `:196-197`.
  - `Conditions(cs...)`(= `hatchet.AndCondition`)는 or_group_id를 건드리지 않고 그냥 이어 붙인다 — `:241-263`.
- **v1 Go SDK에는 `WithCancelIf`가 없다.** `WithWaitFor`(`sdks/go/workflow.go:532-537`)와 `WithSkipIf`(`:539-544`)만 `TaskOption`으로 노출되고, `CancelIf` 필드는 내부 선언(`internal/task/task.go:90-91, 121-122`)과 `internal/declaration.go:317, 424, 532`의 전달 경로에만 있다. 저장소 전체에 `WithCancelIf`라는 심볼이 없다(`grep -rn WithCancelIf .` → 결과 없음). **즉 `cancel_if`를 공개 API로 내는 것은 Python을 따르는 것이다.**
- 예제: `sdks/go/examples/conditions/main.go`. `ParentCondition(start, "output.random_number > 0")`(`:51`), `ParentCondition(waitForSleep, "output.random_number > 50")`(`:70`) → **부모 조건 CEL의 루트는 `output`**. `UserEventCondition("skip_on_event:skip", "")`(`:61`), `OrCondition(SleepCondition(1*time.Minute), UserEventCondition("wait_for_event:start", ""))`(`:86-89`). `ctx.WasSkipped(skipOnEvent)`로 건너뜀을 보고 `ParentOutput`을 건너뛴다(`:115-120`). 이 예제의 부모 조건들은 **모두 `WithParents`로 선언한 부모**를 가리킨다.
- 사용자 이벤트 CEL: "such as `event.data.key == \"value\"`" — `condition.go:115-116`(주석뿐, 예제 없음).

**Python SDK — `sdks/python/hatchet_sdk`**
- `conditions.py` 전체가 근거다. `generate_or_group_id() = str(uuid4())`(`:30-31`), `BaseCondition.or_group_id`의 기본값이 **조건마다 새 UUID**(`:44`).
- `SleepCondition`: `readable_data_key = "sleep:" + timedelta_to_expr(duration)`(`:75-76`), `sleep_for = timedelta_to_expr(duration)`(`:84`). **`timedelta_to_expr`는 `"{h}h"`/`"{m}m"`/`"{s}s"`를 만든다** — `utils/timedelta_to_expression.py:19-33`, 주석 "We only support hours, minutes, and seconds on the engine"(`:28`). **Go(`ms`)와 형식이 다르다.**
- `UserEventCondition`: `readable_data_key = readable_data_key or event_key`(**네임스페이스 이전의 키**, `:99`), `user_event_key = config.apply_namespace(self.event_key)`(**네임스페이스 적용**, `:112`), `event_scope`·`consider_events_since`(`:113-114`).
- `ParentCondition`: 기본 `readable_data_key = parent.name + (":"+expression)? + ":" + datetime.now(utc).isoformat()` — `:127-133`. **매번 달라진다.**
- `or_(*conditions)` → `OrGroup`(`:147-154`), `flatten_conditions`가 그룹 멤버의 `or_group_id`를 그룹 값으로 덮어쓰고 평탄화한다(`:157-169`).
- 한 작업의 조건을 접는 곳: `runnables/task.py:544-581`. `wait_for`→QUEUE, `cancel_if`→CANCEL, `skip_if`→SKIP(`:545-551`), 셋을 합친 뒤 **`readable_data_key`가 중복이면 `ValueError("Conditions must have unique readable data keys.")`**(`:553-558`), 그다음 종류별로 나눠 `TaskConditions`를 만든다(`:560-581`). 생성자에서 셋 다 `flatten_conditions`를 거친다 — `:214-216`.
- `ActionPayload`에 **`triggers`가 있다**: `triggers: JSONSerializableMapping`, `filter_payload`는 `triggers.get("filter_payload")`에서 파생 — `runnables/action.py:27-28, 43-47`.
- `Context.was_skipped(task) = self._data.parents.get(task.name, {}).get("skipped", False) is True` — `context/context.py:298-304`.
- `Context.trigger_data` 프로퍼티 = `self._data.triggers` 전체 — `:306-308`.
- `Context.task_output(task)`는 **`was_skipped`면 `ValueError(f"{task.name} was skipped")`를 먼저 던진다** — `:317-323`.

**엔진 쪽(`pkg/worker/context.go`) — 페이로드의 진짜 모양**
- `StepRunData`: `Input`, `TriggeredBy`, `Parents map[string]StepData`, **`Triggers map[string]map[string]interface{}` (`json:"triggers,omitempty"`)**, `AdditionalMetadata`, `UserData`, `StepRunErrors` — `:245-256`.
- `WasSkipped(parent)`는 `Parents[name]["skipped"]`를 bool로 읽는다 — `:395-406`. **`skipped` 외의 키가 같이 있어도 상관하지 않는다.**
- `TriggerDataKeys() []string`(`:367-375`)과 **`TriggerData(key string, target any) error`**(`:377-384`) — `Triggers[key]`를 target으로 언마샬한다. 즉 **조건을 만족시킨 데이터는 `triggers`에 `readable_data_key`로 들어간다**는 것이 Go SDK가 노출하는 모양이다(키가 정확히 `readable_data_key`인지는 **Task 0에서 실측한다**).
- `FilterPayload()`는 `Triggers["filter_payload"]` — `:452-456`. P1 Task 0이 찍은 실제 페이로드에도 `"triggers": {"filter_payload": null}`이 있었다(`docs/plans/2026-09-22-p1-declaration-extensions.md:410`) — **`triggers`는 조건이 없는 평범한 실행에서도 온다.**

**이 저장소의 현재 코드 (구현자가 고칠 지점, `0bee03c` 기준)**
- `TaskOptions`: `crates/hatchet-client/src/declare/task.rs:30-40`. `WorkflowOptions`: `:44-65`. `TaskBuilder`의 빌더 메서드들: `:146-251`(`concurrency`는 `:172-175`, `workflow_concurrency`는 `:195-198`). `Task::parent`: `:342-345`. `TaskDef`: `:69-74`.
- `declare/mod.rs`: `timeout_string`(`:21-23`), `wire_name`(`:35-37`), `action_id`(`:40-42`), 재노출 목록(`:10-16`).
- `task_opts`: `crates/hatchet-client/src/declare/workflow.rs:607-642` — **지금은 `(workflow_wire_name, task)` 두 인자**. 호출자는 `to_request`의 `:362`, `:365`, `:389` 세 곳.
- `WorkflowDef::to_request`: `:354-394`(이벤트 트리거에 `namespace::apply`를 쓰는 곳이 `:374-378`). `validate`: `:396-523`(훅 검증 루프가 `:433-473`). `leaf_names`: `:595-605`. `actions`: `:341-351`.
- `Error`: `crates/hatchet-client/src/error.rs` — `InvalidDeclaration(String)`(`:45-46`), `ParentOutput { task, reason }`(`:51-57`), `RunOutput { run_id, reason }`(`:87-93`), `RunFailed { run_id, errors }`(`:76-82`). `#[non_exhaustive]`(`:5`)이므로 **변형 추가는 깨는 변경이 아니다.**
- `ActionPayload`: `crates/hatchet-client/src/context.rs:116-132`(`input`, `parents`, `step_run_errors`). `null_as_default`(`:134-143`), `decode_step_run_errors`(`:145-163`). `Context::parent_output`(`:243-248`)·`parent_output_by_name`(`:259-276`)·`step_run_errors`(`:302-304`). 테스트 헬퍼 `context_for`(`:863-871`).
- `WorkflowResult`: `crates/hatchet-client/src/runs/mod.rs:437-478`, `named`(`:481-491`), `listed`(`:494-503`), `succeeded`(`:508-531`), `decode`(`:556-568`), `output_of`(`:539-554`).
- `StepRunResult { task_run_external_id, task_name, job_run_id, error: Option<String>, output: Option<String> }` — `crates/hatchet-proto/src/gen/_.rs:369-381`.
- `EventsClient::push(key, payload, opts)`는 **키에 네임스페이스를 붙인다** — `crates/hatchet-client/src/events.rs:52-67`, `request`(`:200-220`, `key: namespace::apply(namespace, key)`). `PushOpts::scope`도 이미 있다(`:162`).
- `namespace::apply(namespace, name)`는 **이미 그 네임스페이스로 시작하면 두 번 붙이지 않는다** — `crates/hatchet-client/src/config/namespace.rs:20-26`.
- `lib.rs` 재노출: `:126-146`(`declare::{...}`는 `:130-132`).
- 통합 하네스: `crates/hatchet-integration-tests/tests/engine/harness.rs` — `engine()`(`:100`), `Engine::{version(:249), grpc_host_port(:259), client(:269)}`, `namespace(test)`(`:142`), `within`(`:156`)/`within_for`(`:166`), `spawn`(`:183`)→`Running::{stop,ask_to_stop,has_stopped,wait}`, `RUN_LIMIT`(`:72`, 60초).
- 통합 테스트 본보기: `crates/hatchet-integration-tests/tests/engine/declaration.rs`(P1이 만든 것 — mpsc로 핸들러의 관찰을 흘려보내는 방식), 원시 proto 클라이언트 만드는 법은 같은 파일의 `AdminServiceClient` 사용부와 `scheduling.rs:143-165`.
- 이벤트 push 본보기: `crates/hatchet-integration-tests/tests/engine/basics.rs:325` 부근.
- `MockEngine`: `crates/hatchet-testkit/src/lib.rs` — `requests_to::<T>(rpc)`(`:468-475`)가 이미 `PutWorkflow` 요청을 준다. **P2를 위한 확장은 필요 없다**(아래 「목 엔진」 참조).

---

## Corrections to the milestone doc

P2 절을 공식 체크아웃과 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **`sleep_for`의 형식이 Go와 Python에서 다르다 — 밀레스톤은 이 사실을 모른다.** 밀레스톤은 "MVP의 제한 시간 문자열 규칙(`<초>s`)과 같은 함수를 재사용한다"고 적었다(`:162`). 실제로 **Go는 `"%dms"`(밀리초)를 보내고**(`pkg/worker/condition/condition.go:76`), **Python은 `"{h}h"/"{m}m"/"{s}s"`를 보낸다**(`utils/timedelta_to_expression.py:19-33`). 둘 다 엔진이 받는다면 형식이 자유롭다는 뜻이고, 한쪽만 받는다면 그쪽을 써야 한다. → **Task 0이 `"5s"`·`"5000ms"`·`"1m"`을 모두 실측한다.** 기본 결정: **`ms`(Go 형식)를 보낸다** — `Duration`이 받을 수 있는 값을 잘라 내지 않는 유일한 형식이기 때문이다(`"<초>s"`는 500ms를 `"0s"`로 만든다). Task 0이 `ms`를 거부하면 `"{초}s"`로 바꾸고 **1초 미만 `Duration`을 `Error::InvalidDeclaration`으로 거부한다**. `readable_data_key`의 기본값은 형식과 무관하게 `"sleep:" + <보내는 문자열>`로 둔다(Go·Python 모두 자기가 보내는 표현을 쓴다).
2. **부모 조건의 기본 `readable_data_key`는 Python이 아니라 Go를 따른다.** 밀레스톤(`:160`)은 Python의 `"<부모 이름>[:expr]:<UTC ISO8601 현재시각>"`을 적었는데, 그 문자열은 **호출할 때마다 달라진다**. 우리 `to_request`는 단위 테스트가 값을 고정하고, 워커가 재시작할 때마다 같은 바이트를 보내야 엔진이 같은 워크플로 버전으로 본다. → **부모 조건의 기본 키는 부모의 이름 그대로**(Go, `condition.go:169`). 같은 부모를 가리키는 조건이 한 작업에 둘이면 중복 키 검증(아래 5번)이 걸리고, 오류 메시지가 `readable_key(..)`를 안내한다.
3. **사용자 이벤트 키의 네임스페이스는 Python을 따른다(Go는 붙이지 않는다).** 밀레스톤(`:163`)은 Python만 인용했지만 Go는 **붙이지 않는다**(`condition.go:137`). 이 SDK의 `EventsClient::push`는 이미 키에 네임스페이스를 붙이므로(`events.rs:220`), 조건 쪽이 붙이지 않으면 **이 SDK가 push한 이벤트로는 자기 조건을 절대 만족시킬 수 없다**. → Python을 따라 `namespace::apply`를 적용한다. `apply`는 이미 그 접두가 있으면 다시 붙이지 않으므로, 다른 네임스페이스의 이벤트를 기다리는 사용자는 전체 키를 쓰면 된다(rustdoc에 적는다). README "Differences from the official Go SDK"에 항목으로 남긴다.
4. **`Condition::user_event` → `Condition::on_event`로 이름을 바꾼다.** 밀레스톤은 `user_event`(proto 이름)를 적었다. 이 SDK는 이미 이벤트 트리거를 `on_events`로 부르고(`TaskBuilder::on_events`, `Workflow::on_events`), `Condition::on_event("approval.granted")`가 그 어휘와 맞는다. 와이어 필드가 `user_event_key`라는 것은 rustdoc에 적는다.
5. **중복 `readable_data_key` 검증의 범위를 명시한다.** 밀레스톤은 "한 작업의 조건들은 서로 달라야 한다"고만 적었다. Python의 실제 검사는 **`wait_for` + `cancel_if` + `skip_if`를 모두 합친 뒤**에 한다(`task.py:553-558`). 우리도 그렇게 한다(작업 하나 안에서 전역, 워크플로 전체가 아니다).
6. **`cancel_if`는 Go에 없는 기능이다.** 밀레스톤(`:154`)은 `cancel_if → CANCEL`의 근거로 `sdks/go/internal/task/task.go:338`을 들었는데, 그 필드는 **Go v1 SDK의 공개 API로 노출되지 않는다**(`WithCancelIf`가 저장소 어디에도 없다). 공개하는 근거는 Python(`task.py:549-551`)이다. → 공통 규칙("Go에 없고 Python에만 있는 기능은 그 사실을 명시하고 Python을 따른다")에 따라 **명시하고 만든다**. README "Differences from the official Go SDK"에 항목으로 남긴다.
7. **`ConditionSet`의 `#[non_exhaustive]`는 필요 없다.** 밀레스톤(`:146`)의 의도(나중에 종류를 늘릴 수 있게)는 **필드를 비공개로 두고 `From` 구현으로만 만들게 하는 것**으로 이미 달성된다. 크레이트 밖에서 리터럴로 만들 수 없는 구조체에 `#[non_exhaustive]`를 붙이는 것은 의미 없는 표시이므로 붙이지 않는다. 같은 이유로 `Condition`에도 sealed trait을 두지 않는다(구성자가 연관 함수뿐).
8. **`or_group_id`는 "빈 문자열이 아닌 UUID"여야 한다고 가정하지 않는다.** 밀레스톤(`:156`)은 Python의 동작을 그대로 옮겼다. proto 주석은 UUID라고 말하지만 엔진이 파싱하는지는 모른다. → **Task 0이 비-UUID 문자열도 받는지 실측한다.** 어느 쪽이든 우리는 UUID v4 문자열을 만든다(`rand`로; 새 의존성 없음). 실측 결과는 "왜 직접 만드는가"의 근거로만 쓴다.
9. **`ConditionAction`을 공개하지 않는다.** 밀레스톤(`:117`)도 "내부용"이라고 적었다. 공개 열거형으로 만들면 `#[non_exhaustive]` 관리 부담만 생기고 사용자가 쓸 곳이 없다. `pub(crate) enum ConditionAction`으로 둔다.
10. **`any_of` 대신 `Condition::any_of`를 쓰지 않고 자유 함수로 둔다**(밀레스톤과 같다). 다만 `crate::any_of`로 재노출한다 — `hatchet_client::any_of([..])`. Go는 `hatchet.OrCondition(..)`, Python은 `or_(..)`이다. `or_`는 Rust에서 어색하고 `or`는 예약어이므로 `any_of`가 맞다.
11. **`Context::was_skipped`에 이름 기반 짝을 더한다.** 밀레스톤은 `was_skipped(&Task)`만 적었다. 이 SDK는 `parent_output`/`parent_output_by_name`, `output`/`output_by_name`처럼 항상 짝을 둔다(다른 크레이트에서 선언한 부모를 위해). `was_skipped_by_name(&str)`도 만든다.
12. **밀레스톤이 빠뜨린 산출물: 이벤트 페이로드를 읽는 길.** 합격 기준 5는 "`wait_for(user_event)` 작업이 이벤트 뒤 시작한다"만 요구하지만, 시작한 작업이 **그 이벤트의 내용을 읽을 방법이 없으면** 기능이 반쪽이다. Go는 `TriggerData(key, target)`(`pkg/worker/context.go:377-384`), Python은 `Context.trigger_data`(`context/context.py:306-308`)로 노출한다. → **`Context::trigger_data::<T>(key)`와 `Context::trigger_data_keys()`를 P2 산출물에 더한다.** 정확한 페이로드 위치는 Task 0이 실측한다.
13. **밀레스톤이 빠뜨린 산출물: 결과에서 건너뛴 작업 구분.** `skip_if`가 생기면 `WorkflowResult::output(&task)`가 "건너뜀"과 "출력 없음"과 "타입 불일치"를 구분하지 못한다. → **`WorkflowResult::was_skipped`(+`_by_name`)를 더하고, 건너뛴 작업에 `output`을 부르면 `Error::RunOutput`의 `reason`이 "건너뜀"이라고 말하게 한다.** 정확한 `StepRunResult` 모양은 Task 0이 실측한다.
14. **엔진 버전 게이팅은 Task 0 전까지 결론이 없다.** 밀레스톤(`:167-168`)도 미확인이라고 적었다. **어떤 태스크도 "게이트 없음"을 전제하지 않는다.** 필요해지면 `crates/hatchet-client/src/version.rs`의 `MIN_ENGINE_VERSION` 옆에 기능별 최소 버전을 두고, 등록 시점에 `Error::InvalidDeclaration`(또는 명확한 오류)로 막은 뒤 v0.80.0에서 **게이트 동작 자체**를 검증하는 테스트를 둔다.

---

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. **새 의존성 없음**(통합 테스트 포함). UUID는 `rand`로 직접 만든다.
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다.** 참고는 위 「사전 확인한 사실」의 공식 v0.107.0 경로뿐. 새 사실이 필요하면 그 체크아웃을 직접 읽고 `path:line`을 보고서에 적는다.
- **구현자는 커밋하지 않는다.** `git add`까지만 한다(컨트롤러가 SSH 서명 커밋을 만든다). `git commit`/`stash`/`reset`/`checkout`/`push`/태그 생성/`cargo publish` 전부 금지. GitHub 공개 설정 변경도 금지.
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
  - **함정: `harness::namespace`가 돌려주는 문자열에는 끝의 `_`가 없다.** `Client::builder().namespace(..)`가 `config::namespace::normalize`(`crates/hatchet-client/src/config/namespace.rs:6-16`)로 `_`를 붙인다. 원시 proto로 같은 이름을 만들 때는 **`format!("{namespace}_{name}")`**여야 한다. P2에서는 **이벤트 키에도 같은 규칙이 적용된다**: `client.events().push("go", ..)`가 실제로 보내는 키는 `"{namespace}_go"`이고, `Condition::on_event("go")`가 등록하는 키도 그래야 한다.
  - 실행 명령(버전마다 따로, 필터로 좁혀서):
    ```sh
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored conditions:: --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored conditions:: --test-threads=4
    ```
    마지막에는 필터 없이 전체를 두 버전에서 한 번씩 돌린다.
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - **조건 테스트는 시간에 예민하다.** 규칙: (a) "언제 시작했나"는 벽시계 상한이 아니라 **핸들러가 mpsc로 보내는 관찰**로 판정한다, (b) 하한(예: "5초 전에는 시작하지 않았다")은 `Instant::now()` 차이로 재되 **여유 있게** 본다(5초 sleep이면 `>= 4s`), (c) 상한은 `harness::within_for`로 넉넉히 준다(최소 30초), (d) **부정 증명("아직 시작하지 않았다")은 반드시 같은 시간 창에서 발동했어야 할 관찰 가능한 대조군과 함께 둔다**(예: 조건 없는 형제 작업이 이미 보고를 보냈는데 조건 작업은 조용하다).
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`.
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- **관찰된 사실(P1에서, 테스트를 짤 때 쓴다):** 명시적 `strategy` 없는 `Concurrency`는 **대기가 아니라 취소**다. 엔진이 취소한 실행은 `Error::RunFailed { message: "" }`(빈 메시지)로 올라온다 — `cancel_if` 테스트가 기대할 오류 모양의 단서다(Task 0이 확인한다).
- 공개 항목에는 rustdoc(**컴파일되는** 예제 포함), 빌더·핸들에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`). 인라인 `docker run $FLAGS …` 형태로 쓰지 않는다.
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행은 백그라운드로 돌리고 주기적으로 확인하며, 중간 보고(스파이크 결과 표를 조금씩 채우는 것 포함)를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <topic>`(kebab-case)로 조각을 추가한다. 깨는 변경은 조각에 `breaking` 표시와 **이전/이후 코드**를 반드시 적는다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다.

## 목 엔진(`MockEngine`) 확장

**없다.** P2가 와이어에 더하는 것은 `CreateTaskOpts.conditions` 한 필드뿐이고, `MockEngine`은 이미 `requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")`로 요청 전문을 준다(`crates/hatchet-testkit/src/lib.rs:468-475`). 매핑은 `declare` 단위 테스트가, 실제 동작은 통합 테스트가 본다. 조건이 **엔진의 스케줄링 결정**을 바꾸는 기능이라 목 엔진이 흉내 낼 수 있는 것이 없다 — 흉내 내면 "목이 통과시키는 거짓말"이 된다. `crates/hatchet-client/tests/worker.rs`에 조건이 붙은 워크플로가 등록 요청에 그대로 실리는지 보는 테스트 하나만 더한다(Task 2).

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/declare/condition.rs` | (생성) `Condition`, `OrGroup`, `any_of`, `ConditionSet`, `ConditionAction`, or-group UUID 생성, `TaskConditions`로의 매핑, 조건 자체 검증 |
| `src/declare/mod.rs` | 새 모듈 선언과 재노출 |
| `src/declare/task.rs` | `TaskOptions`의 세 조건 필드, `TaskBuilder::{wait_for, skip_if, cancel_if}` |
| `src/declare/workflow.rs` | `task_opts`가 `namespace`를 받고 `conditions`를 채운다; `validate`의 새 규칙(중복 키, 부모 조건의 대상, 단독 작업, `on_failure` 훅 거부) |
| `src/context.rs` | `ActionPayload.triggers`, `Context::{was_skipped, was_skipped_by_name, trigger_data, trigger_data_keys}`, `parent_output*`의 "건너뜀" 오류 |
| `src/runs/mod.rs` | `WorkflowResult::{was_skipped, was_skipped_by_name}`, `output`의 "건너뜀" 이유 |
| `src/error.rs` | `Error::TriggerData { key, reason }`(새 변형) |
| `src/lib.rs` | `Condition`, `OrGroup`, `ConditionSet`, `any_of` 재노출 |
| `src/version.rs` | (Task 0 결과가 요구할 때만) 기능별 최소 엔진 버전 |
| `tests/worker.rs` | 조건이 등록 요청에 실리는지(목 엔진) |
| `examples/conditions.rs` | (생성) `wait_for`/`skip_if` 시연 |
| `examples/README.md` | 새 예제 설명 |
| `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap / Differences |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | P2가 해소한 두 항목 삭제, 새 관찰 추가 |
| `docs/2026-09-22-hatchet-rs-post-mvp.md` | P2 절을 "완료"로 표시 |
| `crates/hatchet-integration-tests/tests/engine.rs` | 새 모듈 선언 |
| `…/tests/engine/spike_p2.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/conditions.rs` | (생성) 합격 기준 5·6 통합 테스트 |

---

### Task 0: 실제 엔진 스파이크 — 조건은 두 엔진에서 무엇을 하는가 (**Docker 필요**)

**왜:** P2의 모든 설계 결정이 아직 미지수에 걸려 있다. proto 필드가 `optional`이라 옛 엔진은 **조용히 무시**할 수도, **거부**할 수도 있고(대응이 정반대다), `sleep_for`의 형식은 Go와 Python이 서로 다르며, or-group의 결합 규칙은 주석 한 줄이 전부다. 더 중요한 것은 **조건이 만들어 내는 런타임 데이터의 모양**(건너뛴 부모, 이벤트 페이로드, 건너뛴 작업의 `StepRunResult`)인데, 이것을 모르고 `Context`·`WorkflowResult` API를 설계하면 단위 테스트는 통과하고 실제 엔진에서 어긋난다. P1 Task 0이 그렇게 `step_run_errors`의 **JSON 이중 인코딩**을 미리 찾아냈다.

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일과 임시 접근자를 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/spike_p2.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: `crates/hatchet-client/src/context.rs` (임시 접근자 추가 → **태스크 끝에 삭제**)
- modify: `docs/plans/2026-09-22-p2-conditions.md` (「Task 0 스파이크 결과」 절을 채운다 — **이것만 남는다**)

**Steps**

- [ ] 임시 접근자를 붙인다. `crates/hatchet-client/src/context.rs`의 조회 메서드 블록(`Context::input_raw` 바로 위, `:230` 근처)에:
  ```rust
      /// TEMPORARY (P2 Task 0 spike only): the engine's `action_payload`
      /// verbatim, so a spike test can print what a condition-gated action
      /// actually carries. Deleted at the end of Task 0; `trigger_data` and
      /// `was_skipped` replace it in Task 3.
      #[doc(hidden)]
      pub fn spike_action_payload(&self) -> &str {
          &self.inner.action.action_payload
      }
  ```
  검증: `cargo check -p hatchet-client --locked` → `Finished`.

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(기존 `#[path = …] mod …;` 목록의 알파벳 순서를 지킨다):
  ```rust
  #[path = "engine/spike_p2.rs"]
  mod spike_p2;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p2.rs`를 만든다. 공통 헬퍼부터:
  ```rust
  //! P2 Task 0 spike: what the engine does with `CreateTaskOpts.conditions`.
  //! Deleted once its findings are recorded in
  //! `docs/plans/2026-09-22-p2-conditions.md`.

  use std::collections::HashMap;
  use std::time::{Duration, Instant};

  use hatchet_client::{
      Client, Context, PushOpts, RunOpts, TaskBuilder, TaskError, Workflow,
      hatchet_proto::v1::{
          Action, BaseMatchCondition, CreateTaskOpts, CreateWorkflowVersionRequest,
          ParentOverrideMatchCondition, SleepMatchCondition, TaskConditions,
          UserEventMatchCondition, admin_service_client::AdminServiceClient,
      },
      tonic::{Request, transport::Channel},
  };
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Nothing {}

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Number {
      n: i64,
  }

  /// Sends one `PutWorkflow` and reports what came back, as a line for the
  /// spike's findings table.
  async fn put(
      engine: &harness::Engine,
      client: &Client,
      request: CreateWorkflowVersionRequest,
  ) -> String {
      let channel = match Channel::from_shared(format!("http://{}", engine.grpc_host_port()))
          .expect("a valid endpoint")
          .connect()
          .await
      {
          Ok(channel) => channel,
          Err(error) => return format!("CONNECT FAILED: {error}"),
      };
      let mut admin = AdminServiceClient::new(channel);
      let mut request = Request::new(request);
      request.metadata_mut().insert(
          "authorization",
          format!("Bearer {}", client.config().token())
              .parse()
              .expect("a valid header"),
      );
      match admin.put_workflow(request).await {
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

  /// A one-task `CreateWorkflowVersionRequest` shaped exactly as this SDK
  /// shapes one today, so a probe differs from the control in one field only.
  fn base(name: &str) -> CreateWorkflowVersionRequest {
      CreateWorkflowVersionRequest {
          name: name.to_string(),
          tasks: vec![task_opts(name, "work")],
          ..Default::default()
      }
  }

  /// Fixed UUIDs, so the spike's output is reproducible and no dependency is
  /// needed to make one. `GROUP_A`/`GROUP_B` are the two or-groups of the
  /// or-semantics probe.
  const LONE: &str = "11111111-1111-4111-8111-111111111111";
  const GROUP_A: &str = "22222222-2222-4222-8222-222222222222";
  const GROUP_B: &str = "33333333-3333-4333-8333-333333333333";

  fn cond(key: &str, action: Action, or_group_id: &str, expression: &str) -> BaseMatchCondition {
      BaseMatchCondition {
          readable_data_key: key.to_string(),
          action: action as i32,
          or_group_id: or_group_id.to_string(),
          expression: expression.to_string(),
      }
  }

  fn sleep_for(key: &str, action: Action, group: &str, duration: &str) -> SleepMatchCondition {
      SleepMatchCondition {
          base: Some(cond(key, action, group, "")),
          sleep_for: duration.to_string(),
      }
  }

  fn on_event(key: &str, action: Action, group: &str, expression: &str) -> UserEventMatchCondition {
      UserEventMatchCondition {
          base: Some(cond(key, action, group, expression)),
          user_event_key: key.to_string(),
          ..Default::default()
      }
  }

  fn on_parent(
      parent: &str,
      action: Action,
      group: &str,
      expression: &str,
  ) -> ParentOverrideMatchCondition {
      ParentOverrideMatchCondition {
          base: Some(cond(parent, action, group, expression)),
          parent_readable_id: parent.to_string(),
      }
  }
  ```

- [ ] **Probe A: 무엇을 받아들이는가** (두 버전 모두, 빠르다 — 실행 없이 등록만 한다). 같은 파일에 덧붙인다:
  ```rust
  /// Probe A: which shapes of `CreateTaskOpts.conditions` the engine accepts.
  /// Each registration differs from the control in exactly one way and uses
  /// its own workflow name, so a rejection cannot be blamed on a previous
  /// version of the same workflow.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_which_conditions_the_engine_accepts() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-accepts");
      let client = engine.client(&namespace);
      let mut report = Vec::new();

      let mut probe = |label: &str, make: &dyn Fn(&str) -> CreateWorkflowVersionRequest| {
          (label.to_string(), make(&format!("{namespace}_{label}")))
      };
      let mut probes: Vec<(String, CreateWorkflowVersionRequest)> = Vec::new();

      probes.push(probe("control", &|name| base(name)));
      probes.push(probe("sleep-secs", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              sleep_conditions: vec![sleep_for("sleep:5s", Action::Queue, LONE, "5s")],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("sleep-millis", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              sleep_conditions: vec![sleep_for("sleep:5000ms", Action::Queue, LONE, "5000ms")],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("sleep-minutes", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              sleep_conditions: vec![sleep_for("sleep:1m", Action::Queue, LONE, "1m")],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("event-queue", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              user_event_conditions: vec![on_event("go", Action::Queue, LONE, "")],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("event-cancel", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              user_event_conditions: vec![on_event("stop", Action::Cancel, LONE, "")],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("event-expression", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              user_event_conditions: vec![on_event(
                  "go",
                  Action::Queue,
                  LONE,
                  "input.n > 1",
              )],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("event-since-no-scope", &|name| {
          let mut request = base(name);
          let mut condition = on_event("go", Action::Queue, LONE, "");
          condition.consider_events_since = Some(prost_timestamp_now());
          request.tasks[0].conditions = Some(TaskConditions {
              user_event_conditions: vec![condition],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("parent-skip", &|name| {
          let mut request = base(name);
          let mut child = task_opts(name, "child");
          child.parents = vec!["work".to_string()];
          child.conditions = Some(TaskConditions {
              parent_override_conditions: vec![on_parent(
                  "work",
                  Action::Skip,
                  LONE,
                  "output.n > 0",
              )],
              ..Default::default()
          });
          request.tasks.push(child);
          request
      }));
      probes.push(probe("parent-not-a-parent", &|name| {
          let mut request = base(name);
          let mut child = task_opts(name, "child");
          // Deliberately NOT a declared parent.
          child.conditions = Some(TaskConditions {
              parent_override_conditions: vec![on_parent(
                  "work",
                  Action::Skip,
                  LONE,
                  "output.n > 0",
              )],
              ..Default::default()
          });
          request.tasks.push(child);
          request
      }));
      probes.push(probe("or-group-not-a-uuid", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              sleep_conditions: vec![sleep_for("sleep:5s", Action::Queue, "not-a-uuid", "5s")],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("or-group-empty", &|name| {
          let mut request = base(name);
          request.tasks[0].conditions = Some(TaskConditions {
              sleep_conditions: vec![sleep_for("sleep:5s", Action::Queue, "", "5s")],
              ..Default::default()
          });
          request
      }));
      probes.push(probe("on-failure-with-conditions", &|name| {
          let mut request = base(name);
          let mut hook = task_opts(name, "cleanup");
          hook.conditions = Some(TaskConditions {
              sleep_conditions: vec![sleep_for("sleep:5s", Action::Queue, LONE, "5s")],
              ..Default::default()
          });
          request.on_failure_task = Some(hook);
          request
      }));

      for (label, request) in probes {
          let outcome = put(engine, &client, request).await;
          report.push(format!("{label:24}: {outcome}"));
      }

      panic!(
          "SPIKE FINDINGS on {}:\n{}",
          engine.version(),
          report.join("\n")
      );
  }

  fn prost_timestamp_now() -> hatchet_client::hatchet_proto::prost_types::Timestamp {
      let since_epoch = std::time::SystemTime::now()
          .duration_since(std::time::UNIX_EPOCH)
          .expect("the clock is after the epoch");
      hatchet_client::hatchet_proto::prost_types::Timestamp {
          seconds: i64::try_from(since_epoch.as_secs()).expect("a sane clock"),
          nanos: i32::try_from(since_epoch.subsec_nanos()).expect("under a second"),
      }
  }
  ```
  마지막 `panic!`은 일부러다 — 스파이크의 산출물은 통과가 아니라 **출력**이고, 실패해야 `cargo test`가 메시지를 그대로 보여 준다.
  > `hatchet_proto::prost_types`는 이미 재노출돼 있다(`crates/hatchet-client/src/context.rs:10`이 `hatchet_proto::prost_types::Timestamp`를 쓴다), 그러므로 `hatchet_client::hatchet_proto::prost_types::Timestamp`도 쓸 수 있다.

- [ ] 두 버전으로 돌린다. **백그라운드로 돌리고 주기적으로 확인한다**(첫 실행은 이미지 pull 때문에 길다):
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored --test-threads=4 spike_which_conditions_the_engine_accepts --nocapture
  HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored --test-threads=4 spike_which_conditions_the_engine_accepts --nocapture
  ```
  기대 출력: 13줄이 `ACCEPTED workflow_id=…` 또는 `REJECTED <Code>: <message>`. **13줄을 그대로** 결과 표에 옮겨 적는다.

- [ ] **Probe B: `wait_for`가 실제로 미루는가, 그리고 이벤트로 풀린 작업의 `action_payload`는 무엇인가.** P1 Task 0과 같은 골격이다 — SDK로 등록해 워커가 action id를 서비스하게 한 뒤, **같은 이름으로** 원시 `PutWorkflow`를 보내 조건을 얹고, SDK로 트리거한다.
  ```rust
  /// Probe B: a `QUEUE` sleep condition and a `QUEUE` user-event condition.
  /// Measures how long the sleep-gated task waits, and dumps the payload the
  /// event-gated task receives — that is where the event data must be if it
  /// is anywhere.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_what_a_wait_for_task_receives() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-waitfor");
      let client = engine.client(&namespace);

      let (seen, mut payloads) = mpsc::unbounded_channel();
      let start = TaskBuilder::<Nothing, Number>::new("start")
          .handler(|_ctx, _input: Nothing| async move { Ok(Number { n: 7 }) });
      let slept = {
          let seen = seen.clone();
          TaskBuilder::<Nothing, Number>::new("slept").handler(move |ctx: Context, _: Nothing| {
              let seen = seen.clone();
              async move {
                  let _ = seen.send(("slept".to_string(), ctx.spike_action_payload().to_string()));
                  Ok(Number { n: 1 })
              }
          })
      };
      let released = {
          let seen = seen.clone();
          TaskBuilder::<Nothing, Number>::new("released").handler(move |ctx: Context, _: Nothing| {
              let seen = seen.clone();
              async move {
                  let _ = seen.send((
                      "released".to_string(),
                      ctx.spike_action_payload().to_string(),
                  ));
                  Ok(Number { n: 2 })
              }
          })
      };
      let declared = Workflow::new("waitfor")
          .task(&start)
          .task(&slept)
          .task(&released);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&declared)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // The SDK lowercases the whole registered name and the client
      // normalises a trailing `_` onto the namespace, so this is the name it
      // just registered. Assert it rather than trusting the format string.
      let wire = format!("{namespace}_waitfor");
      let event_key = format!("{namespace}_go");
      let mut request = CreateWorkflowVersionRequest {
          name: wire.clone(),
          tasks: vec![
              task_opts(&wire, "start"),
              task_opts(&wire, "slept"),
              task_opts(&wire, "released"),
          ],
          ..Default::default()
      };
      request.tasks[1].conditions = Some(TaskConditions {
          sleep_conditions: vec![sleep_for("sleep:5s", Action::Queue, LONE, "5s")],
          ..Default::default()
      });
      request.tasks[2].conditions = Some(TaskConditions {
          user_event_conditions: vec![on_event(&event_key, Action::Queue, GROUP_A, "")],
          ..Default::default()
      });
      let put_result = put(engine, &client, request).await;

      let began = Instant::now();
      let trigger = harness::within(
          "triggering the run",
          declared.run_no_wait(&client, &Nothing {}, RunOpts::default()),
      )
      .await
      .map(|handle| handle.id().to_string());

      // Give the sleep-gated task time to arrive, then push the event.
      let first = tokio::time::timeout(Duration::from_secs(45), payloads.recv()).await;
      let first_after = began.elapsed();
      let pushed = client
          .events()
          .push("go", &serde_json::json!({"ticket": "abc", "n": 9}), PushOpts::default())
          .await
          .map(|event| event.key().to_string());
      let second = tokio::time::timeout(Duration::from_secs(45), payloads.recv()).await;
      let second_after = began.elapsed();
      running.stop().await;

      panic!(
          "SPIKE FINDINGS on {}:\n  raw PutWorkflow: {put_result}\n  trigger: {trigger:?}\n  \
           first arrival after {first_after:?}: {first:?}\n  pushed event: {pushed:?}\n  \
           second arrival after {second_after:?}: {second:?}",
          engine.version(),
      );
  }
  ```
  기대: 첫 도착이 `("slept", …)`이고 `first_after`가 5초 근처(→ sleep 형식이 통한다), 두 번째가 `("released", …)`이고 `second_after`가 push 직후(→ 이벤트 조건이 통한다). **찍힌 `released`의 페이로드 전문을 그대로 옮겨 적는다** — 특히 `triggers` 아래에 무엇이 어떤 키로 들어 있는지(`readable_data_key`인지, 이벤트 키인지, 페이로드가 통째로인지 `{"data": …}`로 감싸였는지)가 Task 3의 `trigger_data` 설계를 결정한다. `first`가 `Err(Elapsed)`이면 그 sleep 형식이 안 통한다는 뜻이므로 `"5000ms"`로 바꿔 한 번 더 돌린다.
  > `client.events().push`가 돌려주는 값의 접근자 이름(`event.key()`)은 `crates/hatchet-client/src/events.rs:121` 부근에서 확인하고 맞춘다.

- [ ] 위 테스트를 두 버전으로 돌린다(이름만 바꿔 같은 명령). 결과를 표에 적는다.

- [ ] **Probe C: 건너뛴 부모, 건너뛴 작업의 결과, `on_success`.** 이월 항목 두 개가 여기 걸려 있다.
  ```rust
  /// Probe C: `start` → (`maybe` skipped by a parent condition) → `child`,
  /// plus an `on_success`-style task parented on both leaves. Answers: what a
  /// skipped parent looks like to its child, what the run result stream says
  /// about a skipped task, whether the run completes, and whether a skipped
  /// leaf releases a task parented on it.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_what_a_skipped_task_looks_like() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-skip");
      let client = engine.client(&namespace);

      let (seen, mut payloads) = mpsc::unbounded_channel();
      let start = TaskBuilder::<Nothing, Number>::new("start")
          .handler(|_ctx, _input: Nothing| async move { Ok(Number { n: 7 }) });
      let maybe = TaskBuilder::<Nothing, Number>::new("maybe")
          .handler(|_ctx, _input: Nothing| async move { Ok(Number { n: 42 }) })
          .parent(&start);
      let child = {
          let seen = seen.clone();
          TaskBuilder::<Nothing, Number>::new("child")
              .handler(move |ctx: Context, _: Nothing| {
                  let seen = seen.clone();
                  async move {
                      let _ = seen.send(("child".to_string(), ctx.spike_action_payload().to_string()));
                      Ok(Number { n: 1 })
                  }
              })
              .parent(&maybe)
      };
      let after = {
          let seen = seen.clone();
          TaskBuilder::<Nothing, Number>::new("after")
              .handler(move |ctx: Context, _: Nothing| {
                  let seen = seen.clone();
                  async move {
                      let _ = seen.send(("after".to_string(), ctx.spike_action_payload().to_string()));
                      Ok(Number { n: 2 })
                  }
              })
              .parent(&child)
      };
      let declared = Workflow::new("skipping")
          .task(&start)
          .task(&maybe)
          .task(&child)
          .task(&after);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&declared)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let wire = format!("{namespace}_skipping");
      let mut request = CreateWorkflowVersionRequest {
          name: wire.clone(),
          tasks: vec![
              task_opts(&wire, "start"),
              task_opts(&wire, "maybe"),
              task_opts(&wire, "child"),
              task_opts(&wire, "after"),
          ],
          ..Default::default()
      };
      request.tasks[1].parents = vec!["start".to_string()];
      request.tasks[2].parents = vec!["maybe".to_string()];
      request.tasks[3].parents = vec!["child".to_string()];
      // `maybe` is skipped: `start` returns n = 7, and 7 > 0.
      request.tasks[1].conditions = Some(TaskConditions {
          parent_override_conditions: vec![on_parent(
              "start",
              Action::Skip,
              LONE,
              "output.n > 0",
          )],
          ..Default::default()
      });
      let put_result = put(engine, &client, request).await;

      let handle = harness::within(
          "triggering the run",
          declared.run_no_wait(&client, &Nothing {}, RunOpts::default()),
      )
      .await
      .expect("the run is triggered");
      let child_payload = tokio::time::timeout(Duration::from_secs(45), payloads.recv()).await;
      let after_payload = tokio::time::timeout(Duration::from_secs(45), payloads.recv()).await;
      let result = tokio::time::timeout(Duration::from_secs(60), handle.result()).await;
      running.stop().await;

      panic!(
          "SPIKE FINDINGS on {}:\n  raw PutWorkflow: {put_result}\n  \
           child payload: {child_payload:?}\n  after payload: {after_payload:?}\n  \
           run result: {result:?}",
          engine.version(),
      );
  }
  ```
  기대/확인할 것:
  - `child payload`의 `parents` 아래 `"maybe"`의 값 — `{"skipped": true}`인가, 다른 키가 같이 오는가, 아니면 `maybe`가 아예 없는가.
  - `child`와 `after`가 **둘 다 실행되는가**(건너뛴 부모의 자식이 계속 흐르는가, 그리고 그 자식의 자식도).
  - `run result`: `Ok(Ok(WorkflowResult))`인가 `Ok(Err(RunFailed))`인가(**건너뜀이 실패로 보고되면 우리 `succeeded()`가 잘못 실패시킨다 — 그러면 Task 4가 그것을 고쳐야 한다**), 그리고 `WorkflowResult`의 `Debug`에 `"maybe"` 항목이 있는가·`output`/`error`가 무엇인가. `WorkflowResult`의 `Debug`가 `results`를 보여 주지 않으면 `result.map(|r| format!("{r:?}"))` 대신 각 작업에 `output_by_name::<serde_json::Value>(..)`를 불러 그 결과를 함께 찍는다.
  - **이월 항목:** `after`는 `child`(건너뛰지 않은 작업)의 자식이라 `on_success`의 잎 계산과는 다르다. `on_success` 자체를 보려면 같은 워크플로를 SDK의 `Workflow::on_success(&after)`로 **다시 한 번** 등록해 `after`가 잎 전부(=`child`, 그리고 건너뛴 `maybe`가 잎이었다면 `maybe`도)를 부모로 갖게 한 뒤 실행한다. 짧게: `maybe`를 잎으로 만든(자식 없는) 2차 워크플로를 하나 더 만들어 `on_success`가 풀리는지 본다. **이 두 번째 실행의 결과(풀림/영원히 대기)를 표에 적는다.**

- [ ] 두 버전으로 돌리고 결과를 표에 적는다.

- [ ] **Probe D: or-group의 결합 규칙.** 밀레스톤의 첫 번째 위험 항목이다. 두 시나리오를 한 테스트에서 본다.
  ```rust
  /// Probe D: does `or_group_id` mean what the proto comment says?
  ///
  /// `either` waits on one group of two events (A, B): if a group is an OR,
  /// pushing A alone releases it.
  /// `both` waits on two groups of one event each (A, and C): if separate
  /// groups AND, pushing A alone must NOT release it, and it must start only
  /// after C is pushed too. `either` starting while `both` stays silent is
  /// the negative proof — the same time window, an observable that did fire.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_how_or_groups_combine() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-orgroup");
      let client = engine.client(&namespace);

      let (seen, mut arrivals) = mpsc::unbounded_channel();
      let make = |name: &'static str, seen: mpsc::UnboundedSender<String>| {
          TaskBuilder::<Nothing, Number>::new(name).handler(move |_ctx: Context, _: Nothing| {
              let seen = seen.clone();
              async move {
                  let _ = seen.send(name.to_string());
                  Ok(Number { n: 1 })
              }
          })
      };
      let either = make("either", seen.clone());
      let both = make("both", seen.clone());
      let declared = Workflow::new("orgroup").task(&either).task(&both);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&declared)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let wire = format!("{namespace}_orgroup");
      let (a, b, c) = (
          format!("{namespace}_a"),
          format!("{namespace}_b"),
          format!("{namespace}_c"),
      );
      let mut request = CreateWorkflowVersionRequest {
          name: wire.clone(),
          tasks: vec![task_opts(&wire, "either"), task_opts(&wire, "both")],
          ..Default::default()
      };
      request.tasks[0].conditions = Some(TaskConditions {
          user_event_conditions: vec![
              on_event(&a, Action::Queue, GROUP_A, ""),
              on_event(&b, Action::Queue, GROUP_A, ""),
          ],
          ..Default::default()
      });
      request.tasks[1].conditions = Some(TaskConditions {
          user_event_conditions: vec![
              on_event(&a, Action::Queue, GROUP_A, ""),
              on_event(&c, Action::Queue, GROUP_B, ""),
          ],
          ..Default::default()
      });
      let put_result = put(engine, &client, request).await;

      let trigger = harness::within(
          "triggering the run",
          declared.run_no_wait(&client, &Nothing {}, RunOpts::default()),
      )
      .await
      .map(|handle| handle.id().to_string());

      tokio::time::sleep(Duration::from_secs(2)).await;
      let pushed_a = client
          .events()
          .push("a", &serde_json::json!({}), PushOpts::default())
          .await
          .is_ok();
      let after_a = tokio::time::timeout(Duration::from_secs(20), arrivals.recv()).await;
      let still_silent = tokio::time::timeout(Duration::from_secs(10), arrivals.recv()).await;
      let pushed_c = client
          .events()
          .push("c", &serde_json::json!({}), PushOpts::default())
          .await
          .is_ok();
      let after_c = tokio::time::timeout(Duration::from_secs(30), arrivals.recv()).await;
      running.stop().await;

      panic!(
          "SPIKE FINDINGS on {}:\n  raw PutWorkflow: {put_result}\n  trigger: {trigger:?}\n  \
           pushed a: {pushed_a}\n  after a: {after_a:?}\n  \
           still silent for 10s: {still_silent:?}\n  \
           pushed c: {pushed_c}\n  after c: {after_c:?}",
          engine.version(),
      );
  }
  ```
  기대(주석이 맞다면): `after a` = `Ok(Some("either"))`, `still silent` = `Err(Elapsed)`, `after c` = `Ok(Some("both"))`. 그러면 **같은 그룹 = OR, 다른 그룹 = AND**가 증명된다. 다르게 나오면 나온 대로 적는다(예: `after a`에서 둘 다 오면 or_group_id가 무시되는 것이다).

- [ ] **Probe E: `cancel_if`가 발동하면 기다리던 쪽은 무엇을 보는가.**
  ```rust
  /// Probe E: a long task with a `CANCEL` user-event condition, cancelled
  /// mid-run. What does the client awaiting the run get, and does the
  /// handler's cancellation token fire?
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_what_cancel_if_looks_like() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-cancelif");
      let client = engine.client(&namespace);

      let (seen, mut notices) = mpsc::unbounded_channel();
      let slow = TaskBuilder::<Nothing, Number>::new("slow").handler(move |ctx: Context, _: Nothing| {
          let seen = seen.clone();
          async move {
              let _ = seen.send("started".to_string());
              tokio::select! {
                  () = ctx.cancelled() => {
                      let _ = seen.send("cancelled".to_string());
                      Err(TaskError::non_retryable("cancelled"))
                  }
                  () = tokio::time::sleep(Duration::from_secs(40)) => {
                      let _ = seen.send("finished".to_string());
                      Ok(Number { n: 1 })
                  }
              }
          }
      });
      let declared = Workflow::new("cancelif").task(&slow);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(2)
              .register(&declared)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      let wire = format!("{namespace}_cancelif");
      let stop = format!("{namespace}_stop");
      let mut request = CreateWorkflowVersionRequest {
          name: wire.clone(),
          tasks: vec![task_opts(&wire, "slow")],
          ..Default::default()
      };
      request.tasks[0].conditions = Some(TaskConditions {
          user_event_conditions: vec![on_event(&stop, Action::Cancel, LONE, "")],
          ..Default::default()
      });
      let put_result = put(engine, &client, request).await;

      let handle = harness::within(
          "triggering the run",
          declared.run_no_wait(&client, &Nothing {}, RunOpts::default()),
      )
      .await
      .expect("the run is triggered");
      let started = tokio::time::timeout(Duration::from_secs(45), notices.recv()).await;
      let pushed = client
          .events()
          .push("stop", &serde_json::json!({}), PushOpts::default())
          .await
          .is_ok();
      let reaction = tokio::time::timeout(Duration::from_secs(30), notices.recv()).await;
      let result = tokio::time::timeout(Duration::from_secs(60), handle.result()).await;
      running.stop().await;

      panic!(
          "SPIKE FINDINGS on {}:\n  raw PutWorkflow: {put_result}\n  started: {started:?}\n  \
           pushed stop: {pushed}\n  handler reaction: {reaction:?}\n  run result: {result:?}",
          engine.version(),
      );
  }
  ```
  확인할 것: 핸들러의 취소 토큰이 **발동하는가**(`reaction` = `Ok(Some("cancelled"))`), 기다리던 쪽이 받는 오류의 **정확한 모양**(P1이 관찰한 `Error::RunFailed { message: "" }`인가, 다른 것인가, 아니면 영원히 안 끝나는가). Task 5의 기대값과 Task 7의 문서가 이 값에 달려 있다.

- [ ] 두 버전으로 돌린다. **v0.80.0에서 시간 예산이 부족하면 Probe A·C를 우선한다**(게이트 결정과 이월 해소가 거기 달려 있다). 돌리지 못한 칸은 표에 **`미실측`**이라고 적는다 — 추측으로 채우지 않는다.

- [ ] **이 계획 파일의 「Task 0 스파이크 결과」 절을 채운다.** 판단이 아니라 관찰을 적고, 마지막에 뒤 태스크를 위한 결론을 적는다:
  (a) 조건에 버전 게이트가 필요한가(필요하면 어느 모양이),
  (b) `sleep_for`를 `ms`로 보낼 것인가 `s`로 보낼 것인가(Corrections #1),
  (c) or-group의 결합 규칙(같은 그룹 = OR, 다른 그룹 = AND인가),
  (d) 이벤트 페이로드가 `action_payload`의 어디에 어떤 키로 오는가(Task 3의 `trigger_data` 설계),
  (e) 건너뛴 부모의 `parents[x]` 값과 건너뛴 작업의 `StepRunResult`(Task 3·4),
  (f) 건너뛴 잎이 `on_success`를 풀어 주는가(이월),
  (g) 엔진이 `on_failure_task`의 조건을 받는가·지키는가(이월 — 받더라도 우리는 거부하지만, 거부 이유를 "엔진이 무시한다"로 적을지 "Go가 안 보낸다"로 적을지가 달라진다),
  (h) 부모가 아닌 작업을 가리키는 부모 조건을 받는가(Task 2의 검증 강도),
  (i) `or_group_id`가 UUID여야 하는가.

- [ ] **되돌린다:** `crates/hatchet-integration-tests/tests/engine/spike_p2.rs` 삭제, `tests/engine.rs`의 `spike_p2` 모듈 선언 삭제, `crates/hatchet-client/src/context.rs`의 `spike_action_payload` 삭제. 확인:
  ```sh
  git status --short
  ```
  기대: `docs/plans/2026-09-22-p2-conditions.md`만 수정됨(`M`).

- [ ] 전체 검사:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
  cargo test --workspace --all-features --locked
  ```
  기대: 전부 종료 코드 0.

- [ ] `git add -A`

커밋 메시지(컨트롤러용): `docs(plan): record the P2 conditions spike findings`

---

## Task 0 스파이크 결과 (Task 0 구현자가 채운다)

엔진: `ghcr.io/hatchet-dev/hatchet/hatchet-lite:v0.107.0` / `:v0.80.0`. 아래는 **관찰**이다 — 해석은 결론 줄에만 적는다.

**두 버전에서 돌린 모든 프로브의 관찰이 같았다**(등록 21개 + 동작 12개).
아래 표의 "동일"은 v0.107.0 칸과 글자 그대로 같다는 뜻이다(두 로그를 각각
확인했다). 마지막에 원인을 좁히려고 더한 E8·E9만 v0.107.0에서만 돌렸고, 그
칸에 그렇게 적었다.

스파이크 파일은 `crates/hatchet-integration-tests/tests/engine/spike_p2.rs`였고
이 절을 채운 뒤 지웠다. 원문 로그는 세션 스크래치패드의 `spike-{107,80}*.log`.

### Probe A — `PutWorkflow` 수용 여부

| 프로브 | v0.107.0 | v0.80.0 |
|---|---|---|
| control | `ACCEPTED` | `ACCEPTED` |
| sleep-secs (`"5s"`) | `ACCEPTED` | `ACCEPTED` |
| sleep-millis (`"5000ms"`) | `ACCEPTED` | `ACCEPTED` |
| sleep-minutes (`"1m"`) | `ACCEPTED` | `ACCEPTED` |
| sleep-skip (SKIP) | `ACCEPTED` | `ACCEPTED` |
| sleep-cancel (CANCEL) | `ACCEPTED` | `ACCEPTED` |
| event-queue | `ACCEPTED` | `ACCEPTED` |
| event-skip | `ACCEPTED` | `ACCEPTED` |
| event-cancel | `ACCEPTED` | `ACCEPTED` |
| event-expression (`input.n > 1`) | `ACCEPTED` | `ACCEPTED` |
| event-bad-expression (`this is not cel ((`) | `ACCEPTED` | `ACCEPTED` |
| event-since-no-scope | `ACCEPTED` | `ACCEPTED` |
| event-scope (`"acme"`) | `ACCEPTED` | `ACCEPTED` |
| parent-queue | `ACCEPTED` | `ACCEPTED` |
| parent-skip | `ACCEPTED` | `ACCEPTED` |
| parent-cancel | `ACCEPTED` | `ACCEPTED` |
| parent-not-a-parent | `ACCEPTED` | `ACCEPTED` |
| parent-unknown-task (`"nosuchtask"`) | `ACCEPTED` | `ACCEPTED` |
| or-group-not-a-uuid (`"not-a-uuid"`) | **`REJECTED Internal: An internal error occurred.`** | **`REJECTED Internal: An internal error occurred.`** |
| or-group-empty (`or_group_id: ""`) | `ACCEPTED` | `ACCEPTED` |
| on-failure-with-conditions | `ACCEPTED` | `ACCEPTED` |

CEL 식은 **등록 시점에 전혀 검증되지 않는다** — 문법이 깨진 `this is not cel ((`도
통과한다.

### Probe B — `wait_for`의 실제 동작과 페이로드

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| sleep(`"5s"`) 작업이 시작하기까지 | `5.596427625s` | `5.695541625s` |
| 이벤트로 풀린 작업이 시작하기까지(push 이후) | 약 57ms(5.596s → 5.653s) | 약 47ms(5.695s → 5.742s) |
| 이벤트로 풀린 작업의 `action_payload` **원문** | `{"input":{},"triggered_by":"manual","parents":{"slept":{"n":1},"start":{"n":7}},"triggers":{"filter_payload":null},"user_data":null,"overrides":null}` | 동일(문자열 전체가 같다) |
| → 이벤트 페이로드가 있는 위치·키 | **어디에도 없다.** push한 `{"ticket":"abc","n":9}`가 `input`(`{}`)·`parents`·`triggers` 어디에도 없다. `triggers`는 조건 없는 평범한 실행과 똑같이 `{"filter_payload":null}` 하나뿐이다. | 동일 |

부수 관찰: `parents`에는 **선언하지 않은 형제의 출력도 들어온다**(`released`는 부모를
선언하지 않았는데 `slept`·`start`가 보이고, Probe C의 `kept`는 부모가 `start`뿐인데
`maybe`·`child`도 보인다).

### Probe C — 건너뜀

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 건너뛴 부모의 `parents["maybe"]` 값 | `{"skipped":true}` (다른 키 없음) | 동일 |
| 건너뛴 작업의 자식(`child`)이 실행되는가 | **아니다 — 자식도 건너뛴다**(45초 동안 도착 없음) | 동일 |
| 그 자식의 자식(`after`)도 실행되는가 | **아니다 — 건너뜀이 후손 전체로 전파된다** | 동일 |
| 조건이 거짓인 형제(`kept`, `output.n > 100`) | **정상 실행**(`{"n":1}`) — 부모 조건 CEL이 실제로 평가된다는 대조군 | 동일 |
| 실행 결과(`handle.result()`)의 모양 | `Ok(Ok(WorkflowResult { .. }))` — **런은 성공한다** | 동일 |
| 건너뛴 작업의 `StepRunResult` | `error: None`, `output: Some("{\"skipped\":true}")` | 동일 |
| 건너뛴 **잎**이 `on_success`를 풀어 주는가 (Probe F) | **아니다.** 잎 `maybe`에 부모로 붙은 훅 `announce`는 실행되지 않고 그 자신이 `error: None, output: Some("{\"skipped\":true}")`로 기록된다. 런은 `Ok(Ok(..))` | 동일 |

실제로 도착한 유일한 관찰(`kept`)의 페이로드 원문:

```
{"input":{},"triggered_by":"manual","parents":{"child":{"skipped":true},"maybe":{"skipped":true},"start":{"n":7}},"triggers":{"filter_payload":null},"user_data":null,"overrides":null}
```

### Probe D — or-group

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| A만 push 뒤 같은 그룹 작업(`either`) | `Ok(Some("either"))` — 풀린다 | 동일 |
| 그 뒤 10초 동안 다른 그룹 작업(`both`) | `Err(Elapsed(()))` — 조용하다 | 동일 |
| C까지 push한 뒤 `both` | `Ok(Some("both"))` — 풀린다 | 동일 |

같은 시간 창에서 `either`가 이미 발동한 것이 부정 증명의 대조군이다.

### Probe E — `cancel_if`·`skip_if`가 **큐잉을 막는다** (계획이 예상하지 못한 것)

원래 Probe E가 "작업이 아예 시작하지 않는다"로 나와, 원인을 좁히려고 프로브를
E2~E7까지 늘렸다. **모든 프로브에서 두 버전의 관찰이 같았다.**

| 프로브 | 작업 모양 | 관찰(v0.107.0 = v0.80.0) |
|---|---|---|
| E | 부모 없음 + CANCEL(이벤트) | `started: Err(Elapsed)`(45초). push 뒤에도 `reaction: Err(Elapsed)`, `run result: Err(Elapsed)` — **런이 끝나지 않는다** |
| E2 | 부모 없음 + QUEUE(sleep `"1s"`) + CANCEL(이벤트) | 같다 — QUEUE 조건을 더해도 시작하지 않는다 |
| E3 | 부모 없음 + SKIP(이벤트, push 안 함); 대조군 `plain`은 조건 없음 | `fired: ["plain", "<none: Err(Elapsed)>"]`, `run result: Err(Elapsed)` |
| E4 | **부모 있음** + CANCEL(이벤트) | `started: Err(Elapsed)`(30초) — 부모가 끝나도 시작하지 않는다. `stop`을 push하자 **한 번도 실행되지 않은 채 취소**되고 런이 끝난다: `Ok(Err(RunFailed { errors: [TaskFailure { task_name: "slow", message: "" }] }))` |
| E5 | **부모 있음** + SKIP(이벤트, push 안 함); 대조군 `sibling` | `fired: ["sibling", "<none: Err(Elapsed)>"]`, `run result: Err(Elapsed)` |
| E6 | **부모 있음 + QUEUE(sleep `"5s"`) + SKIP(이벤트, push 안 함)** — 공식 Go 예제와 같은 모양(`sdks/go/examples/conditions/main.go:54-61`) | **정상 동작한다.** v0.107.0 `fired: [("sibling", 2.095s), ("paired", 9.511s)]`, v0.80.0 `[("sibling", 12.752s), ("paired", 17.356s)]` — 둘 다 형제보다 약 4.6초 뒤(=sleep 5초 뒤). `run result: Ok(Ok(..))`, `paired`의 출력은 `{"n":1}` |
| E7 | 부모 있음 + QUEUE(sleep `"5s"`) + CANCEL(이벤트, push 안 함) | **정상 동작한다.** v0.107.0 `fired: [("sibling", 2.834s), ("paired", 10.280s)]`, v0.80.0 `[("sibling", 12.675s), ("paired", 17.384s)]`. `run result: Ok(Ok(..))` |
| E8 | 부모 **없음** + QUEUE(sleep `"5s"`) + SKIP(이벤트, push 안 함) — E6에서 부모만 뺀 것 | **정상 동작한다.** v0.107.0 `fired: [("sibling", 1.848s), ("paired", 9.724s)]`, `run result: Ok(Ok(..))` (v0.80.0 미실측 — 앞선 13개 프로브가 모두 일치했다) |
| E9 | 부모 **없음** + QUEUE(sleep `"5s"`) + CANCEL(이벤트, push 안 함) — E2에서 sleep만 `"1s"`→`"5s"` | **정상 동작한다.** v0.107.0 `fired: [("sibling", 3.241s), ("paired", 15.022s)]`, `run result: Ok(Ok(..))` (v0.80.0 미실측) → **E2가 멈춘 원인은 부모 없음도 CANCEL도 아니라 `sleep_for: "1s"`다** |

| 관찰 | v0.107.0 | v0.80.0 |
|---|---|---|
| 핸들러의 취소 토큰이 발동하는가 | **발동할 기회가 없다** — `cancel_if`가 걸린 작업은 시작조차 하지 않으므로 핸들러가 돌지 않는다 | 동일 |
| 기다리던 쪽이 받는 값(`Result` 전문) | `Ok(Err(RunFailed { run_id: "7a93607b-31e0-4280-a668-8790722eba90", errors: [TaskFailure { task_name: "slow", message: "" }] }))` — P1이 관찰한 "엔진이 취소한 실행 = 빈 메시지"와 같은 모양 | `Ok(Err(RunFailed { run_id: "4e1e3977-5d6e-4ca1-a995-7b5b228cd844", errors: [TaskFailure { task_name: "slow", message: "" }] }))` |

### Probe G — 사용자 이벤트 조건의 CEL 스코프

이벤트 `{"n": 9}` 하나를 push하고, 같은 이벤트 키를 보는 네 작업 중 어느 것이
풀리는지 본다.

| 식 | v0.107.0 | v0.80.0 |
|---|---|---|
| (없음) — `plain` | 풀린다 | 동일 |
| `input.n == 9` — `byinput` | **풀린다** | 동일 |
| `input.n == 1` — `byinputfalse` | 풀리지 않는다(올바른 부정) | 동일 |
| `event.data.n == 9` — `byevent` | **풀리지 않는다** | 동일 |

두 버전 모두 `fired: ["byinput", "plain"]`. → 사용자 이벤트 조건 CEL의 루트는
**`input`**(= 이벤트 페이로드)이다. Go 주석의 `event.data.key == "value"`
(`pkg/worker/condition/condition.go:115-116`)는 엔진이 평가하는 모양이 **아니다**.

### 결론 (뒤 태스크가 이 줄들을 근거로 삼는다)

- **(a) 버전 게이트: 불필요.** 등록 프로브 21개와 동작 프로브 12개 전부에서
  v0.80.0과 v0.107.0의 관찰이 같았다(거부 메시지까지 글자 그대로 같다).
  `src/version.rs`는 손대지 않는다. v0.80.0은 전반적으로 느리지만(형제 작업이
  2초 대신 12초에 도착) 결과는 같다 — 통합 테스트의 시간 여유를 넉넉히 준다.
- **(b) `sleep_for` 형식: 셋 다 받아들여진다**(`"5s"`·`"5000ms"`·`"1m"` 모두
  `ACCEPTED`), 그리고 `"5s"`는 **실제로 5.6초를 기다렸다**(Probe B). Corrections #1의
  기본 결정(**`ms`, Go 형식**)을 유지한다 — 형식이 자유로우므로 `Duration`을
  자르지 않는 `ms`가 맞다. `readable_data_key`는 `"sleep:" + <보내는 문자열>`.
- **(c) or-group 결합: 같은 그룹 = OR, 다른 그룹 = AND** (Probe D, 부정 대조군 포함).
- **(d) 이벤트 페이로드는 `action_payload`에 오지 않는다.** `triggers`는 두 엔진
  모두에서 `{"filter_payload": null}` 하나뿐이고, 조건 없는 평범한 실행과 같다.
  → **Corrections #12(`Context::trigger_data`/`trigger_data_keys`)를 P2 산출물에서
  뺀다.** 만들어도 언제나 빈 값을 돌려주는 API가 된다. `Error::TriggerData`
  변형도, `ActionPayload.triggers` 필드도 필요 없다. `docs/plans/carryover.md`에
  "v1 엔진은 조건을 만족시킨 이벤트의 페이로드를 워커에 전달하지 않는다
  (Task 0에서 두 버전 모두 실측)"로 남긴다.
- **(e) 건너뜀의 모양:** 실행 중인 작업의 `parents[<이름>]`이 `{"skipped": true}`다
  (`skipped` 외 키 없음) → `Context::was_skipped`는 Python과 같은 판정
  (`parents[name]["skipped"] == true`)이면 된다. 결과 쪽에서는 건너뛴 작업이
  `StepRunResult { error: None, output: Some("{\"skipped\":true}") }`로 **반드시**
  들어온다 → `WorkflowResult::was_skipped`는 `output`을 파싱해
  `{"skipped": true}`인지 보면 된다. 런은 **성공**으로 끝나므로 `succeeded()`는
  고칠 데가 없다(`error`가 `None`이다). 주의: `parents`에는 선언하지 않은 형제도
  들어오므로, `was_skipped`/`parent_output`이 "선언된 부모인지"를 스스로 검사하지
  않는다면 엔진이 준 그대로를 읽게 된다(지금 동작 그대로 두면 된다).
- **(f) 건너뜀은 후손 전체로 전파된다.** 건너뛴 작업의 자식도, 그 자식의 자식도
  실행되지 않고 똑같이 건너뛴 것으로 기록된다. 따라서 **건너뛴 잎은 `on_success`를
  풀어 주지 않는다**(Probe F: 훅 자신이 `{"skipped":true}`). 이월 항목은 "엔진이
  그렇게 동작한다"로 해소된다 — SDK가 할 일은 문서화뿐이다.
- **(g) `on_failure_task`의 조건은 등록이 받아들여진다**(두 버전 모두 `ACCEPTED`).
  동작까지는 실측하지 않았다. 거부 이유는 "엔진이 거부한다"가 아니라 **"Go가
  보내지 않고(`internal/task/task.go:375-387`), 훅의 의미상 뜻이 없다"**로 적는다.
- **(h) 부모가 아닌 작업을 가리키는 부모 조건도, 아예 없는 작업 이름을 가리키는
  부모 조건도 등록이 받아들여진다.** 엔진은 막아 주지 않는다 → Task 2의
  `validate`가 **반드시** 막아야 한다(`Error::InvalidDeclaration`). 막지 않으면
  조용히 영영 풀리지 않는 작업이 된다.
- **(i) `or_group_id`는 UUID여야 한다.** `"not-a-uuid"`는 두 버전 모두
  `REJECTED Internal: An internal error occurred.`(빈 문자열은 받아들여진다).
  → 우리가 UUID v4 문자열을 직접 만드는 결정이 옳고, 이 줄이 그 근거다.
- **(j) CEL은 등록 시점에 검증되지 않는다**(`this is not cel ((`도 `ACCEPTED`).
  잘못된 식은 조용히 "영영 풀리지 않음"으로 나타난다 → rustdoc에 경고를 적는다.
  스코프는 부모 조건 = **`output`**(Probe C의 양·음 대조군), 사용자 이벤트 조건 =
  **`input`**(= 이벤트 페이로드, Probe G). Go 주석의 `event.data.key`는 틀렸다.
- **(k) 가장 중요한 새 사실 — `skip_if`/`cancel_if`는 "먼저 실행하고 나중에
  건너뛰거나 취소한다"가 아니라 **큐잉 자체를 막는 게이트**다.** SKIP/CANCEL
  사용자 이벤트 조건만 단 작업은 부모가 있든 없든 **영영 시작하지 않고**, 런도
  끝나지 않는다(E·E3·E4·E5). QUEUE 조건(예: `wait_for(sleep)`)을 함께 달면
  정상 동작한다(E6·E7·E8 — 공식 Go 예제 `sdks/go/examples/conditions/main.go:54-61`이
  바로 이 모양이다: `WithParents` + `WithWaitFor(SleepCondition)` +
  `WithSkipIf(UserEventCondition)`). 결과:
  - **Task 2의 `validate`에 규칙을 하나 더한다**: 사용자 이벤트(또는 sleep)
    `skip_if`/`cancel_if`를 단 작업은 **부모를 가지거나 `wait_for`를 가져야
    한다**. 둘 다 없으면 `Error::InvalidDeclaration`. (부모 조건 기반
    `skip_if`는 예외다 — 부모가 끝나면 조건이 반드시 평가된다: Probe C의
    `maybe`/`kept`.)
  - **Task 5의 통합 테스트는 `cancel_if`를 반드시 `wait_for`와 짝지어 쓴다.**
    취소가 실제로 발동하면 기다리던 쪽은
    `Error::RunFailed { errors: [TaskFailure { task_name, message: "" }] }`를
    받고(Probe E4, 두 버전 동일), **핸들러의 취소 토큰은 발동하지 않는다**
    (핸들러가 아예 돌지 않는다). 계획의 "P1이 관찰한 빈 메시지" 단서가 맞았다.
  - **Task 7의 문서**: `cancel_if`는 "실행 중인 작업을 죽이는" 기능이 아니라
    "시작 전에 취소하는" 기능이라고 적는다. `Context::cancelled()`와 다르다.
  - **부수 관찰: 1초짜리 sleep 조건은 믿을 수 없다.** E2(부모 없음 +
    `sleep_for: "1s"` + CANCEL)만 멈췄고, sleep만 `"5s"`로 바꾼 E9는 정상
    동작한다(E8도 마찬가지). 부모 유무도 SKIP/CANCEL 구분도 원인이 아니었다.
    → **통합 테스트에서 1초 이하 sleep 조건을 쓰지 않는다**(5초 이상).
    엔진이 짧은 sleep을 어떻게 처리하는지는 더 파지 않았다 — **미실측**.

---

### Task 1: `Condition`·`OrGroup`·`ConditionSet`과 `TaskConditions` 매핑

**Produces:**
- 새 모듈 `crates/hatchet-client/src/declare/condition.rs`: `Condition`(sleep/on_event/parent + `expression`·`readable_key`·`scope`·`since`), `OrGroup`, `any_of`, `ConditionSet`, `pub(crate) enum ConditionAction`.
- `pub(crate) fn to_proto(namespace, gates) -> Option<v1::TaskConditions>`와 `pub(crate) fn validate(gates) -> Result<(), String>`.
- **or_group_id는 선언이 아니라 매핑 시점에 만든다**: 조건 자체는 결정적이고 비교 가능하며(`PartialEq`), 한 번의 매핑 안에서 같은 그룹은 같은 UUID를, 다른 그룹은 서로 다른 UUID를 받는다.

**왜 매핑 시점인가:** Go(`condition.go:63`)와 Python(`conditions.py:44`)은 조건을 **만들 때** UUID를 박는다. 그러면 `Condition`이 `PartialEq`로 비교되지 않고 단위 테스트가 값을 고정할 수 없다. 그룹 식별자가 필요한 시점은 요청을 만들 때뿐이므로 거기서 만든다 — 와이어로 나가는 바이트는 두 SDK와 똑같다(요청마다 새 UUID).

**Files**
- create: `crates/hatchet-client/src/declare/condition.rs`
- modify: `crates/hatchet-client/src/declare/mod.rs`(모듈 선언과 재노출)
- modify: `crates/hatchet-client/src/lib.rs`(공개 재노출)

**Steps**

- [ ] **Task 0의 결론 (b)·(i)를 먼저 읽는다.** 아래 코드는 `sleep_for`를 **밀리초**로 보내는 것을 기본으로 한다. 결론 (b)가 `s`라면 `duration_expr`만 바꾸고(`format!("{}s", duration.as_secs())`), **1초 미만 `Duration`을 거부하는 규칙을 `validate`에 더한다**(그 경우에만).

- [ ] 실패하는 테스트부터. `crates/hatchet-client/src/declare/condition.rs`를 만들고 파일 끝에 `mod tests`를 먼저 쓴다:
  ```rust
  #[cfg(test)]
  mod tests {
      use super::*;
      use crate::TaskBuilder;

      fn gates<'a>(
          wait_for: &'a ConditionSet,
          skip_if: &'a ConditionSet,
          cancel_if: &'a ConditionSet,
      ) -> [(ConditionAction, &'a ConditionSet); 3] {
          [
              (ConditionAction::Queue, wait_for),
              (ConditionAction::Skip, skip_if),
              (ConditionAction::Cancel, cancel_if),
          ]
      }

      fn only(set: ConditionSet) -> v1::TaskConditions {
          let empty = ConditionSet::default();
          to_proto("dev_", gates(&set, &empty, &empty)).expect("the set is not empty")
      }

      #[test]
      fn a_sleep_condition_maps_to_a_sleep_match_condition() {
          let conditions = only(Condition::sleep(Duration::from_secs(30)).into());
          assert!(conditions.user_event_conditions.is_empty());
          assert!(conditions.parent_override_conditions.is_empty());
          let [sleep] = conditions.sleep_conditions.as_slice() else {
              panic!("exactly one sleep condition: {conditions:?}");
          };
          assert_eq!(sleep.sleep_for, "30000ms");
          let base = sleep.base.as_ref().expect("a base condition");
          assert_eq!(base.action, v1::Action::Queue as i32);
          assert_eq!(base.readable_data_key, "sleep:30000ms");
          assert_eq!(base.expression, "");
          assert!(!base.or_group_id.is_empty(), "every condition gets a group id");
      }

      #[test]
      fn an_event_condition_is_namespaced_but_its_readable_key_is_not() {
          let conditions = only(
              Condition::on_event("approval.granted")
                  .expression("event.data.ok == true")
                  .scope("tenant-1")
                  .into(),
          );
          let [event] = conditions.user_event_conditions.as_slice() else {
              panic!("exactly one user event condition: {conditions:?}");
          };
          assert_eq!(event.user_event_key, "dev_approval.granted");
          assert_eq!(event.event_scope.as_deref(), Some("tenant-1"));
          assert_eq!(event.consider_events_since, None);
          let base = event.base.as_ref().expect("a base condition");
          assert_eq!(base.readable_data_key, "approval.granted");
          assert_eq!(base.expression, "event.data.ok == true");
      }

      #[test]
      fn an_event_key_that_already_carries_the_namespace_is_not_prefixed_twice() {
          let conditions = only(Condition::on_event("dev_go").into());
          let [event] = conditions.user_event_conditions.as_slice() else {
              panic!("one condition: {conditions:?}");
          };
          assert_eq!(event.user_event_key, "dev_go");
      }

      #[test]
      fn a_parent_condition_names_the_parent_and_defaults_its_key_to_that_name() {
          let fetch =
              TaskBuilder::<(), u32>::new("fetch").handler(|_ctx, _input| async { Ok(1) });
          let conditions = only(
              Condition::parent(&fetch)
                  .expression("output.count > 0")
                  .into(),
          );
          let [parent] = conditions.parent_override_conditions.as_slice() else {
              panic!("exactly one parent condition: {conditions:?}");
          };
          assert_eq!(parent.parent_readable_id, "fetch");
          let base = parent.base.as_ref().expect("a base condition");
          assert_eq!(base.readable_data_key, "fetch");
          assert_eq!(base.expression, "output.count > 0");
      }

      #[test]
      fn an_explicit_readable_key_wins_over_the_default() {
          let conditions = only(
              Condition::sleep(Duration::from_secs(1))
                  .readable_key("first-wait")
                  .into(),
          );
          let base = conditions.sleep_conditions[0]
              .base
              .as_ref()
              .expect("a base condition");
          assert_eq!(base.readable_data_key, "first-wait");
      }

      #[test]
      fn the_three_gates_map_to_their_own_actions_in_one_task_conditions() {
          let wait_for: ConditionSet = Condition::sleep(Duration::from_secs(5)).into();
          let skip_if: ConditionSet = Condition::on_event("skip").into();
          let cancel_if: ConditionSet = Condition::on_event("stop").into();
          let conditions = to_proto("", gates(&wait_for, &skip_if, &cancel_if))
              .expect("three non-empty gates");

          assert_eq!(conditions.sleep_conditions.len(), 1);
          assert_eq!(
              conditions.sleep_conditions[0].base.as_ref().unwrap().action,
              v1::Action::Queue as i32
          );
          assert_eq!(conditions.user_event_conditions.len(), 2);
          let actions: Vec<i32> = conditions
              .user_event_conditions
              .iter()
              .map(|condition| condition.base.as_ref().unwrap().action)
              .collect();
          assert_eq!(actions, [v1::Action::Skip as i32, v1::Action::Cancel as i32]);
      }

      #[test]
      fn no_conditions_at_all_send_no_task_conditions() {
          let empty = ConditionSet::default();
          assert_eq!(to_proto("", gates(&empty, &empty, &empty)), None);
      }

      /// Acceptance criterion 4: an or-group shares one id, and everything
      /// else gets its own.
      #[test]
      fn an_or_group_shares_one_id_and_lone_conditions_do_not() {
          let set = ConditionSet::from(any_of([
              Condition::sleep(Duration::from_secs(60)),
              Condition::on_event("go"),
          ]))
          .and(Condition::on_event("other"));
          let conditions = only(set);

          let sleep_group = conditions.sleep_conditions[0]
              .base
              .as_ref()
              .unwrap()
              .or_group_id
              .clone();
          let groups: Vec<String> = conditions
              .user_event_conditions
              .iter()
              .map(|condition| condition.base.as_ref().unwrap().or_group_id.clone())
              .collect();

          assert_eq!(groups[0], sleep_group, "the or-group members share an id");
          assert_ne!(groups[1], sleep_group, "a lone condition gets its own id");
          assert_eq!(sleep_group.len(), 36, "a UUID string: {sleep_group}");
      }

      #[test]
      fn two_mappings_of_the_same_set_use_different_group_ids() {
          let set: ConditionSet = Condition::sleep(Duration::from_secs(1)).into();
          let first = only(set.clone());
          let second = only(set);
          assert_ne!(
              first.sleep_conditions[0].base.as_ref().unwrap().or_group_id,
              second.sleep_conditions[0].base.as_ref().unwrap().or_group_id,
          );
      }

      #[test]
      fn duplicate_readable_keys_are_rejected_across_all_three_gates() {
          let wait_for: ConditionSet = Condition::sleep(Duration::from_secs(5)).into();
          let skip_if: ConditionSet = Condition::sleep(Duration::from_secs(5)).into();
          let empty = ConditionSet::default();
          let reason = validate(gates(&wait_for, &skip_if, &empty)).unwrap_err();
          assert!(reason.contains("sleep:5000ms"), "{reason}");
          assert!(reason.contains("readable_key"), "{reason}");
      }

      #[test]
      fn a_condition_option_that_does_not_fit_its_kind_is_rejected() {
          let empty = ConditionSet::default();
          for (set, expected) in [
              (
                  ConditionSet::from(Condition::sleep(Duration::from_secs(1)).expression("x")),
                  "expression",
              ),
              (
                  ConditionSet::from(Condition::parent_by_name("fetch").scope("s")),
                  "scope",
              ),
              (
                  ConditionSet::from(
                      Condition::sleep(Duration::from_secs(1)).since(SystemTime::UNIX_EPOCH),
                  ),
                  "since",
              ),
              (
                  ConditionSet::from(Condition::on_event("go").since(SystemTime::UNIX_EPOCH)),
                  "scope",
              ),
              (ConditionSet::from(Condition::sleep(Duration::ZERO)), "zero"),
              (ConditionSet::from(any_of([])), "at least one"),
          ] {
              let reason = validate(gates(&set, &empty, &empty))
                  .unwrap_err_or_else(|| panic!("expected a rejection mentioning {expected}"));
              assert!(reason.contains(expected), "{reason} (expected {expected})");
          }
      }
  }
  ```
  > 마지막 테스트의 `unwrap_err_or_else`는 표준 API가 아니다 — `let Err(reason) = validate(..) else { panic!(..) };`로 쓴다. 구현자는 그렇게 고쳐 쓴다.

- [ ] 돌려서 실패를 본다(컴파일 실패):
  ```sh
  cargo test -p hatchet-client --lib declare::condition 2>&1 | tail -20
  ```
  기대: `error[E0433]` / `cannot find ... Condition`.

- [ ] 구현한다. 같은 파일의 머리에:
  ```rust
  //! Conditions: when a task may start, when it is skipped, and when it is
  //! cancelled.
  //!
  //! All three gates travel in one wire field — `CreateTaskOpts.conditions`,
  //! a [`TaskConditions`](hatchet_proto::v1::TaskConditions) split by *kind*
  //! (sleep, user event, parent) rather than by gate. What separates them is
  //! `BaseMatchCondition.action`: `QUEUE` for `wait_for`, `SKIP` for
  //! `skip_if`, `CANCEL` for `cancel_if`.

  use std::collections::HashSet;
  use std::time::{Duration, SystemTime, UNIX_EPOCH};

  use hatchet_proto::v1;
  use rand::Rng;

  use super::task::Task;
  use crate::config::namespace;

  /// Which gate a condition belongs to, as the engine's `Action` enum.
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub(crate) enum ConditionAction {
      Queue,
      Skip,
      Cancel,
  }

  impl ConditionAction {
      fn to_proto(self) -> i32 {
          let action = match self {
              Self::Queue => v1::Action::Queue,
              Self::Skip => v1::Action::Skip,
              Self::Cancel => v1::Action::Cancel,
          };
          action as i32
      }
  }

  /// What a condition waits on.
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Kind {
      Sleep(Duration),
      Event(String),
      Parent(String),
  }
  ```

- [ ] `Condition` 본체:
  ```rust
  /// One thing a task can wait on, be skipped by, or be cancelled by.
  ///
  /// Build one with [`sleep`](Condition::sleep),
  /// [`on_event`](Condition::on_event) or [`parent`](Condition::parent), then
  /// give it to [`TaskBuilder::wait_for`](crate::TaskBuilder::wait_for),
  /// [`skip_if`](crate::TaskBuilder::skip_if) or
  /// [`cancel_if`](crate::TaskBuilder::cancel_if). Several conditions on one
  /// gate must *all* be satisfied; wrap them in [`any_of`] for "any one of
  /// these".
  ///
  /// Mistakes — an option that does not fit the kind, two conditions on one
  /// task sharing a readable key — are reported as
  /// [`Error::InvalidDeclaration`](crate::Error::InvalidDeclaration) when the
  /// task is registered, never as a panic.
  ///
  /// ```
  /// use std::time::Duration;
  ///
  /// use hatchet_client::{Condition, TaskBuilder, any_of};
  ///
  /// let review = TaskBuilder::<(), ()>::new("review")
  ///     // Start when the reviewer approves, or after an hour, whichever
  ///     // comes first.
  ///     .wait_for(any_of([
  ///         Condition::on_event("review.approved"),
  ///         Condition::sleep(Duration::from_secs(3600)),
  ///     ]))
  ///     // Never run at all if the change was withdrawn.
  ///     .skip_if(Condition::on_event("review.withdrawn"))
  ///     .handler(|_ctx, _input| async { Ok(()) });
  /// # let _ = review;
  /// ```
  #[derive(Clone, Debug, PartialEq, Eq)]
  #[must_use = "a condition gates nothing until it is given to wait_for, skip_if or cancel_if"]
  pub struct Condition {
      kind: Kind,
      expression: Option<String>,
      readable_key: Option<String>,
      scope: Option<String>,
      since: Option<SystemTime>,
  }

  impl Condition {
      fn of(kind: Kind) -> Self {
          Self {
              kind,
              expression: None,
              readable_key: None,
              scope: None,
              since: None,
          }
      }

      /// Satisfied once `duration` has passed since the task became
      /// eligible. The engine takes the duration as a string; this SDK sends
      /// whole milliseconds.
      pub fn sleep(duration: Duration) -> Self {
          Self::of(Kind::Sleep(duration))
      }

      /// Satisfied by an event pushed under `key`.
      ///
      /// The key is namespaced exactly as
      /// [`EventsClient::push`](crate::EventsClient::push) namespaces it, so
      /// `Condition::on_event("go")` is satisfied by `push("go", …)` from a
      /// client with the same namespace. (The official Go SDK does not
      /// namespace condition keys; the Python SDK does, and so does this one
      /// — otherwise a namespaced client could never satisfy its own
      /// condition.) A key that already starts with the namespace is left
      /// alone, so another namespace's events can be waited on by full key.
      pub fn on_event(key: impl Into<String>) -> Self {
          Self::of(Kind::Event(key.into()))
      }

      /// Satisfied by what `parent` produced, judged by
      /// [`expression`](Condition::expression) over `output`.
      ///
      /// `parent` must be a parent of the task this condition is put on.
      pub fn parent<I, O>(parent: &Task<I, O>) -> Self {
          Self::parent_by_name(parent.name())
      }

      /// Like [`Condition::parent`], but naming the parent rather than
      /// borrowing its handle.
      pub fn parent_by_name(name: impl Into<String>) -> Self {
          Self::of(Kind::Parent(name.into()))
      }

      /// The CEL expression that decides whether the condition is satisfied.
      ///
      /// For a parent condition the expression reads the parent's output:
      /// `output.count > 0`. For an event condition it reads the event:
      /// `event.data.ok == true`. A sleep condition takes no expression.
      pub fn expression(mut self, expression: impl Into<String>) -> Self {
          self.expression = Some(expression.into());
          self
      }

      /// Overrides the key this condition is known by — both the key its
      /// data arrives under in
      /// [`Context::trigger_data`](crate::Context::trigger_data) and the key
      /// that must be unique among one task's conditions.
      ///
      /// The default is `sleep:<duration>` for a sleep, the event key for an
      /// event, and the parent's name for a parent condition.
      pub fn readable_key(mut self, key: impl Into<String>) -> Self {
          self.readable_key = Some(key.into());
          self
      }

      /// Only matches events pushed with this scope
      /// ([`PushOpts::scope`](crate::PushOpts::scope)). Event conditions only.
      pub fn scope(mut self, scope: impl Into<String>) -> Self {
          self.scope = Some(scope.into());
          self
      }

      /// Also matches events pushed after `at` but before the task started
      /// waiting. Event conditions only, and only together with
      /// [`scope`](Condition::scope) — the official Go SDK documents the
      /// engine as requiring both.
      pub fn since(mut self, at: SystemTime) -> Self {
          self.since = Some(at);
          self
      }

      /// The key this condition is known by: the override, or the default
      /// for its kind.
      fn readable_data_key(&self) -> String {
          if let Some(key) = &self.readable_key {
              return key.clone();
          }
          match &self.kind {
              Kind::Sleep(duration) => format!("sleep:{}", duration_expr(*duration)),
              Kind::Event(key) => key.clone(),
              Kind::Parent(name) => name.clone(),
          }
      }

      /// The parent this condition reads, if it is a parent condition.
      pub(crate) fn parent_name(&self) -> Option<&str> {
          match &self.kind {
              Kind::Parent(name) => Some(name.as_str()),
              _ => None,
          }
      }

      /// Why this condition cannot be sent, if any.
      fn invalid_reason(&self) -> Option<String> {
          let key = self.readable_data_key();
          match &self.kind {
              Kind::Sleep(duration) => {
                  if self.expression.is_some() {
                      return Some(format!(
                          "the sleep condition `{key}` sets an expression, which only a \
                           parent or event condition can use"
                      ));
                  }
                  if *duration == Duration::ZERO {
                      return Some(format!(
                          "the sleep condition `{key}` has a zero duration; a sleep \
                           condition must wait for some time"
                      ));
                  }
              }
              Kind::Parent(_) => {}
              Kind::Event(_) => {
                  if self.since.is_some() && self.scope.is_none() {
                      return Some(format!(
                          "the event condition `{key}` sets `since` without `scope`; the \
                           engine considers earlier events only within a scope"
                      ));
                  }
                  return None;
              }
          }
          // `scope` and `since` are event-only; the event arm returned above.
          if self.scope.is_some() {
              return Some(format!(
                  "the condition `{key}` sets a scope, which only an event condition has"
              ));
          }
          if self.since.is_some() {
              return Some(format!(
                  "the condition `{key}` sets `since`, which only an event condition has"
              ));
          }
          None
      }
  }
  ```
  > `invalid_reason`의 sleep 팔과 공통 꼬리의 관계를 헷갈리지 말 것: event가 아닌 종류에서 `scope`/`since`는 언제나 오류다. 구현자가 더 읽기 쉬운 배치를 찾으면 바꿔도 되지만, **테스트가 요구하는 다섯 가지 거부는 전부 살아 있어야 한다.**

- [ ] `OrGroup`·`any_of`·`ConditionSet`:
  ```rust
  /// A group of conditions of which *any one* satisfies the gate. Made by
  /// [`any_of`].
  #[derive(Clone, Debug, PartialEq, Eq)]
  #[must_use = "an or-group gates nothing until it is given to wait_for, skip_if or cancel_if"]
  pub struct OrGroup(Vec<Condition>);

  /// Satisfied as soon as *any* of `conditions` is.
  ///
  /// Conditions given separately must all be satisfied (the engine ANDs
  /// them); the ones in one `any_of` are ORed together, because they share an
  /// or-group id on the wire.
  ///
  /// ```
  /// use std::time::Duration;
  ///
  /// use hatchet_client::{Condition, TaskBuilder, any_of};
  ///
  /// let ship = TaskBuilder::<(), ()>::new("ship")
  ///     .wait_for(any_of([
  ///         Condition::on_event("qa.signed-off"),
  ///         Condition::sleep(Duration::from_secs(24 * 3600)),
  ///     ]))
  ///     .handler(|_ctx, _input| async { Ok(()) });
  /// # let _ = ship;
  /// ```
  pub fn any_of(conditions: impl IntoIterator<Item = Condition>) -> OrGroup {
      OrGroup(conditions.into_iter().collect())
  }

  /// What one gate waits on: or-groups that must *all* be satisfied.
  ///
  /// Never built literally — a [`Condition`], an [`OrGroup`], or a collection
  /// of conditions converts into one, and
  /// [`ConditionSet::and`](ConditionSet::and) adds to it.
  #[derive(Clone, Debug, Default, PartialEq, Eq)]
  #[must_use = "a condition set gates nothing until it is given to wait_for, skip_if or cancel_if"]
  pub struct ConditionSet {
      /// Each inner vector is one or-group; a lone condition is a group of
      /// one. Groups AND together, members of a group OR together.
      groups: Vec<Vec<Condition>>,
  }

  impl ConditionSet {
      /// Adds another condition or group that must *also* be satisfied.
      pub fn and(mut self, more: impl Into<ConditionSet>) -> Self {
          self.groups.extend(more.into().groups);
          self
      }

      pub(crate) fn is_empty(&self) -> bool {
          self.groups.is_empty()
      }

      pub(crate) fn extend(&mut self, more: ConditionSet) {
          self.groups.extend(more.groups);
      }

      fn conditions(&self) -> impl Iterator<Item = &Condition> {
          self.groups.iter().flatten()
      }
  }

  impl From<Condition> for ConditionSet {
      fn from(condition: Condition) -> Self {
          Self {
              groups: vec![vec![condition]],
          }
      }
  }

  impl From<OrGroup> for ConditionSet {
      fn from(group: OrGroup) -> Self {
          Self {
              groups: vec![group.0],
          }
      }
  }

  impl From<Vec<Condition>> for ConditionSet {
      fn from(conditions: Vec<Condition>) -> Self {
          Self {
              groups: conditions.into_iter().map(|c| vec![c]).collect(),
          }
      }
  }

  impl<const N: usize> From<[Condition; N]> for ConditionSet {
      fn from(conditions: [Condition; N]) -> Self {
          Vec::from(conditions).into()
      }
  }
  ```
  > `From<Vec<Condition>>`와 `From<[Condition; N]>`는 **AND**다(각자 자기 그룹). Python의 `wait_for=[c1, c2]`와 같은 뜻이다. `any_of`로 감싸야 OR가 된다.

- [ ] 검증·매핑·UUID:
  ```rust
  /// The gates of one task, in wire order.
  pub(crate) type Gates<'a> = [(ConditionAction, &'a ConditionSet); 3];

  /// Why this task's conditions cannot be sent, if any. The caller adds the
  /// task and workflow names.
  pub(crate) fn validate(gates: Gates<'_>) -> Result<(), String> {
      let mut keys: HashSet<String> = HashSet::new();
      for (_, set) in gates {
          for group in &set.groups {
              if group.is_empty() {
                  return Err(
                      "an or-group has no conditions; `any_of` needs at least one".to_string(),
                  );
              }
          }
          for condition in set.conditions() {
              if let Some(reason) = condition.invalid_reason() {
                  return Err(reason);
              }
              if let Some(at) = condition.since
                  && at.duration_since(UNIX_EPOCH).is_err()
              {
                  return Err(format!(
                      "the condition `{}` sets `since` to a time before 1970",
                      condition.readable_data_key()
                  ));
              }
              let key = condition.readable_data_key();
              if !keys.insert(key.clone()) {
                  return Err(format!(
                      "two conditions on this task share the readable key `{key}`; the \
                       engine tells them apart by that key, so give one of them its own \
                       with `Condition::readable_key(..)`"
                  ));
              }
          }
      }
      Ok(())
  }

  /// Folds the three gates into the one wire field, or `None` when there is
  /// nothing to send. Call [`validate`] first.
  pub(crate) fn to_proto(namespace: &str, gates: Gates<'_>) -> Option<v1::TaskConditions> {
      let mut conditions = v1::TaskConditions::default();
      let mut any = false;
      for (action, set) in gates {
          for group in &set.groups {
              let or_group_id = or_group_id();
              for condition in group {
                  any = true;
                  let base = v1::BaseMatchCondition {
                      readable_data_key: condition.readable_data_key(),
                      action: action.to_proto(),
                      or_group_id: or_group_id.clone(),
                      expression: condition.expression.clone().unwrap_or_default(),
                  };
                  match &condition.kind {
                      Kind::Sleep(duration) => {
                          conditions.sleep_conditions.push(v1::SleepMatchCondition {
                              base: Some(base),
                              sleep_for: duration_expr(*duration),
                          });
                      }
                      Kind::Event(key) => {
                          conditions
                              .user_event_conditions
                              .push(v1::UserEventMatchCondition {
                                  base: Some(base),
                                  user_event_key: namespace::apply(namespace, key),
                                  event_scope: condition.scope.clone(),
                                  consider_events_since: condition.since.map(timestamp),
                              });
                      }
                      Kind::Parent(name) => {
                          conditions.parent_override_conditions.push(
                              v1::ParentOverrideMatchCondition {
                                  base: Some(base),
                                  parent_readable_id: name.clone(),
                              },
                          );
                      }
                  }
              }
          }
      }
      any.then_some(conditions)
  }

  /// How the engine takes a sleep duration: whole milliseconds, which is what
  /// the official Go SDK sends (`pkg/worker/condition/condition.go:76`). The
  /// Python SDK sends `"<n>h"`/`"<n>m"`/`"<n>s"` instead, which cannot
  /// express a sub-second wait.
  fn duration_expr(duration: Duration) -> String {
      format!("{}ms", duration.as_millis())
  }

  /// A `SystemTime` at or after the epoch, as the engine's timestamp.
  /// Validated earlier; an earlier time is clamped rather than panicking.
  fn timestamp(at: SystemTime) -> hatchet_proto::prost_types::Timestamp {
      let since_epoch = at.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
      hatchet_proto::prost_types::Timestamp {
          seconds: i64::try_from(since_epoch.as_secs()).unwrap_or(i64::MAX),
          nanos: i32::try_from(since_epoch.subsec_nanos()).unwrap_or(0),
      }
  }

  /// A random UUID v4 in the canonical 36-character form.
  ///
  /// The engine documents `or_group_id` as a UUID
  /// (`api-contracts/v1/shared/condition.proto:19`) and both official SDKs
  /// send one. This is the only place the SDK needs a UUID, so it is made
  /// from `rand` — already a dependency — rather than by adding a crate.
  fn or_group_id() -> String {
      let mut bytes = rand::rng().random::<u128>().to_be_bytes();
      bytes[6] = (bytes[6] & 0x0f) | 0x40; // version 4
      bytes[8] = (bytes[8] & 0x3f) | 0x80; // variant RFC 4122
      let mut out = String::with_capacity(36);
      for (index, byte) in bytes.iter().enumerate() {
          if matches!(index, 4 | 6 | 8 | 10) {
              out.push('-');
          }
          out.push_str(&format!("{byte:02x}"));
      }
      out
  }
  ```
  > `hatchet_proto::prost_types::Timestamp`는 이 크레이트가 이미 쓰는 경로다(`crates/hatchet-client/src/context.rs:10`) — 새 재노출이 필요 없다. `consider_events_since`의 타입은 `::prost_types::Timestamp`(`crates/hatchet-proto/src/gen/v1.rs:147`).

- [ ] `crates/hatchet-client/src/declare/mod.rs`에 모듈과 재노출을 더한다:
  ```rust
  mod condition;
  ```
  (`mod options;` 위 알파벳 순서) 그리고
  ```rust
  pub(crate) use condition::{ConditionAction, Gates};
  pub use condition::{Condition, ConditionSet, OrGroup, any_of};
  ```
- [ ] `crates/hatchet-client/src/lib.rs`의 `pub use declare::{…}`(`:130-132`)에 `Condition, ConditionSet, OrGroup, any_of`를 알파벳 순서로 더한다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare::condition 2>&1 | tail -5
  ```
  기대: `test result: ok.` (12개 안팎)

- [ ] 문서 예제가 컴파일되는지 본다:
  ```sh
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```
  기대: `test result: ok.` — `Condition`·`any_of`의 예제는 아직 `wait_for`가 없어 **컴파일되지 않는다.** Task 2가 `wait_for`를 만들 때까지 두 예제에 `# ` 접두를 붙이지 말고, **이 스텝은 Task 2 뒤로 미룬다**(여기서는 `cargo test -p hatchet-client --lib`만 본다).

- [ ] 태스크 검사:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
  ```
  기대: 종료 코드 0. (`cargo test --workspace`는 Task 2에서 rustdoc 예제가 맞춰진 뒤에 초록이 된다 — **Task 1과 Task 2는 한 커밋으로 묶는다.**)

- [ ] `git add -A`

---

### Task 2: `TaskBuilder::{wait_for, skip_if, cancel_if}`와 등록 매핑·검증 (합격 기준 1–4)

**Produces:**
- `TaskBuilder`의 세 메서드(누적). 조건이 `CreateTaskOpts.conditions`로 나간다.
- `task_opts`가 네임스페이스를 받는다(이벤트 키 때문에).
- `WorkflowDef::validate`의 새 규칙: 조건 자체의 오류, 부모 조건이 **실제 부모**를 가리키는지, `on_failure` 훅에 조건 금지(이월 해소), `on_success` 훅의 부모 조건은 잎만.
- 합격 기준 1·2·3·4의 단위 테스트.

**Files**
- modify: `crates/hatchet-client/src/declare/task.rs`
- modify: `crates/hatchet-client/src/declare/workflow.rs`
- modify: `crates/hatchet-client/tests/worker.rs`

**Steps**

- [ ] `TaskOptions`(`declare/task.rs:30-40`)에 세 필드를 더한다:
  ```rust
      pub(crate) wait_for: ConditionSet,
      pub(crate) skip_if: ConditionSet,
      pub(crate) cancel_if: ConditionSet,
  ```
  그리고 파일 상단 `use super::{...}`에 `ConditionSet`를 더한다. `TaskOptions`는 `#[derive(Clone, Default)]`이므로 `ConditionSet: Clone + Default`면 그대로 컴파일된다.

- [ ] 실패하는 테스트를 `declare/task.rs`의 `mod tests`에 쓴다:
  ```rust
      #[test]
      fn builder_collects_conditions_per_gate_and_accumulates() {
          let task = TaskBuilder::<In, Out>::new("gated")
              .wait_for(Condition::sleep(Duration::from_secs(5)))
              .wait_for(Condition::on_event("go"))
              .skip_if(Condition::on_event("skip"))
              .cancel_if(Condition::on_event("stop"))
              .handler(|_ctx, _input: In| async move { Ok(Out { pr: None }) });

          let options = &task.def.options;
          assert_eq!(
              options.wait_for,
              ConditionSet::from(Condition::sleep(Duration::from_secs(5)))
                  .and(Condition::on_event("go")),
              "repeated calls accumulate rather than replace"
          );
          assert_eq!(options.skip_if, Condition::on_event("skip").into());
          assert_eq!(options.cancel_if, Condition::on_event("stop").into());
      }

      #[test]
      fn a_task_without_conditions_has_three_empty_gates() {
          let task = echo_task("plain");
          assert!(task.def.options.wait_for.is_empty());
          assert!(task.def.options.skip_if.is_empty());
          assert!(task.def.options.cancel_if.is_empty());
      }
  ```
  (`mod tests`의 `use super::*;`가 `ConditionSet`·`Condition`을 가져오도록 `use super::super::{Condition, ConditionSet};`가 필요하면 더한다.)

- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib declare::task 2>&1 | tail -10` → `no method named \`wait_for\``.

- [ ] 구현한다. `TaskBuilder`의 `concurrency` 바로 뒤(`declare/task.rs:175` 근처)에:
  ```rust
      /// Holds the task back until these conditions are satisfied.
      ///
      /// May be called repeatedly; everything given must be satisfied for the
      /// task to start. Use [`any_of`](crate::any_of) for "whichever comes
      /// first".
      ///
      /// A [`Condition::parent`](crate::Condition::parent) condition may only
      /// name a task this one is a parent of — set the parents with
      /// [`Task::parent`](crate::Task::parent) after the handler, as usual:
      ///
      /// ```
      /// use std::time::Duration;
      ///
      /// use hatchet_client::{Condition, TaskBuilder, Workflow, any_of};
      ///
      /// let fetch = TaskBuilder::<(), u32>::new("fetch").handler(|_ctx, _input| async { Ok(1) });
      /// let publish = TaskBuilder::<(), ()>::new("publish")
      ///     .wait_for(any_of([
      ///         Condition::on_event("publish.approved"),
      ///         Condition::sleep(Duration::from_secs(600)),
      ///     ]))
      ///     .skip_if(Condition::parent(&fetch).expression("output == 0"))
      ///     .handler(|_ctx, _input| async { Ok(()) })
      ///     .parent(&fetch);
      ///
      /// let pipeline = Workflow::new("pipeline").task(&fetch).task(&publish);
      /// # let _ = pipeline;
      /// ```
      pub fn wait_for(mut self, conditions: impl Into<ConditionSet>) -> Self {
          self.options.wait_for.extend(conditions.into());
          self
      }

      /// Skips the task — without failing the workflow — when these
      /// conditions are satisfied.
      ///
      /// A skipped task produces no output. Its children still run, and they
      /// see the skip through
      /// [`Context::was_skipped`](crate::Context::was_skipped); reading a
      /// skipped parent's output is an
      /// [`Error::ParentOutput`](crate::Error::ParentOutput) that says so.
      ///
      /// May be called repeatedly; everything given must be satisfied.
      pub fn skip_if(mut self, conditions: impl Into<ConditionSet>) -> Self {
          self.options.skip_if.extend(conditions.into());
          self
      }

      /// Cancels the task — while it is queued or while it is running — when
      /// these conditions are satisfied.
      ///
      /// A running handler learns of it through
      /// [`Context::cancelled`](crate::Context::cancelled), the same way a
      /// cancellation from the dashboard arrives; the worker never aborts a
      /// handler outright.
      ///
      /// The official Go SDK has no equivalent option (its internal
      /// declaration carries a `CancelIf` field, but no `WithCancelIf` is
      /// exposed); this follows the official Python SDK.
      ///
      /// May be called repeatedly; everything given must be satisfied.
      pub fn cancel_if(mut self, conditions: impl Into<ConditionSet>) -> Self {
          self.options.cancel_if.extend(conditions.into());
          self
      }
  ```
  `TaskBuilder`의 구조체 rustdoc(`:84-93`)의 "standalone registration only" 목록에는 **더하지 않는다** — 조건은 작업 수준이고 워크플로 안에서도 쓸 수 있다.

- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib declare::task` → `test result: ok.`

- [ ] **이제 매핑.** 실패하는 테스트를 `declare/workflow.rs`의 `mod tests`에 쓴다(합격 기준 1–4):
  ```rust
      /// Criterion 1. The milestone wrote `sleep_for: "30s"`; this SDK sends
      /// whole milliseconds, as the official Go SDK does — see the plan's
      /// corrections and the Task 0 findings.
      #[test]
      fn a_wait_for_sleep_maps_to_a_queue_sleep_condition() {
          let gated = TaskBuilder::<Value, Value>::new("gated")
              .wait_for(Condition::sleep(Duration::from_secs(30)))
              .handler(|_ctx, input| async move { Ok(input) });
          let request = Workflow::new("pipeline")
              .task(&gated)
              .definition()
              .to_request("dev_")
              .unwrap();

          let conditions = request.tasks[0]
              .conditions
              .as_ref()
              .expect("the task carries conditions");
          assert!(conditions.user_event_conditions.is_empty());
          assert!(conditions.parent_override_conditions.is_empty());
          let [sleep] = conditions.sleep_conditions.as_slice() else {
              panic!("one sleep condition: {conditions:?}");
          };
          assert_eq!(sleep.sleep_for, "30000ms");
          let base = sleep.base.as_ref().unwrap();
          assert_eq!(base.action, v1::Action::Queue as i32);
          assert_eq!(base.readable_data_key, "sleep:30000ms");
          assert_eq!(base.or_group_id.len(), 36);
      }

      /// Criterion 2.
      #[test]
      fn a_skip_if_parent_maps_to_a_skip_parent_override_condition() {
          let a = task("a");
          let b = TaskBuilder::<Value, Value>::new("b")
              .skip_if(Condition::parent(&a).expression("output.ok == false"))
              .handler(|_ctx, input| async move { Ok(input) })
              .parent(&a);
          let request = Workflow::new("pipeline")
              .task(&a)
              .task(&b)
              .definition()
              .to_request("dev_")
              .unwrap();

          let conditions = request.tasks[1].conditions.as_ref().expect("conditions");
          let [parent] = conditions.parent_override_conditions.as_slice() else {
              panic!("one parent condition: {conditions:?}");
          };
          assert_eq!(parent.parent_readable_id, "a");
          let base = parent.base.as_ref().unwrap();
          assert_eq!(base.action, v1::Action::Skip as i32);
          assert_eq!(base.expression, "output.ok == false");
          assert!(request.tasks[0].conditions.is_none(), "`a` has no conditions");
      }

      /// Criterion 3: the event key is namespaced, the readable key is not.
      #[test]
      fn a_cancel_if_event_is_namespaced() {
          let gated = TaskBuilder::<Value, Value>::new("gated")
              .cancel_if(Condition::on_event("kill"))
              .handler(|_ctx, input| async move { Ok(input) });
          let request = Workflow::new("pipeline")
              .task(&gated)
              .definition()
              .to_request("dev_")
              .unwrap();

          let conditions = request.tasks[0].conditions.as_ref().expect("conditions");
          let [event] = conditions.user_event_conditions.as_slice() else {
              panic!("one event condition: {conditions:?}");
          };
          assert_eq!(event.user_event_key, "dev_kill");
          let base = event.base.as_ref().unwrap();
          assert_eq!(base.action, v1::Action::Cancel as i32);
          assert_eq!(base.readable_data_key, "kill");
      }

      /// Criterion 4, second half: a duplicate readable key is an error, not
      /// a panic, and the message says how to fix it.
      #[test]
      fn two_conditions_sharing_a_readable_key_are_an_error() {
          let gated = TaskBuilder::<Value, Value>::new("gated")
              .wait_for(Condition::on_event("go"))
              .skip_if(Condition::on_event("go"))
              .handler(|_ctx, input| async move { Ok(input) });
          let err = Workflow::new("pipeline")
              .task(&gated)
              .definition()
              .to_request("dev_")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("gated"), "{err}");
          assert!(err.to_string().contains("readable_key"), "{err}");
      }

      #[test]
      fn a_parent_condition_naming_a_task_that_is_not_a_parent_is_an_error() {
          let a = task("a");
          let b = TaskBuilder::<Value, Value>::new("b")
              .skip_if(Condition::parent(&a).expression("output.ok"))
              .handler(|_ctx, input| async move { Ok(input) });
          // `b` never declares `a` as a parent.
          let err = Workflow::new("pipeline")
              .task(&a)
              .task(&b)
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("`a`"), "{err}");
          assert!(err.to_string().contains("parent"), "{err}");
      }

      #[test]
      fn a_parent_condition_on_a_standalone_task_is_an_error() {
          let lonely = TaskBuilder::<Value, Value>::new("lonely")
              .wait_for(Condition::parent_by_name("nobody"))
              .handler(|_ctx, input| async move { Ok(input) });
          let err = lonely.definition().to_request("").unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("nobody"), "{err}");
      }

      #[test]
      fn a_standalone_task_may_still_wait_for_a_sleep_or_an_event() {
          let lonely = TaskBuilder::<Value, Value>::new("lonely")
              .wait_for(Condition::sleep(Duration::from_secs(5)))
              .cancel_if(Condition::on_event("stop"))
              .handler(|_ctx, input| async move { Ok(input) });
          let request = lonely.definition().to_request("dev_").unwrap();
          let conditions = request.tasks[0].conditions.as_ref().expect("conditions");
          assert_eq!(conditions.sleep_conditions.len(), 1);
          assert_eq!(conditions.user_event_conditions.len(), 1);
      }

      /// Carry-over from P1: the Go SDK's on-failure dump never sends
      /// conditions (`sdks/go/internal/task/task.go:375-387`), so a condition
      /// there would be a silent no-op at best.
      #[test]
      fn conditions_on_the_on_failure_hook_are_an_error() {
          let cleanup = TaskBuilder::<Value, Value>::new("cleanup")
              .wait_for(Condition::sleep(Duration::from_secs(5)))
              .handler(|_ctx, input| async move { Ok(input) });
          let err = Workflow::new("pipeline")
              .task(&task("build"))
              .on_failure(&cleanup)
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("cleanup"), "{err}");
          assert!(err.to_string().contains("on_failure"), "{err}");
      }

      #[test]
      fn the_on_success_hook_may_carry_conditions_but_only_on_a_leaf() {
          let build = task("build");
          let announce = TaskBuilder::<Value, Value>::new("announce")
              .skip_if(Condition::parent(&build).expression("output.quiet == true"))
              .handler(|_ctx, input| async move { Ok(input) });
          let request = Workflow::new("pipeline")
              .task(&build)
              .on_success(&announce)
              .definition()
              .to_request("")
              .unwrap();
          let hook = request.tasks.last().expect("the on-success task is last");
          assert_eq!(hook.readable_id, "announce");
          assert_eq!(hook.parents, ["build"]);
          assert_eq!(
              hook.conditions
                  .as_ref()
                  .expect("conditions")
                  .parent_override_conditions[0]
                  .parent_readable_id,
              "build"
          );

          let stray = TaskBuilder::<Value, Value>::new("announce")
              .skip_if(Condition::parent_by_name("root").expression("output.x"))
              .handler(|_ctx, input| async move { Ok(input) });
          let root = task("root");
          let leaf = task("leaf").parent(&root);
          let err = Workflow::new("pipeline")
              .task(&root)
              .task(&leaf)
              .on_success(&stray)
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("root"), "{err}");
      }
  ```
  (`mod tests`의 `use crate::{...}`에 `Condition`을 더하고, `use serde_json::Value;`가 없으면 더한다.)

- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib declare::workflow 2>&1 | tail -20`.

- [ ] 구현 1 — **`task_opts`가 네임스페이스를 받는다.** `declare/workflow.rs:607`:
  ```rust
  fn task_opts(namespace: &str, workflow_wire_name: &str, task: &TaskDef) -> v1::CreateTaskOpts {
  ```
  본문의 `..Default::default()` 바로 위에 더한다:
  ```rust
          conditions: super::condition::to_proto(namespace, gates(&task.options)),
  ```
  그리고 파일 아래쪽에 헬퍼를 둔다:
  ```rust
  /// One task's three condition gates, in the order the engine's `Action`
  /// enum lists them.
  fn gates(options: &TaskOptions) -> Gates<'_> {
      [
          (ConditionAction::Queue, &options.wait_for),
          (ConditionAction::Skip, &options.skip_if),
          (ConditionAction::Cancel, &options.cancel_if),
      ]
  }
  ```
  `use super::{...}`에 `ConditionAction, Gates, TaskOptions`를 더한다(`TaskOptions`가 아직 `pub(crate) use`로 나오지 않으면 `declare/mod.rs`에 더한다).
  호출자 세 곳(`:362`, `:365`, `:389`)을 `task_opts(namespace, &workflow, …)`로 고친다.

- [ ] 구현 2 — **검증.** `WorkflowDef::validate`의 작업 검사 루프(`:417-431`) 뒤에 더한다:
  ```rust
          for task in &self.tasks {
              check_conditions(name, &task.name, &task.options, &task.parents)?;
          }
  ```
  훅 루프(`:433-473`) 안, `concurrency` 검사 옆에:
  ```rust
              if label == "on_failure" && !conditions_are_empty(&hook.options) {
                  return Err(Error::InvalidDeclaration(format!(
                      "the on_failure task `{}` of workflow `{name}` sets wait_for, \
                       skip_if or cancel_if; an on-failure task runs because the \
                       workflow failed, and the engine is not sent conditions for it",
                      hook.name
                  )));
              }
              if label == "on_success" {
                  check_conditions(name, &hook.name, &hook.options, &leaf_names(&self.tasks))?;
              }
  ```
  그리고 파일 아래쪽에:
  ```rust
  fn conditions_are_empty(options: &TaskOptions) -> bool {
      options.wait_for.is_empty() && options.skip_if.is_empty() && options.cancel_if.is_empty()
  }

  /// Checks one task's conditions: the conditions themselves, and that every
  /// parent condition names a task this one really runs after.
  ///
  /// `parents` is the task's own parents — for the on-success hook, the
  /// leaves the SDK will parent it on.
  fn check_conditions(
      workflow: &str,
      task: &str,
      options: &TaskOptions,
      parents: &[String],
  ) -> Result<()> {
      super::condition::validate(gates(options)).map_err(|reason| {
          Error::InvalidDeclaration(format!(
              "task `{task}` in workflow `{workflow}`: {reason}"
          ))
      })?;
      for (_, set) in gates(options) {
          for parent in set.parent_names() {
              if !parents.iter().any(|declared| declared == parent) {
                  return Err(Error::InvalidDeclaration(format!(
                      "task `{task}` in workflow `{workflow}` has a condition on parent \
                       `{parent}`, which is not one of its parents; a parent condition \
                       reads that parent's output, so the task must run after it"
                  )));
              }
          }
      }
      Ok(())
  }
  ```
  `ConditionSet`에 접근자를 더한다(`declare/condition.rs`):
  ```rust
      /// The parents every parent condition in this set reads.
      pub(crate) fn parent_names(&self) -> impl Iterator<Item = &str> {
          self.conditions().filter_map(Condition::parent_name)
      }
  ```

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare 2>&1 | tail -5
  ```
  기대: `test result: ok.`

- [ ] **Task 1에서 미룬 rustdoc 예제 확인:**
  ```sh
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```
  기대: `test result: ok.`

- [ ] **목 엔진 테스트 하나.** `crates/hatchet-client/tests/worker.rs`에 조건이 등록 요청에 실려 나가는지 보는 테스트를 더한다(기존 테스트의 이름·형태를 먼저 읽고 맞춘다):
  ```rust
  #[tokio::test]
  async fn a_registered_task_sends_its_conditions() {
      let engine = MockEngine::start().await;
      let client = engine.client("dev").await;
      let gated = TaskBuilder::<serde_json::Value, serde_json::Value>::new("gated")
          .wait_for(Condition::on_event("go"))
          .handler(|_ctx, input| async move { Ok(input) });

      let _worker = client
          .worker("worker")
          .register(&gated)
          .build()
          .await
          .expect("the worker registers");

      let requests = engine.requests_to::<CreateWorkflowVersionRequest>("PutWorkflow");
      let conditions = requests[0].tasks[0]
          .conditions
          .as_ref()
          .expect("the registration carries the condition");
      assert_eq!(conditions.user_event_conditions[0].user_event_key, "dev_go");
  }
  ```
  > `MockEngine::start`/`engine.client(..)`/`requests_to`의 정확한 이름과 세팅은 `crates/hatchet-client/tests/worker.rs`의 기존 테스트를 그대로 따른다. 새 헬퍼를 만들지 않는다.

- [ ] 태스크 검사:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
  cargo test --workspace --all-features --locked && \
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked
  ```
  기대: 전부 종료 코드 0.

- [ ] `git add -A`

커밋 메시지(컨트롤러용): `feat(declare): wait_for, skip_if and cancel_if conditions on tasks`

---

### Task 3: `Context` — 건너뛴 부모와 조건을 만족시킨 데이터

**Produces:**
- `Context::was_skipped(&Task)` / `was_skipped_by_name(&str)`.
- `Context::parent_output`·`parent_output_by_name`이 **건너뛴 부모**에 대해 "건너뜀"이라고 말하는 `Error::ParentOutput`을 돌려준다(오늘은 `{"skipped": true}`를 사용자의 타입으로 역직렬화하려다 엉뚱한 serde 메시지를 낸다 — **이 계획이 설계로 막는 함정이다**).
- `Context::trigger_data::<T>(key)` / `trigger_data_keys()`와 새 `Error::TriggerData`.

**Files**
- modify: `crates/hatchet-client/src/context.rs`
- modify: `crates/hatchet-client/src/error.rs`

**Steps**

- [ ] **Task 0의 결론 (d)·(e)를 먼저 읽는다.** 아래 코드는 (e)가 `{"skipped": true}`, (d)가 `triggers[<readable_data_key>] = <이벤트 페이로드>`라고 나온 것을 전제로 한다. 실측이 다르면 **테스트의 페이로드 리터럴과 조회 경로를 실측대로 고친다**(구조는 그대로 쓴다). Go가 읽는 방식(`pkg/worker/context.go:377-384, 395-406`)과 어긋나는 결과가 나왔다면 그 사실을 보고서에 적는다.

- [ ] 실패하는 테스트를 `crates/hatchet-client/src/context.rs`의 첫 `mod tests`(`context_for` 헬퍼가 있는 쪽, `:848` 이하)에 쓴다:
  ```rust
      #[test]
      fn a_skipped_parent_is_reported_as_skipped() {
          let payload = json!({
              "input": {},
              "parents": {
                  "maybe": {"skipped": true},
                  "fetch": {"count": 3},
              },
          })
          .to_string();
          let ctx = context_for(&payload, CancellationToken::new()).unwrap();
          assert!(ctx.was_skipped_by_name("maybe"));
          assert!(!ctx.was_skipped_by_name("fetch"));
          assert!(
              !ctx.was_skipped_by_name("never-heard-of-it"),
              "a task that is not a parent at all was not skipped either"
          );
      }

      /// The trap this API exists to close: `{"skipped": true}` would
      /// otherwise be handed to the caller's `DeserializeOwned` and come back
      /// as a serde message about a missing field.
      #[test]
      fn reading_a_skipped_parents_output_says_it_was_skipped() {
          #[derive(Debug, serde::Deserialize)]
          struct Count {
              #[allow(dead_code)]
              count: u32,
          }

          let payload = json!({"input": {}, "parents": {"maybe": {"skipped": true}}}).to_string();
          let ctx = context_for(&payload, CancellationToken::new()).unwrap();
          let error = ctx.parent_output_by_name::<Count>("maybe").unwrap_err();
          let Error::ParentOutput { task, reason } = &error else {
              panic!("expected ParentOutput: {error:?}");
          };
          assert_eq!(task, "maybe");
          assert!(reason.contains("skipped"), "{reason}");
          assert!(
              !reason.contains("missing field"),
              "the serde message must not be what the caller sees: {reason}"
          );
      }

      /// A parent whose real output happens to look like a skip marker is
      /// indistinguishable, and `()` output is not a skip.
      #[test]
      fn only_a_skipped_true_marker_counts_as_skipped() {
          let payload = json!({
              "input": {},
              "parents": {"a": {"skipped": false}, "b": {"skipped": "yes"}, "c": null},
          })
          .to_string();
          let ctx = context_for(&payload, CancellationToken::new()).unwrap();
          assert!(!ctx.was_skipped_by_name("a"));
          assert!(!ctx.was_skipped_by_name("b"));
          assert!(!ctx.was_skipped_by_name("c"));
      }

      #[test]
      fn trigger_data_is_read_by_the_conditions_readable_key() {
          let payload = json!({
              "input": {},
              "triggers": {
                  "filter_payload": null,
                  "approval.granted": {"ticket": "abc"},
              },
          })
          .to_string();
          let ctx = context_for(&payload, CancellationToken::new()).unwrap();

          #[derive(Debug, PartialEq, serde::Deserialize)]
          struct Ticket {
              ticket: String,
          }
          assert_eq!(
              ctx.trigger_data::<Ticket>("approval.granted").unwrap(),
              Ticket {
                  ticket: "abc".to_string()
              }
          );

          let mut keys = ctx.trigger_data_keys();
          keys.sort_unstable();
          assert_eq!(keys, ["approval.granted", "filter_payload"]);

          let error = ctx.trigger_data::<Ticket>("nope").unwrap_err();
          let Error::TriggerData { key, reason } = &error else {
              panic!("expected TriggerData: {error:?}");
          };
          assert_eq!(key, "nope");
          assert!(reason.contains("no data"), "{reason}");

          let error = ctx.trigger_data::<Ticket>("filter_payload").unwrap_err();
          assert!(matches!(error, Error::TriggerData { .. }), "{error:?}");
      }

      #[test]
      fn a_payload_without_triggers_has_no_trigger_data() {
          let ctx = context_for(r#"{"input":{}}"#, CancellationToken::new()).unwrap();
          assert!(ctx.trigger_data_keys().is_empty());
          let ctx = context_for("", CancellationToken::new()).unwrap();
          assert!(ctx.trigger_data_keys().is_empty());
      }
  ```

- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib context:: 2>&1 | tail -20`.

- [ ] `crates/hatchet-client/src/error.rs`의 `ParentOutput` 바로 뒤에 새 변형을 더한다(`Error`는 `#[non_exhaustive]`이므로 깨는 변경이 아니다):
  ```rust
      /// The data that satisfied a condition was asked for but is not there:
      /// no condition on this task is known by that key, or the data does not
      /// deserialize into the type asked for.
      #[error("trigger data for condition {key:?}: {reason}")]
      TriggerData {
          /// The condition's readable key that was asked for.
          key: String,
          /// Why the lookup failed.
          reason: String,
      },
  ```

- [ ] `crates/hatchet-client/src/context.rs`를 고친다.
  - `ActionPayload`(`:120-132`)에 필드를 더한다:
    ```rust
        /// Data that satisfied this task's conditions, by the condition's
        /// readable key. The engine also puts `filter_payload` here, for a
        /// run started by a filtered event trigger.
        #[serde(deserialize_with = "null_as_default")]
        pub(crate) triggers: Map<String, Value>,
    ```
  - 조회 메서드 블록의 `parent_output_by_name`(`:259-276`)을 고쳐 건너뜀을 먼저 본다:
    ```rust
        pub fn parent_output_by_name<T>(&self, task_name: &str) -> crate::Result<T>
        where
            T: DeserializeOwned,
        {
            let output = self
                .parents()
                .get(task_name)
                .ok_or_else(|| Error::ParentOutput {
                    task: task_name.to_string(),
                    reason: "no output is recorded for this task; check that it is declared as a \
                             parent and has run"
                        .to_string(),
                })?;
            if is_skipped(output) {
                return Err(Error::ParentOutput {
                    task: task_name.to_string(),
                    reason: "the task was skipped, so it produced no output; check \
                             `Context::was_skipped` before reading it"
                        .to_string(),
                });
            }
            serde_json::from_value(output.clone()).map_err(|error| Error::ParentOutput {
                task: task_name.to_string(),
                reason: error.to_string(),
            })
        }
    ```
    그리고 `parent_output`의 `# Errors` 절에 한 문장을 더한다: 건너뛴 부모도 이 오류라는 것.
  - 같은 블록에 새 접근자를 더한다(`step_run_errors` 뒤):
    ```rust
        /// Whether `parent` was skipped by its own
        /// [`skip_if`](crate::TaskBuilder::skip_if) conditions.
        ///
        /// A skipped parent does not fail the workflow and does not hold its
        /// children back — they run, and see this. Reading its output is an
        /// [`Error::ParentOutput`] that says it was skipped.
        ///
        /// ```
        /// # use hatchet_client::{Context, TaskBuilder, TaskError};
        /// # fn example(optional: hatchet_client::Task<(), u32>) {
        /// let report = TaskBuilder::<(), u32>::new("report").handler(move |ctx: Context, _: ()| {
        ///     let optional = optional.clone();
        ///     async move {
        ///         let extra = if ctx.was_skipped(&optional) {
        ///             0
        ///         } else {
        ///             ctx.parent_output(&optional)?
        ///         };
        ///         Ok(extra)
        ///     }
        /// });
        /// # let _ = report;
        /// # }
        /// ```
        pub fn was_skipped<PI, O>(&self, parent: &Task<PI, O>) -> bool {
            self.was_skipped_by_name(parent.name())
        }

        /// Like [`Context::was_skipped`], but by name — for a parent declared
        /// in another crate, where no handle is available to borrow.
        pub fn was_skipped_by_name(&self, task_name: &str) -> bool {
            self.parents().get(task_name).is_some_and(is_skipped)
        }

        /// The data that satisfied one of this task's conditions, by the
        /// condition's readable key.
        ///
        /// A task released by
        /// [`Condition::on_event`](crate::Condition::on_event) reads the
        /// event's payload here, under the event key (or whatever
        /// [`Condition::readable_key`](crate::Condition::readable_key) set).
        /// The engine also files a filtered event trigger's payload here,
        /// under `filter_payload`.
        ///
        /// # Errors
        ///
        /// [`Error::TriggerData`] when nothing is recorded under `key`, or it
        /// does not deserialize into `T`.
        pub fn trigger_data<T>(&self, key: &str) -> crate::Result<T>
        where
            T: DeserializeOwned,
        {
            let data = self
                .inner
                .payload
                .triggers
                .get(key)
                .filter(|value| !value.is_null())
                .ok_or_else(|| Error::TriggerData {
                    key: key.to_string(),
                    reason: format!(
                        "no data is recorded under this key; this task was triggered with {}",
                        listed_keys(&self.inner.payload.triggers)
                    ),
                })?;
            serde_json::from_value(data.clone()).map_err(|error| Error::TriggerData {
                key: key.to_string(),
                reason: error.to_string(),
            })
        }

        /// Every key [`Context::trigger_data`] has something under, in no
        /// particular order.
        pub fn trigger_data_keys(&self) -> Vec<&str> {
            self.inner
                .payload
                .triggers
                .keys()
                .map(String::as_str)
                .collect()
        }
    ```
  - 파일 아래쪽(`null_as_default` 근처)에 헬퍼를 둔다:
    ```rust
    /// Whether a parent's recorded value is the engine's "this task was
    /// skipped" marker rather than an output: a JSON object with
    /// `"skipped": true`. This is how the official Go
    /// (`pkg/worker/context.go:395-406`) and Python
    /// (`context/context.py:298-304`) SDKs read it. A task whose own output
    /// is `{"skipped": true}` is indistinguishable from a skipped one.
    fn is_skipped(value: &Value) -> bool {
        value.get("skipped") == Some(&Value::Bool(true))
    }

    /// The keys of a map, for an error message.
    fn listed_keys(map: &Map<String, Value>) -> String {
        if map.is_empty() {
            return "no trigger data at all".to_string();
        }
        let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
        keys.sort_unstable();
        keys.iter()
            .map(|key| format!("{key:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    }
    ```
    `use` 목록에 `super::task::Task`(이미 있다면 그대로)와 `serde_json::Map`(이미 있다)를 확인한다.

- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib context:: 2>&1 | tail -5` → `test result: ok.`

- [ ] 태스크 검사:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
  cargo test --workspace --all-features --locked && \
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked
  ```
  기대: 전부 종료 코드 0.

- [ ] `git add -A`

커밋 메시지(컨트롤러용): `feat(context): skipped parents and the data that satisfied a condition`

---

### Task 4: `WorkflowResult`가 건너뛴 작업을 구분한다

**Produces:**
- `WorkflowResult::was_skipped(&Task)` / `was_skipped_by_name(&str)`.
- 건너뛴 작업에 `output`을 부르면 `Error::RunOutput`의 `reason`이 "건너뜀"이라고 말한다(오늘은 `"recorded no output"` 또는 serde 오류다).
- (Task 0 결론 (e)가 "엔진이 건너뛴 작업의 `StepRunResult.error`를 채운다"로 나온 경우에만) `succeeded()`가 그것을 실패로 세지 않게 고친다.

**왜:** `skip_if`가 생기는 순간 `WorkflowResult`에 "실행되지 않은 작업"이라는 새 상태가 생긴다. 구분할 길이 없으면 호출자는 "출력이 없다"는 오류만 보고 무엇이 잘못됐는지 알 수 없다.

**Files**
- modify: `crates/hatchet-client/src/runs/mod.rs`

**Steps**

- [ ] **Task 0의 결론 (e)를 먼저 읽는다.** 건너뛴 작업의 `StepRunResult`가 실측에서 어떤 모양이었는지에 따라 아래 판정 함수가 달라진다. 세 가지 가능성과 대응:
  1. `output: Some("{\"skipped\":true}")`, `error: None` → 아래 코드 그대로.
  2. 결과 목록에 **아예 없다** → `was_skipped`는 언제나 `false`가 되어 쓸모가 없다. 그 경우 `was_skipped*`를 만들지 말고, 대신 `output`의 "no output" 메시지에 "건너뛰었을 수도 있다"는 한 문장을 더하고 **이 태스크를 거기서 끝낸다**(계획과 달라진 점을 보고한다).
  3. `error: Some(..)` → **`succeeded()`가 건너뜀을 실패로 보고 있다는 뜻이므로 그것부터 고친다**(가장 중요한 발견이 된다). 건너뛴 결과를 `errors`에서 빼고, 그 사실을 보고서와 Sacho 조각에 적는다.

- [ ] (가능성 1일 때) 실패하는 테스트를 `crates/hatchet-client/src/runs/mod.rs`의 `mod tests`에 쓴다. 기존 테스트가 `WorkflowRunEvent`를 어떻게 만드는지 먼저 읽고 그 헬퍼를 쓴다:
  ```rust
      #[test]
      fn a_skipped_task_is_reported_as_skipped_rather_than_as_a_missing_output() {
          let event = WorkflowRunEvent {
              workflow_run_id: "run-1".to_string(),
              event_type: WorkflowRunEventType::WorkflowRunEventTypeFinished as i32,
              event_timestamp: None,
              results: vec![
                  StepRunResult {
                      task_name: "fetch".to_string(),
                      output: Some(r#"{"pr":"ok"}"#.to_string()),
                      ..Default::default()
                  },
                  StepRunResult {
                      task_name: "maybe".to_string(),
                      output: Some(r#"{"skipped":true}"#.to_string()),
                      ..Default::default()
                  },
              ],
          };
          let result = WorkflowResult {
              run_id: event.workflow_run_id.clone(),
              results: event.results.clone(),
          };

          assert!(result.was_skipped_by_name("maybe"));
          assert!(!result.was_skipped_by_name("fetch"));
          assert!(!result.was_skipped_by_name("never-ran"));

          let error = result.output_by_name::<Out>("maybe").unwrap_err();
          let Error::RunOutput { reason, .. } = &error else {
              panic!("expected RunOutput: {error:?}");
          };
          assert!(reason.contains("skipped"), "{reason}");

          // A skipped task is not a failed one.
          assert!(succeeded(&event).is_ok());
      }
  ```

- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib runs:: 2>&1 | tail -20`.

- [ ] 구현한다. `WorkflowResult`의 `impl`(`:443-478`)에:
  ```rust
      /// Whether `task` was skipped by its
      /// [`skip_if`](crate::TaskBuilder::skip_if) conditions rather than run.
      ///
      /// A skipped task does not fail the run; it simply produced nothing, so
      /// [`output`](WorkflowResult::output) for it is an
      /// [`Error::RunOutput`] that says it was skipped.
      pub fn was_skipped<PI, O>(&self, task: &Task<PI, O>) -> bool {
          self.was_skipped_by_name(task.name())
      }

      /// Like [`WorkflowResult::was_skipped`], but by name.
      pub fn was_skipped_by_name(&self, name: &str) -> bool {
          named(&self.results, name).is_some_and(was_skipped)
      }
  ```
  그리고 `decode`(`:556-568`) 앞에 판정을 넣는다:
  ```rust
  /// Whether one result records a task the engine skipped rather than ran:
  /// its output is the engine's `{"skipped": true}` marker, the same marker a
  /// child sees in its `parents` map.
  fn was_skipped(result: &StepRunResult) -> bool {
      result.output.as_deref().is_some_and(|output| {
          serde_json::from_str::<serde_json::Value>(output)
              .ok()
              .and_then(|value| value.get("skipped").cloned())
              == Some(serde_json::Value::Bool(true))
      })
  }
  ```
  `decode`의 머리에:
  ```rust
      if was_skipped(result) {
          return Err(Error::RunOutput {
              run_id: run_id.to_string(),
              reason: format!(
                  "task {:?} was skipped, so it produced no output",
                  result.task_name
              ),
          });
      }
  ```
  `output_of`(`:539-554`)도 같은 `decode`를 지나므로 단독 작업에서도 같은 메시지가 나온다.

- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib runs:: 2>&1 | tail -5`.

- [ ] 태스크 검사(Task 3과 같은 네 줄) + `git add -A`.

커밋 메시지(컨트롤러용): `feat(runs): tell a skipped task apart from one with no output`

---

### Task 5: 통합 테스트 — 합격 기준 5 전부 (**Docker 필요**)

**Produces:** `crates/hatchet-integration-tests/tests/engine/conditions.rs`의 여섯 테스트가 **v0.107.0과 v0.80.0 양쪽에서** 통과한다(Task 0 결론 (a)가 게이트를 요구하면 v0.80.0에서는 Task 6의 게이트 테스트가 그 자리를 대신한다).

**설계 원칙(비결정성 대책):**
- "시작했다"는 언제나 **핸들러가 mpsc로 보내는 값**으로 판정한다. 벽시계로 "몇 초 안에 시작했겠지"를 가정하지 않는다.
- "아직 시작하지 않았다"(부정 증명)에는 **같은 시간 창에서 이미 발동한 대조군**을 반드시 둔다 — 조건 없는 형제 작업 `ping`. `ping`의 도착은 "워커가 살아 있고 실행이 흐르고 있다"는 증거이므로, 그 뒤의 침묵은 조건 때문이다.
- 하한은 넉넉하게(5초 sleep → `>= 4s`), 상한은 `harness::within_for`로 넉넉하게(≥30초).
- 테스트마다 `Client` 하나, 소문자 고유 네임스페이스 하나, 고유 워커 이름 하나.
- **이벤트 키는 네임스페이스를 타고 간다.** `client.events().push("go", ..)`와 `Condition::on_event("go")`는 같은 클라이언트에서 왔으므로 같은 키가 된다 — 원시 문자열을 쓰지 않는다.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/conditions.rs`
- modify: `crates/hatchet-integration-tests/tests/engine.rs`(모듈 선언)

**Steps**

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(알파벳 순서):
  ```rust
  #[path = "engine/conditions.rs"]
  mod conditions;
  ```

- [ ] 파일 머리와 공통 부분:
  ```rust
  //! What the engine does with `wait_for`, `skip_if` and `cancel_if`
  //! (acceptance criterion 5).

  use std::time::{Duration, Instant};

  use hatchet_client::{
      Condition, Context, Error, PushOpts, RunOpts, TaskBuilder, TaskError, Workflow, any_of,
  };
  use serde::{Deserialize, Serialize};
  use serde_json::json;
  use tokio::sync::mpsc;

  use crate::harness;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Job {
      key: String,
  }

  #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
  struct Done {
      ok: bool,
  }

  /// How long a "this must NOT have started yet" window is. Long enough that
  /// a task the engine meant to run would have arrived (the control task
  /// arrives in well under a second), short enough to keep the suite quick.
  const SILENCE: Duration = Duration::from_secs(8);

  /// A task that reports its own name the moment it runs, so the test can
  /// tell what started and in which order.
  fn reporter(
      name: &'static str,
      reports: mpsc::UnboundedSender<&'static str>,
  ) -> TaskBuilder<Job, Done> {
      let _ = &reports;
      TaskBuilder::<Job, Done>::new(name)
  }
  ```
  > `reporter`는 핸들러를 붙이는 자리가 테스트마다 달라 공통화가 어렵다. **헬퍼를 억지로 만들지 말고**, 각 테스트에서 `TaskBuilder::<Job, Done>::new("ping").handler(move |_ctx, _| { let reports = reports.clone(); async move { let _ = reports.send("ping"); Ok(Done { ok: true }) } })` 꼴을 그대로 쓴다. 위 `reporter` 뼈대는 지우고 시작한다.

- [ ] **테스트 1 — sleep이 작업을 미룬다.**
  ```rust
  /// Criterion 5a: a `wait_for` sleep condition holds its task back for the
  /// duration, while an unconditioned sibling runs at once.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_wait_for_sleep_holds_a_task_back() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("wait-for-sleep");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel();
      let ping = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("ping").handler(move |_ctx, _input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send("ping");
                  Ok(Done { ok: true })
              }
          })
      };
      let slept = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("slept")
              .wait_for(Condition::sleep(Duration::from_secs(5)))
              .handler(move |_ctx, _input: Job| {
                  let reports = reports.clone();
                  async move {
                      let _ = reports.send("slept");
                      Ok(Done { ok: true })
                  }
              })
      };
      let workflow = Workflow::new("sleeping").task(&ping).task(&slept);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers with the engine");
      let running = harness::spawn(worker);

      let began = Instant::now();
      let result = harness::within_for(
          "running the workflow",
          Duration::from_secs(90),
          workflow.run(
              &client,
              &Job {
                  key: "k".to_string(),
              },
              RunOpts::default(),
          ),
      )
      .await;
      running.stop().await;
      let result = result.expect("the workflow finishes");

      let first = arrivals.try_recv().expect("the unconditioned task ran");
      let second = arrivals.try_recv().expect("the sleeping task ran too");
      assert_eq!(
          [first, second],
          ["ping", "slept"],
          "the unconditioned task runs first"
      );
      assert!(
          began.elapsed() >= Duration::from_secs(4),
          "the run cannot have finished before the 5s sleep: {:?}",
          began.elapsed()
      );
      assert_eq!(result.output(&slept).unwrap(), Done { ok: true });
  }
  ```
  > `workflow.run(..)`이 끝난 뒤에야 `try_recv`를 부르므로 경쟁이 없다(실행이 끝났다면 두 작업 다 끝났다).

- [ ] **테스트 2 — 이벤트가 작업을 풀고, 그 페이로드를 읽을 수 있다.**
  ```rust
  /// Criterion 5b, plus the data the released task can read.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_wait_for_event_holds_a_task_until_the_event_arrives() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("wait-for-event");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel();
      let ping = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("ping").handler(move |_ctx, _input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send(("ping".to_string(), String::new()));
                  Ok(Done { ok: true })
              }
          })
      };
      let released = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("released")
              .wait_for(Condition::on_event("go"))
              .handler(move |ctx: Context, _input: Job| {
                  let reports = reports.clone();
                  async move {
                      // Recorded by Task 0: the event's payload arrives under
                      // the condition's readable key.
                      let ticket: String = ctx
                          .trigger_data::<serde_json::Value>("go")
                          .map(|data| data.to_string())
                          .unwrap_or_else(|error| format!("ERROR {error}"));
                      let _ = reports.send(("released".to_string(), ticket));
                      Ok(Done { ok: true })
                  }
              })
      };
      let workflow = Workflow::new("waiting").task(&ping).task(&released);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers with the engine");
      let running = harness::spawn(worker);

      let handle = harness::within(
          "triggering the run",
          workflow.run_no_wait(
              &client,
              &Job {
                  key: "k".to_string(),
              },
              RunOpts::default(),
          ),
      )
      .await
      .expect("the run is triggered");

      let (first, _) = harness::within("the unconditioned task running", arrivals.recv())
          .await
          .expect("the unconditioned task ran");
      assert_eq!(first, "ping");
      assert!(
          tokio::time::timeout(SILENCE, arrivals.recv()).await.is_err(),
          "the event-gated task must not run before its event; the control task already did"
      );

      client
          .events()
          .push("go", &json!({"ticket": "abc"}), PushOpts::default())
          .await
          .expect("the event is pushed");

      let (second, data) = harness::within_for(
          "the event-gated task running",
          Duration::from_secs(60),
          arrivals.recv(),
      )
      .await
      .expect("the event released the task");
      let result = harness::within_for(
          "the run finishing",
          Duration::from_secs(60),
          handle.result(),
      )
      .await;
      running.stop().await;

      assert_eq!(second, "released");
      assert!(
          data.contains("abc"),
          "the event payload reaches the released task through `trigger_data`: {data}"
      );
      result.expect("the run finishes");
  }
  ```
  > `trigger_data`의 키와 모양은 **Task 0 결론 (d)대로** 고친다. 결론이 "페이로드가 오지 않는다"였다면 이 테스트에서 `data` 단언을 빼고, 대신 `ctx.trigger_data_keys()`가 실제로 무엇을 담는지 단언한 뒤 그 사실을 Task 7의 rustdoc에 적는다(없는 기능을 문서에 적지 않는다).

- [ ] **테스트 3 — `any_of`는 먼저 오는 쪽으로 풀린다.**
  ```rust
  /// Criterion 5e: an or-group is satisfied by whichever member comes first,
  /// so a ten-minute sleep beside an event does not mean a ten-minute wait.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn an_or_group_is_released_by_whichever_condition_comes_first() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("any-of");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel();
      let either = TaskBuilder::<Job, Done>::new("either")
          .wait_for(any_of([
              Condition::sleep(Duration::from_secs(600)),
              Condition::on_event("go"),
          ]))
          .handler(move |_ctx, _input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send("either");
                  Ok(Done { ok: true })
              }
          });
      let workflow = Workflow::new("racing").task(&either);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(2)
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers with the engine");
      let running = harness::spawn(worker);

      let handle = harness::within(
          "triggering the run",
          workflow.run_no_wait(
              &client,
              &Job {
                  key: "k".to_string(),
              },
              RunOpts::default(),
          ),
      )
      .await
      .expect("the run is triggered");
      assert!(
          tokio::time::timeout(SILENCE, arrivals.recv()).await.is_err(),
          "neither condition is satisfied yet"
      );

      let began = Instant::now();
      client
          .events()
          .push("go", &json!({}), PushOpts::default())
          .await
          .expect("the event is pushed");
      let arrived = harness::within_for(
          "the or-gated task running",
          Duration::from_secs(60),
          arrivals.recv(),
      )
      .await;
      let result = harness::within_for(
          "the run finishing",
          Duration::from_secs(60),
          handle.result(),
      )
      .await;
      running.stop().await;

      assert_eq!(arrived, Some("either"));
      assert!(
          began.elapsed() < Duration::from_secs(300),
          "the task did not wait out the 600s sleep: {:?}",
          began.elapsed()
      );
      result.expect("the run finishes");
  }
  ```

- [ ] **테스트 4 — `skip_if`로 건너뛴 부모.**
  ```rust
  /// Criterion 5c: a task skipped by a parent condition does not fail the
  /// run, its child still runs, and the child sees the skip.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_skipped_task_is_visible_to_its_child_and_does_not_fail_the_run() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("skip-if");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel();
      let start = TaskBuilder::<Job, Done>::new("start")
          .handler(|_ctx, _input: Job| async move { Ok(Done { ok: true }) });
      let maybe = TaskBuilder::<Job, Done>::new("maybe")
          .skip_if(Condition::parent(&start).expression("output.ok == true"))
          .handler(|_ctx, _input: Job| async move { Ok(Done { ok: false }) })
          .parent(&start);
      let child = {
          let maybe = maybe.clone();
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("child")
              .handler(move |ctx: Context, _input: Job| {
                  let maybe = maybe.clone();
                  let reports = reports.clone();
                  async move {
                      let skipped = ctx.was_skipped(&maybe);
                      let read = ctx.parent_output::<Job, Done>(&maybe).err().map(|error| {
                          match error {
                              Error::ParentOutput { reason, .. } => reason,
                              other => format!("unexpected error: {other}"),
                          }
                      });
                      let _ = reports.send((skipped, read));
                      Ok(Done { ok: true })
                  }
              })
              .parent(&maybe)
      };
      let workflow = Workflow::new("skipping")
          .task(&start)
          .task(&maybe)
          .task(&child);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers with the engine");
      let running = harness::spawn(worker);

      let result = harness::within_for(
          "running the workflow",
          Duration::from_secs(90),
          workflow.run(
              &client,
              &Job {
                  key: "k".to_string(),
              },
              RunOpts::default(),
          ),
      )
      .await;
      running.stop().await;
      let result = result.expect("a skipped task does not fail the run");

      let (skipped, read) = arrivals.try_recv().expect("the child of the skipped task ran");
      assert!(skipped, "`Context::was_skipped` sees the skipped parent");
      let reason = read.expect("reading a skipped parent's output is an error");
      assert!(
          reason.contains("skipped"),
          "the error says the parent was skipped rather than giving a serde message: {reason}"
      );
      assert!(
          result.was_skipped(&maybe),
          "the run result tells the skipped task apart: {result:?}"
      );
      assert_eq!(result.output(&child).unwrap(), Done { ok: true });
  }
  ```
  > `result.was_skipped(&maybe)` 단언은 **Task 0 결론 (e)가 가능성 1일 때만** 산다. 가능성 2(결과 목록에 없음)라면 이 두 줄을 빼고, 대신 `result.output(&maybe)`가 "출력 없음" 오류라는 것만 단언한다.

- [ ] **테스트 5 — 이월 해소: 건너뛴 잎과 `on_success`.**
  ```rust
  /// Carry-over from P1: `on_success` is an ordinary task parented on every
  /// leaf. What happens when a leaf is skipped? Whatever Task 0 observed,
  /// this test pins it so a future engine version cannot change it quietly.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_skipped_leaf_and_the_on_success_task() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("skipped-leaf");
      let client = engine.client(&namespace);

      let (reports, mut arrivals) = mpsc::unbounded_channel();
      let start = TaskBuilder::<Job, Done>::new("start")
          .handler(|_ctx, _input: Job| async move { Ok(Done { ok: true }) });
      // A leaf: nothing depends on it, and it is skipped.
      let leaf = TaskBuilder::<Job, Done>::new("leaf")
          .skip_if(Condition::parent(&start).expression("output.ok == true"))
          .handler(|_ctx, _input: Job| async move { Ok(Done { ok: false }) })
          .parent(&start);
      let announce = {
          let reports = reports.clone();
          TaskBuilder::<Job, Done>::new("announce").handler(move |_ctx, _input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send("announce");
                  Ok(Done { ok: true })
              }
          })
      };
      let workflow = Workflow::new("finishing")
          .task(&start)
          .task(&leaf)
          .on_success(&announce);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers with the engine");
      let running = harness::spawn(worker);

      let result = harness::within_for(
          "running the workflow",
          Duration::from_secs(90),
          workflow.run(
              &client,
              &Job {
                  key: "k".to_string(),
              },
              RunOpts::default(),
          ),
      )
      .await;
      running.stop().await;

      // FILL IN from the Task 0 finding (f):
      //  - if a skipped leaf releases the on-success task, assert
      //    `arrivals.try_recv() == Ok("announce")` and that the run finished;
      //  - if it does not, assert the run timed out (`result.is_err()`) and
      //    that nothing arrived, and say so in the rustdoc for
      //    `Workflow::on_success` and in the README.
      let _ = (result, arrivals.try_recv());
      unimplemented!("assert what Task 0 observed");
  }
  ```
  > **이 테스트는 실측 없이 완성할 수 없다.** Task 0 결론 (f)를 보고 한쪽으로 확정한 뒤 `unimplemented!`를 지운다. 두 결과 다 정당한 관찰이고, 어느 쪽이든 Task 7이 문서에 적는다.

- [ ] **테스트 6 — `cancel_if`.**
  ```rust
  /// Criterion 5d: a `cancel_if` event fires the running handler's
  /// cancellation signal.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_cancel_if_event_cancels_a_running_task() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("cancel-if");
      let client = engine.client(&namespace);

      let (reports, mut notices) = mpsc::unbounded_channel();
      let slow = TaskBuilder::<Job, Done>::new("slow")
          .cancel_if(Condition::on_event("stop"))
          .handler(move |ctx: Context, _input: Job| {
              let reports = reports.clone();
              async move {
                  let _ = reports.send("started");
                  tokio::select! {
                      () = ctx.cancelled() => {
                          let _ = reports.send("cancelled");
                          Err(TaskError::non_retryable("cancelled by a condition"))
                      }
                      () = tokio::time::sleep(Duration::from_secs(45)) => {
                          let _ = reports.send("finished");
                          Ok(Done { ok: true })
                      }
                  }
              }
          });
      let workflow = Workflow::new("cancelling").task(&slow);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(2)
              .register(&workflow)
              .build(),
      )
      .await
      .expect("the worker registers with the engine");
      let running = harness::spawn(worker);

      let handle = harness::within(
          "triggering the run",
          workflow.run_no_wait(
              &client,
              &Job {
                  key: "k".to_string(),
              },
              RunOpts::default(),
          ),
      )
      .await
      .expect("the run is triggered");
      assert_eq!(
          harness::within("the task starting", notices.recv()).await,
          Some("started")
      );

      client
          .events()
          .push("stop", &json!({}), PushOpts::default())
          .await
          .expect("the event is pushed");
      let reaction = harness::within_for(
          "the handler noticing the cancellation",
          Duration::from_secs(60),
          notices.recv(),
      )
      .await;
      let result = harness::within_for(
          "the run ending",
          Duration::from_secs(60),
          handle.result(),
      )
      .await;
      running.stop().await;

      assert_eq!(
          reaction,
          Some("cancelled"),
          "the handler's cancellation signal fires, rather than the task running to completion"
      );
      // FILL IN from the Task 0 finding (Probe E): what the awaiting client
      // gets. P1 observed an engine-side cancellation arriving as
      // `Error::RunFailed { message: "" }`.
      assert!(result.is_err(), "the cancelled run does not succeed: {result:?}");
  }
  ```

- [ ] **v0.107.0에서 먼저 돌린다.** 백그라운드로:
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored conditions:: --test-threads=4 --nocapture
  ```
  기대: 6개 통과. 실패하면 **테스트를 느슨하게 만들지 말고** 원인을 본다(SDK 버그일 수 있다 — 그러면 SDK를 고친다).

- [ ] **v0.80.0에서 돌린다.**
  ```sh
  HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored conditions:: --test-threads=4 --nocapture
  ```
  기대: 6개 통과. **하나라도 실패하면 Task 6으로 간다**(게이트). 통과하면 Task 6은 "필요 없음"으로 닫는다.

- [ ] 남은 컨테이너가 없는지 본다:
  ```sh
  docker ps -a --filter label=hatchet-rs-it
  ```
  기대: 헤더만.

- [ ] 태스크 검사 + `git add -A`.

커밋 메시지(컨트롤러용): `test(integration): wait_for, skip_if and cancel_if against a real engine`

---

### Task 6: (Task 0·5가 요구할 때만) 버전 게이트

**언제 하는가:** Task 0의 Probe A가 v0.80.0에서 **REJECTED**를 냈거나, Task 5가 v0.80.0에서 실패했을 때만. 둘 다 아니면 **이 태스크를 건너뛰고** 그 사실을 보고서와 밀레스톤 문서에 적는다("조건은 v0.80.0에서도 동작한다 — 게이트 없음, 두 버전에서 통합 테스트로 확인").

**Produces:** 기능별 최소 엔진 버전과, v0.80.0에서 **게이트 동작 자체**를 검증하는 테스트 하나(공통 규칙: 게이트 테스트가 없는 버전 전용 기능은 합격이 아니다).

**Files**
- modify: `crates/hatchet-client/src/version.rs`
- modify: `crates/hatchet-client/src/worker/mod.rs`(등록 시점에 검사)
- modify: `crates/hatchet-integration-tests/tests/engine/conditions.rs`

**Steps**

- [ ] `crates/hatchet-client/src/version.rs`를 읽고 `MIN_ENGINE_VERSION`과 버전 비교 함수의 모양을 확인한다. 그 옆에:
  ```rust
  /// The oldest engine that honours `CreateTaskOpts.conditions`. Recorded
  /// from a real engine in P2 Task 0: v0.80.0 answered `PutWorkflow` with
  /// <그대로 옮긴 상태 코드와 메시지>.
  pub const MIN_ENGINE_VERSION_FOR_CONDITIONS: &str = "vX.Y.Z";
  ```
- [ ] 워커가 등록할 때, 선언에 조건이 있고 엔진이 그보다 낮으면 **명확한 오류**로 막는다(조용히 무시하지 않는다 — 조용한 무시는 "조건이 걸린 줄 알았는데 안 걸린" 최악의 결과를 낳는다). 오류는 `Error::UnsupportedEngine`을 재사용하거나, 기능 이름을 담을 수 있게 새 변형을 만든다. 메시지는 어떤 작업의 어떤 게이트가 문제인지 말해야 한다.
- [ ] v0.80.0에서 돌 게이트 테스트를 `conditions.rs`에 더한다:
  ```rust
  /// The gate itself: on an engine too old for conditions, registering a
  /// conditioned task fails with a message that says so, rather than
  /// registering a task whose conditions the engine ignores.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn an_engine_without_conditions_refuses_a_conditioned_task() {
      let engine = harness::engine().await;
      if engine.version() >= "v0.107.0" {
          // FILL IN: use the same version comparison the SDK uses, not string
          // ordering.
          return;
      }
      // … register a conditioned task, assert the error names the feature.
  }
  ```
  그리고 **조건이 걸린 여섯 테스트는 낮은 버전에서 건너뛴다**(같은 버전 검사로 일찍 `return`). 건너뛰는 이유를 `eprintln!`으로 한 줄 남긴다.
- [ ] 두 버전에서 `conditions::`를 다시 돌린다. 기대: v0.107.0에서 6개 통과 + 게이트 테스트가 건너뛰기, v0.80.0에서 게이트 테스트 통과 + 나머지 건너뛰기.
- [ ] 태스크 검사 + `git add -A`.

커밋 메시지(컨트롤러용): `feat(version): gate conditions on the engine versions that honour them`

---

### Task 7: 문서, 예제, Sacho, 이월 정리

**Files**
- modify: `README.md`, `AGENTS.md`
- modify: `crates/hatchet-client/README.md`(영향 있을 때만 — 먼저 읽고 판단한다)
- create: `crates/hatchet-client/examples/conditions.rs`
- modify: `crates/hatchet-client/examples/README.md`
- modify: `docs/plans/carryover.md`
- modify: `docs/2026-09-22-hatchet-rs-post-mvp.md`
- create: `changes.d/hatchet-client/*.md`

**Steps**

- [ ] **README "Supported scope" 표**(`:165-171`):
  - "Declaration and registration" 행에 더한다: `conditions on a task — `wait_for`, `skip_if`, `cancel_if` — over a sleep, a user event or a parent's output, ANDed by default and ORed with `any_of``.
  - "Task context" 행에 더한다: `was_skipped`, `trigger_data`.
- [ ] **README "Not yet supported / roadmap"**(`:173-196`)에서 `- Conditions: \`wait_for\`, \`skip_if\`, \`cancel_if\`.` 줄을 **지운다**. 다른 줄은 건드리지 않는다.
- [ ] **README "Differences from the official Go SDK" → "Intentional design differences"**: 첫 줄의 "Four, recorded in [`AGENTS.md`](AGENTS.md):"를 **"Six"**로 고치고 두 항목을 더한다:
  ```md
  5. **`cancel_if` exists, because Python has it and Go does not.** The
     engine's `Action` enum has `CANCEL` and the Go SDK's internal task
     declaration carries a `CancelIf` field, but the v1 Go SDK exposes no
     option to set it — only `WithWaitFor` and `WithSkipIf`. The official
     Python SDK exposes all three, and so does this SDK.
  6. **Event keys in conditions carry the namespace.** The official Go SDK
     sends a condition's event key unprefixed; the Python SDK applies the
     namespace, and so does this SDK — because `EventsClient::push` also
     applies it, and without the same treatment a namespaced client could
     never satisfy its own condition. A key that already starts with the
     namespace is left alone, so another namespace's events can still be
     waited on by their full key.
  ```
  **`AGENTS.md`의 "Intentional differences from the Go SDK" 목록에도 같은 두 항목을 요약해 더한다**(README가 그 문서를 가리키므로 둘이 어긋나면 안 된다).
- [ ] **README "Other user-visible behavioural differences" 또는 "Known limitations"**(`:233-297`)에 Task 0이 밝힌 사실 중 사용자가 알아야 할 것을 적는다. 최소한 이 둘:
  - `sleep_for`의 형식(밀리초 또는 초)과, 그 형식이 잘라 내는 정밀도가 있다면 그것.
  - `cancel_if`로 취소된 실행을 기다리던 쪽이 받는 값(Task 0 Probe E의 관찰 그대로). 실패와 구분되지 않는다면 그렇게 적고, `carryover.md`의 "취소된 실행이 `Error::RunFailed`로 온다" 항목과 연결한다.
  - (Task 0 결론 (f)가 "건너뛴 잎이 `on_success`를 풀어 주지 않는다"였다면) **그 사실을 여기와 `Workflow::on_success`의 rustdoc에 적는다.**
- [ ] `crates/hatchet-client/README.md`를 읽고, 위 세 가지 중 그 파일에도 있는 내용만 같은 식으로 고친다. **quick start 절은 `examples/standalone_task.rs`와 바이트 단위로 묶여 있으므로**(xtask 테스트 `xtask/src/package_files.rs:92-125`) 그 예제를 고치지 않는 한 손대지 않는다.
- [ ] **예제를 하나 만든다.** `crates/hatchet-client/examples/conditions.rs` — 기존 예제(`event_trigger.rs`가 가장 가깝다)의 머리말·`main`·워커 기동 형태를 그대로 따른다. 내용:
  ```rust
  //! A workflow whose tasks are gated by conditions: one waits for an
  //! approval event (or gives up waiting after a minute), and one is skipped
  //! when the review came back clean.
  //!
  //! Run a worker with `cargo run --example conditions`, then push the
  //! approval with the `event_trigger` example or the dashboard.
  ```
  뼈대:
  ```rust
      let review = TaskBuilder::<Change, Review>::new("review")
          .handler(|_ctx, change: Change| async move {
              Ok(Review {
                  findings: change.files,
              })
          });

      // Waits for an approval event, but does not wait forever.
      let publish = TaskBuilder::<Change, ()>::new("publish")
          .wait_for(any_of([
              Condition::on_event("review.approved"),
              Condition::sleep(Duration::from_secs(60)),
          ]))
          // Nothing to publish if the review found nothing.
          .skip_if(Condition::parent(&review).expression("output.findings == 0"))
          .handler(|_ctx, _change: Change| async move {
              println!("publishing");
              Ok(())
          })
          .parent(&review);

      // Runs whether or not `publish` was skipped, and says which it was.
      let record = {
          let publish = publish.clone();
          TaskBuilder::<Change, ()>::new("record")
              .handler(move |ctx: Context, _change: Change| {
                  let publish = publish.clone();
                  async move {
                      if ctx.was_skipped(&publish) {
                          println!("nothing to publish");
                      }
                      Ok(())
                  }
              })
              .parent(&publish)
      };

      let workflow = Workflow::new("conditions-example")
          .task(&review)
          .task(&publish)
          .task(&record);
  ```
  확인:
  ```sh
  cargo build -p hatchet-client --examples --locked
  ```
  기대: `Finished`.
- [ ] `crates/hatchet-client/examples/README.md`에 새 예제를 한 줄로 더한다(기존 항목들의 형식을 그대로 따른다).
- [ ] **rustdoc 예제를 확인한다.** `Condition`·`any_of`·`TaskBuilder::wait_for`·`Context::was_skipped`에 이미 예제가 있다(Task 1–3). `skip_if`·`cancel_if`·`trigger_data`·`WorkflowResult::was_skipped`에는 아직 없다면 **각각 컴파일되는 예제를 하나씩 둔다.** 확인:
  ```sh
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```
  기대: `test result: ok.`
- [ ] **`docs/plans/carryover.md`의 `## MVP 이후`에서 P2가 해소한 항목을 지운다:**
  - "**`on_failure` 훅에 조건을 거는 것을 거부한다**" (Task 2)
  - "**`on_success`와 건너뛴 잎 작업**" (Task 0 + Task 5)
  나머지 항목은 **그대로 둔다**. Task 0에서 새로 생긴 미해결 관찰이 있으면 `## MVP 이후`에 **새 항목으로 추가**한다. 후보:
  - `consider_events_since`를 안 보낼 때 엔진이 "언제부터"를 기준으로 삼는지(밀레스톤의 두 번째 위험 항목 — Task 0이 답하지 못했다면 남긴다).
  - `or_group_id`가 UUID여야 하는지(Task 0 결론 (i)가 "아무 문자열이나 된다"였다면 "나중에 결정적 id로 바꿀 수 있다"는 메모로).
  - 부모가 아닌 작업을 가리키는 부모 조건을 엔진이 받는다면(결론 (h)), 우리 검증이 엔진보다 엄격하다는 사실과 완화 여부.
- [ ] **밀레스톤 문서를 갱신한다.** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 P2 절 제목을 P1과 같은 형식으로 바꾸고(`— **완료 (YYYY-MM-DD)**`), 바로 아래에 P1과 같은 꼴의 인용 문단을 넣어 **계획과 달라진 점**을 적는다(최소한: `sleep_for` 형식, 부모 조건의 기본 readable key, `cancel_if`가 Python 전용, 이벤트 키 네임스페이스, 게이트 필요 여부). `:6`의 상태 줄에도 "**P2 완료**"를 더한다.
- [ ] **Sacho 조각 세 개:**
  ```sh
  sacho add --section hatchet-client task-conditions
  sacho add --section hatchet-client skipped-parents
  sacho add --section hatchet-client trigger-data
  ```
  각 파일에 사용자용 산문을 한 개의 최상위 목록으로 쓴다.
  - `task-conditions`: 세 게이트, `Condition`의 세 구성자, `any_of`의 OR·기본 AND, 이벤트 키가 네임스페이스를 탄다는 것, `cancel_if`가 Go에 없다는 것, (게이트가 생겼다면) 최소 엔진 버전.
  - `skipped-parents`: `Context::was_skipped`, 건너뛴 부모의 출력을 읽으면 나는 오류, `WorkflowResult::was_skipped`. **깨는 변경 아님**(새 API + 오류 메시지가 나아진 것). 단, Task 4가 `succeeded()`를 고쳤다면(가능성 3) 그것은 **동작 변경**이므로 조각에 분명히 적는다.
  - `trigger_data`: `Context::trigger_data`/`trigger_data_keys`와 새 `Error::TriggerData`.
  그다음:
  ```sh
  sacho fmt && sacho check
  ```
  `sacho fmt`가 stale region이라고 하면 먼저 `sacho sync --force`. 기대: `sacho check`가 종료 코드 0.
- [ ] 전체 검사 + 릴리스 준비 확인:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
  cargo test --workspace --all-features --locked && \
  cargo build -p hatchet-client --examples --locked && \
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked && \
  cargo publish --dry-run --workspace --locked
  ```
  기대: 전부 종료 코드 0.
- [ ] `git add -A`

커밋 메시지(컨트롤러용): `docs: P2 conditions in the README, examples and changelog`

---

## P2 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** `wait_for(Condition::sleep(30s))` → `conditions.sleep_conditions[0]`의 `base.action == QUEUE`, `readable_data_key == "sleep:<형식>"`, `or_group_id`가 UUID, `sleep_for`가 Task 0이 고른 형식 — `declare::workflow` 단위 테스트.
- [ ] **기준 2** `skip_if(Condition::parent(&a).expression(..))` → `parent_override_conditions[0]{ base{ action: SKIP, expression }, parent_readable_id: "a" }` — 단위 테스트.
- [ ] **기준 3** `cancel_if(Condition::on_event("kill"))`(네임스페이스 `dev`) → `user_event_conditions[0]{ base{ action: CANCEL, readable_data_key: "kill" }, user_event_key: "dev_kill" }` — 단위 테스트.
- [ ] **기준 4** `any_of([c1, c2])`의 두 조건이 같은 `or_group_id`를 갖고 그 밖의 조건은 서로 다른 `or_group_id`를 가지며, `readable_data_key`가 겹치면 `Error::InvalidDeclaration`(패닉 아님) — `declare::condition`·`declare::workflow` 단위 테스트.
- [ ] **기준 5** `conditions::`의 여섯 통합 테스트가 **v0.107.0과 v0.80.0 양쪽에서** 통과한다(게이트가 필요한 것으로 밝혀졌으면 v0.80.0에서는 게이트 테스트가 그 자리를 대신하고, 건너뛴 테스트가 한 줄씩 이유를 남긴다).
- [ ] **기준 6** v0.80.0이 무언가를 거부했다면 그 사실이 `version.rs`와 README에 적혀 있고 게이트 테스트가 있다. 거부하지 않았다면 그 사실이 밀레스톤 문서의 완료 문단에 적혀 있다.
- [ ] **이월 해소** `carryover.md`에서 `on_failure` 훅 조건 항목과 `on_success`+건너뛴 잎 항목이 사라졌고, 후자의 관찰이 테스트와 문서에 고정됐다.
- [ ] **함정 확인** 건너뛴 부모에 `Context::parent_output`을 부르면 "건너뜀"이라고 말하는 `Error::ParentOutput`이 나오고, serde 메시지가 새어 나오지 않는다 — 단위 테스트 + 통합 테스트 둘 다.
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `cargo build -p hatchet-client --examples --locked` 통과, `RUSTDOCFLAGS="-D warnings" cargo doc …` 경고 없음.
- [ ] `sacho check` 통과.
- [ ] 스파이크 잔재 없음: `crates/hatchet-integration-tests/tests/engine/spike_p2.rs`도 `Context::spike_action_payload`도 남아 있지 않다(`git grep -n spike_p2; git grep -n spike_action_payload` → 결과 없음).
- [ ] 통합 테스트 실행 후 남은 컨테이너 없음(`docker ps -a --filter label=hatchet-rs-it`).
