# hatchet-rs MVP 이후 작업 계획 (P1–P11)

> **실행하는 에이전트에게:** 이 문서는 단계(P1–P11)별 작업 분해다. 각 단계를 시작할 때 superpowers:writing-plans로 **코드 수준 계획**(파일·테스트 코드·구현 코드·명령)을 `docs/plans/`에 먼저 쓰고, superpowers:subagent-driven-development(권장) 또는 superpowers:executing-plans로 실행한다. 단계마다 합격 기준을 모두 통과하고 보고한 뒤 다음 단계로 간다. 단계 간 이월 사항은 `docs/plans/carryover.md`에 적고, 처리하면 지운다.

- 작성일: 2026-09-22
- 상태: **완료** (P1–P10 구현·병합, P11은 하지 않기로 결정). **P1 완료 (2026-09-22)**, **P2 완료 (2026-09-22)**, **P3 완료 (2026-09-22)**, **P4 완료 (2026-09-22)**, **P5 완료 (2026-09-22)**, **P6 완료 (2026-09-22)**, **P7 완료 (2026-09-22)**, **P8 완료 (2026-09-23)**, **P9 완료 (2026-09-23)**, **P10 완료 (2026-09-23)** — 아래 각 절 참조. **0.1.0 released 2026-09-23.**
- 기준선: MVP(H0–H9) 완료. `main`의 `8715526` (`chore(changelog): manage the changelog with Sacho`). 크레이트 `hatchet-client`, `hatchet-proto`, `hatchet-testkit`, `hatchet-integration-tests`, `xtask`.
- 목표: README "Not yet supported / roadmap"의 **모든 항목**과 `docs/plans/carryover.md`의 `## MVP 이후` **모든 항목**을 마일스톤에 배정해 구현한다. 구현하지 않기로 하는 항목은 이유와 함께 "결정 필요/보류"로 남긴다.
- 제약: `AGENTS.md`와 동일. 특히 **커뮤니티 Rust SDK(eswolinsky3241, jakubadamw) 코드 참조·복사 금지**, 참고는 공식 Hatchet 저장소 v0.107.0(proto·Go·Python·TypeScript SDK)뿐. proto는 `api-contracts/`에 수정 없이 두고 생성 코드는 커밋한다(사용자에게 `protoc` 불필요). 최소 엔진 v0.80.0. 라이선스 MIT OR Apache-2.0. 게시·태그 푸시·공개 설정 변경은 대표 승인 없이 하지 않는다.
- 와이어 기본값: **Go SDK 동작을 따른다.** Go에 없고 Python에만 있는 기능(정상 종료 대기, `on_success`, 조건 헬퍼의 일부)은 그 사실을 명시하고 Python을 따른다.

이 문서에서 인용하는 `path:line`은 모두 공식 Hatchet v0.107.0 체크아웃 기준이다(저장소 루트 상대 경로). `api-contracts/` 아래 경로는 이 저장소에 복사된 사본에서도 같은 줄 번호다.

---

## 전 단계 공통 규칙

**모든 단계에서 통과해야 하는 검사** (`AGENTS.md`와 동일):

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo doc --no-deps --all-features            # 경고 없음
cargo build -p hatchet-client --examples --locked
cargo publish --dry-run --workspace --locked
```

통합 테스트는 단계의 합격 기준이 요구하는 버전마다 따로 돌린다:

```sh
HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
```

- **새 기능이 v0.107.0 전용이면** 그 통합 테스트는 버전 게이트로 v0.80.0에서 건너뛰고, 대신 **게이트 동작 자체**(명확한 오류 또는 경고 후 무시)를 v0.80.0에서 검증하는 테스트를 하나 둔다. 게이트 테스트가 없는 버전 전용 기능은 합격이 아니다.
- **Sacho 변경 기록:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <topic>`로 조각을 추가한다(`AGENTS.md`의 Changelog 절). 내부 리팩터링만 있는 커밋은 예외.
- **README 갱신:** 그 단계가 바꾸는 표만 고친다 — "Supported scope"(기능이 생기면 행 추가), "Not yet supported / roadmap"(구현된 항목 삭제), "Differences from the official Go SDK"(Go와 다르게 만든 것이 생기면 항목 추가). 한 단계에서 세 곳을 모두 건드릴 필요는 없다.
- **semver:** 0.x(pre-1.0)이므로 **깨는 변경을 허용**한다. 다만 깨는 변경은 Sacho 조각에 `breaking` 표시와 이전/이후 코드를 반드시 적는다. 어떤 단계가 공개 API를 깨는지는 각 단계의 산출물에 적어 두었다.
- **금지:** `cargo publish`(실제 게시), `git push --tags`, GitHub 공개 설정 변경. 전부 대표 승인 사항.
- **proto:** 이 계획은 v0.107.0 proto만 쓴다. 새 proto가 필요해지면 `AGENTS.md`의 갱신 절차(`vendor-protos` → `codegen` → 전체 테스트)를 따르고 `HATCHET_VERSION`도 함께 바꾼다.

---

## P1. 선언 확장 A — `on_failure`/`on_success`, 워크플로 수준 동시성, 선언 API 정리 — **완료 (2026-09-22)**

> 합격 기준 1–8 전부 통과(기준 5–8은 v0.80.0·v0.107.0 양쪽 실제 엔진). 계획과 달라진 점: 훅 작업은 **선언한 이름을 그대로** 쓴다(Go는 `on-failure`로 강제, Python은 `-on-failure`/`-on-success`를 덧붙인다 — 세 번째 동작이다). 기준 8은 공식 SDK 컨테이너 대신 원시 `PutWorkflow`로 확인했고, 결과는 **워크플로 이름은 대소문자를 구분한다**(두 이름 → 두 `workflow_id`). 버전 게이트는 필요 없었다(`max_runs_expression` 실제 적용은 v0.107.0에서만 관찰).

### 목표
등록 와이어(`v1.AdminService/PutWorkflow`)에서 MVP가 비워 둔 필드 중 **다른 기능의 전제가 되는 것**을 먼저 채운다. 여기서 `Workflow`/`Task` 빌더의 모양을 한 번 정리하고 나면 P2·P3가 필드만 얹으면 된다.

### 산출물

```rust
// 워크플로 실패 시 한 번 실행되는 작업. 입력은 워크플로 입력, 출력은 버려진다.
pub struct Workflow { /* ... */ }
impl Workflow {
    pub fn task<I, O>(self, task: &Task<I, O>) -> Self;          // ← &Task (깨는 변경)
    pub fn on_failure<I, O>(self, task: &Task<I, O>) -> Self;    // CreateWorkflowVersionRequest.on_failure_task
    pub fn on_success<I, O>(self, task: &Task<I, O>) -> Self;    // 잎 작업 전부를 parents로 둔 일반 작업
}

// 단독 작업에도 워크플로 수준 동시성을 건다 (지금은 Task::concurrency가 항상 작업 수준).
impl<I, O> TaskBuilder<I, O> {
    pub fn workflow_concurrency(self, concurrency: Concurrency) -> Self;
}

// 실패 핸들러가 무엇이 실패했는지 읽는다.
impl Context {
    pub fn step_run_errors(&self) -> &BTreeMap<String, String>;  // action_payload의 "step_run_errors"
}
```

- `Workflow::task`가 `&Task`를 받도록 바꾼다(이월 항목). 지금은 값으로 가져가서 `WorkflowResult::output(&task)`를 쓰려면 미리 복제해야 한다. `Task::parent(&Task)`가 이미 참조를 받으므로 이 쪽이 일관적이다. **깨는 변경** — Sacho 조각에 before/after를 적는다.
- `on_failure`/`on_success`로 등록하는 작업은 워크플로의 일반 작업 목록에 넣지 않는다. 같은 `Task`를 `task()`와 `on_failure()`에 동시에 넘기면 **오류**(패닉 아님).

### 와이어 매핑
- `on_failure_task`는 `CreateWorkflowVersionRequest`의 **필드 9**, 타입 `CreateTaskOpts`이고 `tasks` 배열과 별개다 — `api-contracts/v1/workflows.proto:108`. Go도 그대로 쓴다(`sdks/go/internal/declaration.go:795-797`, `req.OnFailureTask = w.OnFailureTask.Dump(...)`). 워커는 이 작업의 `action`도 등록 목록(`Register.actions`)에 넣어야 한다 — `sdks/go/client.go:333-337`.
- **`on_success`는 와이어에 없다.** proto의 `CreateWorkflowVersionRequest`에는 `on_failure_task`만 있고 `on_success_task`는 없다(`api-contracts/v1/workflows.proto:97-116`). Python이 이를 **잎 작업 전부를 `parents`로 가진 평범한 작업**으로 만들어 `tasks` 배열에 넣는 방식으로 구현한다 — `sdks/python/hatchet_sdk/runnables/workflow.py:202-220`(`self._on_success_task.parents = [...잎 작업...]`, 이어서 `tasks += [on_success_task]`). Go SDK에는 `on_success`가 아예 없다. **여기서는 Python을 따른다**(Go에 없는 기능이므로 README의 "Differences from the official Go SDK"에 4번째 항목으로 추가).
- 워크플로 수준 동시성은 `CreateWorkflowVersionRequest.concurrency_arr`(**필드 12**, `repeated Concurrency`) — `api-contracts/v1/workflows.proto:111`. 단수 `concurrency`(필드 7)는 deprecated이며 쓰지 않는다(`:105-106`). 작업 수준은 `CreateTaskOpts.concurrency`(**필드 11**) — `:192`. `Concurrency`는 `expression`(필수), `max_runs`, `limit_strategy`, `name`, `is_tenant_scoped`, `max_runs_expression` — `:162-169`. `name`/`is_tenant_scoped`/`max_runs_expression`도 이 단계에서 같이 노출한다(Go가 세 개를 모두 매핑한다 — `sdks/go/internal/declaration.go:768-793`).
- `step_run_errors`는 `action_payload` JSON의 필드다(설계 §5.4, `pkg/worker/context.go:247-255`). 이미 원문이 있으므로 접근자만 추가한다.

### 엔진 버전 게이팅
없음. `on_failure_task`·`concurrency_arr`·`is_tenant_scoped`·`max_runs_expression` 모두 v0.80.0에서 통하는지 **통합 테스트로 확인해야 한다**(위험 참조). `max_runs_expression`이 v0.80.0에서 거부되면 그때 게이트를 추가한다.

### 목 엔진 확장
필요 없음 — `MockEngine`은 이미 `PutWorkflow` 요청을 `requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")`로 기록한다. 매핑 검증은 단위 테스트로 충분하다.

### 합격 기준
1. 단위: `on_failure`로 등록한 워크플로의 `CreateWorkflowVersionRequest`에서 `on_failure_task`가 채워지고, 그 작업은 `tasks`에 **없으며**, `Register.actions`에는 그 action id가 **있다**.
2. 단위: `on_success`로 등록하면 `tasks`에 항목이 하나 더 생기고 그 `parents`가 잎 작업(자식이 없는 작업) 전체와 정확히 일치한다.
3. 단위: 단독 작업에 `workflow_concurrency`를 주면 `concurrency_arr`에 들어가고 `tasks[0].concurrency`는 비어 있다. `Task::concurrency`는 반대로 매핑된다.
4. 단위: 같은 `Task`를 `task()`와 `on_failure()`에 넘기면 오류(패닉 아님).
5. 통합(**v0.80.0·v0.107.0 둘 다**): 실패하는 작업 하나짜리 워크플로 → `on_failure` 작업이 실행되고 `ctx.step_run_errors()`에 실패한 작업 이름과 메시지가 있다.
6. 통합(**v0.80.0·v0.107.0 둘 다**): 두 작업 DAG + `on_success` → 둘 다 성공한 뒤 `on_success` 작업이 마지막에 실행된다. 하나가 실패하면 실행되지 않는다.
7. 통합(**v0.80.0·v0.107.0 둘 다**): 단독 작업에 `workflow_concurrency(Concurrency::expr("input.key").max_runs(1))` → 같은 키의 두 실행이 겹치지 않는다.
8. 이월 해소 — **대소문자 구분 확인**: 통합 하네스에 공식 SDK 컨테이너를 하나 띄워(Python SDK가 가장 가볍다: `ghcr.io` 이미지가 없으면 `python:3.12-slim` + `pip install hatchet-sdk`) `Agent-Run`을 등록하고, Rust가 `agent-run`을 등록한 뒤 **엔진에 워크플로가 둘인지 하나인지** REST/대시보드가 아니라 gRPC `PutWorkflow` 응답의 `workflow_id`로 비교한다. 결과를 README "Differences from the official Go SDK" 3번 항목의 "Not verified" 문구에 반영한다.

### 참고 소스
`api-contracts/v1/workflows.proto:97-116, 145-169, 180-198`; `sdks/go/internal/declaration.go:712-800`; `sdks/go/client.go:325-345`; `sdks/go/workflow.go:865-930`; `sdks/python/hatchet_sdk/runnables/workflow.py:195-275, 1825-2000`; `pkg/worker/context.go:247-255`.

### 위험/미지수
- **`max_runs_expression`·`is_tenant_scoped`가 v0.80.0 엔진에 있는지 모른다.** proto 필드는 optional이라 옛 엔진은 조용히 무시할 수도, `InvalidArgument`로 거부할 수도 있다. → **실제 엔진 스파이크 필요**(v0.80.0에 둘을 넣어 `PutWorkflow` 해 보기). 거부되면 게이트를 두고 v0.107.0 전용으로 표시한다.
- `on_success`가 "잎 작업"을 어떻게 세는지 — 조건(P2)으로 건너뛴 작업이 잎으로 남으면 `on_success`가 영원히 대기할 수 있다. P2 이후 다시 확인한다.
- 공식 SDK 컨테이너를 통합 하네스에 넣으면 CI 시간과 이미지 수가 늘어난다. 이 테스트 하나만 별도 `#[ignore]` + 별도 CI 잡으로 뺄지 계획 단계에서 정한다.

---

## P2. 조건 — `wait_for` · `skip_if` · `cancel_if` — **완료 (2026-09-22)**

> 합격 기준 1–6 전부 통과(기준 5는 v0.80.0·v0.107.0 양쪽 실제 엔진에서 `conditions::` 통합 테스트 9개). 계획과 달라진 점: (1) **`Context::trigger_data`를 만들지 않았다** — 조건을 만족시킨 이벤트의 페이로드를 엔진이 워커에 주지 않는다(두 버전 모두 `triggers`는 조건 없는 실행과 똑같이 `{"filter_payload": null}` 하나뿐이었다). (2) `cancel_if`는 **큐잉 게이트**다: 기준 5의 "실행 중 이벤트를 받으면 핸들러의 취소 신호가 발동한다"는 실제와 다르다 — 조건이 발동하면 핸들러는 아예 돌지 않고, 기다리던 쪽이 빈 메시지의 `Error::RunFailed`를 받는다(이미 실행 중인 핸들러를 중단시키는지는 미실측). (3) 그래서 sleep·이벤트 `skip_if`/`cancel_if`에는 **sleep이나 이벤트 `wait_for`가 반드시 있어야 한다**는 검증 규칙을 두었다 — 부모가 있어도, `wait_for`가 부모 조건만으로 돼 있어도 대신하지 못한다(실측: 그런 작업은 시작하지 않고 실행도 끝나지 않는다). 공식 SDK 둘 다 이 선언을 받아들인다. (4) `sleep_for`는 Go 형식인 밀리초(`"30000ms"`)로 보낸다 — 기준 1의 `"30s"`는 Python 형식이고, 엔진은 둘 다 받는다. (5) 부모 조건의 기본 `readable_data_key`는 `"<부모>:<식>"`(식이 있을 때)이다 — Go는 부모 이름뿐이라 충돌하고, Python은 현재 시각까지 넣어 매번 달라진다. (6) 이벤트 키에는 네임스페이스를 붙인다(Python을 따름, Go는 붙이지 않는다). (7) **버전 게이트는 필요 없었다** — 스파이크의 등록 프로브 21개와 동작 프로브 12개에서 두 버전의 관찰이 거부 메시지까지 같았다(기준 6은 "v0.80.0이 거부한 것 없음"으로 통과). 그 밖에: 계획의 `Condition::user_event`는 `Condition::on_event`로 나갔고, 기준 5c의 "건너뛴 작업의 자식이 관찰한다"는 건너뜀이 후손 전체로 전파되므로 "건너뛴 작업 **옆**의 작업이 관찰한다"로 바뀌었다.

### 목표
작업이 시작·건너뛰기·취소되는 조건을 선언으로 표현한다. `CreateTaskOpts.conditions` 한 필드에 세 종류가 `Action` 값으로 구분되어 들어간다.

### 산출물

```rust
pub enum ConditionAction { Queue, Skip, Cancel }   // 내부용; 공개 API는 세 빌더 메서드

pub struct Condition { /* sealed */ }
impl Condition {
    pub fn sleep(duration: Duration) -> Self;
    pub fn user_event(key: impl Into<String>) -> Self;
    pub fn parent<I, O>(parent: &Task<I, O>) -> Self;
    pub fn expression(self, cel: impl Into<String>) -> Self;    // BaseMatchCondition.expression
    pub fn readable_key(self, key: impl Into<String>) -> Self;  // 기본값은 자동 생성
    pub fn scope(self, scope: impl Into<String>) -> Self;       // user_event 전용
    pub fn since(self, at: SystemTime) -> Self;                 // user_event 전용
}

pub struct OrGroup(Vec<Condition>);
pub fn any_of(conditions: impl IntoIterator<Item = Condition>) -> OrGroup;

impl<I, O> TaskBuilder<I, O> {
    pub fn wait_for(self, c: impl Into<ConditionSet>) -> Self;
    pub fn skip_if(self, c: impl Into<ConditionSet>) -> Self;
    pub fn cancel_if(self, c: impl Into<ConditionSet>) -> Self;
}
// `impl From<Condition> for ConditionSet`, `impl From<OrGroup> for ConditionSet`,
// `impl From<Vec<Condition>> for ConditionSet` — 한 개도 여러 개도 그대로 넘긴다.

impl Context {
    pub fn was_skipped<I, O>(&self, parent: &Task<I, O>) -> bool;
}
```

`Condition`은 sealed 하지 않아도 되지만(구성자가 전부 연관 함수), `ConditionSet`은 `#[non_exhaustive]`로 둬 나중에 종류를 늘릴 수 있게 한다.

### 와이어 매핑
- `CreateTaskOpts.conditions`는 **필드 12**, `optional TaskConditions` — `api-contracts/v1/workflows.proto:193`.
- `TaskConditions { parent_override_conditions=1, sleep_conditions=2, user_event_conditions=3 }` — `api-contracts/v1/shared/condition.proto:40-44`. **세 종류가 종류별 배열로 나뉜다**(wait/skip/cancel별이 아니다).
- 구분은 `BaseMatchCondition.action` — `api-contracts/v1/shared/condition.proto:16-21`. `enum Action { CREATE=0, QUEUE=1, CANCEL=2, SKIP=3 }` — `:9-14`.
  - `wait_for` → **`QUEUE`(1)** — `sdks/go/internal/task/task.go:322`, `sdks/python/hatchet_sdk/runnables/task.py:546`.
  - `skip_if` → **`SKIP`(3)** — `sdks/go/internal/task/task.go:330`, `task.py:552`.
  - `cancel_if` → **`CANCEL`(2)** — `sdks/go/internal/task/task.go:338`, `task.py:550`.
  - `CREATE`(0)는 SDK가 쓰지 않는다.
- or-group: `BaseMatchCondition.or_group_id`는 **UUID 문자열**이고, 같은 그룹의 조건들이 같은 값을 갖는다. 그룹이 아닌 조건도 **각자 고유한 UUID**를 받는다(`or_group_id`가 빈 문자열이 아니다) — `sdks/python/hatchet_sdk/conditions.py:30-31, 44, 147-169`. `flatten_conditions`가 `OrGroup`을 펼치면서 멤버의 `or_group_id`를 그룹 UUID로 덮어쓴다(`:157-169`).
- `readable_data_key`의 기본값(Python):
  - sleep: `"sleep:" + <duration 표현>` — `conditions.py:75-76`.
  - user event: 이벤트 키 그대로 — `conditions.py:99`.
  - parent: `"<부모 이름>" + (":" + expression)? + ":" + <UTC ISO8601 현재시각>` — `conditions.py:127-133`.
  한 작업의 조건들은 `readable_data_key`가 **서로 달라야 한다**(같으면 Python은 `ValueError`) — `task.py:556-559`. Rust도 `Error`로 거부한다.
- `SleepMatchCondition.sleep_for`는 duration **문자열**이다 — `condition.proto:28-31`. MVP의 제한 시간 문자열 규칙(`"<초>s"`, `RefreshTimeout`은 h·m·s)과 같은 함수를 재사용한다. 공개 API는 `Duration`을 받는다.
- `UserEventMatchCondition.user_event_key`에는 **네임스페이스를 적용한다** — `conditions.py:112`(`config.apply_namespace(self.event_key)`). `event_scope`(필드 3)·`consider_events_since`(필드 4, `google.protobuf.Timestamp`)는 optional — `condition.proto:33-38`.
- `ParentOverrideMatchCondition.parent_readable_id`는 부모의 readable id(작업 이름) — `condition.proto:23-26`, `conditions.py:140-144`.
- **건너뛴 부모가 자식에게 보이는 모양:** `action_payload`의 `parents` 맵에서 그 작업의 값이 `{"skipped": true}` 꼴이다. Go는 `WasSkipped(parent)`가 `val["skipped"]`를 bool로 읽는다 — `pkg/worker/context.go:395-403`. Python도 같다 — `sdks/python/hatchet_sdk/context/context.py:298-305`. 그리고 **건너뛴 부모의 출력을 읽으려 하면 오류**다 — `context.py:322-323`(`raise ValueError(f"{task.name} was skipped")`). hatchet-rs의 `Context::parent_output::<T>(&task)`도 "부모가 건너뛰어졌다"는 별도 오류를 돌려준다(지금의 "부모 출력 없음"과 구분).

### 엔진 버전 게이팅
조건은 v0.107.0 proto에 있고 v0.80.0에서도 지원될 가능성이 높지만(`TaskConditions`는 v1 도입 초기부터 있는 구조) **확인되지 않았다**. 합격 기준 5에서 두 버전 모두 검증하고, v0.80.0이 거부하면 그때 `MIN_ENGINE_VERSION` 옆에 기능별 최소 버전 표(`feature_versions` 모듈)를 만들어 게이트한다. Go·Python 모두 조건에는 버전 게이트를 두지 않는다(`sdks/go/engine_version.go:10-19`, `sdks/python/hatchet_sdk/engine_version.py:4-10` — `SLOT_CONFIG`·`DURABLE_EVICTION`·`OBSERVABILITY`·`BATCHING`만 있다).

### 목 엔진 확장
없음(등록 매핑은 단위 테스트, 실제 동작은 통합 테스트).

### 합격 기준
1. 단위: `wait_for(Condition::sleep(30s))` → `conditions.sleep_conditions[0]{ base{ action: QUEUE, readable_data_key: "sleep:30s", or_group_id: <uuid> }, sleep_for: "30s" }`.
2. 단위: `skip_if(Condition::parent(&a).expression("output.ok == false"))` → `parent_override_conditions[0]{ base{ action: SKIP, expression: "..." }, parent_readable_id: "a" }`.
3. 단위: `cancel_if(Condition::user_event("kill"))`(네임스페이스 `dev`) → `user_event_conditions[0]{ base{ action: CANCEL }, user_event_key: "dev_kill" }`.
4. 단위: `any_of([c1, c2])`의 두 조건이 같은 `or_group_id`를 갖고, 그 밖의 조건은 서로 다른 `or_group_id`를 갖는다. `readable_data_key`가 겹치면 오류.
5. 통합(**v0.80.0·v0.107.0 둘 다**):
   - `wait_for(Condition::sleep(5s))` 작업이 약 5초 뒤 시작한다.
   - `wait_for(Condition::user_event("go"))` 작업이 `events().push("go", ..)` 뒤 시작한다.
   - `skip_if(Condition::parent(&a).expression(...))`로 건너뛴 작업의 자식에서 `ctx.was_skipped(&b) == true`이고 `ctx.parent_output::<T>(&b)`가 "건너뜀" 오류다.
   - `cancel_if(Condition::user_event("stop"))` 작업이 실행 중 이벤트를 받으면 핸들러의 취소 신호가 발동한다.
   - `any_of([sleep(60s), user_event("go")])` → 이벤트가 먼저 오면 60초를 기다리지 않는다.
6. v0.80.0이 어느 하나라도 거부하면 그 사실을 `feature_versions`와 README에 기록하고 게이트 테스트를 추가한다.

### 참고 소스
`api-contracts/v1/shared/condition.proto` 전체; `api-contracts/v1/workflows.proto:193`; `sdks/python/hatchet_sdk/conditions.py`; `sdks/python/hatchet_sdk/runnables/task.py:214-216, 544-581`; `sdks/go/internal/task/task.go:318-345`; `pkg/worker/context.go:395-403`; `sdks/python/hatchet_sdk/context/context.py:298-325`.

### 위험/미지수
- `or_group_id`의 의미가 "같은 그룹 = OR, 다른 그룹 = AND"인지 proto 주석(`condition.proto:19`)만으로는 AND 결합 규칙이 확실하지 않다. **스파이크 필요**: 그룹 둘(각 2개 조건)을 걸고 어느 조합에서 작업이 풀리는지 실제 엔진에서 본다.
- `consider_events_since`를 안 보내면 엔진이 "구독 이후"를 기준으로 삼는지, "워크플로 시작 이후"인지 미확인. 이벤트를 먼저 보내고 나중에 조건을 등록하는 경쟁 상황 테스트가 불안정해질 수 있다.
- 조건이 붙은 작업이 `on_success`(P1)의 잎 계산에 어떻게 잡히는지 — P1 위험 항목과 연결.

---

## P3. sticky · 멱등성 · 속도 제한 식 · gzip 끄기 — **완료 (2026-09-22)**

> 합격 기준 1–9b 전부 통과(기준 6–9b는 v0.80.0·v0.107.0 양쪽 실제 엔진). 계획과 달라진 점: `Error`는 이미 `#[non_exhaustive]`였으므로 새 변형(`IdempotencyCollision`, `BulkIdempotencyCollision`, `UnsupportedFeature`)을 얹는 데 별도 작업이 필요 없었다. `Idempotency`는 이 산출물 스케치의 `expr().ttl().method()` 빌더가 아니라 `Idempotency::ttl(expr, ttl)`·`Idempotency::until_run_ends(expr, fallback)` 두 생성자로 나왔다(스파이크가 밝힌 두 방식을 그대로 이름 붙인 것). `IdempotencyCollision`은 `existing_run_id` 하나만 싣는다 — 엔진의 `colliding_run_external_id`가 실측 내내 비어 왔기 때문이다(R4). 동적 속도 제한의 와이어는 이 문서의 기본 선택("Go SDK 동작을 따른다")을 **뒤집어 Python 모양**(`key` = 키 식 그 자체)으로 갔다 — Go 모양(`key = ""`)은 두 엔진 버전 모두 `PutWorkflow`가 거절했기 때문이다(R1, 스파이크 Probe A). `PutRateLimit`은 계획에 없던 것을 알게 됐다: 공식 Python SDK에도 `hatchet.rate_limits.put(..)`(`sdks/python/hatchet_sdk/features/rate_limits.py`)로 이미 있다 — 새 개념이 아니라 이식이었다. `ClientBuilder::gzip`은 부호가 **양성**(켜기, 기본 `true`)이고, 환경변수만 Go의 필드와 반대로 **끄기**(`HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION`) 쪽으로 이름 붙었다 — Go 쪽 필드 이름을 그대로 따른 것이다. 버전 게이트는 멱등성에만 필요했다(v0.107.0 미만은 `Error::UnsupportedFeature`); sticky·속도 제한·`PutRateLimit`은 두 버전에서 동일하게 동작해 게이트가 없다. 기준 9는 스파이크 이후 "정적 키는 `rate_limits().put`으로 먼저 올려야 한다"는 관찰을 반영해 다시 썼다(원래 계획은 이 제약을 몰랐다).

### 목표
등록 와이어의 남은 필드(`sticky`, `idempotency`, 동적 `rate_limits`)와 연결 옵션(gzip)을 채운다. 여기까지 하면 `CreateWorkflowVersionRequest`와 `CreateTaskOpts`에서 durable·batch를 뺀 모든 필드를 쓴다.

### 산출물

```rust
pub enum StickyStrategy { Soft, Hard }

impl Workflow { pub fn sticky(self, strategy: StickyStrategy) -> Self; }
impl<I, O> TaskBuilder<I, O> { pub fn sticky(self, strategy: StickyStrategy) -> Self; } // 단독 작업

pub enum IdempotencyMethod { Ttl, Status }
pub struct Idempotency { /* expression, ttl, method */ }
impl Idempotency {
    pub fn expr(cel: impl Into<String>) -> Self;     // 예: "input.order_id"
    pub fn ttl(self, ttl: Duration) -> Self;         // ttl_ms
    pub fn method(self, m: IdempotencyMethod) -> Self;
}
impl Workflow { pub fn idempotency(self, i: Idempotency) -> Self; }
impl<I, O> TaskBuilder<I, O> { pub fn idempotency(self, i: Idempotency) -> Self; }

// 충돌은 오류로 드러난다.
pub enum Error {
    /* ... */
    IdempotencyCollision { existing_run_id: String },
    BulkIdempotencyCollision { succeeded: Vec<String>, collisions: Vec<String> },
}

pub enum RateLimitDuration { Second, Minute, Hour, Day, Week, Month, Year }
impl RateLimit {
    pub fn new(key: impl Into<String>, units: u32) -> Self;             // 기존(정적)
    pub fn dynamic(key_expr: impl Into<String>) -> Self;                // key_expr
    pub fn units_expr(self, cel: impl Into<String>) -> Self;
    pub fn limit_expr(self, cel: impl Into<String>) -> Self;            // limit_values_expr
    pub fn duration(self, d: RateLimitDuration) -> Self;
}

// 테넌트 속도 제한 상한 등록 (v0 WorkflowService).
impl Client {
    pub async fn put_rate_limit(&self, key: &str, limit: i32, duration: RateLimitDuration) -> Result<()>;
}

// 연결 옵션.
impl ClientBuilder { pub fn gzip(self, enabled: bool) -> Self; }   // 기본 true
```

- 환경변수: `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION`(bool, 기본 false)을 새로 정의한다. **공식 SDK에는 이 이름의 환경변수가 없다**(아래 와이어 매핑 참조) — 이 SDK가 도입하는 이름이므로 README "Differences"에 적는다.
- **깨는 변경:** `RateLimit::new`의 반환 타입 구조가 바뀌지 않도록 필드 추가 방식으로 한다(깨지 않음). `Error`에 variant가 추가되므로 `#[non_exhaustive]`가 아니면 깨는 변경 — `Error`를 `#[non_exhaustive]`로 바꾼다(한 번만).

### 와이어 매핑
- `sticky`: `CreateWorkflowVersionRequest`의 **필드 10**, `optional StickyStrategy` — `api-contracts/v1/workflows.proto:109`. `enum StickyStrategy { SOFT=0, HARD=1 }` — `:71-74`. Go는 `req.Sticky = &stickyStrategy`로 그대로 넣는다 — `sdks/go/internal/declaration.go:799-802`, 옵션은 `WithWorkflowStickyStrategy` — `sdks/go/workflow.go:330-332, 383`.
- **하위 실행의 `desired_worker_id`**: `TriggerWorkflowRequest`의 **필드 8**, `optional string` — `api-contracts/v1/shared/trigger.proto:68-70`. 주석에 "requires the workflow definition to have a sticky strategy"라고 적혀 있다. 핸들러 안에서 하위 실행을 띄울 때 현재 워커 id를 넣는다: Go의 `WithRunSticky` → `SpawnWorkflowOpts.Sticky` — `sdks/go/workflow.go:148-152, 1030-1038`. hatchet-rs에서는 `RunOpts::sticky()`(현재 워커에 붙임)와 `RunOpts::desired_worker_id(id)`(명시) 두 가지를 준다. `Context`에 `worker_id()`가 이미 있으므로 `sticky()`는 그것을 읽는다.
- `idempotency`: `CreateWorkflowVersionRequest`의 **필드 15**, `optional IdempotencyConfig` — `api-contracts/v1/workflows.proto:115`. `IdempotencyConfig { expression=1 (CEL), ttl_ms=2 (int64), method=3 (optional IdempotencyMethod) }` — `:123-127`. `enum IdempotencyMethod { TTL=0, STATUS=1 }` — `:118-121`.
  **→ 로드맵 항목 4의 "top-level run의 멱등성 키"는 v0.107.0에서 구현 가능하다.** 다만 모양이 다르다: **실행마다 키를 넘기는 API가 아니라, 워크플로 선언에 CEL 식을 달아 엔진이 입력에서 키를 계산한다.** `TriggerWorkflowRequest`에도 `TriggerWorkflowRunRequest`에도 멱등성 키 필드는 없다(`trigger.proto:43-77`, `workflows.proto:47-53`). Go도 선언에만 단다 — `sdks/go/internal/declaration.go:804-816`, `sdks/go/workflow.go:232, 339`. 문서에 이 차이를 분명히 적는다.
- 멱등성 충돌: 트리거가 **gRPC `AlreadyExists`**로 실패하고 `google.rpc.Status` details에 `v1.IdempotencyCollisionError{existing_run_external_id, colliding_run_external_id}`(`workflows.proto:129-132`) 또는 대량 트리거면 `v1.BulkTriggerIdempotencyCollisionError{successful_workflow_run_external_ids, collisions}`(`:134-137`)가 실린다 — `pkg/client/admin.go:191-230`(`status.Code(err) != codes.AlreadyExists`면 일반 오류, 맞으면 `st.Details()`에서 꺼낸다). 설계 §3.1이 예고한 `tonic-types`의 쓰임이 바로 여기다. details 디코딩은 `prost::Any`의 `type_url`(`type.googleapis.com/v1.IdempotencyCollisionError`)로 판별한다.
- 속도 제한 식: `CreateTaskRateLimit { key=1, units=2, key_expr=3, units_expr=4, limit_values_expr=5, duration=6 }` — `api-contracts/v1/workflows.proto:200-207`. `enum RateLimitDuration { SECOND=0, MINUTE=1, HOUR=2, DAY=3, WEEK=4, MONTH=5, YEAR=6 }` — `:76-84`. MVP는 `key`+`units`만 쓴다.
- `PutRateLimit`: **v0 `WorkflowService`**에 있다 — `/WorkflowService/PutRateLimit`, `api-contracts/workflows/workflows.proto:14`. `PutRateLimitRequest { key=1 (global key), limit=2 (int32, 단위시간당 최대), duration=3 (RateLimitDuration) }` — `:182-190`, 응답은 빈 메시지 `PutRateLimitResponse` — `:193`. `hatchet-proto`가 이미 생성해 두었다. **Go·Python SDK의 v1 표면에는 노출되지 않는다**(Go의 `features/ratelimits.go`는 REST `RateLimitList`만 부른다) — 그래도 gRPC 경로가 있으므로 여기서 노출한다.
- gzip: Go는 `ClientConfig.DisableGzipCompression`(불리언 설정 필드)로 끈다 — `pkg/client/client.go:101, 153, 315, 353-358`(`grpc.WithDefaultCallOptions(grpc.UseCompressor("gzip"))`를 건너뛴다), v1 클라이언트 옵션은 `WithDisableGzipCompression` — `pkg/client/v1/grpc-client.go:63`. **환경변수는 없다**: 저장소 전체에서 `HATCHET_CLIENT_DISABLE`·`DISABLE_GZIP`·`disable_gzip` 문자열이 하나도 나오지 않는다(Go/Python/TS 전수 grep). 로더는 이 필드를 설정 파일/코드에서만 읽는다 — `pkg/client/loader/loader.go:154`. 따라서 로드맵 항목 10의 "`HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` 혹은 공식 이름"에 대한 답은 **공식 이름은 코드 설정 `DisableGzipCompression`이고 환경변수는 존재하지 않는다**이다. hatchet-rs는 `ClientBuilder::gzip(bool)`을 1차 수단으로 두고, 편의를 위해 같은 이름 규칙의 환경변수를 **새로** 정의한다.

### 엔진 버전 게이팅
- `idempotency`는 v0.107.0 proto의 마지막 필드(15)라 **v0.80.0에 없을 가능성이 크다**. 옛 엔진이 무시하면 "멱등성이 조용히 안 걸리는" 최악의 모양이 되므로, `Idempotency`를 쓰는 선언은 **`GetVersion` 결과가 게이트 버전 미만이면 `WorkerBuilder::build`/등록에서 오류**로 막는다(경고 후 무시 아님 — 멱등성은 조용히 실패하면 안 된다). 게이트 버전은 스파이크로 정한다(아래 위험).
- `sticky`·속도 제한 식·`PutRateLimit`은 두 버전 모두에서 시도하고, 거부되면 게이트를 추가한다.
- gzip은 버전과 무관.

### 목 엔진 확장
- `MockEngine::fail_next_with_details(rpc, status, details: Vec<prost_types::Any>)` — `AlreadyExists` + `IdempotencyCollisionError` details를 만들어 되돌려 주는 수단. 멱등성 충돌 오류 매핑을 목 서버에서 결정적으로 검증한다.
- `MockEngine`이 요청의 gRPC `grpc-encoding` 메타데이터를 `Call`에 기록하도록 확장(gzip on/off 검증용).
- `PutRateLimit` 핸들러 기록(이미 `WorkflowService`를 구현하므로 메서드만 추가).

### 합격 기준
1. 단위: `Workflow::sticky(Hard)` → `CreateWorkflowVersionRequest.sticky == Some(HARD)`.
2. 단위: `Idempotency::expr("input.order_id").ttl(10분).method(Status)` → `idempotency { expression: "input.order_id", ttl_ms: 600000, method: Some(STATUS) }`.
3. 단위: `RateLimit::dynamic("input.tenant").units_expr("input.cost").limit_expr("5").duration(Minute)` → `CreateTaskRateLimit { key: "", key_expr: Some(..), units_expr: Some(..), limit_values_expr: Some("5"), duration: Some(MINUTE) }`.
4. 목 서버: `AlreadyExists` + `IdempotencyCollisionError` details → `Error::IdempotencyCollision{existing_run_id}`. details 없는 `AlreadyExists`는 일반 오류로 남는다. 대량 트리거는 `BulkIdempotencyCollision`.
5. 목 서버: `gzip(false)`로 만든 클라이언트의 요청에 `grpc-encoding: gzip`이 없고, 기본 클라이언트는 있다. 환경변수로도 같은 결과.
6. 통합(**v0.107.0**): 멱등성 식이 같은 값을 내는 입력으로 두 번 트리거 → 두 번째가 `Error::IdempotencyCollision`이고 `existing_run_id`가 첫 번째 실행 id다. TTL이 지난 뒤에는 새 실행이 만들어진다.
7. 통합(**v0.80.0**): 같은 선언이 게이트에 걸려 **명확한 오류**로 거절된다(또는 스파이크 결과 v0.80.0이 지원하면 6과 같은 결과).
8. 통합(**v0.107.0**, v0.80.0은 결과 기록만): sticky `HARD` 워크플로에서 `RunOpts::sticky()`로 띄운 하위 실행이 부모와 같은 worker_id에서 실행된다(워커 둘을 띄워 확인).
9. 통합(**v0.80.0·v0.107.0 둘 다**): `put_rate_limit("k", 1, Second)` 뒤 `RateLimit::dynamic("'k'").units_expr("1")`을 단 작업 두 개가 1초 안에 동시에 실행되지 않는다.

### 참고 소스
`api-contracts/v1/workflows.proto:71-84, 109, 115-137, 200-207`; `api-contracts/v1/shared/trigger.proto:68-70`; `api-contracts/workflows/workflows.proto`(`PutRateLimit`); `pkg/client/admin.go:191-230`; `pkg/client/client.go:342-358`; `pkg/client/v1/grpc-client.go:63`; `sdks/go/workflow.go:106-152, 232, 330-339, 1040-1055, 1100-1130`; `sdks/go/internal/declaration.go:795-816`; `sdks/go/errors.go:76-112`; `sdks/go/features/ratelimits.go`.

### 위험/미지수
- **멱등성의 최소 엔진 버전을 모른다.** Go·Python 어느 쪽도 버전 게이트를 두지 않으므로 SDK 코드에서 답이 나오지 않는다. → **스파이크 필수**: v0.80.0 hatchet-lite에 `idempotency`를 채운 `PutWorkflow`를 보내 (a) 거부하는지 (b) 받아들이고 무시하는지 (c) 실제로 동작하는지 확인. (b)면 게이트를 v0.107.0로 잡고 오류로 막는다.
- `IdempotencyMethod::Status`의 의미(실행이 끝날 때까지 키를 유지, TTL은 상한)가 proto 주석(`:125`)뿐이라 TTL 만료 경계 테스트가 불안정할 수 있다. 테스트는 짧은 TTL(5초)로 하되 여유 있게.
- sticky `SOFT`와 `HARD`의 차이(워커가 사라졌을 때 다른 워커로 가는지)는 워커 하나를 죽이는 테스트가 필요해 통합 테스트가 느려진다. 1차에는 `HARD`만 검증한다.
- `PutRateLimit`이 v0 서비스라 v1 엔진 경로에서 폐기 예정일 수 있다. 통합 테스트가 두 버전 모두에서 통과하지 않으면 "REST `rate-limits`만 노출"로 후퇴하고 P9로 옮긴다.

---

## P4. 실행 제어 — 공개 취소·재실행 API, 실행 조회, 스트림 오류 경로 좁히기 — **완료 (2026-09-22)**

> 합격 기준 1–7 전부 통과(기준 4·5는 v0.80.0·v0.107.0 양쪽 실제 엔진, 기준 6은 두 버전 모두 게이트 없이 같은 결과). 계획과 달라진 점: (1) 계획의 `Client::runs()`는 내부 리스너 접근자였던 이름과 충돌해 그것을 `Client::run_listener()`로 옮기고 새 공개 `Client::runs()`가 `RunsClient`를 돌려준다. (2) `RunsClient`는 계획의 `RunsClient<'a>(&'a Client)`가 아니라 `Client`를 복제해 들고 있는 값 타입이다 — `src/rate_limits.rs`의 `RateLimitsClient`와 같은 모양이고, 수명 매개변수가 API 표면에 새지 않는다. (3) `RunHandle`/`WorkflowRunHandle`도 같은 이유로 이제 `Client`를 들고 있다(빌린 구독이 아니라): `cancel()`을 스스로 해내려면 필요했고, 핸들이 만든 클라이언트보다 오래 살아남을 수 있게 됐다(깨는 변경, 아래 참조). (4) `RunStatus`는 `#[non_exhaustive]`이고, 이 SDK가 모르는 상태값은 Go처럼 `QUEUED`로 뭉개지 않고 `Error::UnknownRunStatus`로 보고한다. (5) `GetRunDetailsResponse.task_runs`의 맵 키는 proto 주석이 말하는 "작업 실행의 external id"가 아니라 **readable id**였다(Go·Python 구현이 실제로 그렇게 읽는 것과 일치) — `RunDetails`는 맵 키를 신뢰하지 않고 각 값의 `readable_id` 필드로 다시 색인한다. (6) `TasksFilter`의 실제 인코딩은 스파이크로 확정했다: `statuses`는 proto 열거형 이름 그대로(대문자), `additional_metadata`는 `"key:value"` 쌍(Python의 REST 필터와 같은 인코딩), `since`/`until`은 필수가 아니라 선택(생략 = 전 기간) — 계획의 "`since`는 필수" 가정과 다르다. `since`/`until`만 있는 필터, 또는 아무 조건도 없는 필터는 테넌트 전체를 맞히므로 `cancel_matching`/`replay_matching`은 `statuses`·`workflow_ids`·`additional_metadata` 중 하나도 없으면 보내기 전에 거부한다(이 SDK만의 규칙 — 공식 SDK는 이렇게 막지 않는다). (7) `Error::RunCancelled`의 판정 근거는 상태 필드가 아니라 결과 스트림 행의 **모양**이다: `error`가 엔진이 채우지 않은 빈 문자열이고 `output`이 없는 행이 하나라도 있고, 실제로 실패한 행이 하나도 없으면 취소로 본다(워크플로 실행 id로 취소하면 이미 성공한 작업에도 빈 오류 행이 하나 더 붙기 때문에 "빈 오류"만으로는 부족하다). (8) 드레인 정책의 경계는 인증 계열(`Unauthenticated`·`PermissionDenied`)만 즉시 중단이고, 그 외 모든 Fatal(`InvalidArgument`·`FailedPrecondition`·`NotFound`·`Unimplemented`·10회 연속 무진전) 은 `Unsubscribe`를 먼저 보낸 뒤 heartbeat를 유지하며 `stream_error_drain`(기본 30초)만큼 기다린다 — Go와의 의도적 차이로 README·AGENTS.md에 기록했다. (9) `GetRunDetails`는 v0.80.0에도 있어 버전 게이트가 필요 없었다(계획은 필요할 수 있다고 봤다) — `Unimplemented` 번역 코드만 방어적으로 남겼다. (10) 실효 기본 실행 제한 시간은 두 엔진 모두 **5분까지 관찰상 제한 없음**(70초·5분 실행이 모두 끝까지 돌았다)으로 측정해 문서화했다 — 그보다 긴 경계는 재지 않았다. 이월 세 건(치명적 스트림 오류 경로·`release_slot` 재확인·실효 기본 제한 시간)과 공개 취소 API·취소된 실행의 오류 변형·CANCEL 조건의 실행 중 중단 여부까지 총 여섯 항목이 `carryover.md`에서 닫혔다.

### 목표
MVP에서 "생성된 gRPC 클라이언트를 직접 쓰라"고 남겨 둔 취소를 공개 API로 만들고, 같은 서비스에 있는 재실행·조회도 함께 연다. 동시에 이월된 워커 오류 정책 두 건을 정리한다.

### 산출물

```rust
pub struct RunsClient<'a>(&'a Client);
impl Client { pub fn runs(&self) -> RunsClient<'_>; }

impl RunsClient<'_> {
    pub async fn cancel(&self, run_ids: impl IntoIterator<Item = &str>) -> Result<Vec<String>>;
    pub async fn cancel_matching(&self, filter: TasksFilter) -> Result<Vec<String>>;
    pub async fn replay(&self, run_ids: impl IntoIterator<Item = &str>) -> Result<Vec<String>>;
    pub async fn replay_matching(&self, filter: TasksFilter) -> Result<Vec<String>>;
    pub async fn details(&self, run_id: &str) -> Result<RunDetails>;
}

pub struct TasksFilter { /* statuses, since, until, workflow_ids, additional_metadata */ }
impl TasksFilter {
    pub fn since(at: SystemTime) -> Self;               // since는 필수
    pub fn until(self, at: SystemTime) -> Self;
    pub fn statuses(self, s: impl IntoIterator<Item = RunStatus>) -> Self;
    pub fn workflow_ids(self, ids: impl IntoIterator<Item = String>) -> Self;
    pub fn additional_metadata(self, kv: impl IntoIterator<Item = (String, String)>) -> Self;
}

pub enum RunStatus { Queued, Running, Completed, Failed, Cancelled, Evicted }
pub struct RunDetails {
    pub status: RunStatus,
    pub done: bool,
    pub is_evicted: bool,
}
impl RunDetails {
    pub fn input<T: DeserializeOwned>(&self) -> Result<T>;
    pub fn additional_metadata(&self) -> &Map<String, Value>;
    pub fn task<I, O>(&self, task: &Task<I, O>) -> Option<&TaskRunDetail>;
    pub fn tasks(&self) -> impl Iterator<Item = (&str, &TaskRunDetail)>;   // key = task run external id
}

// 실행 핸들에서 바로.
impl RunHandle { pub async fn cancel(&self) -> Result<()>; }
impl WorkflowRunHandle { pub async fn cancel(&self) -> Result<()>; }

// 워커 오류 정책 (이월 해소).
impl WorkerBuilder { pub fn stream_error_drain(self, timeout: Duration) -> Self; }  // 기본 30초
```

### 와이어 매핑
- **취소에 gRPC 경로가 있다**: `/v1.AdminService/CancelTasks` — `api-contracts/v1/workflows.proto:14`. `CancelTasksRequest { external_ids=1 (repeated string), filter=2 (optional TasksFilter) }` — `:21-24`, 응답 `CancelTasksResponse { cancelled_tasks=1 }` — `:39-41`. **REST 전용이 아니다.** (REST에도 `POST /api/v1/stable/tenants/{tenant}/tasks/cancel`가 있고 Go의 `features/runs.go`가 그 쪽을 쓴다 — `api.V1TaskCancelWithBodyWithResponse`. 여기서는 새 크레이트 의존 없이 되는 gRPC를 쓰고, P9에서 REST 버전을 추가로 노출한다.)
- `/v1.AdminService/ReplayTasks` — `:15`, `ReplayTasksRequest` `:26-29`, `ReplayTasksResponse { replayed_tasks=1 }` `:43-45`.
- `TasksFilter { statuses=1 (repeated string), since=2 (Timestamp, 비-optional), until=3 (optional Timestamp), workflow_ids=4, additional_metadata=5 (repeated string) }` — `:31-37`. `statuses`가 **문자열 배열**이고 `additional_metadata`도 **문자열 배열**이라는 점에 주의: 후자는 `"key:value"` 꼴로 넣는 것이 REST 쪽 관례이나 gRPC 인코딩이 확인되지 않았다(위험 참조).
- `/v1.AdminService/GetRunDetails` — `:17`. `GetRunDetailsRequest { external_id=1 }` `:215-217`; `GetRunDetailsResponse { input=1 (bytes JSON), status=2 (RunStatus), task_runs=3 (map<string, TaskRunDetail>), done=4, additional_metadata=5 (bytes JSON), is_evicted=6 }` `:228-235`; `TaskRunDetail { external_id=1, status=2, error=3, output=4 (bytes JSON), readable_id=5, is_evicted=6 }` `:219-226`; `enum RunStatus { QUEUED=0, RUNNING=1, COMPLETED=2, FAILED=3, CANCELLED=4, EVICTED=5 }` `:86-93`.
  `input`·`output`·`additional_metadata`가 **`string`이 아니라 `bytes`**다 — 트리거 쪽(`TriggerWorkflowRequest.input`은 `string`, `trigger.proto:47`)과 다르다. 직렬화기에서 헷갈리지 않게 한다.
- **이월 — 치명적 스트림 오류 경로 좁히기**: 지금은 Fatal 분류 전체(`Unauthenticated`·`PermissionDenied`·`InvalidArgument`·`FailedPrecondition`·`NotFound`·`Unimplemented`)에서 진행 중 작업을 보고 없이 버린다(설계 §5.4 표, Go와 같은 분류 — `pkg/client/stream_classify.go:45-68`). 바꾸는 것은 **분류가 아니라 종료 방식**이다: 인증 계열(`Unauthenticated`·`PermissionDenied`)만 즉시 중단하고, 나머지 Fatal은 `stream_error_drain`(기본 30초)만큼 진행 중 작업을 기다렸다가 결과를 보고한 뒤 종료한다. Go는 드레인하지 않으므로 **의도적 차이**로 README에 추가한다(정상 종료 정책과 같은 성격). 분류표 자체는 Go와 동일하게 유지한다.
- **이월 — `release_slot` 재확인**: `Dispatcher/ReleaseSlot`(`api-contracts/dispatcher/dispatcher.proto:37`)이 두 버전 모두 `OK`를 주지만 실제로 슬롯을 비우지 않는 현상을 v0.107.0에서 다시 측정하고, 결과가 같으면 rustdoc 문구를 유지하고 carryover에서 지운다. 다르면 문서와 테스트를 고친다.
- **이월 — 실효 기본 실행 제한 시간 측정**: `timeout`을 비우고 등록한 작업을 **70초·5분** 두 번 돌려 엔진이 언제 끊는지 잰다(Python은 데코레이터 기본값이 `timedelta(seconds=60)`이라 사실상 항상 `"60s"`를 보낸다 — `sdks/python/hatchet_sdk/runnables/workflow.py:1423, 1546, 1575, 1603, 1712, 1829`). 측정값을 rustdoc과 README에 적는다.

### 엔진 버전 게이팅
`CancelTasks`·`ReplayTasks`는 v1 `AdminService`의 초기 메서드라 v0.80.0에서도 있을 것으로 보이며, MVP 통합 테스트가 이미 `CancelTasks`를 두 버전에서 쓴다(취소 시나리오). `GetRunDetails`·`RunStatus::EVICTED`는 durable 이후에 추가되었을 수 있어 **v0.80.0에서 `Unimplemented`가 나오면 게이트**한다.

### 목 엔진 확장
- `AdminService`의 `CancelTasks`·`ReplayTasks`·`GetRunDetails` 핸들러와, 테스트가 응답을 꽂을 `MockEngine::set_run_details(id, GetRunDetailsResponse)`.
- 스트림 드레인 검증용: 이미 있는 `disconnect_listeners_with(status)`로 충분하다.

### 합격 기준
1. 목 서버: `runs().cancel(["a","b"])` → `/v1.AdminService/CancelTasks`에 `external_ids: ["a","b"]`, `filter: None`. `cancel_matching`은 반대.
2. 목 서버: `details(id)`의 `input`/`output`이 `bytes`에서 역직렬화되고, `task(&task)`가 `readable_id`로 찾는다.
3. 목 서버: `InvalidArgument`로 스트림을 끊으면 진행 중 작업이 **완료 보고까지 마치고** 워커가 오류로 종료한다. `Unauthenticated`로 끊으면 보고 없이 즉시 종료(기존 동작).
4. 통합(**v0.80.0·v0.107.0 둘 다**): 장시간 작업을 `run_no_wait`로 띄우고 `handle.cancel()` → 핸들러의 취소 신호가 발동하고 완료·실패 이벤트가 오지 않는다. **MVP의 통합 테스트에서 생성 클라이언트 직접 호출을 이 공개 API로 바꾼다.**
5. 통합(**v0.80.0·v0.107.0 둘 다**): 실패한 실행을 `replay` → 다시 실행되어 성공한다.
6. 통합(**v0.107.0**, v0.80.0은 게이트 확인): `details(run_id)`가 `done=true`, `status=COMPLETED`, 작업별 출력을 돌려준다.
7. 이월 항목 세 건(치명적 오류 경로·`release_slot`·기본 제한 시간)이 측정·구현되고 `carryover.md`에서 지워졌다.

### 참고 소스
`api-contracts/v1/workflows.proto:12-19, 21-45, 86-93, 215-235`; `api-contracts/dispatcher/dispatcher.proto:37`; `pkg/client/stream_classify.go:45-68`; `pkg/client/retry/stream.go:27-85`; `sdks/go/features/runs.go`; `sdks/python/hatchet_sdk/features/runs.py`.

### 위험/미지수
- **`TasksFilter.additional_metadata`의 문자열 인코딩을 모른다**(`"k:v"`? JSON?). SDK 어느 쪽도 gRPC `TasksFilter`를 채우지 않는다(둘 다 REST를 쓴다). → **스파이크**: 한 가지 형식으로 실제 엔진에 필터 취소를 걸어 보고 맞는 쪽을 택한다. 안 되면 1차 릴리스에서 `cancel_matching`을 `statuses`+`since`만 지원하도록 좁힌다.
- `TasksFilter.since`가 optional이 아니라 **필수**라 "전부 취소"를 표현할 수 없다. `TasksFilter::since(UNIX_EPOCH)`로 우회하되 엔진이 받는지 확인.
- 드레인 정책 변경이 "죽은 워커가 오래 붙어 있는" 새 실패 모드를 만들 수 있다. 드레인 중에는 heartbeat를 계속 보내되 `Unsubscribe`는 즉시 보낸다(정상 종료와 같은 순서).

---

## P5. 실행 출력 스트림 구독 — **완료 (2026-09-22)**

> 합격 기준 1–8 전부 통과(기준 6·7은 v0.80.0·v0.107.0 양쪽 실제 엔진, 게이트 없이 같은 결과). 계획과 달라진 점: (1) `StreamChunk`에 `index`·`task_run_id`·`payload` 외에 `run_id`가 더 있다 — 메타데이터 구독은 실행 여럿을 한 스트림에 실어 오므로 `run_id` 없이는 어느 조각이 어느 실행 것인지 알 수 없다. (2) `index`는 `i64`가 아니라 `Option<i64>`다 — 와이어가 `optional int64`이고, `None`인 조각은 정리 없이 즉시 흘린다. (3) 반환 타입은 `impl Stream + '_`가 아니라 `'static`·`Send`·`Unpin`인 이름 있는 구조체 `OutputStream`이다(수명이 핸들에 묶이지 않고, 태스크로 넘길 수 있다) — `tokio_stream::Stream`(= `futures_core::Stream`의 재노출) 하나만 구현하고 새 의존성은 없다. (4) `RunsClient::stream`/`stream_by_metadata`, `RunHandle::stream`, `WorkflowRunHandle::stream` 넷 모두 `async fn`이고 `Result<OutputStream>`을 돌려준다 — 첫 연결을 `OPEN_TIMEOUT`(5초) 안에서 기다리고, Fatal 분류(알 수 없는 실행 id 등)는 그 자리에서 `Err`, 그 밖의 실패는 스트림을 손에 쥔 채 백그라운드 태스크가 재시도한다. (5) 필터는 `event_type == STREAM` 하나뿐이다 — `resource_type`은 보지 않는다(공식 Go와 같은 선택이고, 엔진 구현이 공식 저장소에 없어 `resource_type`을 두 번째 조건으로 걸면 조용히 조각을 잃을 위험이 있었다). (6) 실행 id로 연 구독도 메타데이터 구독도 **둘 다 재연결한다** — 공식 Go는 실행 id 구독을 재연결하지 않는다(의도적 차이, README·AGENTS.md에 기록). (7) `REORDER_BUFFER`는 빌더로 노출하지 않고 상수 **1**이다 — 스파이크(Task 0)에서 한 작업 실행 안의 뒤집힘·중복을 한 번도 관찰하지 못했다(100조각·간격 0 포함); 빈틈 감지는 버퍼 크기와 무관하게 그대로 남는다. (8) `stream_by_metadata`는 계획이 우려한 "V1 엔진에서 지원 안 됨"(공식 Python SDK의 경고) 없이 **v0.80.0·v0.107.0 둘 다에서 동작**했다 — 대체 경로(fallback)를 만들 필요가 없었다. (9) `hangup`은 "출력이 끝났다"는 신호가 아니다 — v0.80.0의 다중 작업 워크플로에서 조각이 하나도 오기 전에 `hangup`이 먼저 온 것을 관찰했다(재구독하면 조각이 따라온다); 그래서 `hangup` 뒤 자동 재구독은 절대 하지 않는다(빈 실행에 다시 구독하면 재시도가 영원히 돈다). (10) 새 의존성·`Cargo.toml`/`Cargo.lock` 변경은 없다.

### 목표
`Context::put_stream`이 올리는 조각을 클라이언트에서 순서대로 읽는다. MVP가 `put_stream`만 있고 읽는 쪽이 없어 반쪽인 기능을 닫는다.

### 산출물

```rust
pub struct StreamChunk {
    pub index: i64,              // event_index
    pub task_run_id: String,     // resource_id
    pub payload: String,
}

impl RunHandle {
    pub fn stream(&self) -> impl Stream<Item = Result<StreamChunk>> + '_;
}
impl WorkflowRunHandle {
    pub fn stream(&self) -> impl Stream<Item = Result<StreamChunk>> + '_;
}
impl RunsClient<'_> {
    /// additional_metadata의 한 쌍으로 여러 실행을 한꺼번에 구독한다.
    pub fn stream_by_metadata(&self, key: &str, value: &str) -> impl Stream<Item = Result<StreamChunk>> + '_;
}
```

`futures_core::Stream`을 쓰고 `futures` 전체에 의존하지 않는다(최소 의존 원칙). 스트림은 `hangup`을 받거나 구독자가 드롭될 때 끝난다.

### 와이어 매핑
- `/Dispatcher/SubscribeToWorkflowEvents`(서버 스트림) — `api-contracts/dispatcher/dispatcher.proto:19`. 요청 `SubscribeToWorkflowEventsRequest { workflow_run_id=1 (optional), additional_meta_key=2 (optional), additional_meta_value=3 (optional) }` — `:359-367`. **`workflow_run_id`와 메타데이터 쌍이 배타적 선택지**다.
- 응답 `WorkflowEvent { workflow_run_id=1, resource_type=2, event_type=3, resource_id=4, event_timestamp=5, event_payload=6 (string), hangup=7, task_retries=8, retry_count=9, event_index=10 (optional int64) }` — `:391-417`.
- 필터: `resource_type == RESOURCE_TYPE_STEP_RUN`(1) **그리고** `event_type == RESOURCE_EVENT_TYPE_STREAM`(6) 인 것만 조각이다 — `enum ResourceType` `:374-378`, `enum ResourceEventType { UNKNOWN=0, STARTED=1, COMPLETED=2, FAILED=3, CANCELLED=4, TIMED_OUT=5, STREAM=6 }` `:380-388`. `resource_id`가 작업 실행 id다.
- **순서 보장:** `event_index`는 optional이고 `Context::put_stream`이 보내는 인덱스(`pkg/worker/context.go:615-626`, 단조 증가)와 짝이다. 스트림이 순서를 보장하지 않을 수 있으므로 **소비자 쪽에서 `event_index`로 재정렬**한다: `task_run_id`별로 다음에 내보낼 인덱스를 들고, 앞선 인덱스가 아직 안 왔으면 작은 버퍼(기본 64개)에 보관했다가 채워지면 흘린다. 버퍼가 차거나 `hangup`이 오면 남은 것을 인덱스 순으로 비운다. `event_index`가 `None`인 항목은 순서 재구성에서 제외하고 즉시 흘린다.
- `hangup=7`이 true면 서버가 연결을 끊는다는 뜻이므로 **재연결하지 않는다**(`:409-411` 주석). 그 밖의 끊김은 MVP의 스트림 백오프(full jitter `1s·2ⁿ`, 상한 30초)로 재구독한다.

### 엔진 버전 게이팅
`SubscribeToWorkflowEvents`는 v0 Dispatcher부터 있던 RPC라 게이트가 필요 없을 것으로 본다. `event_index`가 v0.80.0에 없으면 재정렬을 건너뛰고 도착 순서로 흘린다(기능 저하이지 오류가 아님) — 합격 기준에서 두 버전을 모두 확인한다.

### 목 엔진 확장
- `MockEngine::push_workflow_event(WorkflowEvent)` — 구독자에게 이벤트를 꽂는다.
- `MockEngine::disconnect_event_subscribers()` / `..._with(status)`, `event_subscriber_count()`.
- `wait_for_event_subscribers(n)`.

### 합격 기준
1. 목 서버: 인덱스 0·1·2를 순서대로 꽂으면 그대로 나온다.
2. 목 서버: **2·0·1 순서로 꽂아도 0·1·2로 나온다**(재정렬).
3. 목 서버: 1만 꽂고 0이 안 오면 막혀 있다가, 버퍼 상한을 넘기면 1이 나온다(무한 대기 없음).
4. 목 서버: `resource_type=WORKFLOW_RUN`이거나 `event_type=COMPLETED`인 이벤트는 걸러진다.
5. 목 서버: `hangup=true` 뒤에는 재구독하지 않고 스트림이 정상 종료한다. 그냥 끊기면 재구독한다.
6. 통합(**v0.80.0·v0.107.0 둘 다**): 핸들러가 `put_stream`으로 100조각을 올리고 트리거 쪽이 전부를 순서대로 받는다. v0.80.0에서 `event_index`가 비어 오면 그 사실을 문서에 적는다.
7. 통합(**v0.107.0**): `stream_by_metadata("job", "x")`로 띄운 실행 두 개의 조각이 모두 온다.
8. 예제 추가: `examples/output_stream.rs`(핸들러가 진행 상황을 흘리고 트리거 쪽이 출력).

### 참고 소스
`api-contracts/dispatcher/dispatcher.proto:19, 359-367, 374-417`; `pkg/client/listener.go`; `pkg/worker/context.go:605-630`; `sdks/python/hatchet_sdk/clients/listeners/`.

### 위험/미지수
- **엔진이 조각을 실제로 순서대로 보내는지 모른다.** 재정렬 로직이 없어도 되는데 복잡도만 늘릴 수도 있다. → **스파이크**: 100조각을 빠르게 올리고 도착 순서를 기록해 실제로 뒤집히는지 본다. 안 뒤집히면 재정렬을 "버퍼 1" 수준으로 단순화한다.
- 조각 유실 시(버퍼 상한 초과) 어떤 오류를 낼지 — 조용히 건너뛰면 사용자가 모른다. `tracing::warn!` + 스트림 항목으로 `Err(Error::StreamGap{..})`를 한 번 흘리는 쪽을 택한다.
- 구독 시작이 실행 시작보다 늦으면 앞 조각을 놓친다. `run_no_wait` → `stream()` 사이의 경쟁을 어떻게 줄일지(트리거 전에 메타데이터 구독을 열어 두는 패턴) 예제로 보여 준다.

---

## P6. durable 작업 (코어) — `V1Dispatcher.DurableTask` 스트림 — **완료 (2026-09-22)**

> **계획과 달라진 점.** node/branch id는 **SDK가 매기지 않는다** — 서버가 매기고 각 ack의 `ref`로 돌려준다(`node_id`는 1부터, `branch_id`는 관찰된 모든 프레임에서 1); 대신 결정성은 **invocation당 요청 직렬화**(한 번에 ack 하나만 떠 있을 수 있다)로 지킨다. 결과 `wait_for`/`wait_for_labeled`는 `Vec<DurableEvent>`(readable key 순)를, `sleep_for`/`memo`/`now`는 단일 값을 주지만 **전부 `TaskError`를 돌려준다** — `Result<_, Error>`가 아니다: durable 메서드는 durable 핸들러 안에서만 부를 수 있고 그 핸들러 자체가 `Result<O, TaskError>`를 돌려주므로 `?`가 그대로 합성되고, `Error::Nondeterminism`만 비-재시도로 걸러진다. `worker_status`는 재연결 직후·1초마다·새 대기를 걸 때마다 보내야 완료가 온다(한 번만 보내면 45초를 기다려도 오지 않는 것을 실측했다). 재연결은 **ack만 실패시키고 완료 대기는 살린다**(완료는 이벤트 로그에 남아 있어 새 연결에서 `worker_status`로 다시 알리면 된다). 워커의 `slot_config`는 이제 등록된 선언에서 계산한다(`default`/`durable` 혼합). durable 스트림은 지연 시작이 아니라 `Worker::run`이 durable 작업이 하나라도 등록되어 있으면 곧바로 연다. Task 0의 실측 결론 (a)–(i)는 이 문서의 `docs/plans/2026-09-24-p6-durable-core.md`에 남아 있다 — 요지: (a) ref는 서버가 매긴다, (b) memo 노드의 완료는 형태(조회형/인라인)에 따라 갈린다, (c) durable 이벤트 대기는 페이로드를 그대로 돌려준다(작업 조건과 다르다), (d) `worker_status` 1초 주기가 필수다, (e) NONDETERMINISM 메시지는 버전마다 다르다, (f) 재배정은 대략 30초 걸리고 재시도 횟수와 무관하다, (g) 여러 대기가 동시에 떠 있을 수 있다, (h) v0.80.0에서 `trigger_runs`가 스트림을 깨뜨리는 것으로 보였다(P7 위험) — **P7에서 정정: 스트림은 살아 있고, v0.80.0은 `trigger_runs_ack`를 `workflow_run_external_id`가 빈 채로 돌려줄 뿐이다.** SDK가 어떤 run을 시작했는지 알 수 없다는 점은 같아서 `spawn`은 여전히 게이트가 필요했지만, 이유는 "스트림이 죽는다"가 아니라 "id를 알 수 없다"였다 — 아래 P7 절 참조. (i) `server_evict`는 실측되지 않았다.

### 목표
durable 작업을 등록하고, 워커가 `DurableTask` 양방향 스트림을 붙들고, 핸들러 안에서 **durable sleep**과 **durable wait-for-event**를 쓸 수 있게 한다. 결정성(같은 순서로 같은 지점을 지난다)을 SDK가 어떻게 보장하는지가 이 단계의 핵심이다.

### 산출물

```rust
impl<I, O> TaskBuilder<I, O> {
    /// durable 핸들러. `DurableContext`를 받고 slot_requests가 {"durable": 1}이 된다.
    pub fn durable_handler<F, Fut>(self, handler: F) -> Task<I, O>
    where F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
          Fut: Future<Output = Result<O, TaskError>> + Send;
}

pub struct DurableContext { /* Deref<Target = Context> */ }
impl DurableContext {
    pub async fn sleep_for(&self, d: Duration) -> Result<()>;
    pub async fn sleep_until(&self, at: SystemTime) -> Result<()>;
    pub async fn wait_for_event(&self, key: &str) -> Result<DurableEvent>;
    pub async fn wait_for(&self, conditions: impl Into<ConditionSet>) -> Result<DurableEvent>;
    pub async fn wait_for_labeled(&self, label: &str, conditions: impl Into<ConditionSet>) -> Result<DurableEvent>;
    /// 결정적 메모: 같은 키면 첫 실행의 결과를 그대로 돌려준다.
    pub async fn memo<T, F, Fut>(&self, key: &str, f: F) -> Result<T>
    where T: Serialize + DeserializeOwned, F: FnOnce() -> Fut, Fut: Future<Output = Result<T, TaskError>>;
    pub async fn now(&self) -> Result<SystemTime>;   // 결정적 현재 시각 (memo 기반)
    pub fn invocation_count(&self) -> i32;
}

pub struct DurableEvent { pub key: String, pub payload: Value }

impl WorkerBuilder {
    pub fn durable_slots(self, n: u32) -> Self;   // slot_config["durable"], 기본 1000
}

pub enum Error { /* ... */ Nondeterminism { task_run_id: String, invocation_count: i32, node_id: i64, message: String } }
```

`DurableContext`는 `Deref<Target = Context>`로 기존 메서드를 모두 물려받는다. **비-durable 핸들러에서는 `DurableContext`를 얻을 수 없다**(타입으로 막는다).

### 와이어 매핑
- 등록: `CreateTaskOpts.is_durable`(**필드 14**, bool) — `api-contracts/v1/workflows.proto:195`. `slot_requests`(**필드 15**, `map<string,int32>`) — `:196`. durable 작업의 기본값은 `{"durable": 1}`, 일반은 `{"default": 1}` — `sdks/python/hatchet_sdk/runnables/task.py:183-185`. 워커 `Register.slot_config`의 기본값: `default`가 필요하면 100, `durable`이 필요하면 **1000** — `sdks/go/client.go:478-491`(`slotConfig[slotTypeDurable] = 1000`), 슬롯 타입 이름 상수는 `sdks/go/client.go:189-190`.
- 서비스: `/v1.V1Dispatcher/DurableTask`(양방향 스트림) — `api-contracts/v1/dispatcher.proto:10-11`. **이 서비스를 처음 쓰므로 `crates/hatchet-proto/tests/grpc_paths.rs`에 `/v1.V1Dispatcher/DurableTask`·`/v1.V1Dispatcher/RegisterDurableEvent`·`/v1.V1Dispatcher/ListenForDurableEvent` 경로 테스트를 추가한다**(이월 항목).
- 요청 oneof `DurableTaskRequest.message` — `:143-153`:
  1. `register_worker` = `DurableTaskRequestRegisterWorker{worker_id}` — `:18-20`. 스트림을 연 뒤 **가장 먼저** 보낸다. 응답은 `DurableTaskResponseRegisterWorker{worker_id}` — `:22-24`.
  2. `memo` = `DurableTaskMemoRequest{invocation_count=1, durable_task_external_id=2, key=3 (bytes), payload=4 (optional bytes)}` — `:99-112`. `payload`를 비워 보내면 "메모가 있는지 조회"다(`:110-111` 주석).
  3. `trigger_runs` = `DurableTaskTriggerRunsRequest{invocation_count, durable_task_external_id, trigger_opts=3 (repeated TriggerWorkflowRequest)}` — `:114-124`. (P7)
  4. `wait_for` = `DurableTaskWaitForRequest{invocation_count, durable_task_external_id, wait_for_conditions=3 (optional DurableEventListenerConditions), label=4 (optional string)}` — `:126-141`.
  5. `evict_invocation` = `DurableTaskEvictInvocationRequest{invocation_count, durable_task_external_id, reason}` — `:62-66`. (P7)
  6. `worker_status` = `DurableTaskWorkerStatusRequest{worker_id, waiting_entries=2 (repeated DurableTaskAwaitedCompletedEntry)}` — `:88-91`, 항목은 `{durable_task_external_id, branch_id, node_id, invocation_count}` — `:74-79`. 재연결 뒤 "나는 아직 이것들을 기다리는 중"을 알린다.
  7. `complete_memo` = `DurableTaskCompleteMemoRequest{ref, payload, memo_key}` — `:93-97`.
- 응답 oneof `DurableTaskResponse.message` — `:166-177`: `register_worker`, `memo_ack`(`DurableTaskEventMemoAckResponse{ref, memo_already_existed=2, memo_result_payload=3 (optional bytes)}` `:39-43`), `trigger_runs_ack`(`:45-49`), `wait_for_ack`(`:51-53`), `entry_completed`(`DurableTaskEventLogEntryCompletedResponse{ref, payload=2 (bytes), is_failure=3, error_message=4}` `:55-60`), `error`(`DurableTaskErrorResponse{ref, error_type, error_message}` `:160-164`; `enum DurableTaskErrorType { UNSPECIFIED=0, NONDETERMINISM=1 }` `:155-158`), `eviction_ack`(`:69-72`), `server_evict`(`DurableTaskServerEvictNotice{durable_task_external_id, invocation_count, reason}` `:82-86`).
- 이벤트 로그 엔트리 식별자 `DurableEventLogEntryRef{durable_task_external_id=1, invocation_count=2, branch_id=3 (int64), node_id=4 (int64)}` — `:26-31`. **`node_id`가 결정성의 축이다**: 핸들러가 durable 지점을 지날 때마다 SDK가 `node_id`를 하나씩 매긴다. 재실행(`invocation_count`가 증가한 새 시도)에서 같은 순서로 같은 `node_id`에 같은 종류의 요청이 와야 하고, 아니면 서버가 `DurableTaskErrorType::NONDETERMINISM`을 돌려준다(Python은 이것을 `NonDeterminismError`로 올린다 — `sdks/python/hatchet_sdk/exceptions.py:8-15`).
- `invocation_count`는 **`AssignedAction.durable_task_invocation_count`(필드 21, optional int32)**로 워커에 내려온다 — `api-contracts/dispatcher/dispatcher.proto:196`. durable 작업이면 반드시 있다(같은 줄 주석).
- durable sleep / wait-for-event는 **`wait_for`** 요청 하나로 표현한다. 조건은 `DurableEventListenerConditions{sleep_conditions=1, user_event_conditions=2}` — `api-contracts/v1/shared/condition.proto:46-49`(P2에서 만든 조건 변환을 그대로 재사용한다. **`parent_override_conditions`는 없다**). `sleep_for(d)`는 `SleepMatchCondition` 하나, `wait_for_event(k)`는 `UserEventMatchCondition` 하나(네임스페이스 적용)로 만든다. `label`(`:138-140`)은 대시보드 표시용 문자열 — `wait_for_labeled`가 채운다.
- `now()`/`sleep_until()`은 **`memo`로 결정적 시각을 고정**한 뒤 계산한다(Python의 `_now` → `MemoNowResult`, `aio_sleep_until` — `sdks/python/hatchet_sdk/context/context.py:1195, 1212`).
- 레거시 경로 `RegisterDurableEvent`/`ListenForDurableEvent`(`api-contracts/v1/dispatcher.proto:13-15`)는 proto 주석에 "NOTE: deprecated after DurableEventLog is implemented"라고 적혀 있다. **쓰지 않는다.** v0.80.0이 `DurableTask` 스트림을 지원하지 않으면 그때만 대안으로 검토한다(위험 참조).

### 엔진 버전 게이팅
- 설계 §2가 "DurableTask 스트림은 v0.80.0+"라고 적었고, Go·Python이 durable **eviction**에 대해 두는 게이트가 `v0.80.0`이다 — `sdks/go/engine_version.go:17`(`DurableEviction: "v0.80.0"`), `sdks/python/hatchet_sdk/engine_version.py:8`. 즉 **durable 자체는 v0.80.0에서 되어야 한다.** 합격 기준에서 두 버전 모두 검증한다.
- Go·Python 모두 durable 작업 등록 자체에는 게이트를 두지 않는다. hatchet-rs도 두지 않되, v0.80.0에서 `Unimplemented`가 나오면 그때 `MIN_ENGINE_VERSION`보다 높은 기능 게이트를 만든다.

### 목 엔진 확장
`hatchet-testkit`에 `V1Dispatcher` 서버를 새로 구현한다. 이 단계에서 목 엔진이 가장 많이 자란다.
- `MockEngine`이 `DurableTask` 양방향 스트림을 받고, 테스트가 요청을 `requests_to::<DurableTaskRequest>("DurableTask")`로 본다.
- `MockEngine::durable_respond(|req| -> Option<DurableTaskResponse>)` — 요청에 대한 응답 규칙을 테스트가 꽂는다(기본 규칙: `register_worker`엔 `register_worker`, `wait_for`엔 `wait_for_ack`, `memo`엔 `memo_ack{memo_already_existed:false}`).
- `MockEngine::complete_durable_entry(ref, payload, is_failure)` — `entry_completed`를 밀어 넣는다.
- `MockEngine::durable_nondeterminism(ref, message)`, `MockEngine::server_evict(id, invocation_count, reason)`.
- `MockEngine::disconnect_durable_stream()`.

### 합격 기준
1. 단위: `durable_handler`로 만든 작업의 `CreateTaskOpts`에 `is_durable: true`, `slot_requests: {"durable": 1}`. 워커의 `Register.slot_config`가 `{"durable": 1000}`(durable만 등록 시) 또는 `{"default": N, "durable": 1000}`.
2. 목 서버: 워커가 `DurableTask` 스트림을 열고 **첫 메시지로 `register_worker{worker_id}`**를 보낸다. 스트림을 끊으면 재연결하고 다시 `register_worker`를 보낸다(`ListenV2`와 달리 매번 보낸다).
3. 목 서버: `ctx.sleep_for(30s)` → `wait_for{invocation_count, durable_task_external_id, wait_for_conditions{sleep_conditions:[{sleep_for:"30s"}]}}`가 나가고, `wait_for_ack` 뒤 핸들러가 **멈춰 있다가** `entry_completed`를 받으면 이어 간다.
4. 목 서버: `ctx.wait_for_event("go")`(네임스페이스 `dev`) → `user_event_conditions[0].user_event_key == "dev_go"`.
5. 목 서버: `ctx.memo("k", f)` → `memo{key:"k", payload:Some(..)}`가 나가고, `memo_ack{memo_already_existed:true, memo_result_payload:Some(p)}`가 오면 **`f`를 호출하지 않고** `p`를 역직렬화해 돌려준다.
6. 목 서버: 같은 durable 실행에서 `node_id`가 0부터 순차 증가하고, 한 스트림에 여러 durable 작업이 있어도 `durable_task_external_id`별로 독립적으로 센다.
7. 목 서버: `error{error_type: NONDETERMINISM}` → 핸들러가 `Error::Nondeterminism`으로 실패하고, 작업은 **재시도 불가**(`should_not_retry=true`)로 FAILED 보고된다.
8. 목 서버: `server_evict` → 해당 invocation의 핸들러가 취소되고 완료·실패 이벤트를 보내지 않는다(취소와 같은 규칙).
9. 통합(**v0.80.0·v0.107.0 둘 다**): durable 작업이 `sleep_for(5s)` 뒤 완료한다. 대기 중 워커를 재시작해도(스트림 재연결) 완료된다.
10. 통합(**v0.80.0·v0.107.0 둘 다**): durable 작업이 `wait_for_event("approve")`에서 멈췄다가 `events().push("approve", ..)` 뒤 이벤트 payload를 받아 완료한다.
11. 통합(**v0.107.0**): 대기 중 워커 프로세스를 죽였다가 다시 띄우면 **처음부터 재실행되지만 `memo`와 완료된 `wait_for`는 다시 기다리지 않는다**(로그 재생).
12. 예제 추가: `examples/durable_approval.rs`.

### 참고 소스
`api-contracts/v1/dispatcher.proto` 전체; `api-contracts/v1/shared/condition.proto:46-49`; `api-contracts/v1/workflows.proto:195-196`; `api-contracts/dispatcher/dispatcher.proto:196`; `sdks/python/hatchet_sdk/context/context.py:817-1230`; `sdks/python/hatchet_sdk/exceptions.py:8-20`; `sdks/go/client.go:189-190, 440-491`; `sdks/go/internal/task/task.go`.

### 위험/미지수
- **`node_id`·`branch_id`를 SDK가 어떻게 매기는지가 proto에 없다.** 0부터인지 1부터인지, `branch_id`가 언제 갈라지는지(`BranchDurableTask` RPC — `api-contracts/v1/workflows.proto:18, 59-69` — 는 명시적 분기용으로 보인다), 한 스트림에 여러 작업이 섞일 때의 규칙 — 전부 추정이다. **이 단계 전에 실제 엔진 스파이크가 반드시 필요하다**: Python SDK 컨테이너로 durable 작업을 돌리며 `DurableTask` 스트림을 프록시로 덤프해 실제 값을 본다(코드 복사가 아니라 와이어 관찰). 이것 없이 P6 계획을 신뢰하면 안 된다.
- **durable 대기는 P2의 `Condition`을 다시 쓴다.** `DurableEventListenerConditions`(`api-contracts/v1/shared/condition.proto:46-49`)는 sleep·사용자 이벤트 조건을 그대로 받고 `pkg/worker/context.go:1186`이 `conditions.ToPB(v1.Action_CREATE)`로 만든다 — 공개 타입을 새로 만들지 말고 `Condition`에 `ConditionAction::Create` 경로와 별도 매핑 함수를 더한다(작업 조건의 짝맞춤 규칙은 durable 대기에 적용하면 안 된다). P2에서 실측한 사실 둘을 전제로 한다: **작업 조건에서는 엔진이 이벤트 페이로드를 워커에 주지 않는다**(그래서 `Context::trigger_data`가 없다) — durable 이벤트 대기는 값을 돌려주는지 **반드시 스파이크에서 먼저 확인한다**(Go의 `WaitResult`는 조건의 readable key — 이벤트 키나 `"sleep:<duration>"` — 별로 매칭된 페이로드를 준다: `pkg/worker/context.go:1034-1051`). 그리고 1초 이하 sleep 조건은 믿을 수 없다(테스트는 5초 이상).
- **`wait_for`와 `entry_completed`의 짝맞춤**: 응답의 `ref`만으로 어떤 대기가 풀렸는지 구분되는지, 여러 `wait_for`가 동시에 떠 있을 수 있는지 미확인.
- **`worker_status`를 언제 보내야 하는지** 미확인(주기적? 재연결 직후만?). 안 보내면 서버가 대기를 잃어버릴 수 있다.
- durable 핸들러가 재실행될 때 "이미 한 일을 건너뛰는" 책임이 SDK에 있으므로, Rust의 `Future`가 중간에서 취소되는 모양(`server_evict`)과 재생이 섞이면 미묘한 버그가 나기 쉽다. 이 단계는 **테스트를 목 서버 중심으로 두껍게** 쌓는다.
- v0.80.0이 `DurableTask`의 일부 oneof 분기(예: `complete_memo`, `worker_status`)를 모를 수 있다. 버전별 능력 표를 만들 준비를 한다.

---

## P7. durable 확장 — 하위 실행 spawn, eviction policy — **완료 (2026-09-22)**

> **계획과 달라진 점.** `spawn`의 엔진 최소 버전은 **Go보다 높다**
> (`DURABLE_SPAWN_MIN_ENGINE_VERSION = "v0.85.0"`, `MIN_ENGINE_VERSION`
> v0.80.0보다 위): Go는 `DurableEvictionSupported()`(v0.80.0)로만 가르지만,
> 이 저장소가 실측한 v0.80.0의 `trigger_runs`는 스트림을 깨뜨리지 않고
> **`workflow_run_external_id`를 빈 채로 ack한다**(P6이 남긴 "스트림이
> 깨진다"는 실측이 정정되었다) — 그래도 빈 id로는 어떤 run을 시작했는지 알
> 수 없으므로, 그 값을 채우는 것이 실측된 가장 오래된 버전(v0.85.0; v0.81–
> v0.84는 미실측)에 게이트를 두고 미만이면 요청을 만들지도 않고
> `Error::UnsupportedFeature`로 거절한다. `eviction_ack`는 `ref`가 없어서
> **자기 표**를 따로 둔다(기존 ack 표는 `(task, invocation)` 하나뿐이라 다른
> 요청과 자리를 다툰다). 자식의 대기자는 `result()`가 아니라 **spawn
> 시점에** 등록한다 — 완료 버퍼가 10초뿐이라, 자식 여럿을 순서대로 기다리면
> 앞선 자식이 오래 걸릴 때 뒤의 완료를 놓친다 — 그래서
> `DurableRunHandle::result`는 `self`를 받는다(대기가 이미 등록되어 있고
> 한 번만 온다). 쫓겨난 작업의 상태는 **`EVICTED`가 아니라 `RUNNING`이고
> `is_evicted`만 참**이다(proto 주석 실측, 계획의 서술을 정정). eviction의
> 버전 게이트는 `EVICTION_MIN_ENGINE_VERSION`이 `MIN_ENGINE_VERSION`과 같은
> 값이라 **구조적으로 도달 불가**다 — `WorkerBuilder::build`가 그보다 낮은
> 엔진을 이미 거절하므로, "경고 후 무시" 코드는 판정 함수 하나로만 남고
> 실행되는 일이 없다(합격 기준 5를 이에 맞춰 다시 썼다). 정상 종료는 **대기
> 중인 durable 실행을 쫓아내지 않는다** — Go의 `EvictAllWaiting`과 달리,
> 이 SDK의 정상 종료는 진행 중인 작업을 기다린다는 기존 원칙과 한 몸이다.
> Task 0의 결론 요지: (a)–(b) 결정성은 **노드 위치** 축이다(같은 위치의
> replay는 `child_index`를 바꿔도 같은 run id를 돌려받았다); (c) 자식의
> 결과는 봉투 없이 페이로드 그대로 오고, 실패는 `is_failure`+
> `error_message`로 오지만 **v0.80.0은 실패한 자식을 빈 페이로드의 성공으로
> 보낸다**; (d) `RestoreEvictedTask`는 실제로 작동해 `RunsClient::restore_evicted`로
> 노출했다(`requeued`는 항상 `true`라 증거가 되지 않는다); (e)–(f) spawn
> 게이트는 v0.85.0; (g) `server_evict`는 P6·P7 모두 관찰하지 못했다.

### 목표
durable 작업에서 하위 실행을 결정적으로 띄우고 결과를 기다린다. 대기 중인 durable 작업이 슬롯을 물고 있지 않도록 eviction을 다룬다.

### 산출물

```rust
impl DurableContext {
    /// 결정적 하위 실행. 같은 지점에서 재실행하면 같은 실행을 다시 쓴다.
    pub async fn spawn<I, O>(&self, task: &Task<I, O>, input: &I, opts: RunOpts) -> Result<DurableRunHandle<O>>;
    pub async fn spawn_many<I, O>(&self, task: &Task<I, O>, inputs: &[I], opts: RunOpts) -> Result<Vec<DurableRunHandle<O>>>;
}
pub struct DurableRunHandle<O> { /* run id + ref */ }
impl<O: DeserializeOwned> DurableRunHandle<O> {
    pub fn run_id(&self) -> &str;
    pub async fn result(self) -> Result<O>;
}

pub struct EvictionPolicy { /* ttl, allow_capacity_eviction, priority */ }
impl EvictionPolicy {
    pub fn ttl(d: Duration) -> Self;                       // 기본 15분
    pub fn allow_capacity_eviction(self, yes: bool) -> Self; // 기본 true
    pub fn priority(self, p: i32) -> Self;                 // 낮을수록 먼저 (기본 0)
}
impl<I, O> TaskBuilder<I, O> { pub fn eviction_policy(self, p: EvictionPolicy) -> Self; }
```

### 와이어 매핑
- 하위 실행: `DurableTaskTriggerRunsRequest{invocation_count, durable_task_external_id, trigger_opts (repeated TriggerWorkflowRequest)}` — `api-contracts/v1/dispatcher.proto:114-124`. 응답 `DurableTaskEventTriggerRunsAckResponse{durable_task_external_id, invocation_count, run_entries (repeated DurableTaskRunAckEntry)}` — `:45-49`, 항목은 `{node_id, branch_id, workflow_run_external_id}` — `:33-37`. **재실행 시 서버가 같은 `workflow_run_external_id`를 돌려주는 것이 결정성의 핵심**이다.
- `TriggerWorkflowRequest`는 MVP에서 쓰는 것과 같은 메시지(`api-contracts/v1/shared/trigger.proto:43-77`)이므로 `RunOpts` 변환을 재사용한다. 하위 실행의 `parent_id`·`parent_task_run_external_id`·`child_index`·`child_key`(`:50-63`)는 SDK가 채운다.
- 결과 대기: 띄운 뒤 `wait_for`로 기다리는 것이 아니라 **`entry_completed`** 응답으로 온다(`DurableTaskEventLogEntryCompletedResponse{ref, payload, is_failure, error_message}` — `:55-60`). Python은 `_spawn_children_no_wait` → `_aio_result_for_spawned_child` 순서다 — `sdks/python/hatchet_sdk/context/context.py:1036, 1073`.
- **eviction policy는 와이어 메시지가 아니라 워커 쪽 정책이다.** Go는 `EvictionPolicy{TTL, AllowCapacityEviction, Priority}`를 SDK 안에 들고(`sdks/go/eviction_policy.go:5-25`, 기본값 `TTL: 15분, AllowCapacityEviction: true, Priority: 0` — `:20-25`), 관리자(`sdks/go/internal/eviction/manager.go`)가 조건을 만족하면 워커가 **스스로** `evict_invocation`(`api-contracts/v1/dispatcher.proto:62-66`)을 보내고 `eviction_ack`(`:69-72`)를 받은 뒤 해당 실행을 취소해 슬롯을 비운다. 반대 방향은 서버가 보내는 `server_evict`(`:82-86`, P6에서 처리).
- 쫓겨난 작업이 돌아오는 경로: `/Dispatcher/RestoreEvictedTask` — `api-contracts/dispatcher/dispatcher.proto:39`, `RestoreEvictedTaskRequest{task_run_external_id}` / `RestoreEvictedTaskResponse{requeued}` — `:490-496`. 그리고 상태는 `RunStatus::EVICTED`(`api-contracts/v1/workflows.proto:92`)와 `TaskRunDetail.is_evicted`(`:225`)로 보인다(P4의 `details()`가 이미 읽는다).
- **eviction은 v0.80.0+**: Go `MinEngineVersion.DurableEviction = "v0.80.0"` — `sdks/go/engine_version.go:17`, Python 동일 — `sdks/python/hatchet_sdk/engine_version.py:8`.

### 엔진 버전 게이팅
- eviction: Go·Python 모두 **오류가 아니라 경고 후 정책 무시**다 — `sdks/go/client.go:496-550`(`checkEvictionSupport`: 엔진 버전을 못 읽으면 검사 생략, 낮으면 warn 로그 + `w.evictionPolicies`를 비운다). 주석이 "Matches the Python SDK's `_check_eviction_support` behavior: we warn instead of failing so that older engines continue to function"이라고 명시한다. **hatchet-rs도 같게 한다**(`tracing::warn!` + 정책 무시). 최소 엔진이 v0.80.0이므로 실제로는 거의 발동하지 않지만, 게이트 코드와 테스트는 둔다.
- 하위 실행 spawn은 P6과 같은 게이트(없음).

### 목 엔진 확장
- P6의 `durable_respond`에 `trigger_runs` 규칙 추가: `MockEngine::durable_trigger_run_ids(ids)`로 ack에 실릴 `workflow_run_external_id`를 고정.
- `MockEngine::expect_evict_invocation()` — 워커가 보낸 `evict_invocation`을 기다렸다가 `eviction_ack`로 답한다.
- `Dispatcher/RestoreEvictedTask` 핸들러 기록.

### 합격 기준
1. 목 서버: `ctx.spawn(&child, &input, opts)` → `trigger_runs{trigger_opts:[TriggerWorkflowRequest{name:"dev_child", parent_id:..., parent_task_run_external_id:..., child_index:0}]}`. 두 번째 spawn의 `child_index`는 1.
2. 목 서버: `trigger_runs_ack`의 `workflow_run_external_id`가 `DurableRunHandle::run_id()`로 나온다.
3. 목 서버: `handle.result().await` → `entry_completed{payload}`가 올 때까지 대기하고, `is_failure:true`면 `error_message`를 담은 오류.
4. 목 서버: `eviction_policy(ttl(1s))`를 단 durable 작업이 1초 넘게 `wait_for`에 머물면 워커가 `evict_invocation`을 보내고, `eviction_ack` 뒤 **로컬 슬롯이 비워지고** 그 실행의 핸들러가 취소된다.
5. 목 서버: 엔진 버전을 `"v0.79.0"`으로 설정하면(이미 있는 `set_version`) eviction 정책이 무시되고 `evict_invocation`이 나가지 않으며 경고가 남는다. 워커는 정상 동작한다.
6. 통합(**v0.80.0·v0.107.0 둘 다**): durable 부모가 자식 작업 셋을 spawn하고 세 결과를 모두 모아 완료한다.
7. 통합(**v0.107.0**): durable 작업이 긴 `wait_for_event`에서 eviction TTL을 넘겨 쫓겨나고(`details()`의 `is_evicted == true`), 이벤트가 오면 다시 배정되어 완료한다.
8. 통합(**v0.80.0·v0.107.0 둘 다**): durable 슬롯 1인 워커에 durable 작업 둘 → eviction 없이는 하나씩, eviction 정책이 있으면 대기 중인 쪽이 쫓겨나 둘 다 진행한다.

### 참고 소스
`api-contracts/v1/dispatcher.proto:33-49, 62-72, 82-86, 114-124`; `api-contracts/dispatcher/dispatcher.proto:39, 490-496`; `sdks/go/eviction_policy.go`; `sdks/go/internal/eviction/manager.go`; `sdks/go/client.go:440-560`; `sdks/go/durable_child.go`; `sdks/python/hatchet_sdk/context/context.py:1036-1160`; `sdks/python/hatchet_sdk/exceptions.py:215-225`.

### 위험/미지수
- **`spawn`의 재실행 결정성이 `child_index`에 달려 있는지 `node_id`에 달려 있는지 모른다.** 재실행에서 `child_index`를 다시 0부터 세지 않으면 중복 실행이 생긴다. P6 스파이크에서 함께 관찰한다.
- **eviction 판정 규칙**(TTL을 무엇부터 재는지, `AllowCapacityEviction`이 "durable 슬롯이 꽉 찼을 때"를 어떻게 아는지)이 Go의 `internal/eviction`에만 있고 와이어에는 없다. 코드를 복사하지 않고 동작만 따라 만들어야 하므로, **관찰 스파이크**(Python SDK로 eviction을 유도하고 `evict_invocation`이 언제 나가는지 덤프)가 필요하다.
- `RestoreEvictedTask`를 누가 부르는지(워커? 클라이언트?) 미확인. `requeued` 응답의 의미도 추정이다.
- durable 슬롯 기본 1000은 "슬롯이 사실상 무제한"이라는 뜻이라, eviction 테스트를 하려면 `durable_slots(1)`로 좁혀야 한다.
- **`trigger_runs`는 v0.80.0에서 `Unimplemented`가 아니라 스트림 전체를 `Internal` 오류로 깨뜨린다**(P6 Task 0 결론 (h), 실측). v0.107.0은 정상적으로 `trigger_runs_ack`를 준다. `spawn`/`spawn_many`는 **반드시 엔진 버전으로 게이트해야 한다** — 게이트가 없으면 v0.80.0의 워커는 첫 `spawn` 호출에서 durable 스트림 전체를 잃는다(그 워커의 durable 작업이 전부 멈춘다). 이 게이트는 eviction 게이트(경고 후 무시)와 다른 종류다: 실패가 조용하지 않고 스트림을 죽이므로, `MIN_ENGINE_VERSION`(v0.80.0)보다 **높은** 별도 버전을 요구하고 미만이면 명확한 오류로 거부해야 한다(정확한 임계값은 P7 Task 0에서 실측).
- **`server_evict`를 실제로 유발하는 조건은 여전히 모른다**(P6 Task 0, 두 버전 모두 여러 프로브로 관찰 시도했으나 한 번도 오지 않았다 — carryover `## P6 이후` 참조). P7의 eviction 스파이크는 이 분기를 proto/목뿐 아니라 **실제 엔진에서** 한 번은 재현해야 한다.

---

## P8. 배치 작업 — **완료 (2026-09-23)**

> **계획과 달라진 점(요약):** 최소 엔진 버전은 계획의 `v0.88.1`이 아니라 **`v0.98.0`**이다 — 실제로 열한 개 태그(v0.80.0부터 v0.107.0까지)를 실측해 보니 v0.80.0–v0.97.0은 `batch` 필드를 받아들이고도 조용히 무시하고 실행을 하나씩 배정했고, v0.98.0부터 실제로 묶었다; 공식 Python SDK가 적어 둔 `v0.88.1`은 어디서도 읽히지 않는 죽은 상수였다. 핸들러가 빠뜨린 항목은 **그 항목만** 실패로 보고하고 나머지는 그대로 성공시킨다 — Go·Python은 하나라도 빠지면 핸들러가 만든 출력까지 통째로 버리고 배치 전체를 실패시킨다. `retries`가 붙은 배치 작업은 등록 단계에서 `Error::InvalidDeclaration`으로 거절한다 — 두 공식 SDK는 말없이 0으로 덮어쓴다. `broadcast_output`에는 공개 손잡이를 두지 않았다: `batch_handler`/`batch_broadcast_handler` 중 어느 빌더 메서드를 썼는지가 그 값을 정하므로, 핸들러의 반환 타입과 등록이 어긋날 수 없다. 배치+durable은 애초에 타입으로 불가능하다(서로 다른 빌더 메서드). 항목에는 `retry_count`를 싣지 않는다 — 배치 항목의 재시도는 SDK가 거절하는 경로라 의미가 없다. 워커의 실행 장부 키는 `batch:<batch_id>`다(단일 실행의 `task_run_id`와 절대 충돌하지 않도록, 그리고 항목 하나만 취소하는 경로가 없다는 것을 그 자체로 드러내도록). CI 매트릭스는 계획대로 두 버전(v0.80.0, v0.107.0)만 쓴다 — v0.98.0 자체를 세 번째 버전으로 켤 필요는 없었다: 기준 8(배치가 되는 것)은 v0.107.0이, 기준 9(게이트)는 v0.80.0이 각각 증명한다. Task 0 스파이크 결론 (a)–(g) 요지: (a) 항목 스키마는 전체 액션 페이로드를 `payload` 아래 그대로 싣는다, (b) 항목은 `map<task run id, {payload, workflow_run_id}>`, (c) 배정된 액션의 모든 스칼라 식별자(태스크/워크플로/잡 run id 등)는 빈 문자열이고 `batch_size`/`batch_index`는 항상 `None`, (d) 그룹 키는 각 항목 입력에 대한 CEL이고 평가값이 `batch_key()`, (e) 트리거 사유는 사람이 읽는 문자열("batch size threshold N reached"/"batch max interval Ns elapsed")이다, (f) 핸들러가 보고하지 않은 항목은 엔진이 영원히 `Running`으로 남긴다(148초 관찰, 재배정 없음) — 그래서 SDK가 반드시 실패로 채워 보고해야 한다, (g) 엔진은 배치 항목에도 `retries`를 실제로 존중한다(재시도된 항목은 새 `batch_id`의 단일 항목 `START_BATCH`로 돌아온다), 하지만 SDK는 그 선언 자체를 정책으로 막는다.

### 목표
같은 작업의 여러 실행을 엔진이 모아 한 번에 워커로 보내고, 워커가 한 핸들러 호출로 처리한 뒤 항목별로 결과를 보고한다.

### 산출물

```rust
pub struct BatchConfig { /* max_size, max_interval, group_key, group_max_runs, broadcast_output */ }
impl BatchConfig {
    pub fn max_size(n: u32) -> Self;
    pub fn max_interval(self, d: Duration) -> Self;
    pub fn group_key(self, cel: impl Into<String>) -> Self;
    pub fn group_max_runs(self, n: u32) -> Self;
}

impl<I, O> TaskBuilder<I, O> {
    /// 항목별 출력: 핸들러가 BatchInput을 받아 항목 id → 출력 맵을 돌려준다.
    pub fn batch_handler<F, Fut>(self, cfg: BatchConfig, handler: F) -> Task<I, O>
    where F: Fn(Context, BatchInput<I>) -> Fut + Send + Sync + 'static,
          Fut: Future<Output = Result<BatchOutput<O>, TaskError>> + Send;
    /// 공통 출력: 하나의 값을 모든 항목에 뿌린다 (broadcast_output = true).
    pub fn batch_broadcast_handler<F, Fut>(self, cfg: BatchConfig, handler: F) -> Task<I, O>
    where F: Fn(Context, BatchInput<I>) -> Fut + Send + Sync + 'static,
          Fut: Future<Output = Result<O, TaskError>> + Send;
}

pub struct BatchInput<I> { /* id -> (input, workflow_run_id) */ }
impl<I> BatchInput<I> {
    pub fn len(&self) -> usize;
    pub fn iter(&self) -> impl Iterator<Item = (&BatchMemberId, &I)>;
    pub fn batch_id(&self) -> Option<&str>;
    pub fn batch_key(&self) -> Option<&str>;
    pub fn trigger_reason(&self) -> Option<&str>;
    pub fn expected_size(&self) -> Option<i32>;
}
pub struct BatchOutput<O>(BTreeMap<BatchMemberId, Result<O, TaskError>>);
pub type BatchMemberId = String;   // 항목의 task run external id
```

### 와이어 매핑
- 등록: `CreateTaskOpts.batch`(**필드 16**, `optional TaskBatchConfig`) — `api-contracts/v1/workflows.proto:197`. `TaskBatchConfig{ batch_max_size=1 (int32, 필수), batch_max_interval_ms=2 (optional int32), batch_group_key=3 (optional string), batch_group_max_runs=4 (optional int32), broadcast_output=5 (optional bool) }` — `:172-178`. `broadcast_output`이 false(기본)면 핸들러가 "step run id별 dict"를 돌려준다(`:177` 주석).
- 배정: `AssignedAction.action_type == START_BATCH`(**enum 값 3**) — `api-contracts/dispatcher/dispatcher.proto:127-132`. 함께 오는 필드: `batchId`(24, `:205`), `batchSize`(25, `:208`), `batchIndex`(26, `:211`), `batchStartPayload`(27, `:214`), `batchKey`(28, `:217`). `BatchStartPayload{triggerReason=1, triggerTime=2 (Timestamp), expectedSize=3}` — `:220-224`. **필드 이름이 camelCase**라 prost가 `batch_id`·`batch_start_payload`로 바꿔 준다(생성 코드에서 확인할 것).
- 항목들은 **`action_payload`에 JSON으로** 온다: `START_BATCH`일 때 `action_payload`를 `map<항목 id, {payload, workflow_run_id}>`로 파싱한다 — `pkg/client/action_listener.go:272-278`(`json.Unmarshal([]byte(assignedAction.ActionPayload), &items)`), 항목 타입은 `pkg/client/dispatcher.go:96-99`(`BatchItemData{Payload BatchItemPayload; WorkflowRunId string}`, JSON 키 `payload`·`workflow_run_id`). 맵의 **키가 항목의 task run external id**다 — `pkg/client/dispatcher.go:202-204`.
- 보고: `/Dispatcher/SendBatchActionEvent` — `api-contracts/dispatcher/dispatcher.proto:27`. `BatchActionEvent{ worker_id=1, job_id=2, action_id=3, batch_id=4 (optional), event_timestamp=5, event_type=6 (StepActionEventType), items=7 (repeated BatchActionEventItem) }` — `:328-348`. `BatchActionEventItem{ task_run_external_id=1, event_payload=2 (string), retry_count=3 (optional), should_not_retry=4 (optional) }` — `:314-326`. **`event_type`은 배치 전체에 하나**이므로(`:344-345` 주석 "applies uniformly to every item in this batch") 성공과 실패가 섞이면 **STARTED 한 번, COMPLETED 한 묶음, FAILED 한 묶음**으로 두 번 보낸다. Go도 STARTED를 모든 항목에 대해 한 번 보내고(`pkg/worker/worker.go:859-886`) 실패 묶음을 따로 보낸다(`:1025-1034`).
- `broadcast_output`이면 같은 `event_payload`를 모든 항목에 넣는다(`pkg/worker/worker.go:859-862` 주석).

### 엔진 버전 게이팅
**배치는 v0.88.1 이상이다** — `sdks/python/hatchet_sdk/engine_version.py:10`(`BATCHING = "v0.88.1"`). 즉 **v0.80.0에서는 쓸 수 없다.** Go에는 이 상수가 없지만(Go의 `MinEngineVersion`은 `SlotConfig`·`DurableEviction`·`Observability`만 — `sdks/go/engine_version.go:11-19`) Python이 명시하므로 Python을 따른다. `feature_versions::BATCHING = "v0.88.1"`을 두고, 배치 작업을 등록하는 워커가 그보다 낮은 엔진에 붙으면 **`WorkerBuilder::build`에서 오류**로 막는다(조용히 무시하면 실행이 영영 배정되지 않으므로 경고로는 부족하다).

### 목 엔진 확장
- `MockEngine::push_batch_action(action_id, items: BTreeMap<String, Value>, start: BatchStartPayload)` — `START_BATCH` 액션을 조립해 밀어 넣는다.
- `SendBatchActionEvent` 핸들러 기록.

### 합격 기준
1. 단위: `batch_handler(BatchConfig::max_size(10).max_interval(2s).group_key("input.tenant"))` → `CreateTaskOpts.batch == Some(TaskBatchConfig{ batch_max_size: 10, batch_max_interval_ms: Some(2000), batch_group_key: Some("input.tenant"), broadcast_output: Some(false) })`. `batch_broadcast_handler`는 `broadcast_output: Some(true)`.
2. 목 서버: `START_BATCH` 액션을 밀어 넣으면 핸들러가 **한 번** 호출되고 `BatchInput`에 항목이 전부 들어 있으며 `batch_id`·`batch_key`·`expected_size`가 읽힌다.
3. 목 서버: 전부 성공 → `SendBatchActionEvent` 두 번(STARTED, COMPLETED), 각각 `items`에 모든 항목 id. `COMPLETED`의 `event_payload`는 항목별 출력 JSON.
4. 목 서버: 일부 실패 → STARTED 한 번 + COMPLETED(성공 항목) + FAILED(실패 항목) 세 번. 실패 항목의 `should_not_retry`가 `TaskError::non_retryable`에 따라 설정된다.
5. 목 서버: 핸들러가 반환한 맵에 없는 항목이 있으면 그 항목은 **FAILED**로 보고된다(조용히 빠지지 않는다).
6. 목 서버: `broadcast_output` 핸들러의 결과가 모든 항목에 같은 payload로 들어간다.
7. 목 서버: `set_version("v0.88.0")` → 배치 작업을 등록한 워커의 `build()`가 명확한 오류. `"v0.88.1"`은 통과.
8. 통합(**v0.107.0만**): `max_size(5)` 배치 작업에 5건을 트리거 → 한 번의 핸들러 호출로 5건이 처리되고 5개 실행이 각자 결과를 받는다. `max_interval`만으로도(3건만 트리거) 시간이 지나면 처리된다.
9. 통합(**v0.80.0**): 배치 작업을 등록하는 워커가 게이트 오류로 시작하지 않는다.
10. README "Not yet supported"에서 batch를 지우고 "Supported scope"에 행을 추가하며, **v0.88.1 최소 버전**을 명시한다.

### 참고 소스
`api-contracts/v1/workflows.proto:172-178, 197`; `api-contracts/dispatcher/dispatcher.proto:27, 127-132, 196-224, 314-348`; `pkg/client/action_listener.go:240-280`; `pkg/client/dispatcher.go:90-115, 195-210`; `pkg/worker/worker.go:655-670, 855-900, 1020-1045`; `pkg/worker/context.go:78-82, 421-435`; `sdks/go/batch.go`; `sdks/go/batch_task_test.go`; `sdks/python/hatchet_sdk/runnables/task.py:172-232`.

### 위험/미지수
- **`action_payload`의 배치 항목 JSON 스키마**가 Go 구조체(`BatchItemData`)에서만 보인다. `payload` 안쪽이 일반 작업의 `action_payload`와 같은 모양(`{"input", "parents", ...}`)인지, 아니면 입력만인지 미확인. → **스파이크**: 실제 엔진에서 배치를 유도해 `action_payload` 원문을 덤프한다.
- `batch_group_key`가 CEL인지 리터럴인지 proto 주석(`:175` "partition key for fairness")만으로는 불명확.
- v0.88.1 게이트 때문에 CI 통합 매트릭스에 **세 번째 버전**이 필요할 수 있다(v0.80.0 / v0.88.x / v0.107.0). 비용을 보고 v0.107.0만으로 갈지 계획 단계에서 정한다.
- `job_id`가 `BatchActionEvent`에 필수인데 `AssignedAction.job_id`를 그대로 복사하면 되는지(항목마다 다른 job인 경우) 미확인.

---

## P9. REST 관리 API — 새 크레이트 `hatchet-rest` — **완료 (2026-09-23)**

> **이 단계는 P1 이후 언제든 병렬로 진행할 수 있다.** gRPC 쪽 단계(P2–P8)와 코드가 겹치지 않는다.

> **계획과 달라진 점** (`docs/plans/2026-09-26-p9-rest.md`, `.superpowers/sdd/2026-09-26-p9-rest/progress.md`의 R1–R6에 근거 전문): OpenAPI 스펙이 저장소에 없었으므로 `vendor-protos`를 넓혀 `api-contracts/openapi/`도 수정 없이 들여오는 것부터 시작했다; 통합 하네스가 8888(REST)을 매핑하지 않아 Task 10에서 추가했다; TLS 피처는 밀레스톤이 적은 `tls-rustls`/`tls-native`가 아니라 `hatchet-client`의 기존 네 피처(`tls-ring`/`tls-aws-lc`/`tls-native-roots`/`tls-webpki-roots`)를 그대로 쓰고 `hatchet-client`가 약한 의존 피처로 전파한다(`native-tls`/OpenSSL 백엔드는 두지 않았다); 재시도는 밀레스톤이 적은 "429·5xx, 최대 5회, 상한 80초"(이것은 Go의 **gRPC** 상한)가 아니라 Go의 **REST** 정책(본문 없는 `GET`만, 429/502/503/504+전송 오류, 5회, 250 ms→5 s full jitter, `Retry-After` ≤ 5 s, 시도당 30 s) — `500`은 재시도하지 않는다; 404는 하나가 아니라 둘로 갈랐다(`{"message": ..}`형 404 → `NotFound`, 라우터형 404·501 → `NotSupportedByEngine`; `APIErrors` 본문은 상태와 무관하게 검증 오류 `Api`); `crons().create`도 `schedules().create`처럼 워크플로 이름에 네임스페이스를 붙인다(Go는 크론에 안 붙이지만 Python은 둘 다 붙인다 — 이 SDK가 워크플로 이름 전체를 소문자·네임스페이스로 등록하므로 Python을 따랐다); `Client::rest()`는 `&RestClient`가 아니라 `Result<RestClient>`(캐시됨)다; 응답 상태 이름은 `RunStatus`가 아니라 `TaskStatus`(REST에는 `EVICTED`가 없다; `TaskSummary::is_evicted`로 대신한다); `xtask`는 `hatchet-rest`에 의존하지 않고 `routes.rs`를 `#[path]`로 직접 컴파일해 읽는다(빌드 시간·의존 격리); 합격 기준 4(기본 피처에 `reqwest`가 없음)는 xtask 테스트(`dependency_tree`)로 구현했다; 37개 오퍼레이션 전부를 한 단계에서 냈다(1차/2차로 쪼개지 않았다). 실측 결론 요지 — Task 0 (a)–(i): 두 지원 버전(v0.80.0, v0.107.0) 모두 37개 전부를 서빙하고 오퍼레이션별 버전 게이트가 없다(R1); auth 실패와 라우트 없음은 둘 다 401이 아니라 403이라 구분되지 않는다(본문은 `{"message":"Please provide valid credentials"}`; R2); 삭제는 크론/스케줄/워크플로가 204, 필터/웹훅이 본문 있는 200이다(R3); 페이지네이션은 있는 곳에서는 두 버전이 같고, 없는 응답(v0.80.0의 `worker:list`, 두 버전의 `webhook:list`)만 `Option`이다(R4); 429는 실측 스파이크에서는 봤지만 Task 10의 통합 테스트에서는 한 번도 오지 않아 재시도 경로는 목으로만 검증된다(R5). Task 10 전수 표(양쪽 버전 동일) — `Ok`: 37개 중 34개. `Answered(500)`: `v1-durable-task:branch`(비-durable 작업에 보냄), `workflow:get:metrics`. `Answered(400)`: `tenant:get:queue-metrics`(엔진이 "deprecated"라 답함). `NotSupported`: 없음(R1과 일치). 상세는 `docs/plans/carryover.md`의 `## P9 이후`.

### 목표
runs·crons·schedules·workers·filters·webhooks·logs·metrics·rate limits·tenant를 다루는 REST 관리 API를 연다.

### 생성 전략 — **직접 작성한 reqwest 클라이언트(공식 SDK가 실제로 쓰는 부분집합만)**

근거:

- **스펙 크기:** `api-contracts/openapi/openapi.yaml`은 257줄짜리 색인이고 `paths/`·`components/` 아래 48개 YAML로 갈라져 있다(합계 424 KB). 경로가 **116개**, 그 대부분은 SDK와 무관한 대시보드·인증·테넌트 관리다(`/api/v1/users/login`, `/api/v1/users/google/start`, `/api/v1/tenants/{tenant}/slack/start`, `/api/v1/sns/...` 등).
- **실제로 쓰이는 범위:** Go의 feature 클라이언트가 호출하는 오퍼레이션은 **37개**다(`sdks/go/features/*.go`의 `api.*WithResponse` 전수 조사): `V1WorkflowRunGet/List/GetStatus`, `V1TaskCancel/Replay/Restore`, `V1LogLineList`, `V1FilterCreate/Get/List/Update/Delete`, `V1WebhookCreate/Get/List/Update/Delete`, `V1DurableTaskBranch`, `V1CelDebug`, `CronWorkflowList/TriggerCreate`, `WorkflowCronGet/Delete`, `ScheduledWorkflowRunCreate`, `WorkflowScheduledList/Get/Delete`, `WorkerList/Get/Update`, `WorkflowList/Delete/GetMetrics`, `RateLimitList`, `TenantGet/GetQueueMetrics/GetStepRunQueueMetrics`. Python의 `features/`도 같은 범위다.
- **저장소 제약과의 충돌:** `progenitor`는 단일 번들 스펙을 요구하고(48개 파일 `$ref` 해석을 xtask에서 먼저 해야 한다) 생성물이 매우 크며, 빌드타임 매크로 모드는 "생성 코드를 커밋한다"는 원칙과 맞지 않는다. `openapi-generator`는 Java 런타임을 요구해 `xtask`(Rust 전용) 도구 사슬을 깬다. 두 도구 모두 116개 경로 전부를 생성해 **컴파일 시간과 공개 API 표면**을 필요 이상으로 키운다.
- 따라서 **필요한 37개 오퍼레이션만 손으로 쓴다.** 요청·응답 타입은 `components/schemas`를 보고 필요한 필드만 `serde` 구조체로 옮긴다(`#[serde(default)]`와 `#[non_exhaustive]`로 스펙 변화에 견디게). 스펙과의 표류를 막기 위해 **xtask 검사**를 하나 둔다: `cargo xtask check-rest`가 `api-contracts/openapi/`를 읽어 우리가 구현한 (method, path) 쌍이 전부 스펙에 존재하는지 확인하고, 없으면 테스트가 실패한다(생성이 아니라 검증).

### 크레이트 배치와 기능 플래그
- **새 크레이트 `crates/hatchet-rest`**. `hatchet-client`에 넣지 않는 이유: `reqwest`+TLS 의존이 gRPC만 쓰는 사용자에게 강제되면 안 되고, 릴리스 주기를 분리하고 싶기 때문이다.
- `hatchet-client`는 `feature = "rest"`(기본 꺼짐)일 때만 `hatchet-rest`에 의존하고 `Client::rest() -> &RestClient`를 노출한다. 크레이트를 직접 쓰는 길(`RestClient::from_env()`)도 둔다.
- TLS: `hatchet-client`의 기존 TLS 기능 플래그와 **이름과 backend를 맞춘다** — `tls-rustls`(기본) / `tls-native`. `reqwest`는 `default-features = false`로 받고 `rustls-tls` 또는 `native-tls`를 골라 켠다. 두 크레이트가 서로 다른 TLS 스택을 링크하지 않도록 `hatchet-client`의 feature가 `hatchet-rest`의 같은 이름 feature로 전파되게 쓴다(`rest-tls-rustls = ["hatchet-rest/tls-rustls"]` 식). 의존은 `reqwest`(json, 선택한 tls만), `serde`, `serde_json`, `url`, `thiserror`, `tracing`뿐 — 새 무거운 의존을 더하지 않는다.
- 라이선스: 새 크레이트도 MIT OR Apache-2.0이고 `cargo xtask sync-package-files`가 라이선스 사본을 넣도록 목록에 추가한다.

### 기본 URL과 인증
- 순서는 gRPC와 같다: **명시 설정 > `HATCHET_CLIENT_SERVER_URL` > 토큰 클레임 `server_url`**(설계 §5.1, `pkg/client/loader/loader.go:72-98`). 클레임에도 환경변수에도 없으면 오류(`loader.go:93`의 메시지와 같은 취지).
- 인증 헤더는 gRPC와 같은 `Authorization: Bearer <token>`.
- 테넌트 id는 경로 파라미터(`/api/v1/stable/tenants/{tenant}/...`)로 들어가므로 토큰 클레임 `sub`에서 읽은 값을 기본으로 쓴다(`HATCHET_CLIENT_TENANT_ID`가 덮어쓴다).
- 재시도: gRPC의 단항 재시도와 같은 성격으로 `429`·`5xx`에만 full jitter 재시도(최대 5회, 상한 80초) — MVP의 백오프 함수를 `hatchet-rest`에서도 쓸 수 있게 작은 공용 모듈로 뺀다(또는 복제하고 테스트를 양쪽에 둔다. 의존을 늘리지 않는 쪽을 택한다).

### 공개 API 스케치

```rust
pub struct RestClient { /* base_url, token, tenant_id, http */ }
impl RestClient {
    pub fn from_env() -> Result<Self>;
    pub fn builder() -> RestClientBuilder;
    pub fn runs(&self) -> RunsApi<'_>;
    pub fn crons(&self) -> CronsApi<'_>;
    pub fn schedules(&self) -> SchedulesApi<'_>;
    pub fn workers(&self) -> WorkersApi<'_>;
    pub fn filters(&self) -> FiltersApi<'_>;
    pub fn webhooks(&self) -> WebhooksApi<'_>;
    pub fn logs(&self) -> LogsApi<'_>;
    pub fn metrics(&self) -> MetricsApi<'_>;
    pub fn rate_limits(&self) -> RateLimitsApi<'_>;
    pub fn tenant(&self) -> TenantApi<'_>;
}

impl RunsApi<'_> {
    pub async fn get(&self, run_id: &str) -> Result<WorkflowRunDetails>;
    pub async fn status(&self, run_id: &str) -> Result<RunStatus>;
    pub async fn list(&self, q: RunListQuery) -> Result<Page<WorkflowRunSummary>>;
    pub async fn cancel(&self, sel: RunSelector) -> Result<Vec<String>>;
    pub async fn replay(&self, sel: RunSelector) -> Result<Vec<String>>;
}
impl CronsApi<'_> {
    pub async fn create(&self, workflow: &str, c: CronSpec) -> Result<Cron>;   // 네임스페이스 적용
    pub async fn list(&self, q: CronListQuery) -> Result<Page<Cron>>;
    pub async fn get(&self, id: &str) -> Result<Cron>;
    pub async fn delete(&self, id: &str) -> Result<()>;
}
impl SchedulesApi<'_> {
    pub async fn create(&self, workflow: &str, at: SystemTime, s: ScheduleSpec) -> Result<Scheduled>;
    pub async fn list(&self, q: ScheduleListQuery) -> Result<Page<Scheduled>>;
    pub async fn get(&self, id: &str) -> Result<Scheduled>;
    pub async fn delete(&self, id: &str) -> Result<()>;
}
```

`Duration`·`SystemTime`을 받고 문자열은 내부에서 만든다(기존 API 스타일과 동일). cron 식만은 문자열 그대로이며 **네임스페이스를 붙이지 않는다**(설계 §5.1).

### gRPC로도 되는 것과의 관계
- **스케줄 트리거에는 gRPC 경로가 있다**: v0 `WorkflowService/ScheduleWorkflow` — `api-contracts/workflows/workflows.proto:11`, `ScheduleWorkflowRequest{name, schedules (repeated Timestamp), input, parent_id, parent_task_run_external_id, child_index, child_key, additional_metadata, priority}` — `:101` 이하. 그런데 **Go SDK는 이것을 쓰지 않고 REST `ScheduledWorkflowRunCreate`를 쓴다** (`sdks/go/features/schedules.go`). cron 생성도 마찬가지로 REST(`CronWorkflowTriggerCreate`)다. **Go를 따라 REST를 1차 경로로 삼고**, gRPC `ScheduleWorkflow`는 노출하지 않는다(`hatchet-proto`에는 이미 생성되어 있으니 필요하면 사용자가 직접 쓸 수 있다). 이 판단과 이유를 rustdoc에 적는다.
- 취소·재실행은 P4에서 gRPC로 이미 열었다. REST 쪽은 **필터가 풍부한 목록 기반 취소**(메타데이터·워크플로 이름 등)에 쓴다. 두 경로가 있다는 사실과 선택 기준을 rustdoc에 적는다.

### 통합 테스트에서 REST 포트에 닿는 법
`hatchet-integration-tests`의 하네스는 이미 hatchet-lite의 8888(API·UI)과 7077(gRPC)을 매핑한다(설계 §6). REST 테스트는 **8888의 매핑된 호스트 포트**로 `RestClient`의 base URL을 덮어쓴다 — gRPC에서 `host_port`를 덮어쓰는 것과 똑같은 이유(토큰 클레임의 `server_url`은 `http://localhost:8888`이라 컨테이너 밖에서는 맞지 않는다). 하네스에 `Engine::rest_base_url()`을 추가하고, 기존 `Engine::host_port()` 옆에 둔다. hatchet-lite는 API와 gRPC가 같은 컨테이너라 새 컨테이너는 필요 없다.

### 엔진 버전 게이팅
`/api/v1/stable/...`(v1 stable) 경로가 v0.80.0에 전부 있는지 불확실하다. 각 API 묶음마다 v0.80.0 통합 테스트를 돌려 **404/501이 나는 것만** 게이트 표에 적고 문서화한다. REST는 gRPC와 달리 버전 협상 수단이 없으므로, 404를 `Error::NotSupportedByEngine`으로 번역한다.

### 목 엔진 확장
`hatchet-testkit`은 gRPC 전용이다. REST는 **별도의 작은 HTTP 목**(`hatchet-rest`의 dev-dependency로 `wiremock` 또는 직접 만든 `hyper` 핸들러)으로 단위 테스트한다. 새 런타임 의존을 늘리지 않으려면 `hatchet-testkit`에 `http` feature를 추가해 `hyper` 기반 최소 목을 두는 쪽이 낫다 — 계획 단계에서 둘 중 하나를 고른다.

### 합격 기준
1. `cargo xtask check-rest`가 구현된 모든 (method, path)가 `api-contracts/openapi/`에 있음을 확인하고, 일부러 틀린 경로를 넣으면 실패한다.
2. 단위(HTTP 목): 각 API 묶음의 대표 호출이 올바른 method·path·쿼리·바디를 만들고 `Authorization: Bearer`를 붙인다. 404 → `NotSupportedByEngine`, 401 → 인증 오류, 429/5xx → 재시도.
3. 단위: base URL 우선순위(명시 > 환경변수 > 클레임)와 누락 시 오류.
4. 단위: 기본 feature(`rest` 꺼짐)로 `hatchet-client`가 `reqwest`를 링크하지 않는다(`cargo tree -p hatchet-client -i reqwest`가 비어 있음을 확인하는 테스트 또는 CI 단계).
5. 통합(**v0.107.0**, v0.80.0은 게이트 기록): 실행을 띄우고 `runs().get`/`status`/`list`로 조회, `cancel`·`replay`, `logs().list`로 `ctx.log` 줄 확인, `workers().list`에 우리 워커가 보임, `crons()` CRUD, `schedules()` CRUD, `filters()`·`webhooks()` CRUD, `metrics()`·`rate_limits()`·`tenant()` 조회.
6. 통합(**v0.80.0**): 위 목록에서 지원되지 않는 것이 명확한 오류로 실패하고, 그 목록이 README에 적힌다.
7. `cargo publish --dry-run --workspace`가 새 크레이트를 포함해 통과하고, `sync-package-files` 테스트가 통과한다.

### 참고 소스
`api-contracts/openapi/openapi.yaml`과 `api-contracts/openapi/paths/`·`components/`; `sdks/go/features/*.go`(특히 `runs.go`, `crons.go`, `schedules.go`, `workers.go`, `filters.go`, `webhooks.go`, `logs.go`, `metrics.go`, `ratelimits.go`, `tenant.go`, `utils.go`); `sdks/python/hatchet_sdk/features/*`; `pkg/client/loader/loader.go:72-98`.

### 위험/미지수
- **37개 오퍼레이션의 응답 스키마가 생각보다 깊을 수 있다**(중첩 `$ref`). 직접 작성이 예상보다 크면 "runs·crons·schedules·workers"를 1차로 하고 filters·webhooks·metrics를 2차로 미룬다. 크레이트 구조는 처음부터 그렇게 쪼갤 수 있게 만든다.
- 페이지네이션 규약(`limit`/`offset` vs 커서)이 묶음마다 다를 수 있다. `Page<T>`를 공통으로 두되 내부는 묶음별로.
- hatchet-lite의 8888이 UI도 겸하므로 인증 쿠키 흐름과 Bearer 토큰 흐름이 섞일 수 있다. **스파이크**: `curl -H "Authorization: Bearer $TOKEN" http://localhost:8888/api/v1/stable/tenants/$TID/workflow-runs`가 통하는지부터 확인한다.
- `check-rest`가 48개 파일의 `$ref`를 따라가야 하므로 xtask에 YAML 파서 의존(`serde_yaml` 계열)이 추가된다. xtask는 사용자 빌드에 포함되지 않으므로 허용 가능하지만, 유지보수 항목으로 기록한다.

---

## P10. OpenTelemetry (선택 기능) — **완료 (2026-09-23)**

> **계획과 달라진 점** (스파이크·구현 근거 전문은
> `.superpowers/sdd/2026-09-27-p10-otel/progress.md`의 R1–R7과
> `docs/plans/2026-09-27-p10-otel.md`): `ClientBuilder::otel`/`otel_payload_attributes`는
> 만들지 않았다 — Go에는 그런 손잡이가 없고, `hatchet.payload`도 어디에도 붙이지 않는다
> (입출력을 스팬에 남기지 않는다는 이 SDK의 원칙이 우선한다). 트리거 스팬의 속성은
> Go의 실제 셋(`instrumentor`, `hatchet.workflow_name`, `hatchet.child_workflow_run_id`/
> `hatchet.num_workflows`)만 쓴다 — 계획이 나열한 `hatchet.namespace`/`hatchet.priority`/
> `hatchet.additional_metadata`는 Go가 붙이지 않는 것으로 재확인되어 뺐다. `otel` 피처가
> 있을 때 사용자가 준 `traceparent`는 **덮어쓴다**(Go·Python과 같다) — 계획 초안의
> "덮어쓰지 않고 경고"는 뒤집었다. `hatchet.start_step_run`을 여는 Go의 실제 속성 셋에
> 맞춰 `hatchet.tenant_id`/`hatchet.worker_id`/`hatchet.workflow_run_id`/
> `hatchet.step_run_id`/`hatchet.step_id`/`hatchet.action_name`/`hatchet.step_name`/
> `hatchet.retry_count`(+있을 때 `hatchet.workflow_id`/`hatchet.workflow_version_id`/
> `hatchet.parent_workflow_run_id`/`hatchet.child_workflow_index`/`hatchet.child_workflow_key`)를
> 쓴다. Python에만 있는 `hatchet.cancel_step_run`(Go는 열지 않는다)과
> `hatchet-rest`의 `hatchet.schedule_workflow`(Go도 연다; 주입 없음)를 더했다. 기준 7의 예제는
> stdout 익스포터 대신 인메모리 익스포터로 트레이스 id를 직접 출력한다. 이벤트 푸시
> (`hatchet.push_event`/`bulk_push_event`)에도 traceparent를 주입한다. 엔진의 OTLP
> 수집기로는 기본으로 보내지 않는다(Go·Python의 계측기는 보낸다 — 의도적 차이 13번,
> `docs/plans/carryover.md`의 `## P10 이후`). 예제 이름은 `examples/otel.rs`. Task 0
> 결론 요지: 유효한 traceparent는 두 엔진 모두 바이트 그대로 왕복한다; traceparent가
> 없으면 v0.107.0은 실행 id에서 유도한 것을 스스로 채우고(재생에도 안정적) v0.80.0은
> 아무것도 채우지 않는다; 손상된 값은 v0.107.0이 일부(길이·빈 값·비문자열)는 자기 것으로
> 대체해 그 트레이스를 이어가고 일부(버전 `ff`·전부 0·대문자)는 그대로 두며,
> v0.80.0은 무엇이든 그대로 둔다 — 이 SDK의 파서는 둘 다 조용히 거부하고 새 루트를
> 연다; 이벤트의 traceparent는 그 이벤트가 트리거한 실행에 두 엔진 모두에서 닿는다;
> durable 재생은 다른 traceparent를 보내도 첫 시도가 시작한 같은 자식을 돌려받는다
> (v0.107.0에서 통합 테스트로 확인 — v0.80.0은 durable spawn 자체가 게이트 밖).

### 목표
`tracing`만 쓰던 SDK에 OTel 스팬을 더해, 트리거 → 워커 실행 → 하위 실행이 하나의 트레이스로 이어지게 한다. **선택 cargo feature**로만 켠다.

### 산출물

```rust
// Cargo.toml: [features] otel = ["dep:opentelemetry", "dep:tracing-opentelemetry"]
// 기본 꺼짐. 켜면 아래가 생긴다.

impl ClientBuilder {
    /// traceparent를 additional_metadata에 넣고, 워커가 그것을 부모로 스팬을 만든다.
    pub fn otel(self, enabled: bool) -> Self;                 // 기본 true (feature가 켜졌을 때)
    pub fn otel_payload_attributes(self, enabled: bool) -> Self;  // 기본 false (입출력은 민감할 수 있다)
}
```

공개 타입을 늘리지 않고 `tracing` 스팬에 OTel 의미 속성을 붙이는 방식을 택한다(`tracing-opentelemetry`가 그 스팬을 OTel로 옮긴다). 사용자가 exporter를 직접 구성한다 — SDK가 exporter를 만들지 않는다.

### 와이어 매핑 / 관측 규약
- **스팬 이름**(Go): `hatchet.start_step_run`, `hatchet.cancel_step_run`, `hatchet.run_workflow`, `hatchet.run_workflows`, `hatchet.schedule_workflow` — `sdks/go/opentelemetry/otel_attributes.go:41-45`. 같은 이름을 쓴다.
- **속성**(Go, `sdks/go/opentelemetry/otel_attributes.go:8-38`): `instrumentor`(값 `"hatchet"`, `:8-11`), `hatchet.namespace`, `hatchet.additional_metadata`, `hatchet.workflow_name`, `hatchet.priority`, `hatchet.payload`(`:14-18`), `hatchet.action_name`, `hatchet.step_name`, `hatchet.child_workflow_index`, `hatchet.child_workflow_key`, `hatchet.parent_workflow_run_id`, `hatchet.retry_count`, `hatchet.step_id`, `hatchet.step_run_id`, `hatchet.tenant_id`, `hatchet.worker_id`, `hatchet.workflow_id`, `hatchet.workflow_run_id`, `hatchet.workflow_version_id`(`:21-33`), `hatchet.child_workflow_run_id`, `hatchet.num_workflows`, `hatchet.trigger_at`(`:36-38`). `hatchet.payload`는 기본으로 붙이지 않는다(`otel_payload_attributes`로만).
- **traceparent 전파**: 트리거 쪽이 현재 스팬의 **W3C `traceparent`를 `additional_metadata`의 `"traceparent"` 키에 넣는다** — `sdks/go/workflow.go:29-46`(`injectTraceparentToMap`), `sdks/go/client.go:1094`, `sdks/go/workflow.go:998`. 워커 쪽 미들웨어가 `additional_metadata["traceparent"]`를 꺼내 컨텍스트를 복원하고 그 아래에 실행 스팬을 만든다 — `sdks/go/opentelemetry/middleware.go:14-40`. Python도 키 이름이 같다 — `sdks/python/hatchet_sdk/opentelemetry/instrumentor.py:143`(`OTEL_TRACEPARENT_KEY = "traceparent"`). 대량 트리거는 `hatchet.run_workflows` 스팬 하나 아래에 항목별 traceparent를 건다 — `sdks/python/hatchet_sdk/config.py:96`.
- 워커 실행 스팬은 `SpanKind::Consumer`, 트리거 스팬은 `SpanKind::Producer`(Go의 `trace.WithSpanKind(...)` — `sdks/go/workflow.go:1062-1069`).
- 엔진 쪽 관측(`Observability`)의 최소 버전은 **v0.82.0**이다 — `sdks/go/engine_version.go:18`, `sdks/python/hatchet_sdk/engine_version.py:9`. 이것은 엔진이 트레이스를 **받아 저장**하는 기능(REST `/api/v1/stable/tenants/{tenant}/traces`)의 버전이고, **SDK가 자기 트레이스를 자기 exporter로 보내는 데는 필요 없다.** 이 구분을 문서에 적는다.

### 엔진 버전 게이팅
SDK 쪽 스팬 생성·traceparent 전파는 엔진 버전과 무관하다. 엔진 트레이스 조회(P9의 REST `traces`)만 v0.82.0+로 표시한다.

### 목 엔진 확장
없음. 검증은 `tracing-subscriber`의 테스트 레이어로 스팬과 속성을 수집해 확인한다.

### 합격 기준
1. `--no-default-features`와 기본 빌드 모두에서 `opentelemetry` 의존이 **링크되지 않는다**. `--features otel`에서만 들어온다.
2. 단위: `otel` 켠 상태에서 `task.run_no_wait(..)`가 `hatchet.run_workflow` 스팬을 만들고 `instrumentor="hatchet"`, `hatchet.workflow_name`, `hatchet.namespace`, `hatchet.priority`를 붙인다.
3. 단위: 그 트리거의 `TriggerWorkflowRequest.additional_metadata` JSON에 `"traceparent"` 키가 있고 형식이 W3C(`00-<32hex>-<16hex>-<2hex>`)다. `otel` 꺼짐이면 없다.
4. 목 서버: `additional_metadata`에 traceparent가 담긴 액션을 밀어 넣으면 워커의 `hatchet.start_step_run` 스팬의 **trace id가 그 traceparent와 같다**(부모-자식 연결).
5. 단위: `otel_payload_attributes(false)`(기본)면 `hatchet.payload` 속성이 없다. 켜면 있다.
6. 통합(**v0.107.0**): 인메모리 exporter로 트리거 → 실행 → 하위 실행 세 스팬이 한 trace id로 묶인다.
7. 예제 추가: `examples/opentelemetry.rs`(stdout exporter).
8. README "Supported scope"에 행 추가, "Not yet supported"에서 OTel 삭제, feature 표에 `otel` 추가.

### 참고 소스
`sdks/go/opentelemetry/otel_attributes.go`, `middleware.go`, `instrumentor.go`, `span_processor.go`; `sdks/go/workflow.go:29-46, 990-1070`; `sdks/go/client.go:1085-1100`; `sdks/python/hatchet_sdk/opentelemetry/instrumentor.py`; `sdks/go/examples/opentelemetry_instrumentation/`.

### 위험/미지수
- `tracing-opentelemetry`와 `opentelemetry`의 버전 맞물림이 자주 깨진다. 의존 범위를 좁게 고정하고 MSRV 영향을 확인한다.
- `additional_metadata`가 사용자 값과 traceparent를 공유한다 — 사용자가 `"traceparent"` 키를 이미 쓰면 충돌한다. **사용자 값을 덮어쓰지 않고 경고**를 남기는 쪽을 택한다(Go는 덮어쓴다 — `sdks/go/workflow.go:46`. 여기서 Go와 다르게 가므로 README에 적는다).
- 대량 트리거에서 항목마다 traceparent를 만들면 메타데이터가 커진다(3 MiB 분할 기준에 영향). 분할 계산이 메타데이터를 포함하는지 확인한다.

---

## P11. 구버전 엔진(< v0.80.0) 지원 — **하지 않기로 결정 (2026-09-23)**

> **대표 결정:** 구버전 엔진은 지원하지 않는다. 지원 범위는 **Hatchet v0.80.0 이상**으로 명시하고(README "Requirements"), 그보다 낮은 엔진은 `WorkerBuilder::build`에서 명확한 오류로 거부한다(이미 그렇게 동작한다). `Listen` v1 폴백·레거시 `slots`·`START_GET_GROUP_KEY`·v0 등록 경로는 만들지 않는다. 아래 조사 내용은 기록으로만 남긴다.

> 설계 문서는 이 항목을 §1의 "MVP 이후"와 "**비목표**"에 **동시에** 올려 두었다. 그래서 조용히 빼지 않고 마지막 단계로 남겨 대표 결정을 받는다.

### 무엇이 필요한가 (조사 결과)

1. **`Listen` v1 폴백.** `/Dispatcher/Listen`(`api-contracts/dispatcher/dispatcher.proto:10`)은 `ListenV2`(`:14`)와 **요청·응답 타입이 같다**(`WorkerListenRequest` → `stream AssignedAction`). Go의 전환 방식은 아주 단순하다: v2로 시작하고, **스트림 오류가 `Unimplemented`면 전략을 v1로 바꿔 재연결**한다 — `pkg/client/action_listener.go:147-155`(`if a.listenerStrategy == ListenerStrategyV2 && status.Code(err) == codes.Unimplemented { ... a.listenerStrategy = ListenerStrategyV1; return verdictNoProgress }`), 전략별 호출은 `:178-200`. hatchet-rs의 오류 분류에서 `Unimplemented`는 지금 **치명적**이므로, 이 한 코드만 "전략 교체 후 재시도"로 바꾸면 된다. **작업량: 작다(반나절).**
2. **레거시 `slots`.** `WorkerRegisterRequest.slots`(**필드 4**, `optional int32`)는 deprecated이고 `slot_config`(**필드 9**, `map<string,int32>`)로 대체되었다 — `api-contracts/dispatcher/dispatcher.proto:81-83, 95`. `slot_config`는 **v0.78.23+**다(`sdks/go/engine_version.go:16`, `SlotConfig: "v0.78.23"`). 즉 v0.78.23 이상이면 `slot_config`가 되고, 그 미만에서만 `slots`가 필요하다. `GetVersion`으로 갈라 `slots`를 채우면 된다. **작업량: 작다.**
3. **`START_GET_GROUP_KEY`.** `ActionType` 값 2 — `api-contracts/dispatcher/dispatcher.proto:130`. 이것은 v0의 "group key 함수" 동시성 모델이고, 워커가 그룹 키를 **계산해 돌려주는** 별도 RPC(`SendGroupKeyActionEvent` — `api-contracts/dispatcher/dispatcher.proto:29`, `GroupKeyActionEvent`의 `event_type`은 `:266`)를 쓴다. v1의 CEL `expression` 기반 동시성으로 대체되었다. 지원하려면 **선언 API에 "그룹 키 핸들러"라는 새 개념**과 그것을 v0 `WorkflowConcurrencyOpts.action`(`api-contracts/workflows/workflows.proto:59`)으로 등록하는 **두 번째 등록 경로**(아래 4번)가 필요하다. **작업량: 크다.**
4. **가장 큰 문제 — 등록 경로 자체.** MVP는 `/v1.AdminService/PutWorkflow`로만 등록한다. v1 `AdminService`가 없던 엔진에서는 v0 `/WorkflowService/PutWorkflow`(`PutWorkflowRequest{opts: CreateWorkflowVersionOpts}` — `api-contracts/workflows/workflows.proto:17-19`)로 등록해야 하는데, 구조가 **job/step 2단계**여서 v1의 flat한 task 목록과 다르다 — `CreateWorkflowVersionOpts` `:33`, `CreateWorkflowJobOpts` `:67`, `CreateWorkflowStepOpts` `:75`, 동시성은 `WorkflowConcurrencyOpts{action, max_runs, limit_strategy, expression}` `:59`. 즉 **선언 → proto 변환기를 하나 더** 만들고, 조건·durable·batch·멱등성처럼 v1에만 있는 기능은 전부 "옛 엔진에서 불가"로 막아야 한다. **작업량: 매우 크다** — P1–P8의 모든 기능에 "v0 경로에서는 어떻게 되는가"라는 축이 하나 더 생긴다.
5. **검증 비용.** ghcr에 옛 `hatchet-lite` 이미지가 남아 있다면(확인 필요) 통합 매트릭스에 버전이 하나 더 는다. 남아 있지 않으면 **검증할 방법 자체가 없다.**

### 권고 — **하지 않는다 (1·2번만 저렴하게 챙긴다)**

- **이유 1 (설계 결정):** 설계 문서 §1이 "v0.80.0 미만 엔진 지원"을 **비목표**로 못 박았고(`docs/2026-09-19-hatchet-rs-design.md` §1 "비목표"), `AGENTS.md`도 "최소 지원 엔진 v0.80.0"을 제약으로 적었다. 이 단계를 하면 두 문서를 모두 고쳐야 한다.
- **이유 2 (비용 대비 가치):** 진짜 비용은 4번(두 번째 등록 경로)과 3번(그룹 키 모델)이고, 이것은 P1–P8이 만든 표면을 **두 배로** 만든다. v0.80.0은 2025년 이후 릴리스이고 hatchet-lite는 업그레이드가 쉬우므로, 대상 사용자가 실제로 있는지도 불확실하다.
- **이유 3 (검증 불가 위험):** 옛 이미지가 ghcr에서 사라지면 회귀 테스트 없는 코드가 남는다. 이 저장소는 "모든 와이어 주장을 실제 엔진으로 검증한다"는 기준으로 만들어졌고, 그 기준을 지킬 수 없는 코드를 넣고 싶지 않다.
- **다만 1번(`Listen` v1 폴백)과 2번(레거시 `slots`)은 값싸다.** 둘 다 기존 코드 한 군데씩만 고치면 되고, 목 서버로 완전히 검증할 수 있다. **이 둘만 P11-a로 넣고**, 3·4번은 하지 않기를 권고한다. 그러면 README는 "최소 v0.80.0(공식 지원). v0.78.23–v0.79.x에서는 `ListenV2`가 없으면 `Listen`으로 내려가고 `slots`를 보내지만, **검증하지 않았다**"로 정직하게 쓸 수 있다.

### 대표가 고를 선택지

| 선택 | 범위 | 비용 | 결과 |
|---|---|---|---|
| **A (권고)** | P11-a만: `Listen` 폴백 + 레거시 `slots` | 작음(1단계, 3작업) | 최소 지원은 v0.80.0 그대로. 그 아래는 "될 수도 있다, 미검증". |
| B | A + `START_GET_GROUP_KEY` + v0 등록 경로 | 매우 큼(2–3단계) | 최소 지원을 v0.7x로 내린다. 설계·`AGENTS.md` 개정, 통합 매트릭스 확대. |
| C | 하지 않음 | 없음 | README에 "v0.80.0 미만은 지원하지 않는다"를 확정 문구로. 설계 §1의 중복(두 곳에 적힌 것)을 정리. |

**결정 전에는 이 단계를 시작하지 않는다.** A를 고르면 아래가 P11-a의 합격 기준이다.

### P11-a 합격 기준 (선택 A일 때)
1. 목 서버: `ListenV2`가 `Unimplemented`를 돌려주면 워커가 **같은 worker_id로 `Listen`을 열고** 액션을 계속 받는다. Register는 다시 호출하지 않는다.
2. 목 서버: 한 번 v1로 내려간 뒤에는 재연결에서도 v1을 쓴다(v2로 되돌아가 매번 실패하지 않는다).
3. 목 서버: `Listen`도 `Unimplemented`면 워커가 명확한 오류로 종료한다.
4. 목 서버: `set_version("v0.78.22")` → `Register`에 `slots: Some(n)`이 실리고 `slot_config`는 비어 있다. `"v0.78.23"` 이상이면 반대.
5. 오류 분류표에서 `Unimplemented`의 취급이 바뀐 것을 설계 문서 §5.4와 rustdoc에 반영한다.
6. README의 "Engines older than v0.80.0" 항목을 위 문구로 고친다.

### 참고 소스
`pkg/client/action_listener.go:20-30, 147-155, 178-205`; `api-contracts/dispatcher/dispatcher.proto:8-14, 29, 71-95, 127-132, 266 부근`; `api-contracts/workflows/workflows.proto`(v0 `PutWorkflow`·`WorkflowConcurrencyOpts`); `sdks/go/engine_version.go:11-19`.

### 위험/미지수
- **ghcr에 v0.79.x 이하 `hatchet-lite` 이미지가 남아 있는지 확인되지 않았다.** A를 고르더라도 목 서버 검증만 하고 실제 엔진 검증은 하지 않는다(그래서 "미검증"이라고 쓴다).
- v0.79.x 엔진이 `ListenV2`에 `Unimplemented`가 아니라 다른 코드를 돌려줄 수도 있다(예: `Unavailable`). 그러면 폴백이 발동하지 않는다.

---

## 로드맵·이월 항목 → 마일스톤 대응표

| # | 항목 | 출처 | 마일스톤 | 비고 |
|---|---|---|---|---|
| 1 | durable 작업 (`V1Dispatcher.DurableTask`, durable sleep, wait-for-event) | 로드맵 1 | **P6 완료** | `DurableTask` 양방향 스트림, `DurableContext::{sleep_for, sleep_until, wait_for_event, wait_for, wait_for_labeled, memo, now}`. 두 지원 엔진(v0.80.0·v0.107.0) 모두에서 `sleep_for(6s)` 완료·워커 재시작 뒤 재개·이벤트 페이로드 전달을 통합 테스트로 확인. |
| 2 | durable 하위 실행 spawn | 로드맵 1 | **P7 완료** | `trigger_runs` + `entry_completed`: `DurableContext::spawn`/`spawn_many`, `DurableRunHandle`, `DURABLE_SPAWN_MIN_ENGINE_VERSION = "v0.85.0"`. |
| 3 | eviction policy | 로드맵 1 | **P7 완료** | v0.107.0에 **있다**, v0.80.0에도 있다(실측). **와이어 메시지가 아니라 워커 정책**(`EvictionPolicy`, `TaskBuilder::eviction_policy`) + `evict_invocation`/`server_evict`/`RestoreEvictedTask`(`RunsClient::restore_evicted`로 노출). 버전 게이트는 `MIN_ENGINE_VERSION`과 같아 구조적으로 도달 불가 — 경고 후 무시 코드는 있지만 실행되지 않는다. |
| 4 | v0.80.0 vs v0.107.0 durable 차이 | 로드맵 1 | **P6·P7 완료** | 실측 결과: P6가 쓰는 다섯 분기(`register_worker`·`memo`·`complete_memo`·`wait_for`·`worker_status`)는 두 버전이 완전히 같게 동작해 **게이트가 필요 없다**. `trigger_runs`(P7의 것)는 v0.80.0에서도 스트림을 깨뜨리지 않는다 — **P6이 실측한 "스트림이 깨진다"는 정정되었다**: v0.80.0은 `trigger_runs_ack`를 `workflow_run_external_id`가 빈 채로 돌려줄 뿐이다. `spawn`은 그래도 게이트가 필요했다(빈 id로는 어떤 run을 시작했는지 알 수 없으므로) — `DURABLE_SPAWN_MIN_ENGINE_VERSION = "v0.85.0"`. eviction은 v0.80.0에서도 정상 동작해 별도 게이트가 필요 없었다. |
| 5 | 배치 작업 | 로드맵 1 | **P8** | 와이어: `CreateTaskOpts.batch`(`TaskBatchConfig`) + `START_BATCH` 액션(항목은 `action_payload` JSON) + `SendBatchActionEvent`. **v0.88.1+**. |
| 6 | 조건 `wait_for`/`skip_if`/`cancel_if`, or-group | 로드맵 2 | **P2** | `TaskConditions` + `Action{QUEUE=1, CANCEL=2, SKIP=3}`. `or_group_id`는 UUID. |
| 7 | 건너뛴 부모가 자식에게 보이는 모양 | 로드맵 2 | **P2** | `parents[name] == {"skipped": true}`, `Context::was_skipped`, 출력 접근은 오류. |
| 8 | `on_failure` / `on_success` | 로드맵 3 | **P1** | `on_failure_task`는 필드 9. **`on_success`는 와이어에 없다** — Python처럼 잎 작업을 부모로 둔 일반 작업으로 만든다(Go에는 없는 기능). |
| 9 | top-level 실행의 멱등성 키 | 로드맵 4 | **P3** | **v0.107.0에서 구현 가능하다.** 단, 실행마다 키를 넘기는 API가 아니라 **선언의 CEL 식**(`IdempotencyConfig{expression, ttl_ms, method}`, 필드 15)이다. 충돌은 `AlreadyExists` + `IdempotencyCollisionError` details. |
| 10 | sticky 워커 (워크플로 전략 + 하위 트리거 `desired_worker_id`) | 로드맵 4 | **P3** | `CreateWorkflowVersionRequest.sticky`(필드 10) + `TriggerWorkflowRequest.desired_worker_id`(필드 8). |
| 11 | 속도 제한 식(동적 key/units/limit CEL, duration) | 로드맵 5 | **P3** | `CreateTaskRateLimit.key_expr/units_expr/limit_values_expr/duration`. |
| 12 | `PutRateLimit` 관리 호출 | 로드맵 5 | **P3** | v0 `/WorkflowService/PutRateLimit`. SDK들은 v1 표면에 노출하지 않지만 gRPC 경로가 있어 노출한다. 통합 테스트가 실패하면 P9의 REST `rate-limits`로 후퇴. |
| 13 | REST: runs(조회·목록·취소·재실행) | 로드맵 6 | **P9** (취소·재실행의 gRPC판은 **P4**) | 두 경로를 모두 제공하고 선택 기준을 문서화. |
| 14 | REST: crons, schedules | 로드맵 6 | **P9** | gRPC `ScheduleWorkflow`도 있지만 **Go가 REST를 쓰므로 REST를 따른다**. |
| 15 | REST: workers, filters, webhooks, logs, metrics, rate limits, tenant | 로드맵 6 | **P9** | Go `features/*`가 부르는 37개 오퍼레이션이 범위. |
| 16 | REST 생성 전략·크레이트 배치·TLS·base URL·테스트 접근 | 로드맵 6 | **P9** | **직접 작성한 reqwest 클라이언트 + `xtask check-rest` 검증**. 새 크레이트 `hatchet-rest`, `hatchet-client`의 `rest` feature로 연결. base URL은 명시 > 환경변수 > 토큰 클레임. 통합 테스트는 하네스의 8888 매핑 포트. |
| 17 | 공개 취소 API | 로드맵 6 / 이월 | **P4** | `/v1.AdminService/CancelTasks`(gRPC **존재**). `RunHandle::cancel()`도. **P4 완료.** |
| 18 | 실행 출력 스트림 구독 | 로드맵 7 | **P5** | `SubscribeToWorkflowEvents` + `event_index` 재정렬 + `hangup`. **P5 완료** — 메타데이터 구독은 두 버전 모두 동작, `event_index`는 두 버전 모두 0-based·정확, `REORDER_BUFFER = 1`, `hangup`은 출력 완료 신호가 아니다. |
| 19 | OpenTelemetry | 로드맵 8 | **P10 완료** | 선택 feature `otel`. 스팬 이름·속성은 Go와 동일, traceparent는 `additional_metadata["traceparent"]`. 두 지원 엔진에서 트리거→실행→자식 실행의 한 trace, 이벤트 전파, `cancel_step_run`, durable 재생(v0.107.0)을 통합 테스트로 확인. |
| 20 | 구버전 엔진(<v0.80.0): `Listen` v1, 레거시 `slots`, `START_GET_GROUP_KEY` | 로드맵 9 | **하지 않음 (대표 결정, 2026-09-23)** | 지원 범위는 v0.80.0 이상으로 명시. README Requirements 참조. |
| 21 | gzip 끄기 | 로드맵 10 | **P3** | 공식 이름은 **설정 필드 `DisableGzipCompression`**이고 **환경변수는 존재하지 않는다**(Go/Python/TS 전수 grep). `ClientBuilder::gzip(bool)` + 새 환경변수 `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION`. |
| 22 | 치명적 스트림 오류 경로 좁히기 | 이월 | **P4** | 분류표는 유지, 인증 계열만 즉시 중단·나머지는 제한 드레인. Go와의 의도적 차이로 기록. **P4 완료.** |
| 23 | 대소문자 구분 상호운용 확인(공식 SDK 컨테이너) | 이월 | **P1** | Python SDK 컨테이너를 통합 하네스에 추가. 결과를 README "Differences" 3번에 반영. |
| 24 | 실효 기본 실행 제한 시간 측정 | 이월 | **P4** | 70초·5분 두 번 측정해 문서화. **P4 완료**: 두 엔진 모두 5분까지 제한 없음(그보다 긴 경계는 미실측). |
| 25 | 단독 작업의 워크플로 수준 동시성 | 이월 | **P1** | `TaskBuilder::workflow_concurrency` → `concurrency_arr`. |
| 26 | `/v1.V1Dispatcher/…` 경로 테스트 | 이월 | **P6 완료** | `crates/hatchet-proto/tests/grpc_paths.rs`에 `DurableTask`/`RegisterDurableEvent`/`ListenForDurableEvent`의 세 경로를 추가(뒤 둘은 사용하지 않는다는 것을 고정). |
| 27 | `Workflow::task`가 `Task`를 값으로 가져감 | 이월 | **P1** | `&Task`로 변경(**깨는 변경**, Sacho 조각에 before/after). |
| 28 | `release_slot` 재확인 | 이월 | **P4** | v0.107.0에서 재측정. 결과가 같으면 문서 유지하고 carryover에서 삭제. **P4 완료**: 관찰 동일, carryover에서 한 줄 재확인으로 축약. |
| 29 | "언제든" 유지보수자 항목 4건(`xtask` 부분 상태, `TempDir`, `protoc-bin-vendored` 호스트, `Client::new`의 동기 I/O) | 이월 | **보류 — 낮은 우선순위** | 각 단계에서 해당 파일을 건드릴 때 곁다리로 처리한다. 앞의 둘은 P9(`xtask`에 `check-rest` 추가)에서, `Client::new`의 동기 I/O는 P9(REST 클라이언트도 TLS 자료를 읽는다)에서 같이 본다. 단독 단계를 만들지 않는다. |

### 이 계획에서 **하지 않기로** 한 것

| 항목 | 이유 |
|---|---|
| gRPC `WorkflowService/ScheduleWorkflow`·cron 트리거 노출 | Go SDK가 REST를 쓴다(`sdks/go/features/schedules.go`, `crons.go`). 두 경로를 다 열면 네임스페이스·시간대 규칙을 두 번 맞춰야 한다. `hatchet-proto`에는 생성되어 있으므로 필요한 사용자는 직접 쓸 수 있다. |
| `V1Dispatcher.RegisterDurableEvent` / `ListenForDurableEvent` | proto가 "deprecated after DurableEventLog is implemented"라고 명시한다(`api-contracts/v1/dispatcher.proto:13`). P6는 `DurableTask` 스트림만 쓴다. |
| `AdminService.BranchDurableTask` | durable 분기(`branch_id`)의 명시 제어. P6·P7의 스파이크에서 SDK가 이것을 쓰는지 확인한 뒤 필요하면 P7에 넣는다. 지금은 범위 밖. |
| v0 `START_GET_GROUP_KEY` 동시성 모델 | P11 참조. 대표가 선택 B를 고르지 않는 한 하지 않는다. |
| OTel exporter 구성 | SDK는 스팬만 만들고 exporter는 사용자가 고른다(Go의 `opentelemetry/exporter.go`는 편의 기능이고 의존을 크게 늘린다). |
