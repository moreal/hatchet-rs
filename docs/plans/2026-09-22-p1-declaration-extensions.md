# P1 선언 확장 A — `on_failure`/`on_success`, 워크플로 수준 동시성, 선언 API 정리 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 등록 와이어(`v1.AdminService/PutWorkflow`)에서 MVP가 비워 둔 필드 중 다른 기능의 전제가 되는 것 — `on_failure_task`, `concurrency_arr`의 나머지 필드 — 을 채우고, `Workflow`/`Task` 빌더의 모양을 한 번 정리한다(`Workflow::task(&Task)`). 덧붙여 `on_success`(Python 방식의 "잎 작업 전부를 부모로 둔 평범한 작업")와 실패 핸들러가 읽는 `Context::step_run_errors()`를 만든다.

**Architecture:** 전부 `crates/hatchet-client/src/declare/`와 `src/context.rs` 안에서 끝난다. 새 RPC도, 새 스트림도, 새 의존성도 없다.
- `Workflow`가 `tasks: Vec<TaskDef>` 옆에 `on_failure: Vec<TaskDef>`와 `on_success: Vec<TaskDef>`를 든다(둘 다 최대 1개; `Vec`인 것은 "두 번 선언했다"를 패닉이 아니라 `validate()`의 오류로 보고하기 위해서다). `WorkflowDef`가 같은 두 필드를 실어 나르고, `WorkflowDef::to_request`가 `on_failure`를 `CreateWorkflowVersionRequest.on_failure_task`(필드 9)로, `on_success`를 **`parents`가 잎 작업 전부인 평범한 `CreateTaskOpts`**로 만들어 `tasks` 배열 끝에 붙인다. `WorkflowDef::actions`는 세 곳(tasks, on_failure, on_success)의 핸들러를 모두 돌려주므로 워커의 `Register.actions`에 실패·성공 핸들러의 action id도 들어간다.
- `Concurrency`는 이미 있는 `expr/max_runs/strategy` 빌더 옆에 `name`·`tenant_scoped`·`max_runs_expression`을 더한다. 매핑 지점(`Concurrency::to_proto`)과 검증 지점(`Concurrency::validate`)은 그대로다.
- `TaskBuilder::workflow_concurrency`는 새 저장소를 만들지 않는다 — 이미 있는 `WorkflowOptions::concurrency`(단독 작업이 자기 암묵 워크플로를 위해 드는 옵션 묶음)에 넣는다. 그래서 `to_request`의 `concurrency_arr` 매핑은 손대지 않아도 되고, "워크플로에 넣은 작업이 단독 전용 옵션을 들고 있다"는 기존 검증이 공짜로 따라온다.
- `Context::step_run_errors()`는 이미 파싱하는 `ActionPayload`에 필드 하나(`step_run_errors: BTreeMap<String, String>`)를 더해 그 참조를 돌려준다. 새 I/O 없음.

**Tech Stack:** 기존 의존성만(`serde`, `serde_json`, `hatchet-proto` v0.107.0 생성 코드). 통합 테스트는 기존 `crates/hatchet-integration-tests` 하네스 + `hatchet_client::{tonic, hatchet_proto}` 재노출.

**Spec:** `docs/2026-09-22-hatchet-rs-post-mvp.md`의 「전 단계 공통 규칙」과 「P1」. 설계 §5. 이월: `docs/plans/carryover.md`의 `## MVP 이후` 중 3개 항목(`Workflow::task`가 값으로 받는 문제, 단독 작업의 워크플로 수준 동시성, 대소문자 구분 확인).

---

## 사전 확인한 사실 (계획 작성 시 공식 v0.107.0 체크아웃과 대조 — 구현 전에 읽을 것)

체크아웃: `/private/tmp/claude-501/-Users-moreal-github-moreal-hatchet-rs/e3655cbe-9feb-4385-b9b4-e741406ebace/scratchpad/hatchet` (`22e6fc9`, `git describe` → `v0.107.0`). 아래 `path:line`은 그 체크아웃 기준이고, `api-contracts/` 아래는 이 저장소의 사본에서도 같은 줄 번호다(두 파일을 직접 비교해 확인했다).

**proto (이 저장소의 `api-contracts/v1/workflows.proto`와 바이트 동일)**
- `CreateWorkflowVersionRequest.on_failure_task` = **필드 9**, 타입 `optional CreateTaskOpts`, `tasks`(필드 6)와 별개 — `:108`.
- `concurrency_arr` = **필드 12**, `repeated Concurrency` — `:111`. 단수 `concurrency`(필드 7)는 "Deprecated: use concurrency_arr instead" — `:104-105`. 우리는 이미 단수를 쓰지 않는다.
- `Concurrency` = `expression`(1, required), `max_runs`(2, optional), `limit_strategy`(3, optional), `name`(4, **"required when is_tenant_scoped"**), `is_tenant_scoped`(5, optional, 기본 false), `max_runs_expression`(6, optional) — `:163-170`.
- `CreateTaskOpts.concurrency` = **필드 11**, `repeated Concurrency` — `:192`.
- `CreateWorkflowVersionResponse { string id = 1; string workflow_id = 2; }` — `:209-213`. 기준 8이 비교할 값은 `workflow_id`다.
- **`on_success_task`라는 필드는 없다.** `CreateWorkflowVersionRequest`는 `:97-116`이 전부고 그 안에 없다.

**Go SDK (v1)**
- `req.Name = w.name`을 그대로 보낸다 — `sdks/go/internal/declaration.go:747`. `w.name`은 `NewWorkflowDeclaration`에서 `namespace + opts.Name`으로만 만들어진다(**소문자화 없음**) — `:166-172`.
- action id만 소문자화한다: `getActionID(workflowName, taskName) = strings.ToLower(fmt.Sprintf("%s:%s", …))` — `sdks/go/internal/task/task.go:403-405`.
- 동시성: `Name`은 비어 있지 않을 때만, `IsTenantScoped`는 true일 때만, `MaxRunsExpression`은 non-nil일 때만 채운 뒤 `req.ConcurrencyArr`에 넣는다 — `declaration.go:763-791`.
- `if w.OnFailureTask != nil { req.OnFailureTask = w.OnFailureTask.Dump(w.name, w.TaskDefaults) }` — `declaration.go:793-795`.
- 그 `Dump`는 **`ReadableId`를 무조건 `"on-failure"`로, `Action`을 `getActionID(workflowName, "on-failure")`로 덮어쓴다** — `sdks/go/internal/task/task.go:375-387`.
- 워커는 on-failure 작업의 action을 **따로** 등록한다: `actionId := dump.req.OnFailureTask.Action; mainWorker.RegisterAction(actionId, …)` — `sdks/go/client.go:332-341`.

**Python SDK**
- `name=self.name`을 보내고, `name` 프로퍼티는 `self._client.config.namespace + self._config.name`이다(**소문자화 없음**) — `sdks/python/hatchet_sdk/runnables/workflow.py:195`, `:382-387`.
- action id의 접두만 소문자화한다: `service_name = apply_namespace(self._config.name.lower())` — `:233-234`, `_create_action_name = service_name + ":" + step.name` — `:236-237`.
- `on_success`: `self._on_success_task.parents = [t for t in self.tasks if t.type == DEFAULT and self._is_leaf_task(t)]` 뒤 `tasks += [on_success_task]` — `:202-220`. 잎 판정은 `_is_leaf_task = not any(task in t.parents for t in self.tasks if task != t)` — `:238-239`.
- `on_failure`: `self._on_failure_task.to_proto(service_name)`을 그대로 `on_failure_task=`에 넣는다 — `:222-224`, `:269`. Go와 달리 **선언한 작업 이름을 그대로 쓴다**(강제 `on-failure` 없음).
- 같은 워크플로에 `on_failure_task`/`on_success_task`를 두 번 붙이면 예외 — `:1887-1890`, `:1958-1961`.
- v0.107.0에 대응하는 Python SDK 버전은 **`hatchet-sdk==1.40.2`** — `sdks/python/pyproject.toml:3`.

**`step_run_errors`**
- `action_payload` JSON의 필드다: `StepRunErrors map[string]string \`json:"step_run_errors,omitempty"\`` — `pkg/worker/context.go:254`. 접근자는 `:436-442`(비어 있으면 "on-failure step에서만 쓰라"는 로그).
- Python도 같은 자리: `ActionPayload.step_run_errors: dict[str, str]` — `sdks/python/hatchet_sdk/runnables/action.py:25`, 접근자 `context/context.py:693-706`.
- **키는 작업 이름, 값은 실패한 SDK가 보고한 오류 문자열 그대로**다(Python은 자기 예외를 직렬화한 문자열을 넣고 `TaskRunError.deserialize`로 되읽는다 — `sdks/python/hatchet_sdk/exceptions.py:60-90`). 엔진이 구조를 강제하지 않으므로 Rust 쪽은 `String`으로 받고 해석하지 않는다.
- Go 접근자의 로그는 "engine versions more recent than v0.53.10"이라고 말한다 — v0.80.0에도 있다는 뜻이지만, **실제 페이로드는 Task 0에서 직접 확인한다.**

**이 저장소의 현재 코드 (구현자가 고칠 지점)**
- `Workflow`: `crates/hatchet-client/src/declare/workflow.rs:66-176`(구조체와 빌더), `:180-190`(`Register`), `:208-216`(`WorkflowDef`), `:226-234`(`actions`), `:237-266`(`to_request`), `:268-353`(`validate`), `:420-455`(`task_opts`).
- `Concurrency`: `crates/hatchet-client/src/declare/options.rs:17-76`.
- `WorkflowOptions`: `crates/hatchet-client/src/declare/task.rs:44-65`(필드 + `is_empty`). `concurrency` 필드는 **이미 있고**, 오늘은 `Workflow::concurrency`만 그것을 채운다.
- `ActionPayload`: `crates/hatchet-client/src/context.rs:116-125`. 파서는 `:775-780`. `Context::new`는 `:686-708`.
- 워커의 action 수집: `crates/hatchet-client/src/worker/mod.rs:170-196`(`declaration.to_request` + `declaration.actions`를 모아 중복 action을 오류로).
- `WorkflowResult::output(&task)`: `crates/hatchet-client/src/runs/mod.rs:443-475`. `StepRunResult.task_name`으로 고른다(`:485-495`).
- 통합 하네스 공개 API: `crates/hatchet-integration-tests/tests/engine/harness.rs` — `engine()`, `Engine::{version, grpc_host_port, client}`, `namespace(test)`, `within`/`within_for`, `spawn(worker) -> Running`, `RUN_LIMIT`.
- 원시 proto 클라이언트를 통합 테스트에서 만드는 본보기: `crates/hatchet-integration-tests/tests/engine/scheduling.rs:143-165`(`cancel_tasks`) — `hatchet_client::tonic::transport::Channel` + `hatchet_client::hatchet_proto::v1::admin_service_client::AdminServiceClient` + `Bearer {client.config().token()}`.

---

## Corrections to the milestone doc

P1 절을 공식 체크아웃과 대조해 고친 것. **아래가 이 계획의 기준이고, 밀레스톤 문서와 어긋나면 이 계획을 따른다.**

1. **줄 번호 세 곳이 어긋난다.** 밀레스톤은 `sdks/go/internal/declaration.go:795-797`(`req.OnFailureTask`), `:768-793`(동시성), `sdks/go/client.go:333-337`(action 등록)이라고 적었다. 실제로는 각각 **`declaration.go:793-795`**, **`declaration.go:763-791`**, **`client.go:332-341`**이다. 내용 자체는 밀레스톤이 말한 대로다.
2. **밀레스톤이 빠뜨린 사실: Go는 on-failure 작업의 이름을 버린다.** `OnFailureTaskDeclaration.Dump`가 `ReadableId`를 `"on-failure"`로, `Action`을 `lower(<workflow>:on-failure)`로 **강제 덮어쓴다**(`sdks/go/internal/task/task.go:375-387`). Python은 반대로 선언한 이름을 그대로 쓴다(`workflow.py:222-224`). → **이 계획의 결정: Python을 따라 선언한 이름을 그대로 쓴다.** 이유 두 가지 — (a) 우리 `Workflow::on_failure`는 임의의 `Task`를 받으므로 이름을 버리면 `WorkflowResult`·로그·`Register.actions`에서 사용자가 선언한 것과 다른 이름이 튀어나온다, (b) `step_run_errors`가 작업 **이름**으로 키를 매기므로 이름 규칙이 하나여야 읽기 쉽다. **Task 0이 엔진이 임의 `readable_id`의 `on_failure_task`를 받아들이는지 확인한다**(거부하면 Go처럼 `"on-failure"`로 강제하고 이 결정을 뒤집는다).
3. **`on_success`의 "잎 작업" 정의를 Python보다 좁게 잡는다.** Python의 `_is_leaf_task`(`workflow.py:238-239`)는 `self.tasks`를 훑는데, 그 프로퍼티(`:371-380`)는 on_failure·on_success 작업까지 포함한다 — 순서에 따라 자기 자신이 후보에 섞일 수 있는 미묘한 코드다. **우리 정의: 잎 = `Workflow::task`로 넣은 작업 중 같은 목록의 다른 작업이 부모로 지목하지 않은 것.** on_failure·on_success 작업은 계산에서 빠진다(`on_failure`는 `tasks`에 없고, `on_success`는 자기 부모를 정하는 중이다). 밀레스톤의 "잎 작업(자식이 없는 작업) 전체"와 결과가 같고 모호함만 없앴다.
4. **`Concurrency.name` 검증이 밀레스톤에 없다.** proto가 `name`을 "(required when is_tenant_scoped)"라고 못 박았으므로(`workflows.proto:166`), `tenant_scoped()`를 쓰면서 `name(..)`을 주지 않은 것은 등록 시 `Error::InvalidDeclaration`으로 잡는다(엔진에 보내 `InvalidArgument`를 받는 대신).
5. **`step_run_errors` 출처 줄 번호:** 밀레스톤은 `pkg/worker/context.go:247-255`라고 했지만 구조체 필드는 **`:254`**, 접근자는 **`:436-442`**다. 값이 "메시지"라는 표현도 느슨하다 — **값은 실패한 SDK가 보고한 문자열 그대로**이고 엔진이 구조를 강제하지 않는다. Rust는 해석하지 않고 `String`으로 노출한다.
6. **기준 8의 방법을 바꾼다 — 공식 SDK 컨테이너를 띄우지 않는다.** 밀레스톤은 `python:3.12-slim` + `pip install hatchet-sdk` 컨테이너를 제안했다. 위에서 확인했듯 Go(`declaration.go:747`, `:166-172`)와 Python(`workflow.py:195`, `:382-387`) 둘 다 `CreateWorkflowVersionRequest.name`에 **선언한 대소문자 그대로의 `namespace + name`** 을 넣고, 소문자화는 action id에만 한다(Go `task.go:403-405`, Python `workflow.py:233-234`). 따라서 Rust에서 원시 `PutWorkflow`로 `name = "Agent-Run"`을 보내는 것은 그 SDK들이 보내는 바이트와 같고, 엔진 쪽 사실("워크플로 이름이 대소문자를 구분하는 키인가")을 **똑같이** 증명한다. 컨테이너 하나·이미지 하나·CI 잡 하나를 아끼고, 네트워크·파이썬 버전·`pip` 가용성에 의존하지 않는다. → **Task 6은 원시 proto로 간다.** (컨테이너가 꼭 필요해질 때를 위해: 대응 버전은 `hatchet-sdk==1.40.2`.) 이 결정으로 밀레스톤 「위험/미지수」의 세 번째 항목(CI 시간·이미지 수)은 해소된다.
7. **"엔진 버전 게이팅: 없음"은 아직 주장일 뿐이다.** 밀레스톤도 통합 테스트로 확인해야 한다고 적었다. **Task 0이 v0.80.0·v0.107.0 양쪽에서 accept/ignore/reject를 실측하기 전까지 어떤 태스크도 "게이트 없음"을 전제하지 않는다.**

---

## Global Constraints

- Rust edition 2024, `rust-version = "1.88"`. **새 의존성 없음**(통합 테스트 포함).
- **커뮤니티 Rust SDK(eswolinsky3241/hatchet-rust-sdk, jakubadamw/hatchet-rust-sdk)의 코드를 보거나 복사하지 않는다.** 참고는 위 「사전 확인한 사실」의 공식 v0.107.0 경로뿐. 새 사실이 필요하면 그 체크아웃을 직접 읽고 `path:line`을 보고서에 적는다.
- **구현자는 커밋하지 않는다.** `git add`까지만 한다(컨트롤러가 SSH 서명 커밋을 만든다). `git commit`/`stash`/`reset`/`checkout`/`push`/태그 생성/`cargo publish` 전부 금지.
- 매 태스크가 끝날 때 워크스페이스가 초록이어야 한다:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
  cargo test --workspace --all-features --locked
  ```
  추가로 태스크가 공개 API나 문서를 건드리면: `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked`, `cargo build -p hatchet-client --examples --locked`.
- **테스트 규칙(AGENTS.md):**
  - Docker가 필요한 테스트는 전부 `#[ignore = "needs Docker"]`. `cargo test --workspace --all-features --locked`는 Docker 없이 통과해야 한다.
  - 통합 테스트는 엔진 하나를 공유한다 → 테스트마다 **소문자** 고유 네임스페이스(`harness::namespace("my_test")` → `it-my-test-k3f9qz`)와 고유 워커 이름. 대문자는 맞지 않는다(SDK가 등록 워크플로 이름 전체를 소문자화한다).
  - **함정: `harness::namespace`가 돌려주는 문자열에는 끝의 `_`가 없다.** `Client::builder().namespace(..)`가 `config::namespace::normalize`(`crates/hatchet-client/src/config/namespace.rs:6-16`)로 `_`를 붙인다. 그러므로 원시 proto로 같은 이름을 만들 때는 `format!("{namespace}_{workflow}")`여야 하고, `format!("{namespace}{workflow}")`는 SDK가 등록한 것과 **어긋난다**. 원시 요청을 SDK 등록과 맞춰야 하는 테스트는 그 문자열을 한 번 `assert_eq!`로 고정하거나, 실패했을 때 제일 먼저 여기를 의심한다.
  - 실행 명령(버전마다 따로):
    ```sh
    HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
    HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
    ```
  - 모든 대기는 시간 제한으로 감싼다(`harness::within`/`within_for`). 실제 엔진에서는 가짜 시계를 쓰지 않는다. 폴링은 간격 ≤250ms + 상한.
  - `MockEngine`을 쓰는 테스트에서 `start_paused`를 쓰면 `hatchet_testkit::pin_paused_clock()`.
  - **SDK의 버그를 테스트에서 우회하지 않는다.** 실제 엔진에서 동작이 틀린 것이 드러나면 SDK를 고치고 보고서에 "실제 엔진에서 발견"으로 적는다.
- 공개 항목에는 rustdoc(컴파일되는 예제 포함), 빌더·핸들에는 `#[must_use]`. 새 `allow`/`expect(dead_code)` 금지.
- **zsh는 따옴표 없는 변수를 단어 분리하지 않는다.** 여러 플래그를 변수에 담아 넘기는 `docker` 명령은 `bash` 스크립트 파일에 넣어 실행한다(`bash /path/to/script.sh`). 인라인 `docker run $FLAGS …` 형태로 쓰지 않는다.
- **WATCHDOG:** 에이전트는 눈에 보이는 진행 없이 ~10분이 지나면 종료된다. 단계를 잘게 쪼개고, **출력 없이 5분을 넘기는 명령을 돌리지 않는다.** 이미지 pull·컨테이너 기동·통합 테스트 전체 실행은 백그라운드로 돌리고 주기적으로 확인하며, 중간 보고를 남긴다.
- macOS 링커의 `warning: (arm64) … unable to open object file`은 샌드박스 잡음이다.
- **Sacho:** 사용자에게 보이는 변화마다 `sacho add --section hatchet-client <topic>`로 조각을 추가한다. 깨는 변경은 조각에 `breaking` 표시와 **이전/이후 코드**를 반드시 적는다. 마지막에 `sacho fmt`(stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. `CHANGES.md`의 unreleased 영역을 손으로 고치지 않는다.

## File Structure (`crates/hatchet-client/` 기준, 표시 없으면 수정)

| 파일 | 책임 |
|---|---|
| `src/declare/workflow.rs` | `Workflow::{task(&Task), on_failure, on_success}`, `WorkflowDef`의 새 필드, `to_request`/`actions`/`validate`, 잎 계산 |
| `src/declare/task.rs` | `TaskBuilder::workflow_concurrency`, `WorkflowOptions::is_empty` 메시지 |
| `src/declare/options.rs` | `Concurrency::{name, tenant_scoped, max_runs_expression}` + `validate`/`to_proto` |
| `src/context.rs` | `ActionPayload.step_run_errors`, `Context::step_run_errors()` |
| `src/client.rs` | rustdoc 예제의 `.task(..)` 호출부 |
| `tests/{worker,context,runs}.rs` | `.task(..)` 호출부 |
| `examples/dag_workflow.rs` | `.task(&..)` + `on_failure` 시연 |
| `examples/README.md` | 예제 설명(바뀌면) |
| `README.md`, `crates/hatchet-client/README.md` | Supported scope / roadmap / Differences |
| `changes.d/hatchet-client/*.md` | (생성) Sacho 조각 |
| `docs/plans/carryover.md` | P1이 해소한 항목 삭제 |
| `crates/hatchet-integration-tests/tests/engine.rs` | 새 모듈 선언 |
| `…/tests/engine/spike_p1.rs` | (생성 → Task 0 끝에 삭제) 실제 엔진 스파이크 |
| `…/tests/engine/declaration.rs` | (생성) 기준 5–8 통합 테스트 |

---

### Task 0: 실제 엔진 스파이크 — 새 필드를 v0.80.0·v0.107.0이 받는가 (**Docker 필요**)

**왜:** 뒤의 모든 태스크가 "게이트가 필요한가"에 달려 있다. proto 필드가 `optional`이라 옛 엔진은 **조용히 무시**할 수도, **`InvalidArgument`로 거부**할 수도 있다. 둘은 대응이 완전히 다르다(무시 → 문서에 적고 진행 / 거부 → 버전 게이트 + v0.107.0 전용 표시). 그리고 `on_failure` 핸들러가 실제로 받는 `action_payload`의 모양을 모르면 Task 2의 `step_run_errors()`를 단위 테스트로만 짜다가 실제 엔진에서 어긋난다.

**이 태스크는 제품 코드를 남기지 않는다.** 끝나면 스파이크 파일과 임시 접근자를 지우고, 결과만 이 계획 파일의 「Task 0 스파이크 결과」 절에 적는다.

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/spike_p1.rs` (**태스크 끝에 삭제**)
- modify: `crates/hatchet-integration-tests/tests/engine.rs` (모듈 선언 추가 → **태스크 끝에 되돌림**)
- modify: `crates/hatchet-client/src/context.rs` (임시 접근자 추가 → **태스크 끝에 삭제**)
- modify: `docs/plans/2026-09-22-p1-declaration-extensions.md` (「Task 0 스파이크 결과」 절을 채운다 — **이것만 남는다**)

**Steps**

- [ ] 임시 접근자를 붙인다. `crates/hatchet-client/src/context.rs`의 `impl Context` 블록(`Context::input_raw` 바로 위, `:189` 근처)에:
  ```rust
      /// TEMPORARY (P1 Task 0 spike only): the engine's `action_payload`
      /// verbatim, so a spike test can print what an on-failure action
      /// actually carries. Deleted at the end of Task 0; `step_run_errors`
      /// replaces it in Task 2.
      #[doc(hidden)]
      pub fn spike_action_payload(&self) -> &str {
          &self.inner.action.action_payload
      }
  ```
  검증: `cargo check -p hatchet-client --locked` → `Finished`.

- [ ] `crates/hatchet-integration-tests/tests/engine.rs`에 모듈을 더한다(기존 `#[path = …] mod …;` 목록의 알파벳 순서를 지킨다):
  ```rust
  #[path = "engine/spike_p1.rs"]
  mod spike_p1;
  ```

- [ ] `crates/hatchet-integration-tests/tests/engine/spike_p1.rs`를 만든다. 공통 헬퍼부터:
  ```rust
  //! P1 Task 0 spike: what the engine does with `on_failure_task` and the
  //! `Concurrency` fields this SDK has never sent. Deleted once its findings
  //! are recorded in `docs/plans/2026-09-22-p1-declaration-extensions.md`.

  use std::collections::HashMap;
  use std::time::Duration;

  use hatchet_client::{
      Client, Context, RunOpts, TaskBuilder, TaskError, Workflow,
      hatchet_proto::v1::{
          Concurrency, CreateTaskOpts, CreateWorkflowVersionRequest,
          admin_service_client::AdminServiceClient,
      },
      tonic::{Request, transport::Channel},
  };
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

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

  /// A one-task `CreateWorkflowVersionRequest` shaped exactly as this SDK
  /// shapes one today, so a probe differs from the control in one field only.
  fn base(name: &str) -> CreateWorkflowVersionRequest {
      CreateWorkflowVersionRequest {
          name: name.to_string(),
          tasks: vec![task_opts(name, "work")],
          ..Default::default()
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
  ```

- [ ] 첫 시험: **네 가지 `PutWorkflow` 수용 여부**. 같은 파일에 덧붙인다:
  ```rust
  /// Probe A: does the engine accept the fields P1 wants to send?
  ///
  /// Four registrations, each differing from the control in exactly one
  /// field, each under its own workflow name so a rejection cannot be blamed
  /// on a previous version of the same workflow.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_which_new_fields_the_engine_accepts() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-accepts");
      let client = engine.client(&namespace);
      let mut report = Vec::new();

      let name = format!("{namespace}_control");
      report.push(format!("control            : {}", put(engine, &client, base(&name)).await));

      let name = format!("{namespace}_onfailure");
      let mut request = base(&name);
      request.on_failure_task = Some(task_opts(&name, "cleanup"));
      report.push(format!("on_failure_task    : {}", put(engine, &client, request).await));

      let name = format!("{namespace}_maxrunsexpr");
      let mut request = base(&name);
      request.concurrency_arr = vec![Concurrency {
          expression: "input.key".to_string(),
          max_runs_expression: Some("1".to_string()),
          ..Default::default()
      }];
      report.push(format!("max_runs_expression: {}", put(engine, &client, request).await));

      let name = format!("{namespace}_tenantscoped");
      let mut request = base(&name);
      request.concurrency_arr = vec![Concurrency {
          expression: "input.key".to_string(),
          max_runs: Some(1),
          name: Some(format!("{namespace}-strategy")),
          is_tenant_scoped: Some(true),
          ..Default::default()
      }];
      report.push(format!("is_tenant_scoped   : {}", put(engine, &client, request).await));

      panic!(
          "SPIKE FINDINGS on {}:\n{}",
          engine.version(),
          report.join("\n")
      );
  }
  ```
  마지막 `panic!`은 일부러다 — 스파이크의 산출물은 통과가 아니라 **출력**이고, 실패해야 `cargo test`가 메시지를 그대로 보여 준다.

- [ ] 두 버전으로 돌린다. **백그라운드로 돌리고 주기적으로 확인한다**(이미지 pull 때문에 첫 실행은 길다):
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored --test-threads=4 spike_which_new_fields_the_engine_accepts --nocapture
  HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored --test-threads=4 spike_which_new_fields_the_engine_accepts --nocapture
  ```
  기대 출력: 네 줄이 `ACCEPTED workflow_id=…` 또는 `REJECTED <Code>: <message>`. 네 줄을 **그대로** 옮겨 적는다.

- [ ] 세 번째 시험: **`on_failure_task`가 실제로 실행되는가 + `action_payload`는 무엇인가.** "받아들였다"와 "동작한다"는 다르다. 같은 파일에 덧붙인다:
  ```rust
  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Nothing {}

  /// Probe B: register a two-task workflow through the SDK so the worker
  /// serves both action ids, then replace that registration with a raw
  /// `PutWorkflow` that moves the second task out of `tasks` and into
  /// `on_failure_task` — same name, so the same action id. Then fail the
  /// first task and see whether the engine assigns the on-failure action,
  /// and what payload it sends with it.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn spike_what_an_on_failure_action_receives() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("spike-onfail");
      let client = engine.client(&namespace);

      let (seen, mut payloads) = mpsc::unbounded_channel();
      let boom = TaskBuilder::<Nothing, Nothing>::new("boom")
          .handler(|_ctx, _input: Nothing| async move {
              Err(TaskError::non_retryable("boom went the task"))
          });
      let cleanup = TaskBuilder::<Nothing, Nothing>::new("cleanup").handler(
          move |ctx: Context, _input: Nothing| {
              let seen = seen.clone();
              async move {
                  let _ = seen.send(ctx.spike_action_payload().to_string());
                  Ok(Nothing {})
              }
          },
      );
      let declared = Workflow::new("onfail").task(boom).task(cleanup);

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .register(&declared)
              .build(),
      )
      .await
      .expect("the worker registers");
      let running = harness::spawn(worker);

      // Same wire name the SDK just registered. `harness::namespace` has no
      // trailing `_` but the client normalises one on (see
      // `crates/hatchet-client/src/config/namespace.rs:6-16`), so the
      // registered name is `<namespace>_onfail`. Assert it rather than
      // trusting the format string:
      let wire = format!("{namespace}_onfail");
      let mut request = CreateWorkflowVersionRequest {
          name: wire.clone(),
          tasks: vec![task_opts(&wire, "boom")],
          ..Default::default()
      };
      request.on_failure_task = Some(task_opts(&wire, "cleanup"));
      let put_result = put(engine, &client, request).await;

      let trigger = harness::within(
          "triggering the run",
          declared.run_no_wait(&client, &Nothing {}, RunOpts::default()),
      )
      .await;

      let payload = tokio::time::timeout(Duration::from_secs(45), payloads.recv()).await;
      running.stop().await;

      panic!(
          "SPIKE FINDINGS on {}:\n  raw PutWorkflow: {put_result}\n  trigger: {:?}\n  \
           on-failure payload: {:?}",
          engine.version(),
          trigger.map(|handle| handle.id().to_string()),
          payload,
      );
  }
  ```

- [ ] 두 버전으로 돌린다(위와 같은 형태, 테스트 이름만 `spike_what_an_on_failure_action_receives`). 기대: `on-failure payload`가 `Ok(Some("{\"input\":…,\"step_run_errors\":{\"boom\":\"…\"}…}"))` 형태이거나, on-failure가 아예 배정되지 않아 `Err(Elapsed)`. **어느 쪽이든 문자열을 그대로 옮겨 적는다.** 특히 확인할 것: `step_run_errors` 키가 `"boom"`(readable_id)인지 다른 것인지, 값이 우리가 보고한 `"boom went the task"`를 포함하는지, `input`/`parents`가 함께 오는지.

- [ ] 네 번째 시험(짧게): **`max_runs_expression`이 무시되는가.** Probe A에서 `ACCEPTED`가 나온 버전에서만 한다. 위 Probe B와 같은 골격으로, 단독 작업을 `concurrency_arr = [{expression: "input.key", max_runs_expression: "1"}]`로 원시 등록한 뒤 같은 키로 두 번 트리거해 핸들러의 (시작, 끝) 구간이 겹치는지 본다. 겹치면 **무시됨**, 겹치지 않으면 **동작함**. 겹치는 경우 `max_runs: Some(1)`로 대조군을 한 번 더 돌려 "동시성 자체가 안 걸린 것"과 구분한다.

- [ ] **이 계획 파일의 「Task 0 스파이크 결과」 절을 채운다**(아래 빈 표에 그대로 옮겨 적는다). 판단이 아니라 관찰을 적고, 마지막 줄에 뒤 태스크를 위한 결론 세 개를 적는다: (a) `on_failure_task`에 게이트가 필요한가, (b) `max_runs_expression`/`is_tenant_scoped`에 게이트가 필요한가, (c) on-failure 작업의 `readable_id`를 선언한 이름 그대로 써도 되는가(Corrections #2).

- [ ] **되돌린다:** `crates/hatchet-integration-tests/tests/engine/spike_p1.rs` 삭제, `tests/engine.rs`의 `spike_p1` 모듈 선언 삭제, `crates/hatchet-client/src/context.rs`의 `spike_action_payload` 삭제. 확인:
  ```sh
  git status --short
  ```
  기대: `docs/plans/2026-09-22-p1-declaration-extensions.md`만 수정됨(`M`).

- [ ] 전체 검사:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
  cargo test --workspace --all-features --locked
  ```
  기대: 세 명령 모두 종료 코드 0, `test result: ok.`
- [ ] `git add docs/plans/2026-09-22-p1-declaration-extensions.md`

커밋 메시지(컨트롤러용): `docs(plans): record the P1 engine spike findings`

---

## Task 0 스파이크 결과 (Task 0 구현자가 채운다)

> 채우기 전에는 비어 있다. 뒤의 태스크는 **이 절을 읽고** 게이트 여부를 정한다.

| 시험 | v0.107.0 | v0.80.0 |
|---|---|---|
| control `PutWorkflow` | ACCEPTED `workflow_id=54e85cd3-499d-44f8-9427-15e0460a9cd5` | ACCEPTED `workflow_id=2d5803b3-d0d7-47c2-9889-3967b443d06d` |
| `on_failure_task` 수용 | ACCEPTED `workflow_id=5bec6a89-a3ea-4493-a4e0-453776e9b4e1` | ACCEPTED `workflow_id=7087ff58-0ad1-4a14-954c-718c35731d6c` |
| `max_runs_expression` 수용 | ACCEPTED `workflow_id=4d58fbc8-14af-4911-8848-f40efab7d56a` | ACCEPTED `workflow_id=d3dd69b5-2453-4bdb-a17c-0488a83e3139` |
| `is_tenant_scoped` + `name` 수용 | ACCEPTED `workflow_id=9f84733f-b877-4075-9a8e-8e1e9a20ca2f` | ACCEPTED `workflow_id=6e0da537-5a86-4c60-863a-55451885bb61` |
| on-failure action 배정 여부 | 배정됨 — `readable_id="cleanup"`(임의 이름)로 등록한 on-failure 작업이 `boom` 실패 후 정상 실행됨 | 배정됨 — 동일 |
| on-failure `action_payload` 원문 | `{"input": {}, "parents": {}, "triggers": {"filter_payload": null}, "overrides": null, "user_data": null, "triggered_by": "manual", "step_run_errors": {"boom": "\"boom went the task\""}}` | 바이트 단위로 동일: `{"input": {}, "parents": {}, "triggers": {"filter_payload": null}, "overrides": null, "user_data": null, "triggered_by": "manual", "step_run_errors": {"boom": "\"boom went the task\""}}` |
| `max_runs_expression` 동작 여부 | **동작함(ENFORCED)** — `expression: "input.key"`, `max_runs_expression: "1"`로 같은 키(`"same"`)를 공유하는 두 번의 트리거 중 첫 번째(t1)는 정상 실행되어 완료됐지만(시작~종료 구간 확인됨), 두 번째(t2)는 45초 폴링 윈도우 내내 핸들러가 호출되지 않아 `Err(Elapsed)`로 타임아웃됨. 두 실행이 겹치지 않았고 t2가 아예 실행되지 않았다는 것은 동시성 슬롯이 실제로 걸렸다는 뜻이다(무시됐다면 두 실행 모두 곧바로 시작해 겹쳤을 것). v0.80.0에서는 시간 예산상 별도로 재확인하지 않았다 — Probe A/B가 두 버전에서 바이트 단위로 동일했으므로 별개 동작일 가능성은 낮다고 본다. | _(시간 예산상 미실측 — Probe A/B가 두 버전에서 완전히 동일했으므로 v0.107.0과 같을 것으로 추정하나, 직접 확인하지 않았다)_ |

**결론**
- (a) `on_failure_task` 게이트: **필요 없음.** 두 엔진 모두 필드를 수용했고, 임의의 `readable_id`("cleanup")로 등록한 on-failure 작업이 실제로 배정·실행됐다. `action_payload`도 두 버전에서 완전히 동일했다.
- (b) `max_runs_expression`·`is_tenant_scoped` 게이트: **둘 다 필요 없음.** 두 엔진 모두 수용했고(accept), `max_runs_expression`은 v0.107.0에서 행동적으로도 실제 동작(enforced)함을 확인했다. `is_tenant_scoped`는 수용 여부만 확인했다(행동 검증은 Task 0 범위 밖 — 별도 워커/네임스페이스로 테넌트 스코프 동시성을 걸어야 검증 가능해 본 스파이크에서는 다루지 않았다).
- (c) on-failure `readable_id`를 선언한 이름 그대로: **가능.** Go처럼 `"on-failure"`로 강제할 필요가 없다 — 엔진이 임의의 `readable_id`를 그대로 받아 그 이름의 action id로 배정했고, `step_run_errors`의 키도 실패한 작업의 `readable_id`("boom")였다. Corrections #2의 결정(Python 방식 — 선언한 이름 그대로 사용)이 그대로 유지된다.

**부가 관찰**
- `step_run_errors`의 값은 단순 문자열이 아니라 **JSON으로 한 번 더 직렬화된 문자열**이다. 우리가 핸들러에서 보고한 오류 메시지는 `"boom went the task"`(따옴표 없음)였지만, `step_run_errors["boom"]`에 들어온 값은 `"\"boom went the task\""` — 즉 원래 문자열을 JSON 문자열로 감싼 결과가 그대로 값으로 들어왔다. `Context::step_run_errors()`를 구현할 때 이 이중 인코딩을 그대로 노출할지, 한 번 더 벗겨서 보여줄지 결정이 필요하다(계획 사전 확인 사실은 "해석하지 않고 `String`으로 받는다"고 했으므로, 기본은 이중 인코딩된 문자열 그대로 노출 — 필요하면 사용자가 직접 `serde_json::from_str`).
- 두 엔진 모두 `PutWorkflow` 응답과 실행 동작이 바이트 단위로 동일했다 — v0.80.0과 v0.107.0 사이에 이 스파이크가 다룬 필드들에 대한 엔진 차이는 발견되지 않았다.

---

### Task 1: `Workflow::task`가 `&Task`를 받는다 (깨는 변경)

**Produces:** `pub fn task<I, O>(self, task: &Task<I, O>) -> Self`. 이월 항목 해소 — 실행 후 `WorkflowResult::output(&task)`를 쓰려고 미리 복제하지 않아도 된다. `Task::parent(&Task)`와 같은 모양이 된다.

**Files**
- modify: `crates/hatchet-client/src/declare/workflow.rs` (`task`, 구조체 rustdoc 예제, 단위 테스트 전부)
- modify: `crates/hatchet-client/src/declare/task.rs` (`Task::parent`의 rustdoc 예제 `:306-313`)
- modify: `crates/hatchet-client/src/client.rs` (`:322`)
- modify: `crates/hatchet-client/src/worker/mod.rs` (`:899-900`)
- modify: `crates/hatchet-client/tests/worker.rs` (`:108-109`)
- modify: `crates/hatchet-client/tests/context.rs` (`:447`, `:505`, `:542`)
- modify: `crates/hatchet-client/tests/runs.rs` (`:382-383`)
- modify: `crates/hatchet-client/examples/dag_workflow.rs` (`:60-67`)
- modify: `crates/hatchet-integration-tests/tests/engine/basics.rs` (`:218-219`)
- modify: `crates/hatchet-integration-tests/tests/engine/scheduling.rs` (`:82`)
- modify: `crates/hatchet-integration-tests/tests/engine/lifecycle.rs` (`:169`)
- modify: `docs/2026-09-19-hatchet-rs-design.md` (`:91`의 스케치)

**Steps**

- [ ] 실패하는 테스트를 먼저 쓴다. `crates/hatchet-client/src/declare/workflow.rs`의 `mod tests` 안에:
  ```rust
      #[test]
      fn a_task_added_to_a_workflow_is_still_usable_afterwards() {
          let fetch = task("fetch");
          let build = task("build").parent(&fetch);
          let workflow = Workflow::new("pipeline").task(&fetch).task(&build);

          // The point of taking `&Task`: the handles are still ours, so a
          // caller can read the run's output by task handle without having
          // cloned them first.
          assert_eq!(fetch.name(), "fetch");
          assert_eq!(build.name(), "build");
          assert_eq!(
              task_names(&workflow.definition().tasks),
              ["fetch", "build"]
          );
      }
  ```
- [ ] 돌려서 **컴파일 오류**를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare::workflow 2>&1 | tail -30
  ```
  기대: `error[E0308]: mismatched types` — `expected \`Task<Value, Value>\`, found \`&Task<Value, Value>\``, `Workflow::task`의 `:168`을 가리킴.

- [ ] 최소 구현. `crates/hatchet-client/src/declare/workflow.rs:168-175`를 바꾼다:
  ```rust
      pub fn task<I, O>(mut self, task: &Task<I, O>) -> Self {
          if !task.standalone.is_empty() {
              self.tasks_with_standalone_options
                  .push(task.def.name.clone());
          }
          self.tasks.push(task.def.clone());
          self
      }
  ```
  rustdoc도 고친다 — `/// Adds a task. Its parents must be added to this workflow too.` 아래에 한 줄 더:
  ```rust
      /// The task is taken by reference and cloned in (a [`Task`] is a cheap
      /// handle: an `Arc` around the handler plus its options), so the caller
      /// keeps its own handle for `Context::parent_output` and
      /// [`WorkflowResult::output`](crate::WorkflowResult::output).
  ```

- [ ] 구조체 rustdoc 예제(`:39-61`)에서 `.task(fetch)` → `.task(&fetch)`, `.task(summarize)` → `.task(&summarize)`. 예제 안의 `let fetch = fetch.clone();` 복제는 **핸들러가 `'static`으로 가져가야 해서 여전히 필요하다** — 지우지 않는다.

- [ ] 같은 파일의 나머지 단위 테스트에서 `.task(X)` → `.task(&X)`. 호출부(`grep -n '\.task(' crates/hatchet-client/src/declare/workflow.rs`로 확인한 전부): `:481`, `:482`, `:545`(둘), `:642`, `:695`, `:696`, `:705`, `:706`, `:714`, `:734`, `:747`, `:776`, `:777`, `:810`, `:811`, `:830`, `:841`, `:849`, `:861`, `:892`, `:893`, `:906`, `:920`, `:941`. 임시 값을 넘기던 자리(`.task(task("build"))`, `.task(a.clone().parent(&a))`)는 `&`만 붙인다 — 임시의 수명이 문장 끝까지 이어지므로 그대로 컴파일된다. `:773-774`의 `fetch.def.handler.clone()` 선취는 이제 필요 없지만 **그대로 둔다** — 그 테스트가 증명하는 것은 짝짓기이고, 그 줄이 사라지면 의도가 흐려진다.

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare 2>&1 | tail -5
  ```
  기대: `test result: ok.` (실패 0)

- [ ] 나머지 호출부를 고친다. 한 번에 하나씩, 고칠 때마다 그 크레이트를 `cargo check`한다.
  - `src/declare/task.rs:312`: `let workflow = Workflow::new("pipeline").task(&fetch).task(&report);`
  - `src/client.rs:322`: `let workflow = client.workflow("pipeline").task(&task);` (뒤의 `assert_eq!(task.name(), …)`가 이제 복제 없이 성립한다)
  - `src/worker/mod.rs:899-900`: `.register(&Workflow::new("pipeline").task(&echo("build")))` / `.register(&Workflow::new("Pipeline").task(&echo("Build")))`
  - `tests/worker.rs:107-110`: `.task(&echo("fetch")).task(&echo("build"))`
  - `tests/context.rs:447`: `.task(&step)`; `:505`, `:542`: `.task(&fetch).task(&report)`
  - `tests/runs.rs:382-383`: `.task(&fetch).task(&report)` — 여기 있던 `.clone()` 두 개를 **지운다**(이 태스크의 요점이다)
  - `crates/hatchet-integration-tests/tests/engine/basics.rs:218-219`: 같은 식으로 `.clone()` 두 개 삭제
  - `…/scheduling.rs:82`: `.task(&lead).task(&hold)`
  - `…/lifecycle.rs:169`: `.task(&…)`

- [ ] `examples/dag_workflow.rs`를 정리한다. `:60-67`의
  ```rust
      // Kept for reading the run's output by task handle after both tasks are
      // moved into the workflow.
      let fetch_handle = fetch.clone();
      let summarize_handle = summarize.clone();
      let workflow = Workflow::new("dag-workflow-example")
          .task(fetch)
          .task(summarize);
  ```
  을
  ```rust
      let workflow = Workflow::new("dag-workflow-example")
          .task(&fetch)
          .task(&summarize);
  ```
  로 줄이고, `:88-89`의 `workflow_result.output(&fetch_handle)` / `output(&summarize_handle)`를 `output(&fetch)` / `output(&summarize)`로 바꾼다. `:41-44`의 주석("`summarize`'s handler keeps a clone of `fetch` — the original is moved into the workflow below")에서 **"the original is moved into the workflow below"를 지운다**(더는 사실이 아니다); 핸들러가 `'static` 클로저라서 복제가 필요하다는 부분은 남긴다.

- [ ] `docs/2026-09-19-hatchet-rs-design.md:91`의 스케치 `.task(a).task(b.parents([&a]));`를 현재 API에 맞춰 `.task(&a).task(&b);`로 고친다(그 줄 위아래 문맥을 읽고 최소로).

- [ ] 전체 검사 + 예제 빌드:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
  cargo test --workspace --all-features --locked && \
  cargo build -p hatchet-client --examples --locked && \
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked
  ```
  기대: 전부 종료 코드 0. `cargo test`의 doc-test도 통과해야 한다(`Doc-tests hatchet_client` → `test result: ok.`).

- [ ] Sacho 조각. `sacho add --section hatchet-client workflow-task-takes-a-reference` 후 그 파일에 **깨는 변경 표시와 이전/이후 코드**를 적는다:
  ```md
   -  **breaking:** `Workflow::task` now borrows the task instead of consuming
      it, matching `Task::parent`. A task handle stays usable after it is added
      to a workflow, so reading a run's output no longer needs a clone made in
      advance.

      Before:

      ```rust
      let fetch_handle = fetch.clone();
      let workflow = Workflow::new("pipeline").task(fetch);
      let total: u32 = workflow.run(&client, &input, RunOpts::default()).await?.output(&fetch_handle)?;
      ```

      After:

      ```rust
      let workflow = Workflow::new("pipeline").task(&fetch);
      let total: u32 = workflow.run(&client, &input, RunOpts::default()).await?.output(&fetch)?;
      ```
  ```
  그다음 `sacho fmt` (stale region이라고 하면 `sacho sync --force` 먼저) → `sacho check`. 기대: `sacho check`가 조용히 종료 코드 0.

- [ ] `git add -A crates docs changes.d CHANGES.md`

커밋 메시지(컨트롤러용): `feat(client)!: Workflow::task borrows its task`

---

### Task 2: `on_failure` + `Context::step_run_errors()`

**Produces:**
- `pub fn on_failure<I, O>(self, task: &Task<I, O>) -> Self` on `Workflow` → `CreateWorkflowVersionRequest.on_failure_task`(필드 9). 그 작업은 `tasks`에 **없고**, `Register.actions`에는 그 action id가 **있다**.
- `pub fn step_run_errors(&self) -> &BTreeMap<String, String>` on `Context`.
- 검증: 같은 이름의 작업을 `task()`와 `on_failure()`에 넘기면 `Error::InvalidDeclaration`(패닉 아님). `on_failure`를 두 번 부르는 것도, on-failure 작업이 부모를 갖는 것도, 단독 전용 옵션을 드는 것도 같은 오류.

**Files**
- modify: `crates/hatchet-client/src/declare/workflow.rs`
- modify: `crates/hatchet-client/src/context.rs`
- (Task 0 결론 (a)가 "v0.107.0 전용"이면) modify: `crates/hatchet-client/src/declare/workflow.rs`에 버전 게이트 — 아래 마지막 스텝 참조

**Steps**

- [ ] **`step_run_errors` 먼저.** 실패하는 테스트를 `crates/hatchet-client/src/context.rs`의 첫 `mod tests`(`:782` 이하, `context_for` 헬퍼가 있는 쪽)에 쓴다:
  ```rust
      #[test]
      fn step_run_errors_are_read_from_the_payload() {
          let payload = json!({
              "input": {},
              "step_run_errors": {"fetch": "boom", "build": "nope"}
          })
          .to_string();
          let ctx = context_for(&payload, CancellationToken::new()).unwrap();
          let errors = ctx.step_run_errors();
          assert_eq!(errors.len(), 2);
          assert_eq!(errors.get("fetch").map(String::as_str), Some("boom"));
          assert_eq!(errors.get("build").map(String::as_str), Some("nope"));
      }

      #[test]
      fn a_payload_without_step_run_errors_reports_none() {
          let ctx = context_for(r#"{"input":{}}"#, CancellationToken::new()).unwrap();
          assert!(ctx.step_run_errors().is_empty());
          let ctx = context_for("", CancellationToken::new()).unwrap();
          assert!(ctx.step_run_errors().is_empty());
      }
  ```
- [ ] 돌려서 실패를 본다:
  ```sh
  cargo test -p hatchet-client --lib context:: 2>&1 | tail -20
  ```
  기대: `error[E0599]: no method named \`step_run_errors\` found for struct \`Context\``.

- [ ] 구현. `crates/hatchet-client/src/context.rs`:
  - `use std::collections::BTreeMap;`를 파일 상단 `use` 목록에 더한다(이미 `HashMap`이 있다).
  - `ActionPayload`(`:118-125`)에 필드를 더한다:
    ```rust
        /// Errors of the tasks that already failed in this run, by task name.
        /// Only an on-failure task's payload carries these; the values are
        /// whatever the SDK that ran the failing task reported, verbatim.
        pub(crate) step_run_errors: BTreeMap<String, String>,
    ```
    (`BTreeMap`인 것은 순서가 정해져 있어야 테스트와 `Debug`가 안정적이기 때문이다.)
  - 조회 메서드 블록(`impl Context`, `parent_output_by_name` 뒤 `:239` 근처)에:
    ```rust
        /// The errors of the tasks that failed before this one, by task name.
        ///
        /// Only a task declared with [`Workflow::on_failure`] receives these;
        /// for any other task the map is empty. The values are the failure
        /// messages exactly as the SDK that ran the failing task reported
        /// them — this SDK does not parse them, and another SDK's message may
        /// carry its own structure (the Python SDK, for one, serialises its
        /// exception into the string).
        ///
        /// ```
        /// # use hatchet_client::{Context, TaskBuilder, TaskError};
        /// let cleanup = TaskBuilder::<(), String>::new("cleanup").handler(
        ///     |ctx: Context, _input: ()| async move {
        ///         let summary: Vec<String> = ctx
        ///             .step_run_errors()
        ///             .iter()
        ///             .map(|(task, error)| format!("{task}: {error}"))
        ///             .collect();
        ///         Ok(summary.join("; "))
        ///     },
        /// );
        /// # let _ = cleanup;
        /// ```
        pub fn step_run_errors(&self) -> &BTreeMap<String, String> {
            &self.inner.payload.step_run_errors
        }
    ```
- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib context::` → `test result: ok.`

- [ ] **이제 `on_failure`.** 실패하는 테스트를 `crates/hatchet-client/src/declare/workflow.rs`의 `mod tests`에 쓴다(합격 기준 1과 4):
  ```rust
      #[test]
      fn an_on_failure_task_maps_to_its_own_field_and_not_to_tasks() {
          let build = task("build");
          let cleanup = task("cleanup");
          let definition = Workflow::new("pipeline")
              .task(&build)
              .on_failure(&cleanup)
              .definition();

          let request = definition.to_request("dev_").unwrap();
          assert_eq!(
              task_names(&definition.tasks),
              ["build"],
              "the on-failure task is not one of the workflow's tasks"
          );
          assert_eq!(request.tasks.len(), 1);
          assert_eq!(request.tasks[0].readable_id, "build");
          let on_failure = request
              .on_failure_task
              .expect("the on-failure task is sent in its own field");
          assert_eq!(
              on_failure,
              v1::CreateTaskOpts {
                  readable_id: "cleanup".to_string(),
                  action: "dev_pipeline:cleanup".to_string(),
                  inputs: "{}".to_string(),
                  slot_requests: default_slots(),
                  ..Default::default()
              }
          );

          let ids: Vec<String> = definition
              .actions("dev_")
              .unwrap()
              .into_iter()
              .map(|(id, _)| id)
              .collect();
          assert_eq!(
              ids,
              ["dev_pipeline:build", "dev_pipeline:cleanup"],
              "the worker must register the on-failure action too"
          );
      }

      #[test]
      fn the_same_task_in_task_and_on_failure_is_an_error_not_a_panic() {
          let build = task("build");
          let err = Workflow::new("pipeline")
              .task(&build)
              .on_failure(&build)
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("build"), "{err}");
      }

      #[test]
      fn declaring_two_on_failure_tasks_is_an_error() {
          let err = Workflow::new("pipeline")
              .task(&task("build"))
              .on_failure(&task("a"))
              .on_failure(&task("b"))
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("on_failure"), "{err}");
      }

      #[test]
      fn an_on_failure_task_with_a_parent_is_an_error() {
          let build = task("build");
          let err = Workflow::new("pipeline")
              .task(&build)
              .on_failure(&task("cleanup").parent(&build))
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("cleanup"), "{err}");
      }

      #[test]
      fn standalone_only_options_on_an_on_failure_task_are_an_error() {
          let triggered = TaskBuilder::<serde_json::Value, serde_json::Value>::new("cleanup")
              .on_events(["push"])
              .handler(|_ctx, input| async move { Ok(input) });
          let err = Workflow::new("pipeline")
              .task(&task("build"))
              .on_failure(&triggered)
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("cleanup"), "{err}");
      }
  ```
- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib declare::workflow 2>&1 | tail -20` → `error[E0599]: no method named \`on_failure\` found for struct \`Workflow\``.

- [ ] 구현. `crates/hatchet-client/src/declare/workflow.rs`:
  - `Workflow` 구조체(`:68-74`)와 `Workflow::new`(`:103-110`), `Register for Workflow`(`:181-189`), `WorkflowDef`(`:208-216`)에 필드를 더한다. 둘 다 **`Vec<TaskDef>`이고 최대 1개**다 — 두 번 선언한 것을 패닉이 아니라 `validate()`의 오류로 보고하기 위해서다:
    ```rust
        /// The task to run when the workflow fails. At most one; a second
        /// declaration is reported by `validate`, not by a panic.
        on_failure: Vec<TaskDef>,
    ```
    `Register for Workflow`와 `Register for Task`(`:194-204`)에도 각각 `on_failure: self.on_failure.clone()` / `on_failure: Vec::new()`를 더한다.
  - 빌더(`Workflow::task` 바로 아래):
    ```rust
        /// Runs `task` once if the workflow fails, whatever failed in it.
        ///
        /// The task receives the *workflow's* input, and its output is
        /// discarded. It reads what went wrong with
        /// [`Context::step_run_errors`](crate::Context::step_run_errors). It
        /// is not one of the workflow's tasks — it has no parents, nothing
        /// depends on it, and it never runs when the workflow succeeds.
        ///
        /// Declaring it twice, giving it a parent, passing a task that is
        /// already one of the workflow's tasks, or setting standalone-only
        /// options on it are all
        /// [`Error::InvalidDeclaration`] at registration.
        pub fn on_failure<I, O>(mut self, task: &Task<I, O>) -> Self {
            if !task.standalone.is_empty() {
                self.tasks_with_standalone_options
                    .push(task.def.name.clone());
            }
            self.on_failure.push(task.def.clone());
            self
        }
    ```
  - `WorkflowDef::actions`(`:226-234`): `self.tasks.iter()` 뒤에 `.chain(self.on_failure.iter())`를 붙인다.
  - `WorkflowDef::to_request`(`:242-265`): `on_failure_task: self.on_failure.first().map(|task| task_opts(&workflow, task)),`를 더한다.
  - `WorkflowDef::validate`(`:268-353`)에 검사 네 가지를 더한다. **이름 검사·동시성 검사는 on-failure 작업에도 걸리게** 기존 루프의 대상을 넓힌다. 기존 `let mut seen = HashSet::new();` 루프(`:289-303`) 바로 뒤에:
    ```rust
            if self.on_failure.len() > 1 {
                return Err(Error::InvalidDeclaration(format!(
                    "workflow `{name}` declares on_failure more than once; there can be only one"
                )));
            }
            for hook in &self.on_failure {
                if let Some(reason) = invalid_name_reason(&hook.name) {
                    return Err(Error::InvalidDeclaration(format!(
                        "the on-failure task `{}` of workflow `{name}` has an invalid name: \
                         {reason}",
                        hook.name
                    )));
                }
                if !hook.parents.is_empty() {
                    return Err(Error::InvalidDeclaration(format!(
                        "the on-failure task `{}` of workflow `{name}` has parents; it runs on \
                         its own when the workflow fails, so it cannot depend on a task",
                        hook.name
                    )));
                }
                if seen.contains(&hook.name.to_lowercase()) {
                    return Err(Error::InvalidDeclaration(format!(
                        "task `{}` of workflow `{name}` is both one of its tasks and its \
                         on-failure task (names are compared case-insensitively)",
                        hook.name
                    )));
                }
                for concurrency in &hook.options.concurrency {
                    concurrency.validate().map_err(|reason| {
                        Error::InvalidDeclaration(format!(
                            "the on-failure task `{}` of workflow `{name}`: {reason}",
                            hook.name
                        ))
                    })?;
                }
            }
    ```
    (`seen`은 그 앞 루프가 채운 소문자 작업 이름 집합이다. `let mut seen`은 그대로 두고 루프 뒤에서 읽기만 한다.)

- [ ] 돌려서 통과를 본다:
  ```sh
  cargo test -p hatchet-client --lib declare::workflow 2>&1 | tail -5
  ```
  기대: `test result: ok.`

- [ ] 워커 쪽 확인 테스트를 `crates/hatchet-client/tests/worker.rs`에 하나 더한다(합격 기준 1의 `Register.actions` 부분을 목 엔진으로). **`startup_checks_the_version_then_puts_workflows_then_registers`(`tests/worker.rs:95-139`)를 그대로 본떠 쓴다** — 그 파일의 자유 함수 `client_for(&engine)`와 `echo(name)`, `engine.requests::<WorkerRegisterRequest>()[0]`, 그리고 `Register.actions`가 정렬되어 온다는 사실(`worker/mod.rs:218-222`)이 그 테스트에 다 있다:
  ```rust
  /// The on-failure task's action has to be in `Register.actions`, or the
  /// engine has nowhere to send it — the Go SDK registers it separately for
  /// the same reason (`sdks/go/client.go:332-341`). And the on-failure task
  /// must not show up in the `PutWorkflow` request's `tasks`.
  #[tokio::test]
  async fn a_workflow_registers_its_on_failure_action_but_not_as_a_task() {
      let engine = MockEngine::start().await;
      let client = client_for(&engine);
      let build = echo("build");
      let cleanup = echo("cleanup");

      let _worker = client
          .worker("agent")
          .register(
              &hatchet_client::Workflow::new("pipeline")
                  .task(&build)
                  .on_failure(&cleanup),
          )
          .build()
          .await
          .expect("the mock engine registers the worker");

      let register = &engine.requests::<WorkerRegisterRequest>()[0];
      let mut actions = register.actions.clone();
      actions.sort();
      assert_eq!(actions, ["dev_pipeline:build", "dev_pipeline:cleanup"]);

      let put = &engine.requests::<CreateWorkflowVersionRequest>()[0];
      assert_eq!(
          put.tasks
              .iter()
              .map(|task| task.readable_id.as_str())
              .collect::<Vec<_>>(),
          ["build"]
      );
      assert_eq!(
          put.on_failure_task
              .as_ref()
              .map(|task| task.action.as_str()),
          Some("dev_pipeline:cleanup")
      );
  }
  ```
  `CreateWorkflowVersionRequest`를 파일 상단 `use hatchet_client::hatchet_proto::…`에 더한다(`root::` 목록과 별개로 `v1::CreateWorkflowVersionRequest`). `engine.requests::<T>()`가 타입으로 거르는지 RPC 이름으로 거르는지 먼저 `crates/hatchet-testkit/src/lib.rs`에서 확인하고, 이름으로 걸러야 하면 `requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")`를 쓴다.
  돌린다: `cargo test -p hatchet-client --test worker 2>&1 | tail -5` → `test result: ok.`

- [ ] **버전 게이트(Task 0 결론 (a)가 "v0.107.0 전용"일 때만).** 그럴 때는 `to_request`에서 `on_failure_task`를 채우기 전에 막을 방법이 없다(선언 시점에 엔진 버전을 모른다) → `WorkerBuilder::build`가 이미 부르는 `check_engine_version()` 뒤, `declaration.to_request` 앞(`worker/mod.rs:170-176`)에서 "엔진 버전이 X 미만인데 `on_failure`가 선언되었다"를 `Error::InvalidDeclaration`(또는 기존의 버전 오류 변형)으로 막고, 그 경로를 테스트한다. **결론 (a)가 "필요 없음"이면 이 스텝은 건너뛰고 보고서에 "게이트 불필요 — Task 0 근거"라고 적는다.**

- [ ] 전체 검사:
  ```sh
  cargo fmt --all --check && \
  cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
  cargo test --workspace --all-features --locked && \
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked
  ```
  기대: 전부 종료 코드 0.
- [ ] `git add crates`

커밋 메시지(컨트롤러용): `feat(client): on_failure tasks and Context::step_run_errors`

---

### Task 3: `on_success` (Python 방식 — 잎 작업 전부를 부모로 둔 평범한 작업)

**Produces:** `pub fn on_success<I, O>(self, task: &Task<I, O>) -> Self`. 와이어에는 `on_success_task` 필드가 없으므로(`api-contracts/v1/workflows.proto:97-116`), `tasks` 배열 끝에 항목 하나를 더 넣고 그 `parents`를 잎 작업 전부로 채운다 — Python과 같다(`sdks/python/hatchet_sdk/runnables/workflow.py:202-220`). Go SDK에는 이 기능이 아예 없다.

**Files**
- modify: `crates/hatchet-client/src/declare/workflow.rs`

**Steps**

- [ ] 실패하는 테스트를 `mod tests`에 쓴다(합격 기준 2):
  ```rust
      #[test]
      fn an_on_success_task_is_an_ordinary_task_parented_on_every_leaf() {
          // fetch → build → package, and fetch → lint. Leaves: package, lint.
          let fetch = task("fetch");
          let build = task("build").parent(&fetch);
          let package = task("package").parent(&build);
          let lint = task("lint").parent(&fetch);
          let announce = task("announce");

          let request = Workflow::new("pipeline")
              .task(&fetch)
              .task(&build)
              .task(&package)
              .task(&lint)
              .on_success(&announce)
              .definition()
              .to_request("dev_")
              .unwrap();

          assert_eq!(
              request
                  .tasks
                  .iter()
                  .map(|task| task.readable_id.as_str())
                  .collect::<Vec<_>>(),
              ["fetch", "build", "package", "lint", "announce"],
              "the on-success task is the last of the workflow's tasks"
          );
          let announce_opts = request.tasks.last().unwrap();
          assert_eq!(announce_opts.action, "dev_pipeline:announce");
          assert_eq!(
              announce_opts.parents,
              ["package", "lint"],
              "its parents are exactly the leaves, in declaration order"
          );
          assert!(request.on_failure_task.is_none());
      }

      #[test]
      fn a_single_task_workflow_parents_its_on_success_task_on_that_task() {
          let build = task("build");
          let request = Workflow::new("pipeline")
              .task(&build)
              .on_success(&task("announce"))
              .definition()
              .to_request("")
              .unwrap();
          assert_eq!(request.tasks.last().unwrap().parents, ["build"]);
      }

      #[test]
      fn an_on_success_task_may_not_collide_with_a_task_or_be_declared_twice() {
          let build = task("build");
          let err = Workflow::new("pipeline")
              .task(&build)
              .on_success(&build)
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");

          let err = Workflow::new("pipeline")
              .task(&task("build"))
              .on_success(&task("a"))
              .on_success(&task("b"))
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("on_success"), "{err}");
      }

      #[test]
      fn on_success_and_on_failure_may_not_share_a_name() {
          let err = Workflow::new("pipeline")
              .task(&task("build"))
              .on_failure(&task("after"))
              .on_success(&task("After"))
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
      }

      #[test]
      fn an_on_success_task_is_registered_as_an_action() {
          let definition = Workflow::new("pipeline")
              .task(&task("build"))
              .on_failure(&task("cleanup"))
              .on_success(&task("announce"))
              .definition();
          let ids: Vec<String> = definition
              .actions("")
              .unwrap()
              .into_iter()
              .map(|(id, _)| id)
              .collect();
          assert_eq!(
              ids,
              ["pipeline:build", "pipeline:cleanup", "pipeline:announce"]
          );
      }
  ```
- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib declare::workflow 2>&1 | tail -20` → `no method named \`on_success\``.

- [ ] 구현. `crates/hatchet-client/src/declare/workflow.rs`:
  - `Workflow`·`WorkflowDef`·두 `Register` impl에 `on_success: Vec<TaskDef>`를 Task 2의 `on_failure`와 같은 방식으로 더한다.
  - 빌더:
    ```rust
        /// Runs `task` once, after every other task in the workflow has
        /// succeeded.
        ///
        /// The engine has no field for this — `CreateWorkflowVersionRequest`
        /// only carries `on_failure_task`. So this is registered as an
        /// ordinary task whose parents are every *leaf* of the workflow (the
        /// tasks no other task depends on), which is how the official Python
        /// SDK does it. The Go SDK has no equivalent at all.
        ///
        /// Being an ordinary task, it can read its parents' outputs with
        /// [`Context::parent_output`](crate::Context::parent_output), and a
        /// failure anywhere upstream means it never runs.
        ///
        /// Declaring it twice, giving it parents of its own, passing a task
        /// that is already one of the workflow's tasks or its on-failure
        /// task, or setting standalone-only options on it are all
        /// [`Error::InvalidDeclaration`] at registration.
        pub fn on_success<I, O>(mut self, task: &Task<I, O>) -> Self {
            if !task.standalone.is_empty() {
                self.tasks_with_standalone_options
                    .push(task.def.name.clone());
            }
            self.on_success.push(task.def.clone());
            self
        }
    ```
  - 잎 계산을 파일 아래쪽(`task_opts` 옆)에 자유 함수로:
    ```rust
    /// The tasks nothing else depends on, in declaration order.
    ///
    /// Only the workflow's own tasks are considered: the on-failure task is
    /// not one of them, and the on-success task is the one whose parents are
    /// being computed.
    fn leaf_names(tasks: &[TaskDef]) -> Vec<String> {
        let has_a_child: HashSet<&str> = tasks
            .iter()
            .flat_map(|task| task.parents.iter().map(String::as_str))
            .collect();
        tasks
            .iter()
            .filter(|task| !has_a_child.contains(task.name.as_str()))
            .map(|task| task.name.clone())
            .collect()
    }
    ```
  - `WorkflowDef::to_request`의 `tasks:` 매핑을 바꾼다 — 기존 `self.tasks.iter().map(…)`의 결과 뒤에 on-success 항목을 붙인다:
    ```rust
            let mut tasks: Vec<v1::CreateTaskOpts> = self
                .tasks
                .iter()
                .map(|task| task_opts(&workflow, task))
                .collect();
            if let Some(hook) = self.on_success.first() {
                let mut opts = task_opts(&workflow, hook);
                opts.parents = leaf_names(&self.tasks);
                tasks.push(opts);
            }
    ```
    그리고 구조체 리터럴에서 `tasks,`를 쓴다.
  - `WorkflowDef::actions`의 체인에 `.chain(self.on_success.iter())`를 **`on_failure` 다음에** 더한다(위 테스트가 그 순서를 고정한다).
  - `validate`: Task 2에서 `on_failure`에 쓴 루프를 두 훅 모두에 돌도록 일반화한다. 구체적으로 Task 2의 블록을
    ```rust
            for (label, hooks) in [("on_failure", &self.on_failure), ("on_success", &self.on_success)]
            {
                if hooks.len() > 1 {
                    return Err(Error::InvalidDeclaration(format!(
                        "workflow `{name}` declares {label} more than once; there can be only one"
                    )));
                }
                for hook in hooks {
                    if let Some(reason) = invalid_name_reason(&hook.name) { … }
                    if !hook.parents.is_empty() { … }
                    if !seen.insert(hook.name.to_lowercase()) {
                        return Err(Error::InvalidDeclaration(format!(
                            "task `{}` of workflow `{name}` is used more than once (as a task, \
                             an on-failure task or an on-success task); names are compared \
                             case-insensitively",
                            hook.name
                        )));
                    }
                    for concurrency in &hook.options.concurrency { … }
                }
            }
    ```
    로 바꾼다. `seen.contains`가 아니라 **`seen.insert`**를 쓰는 것이 핵심이다 — 그래야 `on_failure`와 `on_success`가 서로 같은 이름인 경우도 잡힌다. 오류 문구는 세 곳 모두에 맞게 위처럼 일반화하고, Task 2가 남긴 `contains` 판 블록은 지운다. Task 2의 테스트 중 `err.to_string().contains("build")`를 보는 것들이 계속 통과하는지 확인한다(새 문구에 `{hook.name}`이 들어 있으므로 통과한다).

- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib declare 2>&1 | tail -5` → `test result: ok.` (Task 2의 테스트도 전부 포함)

- [ ] 전체 검사(Task 2와 같은 다섯 줄). 기대: 종료 코드 0.
- [ ] `git add crates`

커밋 메시지(컨트롤러용): `feat(client): on_success tasks, parented on the workflow's leaves`

---

### Task 4: `TaskBuilder::workflow_concurrency` + `Concurrency`의 `name`·`tenant_scoped`·`max_runs_expression`

**Produces:**
- `impl<I, O> TaskBuilder<I, O> { pub fn workflow_concurrency(self, concurrency: Concurrency) -> Self }` — 단독 작업에 **워크플로 수준** 동시성(`concurrency_arr`)을 건다. `TaskBuilder::concurrency`는 지금처럼 작업 수준(`CreateTaskOpts.concurrency`)이다.
- `impl Concurrency { pub fn name(self, …) -> Self; pub fn tenant_scoped(self) -> Self; pub fn max_runs_expression(self, …) -> Self }`.
- 검증: `tenant_scoped()`를 쓰면서 `name(..)`이 없으면 `Error::InvalidDeclaration`(Corrections #4).

**Files**
- modify: `crates/hatchet-client/src/declare/options.rs`
- modify: `crates/hatchet-client/src/declare/task.rs`
- modify: `crates/hatchet-client/src/declare/workflow.rs` (단독 전용 옵션 오류 문구)

**Steps**

- [ ] `Concurrency`의 실패하는 테스트를 `crates/hatchet-client/src/declare/options.rs`의 `mod tests`에 쓴다:
  ```rust
      #[test]
      fn concurrency_maps_the_name_tenant_scope_and_max_runs_expression() {
          let concurrency = Concurrency::expr("input.tenant")
              .name("per-tenant")
              .tenant_scoped()
              .max_runs_expression("input.limit");
          assert_eq!(
              concurrency.to_proto(),
              v1::Concurrency {
                  expression: "input.tenant".to_string(),
                  name: Some("per-tenant".to_string()),
                  is_tenant_scoped: Some(true),
                  max_runs_expression: Some("input.limit".to_string()),
                  ..Default::default()
              }
          );
      }

      #[test]
      fn a_workflow_scoped_entry_sends_neither_the_tenant_flag_nor_a_name() {
          // The Go SDK sets `Name` only when it is non-empty and
          // `IsTenantScoped` only when true (declaration.go:763-791); an
          // unset optional is how the engine hears "default".
          let proto = Concurrency::expr("input.user").max_runs(2).to_proto();
          assert_eq!(proto.name, None);
          assert_eq!(proto.is_tenant_scoped, None);
          assert_eq!(proto.max_runs_expression, None);
      }

      #[test]
      fn a_tenant_scoped_entry_without_a_name_is_invalid() {
          let err = Concurrency::expr("input.tenant")
              .tenant_scoped()
              .validate()
              .unwrap_err();
          assert!(err.contains("name"), "{err}");
      }
  ```
- [ ] 돌려서 실패를 본다: `cargo test -p hatchet-client --lib declare::options 2>&1 | tail -20` → `no method named \`name\``.

- [ ] 구현. `crates/hatchet-client/src/declare/options.rs`:
  - `Concurrency`(`:19-23`)에 세 필드:
    ```rust
        name: Option<String>,
        is_tenant_scoped: bool,
        max_runs_expression: Option<String>,
    ```
    `Concurrency::expr`(`:27-33`)의 초기화에 `name: None, is_tenant_scoped: false, max_runs_expression: None`을 더한다.
  - 빌더 세 개를 `strategy` 아래에:
    ```rust
        /// Names this entry. Required for a tenant-scoped strategy, where the
        /// name is what makes two workflows share one limit; ignored
        /// otherwise.
        pub fn name(mut self, name: impl Into<String>) -> Self {
            self.name = Some(name.into());
            self
        }

        /// Shares this limit with every other workflow declaring a
        /// tenant-scoped entry of the same [`name`](Concurrency::name),
        /// rather than keeping it to this workflow.
        ///
        /// A tenant-scoped entry without a name is an
        /// [`Error::InvalidDeclaration`](crate::Error::InvalidDeclaration) at
        /// registration.
        pub fn tenant_scoped(mut self) -> Self {
            self.is_tenant_scoped = true;
            self
        }

        /// Takes the limit from a CEL expression over the run's input instead
        /// of a fixed number, evaluated per group. Overrides
        /// [`max_runs`](Concurrency::max_runs) for the groups it applies to.
        pub fn max_runs_expression(mut self, expression: impl Into<String>) -> Self {
            self.max_runs_expression = Some(expression.into());
            self
        }
    ```
  - `validate`(`:48-53`)에:
    ```rust
            if self.is_tenant_scoped && self.name.is_none() {
                return Err(
                    "a tenant-scoped concurrency entry needs a name; it is what makes two \
                     workflows share one limit"
                        .to_string(),
                );
            }
    ```
  - `to_proto`(`:55-75`)에 세 필드를 더한다. **Go와 같이 참일 때만 보낸다**:
    ```rust
            name: self.name.clone(),
            is_tenant_scoped: self.is_tenant_scoped.then_some(true),
            max_runs_expression: self.max_runs_expression.clone(),
    ```
    (`..Default::default()`가 남은 필드를 덮으니 구조체 리터럴 안의 위치는 자유다.)

- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib declare::options 2>&1 | tail -5` → `test result: ok.`

- [ ] `workflow_concurrency`의 실패하는 테스트를 `crates/hatchet-client/src/declare/workflow.rs`의 `mod tests`에 쓴다(합격 기준 3):
  ```rust
      #[test]
      fn workflow_concurrency_on_a_standalone_task_goes_to_the_workflow_field() {
          let agent_run = TaskBuilder::<serde_json::Value, serde_json::Value>::new("agent-run")
              .workflow_concurrency(Concurrency::expr("input.key").max_runs(1))
              .handler(|_ctx, input| async move { Ok(input) });

          let request = agent_run.definition().to_request("").unwrap();

          assert_eq!(
              request.concurrency_arr,
              [v1::Concurrency {
                  expression: "input.key".to_string(),
                  max_runs: Some(1),
                  ..Default::default()
              }]
          );
          assert!(
              request.tasks[0].concurrency.is_empty(),
              "workflow-level concurrency must not land on the task"
          );
          assert!(request.concurrency.is_none(), "the singular field is never used");
      }

      #[test]
      fn task_concurrency_on_a_standalone_task_stays_on_the_task() {
          let agent_run = TaskBuilder::<serde_json::Value, serde_json::Value>::new("agent-run")
              .concurrency(Concurrency::expr("input.key").max_runs(1))
              .handler(|_ctx, input| async move { Ok(input) });

          let request = agent_run.definition().to_request("").unwrap();

          assert_eq!(request.tasks[0].concurrency.len(), 1);
          assert!(request.concurrency_arr.is_empty());
      }

      #[test]
      fn workflow_concurrency_on_a_task_inside_a_workflow_is_an_error() {
          let bad = TaskBuilder::<serde_json::Value, serde_json::Value>::new("build")
              .workflow_concurrency(Concurrency::expr("input.key").max_runs(1))
              .handler(|_ctx, input| async move { Ok(input) });
          let err = Workflow::new("pipeline")
              .task(&bad)
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("workflow concurrency"), "{err}");
      }

      #[test]
      fn a_tenant_scoped_entry_without_a_name_is_rejected_at_registration() {
          let err = Workflow::new("pipeline")
              .concurrency(Concurrency::expr("input.tenant").tenant_scoped())
              .task(&task("build"))
              .definition()
              .to_request("")
              .unwrap_err();
          assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
          assert!(err.to_string().contains("name"), "{err}");
      }
  ```
- [ ] 돌려서 실패를 본다 → `no method named \`workflow_concurrency\``.

- [ ] 구현. `crates/hatchet-client/src/declare/task.rs`의 `impl<I, O> TaskBuilder<I, O>`에서 `concurrency`(`:167-170`) 바로 아래:
  ```rust
      /// Adds a concurrency limit across *runs of this task as a workflow*,
      /// rather than on the task itself — `CreateWorkflowVersionRequest`'s
      /// `concurrency_arr` instead of `CreateTaskOpts.concurrency`. Standalone
      /// registration only; inside a [`Workflow`](crate::Workflow), use
      /// [`Workflow::concurrency`](crate::Workflow::concurrency).
      pub fn workflow_concurrency(mut self, concurrency: Concurrency) -> Self {
          self.standalone.concurrency.push(concurrency);
          self
      }
  ```
  (`WorkflowOptions::concurrency`는 이미 있고 `is_empty`가 이미 본다 — `declare/task.rs:52`, `:62`. `to_request`의 `concurrency_arr` 매핑도 이미 `options.concurrency`를 읽는다 — `declare/workflow.rs:258-262`. 그래서 새 배선이 없다.)
  `TaskBuilder`의 구조체 rustdoc(`:84-92`)의 "standalone registration only" 목록에 `workflow_concurrency`를 더한다.

- [ ] `crates/hatchet-client/src/declare/workflow.rs:281-287`의 오류 문구에 새 옵션을 더한다:
  ```rust
                  "task `{task}` in workflow `{name}` sets standalone-only options \
                   (description, version, event or cron triggers, cron input, default \
                   priority, workflow concurrency); set them on the workflow instead"
  ```

- [ ] 돌려서 통과를 본다: `cargo test -p hatchet-client --lib declare 2>&1 | tail -5` → `test result: ok.`

- [ ] 전체 검사(다섯 줄). 기대: 종료 코드 0.
- [ ] `git add crates`

커밋 메시지(컨트롤러용): `feat(client): workflow-level concurrency for standalone tasks; named, tenant-scoped and expression limits`

---

### Task 5: 통합 테스트 — 합격 기준 5·6·7 (**Docker 필요**)

**Produces:** `crates/hatchet-integration-tests/tests/engine/declaration.rs`, **두 엔진 버전에서 통과**(Task 0 결론 (a)·(b)가 게이트를 요구하면 그 버전에서는 건너뛰고, 대신 게이트 동작을 검증하는 테스트를 하나 둔다 — 「전 단계 공통 규칙」).

**Files**
- create: `crates/hatchet-integration-tests/tests/engine/declaration.rs`
- modify: `crates/hatchet-integration-tests/tests/engine.rs`

**Steps**

- [ ] `tests/engine.rs`에 모듈을 더한다(알파벳 순서 유지: `basics` 다음):
  ```rust
  #[path = "engine/declaration.rs"]
  mod declaration;
  ```
- [ ] **기준 5** — `crates/hatchet-integration-tests/tests/engine/declaration.rs`에:
  ```rust
  //! What the engine does with the declaration fields P1 added:
  //! `on_failure` (criterion 5), `on_success` (criterion 6) and
  //! workflow-level concurrency on a standalone task (criterion 7).

  use std::collections::BTreeMap;
  use std::time::{Duration, Instant};

  use hatchet_client::{
      Concurrency, Context, Error, RunOpts, TaskBuilder, TaskError, Workflow,
  };
  use serde::{Deserialize, Serialize};
  use tokio::sync::mpsc;

  use crate::harness;

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Job {
      key: String,
  }

  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Done {
      ok: bool,
  }

  /// Criterion 5: a workflow whose only task fails runs its `on_failure`
  /// task, and that task sees the failure in `Context::step_run_errors`.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn an_on_failure_task_runs_and_sees_the_failure() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("on-failure");
      let client = engine.client(&namespace);

      let (reported, mut reports) = mpsc::unbounded_channel();
      let boom = TaskBuilder::<Job, Done>::new("boom")
          .handler(|_ctx, _input: Job| async move { Err(TaskError::new("the task gave up")) });
      let cleanup = TaskBuilder::<Job, Done>::new("cleanup").handler(
          move |ctx: Context, _input: Job| {
              let reported = reported.clone();
              async move {
                  let errors: BTreeMap<String, String> = ctx.step_run_errors().clone();
                  let _ = reported.send(errors);
                  Ok(Done { ok: true })
              }
          },
      );
      let workflow = Workflow::new("failing").task(&boom).on_failure(&cleanup);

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

      let result = harness::within(
          "running the failing workflow",
          workflow.run(&client, &Job { key: "k".to_string() }, RunOpts::default()),
      )
      .await;
      assert!(
          matches!(result, Err(Error::RunFailed { .. })),
          "the workflow fails: {result:?}"
      );

      let errors = harness::within("the on-failure task reporting", reports.recv())
          .await
          .expect("the on-failure task ran before the channel closed");
      running.stop().await;

      assert!(
          errors.contains_key("boom"),
          "step_run_errors is keyed by task name: {errors:?}"
      );
      assert!(
          errors["boom"].contains("the task gave up"),
          "the failing task's message comes through: {errors:?}"
      );
  }
  ```
  **주의:** `step_run_errors`의 키와 값의 정확한 모양은 **Task 0의 「on-failure `action_payload` 원문」이 확정한다.** 위 단언(키 = `"boom"`, 값이 메시지를 포함)이 Task 0의 관찰과 다르면 **테스트를 관찰에 맞추지 말고**, 어느 쪽이 맞는지 판단해 보고서에 적는다(SDK 쪽이 틀렸으면 SDK를 고친다 — 「Global Constraints」).

- [ ] 한 버전으로 먼저 돌린다(짧게, 백그라운드 + 확인):
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored --test-threads=4 an_on_failure_task_runs_and_sees_the_failure
  ```
  기대: `test result: ok. 1 passed`.

- [ ] **기준 6** — 같은 파일에:
  ```rust
  /// Criterion 6: a two-task DAG with an `on_success` task runs it last, and
  /// only when both upstream tasks succeeded.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn an_on_success_task_runs_last_and_only_on_success() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("on-success");
      let client = engine.client(&namespace);

      let (announced, mut announcements) = mpsc::unbounded_channel();
      let fetch = TaskBuilder::<Job, Done>::new("fetch")
          .handler(|_ctx, _input: Job| async move { Ok(Done { ok: true }) });
      let build = TaskBuilder::<Job, Done>::new("build")
          .handler(|_ctx, input: Job| async move {
              if input.key == "fail" {
                  return Err(TaskError::new("asked to fail"));
              }
              Ok(Done { ok: true })
          })
          .parent(&fetch);
      let announce = TaskBuilder::<Job, Done>::new("announce")
          .handler(move |ctx: Context, _input: Job| {
              let announced = announced.clone();
              async move {
                  // Parented on the leaf, so its output is readable here.
                  let upstream: Done = ctx.parent_output_by_name("build")?;
                  let _ = announced.send(upstream.ok);
                  Ok(Done { ok: true })
              }
          });
      let workflow = Workflow::new("finishing")
          .task(&fetch)
          .task(&build)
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

      let result = harness::within(
          "running the succeeding workflow",
          workflow.run(&client, &Job { key: "ok".to_string() }, RunOpts::default()),
      )
      .await
      .expect("the workflow succeeds");
      let announced_ok = harness::within("the on-success task reporting", announcements.recv())
          .await
          .expect("the on-success task ran");
      assert!(announced_ok, "it read the leaf task's output");
      let _: Done = result
          .output_by_name("announce")
          .expect("the on-success task is one of the run's results");

      // And now the failing half: nothing should reach the channel.
      let result = harness::within(
          "running the failing workflow",
          workflow.run(&client, &Job { key: "fail".to_string() }, RunOpts::default()),
      )
      .await;
      assert!(
          matches!(result, Err(Error::RunFailed { .. })),
          "the workflow fails: {result:?}"
      );
      // The run is already over; give the engine a grace period in which it
      // could wrongly assign the on-success task, then insist it did not.
      tokio::time::sleep(Duration::from_secs(10)).await;
      running.stop().await;
      assert!(
          announcements.try_recv().is_err(),
          "the on-success task must not run when a task failed"
      );
  }
  ```
- [ ] 돌려서 통과를 본다(위와 같은 형태, 테스트 이름만 바꾼다). 기대: `1 passed`.

- [ ] **기준 7** — 같은 파일에. `scheduling::a_concurrency_key_serialises_runs`의 모양을 따른다(워커 슬롯을 넉넉히 줘야 "겹치지 않은 이유"가 세마포어가 아니라 동시성 키임이 증명된다):
  ```rust
  #[derive(Debug, Clone, Serialize, Deserialize)]
  struct Span {
      started_ms: u128,
      ended_ms: u128,
  }

  /// Criterion 7: `TaskBuilder::workflow_concurrency` on a standalone task
  /// reaches `concurrency_arr`, and two runs sharing a key do not overlap.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn workflow_concurrency_serialises_a_standalone_tasks_runs() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("wf-concurrency");
      let client = engine.client(&namespace);

      let origin = Instant::now();
      let work = TaskBuilder::<Job, Span>::new("work")
          .workflow_concurrency(Concurrency::expr("input.key").max_runs(1))
          .handler(move |_ctx: Context, _input: Job| async move {
              let started_ms = origin.elapsed().as_millis();
              tokio::time::sleep(Duration::from_secs(3)).await;
              Ok(Span {
                  started_ms,
                  ended_ms: origin.elapsed().as_millis(),
              })
          });

      let worker = harness::within(
          "registering the worker",
          client
              .worker(format!("worker-{namespace}"))
              .slots(4)
              .register(&work)
              .build(),
      )
      .await
      .expect("the worker registers with the engine");
      let running = harness::spawn(worker);

      let input = Job { key: "same".to_string() };
      let first = harness::within("triggering the first run", work.run_no_wait(&client, &input, RunOpts::default()))
          .await
          .expect("the first trigger succeeds");
      let second = harness::within("triggering the second run", work.run_no_wait(&client, &input, RunOpts::default()))
          .await
          .expect("the second trigger succeeds");

      let a = harness::within_for("the first run", Duration::from_secs(90), first.result())
          .await
          .expect("the first run finishes");
      let b = harness::within_for("the second run", Duration::from_secs(90), second.result())
          .await
          .expect("the second run finishes");
      running.stop().await;

      let (early, late) = if a.started_ms <= b.started_ms { (a, b) } else { (b, a) };
      assert!(
          late.started_ms >= early.ended_ms,
          "runs sharing a concurrency key must not overlap: {early:?} and {late:?}"
      );
  }
  ```
- [ ] 돌려서 통과를 본다. 기대: `1 passed`.

- [ ] **두 버전 전체 실행.** 백그라운드 + 주기적 확인:
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
  HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
  ```
  기대: 두 실행 모두 `test result: ok.`, 기존 테스트 포함 실패 0.
  **v0.80.0에서 새 테스트가 실패하면** Task 0의 결론과 대조한다 — "받아들이지만 동작하지 않는다"면 그 테스트에 버전 게이트를 두고(`if harness::engine().await.version().starts_with("v0.80.") { return; }` 같은 명시적 조기 반환 + 이유 주석), **대신 게이트 동작 자체를 검증하는 테스트를 하나 둔다**(예: v0.80.0에서 `on_failure` 선언이 명확한 오류를 내는지, 또는 무시되고 나머지가 정상 동작하는지).

- [ ] 실행 후 컨테이너가 남지 않았는지 확인:
  ```sh
  docker ps -a --filter label=hatchet-rs-it --format '{{.Names}}'
  ```
  기대: 출력 없음.

- [ ] 전체 검사(다섯 줄; 통합 테스트는 ignored 상태로 통과). `git add crates`

커밋 메시지(컨트롤러용): `test(integration): on_failure, on_success, and workflow-level concurrency`

---

### Task 6: 합격 기준 8 — 등록 이름의 대소문자 구분 확인 (**Docker 필요**)

**결정한 방법: 원시 `PutWorkflow` 두 번.** 공식 SDK 컨테이너를 띄우지 않는다 — 근거는 「Corrections to the milestone doc」 #6(Go `declaration.go:747`, `:166-172`; Python `workflow.py:195`, `:382-387` 둘 다 선언한 대소문자를 그대로 `CreateWorkflowVersionRequest.name`에 넣는다). Rust에서 `name = "<ns>Agent-Run"`으로 원시 `PutWorkflow`를 보내는 것은 그 SDK들이 보내는 바이트와 같으므로, 엔진 쪽 사실을 똑같이 증명한다.

**Produces:** `declaration.rs`에 테스트 하나 + README의 "Not verified" 문구 교체.

**Files**
- modify: `crates/hatchet-integration-tests/tests/engine/declaration.rs`
- modify: `README.md` (Task 7에서 함께 정리해도 되지만, **문구는 이 태스크의 관찰이 정한다**)

**Steps**

- [ ] 테스트를 쓴다:
  ```rust
  /// Criterion 8: is a registered workflow name a case-sensitive key to the
  /// engine?
  ///
  /// Registering `<ns>agent-run` and `<ns>Agent-Run` and comparing the
  /// `workflow_id` the engine answers with settles it. The requests go out
  /// through `hatchet_proto`'s generated client rather than through this
  /// SDK, because this SDK lowercases the whole registered name and so
  /// cannot express the second one — and because the official Go and Python
  /// SDKs send `CreateWorkflowVersionRequest.name` with the declared case
  /// intact (`sdks/go/internal/declaration.go:747` with `:166-172`;
  /// `sdks/python/hatchet_sdk/runnables/workflow.py:195` with `:382-387`;
  /// both lowercase only the action id). So these two requests are byte-for-
  /// byte what a Rust worker and a Go or Python worker would send.
  #[tokio::test]
  #[ignore = "needs Docker"]
  async fn a_workflow_name_is_or_is_not_case_sensitive_to_the_engine() {
      let engine = harness::engine().await;
      let namespace = harness::namespace("name-case");
      let client = engine.client(&namespace);

      // `harness::namespace` has no trailing `_`; the client normalises one
      // on (`crates/hatchet-client/src/config/namespace.rs:6-16`), so a
      // registered name looks like `<namespace>_agent-run`.
      let lower = format!("{namespace}_agent-run");
      let mixed = format!("{namespace}_Agent-Run");
      let first = put_workflow(engine, &client, &lower).await.expect("lowercase registers");
      let second = put_workflow(engine, &client, &mixed).await.expect("mixed case registers");

      assert!(!first.is_empty() && !second.is_empty(), "both got a workflow id");
      // The assertion is written to the *observed* outcome once, and then
      // pinned: whichever way it goes, the README says the same thing.
      assert_ne!(
          first, second,
          "differently-cased names are different workflows to the engine"
      );
  }
  ```
  그리고 `put_workflow` 헬퍼(같은 파일, `scheduling::cancel_tasks`의 모양 그대로):
  ```rust
  /// Registers a one-task workflow under `name` verbatim — no lowercasing,
  /// no namespacing beyond what the caller put in `name` — and returns the
  /// `workflow_id` the engine answers with.
  async fn put_workflow(
      engine: &harness::Engine,
      client: &hatchet_client::Client,
      name: &str,
  ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
      let channel = Channel::from_shared(format!("http://{}", engine.grpc_host_port()))?
          .connect()
          .await?;
      let mut admin = AdminServiceClient::new(channel);
      let mut request = Request::new(CreateWorkflowVersionRequest {
          name: name.to_string(),
          tasks: vec![CreateTaskOpts {
              readable_id: "work".to_string(),
              action: format!("{}:work", name.to_lowercase()),
              inputs: "{}".to_string(),
              slot_requests: HashMap::from([("default".to_string(), 1)]),
              ..Default::default()
          }],
          ..Default::default()
      });
      request.metadata_mut().insert(
          "authorization",
          format!("Bearer {}", client.config().token()).parse()?,
      );
      Ok(admin.put_workflow(request).await?.into_inner().workflow_id)
  }
  ```
  필요한 `use`를 파일 상단에 더한다:
  ```rust
  use std::collections::HashMap;

  use hatchet_client::{
      hatchet_proto::v1::{
          CreateTaskOpts, CreateWorkflowVersionRequest, admin_service_client::AdminServiceClient,
      },
      tonic::{Request, transport::Channel},
  };
  ```

- [ ] 두 버전으로 돌린다:
  ```sh
  HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored --test-threads=4 a_workflow_name_is_or_is_not_case_sensitive_to_the_engine
  HATCHET_LITE_VERSION=v0.80.0 cargo test -p hatchet-integration-tests --locked \
    -- --ignored --test-threads=4 a_workflow_name_is_or_is_not_case_sensitive_to_the_engine
  ```
  `assert_ne!`가 실패하면(= 같은 `workflow_id`가 왔다) **엔진이 이름을 대소문자 구분 없이 본다**는 뜻이다. 그때는 단언을 `assert_eq!`로 뒤집고 메시지를 `"the engine folds case: one workflow, not two"`로 바꾼다. 두 버전이 다르게 나오면 버전별로 갈라 쓰고 그 사실을 보고서와 README에 적는다.

- [ ] **관찰에 따라 README 문구를 고친다.** `README.md`의 "Differences from the official Go SDK" 3번 항목(`:215-223`)에서 `**Not verified:** …` 이하 문장을 통째로 갈아 끼운다.
  - **`workflow_id`가 다르게 나왔을 때(대소문자 구분):**
    ```md
       **Verified against real engines (v0.80.0 and v0.107.0):** two
       registrations differing only in the name's case get two different
       `workflow_id`s, so a workflow registered by a Go or Python SDK under
       `Agent-Run` is a *different* workflow to the engine than this SDK's
       `agent-run`. Do not expect a Rust worker and a Go or Python worker to
       share a workflow whose declared name is not already lowercase —
       declare it lowercase on both sides.
    ```
  - **같게 나왔을 때(대소문자 무시):**
    ```md
       **Verified against real engines (v0.80.0 and v0.107.0):** two
       registrations differing only in the name's case get the *same*
       `workflow_id`, so the engine folds case in workflow names and this
       difference is invisible on the wire — a Rust worker and a Go or Python
       worker share one workflow whichever case each declared.
    ```
  둘 중 실제로 본 쪽만 남긴다. 보지 않은 문구를 쓰지 않는다.

- [ ] `docs/plans/carryover.md`의 `## MVP 이후`에서 **대소문자 구분 확인** 항목을 지운다(이 태스크가 해소했다).

- [ ] 전체 검사(다섯 줄) + 두 버전 통합 테스트 전체. `git add crates README.md docs`

커밋 메시지(컨트롤러용): `test(integration): settle whether workflow names are case-sensitive to the engine`

---

### Task 7: 문서, 예제, Sacho, 이월 정리

**Files**
- modify: `README.md`
- modify: `crates/hatchet-client/README.md`(영향 있을 때만 — 먼저 읽고 판단한다)
- modify: `crates/hatchet-client/examples/dag_workflow.rs`
- modify: `crates/hatchet-client/examples/README.md`(예제 설명이 바뀌면)
- modify: `docs/plans/carryover.md`
- create: `changes.d/hatchet-client/*.md`

**Steps**

- [ ] **README "Supported scope" 표**(`:163-171`)의 "Declaration and registration" 행에 더한다: `on_failure` and `on_success` handlers, workflow-level concurrency on standalone tasks, named/tenant-scoped/expression concurrency limits. "Task context" 행에 `step_run_errors`를 더한다.
- [ ] **README "Not yet supported / roadmap"**(`:173-196`)에서 `- \`on_failure\` / \`on_success\` handlers.` 줄을 **지운다**. 다른 줄은 건드리지 않는다.
- [ ] **README "Differences from the official Go SDK"**: 「Intentional design differences」가 "Three, recorded in [`AGENTS.md`](AGENTS.md):"로 시작한다(`:200-202`) → **"Four"**로 고치고 4번 항목을 더한다:
  ```md
  4. **`on_success` follows Python, because Go has none.** The engine has no
     `on_success_task` field — `CreateWorkflowVersionRequest` carries only
     `on_failure_task`. The official Python SDK implements `on_success` as an
     ordinary task parented on every leaf of the workflow, and this SDK does
     the same. The official Go SDK has no equivalent at all, so a workflow
     using `Workflow::on_success` looks, to a Go SDK reading the
     registration, like a workflow with one more task.
  ```
  **`AGENTS.md`의 "Intentional differences from the Go SDK" 목록에도 같은 항목을 더한다**(README가 그 문서를 가리키므로 둘이 어긋나면 안 된다).
- [ ] `crates/hatchet-client/README.md`를 읽고, 위 세 가지 중 그 파일에도 있는 내용만 같은 식으로 고친다. **quick start 절은 `examples/standalone_task.rs`와 바이트 단위로 묶여 있으므로**(xtask 테스트 `xtask/src/package_files.rs:92-125`) 그 예제를 고치지 않는 한 손대지 않는다. 고칠 일이 있으면 예제와 루트 README와 크레이트 README 셋을 함께 고치고 `cargo test -p xtask`로 확인한다.
- [ ] **`examples/dag_workflow.rs`에 `on_failure`를 시연한다.** Task 1에서 이미 `&`로 고쳤다. 이제 `cleanup` 작업을 더한다:
  ```rust
      // If anything in the workflow fails, this runs once and can see what
      // went wrong. Its own output is discarded.
      let cleanup = TaskBuilder::<Order, ()>::new("cleanup").handler(|ctx: Context, order: Order| async move {
          for (task, error) in ctx.step_run_errors() {
              eprintln!("order {}: task {task} failed: {error}", order.id);
          }
          Ok(())
      });
      let workflow = Workflow::new("dag-workflow-example")
          .task(&fetch)
          .task(&summarize)
          .on_failure(&cleanup);
  ```
  파일 머리의 `//!` 설명에도 한 줄 더한다: on-failure 작업이 무엇인지. 확인:
  ```sh
  cargo build -p hatchet-client --examples --locked
  ```
  기대: `Finished`.
- [ ] `crates/hatchet-client/examples/README.md`를 읽고, `dag_workflow`를 설명하는 줄이 있으면 on-failure를 언급하도록 한 구절 더한다.
- [ ] **rustdoc 예제를 확인한다.** `Workflow`의 구조체 rustdoc(`declare/workflow.rs:28-65`)에 `on_failure`/`on_success`가 보이도록 예제를 넓히거나, 두 메서드의 rustdoc에 각각 컴파일되는 예제를 둔다(Task 2·3에서 메서드 문서는 썼지만 **예제는 아직 없다**). 최소한 `on_success`에는 잎이 둘인 DAG 예제를 둔다:
  ```rust
      /// ```
      /// use hatchet_client::{TaskBuilder, Workflow};
      ///
      /// let fetch = TaskBuilder::<(), u32>::new("fetch").handler(|_ctx, _input| async { Ok(1) });
      /// let lint = TaskBuilder::<(), ()>::new("lint")
      ///     .handler(|_ctx, _input| async { Ok(()) })
      ///     .parent(&fetch);
      /// let build = TaskBuilder::<(), ()>::new("build")
      ///     .handler(|_ctx, _input| async { Ok(()) })
      ///     .parent(&fetch);
      /// let announce = TaskBuilder::<(), ()>::new("announce")
      ///     .handler(|_ctx, _input| async { Ok(()) });
      ///
      /// // `announce` is registered with `lint` and `build` as its parents.
      /// let pipeline = Workflow::new("pipeline")
      ///     .task(&fetch)
      ///     .task(&lint)
      ///     .task(&build)
      ///     .on_success(&announce);
      /// # let _ = pipeline;
      /// ```
  ```
  확인:
  ```sh
  cargo test -p hatchet-client --doc 2>&1 | tail -5
  ```
  기대: `test result: ok.`
- [ ] **`docs/plans/carryover.md`의 `## MVP 이후`에서 P1이 해소한 항목을 지운다:**
  - "단독 작업에 워크플로 수준 동시성(`concurrency_arr`)을 지정하는 방법" (Task 4)
  - "**`Workflow::task`가 `Task`를 값으로 가져간다**" (Task 1)
  - "**대소문자 구분 확인**" (Task 6에서 이미 지웠다면 확인만)
  나머지 항목은 **그대로 둔다**(치명적 스트림 오류 경로, `release_slot`, `execution_timeout` 기본값, `/v1.V1Dispatcher/…` 경로 테스트, gzip 끄기, 공개 취소 API — 각각 P2 이후의 몫이다).
  Task 0에서 새로 생긴 미해결 관찰이 있으면(예: `max_runs_expression`이 v0.80.0에서 무시됨) `## MVP 이후`에 **새 항목으로 추가**한다.
- [ ] **Sacho 조각.** Task 1에서 이미 하나(`workflow-task-takes-a-reference`) 만들었다. 이번에 세 개 더:
  ```sh
  sacho add --section hatchet-client on-failure-and-on-success-tasks
  sacho add --section hatchet-client workflow-level-concurrency
  sacho add --section hatchet-client step-run-errors
  ```
  각 파일에 사용자용 산문을 한 개의 최상위 목록으로 쓴다. `on-failure-and-on-success-tasks`에는 `on_success`가 Python 동작을 따른다는 것과 와이어에 필드가 없다는 것을 적는다. `workflow-level-concurrency`에는 `TaskBuilder::workflow_concurrency`와 `Concurrency`의 새 빌더 세 개를 적고, Task 0이 v0.80.0 게이트를 요구했다면 그 사실도 적는다.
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

커밋 메시지(컨트롤러용): `docs: P1 declaration extensions in the README, examples and changelog`

---

## P1 합격 기준 확인 (컨트롤러가 직접 실행)

- [ ] **기준 1** `on_failure`가 `on_failure_task`를 채우고, 그 작업이 `tasks`에 없고, `Register.actions`에 그 action id가 있다 — `declare::workflow` 단위 테스트 + `tests/worker.rs`.
- [ ] **기준 2** `on_success`가 `tasks`에 항목을 하나 더 만들고 그 `parents`가 잎 작업 전체와 정확히 일치한다 — `declare::workflow` 단위 테스트.
- [ ] **기준 3** 단독 작업의 `workflow_concurrency`는 `concurrency_arr`로, `Task::concurrency`는 `tasks[0].concurrency`로 간다 — `declare::workflow` 단위 테스트.
- [ ] **기준 4** 같은 `Task`를 `task()`와 `on_failure()`에 넘기면 `Error::InvalidDeclaration`(패닉 아님).
- [ ] **기준 5·6·7** `HATCHET_LITE_VERSION=v0.107.0`과 `v0.80.0` 양쪽에서 `declaration.rs`의 세 테스트 통과(게이트가 필요한 것으로 밝혀졌으면 게이트 동작 테스트가 그 자리를 대신한다).
- [ ] **기준 8** `a_workflow_name_is_or_is_not_case_sensitive_to_the_engine`이 두 버전에서 통과하고, README 3번 항목의 "Not verified"가 관찰한 결과로 바뀌었다.
- [ ] `cargo test --workspace --all-features --locked`가 Docker 없이 통과.
- [ ] `cargo publish --dry-run --workspace --locked` 통과, `cargo build -p hatchet-client --examples --locked` 통과.
- [ ] `sacho check` 통과, 깨는 변경 조각에 before/after 코드가 있다.
- [ ] `docs/plans/carryover.md`에서 P1이 해소한 세 항목이 사라졌다.
- [ ] 통합 테스트 실행 후 남은 컨테이너 없음(`docker ps -a --filter label=hatchet-rs-it`).
