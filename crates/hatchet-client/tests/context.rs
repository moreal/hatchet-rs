//! The task context against the mock engine: the H6 acceptance criteria.
//!
//! Every test drives a real handler on a real worker connected to a
//! [`MockEngine`], and then asserts on the *recorded requests* — the mock
//! validates nothing, so what the SDK put on the wire is the only evidence
//! there is.
//!
//! Two rules keep these tests honest. Handler-side results come back through
//! an `mpsc` channel, never through `wait_until` (which only re-checks when
//! the *engine* changes). And every await is bounded, so a regression fails
//! the test instead of hanging the suite.

use std::sync::Arc;
use std::time::Duration;

use hatchet_client::hatchet_proto::root::{
    ActionType, AssignedAction, PutLogRequest, PutStreamEventRequest, RefreshTimeoutRequest,
    ReleaseSlotRequest, StepActionEvent, StepActionEventType, UpsertWorkerLabelsRequest,
};
use hatchet_client::hatchet_proto::v1;
use hatchet_client::tonic::Status;
use hatchet_client::{
    Client, Context, LabelValue, Register, RunOpts, Task, TaskBuilder, TaskError, TlsStrategy,
    Workflow,
};
use hatchet_testkit::MockEngine;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};

/// Nothing here may block forever: a regression should fail the test rather
/// than hang the suite. Far past anything a passing run waits for.
const NEVER: Duration = Duration::from_secs(10);

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

/// A `StartStepRun` action carrying the identifying fields the context reads
/// back out: the run id, the workflow run it belongs to, and a retry count.
fn start(run_id: &str, action_id: &str, input: Value) -> AssignedAction {
    start_with_payload(run_id, action_id, json!({ "input": input }))
}

/// [`start`], with the whole `action_payload` spelled out — for the parent
/// outputs a DAG's later task receives.
fn start_with_payload(run_id: &str, action_id: &str, payload: Value) -> AssignedAction {
    AssignedAction {
        tenant_id: MockEngine::TENANT_ID.to_string(),
        job_id: "job-1".to_string(),
        job_run_id: "job-run-1".to_string(),
        task_id: "task-1".to_string(),
        workflow_run_id: "wf-run-1".to_string(),
        task_run_external_id: run_id.to_string(),
        action_id: action_id.to_string(),
        action_type: ActionType::StartStepRun as i32,
        action_payload: payload.to_string(),
        retry_count: 2,
        ..AssignedAction::default()
    }
}

/// Builds a worker that runs `declaration`, starts it, and waits until it is
/// listening. Returns the id the engine gave it and its running task.
async fn worker_running(
    engine: &MockEngine,
    declaration: &impl Register,
) -> (String, tokio::task::JoinHandle<hatchet_client::Result<()>>) {
    worker_running_with_slots(engine, declaration, 100).await
}

/// [`worker_running`], for a worker whose concurrency the test cares about.
async fn worker_running_with_slots(
    engine: &MockEngine,
    declaration: &impl Register,
    slots: u32,
) -> (String, tokio::task::JoinHandle<hatchet_client::Result<()>>) {
    let worker = client_for(engine)
        .worker("w")
        .slots(slots)
        .register(declaration)
        .build()
        .await
        .expect("the mock engine registers the worker");
    let id = worker.id().to_string();
    let handle = tokio::spawn(worker.run());
    engine.wait_for_listeners(1).await;
    (id, handle)
}

fn events_for(engine: &MockEngine, run_id: &str) -> Vec<StepActionEvent> {
    engine
        .requests::<StepActionEvent>()
        .into_iter()
        .filter(|event| event.task_run_external_id == run_id)
        .collect()
}

/// Waits for one of a run's events and hands it back.
async fn wait_for_event(
    engine: &MockEngine,
    run_id: &str,
    kind: StepActionEventType,
) -> StepActionEvent {
    let found = |engine: &MockEngine| {
        events_for(engine, run_id)
            .into_iter()
            .find(|event| event.event_type == kind as i32)
    };
    engine
        .wait_until(&format!("{kind:?} for {run_id}"), |engine| {
            found(engine).is_some()
        })
        .await;
    found(engine).expect("the wait above saw it")
}

/// The next value a handler sent, or a failed test — never a hang.
async fn recv<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(NEVER, rx.recv())
        .await
        .expect("timed out waiting for the handler to report back")
        .expect("the handler was dropped without reporting back")
}

/// A task whose handler makes one context call and reports how it went down
/// the returned channel. The handler itself always succeeds, so a failed call
/// shows up as a value to assert on rather than as a failed run.
fn reporting<F, Fut>(
    name: &str,
    call: F,
) -> (
    Task<Value, Value>,
    mpsc::UnboundedReceiver<Result<(), String>>,
)
where
    F: Fn(Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = hatchet_client::Result<()>> + Send + 'static,
{
    let (tx, rx) = mpsc::unbounded_channel();
    let task = TaskBuilder::<Value, Value>::new(name).handler(move |ctx: Context, _input| {
        let tx = tx.clone();
        // Called out here: the future it returns is `'static`, so the async
        // block below owns it rather than borrowing the closure.
        let called = call(ctx);
        async move {
            let _ = tx.send(called.await.map_err(|error| error.to_string()));
            Ok(json!(null))
        }
    });
    (task, rx)
}

#[tokio::test]
async fn refresh_timeout_sends_the_increment_in_engine_units() {
    let engine = MockEngine::start().await;
    let (task, mut outcomes) = reporting("agent-run", |ctx| async move {
        ctx.refresh_timeout(Duration::from_secs(90 * 60)).await
    });
    let (_worker_id, _running) = worker_running(&engine, &task).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    recv(&mut outcomes).await.expect("the call succeeded");
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let requests = engine.requests::<RefreshTimeoutRequest>();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0],
        RefreshTimeoutRequest {
            task_run_external_id: "run-1".to_string(),
            increment_timeout_by: "90m".to_string(),
        }
    );
}

#[tokio::test]
async fn release_slot_names_the_run() {
    let engine = MockEngine::start().await;
    let (task, mut outcomes) =
        reporting("agent-run", |ctx| async move { ctx.release_slot().await });
    let (_worker_id, _running) = worker_running(&engine, &task).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    recv(&mut outcomes).await.expect("the call succeeded");
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let requests = engine.requests::<ReleaseSlotRequest>();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0],
        ReleaseSlotRequest {
            task_run_external_id: "run-1".to_string(),
        }
    );
}

/// Releasing a slot is not only a message to the engine: the worker that sent
/// it must really be free to take the next run, while the handler that asked
/// carries on waiting.
#[tokio::test]
async fn release_slot_lets_the_worker_take_another_run() {
    let engine = MockEngine::start().await;
    let gate = Arc::new(Semaphore::new(0));
    let (tx, mut released) = mpsc::unbounded_channel();
    // One task, two behaviours: the run given `"hold"` releases its slot and
    // then waits, so the worker's only slot is free for the other one.
    let task = TaskBuilder::<Value, Value>::new("agent-run").handler({
        let gate = Arc::clone(&gate);
        move |ctx: Context, input: Value| {
            let gate = Arc::clone(&gate);
            let tx = tx.clone();
            async move {
                if input == json!("hold") {
                    let outcome = ctx.release_slot().await;
                    let _ = tx.send(outcome.map_err(|error| error.to_string()));
                    gate.acquire().await.expect("the gate stays open").forget();
                }
                Ok(json!(null))
            }
        }
    });
    let (_worker_id, _running) = worker_running_with_slots(&engine, &task, 1).await;

    engine.push_action(start("run-a", "dev_agent-run:agent-run", json!("hold")));
    recv(&mut released).await.expect("the call succeeded");

    engine.push_action(start("run-b", "dev_agent-run:agent-run", json!("go")));
    wait_for_event(
        &engine,
        "run-b",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;
    assert!(
        !events_for(&engine, "run-a")
            .iter()
            .any(|event| event.event_type == StepActionEventType::StepEventTypeCompleted as i32),
        "the second run finished only because the first one did",
    );

    gate.add_permits(1);
    wait_for_event(
        &engine,
        "run-a",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let requests = engine.requests::<ReleaseSlotRequest>();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0],
        ReleaseSlotRequest {
            task_run_external_id: "run-a".to_string(),
        }
    );
}

#[tokio::test]
async fn log_is_truncated_and_carries_level_and_retry_count() {
    let engine = MockEngine::start().await;
    let (task, mut outcomes) = reporting("agent-run", |ctx| async move {
        ctx.log("x".repeat(20_000)).await
    });
    let (_worker_id, _running) = worker_running(&engine, &task).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    recv(&mut outcomes).await.expect("the call succeeded");
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let logs = engine.requests::<PutLogRequest>();
    assert_eq!(logs.len(), 1);
    let log = &logs[0];
    assert_eq!(log.task_run_external_id, "run-1");
    assert_eq!(log.message.chars().count(), 10_000);
    assert_eq!(log.level.as_deref(), Some("INFO"));
    assert_eq!(log.task_retry_count, Some(2));
    assert!(log.created_at.is_some());
}

#[tokio::test]
async fn stream_events_are_indexed_from_zero_across_clones() {
    let engine = MockEngine::start().await;
    let (task, mut outcomes) = reporting("agent-run", |ctx| async move {
        let clone = ctx.clone();
        ctx.put_stream("a").await?;
        clone.put_stream("b").await?;
        ctx.put_stream("c").await
    });
    let (_worker_id, _running) = worker_running(&engine, &task).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    recv(&mut outcomes).await.expect("the calls succeeded");
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let streamed = engine.requests::<PutStreamEventRequest>();
    assert_eq!(streamed.len(), 3);
    let indexes: Vec<Option<i64>> = streamed.iter().map(|event| event.event_index).collect();
    assert_eq!(indexes, [Some(0), Some(1), Some(2)]);
    let messages: Vec<&[u8]> = streamed
        .iter()
        .map(|event| event.message.as_slice())
        .collect();
    assert_eq!(
        messages,
        [b"a".as_slice(), b"b".as_slice(), b"c".as_slice()]
    );
    assert!(
        streamed
            .iter()
            .all(|event| event.task_run_external_id == "run-1" && event.created_at.is_some())
    );
}

#[tokio::test]
async fn upsert_labels_targets_this_worker() {
    let engine = MockEngine::start().await;
    let (task, mut outcomes) = reporting("agent-run", |ctx| async move {
        ctx.upsert_labels([
            ("busy", LabelValue::from("true")),
            ("gpus", LabelValue::from(2)),
        ])
        .await
    });
    let (worker_id, _running) = worker_running(&engine, &task).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    recv(&mut outcomes).await.expect("the call succeeded");
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let requests = engine.requests::<UpsertWorkerLabelsRequest>();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.worker_id, worker_id);
    assert_eq!(request.labels["busy"].str_value.as_deref(), Some("true"));
    assert_eq!(request.labels["busy"].int_value, None);
    assert_eq!(request.labels["gpus"].int_value, Some(2));
    assert_eq!(request.labels["gpus"].str_value, None);
}

#[tokio::test]
async fn spawn_triggers_a_child_run_with_parent_references() {
    let engine = MockEngine::start().await;
    // Declared here only to be spawned: the child runs on some other worker,
    // so this one never registers it.
    let child =
        TaskBuilder::<Value, Value>::new("child").handler(|_ctx, input| async move { Ok(input) });
    let (tx, mut run_ids) = mpsc::unbounded_channel();
    let parent =
        TaskBuilder::<Value, Value>::new("agent-run").handler(move |ctx: Context, _input| {
            let (tx, child) = (tx.clone(), child.clone());
            async move {
                let mut spawned = Vec::new();
                // A child key of its own per spawn: two spawns sharing one
                // key are one child run to the engine, which is what
                // `RunOpts::child_key` is for.
                for n in 0..2 {
                    spawned.push(
                        ctx.spawn(
                            &child,
                            &json!({"n": 1}),
                            RunOpts::default().child_key(format!("k{n}")),
                        )
                        .await?,
                    );
                }
                let _ = tx.send(spawned);
                Ok(json!(null))
            }
        });
    let (_worker_id, _running) = worker_running(&engine, &parent).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    let spawned = recv(&mut run_ids).await;
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let triggers = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(triggers.len(), 2);
    for trigger in &triggers {
        assert_eq!(trigger.name, "dev_child");
        assert_eq!(trigger.parent_id.as_deref(), Some("wf-run-1"));
        assert_eq!(
            trigger.parent_task_run_external_id.as_deref(),
            Some("run-1")
        );
        assert_eq!(trigger.input, r#"{"n":1}"#);
    }
    let indexes: Vec<Option<i32>> = triggers.iter().map(|trigger| trigger.child_index).collect();
    assert_eq!(indexes, [Some(0), Some(1)]);
    let keys: Vec<Option<&str>> = triggers
        .iter()
        .map(|trigger| trigger.child_key.as_deref())
        .collect();
    assert_eq!(keys, [Some("k0"), Some("k1")]);

    assert_eq!(spawned.len(), 2);
    assert!(spawned.iter().all(|id| !id.is_empty()), "{spawned:?}");
    // Two keys, two children. (The ids themselves come from the mock, which
    // deduplicates nothing; what is asserted here is only that the SDK
    // returns the id each `TriggerWorkflow` answered with.)
    assert_ne!(spawned[0], spawned[1], "each spawn is its own run");
}

/// The path `RunOpts::sticky` relies on: `Context::spawn` fills
/// `desired_worker_id` with *this* worker's id, without the handler having
/// to look it up.
#[tokio::test]
async fn a_sticky_child_is_asked_for_this_worker() {
    let engine = MockEngine::start().await;
    let child =
        TaskBuilder::<Value, Value>::new("child").handler(|_ctx, input| async move { Ok(input) });
    let (tx, mut run_ids) = mpsc::unbounded_channel();
    let parent =
        TaskBuilder::<Value, Value>::new("agent-run").handler(move |ctx: Context, _input| {
            let (tx, child) = (tx.clone(), child.clone());
            async move {
                let id = ctx
                    .spawn(&child, &json!({}), RunOpts::default().sticky())
                    .await?;
                let _ = tx.send(id);
                Ok(json!(null))
            }
        });
    let (worker_id, _running) = worker_running(&engine, &parent).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    let _spawned = recv(&mut run_ids).await;
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let triggers = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(triggers.len(), 1);
    assert_eq!(
        triggers[0].desired_worker_id.as_deref(),
        Some(worker_id.as_str())
    );
}

/// `spawn_workflow` addresses the *workflow*, under the same wire name the
/// worker registered it as, and hangs it off this run like any other child.
#[tokio::test]
async fn spawn_workflow_triggers_the_workflow_by_its_wire_name() {
    let engine = MockEngine::start().await;
    // Declared here only to be spawned: its tasks run on some other worker.
    let step =
        TaskBuilder::<Value, Value>::new("step").handler(|_ctx, input| async move { Ok(input) });
    let nightly = Workflow::new("Nightly-Pipeline").task(&step);
    let (tx, mut run_ids) = mpsc::unbounded_channel();
    let parent =
        TaskBuilder::<Value, Value>::new("agent-run").handler(move |ctx: Context, _input| {
            let (tx, nightly) = (tx.clone(), nightly.clone());
            async move {
                let id = ctx
                    .spawn_workflow(&nightly, &json!({"n": 2}), RunOpts::default())
                    .await?;
                let _ = tx.send(id);
                Ok(json!(null))
            }
        });
    let (_worker_id, _running) = worker_running(&engine, &parent).await;

    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    let spawned = recv(&mut run_ids).await;
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let triggers = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(triggers.len(), 1);
    let trigger = &triggers[0];
    assert_eq!(trigger.name, "dev_nightly-pipeline");
    assert_eq!(trigger.parent_id.as_deref(), Some("wf-run-1"));
    assert_eq!(
        trigger.parent_task_run_external_id.as_deref(),
        Some("run-1")
    );
    assert_eq!(trigger.child_index, Some(0));
    assert_eq!(trigger.child_key, None);
    assert_eq!(trigger.input, r#"{"n":2}"#);
    assert!(!spawned.is_empty(), "the child run's id came back");
}

/// A workflow's later task reads what the earlier one produced, through the
/// parent's own handle — so the output's type comes from the declaration.
#[tokio::test]
async fn a_child_in_a_dag_reads_its_parent_output() {
    let engine = MockEngine::start().await;
    let fetch =
        TaskBuilder::<Value, Value>::new("fetch").handler(|_ctx, input| async move { Ok(input) });
    let report = TaskBuilder::<Value, Value>::new("report")
        .handler({
            let fetch = fetch.clone();
            move |ctx: Context, _input| {
                let fetch = fetch.clone();
                async move {
                    let upstream: Value = ctx.parent_output(&fetch)?;
                    Ok(json!({"seen": upstream["n"]}))
                }
            }
        })
        .parent(&fetch);
    let pipeline = Workflow::new("pipeline").task(&fetch).task(&report);
    let (_worker_id, _running) = worker_running(&engine, &pipeline).await;

    engine.push_action(start_with_payload(
        "run-1",
        "dev_pipeline:report",
        json!({"input": {}, "parents": {"fetch": {"n": 3}}}),
    ));
    let completed = wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    assert_eq!(completed.event_payload, json!({"seen": 3}).to_string());
}

#[tokio::test]
async fn a_missing_parent_output_is_a_clear_error() {
    let engine = MockEngine::start().await;
    let fetch =
        TaskBuilder::<Value, Value>::new("fetch").handler(|_ctx, input| async move { Ok(input) });
    let report = TaskBuilder::<Value, Value>::new("report")
        .handler({
            let fetch = fetch.clone();
            move |ctx: Context, _input| {
                let fetch = fetch.clone();
                async move {
                    let upstream: Value = ctx
                        .parent_output(&fetch)
                        .map_err(|error| TaskError::non_retryable(error.to_string()))?;
                    Ok(json!({"seen": upstream["n"]}))
                }
            }
        })
        .parent(&fetch);
    let pipeline = Workflow::new("pipeline").task(&fetch).task(&report);
    let (_worker_id, _running) = worker_running(&engine, &pipeline).await;

    engine.push_action(start_with_payload(
        "run-1",
        "dev_pipeline:report",
        json!({"input": {}}),
    ));
    let failed = wait_for_event(&engine, "run-1", StepActionEventType::StepEventTypeFailed).await;

    assert!(failed.event_payload.contains("fetch"), "{failed:?}");
    assert_eq!(failed.should_not_retry, Some(true));
}

/// The context's calls go out under the SDK's unary policy, like every other
/// call it makes: a deadline on the wire, and another try after a transient
/// failure.
#[tokio::test(start_paused = true)]
async fn context_calls_carry_a_grpc_timeout_and_retry_transient_failures() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let (task, mut outcomes) = reporting("agent-run", |ctx| async move { ctx.log("x").await });
    let (_worker_id, _running) = worker_running(&engine, &task).await;

    engine.fail_next("PutLog", Status::unavailable("engine restarting"));
    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    recv(&mut outcomes)
        .await
        .expect("a transient failure is retried, not surfaced");

    let calls = engine.calls_to("PutLog");
    assert_eq!(calls.len(), 2, "the first attempt failed and was retried");
    assert!(
        calls
            .iter()
            .all(|call| call.metadata.get("grpc-timeout").is_some()),
        "every attempt carries the per-attempt deadline",
    );
}

/// A failed `ReleaseSlot` call leaves the local slot held: the worker's own
/// concurrency accounting must never run ahead of what the engine believes,
/// so a run whose release the engine rejected keeps occupying its slot.
///
/// The clock is paused (and pinned) so the wait for a second heartbeat — the
/// deterministic stand-in for "some time passed and the second run still
/// never started" — costs no real time.
#[tokio::test(start_paused = true)]
async fn a_failed_release_slot_keeps_the_local_slot() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    engine.fail_next("ReleaseSlot", Status::invalid_argument("nope"));
    let gate = Arc::new(Semaphore::new(0));
    let (tx, mut released) = mpsc::unbounded_channel();
    let task = TaskBuilder::<Value, Value>::new("agent-run").handler({
        let gate = Arc::clone(&gate);
        move |ctx: Context, _input: Value| {
            let gate = Arc::clone(&gate);
            let tx = tx.clone();
            async move {
                let outcome = ctx.release_slot().await;
                let _ = tx.send(outcome.map_err(|error| error.to_string()));
                gate.acquire().await.expect("the gate stays open").forget();
                Ok(json!(null))
            }
        }
    });
    let (_worker_id, _running) = worker_running_with_slots(&engine, &task, 1).await;

    engine.push_action(start("run-a", "dev_agent-run:agent-run", json!({})));
    let outcome = recv(&mut released).await;
    assert!(
        outcome.is_err(),
        "the engine was made to reject the release"
    );

    engine.push_action(start("run-b", "dev_agent-run:agent-run", json!({})));
    // Deterministic proof that time really moved on without a sleep of our
    // own: the worker heartbeats once at startup and once every four
    // seconds after, so a second beat is time enough for a regression to
    // have started run-b, without this test waiting on a duration itself.
    engine.wait_for_calls("Heartbeat", 2).await;
    assert!(
        !events_for(&engine, "run-b")
            .iter()
            .any(|event| event.event_type == StepActionEventType::StepEventTypeStarted as i32),
        "the local slot was still held, so the worker could not start a second run",
    );

    gate.add_permits(2);
    wait_for_event(
        &engine,
        "run-a",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;
    wait_for_event(
        &engine,
        "run-b",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;
}
