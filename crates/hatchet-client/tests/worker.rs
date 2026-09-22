//! The worker against the mock engine: the H5 acceptance criteria.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use hatchet_client::hatchet_proto::root::{
    ActionType, AssignedAction, HeartbeatRequest, StepActionEvent, StepActionEventType,
    WorkerListenRequest, WorkerRegisterRequest, WorkerUnsubscribeRequest,
};
use hatchet_client::hatchet_proto::v1;
use hatchet_client::hatchet_proto::v1::{Action, CreateWorkflowVersionRequest};
use hatchet_client::tonic::{Code, Status};
use hatchet_client::{
    Client, Condition, Error, Idempotency, StickyStrategy, Task, TaskBuilder, TaskError,
    TlsStrategy, Worker,
};
use hatchet_testkit::MockEngine;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .unwrap()
}

fn echo(name: &str) -> Task<Value, Value> {
    TaskBuilder::new(name).handler(|_ctx, input| async move { Ok(input) })
}

fn start(run_id: &str, action_id: &str, input: Value) -> AssignedAction {
    AssignedAction {
        tenant_id: MockEngine::TENANT_ID.to_string(),
        job_id: "job-1".to_string(),
        job_run_id: "job-run-1".to_string(),
        task_id: "task-1".to_string(),
        task_run_external_id: run_id.to_string(),
        action_id: action_id.to_string(),
        action_type: ActionType::StartStepRun as i32,
        action_payload: json!({ "input": input }).to_string(),
        retry_count: 1,
        ..Default::default()
    }
}

fn cancel(run_id: &str) -> AssignedAction {
    AssignedAction {
        task_run_external_id: run_id.to_string(),
        action_type: ActionType::CancelStepRun as i32,
        ..Default::default()
    }
}

fn events_for(engine: &MockEngine, run_id: &str) -> Vec<StepActionEvent> {
    engine
        .requests::<StepActionEvent>()
        .into_iter()
        .filter(|event| event.task_run_external_id == run_id)
        .collect()
}

fn has(engine: &MockEngine, run_id: &str, kind: StepActionEventType) -> bool {
    events_for(engine, run_id)
        .iter()
        .any(|event| event.event_type == kind as i32)
}

async fn wait_for_event(engine: &MockEngine, run_id: &str, kind: StepActionEventType) {
    let what = format!("{kind:?} for {run_id}");
    engine.wait_until(&what, |e| has(e, run_id, kind)).await;
}

/// Builds the worker, starts it in the background, and waits until it listens.
async fn running(
    engine: &MockEngine,
    worker: Worker,
) -> tokio::task::JoinHandle<hatchet_client::Result<()>> {
    let handle = tokio::spawn(worker.run());
    engine.wait_for_listeners(1).await;
    handle
}

/// What the worker returned, or a failed test rather than a hung suite: a
/// worker that will not stop must not take CI down with it. The bound is far
/// past anything these tests wait for, and under a paused clock it is virtual
/// time, so a passing run never reaches it.
async fn stopped(
    running: tokio::task::JoinHandle<hatchet_client::Result<()>>,
) -> hatchet_client::Result<()> {
    tokio::time::timeout(Duration::from_secs(60), running)
        .await
        .expect("the worker never stopped")
        .expect("the worker's task panicked")
}

#[tokio::test]
async fn startup_checks_the_version_then_puts_workflows_then_registers() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let worker = client
        .worker("mac-studio-1")
        .slots(2)
        .label("os", "macos")
        .label("xcode", 16)
        .register(&echo("Agent-Run"))
        .register(
            &hatchet_client::Workflow::new("pipeline")
                .task(&echo("fetch"))
                .task(&echo("build")),
        )
        .build()
        .await
        .unwrap();

    let order: Vec<&str> = engine.calls().iter().map(|call| call.rpc).collect();
    assert_eq!(
        order,
        ["GetVersion", "PutWorkflow", "PutWorkflow", "Register"]
    );

    let register = &engine.requests::<WorkerRegisterRequest>()[0];
    assert_eq!(register.worker_name, "mac-studio-1");
    let mut actions = register.actions.clone();
    actions.sort();
    assert_eq!(
        actions,
        [
            "dev_agent-run:agent-run",
            "dev_pipeline:build",
            "dev_pipeline:fetch"
        ]
    );
    assert_eq!(register.slot_config.get("default"), Some(&2));
    assert_eq!(register.slots, None, "the legacy slots field is not used");
    assert_eq!(register.labels["os"].str_value.as_deref(), Some("macos"));
    assert_eq!(register.labels["xcode"].int_value, Some(16));
    let runtime = register.runtime_info.as_ref().unwrap();
    assert_eq!(runtime.extra.as_deref(), Some("rust"));
    assert_eq!(runtime.os.as_deref(), Some(std::env::consts::OS));
    assert_eq!(
        runtime.sdk_version.as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(
        runtime.language, None,
        "the engine rejects SDKS_UNKNOWN, so no language is sent"
    );
    assert!(worker.id().starts_with("worker-"), "{}", worker.id());
    assert_eq!(engine.calls_to("Register").len(), 1);
}

#[tokio::test]
async fn a_registered_task_sends_its_conditions() {
    let engine = MockEngine::start().await;
    let gated = TaskBuilder::<Value, Value>::new("gated")
        .wait_for(Condition::on_event("go"))
        .handler(|_ctx, input| async move { Ok(input) });

    let _worker = client_for(&engine)
        .worker("w")
        .register(&gated)
        .build()
        .await
        .expect("the worker registers");

    let requests = engine.requests_to::<CreateWorkflowVersionRequest>("PutWorkflow");
    let conditions = requests[0].tasks[0]
        .conditions
        .as_ref()
        .expect("the registration carries the condition");
    let [event] = conditions.user_event_conditions.as_slice() else {
        panic!("one event condition: {conditions:?}");
    };
    assert_eq!(
        event.user_event_key, "dev_go",
        "the key is namespaced like the one `events().push` sends"
    );
    let base = event.base.as_ref().expect("a base condition");
    assert_eq!(base.action, Action::Queue as i32);
    assert_eq!(base.readable_data_key, "go");
    assert_eq!(base.or_group_id.len(), 36, "{}", base.or_group_id);
}

#[tokio::test]
async fn every_call_but_the_action_stream_carries_a_grpc_timeout() {
    let engine = MockEngine::start().await;
    let worker = client_for(&engine)
        .worker("w")
        .register(&echo("agent-run"))
        .build()
        .await
        .unwrap();
    let shutdown = worker.shutdown_handle();
    let running = running(&engine, worker).await;

    // One call of every kind the worker makes while it is up.
    engine.wait_for_calls("Heartbeat", 1).await;
    engine.push_action(start("run-1", "dev_agent-run:agent-run", json!({})));
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;
    shutdown.shutdown();
    stopped(running).await.unwrap();

    for rpc in [
        "GetVersion",
        "PutWorkflow",
        "Register",
        "Heartbeat",
        "SendStepActionEvent",
        "Unsubscribe",
    ] {
        let call = &engine.calls_to(rpc)[0];
        assert!(
            call.metadata.get("grpc-timeout").is_some(),
            "{rpc} has no grpc-timeout"
        );
    }
    // The one exception, and it matters: a deadline on the long-lived action
    // stream would end it — and every run assigned on it — on the dot.
    assert!(
        engine
            .calls_to("ListenV2")
            .iter()
            .all(|call| call.metadata.get("grpc-timeout").is_none()),
        "the action stream must not carry a deadline",
    );
}

#[tokio::test]
async fn an_engine_that_is_too_old_is_rejected_before_anything_is_registered() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.79.9");

    let error = client_for(&engine)
        .worker("w")
        .register(&echo("a"))
        .build()
        .await
        .unwrap_err();

    assert!(
        matches!(error, Error::UnsupportedEngine { .. }),
        "{error:?}"
    );
    assert!(engine.calls_to("PutWorkflow").is_empty());
    assert!(engine.calls_to("Register").is_empty());
}

#[tokio::test]
async fn an_idempotent_declaration_is_refused_on_an_engine_that_ignores_it() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.80.0");
    let idempotent = TaskBuilder::<Value, Value>::new("charge")
        .idempotency(Idempotency::ttl("input.id", Duration::from_secs(60)))
        .handler(|_ctx, input| async move { Ok(input) });

    let error = client_for(&engine)
        .worker("w")
        .register(&idempotent)
        .build()
        .await
        .unwrap_err();

    assert!(
        matches!(error, Error::UnsupportedFeature { .. }),
        "{error:?}"
    );
    assert!(error.to_string().contains("idempotency"), "{error}");
    assert!(engine.calls_to("PutWorkflow").is_empty());
    assert!(engine.calls_to("Register").is_empty());
}

#[tokio::test]
async fn an_idempotent_declaration_registers_on_an_engine_that_enforces_it() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.107.0");
    let idempotent = TaskBuilder::<Value, Value>::new("charge")
        .idempotency(Idempotency::ttl("input.id", Duration::from_secs(60)))
        .handler(|_ctx, input| async move { Ok(input) });

    let _worker = client_for(&engine)
        .worker("w")
        .register(&idempotent)
        .build()
        .await
        .unwrap();

    assert_eq!(engine.calls_to("PutWorkflow").len(), 1);
}

#[tokio::test]
async fn declaration_mistakes_fail_before_any_rpc() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let nothing = client.worker("w").build().await.unwrap_err();
    let duplicate = client
        .worker("w")
        .register(&echo("a"))
        .register(&echo("A"))
        .build()
        .await
        .unwrap_err();
    let no_slots = client
        .worker("w")
        .slots(0)
        .register(&echo("a"))
        .build()
        .await
        .unwrap_err();

    assert!(
        matches!(nothing, Error::InvalidDeclaration(_)),
        "{nothing:?}"
    );
    assert!(
        matches!(duplicate, Error::InvalidDeclaration(_)),
        "{duplicate:?}"
    );
    assert!(duplicate.to_string().contains("a:a"), "{duplicate}");
    assert!(matches!(no_slots, Error::Config(_)), "{no_slots:?}");
    assert!(
        engine.calls().is_empty(),
        "validation happens before the first RPC"
    );
}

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

#[tokio::test]
async fn a_run_is_reported_started_then_completed_with_the_output() {
    let engine = MockEngine::start().await;
    let worker = client_for(&engine)
        .worker("w")
        .register(&echo("agent-run"))
        .build()
        .await
        .unwrap();
    let worker_id = worker.id().to_string();
    let _running = running(&engine, worker).await;

    engine.push_action(start(
        "run-1",
        "dev_agent-run:agent-run",
        json!({"repo": "hatchet-rs"}),
    ));
    wait_for_event(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    let events = events_for(&engine, "run-1");
    let kinds: Vec<i32> = events.iter().map(|event| event.event_type).collect();
    assert_eq!(
        kinds,
        [
            StepActionEventType::StepEventTypeStarted as i32,
            StepActionEventType::StepEventTypeCompleted as i32
        ]
    );
    let completed = &events[1];
    assert_eq!(completed.event_payload, r#"{"repo":"hatchet-rs"}"#);
    assert_eq!(completed.worker_id, worker_id);
    assert_eq!(completed.job_id, "job-1");
    assert_eq!(completed.job_run_id, "job-run-1");
    assert_eq!(completed.task_id, "task-1");
    assert_eq!(completed.action_id, "dev_agent-run:agent-run");
    assert_eq!(completed.retry_count, Some(1));
    assert!(completed.event_timestamp.is_some());
    assert!(
        engine.calls_to("SendStepActionEvent")[0]
            .metadata
            .get("grpc-timeout")
            .is_some()
    );
}

#[tokio::test]
async fn failures_panics_and_bad_input_are_reported_and_the_worker_lives_on() {
    let engine = MockEngine::start().await;
    #[derive(serde::Deserialize)]
    struct In {
        mode: String,
    }
    let moody = TaskBuilder::<In, Value>::new("moody").handler(|_ctx, input: In| async move {
        match input.mode.as_str() {
            "retry" => Err(TaskError::new("flaky")),
            "fatal" => Err(TaskError::non_retryable("bad \"input\"")),
            "panic" => panic!("boom"),
            _ => Ok(json!("fine")),
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .register(&moody)
        .build()
        .await
        .unwrap();
    let _running = running(&engine, worker).await;
    let failed = StepActionEventType::StepEventTypeFailed;

    for (run, input) in [
        ("retry", json!({"mode": "retry"})),
        ("fatal", json!({"mode": "fatal"})),
        ("panic", json!({"mode": "panic"})),
        ("shape", json!({"mode": 42})),
    ] {
        engine.push_action(start(run, "dev_moody:moody", input));
        wait_for_event(&engine, run, failed).await;
    }
    engine.push_action(start("fine", "dev_moody:moody", json!({"mode": "ok"})));
    wait_for_event(&engine, "fine", StepActionEventType::StepEventTypeCompleted).await;

    let failure = |run: &str| {
        events_for(&engine, run)
            .into_iter()
            .find(|e| e.event_type == failed as i32)
            .unwrap()
    };
    assert_eq!(failure("retry").event_payload, r#""flaky""#);
    assert_ne!(failure("retry").should_not_retry, Some(true));
    assert_eq!(failure("fatal").event_payload, r#""bad \"input\"""#);
    assert_eq!(failure("fatal").should_not_retry, Some(true));
    assert!(failure("panic").event_payload.contains("boom"));
    assert_eq!(failure("shape").should_not_retry, Some(true));
}

#[tokio::test(start_paused = true)]
async fn the_worker_reconnects_with_the_same_id_and_runs_what_arrives_next() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let worker = client_for(&engine)
        .worker("w")
        .register(&echo("agent-run"))
        .build()
        .await
        .unwrap();
    let worker_id = worker.id().to_string();
    let _running = running(&engine, worker).await;

    // Disconnect first, then push: the forwarder observes a disconnect before any
    // queued action, so the old stream cannot swallow it.
    engine.disconnect_listeners();
    engine.push_action(start(
        "after-reconnect",
        "dev_agent-run:agent-run",
        json!({}),
    ));
    wait_for_event(
        &engine,
        "after-reconnect",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;

    assert_eq!(
        engine.calls_to("Register").len(),
        1,
        "reconnecting must not register again"
    );
    let listens = engine.requests_to::<WorkerListenRequest>("ListenV2");
    assert!(listens.len() >= 2, "{}", listens.len());
    assert!(listens.iter().all(|listen| listen.worker_id == worker_id));
}

#[tokio::test(start_paused = true)]
async fn the_worker_survives_repeated_transient_stream_errors() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let worker = client_for(&engine)
        .worker("w")
        .register(&echo("agent-run"))
        .build()
        .await
        .unwrap();
    let _running = running(&engine, worker).await;

    for round in 0..3 {
        engine.disconnect_listeners_with(Status::unavailable("engine restarting"));
        // Monotonic: the initial listen was call 1, so reconnect `round` is call `round + 2`.
        engine.wait_for_calls("ListenV2", round + 2).await;
        let run = format!("round-{round}");
        engine.push_action(start(&run, "dev_agent-run:agent-run", json!({})));
        wait_for_event(&engine, &run, StepActionEventType::StepEventTypeCompleted).await;
    }
}

#[tokio::test]
async fn an_unauthenticated_stream_ends_the_worker_with_that_error() {
    let engine = MockEngine::start().await;
    let worker = client_for(&engine)
        .worker("w")
        .register(&echo("agent-run"))
        .build()
        .await
        .unwrap();
    let running = running(&engine, worker).await;

    engine.disconnect_listeners_with(Status::unauthenticated("token revoked"));

    let error = stopped(running).await.unwrap_err();
    assert!(
        matches!(&error, Error::Grpc(status) if status.code() == Code::Unauthenticated),
        "{error:?}"
    );
    assert!(
        engine.calls_to("Unsubscribe").is_empty(),
        "no unsubscribe after a fatal stream error"
    );
}

/// An `InvalidArgument` on the action stream is fatal — reconnecting cannot
/// fix it — but the connection still works, so the runs in flight get to
/// report before the worker gives up. The official Go SDK drops them; this is
/// a deliberate difference (see the README).
#[tokio::test]
async fn a_non_auth_fatal_stream_error_lets_the_runs_in_flight_report() {
    let engine = MockEngine::start().await;
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let gated = TaskBuilder::<Value, Value>::new("gated").handler(move |_ctx, _input| {
        let g = g.clone();
        async move {
            g.acquire().await.unwrap().forget();
            Ok(json!("done"))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .register(&gated)
        .build()
        .await
        .unwrap();
    let running = running(&engine, worker).await;
    engine.push_action(start("in-flight", "dev_gated:gated", json!({})));
    wait_for_event(
        &engine,
        "in-flight",
        StepActionEventType::StepEventTypeStarted,
    )
    .await;

    engine.disconnect_listeners_with(Status::invalid_argument("the engine forgot this worker"));

    // The worker unsubscribes at once and then waits, exactly like a graceful
    // shutdown.
    engine.wait_for_calls("Unsubscribe", 1).await;
    assert!(
        !running.is_finished(),
        "the worker must wait for the run in flight"
    );
    gate.add_permits(1);

    let error = stopped(running).await.unwrap_err();
    assert!(
        matches!(&error, Error::Grpc(status) if status.code() == Code::InvalidArgument),
        "{error:?}"
    );
    assert!(
        has(
            &engine,
            "in-flight",
            StepActionEventType::StepEventTypeCompleted
        ),
        "the run reported its outcome before the worker exited"
    );
}

/// The other side of the same policy: nothing can be reported over a
/// connection that refuses this worker's credentials, so the runs are dropped
/// and no `Unsubscribe` is attempted. (`Unauthenticated` is the same class,
/// pinned by `an_unauthenticated_stream_ends_the_worker_with_that_error`.)
#[tokio::test]
async fn a_permission_denied_stream_drops_the_runs_in_flight() {
    let engine = MockEngine::start().await;
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let gated = TaskBuilder::<Value, Value>::new("gated").handler(move |_ctx, _input| {
        let g = g.clone();
        async move {
            g.acquire().await.unwrap().forget();
            Ok(json!("done"))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .register(&gated)
        .build()
        .await
        .unwrap();
    let running = running(&engine, worker).await;
    engine.push_action(start("in-flight", "dev_gated:gated", json!({})));
    wait_for_event(
        &engine,
        "in-flight",
        StepActionEventType::StepEventTypeStarted,
    )
    .await;

    engine.disconnect_listeners_with(Status::permission_denied("no"));

    let error = stopped(running).await.unwrap_err();
    assert!(
        matches!(&error, Error::Grpc(status) if status.code() == Code::PermissionDenied),
        "{error:?}"
    );
    assert!(
        engine.calls_to("Unsubscribe").is_empty(),
        "no unsubscribe when the credentials are the problem"
    );
    // The handler is still parked; releasing it must not report anything
    // either, because its task was dropped.
    gate.add_permits(1);
    assert!(
        !has(
            &engine,
            "in-flight",
            StepActionEventType::StepEventTypeCompleted
        ),
        "the run was dropped, not drained"
    );
}

/// A drain of zero is the old behaviour, for anyone who wants it back: the
/// runs are asked to stop at once rather than waited for.
#[tokio::test(start_paused = true)]
async fn a_zero_drain_does_not_wait_for_the_runs_in_flight() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let saw_cancel = Arc::new(AtomicBool::new(false));
    let flag = saw_cancel.clone();
    let parked = TaskBuilder::<Value, Value>::new("parked").handler(move |ctx, _input| {
        let flag = flag.clone();
        async move {
            ctx.cancelled().await;
            flag.store(true, Ordering::SeqCst);
            Err(TaskError::non_retryable("asked to stop"))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .register(&parked)
        .stream_error_drain(Duration::ZERO)
        .build()
        .await
        .unwrap();
    let running = running(&engine, worker).await;
    engine.push_action(start("in-flight", "dev_parked:parked", json!({})));
    wait_for_event(
        &engine,
        "in-flight",
        StepActionEventType::StepEventTypeStarted,
    )
    .await;

    let began = tokio::time::Instant::now();
    engine.disconnect_listeners_with(Status::not_found("unknown worker"));

    let error = stopped(running).await.unwrap_err();
    assert!(
        matches!(&error, Error::Grpc(status) if status.code() == Code::NotFound),
        "{error:?}"
    );
    // No waiting: only the second's grace a cancelled handler gets to finish.
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "a zero drain must not wait: {:?}",
        began.elapsed()
    );
    assert!(
        saw_cancel.load(Ordering::SeqCst),
        "the run was asked to stop rather than waited for"
    );
}

/// The drain is bounded like the shutdown one: a handler that will not finish
/// is asked to stop when the timeout expires, and the worker still exits with
/// the error that ended the stream.
#[tokio::test(start_paused = true)]
async fn runs_that_outlive_the_stream_error_drain_are_cancelled() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let saw_cancel = Arc::new(AtomicBool::new(false));
    let flag = saw_cancel.clone();
    let stubborn = TaskBuilder::<Value, Value>::new("stubborn").handler(move |ctx, _input| {
        let flag = flag.clone();
        async move {
            ctx.cancelled().await;
            flag.store(true, Ordering::SeqCst);
            Ok(json!(null))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .stream_error_drain(Duration::from_secs(5))
        .register(&stubborn)
        .build()
        .await
        .unwrap();
    let running = running(&engine, worker).await;
    engine.push_action(start("stubborn", "dev_stubborn:stubborn", json!({})));
    wait_for_event(
        &engine,
        "stubborn",
        StepActionEventType::StepEventTypeStarted,
    )
    .await;

    let began = tokio::time::Instant::now();
    engine.disconnect_listeners_with(Status::failed_precondition("the engine says no"));

    let error = stopped(running).await.unwrap_err();
    assert!(
        matches!(&error, Error::Grpc(status) if status.code() == Code::FailedPrecondition),
        "{error:?}"
    );
    assert!(
        began.elapsed() >= Duration::from_secs(5),
        "the drain was waited out: {:?}",
        began.elapsed()
    );
    assert!(
        began.elapsed() < Duration::from_secs(8),
        "and no longer than it: {:?}",
        began.elapsed()
    );
    assert!(saw_cancel.load(Ordering::SeqCst));
    assert!(!has(
        &engine,
        "stubborn",
        StepActionEventType::StepEventTypeCompleted
    ));
}

#[tokio::test(start_paused = true)]
async fn heartbeats_start_immediately_and_repeat_every_four_seconds() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let worker = client_for(&engine)
        .worker("w")
        .register(&echo("agent-run"))
        .build()
        .await
        .unwrap();
    let worker_id = worker.id().to_string();
    let started = tokio::time::Instant::now();
    let _running = running(&engine, worker).await;

    engine.wait_for_calls("Heartbeat", 1).await;
    let first = started.elapsed();
    engine.wait_for_calls("Heartbeat", 2).await;
    let second = started.elapsed();
    engine.wait_for_calls("Heartbeat", 3).await;
    let third = started.elapsed();

    assert!(first < Duration::from_secs(1), "{first:?}");
    assert!(
        (Duration::from_secs(4)..Duration::from_secs(5)).contains(&(second - first)),
        "{:?}",
        second - first
    );
    assert!(
        (Duration::from_secs(4)..Duration::from_secs(5)).contains(&(third - second)),
        "{:?}",
        third - second
    );
    let beats = engine.requests::<HeartbeatRequest>();
    assert!(
        beats
            .iter()
            .all(|beat| beat.worker_id == worker_id && beat.heartbeat_at.is_some())
    );
}

#[tokio::test]
async fn cancel_fires_the_handler_signal_and_no_terminal_event_is_sent() {
    let engine = MockEngine::start().await;
    // The handler signals through its own channel: `wait_until` only re-checks when
    // the ENGINE's state changes, so it must not be used to watch handler-side state.
    let (saw_cancel_tx, mut saw_cancel_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let patient = TaskBuilder::<Value, Value>::new("patient").handler(move |ctx, _input| {
        let saw_cancel_tx = saw_cancel_tx.clone();
        async move {
            ctx.cancelled().await;
            let _ = saw_cancel_tx.send(());
            Ok(json!("finished anyway"))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .register(&patient)
        .register(&echo("agent-run"))
        .build()
        .await
        .unwrap();
    let _running = running(&engine, worker).await;

    engine.push_action(start("doomed", "dev_patient:patient", json!({})));
    wait_for_event(&engine, "doomed", StepActionEventType::StepEventTypeStarted).await;
    engine.push_action(cancel("doomed"));
    // A later run completing proves the worker processed the cancel before it.
    engine.push_action(start("later", "dev_agent-run:agent-run", json!({})));
    wait_for_event(
        &engine,
        "later",
        StepActionEventType::StepEventTypeCompleted,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), saw_cancel_rx.recv())
        .await
        .expect("the handler never observed the cancel")
        .expect("the handler was dropped without observing the cancel");

    let kinds: Vec<i32> = events_for(&engine, "doomed")
        .iter()
        .map(|event| event.event_type)
        .collect();
    assert_eq!(kinds, [StepActionEventType::StepEventTypeStarted as i32]);
}

#[tokio::test]
async fn slots_bound_how_many_runs_execute_at_once() {
    let engine = MockEngine::start().await;
    let gate = Arc::new(Semaphore::new(0));
    let running_now = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (g, r, p) = (gate.clone(), running_now.clone(), peak.clone());
    let gated = TaskBuilder::<Value, Value>::new("gated").handler(move |_ctx, _input| {
        let (g, r, p) = (g.clone(), r.clone(), p.clone());
        async move {
            let now = r.fetch_add(1, Ordering::SeqCst) + 1;
            p.fetch_max(now, Ordering::SeqCst);
            g.acquire().await.unwrap().forget();
            r.fetch_sub(1, Ordering::SeqCst);
            Ok(json!(null))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .slots(2)
        .register(&gated)
        .build()
        .await
        .unwrap();
    let _running = running(&engine, worker).await;

    for run in ["one", "two", "three"] {
        engine.push_action(start(run, "dev_gated:gated", json!({})));
    }
    let started = StepActionEventType::StepEventTypeStarted as i32;
    engine
        .wait_until("two runs to start", |e| {
            e.requests::<StepActionEvent>()
                .iter()
                .filter(|event| event.event_type == started)
                .count()
                == 2
        })
        .await;
    gate.add_permits(3);
    for run in ["one", "two", "three"] {
        wait_for_event(&engine, run, StepActionEventType::StepEventTypeCompleted).await;
    }

    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn graceful_shutdown_unsubscribes_then_waits_for_in_flight_runs() {
    let engine = MockEngine::start().await;
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let gated = TaskBuilder::<Value, Value>::new("gated").handler(move |_ctx, _input| {
        let g = g.clone();
        async move {
            g.acquire().await.unwrap().forget();
            Ok(json!("done"))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .register(&gated)
        .build()
        .await
        .unwrap();
    let worker_id = worker.id().to_string();
    let shutdown = worker.shutdown_handle();
    let running = running(&engine, worker).await;
    engine.push_action(start("in-flight", "dev_gated:gated", json!({})));
    wait_for_event(
        &engine,
        "in-flight",
        StepActionEventType::StepEventTypeStarted,
    )
    .await;

    shutdown.shutdown();
    engine.wait_for_calls("Unsubscribe", 1).await;
    engine.wait_for_listeners(0).await;
    assert!(
        !running.is_finished(),
        "the worker must wait for the in-flight run"
    );
    gate.add_permits(1);
    stopped(running).await.unwrap();

    assert_eq!(
        engine.requests::<WorkerUnsubscribeRequest>()[0].worker_id,
        worker_id
    );
    assert!(has(
        &engine,
        "in-flight",
        StepActionEventType::StepEventTypeCompleted
    ));
    let calls = engine.calls();
    let position = |rpc: &str, which: usize| {
        calls
            .iter()
            .enumerate()
            .filter(|(_, call)| call.rpc == rpc)
            .map(|(index, _)| index)
            .nth(which)
            .unwrap()
    };
    let completed_at = calls
        .iter()
        .position(|call| {
            call.message::<StepActionEvent>().is_some_and(|event| {
                event.event_type == StepActionEventType::StepEventTypeCompleted as i32
            })
        })
        .unwrap();
    assert!(
        position("Unsubscribe", 0) < completed_at,
        "unsubscribe comes before the drain finishes"
    );
}

/// The farewell `Unsubscribe` runs before the drain, so it is sent once and
/// bounded: an engine that cannot be reached must not eat the grace period —
/// a `SIGTERM`ed worker would be `SIGKILL`ed mid-retry, losing the very runs
/// the drain exists to finish.
#[tokio::test(start_paused = true)]
async fn an_unsubscribe_that_fails_is_not_retried_and_the_drain_still_runs() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let gated = TaskBuilder::<Value, Value>::new("gated").handler(move |_ctx, _input| {
        let g = g.clone();
        async move {
            g.acquire().await.unwrap().forget();
            Ok(json!("done"))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .register(&gated)
        .build()
        .await
        .unwrap();
    let shutdown = worker.shutdown_handle();
    let running = running(&engine, worker).await;
    engine.push_action(start("in-flight", "dev_gated:gated", json!({})));
    wait_for_event(
        &engine,
        "in-flight",
        StepActionEventType::StepEventTypeStarted,
    )
    .await;

    engine.fail_next("Unsubscribe", Status::unavailable("engine restarting"));
    shutdown.shutdown();
    engine.wait_for_calls("Unsubscribe", 1).await;
    gate.add_permits(1);
    stopped(running).await.unwrap();

    assert_eq!(
        engine.calls_to("Unsubscribe").len(),
        1,
        "a failed unsubscribe must not be retried",
    );
    assert!(
        has(
            &engine,
            "in-flight",
            StepActionEventType::StepEventTypeCompleted
        ),
        "the run in flight was still drained and reported",
    );
}

#[tokio::test(start_paused = true)]
async fn runs_that_outlive_the_grace_period_are_cancelled() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let saw_cancel = Arc::new(AtomicBool::new(false));
    let flag = saw_cancel.clone();
    let stubborn = TaskBuilder::<Value, Value>::new("stubborn").handler(move |ctx, _input| {
        let flag = flag.clone();
        async move {
            ctx.cancelled().await;
            flag.store(true, Ordering::SeqCst);
            Ok(json!(null))
        }
    });
    let worker = client_for(&engine)
        .worker("w")
        .shutdown_grace(Duration::from_secs(5))
        .register(&stubborn)
        .build()
        .await
        .unwrap();
    let shutdown = worker.shutdown_handle();
    let running = running(&engine, worker).await;
    engine.push_action(start("stubborn", "dev_stubborn:stubborn", json!({})));
    wait_for_event(
        &engine,
        "stubborn",
        StepActionEventType::StepEventTypeStarted,
    )
    .await;

    let began = tokio::time::Instant::now();
    shutdown.shutdown();
    stopped(running).await.unwrap();

    assert!(
        began.elapsed() >= Duration::from_secs(5),
        "{:?}",
        began.elapsed()
    );
    assert!(
        began.elapsed() < Duration::from_secs(8),
        "{:?}",
        began.elapsed()
    );
    assert!(saw_cancel.load(Ordering::SeqCst));
    assert!(!has(
        &engine,
        "stubborn",
        StepActionEventType::StepEventTypeCompleted
    ));
}

#[tokio::test]
async fn registration_carries_sticky_and_idempotency() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = TaskBuilder::<(), ()>::new("charge")
        .sticky(StickyStrategy::Hard)
        .idempotency(Idempotency::ttl("input.order_id", Duration::from_secs(60)))
        .handler(|_ctx, _input| async { Ok(()) });
    let _worker = client.worker("w").register(&task).build().await.unwrap();

    let request = &engine.requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")[0];
    assert_eq!(request.sticky, Some(v1::StickyStrategy::Hard as i32));
    assert_eq!(
        request.idempotency.as_ref().map(|c| c.expression.as_str()),
        Some("input.order_id")
    );
}
