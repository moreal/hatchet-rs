//! Triggering runs and waiting for their results against the mock engine:
//! the H7 run acceptance criteria.
//!
//! The rules these tests follow. One `Client` per test, because each client
//! has a result listener of its own and two of them would not share a
//! subscription. Never an exact mock id: they come from one counter shared by
//! every kind of id the engine hands out, so which number a run gets depends
//! on what else the test did. Every await is bounded, so a regression fails
//! the test instead of hanging the suite. And engine-side state is waited for
//! with `wait_until`, handler-side state through a channel of the test's own.

use std::time::Duration;

use hatchet_client::hatchet_proto::root::{
    ActionType, AssignedAction, BulkTriggerWorkflowRequest, RestoreEvictedTaskRequest,
    StepActionEvent, StepActionEventType, StepRunResult, SubscribeToWorkflowRunsRequest,
    WorkflowRunEvent, WorkflowRunEventType,
};
use hatchet_client::hatchet_proto::v1;
use hatchet_client::tonic::{Code, Status};
use hatchet_client::{
    Client, Context, DesiredLabel, Error, Priority, RunOpts, RunStatus, TaskBuilder, TasksFilter,
    TlsStrategy, Workflow,
};
use hatchet_testkit::MockEngine;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;

/// Nothing here may block forever: a regression should fail the test rather
/// than hang the suite. Far past anything a passing run waits for.
const NEVER: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct In {
    repo: String,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Out {
    pr: Option<String>,
}

fn input(repo: &str) -> In {
    In {
        repo: repo.to_string(),
    }
}

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

/// The task these tests trigger. Its handler never runs here — no worker is
/// registered — but declaring it is how the trigger learns its name and types.
fn agent_run(name: &str) -> hatchet_client::Task<In, Out> {
    TaskBuilder::<In, Out>::new(name).handler(|_ctx, input: In| async move {
        Ok(Out {
            pr: Some(input.repo),
        })
    })
}

/// Awaits `waiting` while `driving` answers it, bounded.
async fn together<A: Future, B: Future>(waiting: A, driving: B) -> (A::Output, B::Output) {
    tokio::time::timeout(NEVER, async { tokio::join!(waiting, driving) })
        .await
        .expect("timed out waiting for a run result")
}

/// Every run id the client has asked to be told about, in order. The call
/// that *opens* the stream carries no message of its own, so it is not one of
/// these.
fn subscriptions(engine: &MockEngine) -> Vec<String> {
    engine
        .requests_to::<SubscribeToWorkflowRunsRequest>("SubscribeToWorkflowRuns")
        .into_iter()
        .map(|request| request.workflow_run_id)
        .collect()
}

/// The id of the run the client is waiting for, once it has said so.
///
/// This is also how a test learns the id the mock handed out: `run` does not
/// give it back, and the subscription is the SDK repeating it.
async fn subscribed_run(engine: &MockEngine) -> String {
    engine
        .wait_until("a run subscription", |engine| {
            !subscriptions(engine).is_empty()
        })
        .await;
    subscriptions(engine).swap_remove(0)
}

/// Waits until `run_id` has been subscribed to `count` times.
async fn subscribed_times(engine: &MockEngine, run_id: &str, count: usize) {
    engine
        .wait_until(&format!("{count} subscription(s) to {run_id}"), |engine| {
            subscriptions(engine)
                .iter()
                .filter(|id| *id == run_id)
                .count()
                >= count
        })
        .await;
}

fn result(task_name: &str, output: Option<&str>, error: Option<&str>) -> StepRunResult {
    StepRunResult {
        task_name: task_name.to_string(),
        output: output.map(str::to_string),
        error: error.map(str::to_string),
        ..StepRunResult::default()
    }
}

/// The FINISHED event the engine answers a subscription with.
fn finished(run_id: &str, results: Vec<StepRunResult>) -> WorkflowRunEvent {
    WorkflowRunEvent {
        workflow_run_id: run_id.to_string(),
        event_type: WorkflowRunEventType::Finished as i32,
        results,
        ..WorkflowRunEvent::default()
    }
}

/// A finished run of one task that returned `output`.
fn produced(run_id: &str, task_name: &str, output: &str) -> WorkflowRunEvent {
    finished(run_id, vec![result(task_name, Some(output), None)])
}

#[tokio::test]
async fn run_no_wait_triggers_with_the_wire_name_input_and_options() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("Agent-Run");

    let opts = RunOpts::default()
        .metadata("customer", "acme")
        .priority(Priority::High)
        .worker_label("os", DesiredLabel::eq("linux").required())
        // Meaningless without a parent, and dropped for that reason.
        .child_key("k");
    let handle = task
        .run_no_wait(&client, &input("hatchet-rs"), opts)
        .await
        .unwrap();

    assert!(
        handle.id().starts_with("run-"),
        "the handle carries the id the engine gave: {}",
        handle.id()
    );

    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    // Lowercased and namespaced exactly as registration would have done it.
    assert_eq!(request.name, "dev_agent-run");
    assert_eq!(request.input, r#"{"repo":"hatchet-rs"}"#);
    let metadata: Value =
        serde_json::from_str(request.additional_metadata.as_ref().unwrap()).unwrap();
    assert_eq!(metadata, json!({"customer": "acme"}));
    assert_eq!(request.priority, Some(3));
    let label = &request.desired_worker_labels["os"];
    assert_eq!(label.str_value.as_deref(), Some("linux"));
    assert_eq!(label.required, Some(true));
    // Not a child run: nothing to be a child of, and nothing to deduplicate.
    assert_eq!(request.parent_id, None);
    assert_eq!(request.parent_task_run_external_id, None);
    assert_eq!(request.child_index, None);
    assert_eq!(request.child_key, None);
    assert_eq!(request.desired_worker_id, None);

    let calls = engine.calls_to("TriggerWorkflow");
    assert_eq!(calls.len(), 1);
    assert!(calls[0].metadata.get("grpc-timeout").is_some());

    // Triggering alone subscribes to nothing.
    assert!(engine.calls_to("SubscribeToWorkflowRuns").is_empty());
}

#[tokio::test]
async fn run_returns_the_typed_output() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let (output, run_id) = together(
        task.run(&client, &input("hatchet-rs"), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(produced(&run_id, "agent-run", r#"{"pr":null}"#));
            run_id
        },
    )
    .await;

    assert_eq!(output.unwrap(), Out { pr: None });
    // The run was triggered before it was subscribed to, which is the only
    // order that cannot lose a result.
    assert_eq!(engine.calls_to("TriggerWorkflow").len(), 1);
    assert_eq!(subscriptions(&engine), [run_id]);
}

#[tokio::test]
async fn a_result_with_an_error_is_a_run_failure() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let (output, run_id) = together(
        task.run(&client, &input("hatchet-rs"), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(
                &run_id,
                vec![result("agent-run", None, Some("boom"))],
            ));
            run_id
        },
    )
    .await;

    let error = output.unwrap_err();
    let Error::RunFailed {
        run_id: failed,
        errors,
    } = &error
    else {
        panic!("{error:?}")
    };
    assert_eq!(*failed, run_id);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].task_name, "agent-run");
    assert_eq!(errors[0].message, "boom");
}

/// The engine records a task it cancelled with an `error` it never filled in
/// and no output. That is the only signal there is: the result stream has one
/// event type (`FINISHED`) and its rows carry no status field.
#[tokio::test]
async fn a_cancelled_run_is_its_own_error_not_a_failure() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let (waited, run_id) = together(
        task.run(&client, &input("hatchet-rs"), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(&run_id, vec![result("agent-run", None, Some(""))]));
            run_id
        },
    )
    .await;

    let error = waited.unwrap_err();
    let Error::RunCancelled {
        run_id: cancelled,
        tasks,
    } = &error
    else {
        panic!("expected a cancellation, got {error:?}");
    };
    assert_eq!(*cancelled, run_id);
    assert_eq!(tasks, &["agent-run".to_string()]);
    assert!(error.to_string().contains("cancelled"), "{error}");
}

/// The rows below are verbatim what a real engine sent (both supported
/// versions) when a two-task run was cancelled by its **workflow** run id
/// while its second task was running: the task that had already succeeded
/// gets a *second* row with a blank error, next to its own success row. So
/// "every row has a blank error" is not the test — "some row is a cancelled
/// row and none really failed" is.
#[tokio::test]
async fn a_cancelled_workflow_run_is_reported_from_the_engines_own_rows() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let lead = TaskBuilder::<Value, Value>::new("lead")
        .handler(|_ctx, _input| async move { Ok(json!({"ok": true})) });
    let hold = TaskBuilder::<Value, Value>::new("hold")
        .handler(|_ctx, _input| async move { Ok(json!({"ok": true})) })
        .parent(&lead);
    let workflow = Workflow::new("pipeline").task(&lead).task(&hold);

    let (waited, run_id) = together(
        workflow.run(&client, &json!({"repo": "hatchet-rs"}), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(
                &run_id,
                vec![
                    result("lead", Some(r#"{"ok":true}"#), None),
                    result("lead", None, Some("")),
                    result("hold", None, Some("")),
                ],
            ));
            run_id
        },
    )
    .await;

    let error = waited.unwrap_err();
    let Error::RunCancelled {
        run_id: cancelled,
        tasks,
    } = &error
    else {
        panic!("expected a cancellation, got {error:?}");
    };
    assert_eq!(*cancelled, run_id);
    assert_eq!(tasks, &["lead".to_string(), "hold".to_string()]);
}

/// A real failure outranks a cancellation: a run with one of each is reported
/// as the failure, because that is the part someone has to fix.
#[tokio::test]
async fn a_run_with_a_real_failure_and_a_cancelled_task_is_a_failure() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let fetch = TaskBuilder::<Value, Value>::new("fetch")
        .handler(|_ctx, _input| async move { Ok(json!(null)) });
    let report = TaskBuilder::<Value, Value>::new("report")
        .handler(|_ctx, _input| async move { Ok(json!(null)) })
        .parent(&fetch);
    let workflow = Workflow::new("pipeline").task(&fetch).task(&report);

    let waited = together(
        workflow.run(&client, &json!({"repo": "hatchet-rs"}), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(
                &run_id,
                vec![
                    result("fetch", None, Some("boom")),
                    result("report", None, Some("")),
                ],
            ));
        },
    )
    .await
    .0;

    let error = waited.unwrap_err();
    let Error::RunFailed { errors, .. } = &error else {
        panic!("expected a failure, got {error:?}");
    };
    assert_eq!(
        errors.len(),
        1,
        "only the task that really failed: {errors:?}"
    );
    assert_eq!(errors[0].task_name, "fetch");
}

/// What this SDK's own worker sends for a failure with nothing to say: the
/// message is encoded as a JSON string, so an empty one arrives as `"\"\""`.
/// That must stay a failure — reporting it as a cancellation would tell every
/// waiter that someone stopped the run on purpose.
#[tokio::test]
async fn a_json_encoded_empty_failure_message_stays_a_failure() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let waited = together(
        task.run(&client, &input("hatchet-rs"), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(
                &run_id,
                vec![result("agent-run", None, Some("\"\""))],
            ));
        },
    )
    .await
    .0;

    let error = waited.unwrap_err();
    let Error::RunFailed { errors, .. } = &error else {
        panic!("expected a failure, got {error:?}");
    };
    assert_eq!(errors[0].message, "\"\"");
}

/// A skipped task is not a cancelled one: its output is the engine's
/// `{"skipped": true}` marker and it carries no error at all.
#[tokio::test]
async fn a_skipped_task_does_not_make_a_run_cancelled() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let fetch = TaskBuilder::<Value, Value>::new("fetch")
        .handler(|_ctx, _input| async move { Ok(json!(null)) });
    let report = TaskBuilder::<Value, Value>::new("report")
        .handler(|_ctx, _input| async move { Ok(json!(null)) })
        .parent(&fetch);
    let workflow = Workflow::new("pipeline").task(&fetch).task(&report);

    let waited = together(
        workflow.run(&client, &json!({"repo": "hatchet-rs"}), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(
                &run_id,
                vec![
                    result("fetch", Some(r#"{"pr":"1"}"#), None),
                    result("report", Some(r#"{"skipped":true}"#), None),
                ],
            ));
        },
    )
    .await
    .0;

    let result = waited.expect("a skipped task does not fail or cancel the run");
    assert!(result.was_skipped(&report));
}

#[tokio::test]
async fn an_output_of_the_wrong_shape_is_a_run_output_error() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let (output, run_id) = together(
        task.run(&client, &input("hatchet-rs"), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            // `pr` is a string or nothing, never a number.
            engine.send_run_event(produced(&run_id, "agent-run", r#"{"pr":42}"#));
            run_id
        },
    )
    .await;

    let error = output.unwrap_err();
    let Error::RunOutput {
        run_id: reported,
        reason,
    } = &error
    else {
        panic!("{error:?}")
    };
    assert_eq!(*reported, run_id);
    assert!(reason.contains("agent-run"), "{reason}");
}

/// Real time on purpose: the first reconnect backs off at most one second,
/// which is cheap, while a paused clock (even pinned) let a slow CI runner
/// burn the whole virtual deadline while the socket round trips were still
/// in flight.
#[tokio::test]
async fn waiting_survives_a_dropped_result_stream() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let (output, run_id) = together(
        task.run(&client, &input("hatchet-rs"), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.disconnect_run_subscribers();
            // The reconnect is only real once the same run has been asked
            // about again — the mock broadcasts to whoever is listening, so
            // an event that arrived before that would prove nothing.
            subscribed_times(&engine, &run_id, 2).await;
            engine.send_run_event(produced(&run_id, "agent-run", r#"{"pr":"hatchet-rs"}"#));
            run_id
        },
    )
    .await;

    assert_eq!(
        output.unwrap(),
        Out {
            pr: Some("hatchet-rs".to_string())
        }
    );
    assert_eq!(subscriptions(&engine), [run_id.clone(), run_id]);
    // One trigger, two subscriptions: reconnecting re-subscribes and nothing
    // more.
    assert_eq!(engine.calls_to("TriggerWorkflow").len(), 1);
}

#[tokio::test]
async fn a_fatal_result_stream_error_fails_the_run() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let (output, ()) = together(
        task.run(&client, &input("hatchet-rs"), RunOpts::default()),
        async {
            subscribed_run(&engine).await;
            engine.disconnect_run_subscribers_with(Status::unauthenticated("token revoked"));
        },
    )
    .await;

    let error = output.unwrap_err();
    let Error::ResultStream(status) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(status.message(), "token revoked");
}

#[tokio::test]
async fn two_runs_share_one_subscription_stream() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let one = task
        .run_no_wait(&client, &input("one"), RunOpts::default())
        .await
        .unwrap();
    let two = task
        .run_no_wait(&client, &input("two"), RunOpts::default())
        .await
        .unwrap();
    assert_ne!(one.id(), two.id());

    let ((first, second), ()) =
        together(async { tokio::join!(one.result(), two.result()) }, async {
            engine
                .wait_until("both runs subscribed to", |engine| {
                    subscriptions(engine).len() >= 2
                })
                .await;
            engine.send_run_event(produced(one.id(), "agent-run", r#"{"pr":"one"}"#));
            engine.send_run_event(produced(two.id(), "agent-run", r#"{"pr":"two"}"#));
        })
        .await;

    assert_eq!(first.unwrap().pr.as_deref(), Some("one"));
    assert_eq!(second.unwrap().pr.as_deref(), Some("two"));

    // Opening the stream is recorded as a call with no message of its own;
    // the ids sent on it are recorded as calls in their own right.
    let calls = engine.calls_to("SubscribeToWorkflowRuns");
    let opens = calls
        .iter()
        .filter(|call| call.message::<SubscribeToWorkflowRunsRequest>().is_none())
        .count();
    assert_eq!(opens, 1, "one stream for both runs");
    assert_eq!(calls.len() - opens, 2, "and one id each on it");
}

#[tokio::test]
async fn a_workflow_result_exposes_each_task_output() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let fetch =
        TaskBuilder::<Value, u32>::new("fetch").handler(|_ctx, _input| async move { Ok(7) });
    let report = TaskBuilder::<Value, String>::new("report")
        .handler(|_ctx, _input| async move { Ok("done".to_string()) })
        .parent(&fetch);
    let workflow = Workflow::new("Pipeline").task(&fetch).task(&report);

    let (result, run_id) = together(
        workflow.run(&client, &json!({"repo": "hatchet-rs"}), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(
                &run_id,
                vec![
                    result("fetch", Some("7"), None),
                    result("report", Some(r#""done""#), None),
                ],
            ));
            run_id
        },
    )
    .await;

    let result = result.unwrap();
    assert_eq!(result.run_id(), run_id);
    assert_eq!(result.output(&fetch).unwrap(), 7);
    assert_eq!(result.output(&report).unwrap(), "done");
    assert_eq!(result.output_by_name::<u32>("fetch").unwrap(), 7);
    let error = result.output_by_name::<u32>("nothing").unwrap_err();
    assert!(matches!(error, Error::RunOutput { .. }), "{error:?}");

    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].name, "dev_pipeline");
}

#[tokio::test]
async fn a_workflow_result_exposes_the_on_success_task_output_like_any_other() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let build =
        TaskBuilder::<Value, u32>::new("build").handler(|_ctx, _input| async move { Ok(7) });
    let announce = TaskBuilder::<Value, String>::new("announce")
        .handler(|_ctx, _input| async move { Ok("shipped".to_string()) });
    let workflow = Workflow::new("pipeline").task(&build).on_success(&announce);

    let (result, ()) = together(
        workflow.run(&client, &json!({}), RunOpts::default()),
        async {
            let run_id = subscribed_run(&engine).await;
            engine.send_run_event(finished(
                &run_id,
                vec![
                    result("build", Some("7"), None),
                    result("announce", Some(r#""shipped""#), None),
                ],
            ));
        },
    )
    .await;

    let result = result.unwrap();
    assert_eq!(result.output(&build).unwrap(), 7);
    assert_eq!(result.output(&announce).unwrap(), "shipped");
}

/// A `StartStepRun` action, as the engine hands one to a worker.
fn start(run_id: &str, action_id: &str, input: Value) -> AssignedAction {
    AssignedAction {
        tenant_id: MockEngine::TENANT_ID.to_string(),
        job_id: "job-1".to_string(),
        job_run_id: "job-run-1".to_string(),
        task_id: "task-1".to_string(),
        workflow_run_id: "wf-run-1".to_string(),
        task_run_external_id: run_id.to_string(),
        action_id: action_id.to_string(),
        action_type: ActionType::StartStepRun as i32,
        action_payload: json!({ "input": input }).to_string(),
        ..AssignedAction::default()
    }
}

/// Waits for one of a run's action events and hands it back.
async fn wait_for_event(
    engine: &MockEngine,
    run_id: &str,
    kind: StepActionEventType,
) -> StepActionEvent {
    let found = |engine: &MockEngine| {
        engine
            .requests::<StepActionEvent>()
            .into_iter()
            .find(|event| event.task_run_external_id == run_id && event.event_type == kind as i32)
    };
    engine
        .wait_until(&format!("{kind:?} for {run_id}"), |engine| {
            found(engine).is_some()
        })
        .await;
    found(engine).expect("the wait above saw it")
}

#[tokio::test]
async fn a_child_run_from_a_handler_waits_for_its_result() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let child = agent_run("child");
    // What the handler reports back, so the test knows the child was
    // triggered without asking the engine about handler-side state.
    let (triggered, mut triggering) = mpsc::unbounded_channel();
    let parent = TaskBuilder::<Value, Out>::new("parent").handler(move |ctx: Context, _input| {
        let child = child.clone();
        let triggered = triggered.clone();
        async move {
            let _ = triggered.send(());
            // A handler that is only going to wait has more use for a free
            // slot than for the one it is holding.
            ctx.release_slot().await?;
            Ok(ctx
                .run(&child, &input("hatchet-rs"), RunOpts::default())
                .await?)
        }
    });

    let worker = client
        .worker("w")
        .slots(1)
        .register(&parent)
        .build()
        .await
        .expect("the mock engine registers the worker");
    let _running = tokio::spawn(worker.run());
    engine.wait_for_listeners(1).await;

    engine.push_action(start("run-1", "dev_parent:parent", json!({})));
    tokio::time::timeout(NEVER, triggering.recv())
        .await
        .expect("timed out waiting for the handler to start")
        .expect("the handler was dropped without starting");

    // The handler's `ctx.run` subscribes to exactly the run it triggered.
    let child_run_id = tokio::time::timeout(NEVER, subscribed_run(&engine))
        .await
        .expect("timed out waiting for the child subscription");
    engine.send_run_event(produced(&child_run_id, "child", r#"{"pr":"hatchet-rs"}"#));

    let completed = tokio::time::timeout(
        NEVER,
        wait_for_event(
            &engine,
            "run-1",
            StepActionEventType::StepEventTypeCompleted,
        ),
    )
    .await
    .expect("timed out waiting for the parent to finish");
    // The parent returned what the child produced.
    assert_eq!(completed.event_payload, r#"{"pr":"hatchet-rs"}"#);

    let requests = engine.requests_to::<v1::TriggerWorkflowRequest>("TriggerWorkflow");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.name, "dev_child");
    // Recorded as a child of the task run that asked for it.
    assert_eq!(request.parent_id.as_deref(), Some("wf-run-1"));
    assert_eq!(
        request.parent_task_run_external_id.as_deref(),
        Some("run-1")
    );
    assert_eq!(request.child_index, Some(0));
}

#[tokio::test]
async fn run_many_splits_2500_runs_into_three_calls() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let inputs = (0..2500).map(|n| (input(&format!("repo-{n}")), RunOpts::default()));
    let handles = task.run_many(&client, inputs).await.unwrap();

    assert_eq!(handles.len(), 2500);
    let ids: std::collections::HashSet<&str> = handles.iter().map(|h| h.id()).collect();
    assert_eq!(ids.len(), 2500, "every handle has its own run id");

    assert_eq!(engine.calls_to("BulkTriggerWorkflow").len(), 3);
    let requests = engine.requests_to::<BulkTriggerWorkflowRequest>("BulkTriggerWorkflow");
    let sizes: Vec<usize> = requests.iter().map(|r| r.workflows.len()).collect();
    assert_eq!(sizes, [1000, 1000, 500]);
    for request in &requests {
        for workflow in &request.workflows {
            assert_eq!(workflow.name, "dev_agent-run");
        }
    }
}

#[tokio::test]
async fn run_many_keeps_input_order_and_options() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let inputs = vec![
        (input("a"), RunOpts::default().metadata("n", 0)),
        (input("b"), RunOpts::default().metadata("n", 1)),
        (input("c"), RunOpts::default().metadata("n", 2)),
    ];
    let handles = task.run_many(&client, inputs).await.unwrap();
    assert_eq!(handles.len(), 3);

    let chunks = engine.requests_to::<BulkTriggerWorkflowRequest>("BulkTriggerWorkflow");
    assert_eq!(chunks.len(), 1);
    let sent = &chunks[0].workflows;
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[0].input, r#"{"repo":"a"}"#);
    assert_eq!(sent[1].input, r#"{"repo":"b"}"#);
    assert_eq!(sent[2].input, r#"{"repo":"c"}"#);
    for (n, request) in sent.iter().enumerate() {
        let metadata: Value =
            serde_json::from_str(request.additional_metadata.as_ref().unwrap()).unwrap();
        assert_eq!(metadata, json!({"n": n}));
    }
}

#[tokio::test]
async fn a_failed_chunk_reports_the_runs_already_started() {
    let engine = MockEngine::start().await;
    // `InvalidArgument` is not a retried code, so this needs no fake clock.
    engine.fail_after(
        "BulkTriggerWorkflow",
        1,
        Status::invalid_argument("bad batch"),
    );
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let inputs = (0..1500).map(|n| (input(&format!("repo-{n}")), RunOpts::default()));
    let error = task.run_many(&client, inputs).await.unwrap_err();

    let Error::PartialBulkTrigger { run_ids, source } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(run_ids.len(), 1000);
    let Error::Grpc(status) = source.as_ref() else {
        panic!("{source:?}")
    };
    assert_eq!(status.code(), Code::InvalidArgument);

    assert_eq!(engine.calls_to("BulkTriggerWorkflow").len(), 2);
}

/// Every id the engine answers with names a run it started, so a chunk that
/// came back short still hands those ids out rather than losing them.
#[tokio::test]
async fn a_short_bulk_answer_keeps_the_ids_it_did_return() {
    let engine = MockEngine::start().await;
    engine.short_change_next_bulk_trigger(1);
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let inputs = (0..3).map(|n| (input(&format!("repo-{n}")), RunOpts::default()));
    let error = task.run_many(&client, inputs).await.unwrap_err();

    let Error::PartialBulkTrigger { run_ids, source } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(
        run_ids.len(),
        2,
        "the two ids that did come back: {run_ids:?}"
    );
    let Error::BulkTriggerMismatch { expected, got } = source.as_ref() else {
        panic!("{source:?}")
    };
    assert_eq!((*expected, *got), (3, 2));
    // A short answer is the chunk's failure, not something to call again.
    assert_eq!(engine.calls_to("BulkTriggerWorkflow").len(), 1);
}

/// A handle holds a clone of the client it was started from, so a run can
/// still be waited for after the `Client` in scope is dropped. P4 changed
/// this: before, the wait failed with `Error::ResultStream`.
#[tokio::test]
async fn a_handle_can_still_wait_after_its_client_is_dropped() {
    let engine = MockEngine::start().await;
    let task = agent_run("agent-run");
    let handle = {
        let client = client_for(&engine);
        task.run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
            .await
            .expect("the trigger succeeds")
        // The only clone there is goes out of scope here.
    };

    let (waited, _) = together(handle.result(), async {
        let run_id = subscribed_run(&engine).await;
        engine.send_run_event(produced(&run_id, "agent-run", r#"{"pr":"42"}"#));
    })
    .await;

    assert_eq!(
        waited.unwrap(),
        Out {
            pr: Some("42".to_string())
        }
    );
    assert_eq!(engine.calls_to("TriggerWorkflow").len(), 1);
}

#[tokio::test]
async fn run_many_with_no_inputs_makes_no_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let handles = task
        .run_many(&client, Vec::<(In, RunOpts)>::new())
        .await
        .unwrap();

    assert!(handles.is_empty());
    assert!(engine.calls_to("BulkTriggerWorkflow").is_empty());
}

/// The part of `google.rpc.Status` a collision test needs to build, mirroring
/// `hatchet_client::collision::RpcStatus` (which is crate-private and so not
/// visible from an integration test).
#[derive(Clone, PartialEq, hatchet_client::hatchet_proto::prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: ::prost::alloc::string::String,
    #[prost(message, repeated, tag = "3")]
    details: ::prost::alloc::vec::Vec<hatchet_client::hatchet_proto::prost_types::Any>,
}

fn collision_status(type_url: &str, value: Vec<u8>) -> Status {
    use hatchet_client::hatchet_proto::prost::Message as _;
    let status = RpcStatus {
        code: Code::AlreadyExists as i32,
        message: "idempotency key collision".to_string(),
        details: vec![hatchet_client::hatchet_proto::prost_types::Any {
            type_url: type_url.to_string(),
            value,
        }],
    };
    Status::with_details(
        Code::AlreadyExists,
        "idempotency key collision",
        status.encode_to_vec().into(),
    )
}

#[tokio::test]
async fn an_idempotency_collision_is_its_own_error() {
    use hatchet_client::hatchet_proto::prost::Message as _;
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let detail = v1::IdempotencyCollisionError {
        existing_run_external_id: "run-1".to_string(),
        colliding_run_external_id: String::new(),
    };
    engine.fail_next(
        "TriggerWorkflow",
        collision_status(
            "type.googleapis.com/v1.IdempotencyCollisionError",
            detail.encode_to_vec(),
        ),
    );

    let task = agent_run("charge");
    let error = task
        .run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
        .await
        .unwrap_err();
    let Error::IdempotencyCollision(collision) = error else {
        panic!("{error:?}")
    };
    assert_eq!(collision.existing_run_id, "run-1");
}

#[tokio::test]
async fn an_already_exists_without_collision_details_stays_a_plain_grpc_error() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.fail_next("TriggerWorkflow", Status::already_exists("dedupe"));

    let task = agent_run("charge");
    let error = task
        .run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Grpc(_)), "{error:?}");
}

#[tokio::test]
async fn a_bulk_trigger_idempotency_collision_keeps_the_runs_that_started() {
    use hatchet_client::hatchet_proto::prost::Message as _;
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let detail = v1::BulkTriggerIdempotencyCollisionError {
        successful_workflow_run_external_ids: vec!["run-1".to_string()],
        collisions: vec![v1::IdempotencyCollisionError {
            existing_run_external_id: "run-0".to_string(),
            colliding_run_external_id: String::new(),
        }],
    };
    engine.fail_next(
        "BulkTriggerWorkflow",
        collision_status(
            "type.googleapis.com/v1.BulkTriggerIdempotencyCollisionError",
            detail.encode_to_vec(),
        ),
    );

    let task = agent_run("agent-run");
    let error = task
        .run_many(
            &client,
            vec![
                (input("a"), RunOpts::default()),
                (input("b"), RunOpts::default()),
            ],
        )
        .await
        .unwrap_err();
    let Error::BulkIdempotencyCollision {
        started,
        collisions,
    } = error
    else {
        panic!("{error:?}")
    };
    assert_eq!(started, vec!["run-1".to_string()]);
    assert_eq!(collisions.len(), 1);
    assert_eq!(collisions[0].existing_run_id, "run-0");
}

// --- P4: run control (cancel/replay/details) -------------------------------

#[tokio::test]
async fn cancel_sends_the_ids_it_was_given_and_no_filter() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let cancelled = tokio::time::timeout(NEVER, client.runs().cancel(["a", "b"]))
        .await
        .expect("cancel answers")
        .expect("the mock engine accepts it");

    assert_eq!(cancelled, vec!["a".to_string(), "b".to_string()]);
    let requests = engine.requests_to::<v1::CancelTasksRequest>("CancelTasks");
    assert_eq!(requests.len(), 1, "one call, not one per id");
    assert_eq!(
        requests[0].external_ids,
        vec!["a".to_string(), "b".to_string()]
    );
    assert!(
        requests[0].filter.is_none(),
        "ids and a filter are exclusive"
    );
}

#[tokio::test]
async fn replay_sends_the_ids_it_was_given_and_no_filter() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let replayed = tokio::time::timeout(NEVER, client.runs().replay(vec!["run-1".to_string()]))
        .await
        .expect("replay answers")
        .expect("the mock engine accepts it");

    assert_eq!(replayed, vec!["run-1".to_string()]);
    let requests = engine.requests_to::<v1::ReplayTasksRequest>("ReplayTasks");
    assert_eq!(requests[0].external_ids, vec!["run-1".to_string()]);
    assert!(requests[0].filter.is_none());
}

/// `Vec<String>`, `&[&str]` and an iterator of `String` all go in: what a
/// caller holds is usually the ids a bulk trigger handed back.
#[tokio::test]
async fn cancel_takes_anything_that_turns_into_strings() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let owned = vec!["x".to_string()];

    client.runs().cancel(owned.clone()).await.unwrap();
    client.runs().cancel(["y"]).await.unwrap();
    client
        .runs()
        .cancel(owned.iter().map(String::as_str))
        .await
        .unwrap();

    assert_eq!(engine.calls_to("CancelTasks").len(), 3);
}

#[tokio::test]
async fn cancelling_nothing_is_an_invalid_argument_and_makes_no_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let error = client
        .runs()
        .cancel(Vec::<String>::new())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    let blank = client.runs().replay(["  "]).await.unwrap_err();
    assert!(matches!(blank, Error::InvalidArgument(_)), "{blank:?}");

    assert!(engine.calls_to("CancelTasks").is_empty());
    assert!(engine.calls_to("ReplayTasks").is_empty());
}

#[tokio::test]
async fn cancel_matching_sends_the_filter_and_no_ids() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.set_matching_tasks(["run-7"]);

    let since = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let cancelled = tokio::time::timeout(
        NEVER,
        client.runs().cancel_matching(
            TasksFilter::new()
                .since(since)
                .statuses([RunStatus::Queued, RunStatus::Running])
                .workflow_ids(["wf-1"])
                .additional_metadata([("customer", "acme")]),
        ),
    )
    .await
    .expect("cancel_matching answers")
    .expect("the mock engine accepts it");

    assert_eq!(cancelled, vec!["run-7".to_string()]);
    let requests = engine.requests_to::<v1::CancelTasksRequest>("CancelTasks");
    assert!(
        requests[0].external_ids.is_empty(),
        "a filter carries no ids"
    );
    let filter = requests[0].filter.as_ref().expect("the filter is sent");
    assert_eq!(
        filter.statuses,
        vec!["QUEUED".to_string(), "RUNNING".to_string()]
    );
    assert_eq!(
        filter.since.as_ref().map(|t| t.seconds),
        Some(1_700_000_000)
    );
    assert!(filter.until.is_none());
    assert_eq!(filter.workflow_ids, vec!["wf-1".to_string()]);
    assert_eq!(
        filter.additional_metadata,
        vec!["customer:acme".to_string()]
    );
}

#[tokio::test]
async fn replay_matching_sends_the_same_filter_shape() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.set_matching_tasks(["run-8", "run-9"]);

    let replayed = client
        .runs()
        .replay_matching(
            TasksFilter::new()
                .since(std::time::UNIX_EPOCH)
                .statuses([RunStatus::Queued]),
        )
        .await
        .expect("the mock engine accepts it");

    assert_eq!(replayed.len(), 2);
    let requests = engine.requests_to::<v1::ReplayTasksRequest>("ReplayTasks");
    let filter = requests[0].filter.as_ref().expect("the filter is sent");
    assert_eq!(
        filter.since.as_ref().map(|t| t.seconds),
        Some(0),
        "UNIX_EPOCH goes out as 0"
    );
    assert_eq!(filter.statuses, vec!["QUEUED".to_string()]);
}

#[tokio::test]
async fn a_filter_with_no_narrowing_criterion_is_an_invalid_argument() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let error = client
        .runs()
        .cancel_matching(TasksFilter::new().since(std::time::UNIX_EPOCH))
        .await
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    assert!(engine.calls_to("CancelTasks").is_empty());
}

#[tokio::test]
async fn an_until_before_the_since_is_an_invalid_argument() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let since = std::time::UNIX_EPOCH + Duration::from_secs(100);

    let error = client
        .runs()
        .cancel_matching(
            TasksFilter::new()
                .since(since)
                .until(std::time::UNIX_EPOCH)
                .statuses([RunStatus::Running]),
        )
        .await
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    assert!(engine.calls_to("CancelTasks").is_empty());
}

#[tokio::test]
async fn a_blank_metadata_key_or_workflow_id_is_an_invalid_argument() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let filter = || TasksFilter::new().since(std::time::UNIX_EPOCH);

    for bad in [
        filter().additional_metadata([("  ", "acme")]),
        filter().workflow_ids([" "]),
    ] {
        let error = client.runs().cancel_matching(bad).await.unwrap_err();
        assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    }
    assert!(engine.calls_to("CancelTasks").is_empty());
}

/// The `bytes` fields are the trap here: `input`, `output` and
/// `additional_metadata` are `bytes` in `GetRunDetailsResponse`, not the
/// `string` a trigger sends.
#[tokio::test]
async fn details_decodes_the_bytes_fields_and_finds_a_task_by_its_name() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let review = agent_run("agent-run");

    engine.set_run_details(
        "run-1",
        v1::GetRunDetailsResponse {
            input: br#"{"repo":"hatchet-rs"}"#.to_vec(),
            status: v1::RunStatus::Completed as i32,
            task_runs: std::collections::HashMap::from([(
                // The map key is whatever the engine chose; the SDK indexes
                // by the value's `readable_id`, so both spellings work.
                "whatever-the-engine-keys-by".to_string(),
                v1::TaskRunDetail {
                    external_id: "task-1".to_string(),
                    status: v1::RunStatus::Completed as i32,
                    error: None,
                    output: Some(br#"{"pr":"42"}"#.to_vec()),
                    readable_id: "agent-run".to_string(),
                    is_evicted: false,
                },
            )]),
            done: true,
            additional_metadata: br#"{"customer":"acme"}"#.to_vec(),
            is_evicted: false,
        },
    );

    let details = tokio::time::timeout(NEVER, client.runs().details("run-1"))
        .await
        .expect("details answers")
        .expect("the mock engine answers");

    assert_eq!(details.status(), RunStatus::Completed);
    assert!(details.is_done());
    assert!(!details.is_evicted());
    assert_eq!(details.input::<In>().unwrap(), input("hatchet-rs"));
    assert_eq!(
        details.additional_metadata::<Value>().unwrap(),
        json!({"customer": "acme"})
    );

    let task = details
        .task(&review)
        .expect("the task is found by its name");
    assert_eq!(task.id(), "task-1");
    assert_eq!(task.status(), RunStatus::Completed);
    assert!(task.error().is_none());
    assert_eq!(
        details.output_of(&review).unwrap(),
        Out {
            pr: Some("42".to_string())
        }
    );

    let listed: Vec<&str> = details.tasks().map(|(name, _)| name).collect();
    assert_eq!(listed, vec!["agent-run"]);

    let requests = engine.requests_to::<v1::GetRunDetailsRequest>("GetRunDetails");
    assert_eq!(requests[0].external_id, "run-1");
}

#[tokio::test]
async fn details_of_a_task_that_failed_carries_its_error_and_no_output() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let review = agent_run("agent-run");
    engine.set_run_details(
        "run-2",
        v1::GetRunDetailsResponse {
            input: b"{}".to_vec(),
            status: v1::RunStatus::Failed as i32,
            task_runs: std::collections::HashMap::from([(
                "agent-run".to_string(),
                v1::TaskRunDetail {
                    external_id: "task-2".to_string(),
                    status: v1::RunStatus::Failed as i32,
                    error: Some("boom".to_string()),
                    output: None,
                    readable_id: "agent-run".to_string(),
                    is_evicted: false,
                },
            )]),
            done: true,
            additional_metadata: Vec::new(),
            is_evicted: false,
        },
    );

    let details = client.runs().details("run-2").await.unwrap();
    assert_eq!(details.status(), RunStatus::Failed);
    assert_eq!(details.task(&review).unwrap().error(), Some("boom"));
    let error = details.output_of(&review).unwrap_err();
    assert!(matches!(error, Error::RunOutput { .. }), "{error:?}");
    // An absent metadata payload is absent, not `null`.
    let missing = details.additional_metadata::<Value>().unwrap_err();
    assert!(matches!(missing, Error::RunOutput { .. }), "{missing:?}");
}

#[tokio::test]
async fn an_empty_error_on_a_successful_task_is_not_an_error() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let review = agent_run("agent-run");
    engine.set_run_details(
        "run-5",
        v1::GetRunDetailsResponse {
            input: b"{}".to_vec(),
            status: v1::RunStatus::Completed as i32,
            task_runs: std::collections::HashMap::from([(
                "agent-run".to_string(),
                v1::TaskRunDetail {
                    external_id: "task-5".to_string(),
                    status: v1::RunStatus::Completed as i32,
                    error: Some(String::new()),
                    output: Some(br#"{"pr":null}"#.to_vec()),
                    readable_id: "agent-run".to_string(),
                    is_evicted: false,
                },
            )]),
            done: true,
            additional_metadata: Vec::new(),
            is_evicted: false,
        },
    );

    let details = client.runs().details("run-5").await.unwrap();
    assert_eq!(details.task(&review).unwrap().error(), None);
}

#[tokio::test]
async fn a_run_status_this_sdk_does_not_know_is_an_error_not_a_guess() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.set_run_details(
        "run-3",
        v1::GetRunDetailsResponse {
            status: 99,
            done: true,
            ..v1::GetRunDetailsResponse::default()
        },
    );

    let error = client.runs().details("run-3").await.unwrap_err();
    let Error::UnknownRunStatus { run_id, status } = &error else {
        panic!("expected an unknown status error, got {error:?}");
    };
    assert_eq!(run_id, "run-3");
    assert_eq!(*status, 99);
}

/// The gate: an engine without the RPC answers `Unimplemented`, and the SDK
/// says which version it thinks the engine is (best-effort).
#[tokio::test]
async fn details_on_an_engine_without_the_rpc_names_the_engine_version() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.80.0");
    let client = client_for(&engine);
    engine.fail_next("GetRunDetails", Status::unimplemented("unknown method"));

    let error = client.runs().details("run-4").await.unwrap_err();
    let Error::UnsupportedFeature { feature, found, .. } = &error else {
        panic!("expected an unsupported-feature error, got {error:?}");
    };
    assert!(feature.contains("run details"), "{feature}");
    assert_eq!(found, "v0.80.0");
}

#[tokio::test]
async fn details_of_a_blank_run_id_is_an_invalid_argument_and_makes_no_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let error = client.runs().details("  ").await.unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    assert!(engine.calls_to("GetRunDetails").is_empty());
}

/// Restoring an evicted task run names that one task run and hands back what
/// the engine said — which, measured, is always `true`.
#[tokio::test]
async fn restoring_an_evicted_task_run_asks_the_engine_to_queue_it_again() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    assert!(
        client
            .runs()
            .restore_evicted("task-run-1")
            .await
            .expect("the mock answers"),
    );
    let asked = engine.requests_to::<RestoreEvictedTaskRequest>("RestoreEvictedTask");
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].task_run_external_id, "task-run-1");

    // The flag is passed through rather than interpreted, whatever the
    // engine says.
    engine.set_restore_evicted(false);
    assert!(
        !client
            .runs()
            .restore_evicted("task-run-1")
            .await
            .expect("the mock answers"),
    );
    assert_eq!(
        engine
            .requests_to::<RestoreEvictedTaskRequest>("RestoreEvictedTask")
            .len(),
        2,
    );
}

#[tokio::test]
async fn restoring_a_blank_task_run_id_is_an_invalid_argument_and_makes_no_call() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);

    let error = client.runs().restore_evicted("  ").await.unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    assert!(engine.calls_to("RestoreEvictedTask").is_empty());
}

/// A handle cancels its own run with one call naming exactly that run, and a
/// waiter then sees the cancellation rather than a failure. Measured on both
/// supported engines: a workflow run id is enough — no lookup of the run's
/// tasks first.
#[tokio::test]
async fn a_handle_cancels_its_own_run_and_the_waiter_is_told() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");
    let handle = task
        .run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
        .await
        .expect("the trigger succeeds");
    let run_id = handle.id().to_string();

    tokio::time::timeout(NEVER, handle.cancel())
        .await
        .expect("cancel answers")
        .expect("the mock engine accepts it");

    let requests = engine.requests_to::<v1::CancelTasksRequest>("CancelTasks");
    assert_eq!(requests.len(), 1, "one call, naming the run");
    assert_eq!(requests[0].external_ids, vec![run_id.clone()]);
    assert!(requests[0].filter.is_none(), "a handle names its own run");
    assert!(
        engine.calls_to("GetRunDetails").is_empty(),
        "no lookup first"
    );

    let (waited, _) = together(handle.result(), async {
        let subscribed = subscribed_run(&engine).await;
        assert_eq!(subscribed, run_id, "the handle waits for its own run");
        engine.send_run_event(finished(
            &subscribed,
            vec![result("agent-run", None, Some(""))],
        ));
    })
    .await;

    let error = waited.unwrap_err();
    let Error::RunCancelled {
        run_id: cancelled, ..
    } = &error
    else {
        panic!("expected a cancellation, got {error:?}");
    };
    assert_eq!(*cancelled, run_id);
}

/// The same for a workflow's handle, which cancels the whole run.
#[tokio::test]
async fn a_workflow_handle_cancels_its_own_run() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let workflow = Workflow::new("pipeline").task(&agent_run("lead"));
    let handle = workflow
        .run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
        .await
        .expect("the trigger succeeds");
    let run_id = handle.id().to_string();

    tokio::time::timeout(NEVER, handle.cancel())
        .await
        .expect("cancel answers")
        .expect("the mock engine accepts it");

    let requests = engine.requests_to::<v1::CancelTasksRequest>("CancelTasks");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].external_ids, vec![run_id]);
}
