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
    ActionType, AssignedAction, BulkTriggerWorkflowRequest, StepActionEvent, StepActionEventType,
    StepRunResult, SubscribeToWorkflowRunsRequest, WorkflowRunEvent, WorkflowRunEventType,
};
use hatchet_client::hatchet_proto::v1;
use hatchet_client::tonic::{Code, Status};
use hatchet_client::{
    Client, Context, DesiredLabel, Error, Priority, RunOpts, TaskBuilder, TlsStrategy, Workflow,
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

/// The clock is paused so the reconnect's backoff costs no real time, and
/// pinned so it does not also leap over the round trips to the engine.
#[tokio::test(start_paused = true)]
async fn waiting_survives_a_dropped_result_stream() {
    let _pin = hatchet_testkit::pin_paused_clock();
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

/// A handle borrows its client's subscription rather than keeping the client
/// alive, so waiting after the last clone is gone fails — clearly, and without
/// hanging.
#[tokio::test]
async fn a_handle_that_outlives_its_client_fails_clearly() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let task = agent_run("agent-run");

    let handle = task
        .run_no_wait(&client, &input("hatchet-rs"), RunOpts::default())
        .await
        .unwrap();
    // The only clone there is.
    drop(client);

    let error = tokio::time::timeout(NEVER, handle.result())
        .await
        .expect("a handle whose client is gone must fail rather than wait for ever")
        .expect_err("nothing is left to answer it");

    assert!(matches!(error, Error::ResultStream(_)), "{error:?}");
    // The run was triggered all the same, and nothing subscribed to it.
    assert_eq!(engine.calls_to("TriggerWorkflow").len(), 1);
    assert!(engine.calls_to("SubscribeToWorkflowRuns").is_empty());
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
