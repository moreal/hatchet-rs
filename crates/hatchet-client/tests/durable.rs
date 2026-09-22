//! Durable tasks against the mock engine: the stream a worker holds, the
//! requests it sends, and what a handler sees.
//!
//! Rules these tests keep: observations travel over an mpsc from the
//! handler (never a wall clock); facts about one run are paired by its
//! `task_run_id` and `invocation_count`; a negative ("nothing was sent")
//! always has a control that had to be sent in the same window; and every
//! await is bounded.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use hatchet_client::hatchet_proto::root::{
    ActionType, AssignedAction, StepActionEvent, StepActionEventType,
};
use hatchet_client::hatchet_proto::v1::{
    DurableEventLogEntryRef, DurableTaskCompleteMemoRequest, DurableTaskEventMemoAckResponse,
    DurableTaskEventWaitForAckResponse, DurableTaskMemoRequest, DurableTaskRequest,
    DurableTaskResponse, DurableTaskTriggerRunsRequest, DurableTaskWaitForRequest,
    durable_task_request, durable_task_response,
};
use hatchet_client::{
    Client, Condition, EvictionPolicy, RunOpts, ShutdownHandle, Task, TaskBuilder, TlsStrategy,
    any_of,
};
use hatchet_testkit::MockEngine;
use serde_json::{Value, json};
use tokio::sync::mpsc;

/// Nothing here may block for ever: a regression should fail the test rather
/// than hang the suite. Far past anything a passing test waits for.
const NEVER: Duration = Duration::from_secs(10);

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .expect("the mock engine's token is well formed")
}

/// Awaits `future`, or fails the test rather than hanging the suite.
async fn within<F: Future>(future: F) -> F::Output {
    within_for(NEVER, future).await
}

/// [`within`] with a bound of its own, for the one wait that is *meant* to
/// take longer than [`NEVER`]: the eviction manager's ten-second capacity
/// floor, waited out on a paused clock.
async fn within_for<F: Future>(limit: Duration, future: F) -> F::Output {
    tokio::time::timeout(limit, future)
        .await
        .expect("timed out")
}

/// A durable task that parks until the worker asks it to stop, for the tests
/// that only care that the *stream* is there.
fn idle_durable_task(name: &str) -> Task<Value, Value> {
    TaskBuilder::new(name).durable_handler(|ctx, _input: Value| async move {
        ctx.cancelled().await;
        Ok(json!({}))
    })
}

fn start_action(run_id: &str, action_id: &str) -> AssignedAction {
    AssignedAction {
        task_run_external_id: run_id.to_string(),
        action_id: action_id.to_string(),
        action_type: ActionType::StartStepRun as i32,
        action_payload: json!({ "input": null }).to_string(),
        ..AssignedAction::default()
    }
}

/// A worker running in the background, with the handle that stops it.
struct Running {
    handle: tokio::task::JoinHandle<hatchet_client::Result<()>>,
    shutdown: ShutdownHandle,
}

impl Running {
    async fn stop(self) -> hatchet_client::Result<()> {
        self.shutdown.shutdown();
        tokio::time::timeout(Duration::from_secs(60), self.handle)
            .await
            .expect("the worker never stopped")
            .expect("the worker's task panicked")
    }
}

fn spawn(worker: hatchet_client::Worker) -> Running {
    let shutdown = worker.shutdown_handle();
    Running {
        handle: tokio::spawn(worker.run()),
        shutdown,
    }
}

/// A log entry ref the *test* chose, never one the mock handed out.
fn reference(task: &str, invocation: i32, branch: i64, node: i64) -> DurableEventLogEntryRef {
    DurableEventLogEntryRef {
        durable_task_external_id: task.to_string(),
        invocation_count: invocation,
        branch_id: branch,
        node_id: node,
    }
}

fn wait_for_ack(reference: DurableEventLogEntryRef) -> DurableTaskResponse {
    DurableTaskResponse {
        message: Some(durable_task_response::Message::WaitForAck(
            DurableTaskEventWaitForAckResponse {
                r#ref: Some(reference),
            },
        )),
    }
}

/// Every `wait_for` the SDK has sent, in arrival order.
fn wait_fors(engine: &MockEngine) -> Vec<DurableTaskWaitForRequest> {
    engine
        .durable_requests()
        .into_iter()
        .filter_map(|request| match request.message {
            Some(durable_task_request::Message::WaitFor(wait)) => Some(wait),
            _ => None,
        })
        .collect()
}

/// Waits until the SDK has sent `count` `wait_for` requests, and hands them
/// all back.
async fn wait_fors_reaching(engine: &MockEngine, count: usize) -> Vec<DurableTaskWaitForRequest> {
    engine
        .wait_until(&format!("{count} wait_for request(s)"), |engine| {
            wait_fors(engine).len() >= count
        })
        .await;
    wait_fors(engine)
}

fn events_for(engine: &MockEngine, run_id: &str) -> Vec<StepActionEvent> {
    engine
        .requests::<StepActionEvent>()
        .into_iter()
        .filter(|event| event.task_run_external_id == run_id)
        .collect()
}

fn reported(engine: &MockEngine, run_id: &str, kind: StepActionEventType) -> bool {
    events_for(engine, run_id)
        .iter()
        .any(|event| event.event_type == kind as i32)
}

/// Waits for one run's terminal event and hands it back.
async fn wait_for_report(
    engine: &MockEngine,
    run_id: &str,
    kind: StepActionEventType,
) -> StepActionEvent {
    engine
        .wait_until(&format!("{kind:?} for {run_id}"), |engine| {
            reported(engine, run_id, kind)
        })
        .await;
    events_for(engine, run_id)
        .into_iter()
        .find(|event| event.event_type == kind as i32)
        .expect("the event that was just waited for")
}

fn registrations(requests: &[DurableTaskRequest]) -> usize {
    requests
        .iter()
        .filter(|request| {
            matches!(
                request.message,
                Some(durable_task_request::Message::RegisterWorker(_))
            )
        })
        .count()
}

/// Criterion 2: a worker with a durable task opens the stream without being
/// asked, and the first thing it says on *every* connection is who it is.
#[tokio::test]
async fn a_worker_with_a_durable_task_opens_the_stream_and_registers_itself() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let running = spawn(
        client
            .worker("durable")
            .register(&idle_durable_task("approve"))
            .build()
            .await
            .expect("the worker registers"),
    );

    engine.wait_for_durable_streams(1).await;
    engine
        .wait_until("the first durable request", |engine| {
            !engine.durable_requests().is_empty()
        })
        .await;
    let requests = engine.durable_requests();
    assert!(
        matches!(
            requests.first().and_then(|r| r.message.as_ref()),
            Some(durable_task_request::Message::RegisterWorker(register))
                if !register.worker_id.is_empty()
        ),
        "the first message on the stream must register the worker, got {requests:?}",
    );

    // Dropping the stream makes the worker open a new one and register
    // again — counted with call counts, which never go down.
    engine.disconnect_durable_streams();
    within(engine.wait_for_calls("DurableTask", 2)).await;
    engine
        .wait_until("a second register_worker", |engine| {
            registrations(&engine.durable_requests()) >= 2
        })
        .await;

    running.stop().await.expect("the worker stops cleanly");
}

/// A caller that drops `Worker::run` instead of stopping the worker must not
/// leave the durable stream announcing waits for the life of the process.
#[tokio::test]
async fn dropping_run_closes_the_durable_stream() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let worker = client
        .worker("durable")
        .register(&idle_durable_task("approve"))
        .build()
        .await
        .expect("the worker registers");
    let run = tokio::spawn(worker.run());
    engine.wait_for_durable_streams(1).await;

    run.abort();
    let _ = run.await;
    engine
        .wait_until("the durable stream closes", |engine| {
            engine.durable_stream_count() == 0
        })
        .await;
}

/// Criterion 2's other half: a worker with nothing durable opens no stream at
/// all — with a control in the same window that proves the worker is up.
#[tokio::test]
async fn a_worker_without_a_durable_task_opens_no_durable_stream() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let echo: Task<Value, Value> =
        TaskBuilder::new("fetch").handler(|_ctx, input| async move { Ok(input) });
    let running = spawn(
        client
            .worker("plain")
            .register(&echo)
            .build()
            .await
            .expect("the worker registers"),
    );

    // The control: the worker is listening for actions, so "no durable
    // stream" is a decision and not just a race.
    engine.wait_for_listeners(1).await;
    assert_eq!(engine.durable_stream_count(), 0);
    assert!(engine.durable_requests().is_empty());

    running.stop().await.expect("the worker stops cleanly");
}

/// A durable handler is handed a `DurableContext`, with the invocation count
/// the action carried. The engine leaves it out on a first assignment, and
/// zero means the same thing.
#[tokio::test]
async fn the_runner_hands_a_durable_handler_its_invocation_count() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let (seen, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> =
        TaskBuilder::new("counts").durable_handler(move |ctx, _input| {
            let seen = seen.clone();
            async move {
                let _ = seen.send((ctx.task_run_id().to_string(), ctx.invocation_count()));
                Ok(json!({}))
            }
        });
    let action_id = "dev_counts:counts";
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;

    engine.push_action(start_action("run-absent", action_id));
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(0),
        ..start_action("run-zero", action_id)
    });
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(3),
        ..start_action("run-three", action_id)
    });

    let mut seen = std::collections::HashMap::new();
    for _ in 0..3 {
        let (run, count) = within(observations.recv()).await.expect("the handler ran");
        seen.insert(run, count);
    }
    assert_eq!(seen["run-absent"], 1);
    assert_eq!(seen["run-zero"], 1);
    assert_eq!(seen["run-three"], 3);

    running.stop().await.expect("the worker stops cleanly");
}

/// What a handler saw, in the order it saw it.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
    Started(String),
    Woke(String),
    Matched(Vec<(String, String)>),
}

/// Criterion 3: a durable sleep is one `wait_for` on the engine, and the
/// handler does not move on until that entry is completed — the ack alone is
/// not enough.
#[tokio::test]
async fn a_durable_sleep_sends_one_wait_for_and_stops_until_it_is_completed() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    // The test chooses the ref, so nothing here asserts an id the mock made.
    let chosen = reference("run-1", 1, 1, 1);
    engine.durable_respond({
        let chosen = chosen.clone();
        move |request, replies| match request.message.as_ref()? {
            durable_task_request::Message::WaitFor(_) => Some(wait_for_ack(chosen.clone())),
            _ => replies.default_reply(request),
        }
    });

    let (observed, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> =
        TaskBuilder::new("sleeper").durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::Started(ctx.task_run_id().to_string()));
                ctx.sleep_for(Duration::from_secs(30)).await?;
                let _ = observed.send(Seen::Woke(ctx.task_run_id().to_string()));
                Ok(json!({}))
            }
        });
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_sleeper:sleeper"));

    // The request: one wait_for, one sleep condition, our run's ids.
    let waits = within(wait_fors_reaching(&engine, 1)).await;
    assert_eq!(waits[0].durable_task_external_id, "run-1");
    assert_eq!(waits[0].invocation_count, 1);
    let conditions = waits[0]
        .wait_for_conditions
        .as_ref()
        .expect("a durable wait has conditions");
    assert_eq!(conditions.sleep_conditions[0].sleep_for, "30000ms");
    assert!(conditions.user_event_conditions.is_empty());

    // The handler is parked: it started but has not woken, and the ack alone
    // did not wake it — the `Started` observation is the control that says the
    // handler really did reach the sleep.
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Started("run-1".to_string()))
    );
    assert!(observations.try_recv().is_err());
    assert!(!reported(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted
    ));

    engine.complete_durable_entry(
        chosen,
        br#"{"CREATE":{"sleep:30000ms":[{"sleep_duration":"30000ms"}]}}"#.to_vec(),
        false,
    );
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Woke("run-1".to_string()))
    );
    within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;

    // Exactly one wait_for was ever sent: the SDK does not re-send to recover.
    assert_eq!(wait_fors(&engine).len(), 1);
    running.stop().await.expect("the worker stops cleanly");
}

/// Criterion 4: an event wait namespaces the key it matches on but not the
/// key it is answered under, and the handler is handed what was pushed.
#[tokio::test]
async fn waiting_for_an_event_namespaces_the_key_and_hands_back_its_payload() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let chosen = reference("run-1", 1, 1, 4);
    engine.durable_respond({
        let chosen = chosen.clone();
        move |request, replies| match request.message.as_ref()? {
            durable_task_request::Message::WaitFor(_) => Some(wait_for_ack(chosen.clone())),
            _ => replies.default_reply(request),
        }
    });

    let (observed, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> =
        TaskBuilder::new("waiter").durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let event = ctx.wait_for_event("go").await?;
                let _ = observed.send(Seen::Matched(vec![(
                    event.key.clone(),
                    event.payload.to_string(),
                )]));
                Ok(json!({}))
            }
        });
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_waiter:waiter"));

    let waits = within(wait_fors_reaching(&engine, 1)).await;
    let event = &waits[0]
        .wait_for_conditions
        .as_ref()
        .expect("a durable wait has conditions")
        .user_event_conditions[0];
    assert_eq!(event.user_event_key, "dev_go");
    assert_eq!(
        event.base.as_ref().expect("a base").readable_data_key,
        "go",
        "the readable key is what comes back, so it is not namespaced",
    );

    engine.complete_durable_entry(
        chosen,
        br#"{"CREATE":{"go":[{"by":"ops"}]}}"#.to_vec(),
        false,
    );
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Matched(vec![(
            "go".to_string(),
            r#"{"by":"ops"}"#.to_string()
        )]))
    );

    running.stop().await.expect("the worker stops cleanly");
}

/// Criterion 4, the `any_of` half: several conditions in one wait, answered
/// together and handed over in readable-key order.
#[tokio::test]
async fn one_wait_can_carry_several_conditions_and_hands_back_every_match() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let chosen = reference("run-1", 1, 1, 2);
    engine.durable_respond({
        let chosen = chosen.clone();
        move |request, replies| match request.message.as_ref()? {
            durable_task_request::Message::WaitFor(_) => Some(wait_for_ack(chosen.clone())),
            _ => replies.default_reply(request),
        }
    });

    let (observed, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> =
        TaskBuilder::new("either").durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let matched = ctx
                    .wait_for_labeled(
                        "waiting for either",
                        any_of([
                            Condition::on_event("go"),
                            Condition::sleep(Duration::from_secs(5)),
                        ]),
                    )
                    .await?;
                let _ = observed.send(Seen::Matched(
                    matched
                        .into_iter()
                        .map(|event| (event.key, event.payload.to_string()))
                        .collect(),
                ));
                Ok(json!({}))
            }
        });
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_either:either"));

    let waits = within(wait_fors_reaching(&engine, 1)).await;
    assert_eq!(waits[0].label.as_deref(), Some("waiting for either"));
    let conditions = waits[0]
        .wait_for_conditions
        .as_ref()
        .expect("a durable wait has conditions");
    // One or-group: the two conditions share a group id.
    assert_eq!(
        conditions.sleep_conditions[0]
            .base
            .as_ref()
            .expect("a base")
            .or_group_id,
        conditions.user_event_conditions[0]
            .base
            .as_ref()
            .expect("a base")
            .or_group_id,
    );

    engine.complete_durable_entry(
        chosen,
        br#"{"CREATE":{"sleep:5000ms":[{}],"go":[{"by":"ops"}]}}"#.to_vec(),
        false,
    );
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Matched(vec![
            ("go".to_string(), r#"{"by":"ops"}"#.to_string()),
            ("sleep:5000ms".to_string(), "{}".to_string()),
        ])),
        "the matches are ordered by readable key, not by the map's order",
    );

    running.stop().await.expect("the worker stops cleanly");
}

/// Criterion 6: the SDK never invents a log entry ref. The engine hands out
/// deliberately surprising ones — out of order, on a branch that is not 1 —
/// for two runs sharing a stream, and each handler wakes on its own
/// completion and no one else's.
#[tokio::test]
async fn the_sdk_waits_on_the_ref_the_engine_chose_even_when_it_is_surprising() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.durable_respond(|request, replies| match request.message.as_ref()? {
        durable_task_request::Message::WaitFor(wait) => {
            let node = if wait.durable_task_external_id == "run-1" {
                41
            } else {
                7
            };
            Some(wait_for_ack(reference(
                &wait.durable_task_external_id,
                wait.invocation_count,
                3,
                node,
            )))
        }
        _ => replies.default_reply(request),
    });

    let (observed, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> =
        TaskBuilder::new("sleeper").durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::Started(ctx.task_run_id().to_string()));
                ctx.sleep_for(Duration::from_secs(30)).await?;
                let _ = observed.send(Seen::Woke(ctx.task_run_id().to_string()));
                Ok(json!({}))
            }
        });
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_sleeper:sleeper"));
    engine.push_action(start_action("run-2", "dev_sleeper:sleeper"));

    within(wait_fors_reaching(&engine, 2)).await;
    assert_eq!(
        within(observations.recv()).await.map(started_run),
        Some("started".to_string())
    );
    assert_eq!(
        within(observations.recv()).await.map(started_run),
        Some("started".to_string())
    );

    // run-2's entry completes first. Only run-2 may wake.
    let payload = br#"{"CREATE":{"sleep:30000ms":[{}]}}"#.to_vec();
    engine.complete_durable_entry(reference("run-2", 1, 3, 7), payload.clone(), false);
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Woke("run-2".to_string())),
    );
    within(wait_for_report(
        &engine,
        "run-2",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;
    // The control: run-2 finished in this window and run-1 did not, so
    // "run-1 is still parked" is a fact rather than a race.
    assert!(!reported(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted
    ));

    engine.complete_durable_entry(reference("run-1", 1, 3, 41), payload, false);
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Woke("run-1".to_string())),
    );
    within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;

    running.stop().await.expect("the worker stops cleanly");
}

/// Turns a `Started` observation into a marker, so a test can say "one of the
/// two runs started" without caring which came first.
fn started_run(seen: Seen) -> String {
    match seen {
        Seen::Started(_) => "started".to_string(),
        other => format!("{other:?}"),
    }
}

/// Criterion 7: a run that diverged from its event log fails, and fails
/// without a retry — retrying would diverge again.
#[tokio::test]
async fn a_nondeterminism_error_fails_the_run_without_a_retry() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    // The engine's wording differs between supported versions, so the mock
    // picks its own and nothing here asserts on the text.
    engine.durable_respond(|request, replies| match request.message.as_ref()? {
        durable_task_request::Message::WaitFor(wait) => Some(DurableTaskResponse {
            message: Some(durable_task_response::Message::Error(
                hatchet_client::hatchet_proto::v1::DurableTaskErrorResponse {
                    r#ref: Some(reference(
                        &wait.durable_task_external_id,
                        wait.invocation_count,
                        1,
                        3,
                    )),
                    error_type:
                        hatchet_client::hatchet_proto::v1::DurableTaskErrorType::Nondeterminism
                            as i32,
                    error_message: "the engine's own wording, whatever it is".to_string(),
                },
            )),
        }),
        _ => replies.default_reply(request),
    });

    let task: Task<Value, Value> =
        TaskBuilder::new("diverged").durable_handler(|ctx, _input| async move {
            ctx.sleep_for(Duration::from_secs(30)).await?;
            Ok(json!({}))
        });
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_diverged:diverged"));

    let failed = within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeFailed,
    ))
    .await;
    assert_eq!(failed.should_not_retry, Some(true));
    // The *kind* is what is asserted; the engine's message is quoted inside.
    assert!(
        failed.event_payload.contains("non-determinism")
            || failed.event_payload.contains("diverged"),
        "{failed:?}",
    );

    running.stop().await.expect("the worker stops cleanly");
}

/// Criterion 8: an eviction stops the handler and reports nothing at all —
/// the run belongs to the engine now. The control is a second run in the same
/// window that *does* report.
#[tokio::test]
async fn a_server_evict_stops_the_handler_and_reports_nothing() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.durable_respond(|request, replies| match request.message.as_ref()? {
        durable_task_request::Message::WaitFor(wait) => Some(wait_for_ack(reference(
            &wait.durable_task_external_id,
            wait.invocation_count,
            1,
            1,
        ))),
        _ => replies.default_reply(request),
    });

    let (observed, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> =
        TaskBuilder::new("sleeper").durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::Started(ctx.task_run_id().to_string()));
                let outcome = ctx.sleep_for(Duration::from_secs(30)).await;
                let _ = observed.send(Seen::Woke(ctx.task_run_id().to_string()));
                outcome?;
                Ok(json!({}))
            }
        });
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_sleeper:sleeper"));
    within(wait_fors_reaching(&engine, 1)).await;

    engine.server_evict("run-1", 1, "stalled");
    // The handler really did stop, rather than simply not being looked at.
    let mut woke = false;
    while let Some(seen) = within(observations.recv()).await {
        if matches!(seen, Seen::Woke(_)) {
            woke = true;
            break;
        }
    }
    assert!(woke, "the evicted handler must be woken out of its wait");

    // The control: a second run reports in the same window, so "nothing was
    // reported for run-1" is not just "nothing has happened yet".
    engine.push_action(start_action("run-2", "dev_sleeper:sleeper"));
    let waits = within(wait_fors_reaching(&engine, 2)).await;
    assert_eq!(waits[1].durable_task_external_id, "run-2");
    engine.complete_durable_entry(
        reference("run-2", 1, 1, 1),
        br#"{"CREATE":{"sleep:30000ms":[{}]}}"#.to_vec(),
        false,
    );
    within(wait_for_report(
        &engine,
        "run-2",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;

    assert!(!reported(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted
    ));
    assert!(!reported(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeFailed
    ));

    running.stop().await.expect("the worker stops cleanly");
}

fn memo_ack(
    reference: DurableEventLogEntryRef,
    already_existed: bool,
    payload: Option<Vec<u8>>,
) -> DurableTaskResponse {
    DurableTaskResponse {
        message: Some(durable_task_response::Message::MemoAck(
            DurableTaskEventMemoAckResponse {
                r#ref: Some(reference),
                memo_already_existed: already_existed,
                memo_result_payload: payload,
            },
        )),
    }
}

/// Every `memo` lookup the SDK has sent.
fn memos(engine: &MockEngine) -> Vec<DurableTaskMemoRequest> {
    engine
        .durable_requests()
        .into_iter()
        .filter_map(|request| match request.message {
            Some(durable_task_request::Message::Memo(memo)) => Some(memo),
            _ => None,
        })
        .collect()
}

fn complete_memos(engine: &MockEngine) -> Vec<DurableTaskCompleteMemoRequest> {
    engine
        .durable_requests()
        .into_iter()
        .filter_map(|request| match request.message {
            Some(durable_task_request::Message::CompleteMemo(stored)) => Some(stored),
            _ => None,
        })
        .collect()
}

/// Criterion 5: a memo the engine already has is handed back, and the closure
/// is never called — nothing is recomputed and nothing is stored again.
#[tokio::test]
async fn a_memo_the_engine_already_has_is_not_computed_again() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.durable_respond(|request, replies| match request.message.as_ref()? {
        durable_task_request::Message::Memo(memo) => Some(memo_ack(
            reference(&memo.durable_task_external_id, memo.invocation_count, 1, 1),
            true,
            Some(b"42".to_vec()),
        )),
        _ => replies.default_reply(request),
    });

    let calls = Arc::new(AtomicUsize::new(0));
    let task: Task<Value, Value> = {
        let calls = Arc::clone(&calls);
        TaskBuilder::new("charger").durable_handler(move |ctx, _input| {
            let calls = Arc::clone(&calls);
            async move {
                let amount: u32 = ctx
                    .memo("charge", || async {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(41)
                    })
                    .await?;
                Ok(json!({ "amount": amount }))
            }
        })
    };
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_charger:charger"));

    let completed = within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;
    assert_eq!(completed.event_payload, r#"{"amount":42}"#);
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the closure must not run");

    // The key goes out as the user wrote it — bytes, not a hash — and the
    // lookup carries no payload.
    let memos = memos(&engine);
    assert_eq!(memos.len(), 1);
    assert_eq!(memos[0].key, b"charge".to_vec());
    assert!(memos[0].payload.is_none(), "a lookup carries no payload");
    // …and nothing was stored back, because nothing was computed. The
    // COMPLETED report above is the control for this negative.
    assert!(complete_memos(&engine).is_empty());

    running.stop().await.expect("the worker stops cleanly");
}

/// Criterion 5, the other half: a memo the engine does not have is computed
/// once and recorded under the ref the ack named.
#[tokio::test]
async fn a_memo_the_engine_does_not_have_is_computed_once_and_stored() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let chosen = reference("run-1", 1, 1, 5);
    engine.durable_respond({
        let chosen = chosen.clone();
        move |request, replies| match request.message.as_ref()? {
            durable_task_request::Message::Memo(_) => Some(memo_ack(chosen.clone(), false, None)),
            _ => replies.default_reply(request),
        }
    });

    let calls = Arc::new(AtomicUsize::new(0));
    let task: Task<Value, Value> = {
        let calls = Arc::clone(&calls);
        TaskBuilder::new("charger").durable_handler(move |ctx, _input| {
            let calls = Arc::clone(&calls);
            async move {
                let amount: u32 = ctx
                    .memo("charge", || async {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(41)
                    })
                    .await?;
                Ok(json!({ "amount": amount }))
            }
        })
    };
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_charger:charger"));

    let completed = within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;
    assert_eq!(completed.event_payload, r#"{"amount":41}"#);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    engine
        .wait_until("the stored memo", |engine| {
            !complete_memos(engine).is_empty()
        })
        .await;
    let stored = complete_memos(&engine);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].r#ref, Some(chosen));
    assert_eq!(stored[0].memo_key, b"charge".to_vec());
    assert_eq!(stored[0].payload, b"41".to_vec());

    running.stop().await.expect("the worker stops cleanly");
}

/// The in-process cache (`pkg/worker/context.go:1271-1279`): a second
/// `memo` for the same key in one attempt must not make a second log entry,
/// or the next attempt could not repeat the sequence.
#[tokio::test]
async fn the_same_memo_key_twice_in_one_run_asks_the_engine_once() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    engine.durable_respond(|request, replies| match request.message.as_ref()? {
        durable_task_request::Message::Memo(memo) => Some(memo_ack(
            reference(&memo.durable_task_external_id, memo.invocation_count, 1, 1),
            false,
            None,
        )),
        _ => replies.default_reply(request),
    });

    let calls = Arc::new(AtomicUsize::new(0));
    let task: Task<Value, Value> = {
        let calls = Arc::clone(&calls);
        TaskBuilder::new("twice").durable_handler(move |ctx, _input| {
            let calls = Arc::clone(&calls);
            async move {
                let once: u32 = ctx
                    .memo("charge", {
                        let calls = Arc::clone(&calls);
                        || async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            Ok(41)
                        }
                    })
                    .await?;
                let twice: u32 = ctx.memo("charge", || async { Ok(99) }).await?;
                Ok(json!({ "once": once, "twice": twice }))
            }
        })
    };
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_twice:twice"));

    let completed = within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;
    assert_eq!(
        completed.event_payload, r#"{"once":41,"twice":41}"#,
        "the second call is answered from this attempt's own cache",
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(memos(&engine).len(), 1, "one log entry, not two");

    running.stop().await.expect("the worker stops cleanly");
}

/// The whole of "the SDK skips nothing", on the mock: a replayed attempt runs
/// the handler from the top and is answered at every step — no closure call,
/// and no wall-clock wait.
#[tokio::test]
async fn a_replayed_handler_runs_from_the_top_and_is_answered_at_once() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let wait_ref = reference("run-1", 2, 1, 2);
    engine.durable_respond({
        let wait_ref = wait_ref.clone();
        move |request, replies| match request.message.as_ref()? {
            durable_task_request::Message::Memo(memo) => Some(memo_ack(
                reference(&memo.durable_task_external_id, memo.invocation_count, 1, 1),
                true,
                Some(br#""from the first attempt""#.to_vec()),
            )),
            durable_task_request::Message::WaitFor(_) => Some(wait_for_ack(wait_ref.clone())),
            _ => replies.default_reply(request),
        }
    });

    let calls = Arc::new(AtomicUsize::new(0));
    let (observed, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> = {
        let calls = Arc::clone(&calls);
        TaskBuilder::new("replayed").durable_handler(move |ctx, _input| {
            let calls = Arc::clone(&calls);
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::Started(ctx.invocation_count().to_string()));
                let note: String = ctx
                    .memo("note", || async {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok("recomputed".to_string())
                    })
                    .await?;
                let _ = observed.send(Seen::Matched(vec![("note".to_string(), note)]));
                ctx.sleep_for(Duration::from_secs(30)).await?;
                let _ = observed.send(Seen::Woke("run-1".to_string()));
                Ok(json!({}))
            }
        })
    };
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(2),
        ..start_action("run-1", "dev_replayed:replayed")
    });

    // The handler really does pass through every step, in order.
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Started("2".to_string()))
    );
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Matched(vec![(
            "note".to_string(),
            "from the first attempt".to_string()
        )]))
    );

    // The engine replaying a finished entry acks and completes in one breath;
    // the mock's rule may only answer once, so the completion is pushed here
    // the moment the request is seen.
    within(wait_fors_reaching(&engine, 1)).await;
    engine.complete_durable_entry(
        wait_ref,
        br#"{"CREATE":{"sleep:30000ms":[{}]}}"#.to_vec(),
        false,
    );
    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Woke("run-1".to_string()))
    );
    within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "a replayed memo is never recomputed",
    );
    assert!(complete_memos(&engine).is_empty());

    running.stop().await.expect("the worker stops cleanly");
}

/// `now` is a memo, so a replayed attempt reads the first attempt's clock,
/// and `sleep_until` a time already past sends nothing at all.
#[tokio::test]
async fn now_is_memoised_and_a_deadline_already_past_waits_for_nothing() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    // A moment in 2001, so "already past" is not a matter of timing.
    let recorded = UNIX_EPOCH + Duration::from_secs(1_000_000_000);
    let payload = serde_json::to_vec(&recorded).expect("a SystemTime serializes");
    engine.durable_respond(move |request, replies| match request.message.as_ref()? {
        durable_task_request::Message::Memo(memo) => Some(memo_ack(
            reference(&memo.durable_task_external_id, memo.invocation_count, 1, 1),
            true,
            Some(payload.clone()),
        )),
        _ => replies.default_reply(request),
    });

    let (observed, mut observations) = mpsc::unbounded_channel();
    let task: Task<Value, Value> = TaskBuilder::new("clock").durable_handler(move |ctx, _input| {
        let observed = observed.clone();
        async move {
            let now = ctx.now().await?;
            // Already past by an hour, so nothing is sent and nothing waits.
            ctx.sleep_until(now - Duration::from_secs(3600)).await?;
            let _ = observed.send(Seen::Woke(
                now.duration_since(UNIX_EPOCH)
                    .expect("after the epoch")
                    .as_secs()
                    .to_string(),
            ));
            Ok(json!({}))
        }
    });
    let running = spawn(
        client
            .worker("durable")
            .register(&task)
            .build()
            .await
            .expect("the worker registers"),
    );
    engine.wait_for_durable_streams(1).await;
    engine.push_action(start_action("run-1", "dev_clock:clock"));

    assert_eq!(
        within(observations.recv()).await,
        Some(Seen::Woke("1000000000".to_string())),
        "the clock is the one the engine had recorded, not this worker's",
    );
    within(wait_for_report(
        &engine,
        "run-1",
        StepActionEventType::StepEventTypeCompleted,
    ))
    .await;

    let memos = memos(&engine);
    assert_eq!(memos.len(), 1);
    assert_eq!(memos[0].key, b"__now__".to_vec());
    // The deadline had passed, so no wait was ever sent. The COMPLETED report
    // above is the control.
    assert!(wait_fors(&engine).is_empty());

    running.stop().await.expect("the worker stops cleanly");
}

// ---------------------------------------------------------------------------
// Durable child runs: `spawn`, `spawn_many`, and the engine-version gate.
// ---------------------------------------------------------------------------

/// Every `trigger_runs` the SDK has sent, in arrival order.
fn trigger_runs(engine: &MockEngine) -> Vec<DurableTaskTriggerRunsRequest> {
    engine
        .durable_requests()
        .into_iter()
        .filter_map(|request| match request.message {
            Some(durable_task_request::Message::TriggerRuns(trigger)) => Some(trigger),
            _ => None,
        })
        .collect()
}

/// An ordinary one-task workflow to be the child of the durable tests below.
fn child_task() -> Task<Value, Value> {
    TaskBuilder::new("child").handler(|_ctx, input: Value| async move { Ok(input) })
}

/// A durable parent's action, with the run ids the assertions pair facts by.
fn parent_action() -> AssignedAction {
    AssignedAction {
        workflow_run_id: "wf-run-1".to_string(),
        durable_task_invocation_count: Some(1),
        ..start_action("run-1", "dev_parent:parent")
    }
}

/// A durable spawn goes out as one `trigger_runs` carrying the child's wire
/// name and this run's parent fields, the child indices count up across calls,
/// and the ack's run ids come back on the handles.
#[tokio::test]
async fn a_durable_spawn_sends_one_trigger_runs_and_hands_back_the_engines_run_ids() {
    let engine = MockEngine::start().await;
    engine.durable_trigger_run_ids(["child-a", "child-b", "child-c"]);
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let child = child_task();
    let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
        let child = child.clone();
        move |ctx, _input| {
            let (child, observed) = (child.clone(), observed.clone());
            async move {
                let first = ctx
                    .spawn(&child, &json!({"n": 0}), RunOpts::default())
                    .await?;
                let rest = ctx
                    .spawn_many(
                        &child,
                        &[json!({"n": 1}), json!({"n": 2})],
                        RunOpts::default(),
                    )
                    .await?;
                let ids: Vec<String> = std::iter::once(first.run_id().to_string())
                    .chain(rest.iter().map(|handle| handle.run_id().to_string()))
                    .collect();
                let _ = observed.send(ids);
                ctx.cancelled().await;
                Ok(json!({}))
            }
        }
    });

    let worker = client
        .worker("spawner")
        .register(&parent)
        .register(&child)
        .build()
        .await
        .expect("the mock accepts the registration");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(parent_action());

    let ids = within(observations.recv())
        .await
        .expect("the handler reported");
    assert_eq!(ids, ["child-a", "child-b", "child-c"]);

    let sent = trigger_runs(&engine);
    assert_eq!(sent.len(), 2, "one request per call, not per child");
    assert_eq!(sent[0].trigger_opts.len(), 1);
    assert_eq!(
        sent[1].trigger_opts.len(),
        2,
        "spawn_many sends one request"
    );
    for request in &sent {
        assert_eq!(request.durable_task_external_id, "run-1");
        assert_eq!(request.invocation_count, 1);
    }
    let triggers: Vec<_> = sent
        .iter()
        .flat_map(|request| &request.trigger_opts)
        .collect();
    assert!(
        triggers.iter().all(|trigger| trigger.name == "dev_child"),
        "the child's wire name is namespaced and lowercased: {:?}",
        triggers
            .iter()
            .map(|trigger| &trigger.name)
            .collect::<Vec<_>>(),
    );
    assert!(triggers.iter().all(|trigger| {
        trigger.parent_id.as_deref() == Some("wf-run-1")
            && trigger.parent_task_run_external_id.as_deref() == Some("run-1")
    }));
    // One sequence across both calls, and one index per child — so a second
    // `spawn` in the same invocation gets index 1, not 0 again.
    let indices: Vec<i32> = triggers
        .iter()
        .filter_map(|trigger| trigger.child_index)
        .collect();
    assert_eq!(indices, [0, 1, 2]);
    // And each child carries its own input, in the order it was given.
    let inputs: Vec<&str> = triggers
        .iter()
        .map(|trigger| trigger.input.as_str())
        .collect();
    assert_eq!(inputs, [r#"{"n":0}"#, r#"{"n":1}"#, r#"{"n":2}"#]);

    running.stop().await.expect("the worker stops cleanly");
}

/// The result comes from the durable log entry the ack named — not from a run
/// subscription — and a failed child is an error carrying the engine's message.
#[tokio::test]
async fn a_durable_child_result_comes_from_its_log_entry() {
    let engine = MockEngine::start().await;
    engine.durable_trigger_run_ids(["child-a", "child-b"]);
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let child = child_task();
    let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
        let child = child.clone();
        move |ctx, _input| {
            let (child, observed) = (child.clone(), observed.clone());
            async move {
                let handles = ctx
                    .spawn_many(
                        &child,
                        &[json!({"n": 0}), json!({"n": 1})],
                        RunOpts::default(),
                    )
                    .await?;
                let mut handles = handles.into_iter();
                let good: Value = handles.next().expect("two handles").result().await?;
                let _ = observed.send(Ok(good));
                let bad = handles
                    .next()
                    .expect("two handles")
                    .result()
                    .await
                    .map_err(|error| error.message().to_string());
                let _ = observed.send(bad);
                ctx.cancelled().await;
                Ok(json!({}))
            }
        }
    });

    let worker = client
        .worker("spawner")
        .register(&parent)
        .register(&child)
        .build()
        .await
        .expect("the mock accepts the registration");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(parent_action());

    // The mock hands out node ids from one, so the two children are nodes 1
    // and 2 of invocation 1 — and the SDK must wait on *those*, whatever order
    // they complete in. The second is completed first, on purpose.
    engine
        .wait_until("the trigger_runs request", |engine| {
            !trigger_runs(engine).is_empty()
        })
        .await;
    engine.fail_durable_entry(reference("run-1", 1, 1, 2), "the child said no".to_string());
    engine.complete_durable_entry(
        reference("run-1", 1, 1, 1),
        br#"{"ok":true}"#.to_vec(),
        false,
    );

    let good = within(observations.recv()).await.expect("the first result");
    assert_eq!(good, Ok(json!({"ok": true})));
    let bad = within(observations.recv())
        .await
        .expect("the second result");
    let message = bad.expect_err("the failed child is an error");
    assert!(message.contains("the child said no"), "{message}");

    // Nothing was subscribed to: the log entry is the whole path.
    assert!(engine.calls_to("SubscribeToWorkflowRuns").is_empty());

    running.stop().await.expect("the worker stops cleanly");
}

/// A child that completes with no payload at all — which is how a *failed*
/// child arrives on engines below the gate — is an error rather than a panic
/// or an invented output.
#[tokio::test]
async fn a_child_that_completes_with_an_empty_payload_is_an_error() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let child = child_task();
    let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
        let child = child.clone();
        move |ctx, _input| {
            let (child, observed) = (child.clone(), observed.clone());
            async move {
                let handle = ctx.spawn(&child, &json!({}), RunOpts::default()).await?;
                let result: Result<Value, _> = handle.result().await;
                let _ = observed.send(result.map_err(|error| error.message().to_string()));
                ctx.cancelled().await;
                Ok(json!({}))
            }
        }
    });

    let worker = client
        .worker("spawner")
        .register(&parent)
        .register(&child)
        .build()
        .await
        .expect("the mock accepts the registration");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(parent_action());

    engine
        .wait_until("the trigger_runs request", |engine| {
            !trigger_runs(engine).is_empty()
        })
        .await;
    engine.complete_durable_entry(reference("run-1", 1, 1, 1), Vec::new(), false);

    let message = within(observations.recv())
        .await
        .expect("the handler reported")
        .expect_err("an empty payload is not an output");
    assert!(message.contains("empty payload"), "{message}");

    running.stop().await.expect("the worker stops cleanly");
}

/// The gate: below the measured minimum the SDK refuses without putting
/// anything on the stream, because what an older engine sends back is an ack
/// with no run id in it at all.
#[tokio::test]
async fn spawning_below_the_minimum_engine_version_is_refused_without_sending_anything() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.80.0");
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let child = child_task();
    let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
        let child = child.clone();
        move |ctx, _input| {
            let (child, observed) = (child.clone(), observed.clone());
            async move {
                let refused = ctx.spawn(&child, &json!({}), RunOpts::default()).await;
                let _ = observed.send(
                    refused
                        .err()
                        .map(|error| (error.is_retryable(), error.message().to_string())),
                );
                // The control: the stream is still usable afterwards.
                ctx.sleep_for(Duration::from_secs(5)).await?;
                Ok(json!({"still": "here"}))
            }
        }
    });

    let worker = client
        .worker("spawner")
        .register(&parent)
        .register(&child)
        .build()
        .await
        .expect("v0.80.0 is a supported engine");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(parent_action());

    let (retryable, message) = within(observations.recv())
        .await
        .expect("the handler reported")
        .expect("the spawn was refused");
    assert!(
        !retryable,
        "the same engine would refuse it again: {message}"
    );
    assert!(message.contains("v0.80.0"), "{message}");
    assert!(
        message.contains(hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION),
        "{message}",
    );

    // Nothing was put on the wire, and the durable stream still works.
    assert!(
        trigger_runs(&engine).is_empty(),
        "a refused spawn sends nothing"
    );
    let waits = within(wait_fors_reaching(&engine, 1)).await;
    assert_eq!(
        waits.len(),
        1,
        "the stream is still usable after the refusal"
    );

    running.stop().await.expect("the worker stops cleanly");
}

/// `spawn_many` with one `child_key` would ask the engine to fold every child
/// into a single run, which is never what it means.
#[tokio::test]
async fn spawn_many_refuses_a_child_key_shared_by_every_child() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let child = child_task();
    let parent = TaskBuilder::<Value, Value>::new("parent").durable_handler({
        let child = child.clone();
        move |ctx, _input| {
            let (child, observed) = (child.clone(), observed.clone());
            async move {
                let refused = ctx
                    .spawn_many(
                        &child,
                        &[json!({"n": 0}), json!({"n": 1})],
                        RunOpts::default().child_key("only-one"),
                    )
                    .await
                    .err()
                    .map(|error| (error.is_retryable(), error.message().to_string()));
                let _ = observed.send(refused);
                // The control: one child with that key is fine, and it is the
                // request that proves nothing above reached the wire.
                let handle = ctx
                    .spawn(
                        &child,
                        &json!({"n": 0}),
                        RunOpts::default().child_key("only-one"),
                    )
                    .await?;
                let _ = handle.run_id();
                ctx.cancelled().await;
                Ok(json!({}))
            }
        }
    });

    let worker = client
        .worker("spawner")
        .register(&parent)
        .register(&child)
        .build()
        .await
        .expect("the mock accepts the registration");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(parent_action());

    let (retryable, message) = within(observations.recv())
        .await
        .expect("the handler reported")
        .expect("the spawn_many was refused");
    assert!(!retryable, "{message}");
    assert!(message.contains("child_key"), "{message}");

    engine
        .wait_until("the control spawn", |engine| {
            !trigger_runs(engine).is_empty()
        })
        .await;
    let sent = trigger_runs(&engine);
    assert_eq!(sent.len(), 1, "only the control reached the wire: {sent:?}");
    assert_eq!(sent[0].trigger_opts.len(), 1);
    assert_eq!(
        sent[0].trigger_opts[0].child_key.as_deref(),
        Some("only-one"),
    );
    // The refused call claimed no child index either: the control is the first.
    assert_eq!(sent[0].trigger_opts[0].child_index, Some(0));

    running.stop().await.expect("the worker stops cleanly");
}

/// Criterion 4: a durable run that sits in a wait past its TTL is handed back
/// to the engine — and what that frees is a real slot, not just a number.
#[tokio::test]
async fn a_wait_past_its_ttl_is_evicted_the_run_is_dropped_and_the_slot_comes_back() {
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let parked = TaskBuilder::<Value, Value>::new("parked")
        // Well under the manager's one-second tick, so the first tick after
        // the wait begins already finds it due.
        .eviction_policy(EvictionPolicy::ttl(Duration::from_millis(200)))
        .durable_handler(move |ctx, _input: Value| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(("started", ctx.task_run_id().to_string()));
                // The wait ends with the run's cancellation rather than with
                // an event: the error is reported here rather than with `?`
                // so the test can read it.
                let event = ctx.wait_for_event("approve").await;
                let _ = observed.send((
                    "woke",
                    event.err().map_or_else(
                        || "an event".to_string(),
                        |error| error.message().to_string(),
                    ),
                ));
                Ok(json!({}))
            }
        });

    let worker = client
        .worker("evicting")
        // One slot, so "the slot came back" is observable: the second run
        // cannot start until the first gives it up.
        .durable_slots(1)
        .register(&parked)
        .build()
        .await
        .expect("the mock accepts the registration");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(1),
        ..start_action("run-1", "dev_parked:parked")
    });
    assert_eq!(
        within(observations.recv()).await.unwrap(),
        ("started", "run-1".to_string()),
    );

    // 1. The worker asks the engine to take the invocation back, and says
    //    what it was parked on.
    let evict = within(engine.expect_evict_invocation()).await;
    assert_eq!(evict.durable_task_external_id, "run-1");
    assert_eq!(evict.invocation_count, 1);
    let reason = evict.reason.unwrap_or_default();
    assert!(reason.contains("TTL"), "{reason}");
    assert!(
        reason.contains("approve"),
        "the reason names what it was waiting on: {reason}",
    );

    // 2. The handler really stopped: it woke out of its wait with the
    //    cancellation, not with an event.
    let (what, detail) = within(observations.recv()).await.unwrap();
    assert_eq!(what, "woke");
    assert!(detail.contains("cancelled"), "{detail}");

    // 3. The slot is free again — which the second run proves by starting.
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(1),
        ..start_action("run-2", "dev_parked:parked")
    });
    assert_eq!(
        within(observations.recv()).await.unwrap(),
        ("started", "run-2".to_string()),
    );

    // 4. …and the evicted run said nothing on its way out: it belongs to the
    //    engine now, exactly as a cancelled one does. The control is run-2,
    //    whose own report *did* arrive in the same window.
    within(wait_for_report(
        &engine,
        "run-2",
        StepActionEventType::StepEventTypeStarted,
    ))
    .await;
    assert!(
        !reported(
            &engine,
            "run-1",
            StepActionEventType::StepEventTypeCompleted
        ),
        "an evicted run reports no completion",
    );
    assert!(
        !reported(&engine, "run-1", StepActionEventType::StepEventTypeFailed),
        "an evicted run reports no failure either",
    );

    running.stop().await.expect("the worker stops cleanly");
}

/// The other half of the rule: a worker whose every durable slot is held by a
/// waiting run hands one back even though nothing is near its TTL — but only
/// after the run has waited out the floor that tells congestion from a burst.
#[tokio::test(start_paused = true)]
async fn a_full_worker_hands_back_a_waiting_run_so_the_next_one_can_start() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let parked = TaskBuilder::<Value, Value>::new("parked")
        // An hour: nothing here is ever evicted on time, so an eviction can
        // only be the capacity rule.
        .eviction_policy(
            EvictionPolicy::ttl(Duration::from_secs(3600)).allow_capacity_eviction(true),
        )
        .durable_handler(move |ctx, _input: Value| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(ctx.task_run_id().to_string());
                ctx.wait_for_event("approve").await?;
                Ok(json!({}))
            }
        });

    let worker = client
        .worker("crowded")
        .durable_slots(1)
        .register(&parked)
        .build()
        .await
        .expect("the mock accepts the registration");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(1),
        ..start_action("run-1", "dev_parked:parked")
    });
    assert_eq!(within(observations.recv()).await.unwrap(), "run-1");
    // The wait is what makes it a *waiting* run rather than a busy one.
    wait_fors_reaching(&engine, 1).await;

    // The second run has nowhere to go: one durable slot, and run-1 has it.
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(1),
        ..start_action("run-2", "dev_parked:parked")
    });

    // The floor is ten seconds, so this takes longer than `NEVER` — in
    // virtual time, which the paused clock spends in milliseconds.
    let evict = within_for(Duration::from_secs(120), engine.expect_evict_invocation()).await;
    assert_eq!(evict.durable_task_external_id, "run-1");
    let reason = evict.reason.unwrap_or_default();
    assert!(reason.contains("capacity"), "{reason}");
    assert!(reason.contains("approve"), "{reason}");
    assert_eq!(
        within_for(Duration::from_secs(120), observations.recv())
            .await
            .unwrap(),
        "run-2",
        "the run that was queued starts on the slot the eviction freed",
    );

    running.stop().await.expect("the worker stops cleanly");
}

/// The manager acts on policies and nothing else. The negative — a durable
/// task with no policy is never handed back — is measured in the same window,
/// on the same worker and the same manager, as one that is.
#[tokio::test(start_paused = true)]
async fn a_durable_task_with_no_eviction_policy_is_never_evicted() {
    let _pin = hatchet_testkit::pin_paused_clock();
    let engine = MockEngine::start().await;
    let client = client_for(&engine);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let park = |name: &str, policy: Option<EvictionPolicy>| {
        let observed = observed.clone();
        let builder = TaskBuilder::<Value, Value>::new(name);
        let builder = match policy {
            Some(policy) => builder.eviction_policy(policy),
            None => builder,
        };
        builder.durable_handler(move |ctx, _input: Value| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(ctx.task_run_id().to_string());
                ctx.wait_for_event("approve").await?;
                Ok(json!({}))
            }
        })
    };
    let impatient = park(
        "impatient",
        Some(EvictionPolicy::ttl(Duration::from_millis(200))),
    );
    let patient = park("patient", None);

    let worker = client
        .worker("mixed")
        .register(&impatient)
        .register(&patient)
        .build()
        .await
        .expect("the mock accepts the registration");
    let running = spawn(worker);
    engine.wait_for_durable_streams(1).await;
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(1),
        ..start_action("run-1", "dev_impatient:impatient")
    });
    engine.push_action(AssignedAction {
        durable_task_invocation_count: Some(1),
        ..start_action("run-2", "dev_patient:patient")
    });
    let mut started = vec![
        within(observations.recv()).await.unwrap(),
        within(observations.recv()).await.unwrap(),
    ];
    started.sort();
    assert_eq!(started, ["run-1", "run-2"]);
    // Both are parked on the engine, which is the only state either rule
    // looks at.
    wait_fors_reaching(&engine, 2).await;

    // The one with a policy goes, which dates the window: everything from
    // here on is time in which the other one could have gone too.
    let evict = within(engine.expect_evict_invocation()).await;
    assert_eq!(evict.durable_task_external_id, "run-1");
    tokio::time::sleep(Duration::from_secs(5)).await;
    let evicted: Vec<String> = engine
        .evict_invocations()
        .into_iter()
        .map(|evict| evict.durable_task_external_id)
        .collect();
    assert!(
        evicted.iter().all(|id| id == "run-1"),
        "only the run whose task declared a policy was handed back: {evicted:?}",
    );
    assert!(
        !reported(&engine, "run-2", StepActionEventType::StepEventTypeFailed),
        "and the run with no policy is still waiting, not failed",
    );

    running.stop().await.expect("the worker stops cleanly");
}

/// Criterion 5, as the plan rewrote it: this SDK's floor *is* the eviction
/// minimum, so an engine too old to evict is refused outright rather than run
/// with the policies quietly ignored — a stronger guarantee than a warning.
#[tokio::test]
async fn an_engine_below_the_sdks_floor_is_refused_rather_than_run_without_eviction() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.79.0");
    let client = client_for(&engine);
    let parked = TaskBuilder::<Value, Value>::new("parked")
        .eviction_policy(EvictionPolicy::default())
        .durable_handler(|ctx, _input: Value| async move {
            ctx.cancelled().await;
            Ok(json!({}))
        });

    let error = client
        .worker("old-engine")
        .register(&parked)
        .build()
        .await
        .expect_err("v0.79.0 is below the SDK's minimum");
    assert!(
        matches!(error, hatchet_client::Error::UnsupportedEngine { .. }),
        "{error:?}",
    );
}
