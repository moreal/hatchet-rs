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
    DurableTaskResponse, DurableTaskWaitForRequest, durable_task_request, durable_task_response,
};
use hatchet_client::{Client, Condition, ShutdownHandle, Task, TaskBuilder, TlsStrategy, any_of};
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
    tokio::time::timeout(NEVER, future)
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
