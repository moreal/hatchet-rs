//! Batch tasks against the mock engine: what a batch declaration sends, which
//! engines a worker carrying one will start against, and what the worker
//! reports for every member of a batch it was assigned.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use hatchet_client::hatchet_proto::root::{
    BatchActionEvent, BatchStartPayload, StepActionEventType,
};
use hatchet_client::hatchet_proto::v1::{CreateTaskOpts, CreateWorkflowVersionRequest};
use hatchet_client::{
    BatchConfig, BatchOutput, Client, Error, Register, TaskBuilder, TaskError, TlsStrategy,
    Workflow,
};
use hatchet_testkit::MockEngine;
use serde_json::{Value, json};
use tokio::sync::mpsc;

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .unwrap()
}

/// Nothing here may hang: a regression fails the test rather than the suite.
const NEVER: Duration = Duration::from_secs(10);

/// The `batch_start_payload` an engine sends with a flushed batch.
fn start(reason: &str, expected: i32) -> BatchStartPayload {
    BatchStartPayload {
        trigger_reason: reason.to_string(),
        trigger_time: None,
        expected_size: expected,
    }
}

/// One item of a batch, as [`MockEngine::push_batch_action`] takes it.
fn item(run_id: &str, input: Value) -> (String, String, Value) {
    (run_id.to_string(), format!("{run_id}-wf"), input)
}

/// Builds a worker for `task`, starts it, and waits until it is listening.
async fn worker_for<R: Register>(
    engine: &MockEngine,
    task: &R,
) -> tokio::task::JoinHandle<hatchet_client::Result<()>> {
    let worker = client_for(engine)
        .worker("w")
        .register(task)
        .build()
        .await
        .unwrap();
    let running = tokio::spawn(worker.run());
    engine.wait_for_listeners(1).await;
    running
}

/// The batch events of one kind the worker sent, in order.
fn events_of(engine: &MockEngine, kind: StepActionEventType) -> Vec<BatchActionEvent> {
    engine
        .batch_events()
        .into_iter()
        .filter(|event| event.event_type == kind as i32)
        .collect()
}

/// Each item of one report, as `(member id, payload)`.
fn payloads(event: &BatchActionEvent) -> Vec<(String, String)> {
    event
        .items
        .iter()
        .map(|item| {
            (
                item.task_run_external_id.clone(),
                item.event_payload.clone(),
            )
        })
        .collect()
}

/// The `CreateTaskOpts` the worker sent for the one task it registered.
fn registered_task(engine: &MockEngine) -> CreateTaskOpts {
    let request = engine
        .requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")
        .pop()
        .expect("one PutWorkflow");
    request.tasks.into_iter().next().expect("one task")
}

#[tokio::test]
async fn a_batch_task_registers_its_batch_config() {
    let engine = MockEngine::start().await;
    let summarise = TaskBuilder::<Value, Value>::new("summarise").batch_handler(
        BatchConfig::max_size(10)
            .max_interval(Duration::from_secs(2))
            .group_key("input.tenant")
            .group_max_runs(3),
        |_ctx, _batch| async move { Ok(BatchOutput::new()) },
    );

    let _worker = client_for(&engine)
        .worker("w")
        .register(&summarise)
        .build()
        .await
        .unwrap();

    let batch = registered_task(&engine)
        .batch
        .expect("the task carries a batch config");
    assert_eq!(batch.batch_max_size, 10);
    assert_eq!(batch.batch_max_interval_ms, Some(2_000));
    assert_eq!(batch.batch_group_key.as_deref(), Some("input.tenant"));
    assert_eq!(batch.batch_group_max_runs, Some(3));
    // Explicitly false rather than absent: the flag and the handler's return
    // type are one decision, so the wire says which one was made.
    assert_eq!(batch.broadcast_output, Some(false));
}

#[tokio::test]
async fn a_broadcast_batch_task_says_so_on_the_wire() {
    let engine = MockEngine::start().await;
    let notify = TaskBuilder::<Value, Value>::new("notify")
        .batch_broadcast_handler(BatchConfig::max_size(4), |_ctx, _batch| async move {
            Ok(json!({"sent": true}))
        });

    let _worker = client_for(&engine)
        .worker("w")
        .register(&notify)
        .build()
        .await
        .unwrap();

    let batch = registered_task(&engine).batch.expect("a batch config");
    assert_eq!(batch.batch_max_size, 4);
    assert_eq!(batch.batch_max_interval_ms, None);
    assert_eq!(batch.batch_group_key, None);
    assert_eq!(batch.batch_group_max_runs, None);
    assert_eq!(batch.broadcast_output, Some(true));
}

#[tokio::test]
async fn a_batch_task_is_an_ordinary_task_in_every_other_way() {
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<Value, Value>::new("t")
        .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
            Ok(BatchOutput::new())
        });

    let _worker = client_for(&engine)
        .worker("w")
        .register(&task)
        .build()
        .await
        .unwrap();

    // One `default` slot, exactly as an ordinary task asks for: a batch is one
    // unit of work for the worker, however many runs it answers for
    // (`sdks/python/hatchet_sdk/runnables/task.py:175-185`).
    let opts = registered_task(&engine);
    assert_eq!(opts.slot_requests.len(), 1);
    assert_eq!(opts.slot_requests.get("default"), Some(&1));
    assert!(!opts.is_durable);
    assert_eq!(opts.retries, 0);
    assert_eq!(opts.action, "dev_t:t");
}

#[tokio::test]
async fn a_batch_task_is_refused_on_an_engine_that_cannot_batch() {
    let engine = MockEngine::start().await;
    // The highest version measured taking the registration and then never
    // batching anything.
    engine.set_version("v0.97.0");
    let task = TaskBuilder::<Value, Value>::new("t")
        .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
            Ok(BatchOutput::new())
        });

    let error = client_for(&engine)
        .worker("w")
        .register(&task)
        .build()
        .await
        .unwrap_err();

    assert!(
        matches!(error, Error::UnsupportedFeature { ref feature, .. } if feature == "batch tasks"),
        "{error:?}"
    );
    assert!(error.to_string().contains("v0.97.0"), "{error}");
    assert!(error.to_string().contains("v0.98.0"), "{error}");
    // Nothing was registered: a worker whose task can never be assigned must
    // not exist as far as the engine is concerned.
    assert!(engine.calls_to("PutWorkflow").is_empty());
    assert!(engine.calls_to("Register").is_empty());
}

#[tokio::test]
async fn a_batch_task_registers_on_the_oldest_engine_that_batches() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.98.0");
    let task = TaskBuilder::<Value, Value>::new("t")
        .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
            Ok(BatchOutput::new())
        });

    let _worker = client_for(&engine)
        .worker("w")
        .register(&task)
        .build()
        .await
        .unwrap();

    assert_eq!(engine.calls_to("PutWorkflow").len(), 1);
}

/// A worker with no batch task is not held to the batch floor: the gate is per
/// declaration, not per worker.
#[tokio::test]
async fn an_ordinary_task_still_registers_on_an_engine_that_cannot_batch() {
    let engine = MockEngine::start().await;
    engine.set_version("v0.97.0");
    let task =
        TaskBuilder::<Value, Value>::new("t").handler(|_ctx, input| async move { Ok(input) });

    let _worker = client_for(&engine)
        .worker("w")
        .register(&task)
        .build()
        .await
        .unwrap();

    assert_eq!(engine.calls_to("PutWorkflow").len(), 1);
}

#[tokio::test]
async fn an_invalid_batch_config_is_refused_before_the_engine_is_asked() {
    let engine = MockEngine::start().await;
    for (what, config) in [
        ("zero max size", BatchConfig::max_size(0)),
        (
            "zero interval",
            BatchConfig::max_size(2).max_interval(Duration::ZERO),
        ),
        (
            "sub-millisecond interval",
            BatchConfig::max_size(2).max_interval(Duration::from_micros(500)),
        ),
        (
            "zero group max runs",
            BatchConfig::max_size(2).group_max_runs(0),
        ),
        ("blank group key", BatchConfig::max_size(2).group_key("  ")),
    ] {
        let task = TaskBuilder::<Value, Value>::new("t")
            .batch_handler(config, |_ctx, _batch| async move { Ok(BatchOutput::new()) });
        let error = client_for(&engine)
            .worker("w")
            .register(&task)
            .build()
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::InvalidDeclaration(_)),
            "{what}: {error:?}"
        );
    }
    assert!(engine.calls_to("PutWorkflow").is_empty());
}

#[tokio::test]
async fn a_batch_task_with_retries_is_refused_rather_than_silently_forced_to_zero() {
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<Value, Value>::new("t")
        .retries(3)
        .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
            Ok(BatchOutput::new())
        });

    let error = client_for(&engine)
        .worker("w")
        .register(&task)
        .build()
        .await
        .unwrap_err();

    assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
    assert!(error.to_string().contains("retries"), "{error}");
    assert!(engine.calls_to("PutWorkflow").is_empty());
}

#[tokio::test]
async fn a_batch_task_cannot_be_a_hook() {
    for label in ["on_failure", "on_success"] {
        let engine = MockEngine::start().await;
        let ordinary = TaskBuilder::<Value, Value>::new("work")
            .handler(|_ctx, input| async move { Ok(input) });
        let hook = TaskBuilder::<Value, Value>::new("cleanup")
            .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
                Ok(BatchOutput::new())
            });
        let workflow = Workflow::new("pipeline").task(&ordinary);
        let workflow = if label == "on_failure" {
            workflow.on_failure(&hook)
        } else {
            workflow.on_success(&hook)
        };

        let error = client_for(&engine)
            .worker("w")
            .register(&workflow)
            .build()
            .await
            .unwrap_err();

        assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
        assert!(error.to_string().contains(label), "{error}");
    }
}

#[tokio::test]
async fn a_batch_task_can_be_one_task_of_a_workflow() {
    let engine = MockEngine::start().await;
    let first =
        TaskBuilder::<Value, Value>::new("first").handler(|_ctx, input| async move { Ok(input) });
    let batched = TaskBuilder::<Value, Value>::new("batched")
        .batch_handler(BatchConfig::max_size(2), |_ctx, _batch| async move {
            Ok(BatchOutput::new())
        });
    let workflow = Workflow::new("pipeline").task(&first).task(&batched);

    let _worker = client_for(&engine)
        .worker("w")
        .register(&workflow)
        .build()
        .await
        .unwrap();

    let request = engine
        .requests_to::<CreateWorkflowVersionRequest>("PutWorkflow")
        .pop()
        .expect("one PutWorkflow");
    let task = |name: &str| {
        request
            .tasks
            .iter()
            .find(|task| task.readable_id == name)
            .unwrap_or_else(|| panic!("no task `{name}`"))
            .clone()
    };
    assert!(task("batched").batch.is_some());
    assert!(
        task("first").batch.is_none(),
        "only the batch task carries the field"
    );
}

/// What one call of a batch handler saw.
#[derive(Debug)]
struct Seen {
    ids: Vec<String>,
    inputs: Vec<Value>,
    workflow_run_ids: Vec<String>,
    batch_id: Option<String>,
    batch_key: Option<String>,
    trigger_reason: Option<String>,
    expected_size: Option<i32>,
    batch_size: Option<i32>,
    batch_index: Option<i32>,
}

/// Criterion 2: one `START_BATCH` is one call of the handler, with every
/// buffered item and everything the engine said about the batch.
#[tokio::test]
async fn a_batch_action_calls_the_handler_once_with_every_item() {
    let engine = MockEngine::start().await;
    let (tx, mut seen) = mpsc::unbounded_channel::<Seen>();
    let calls = Arc::new(AtomicUsize::new(0));
    let summarise = {
        let calls = Arc::clone(&calls);
        TaskBuilder::<Value, Value>::new("summarise").batch_handler(
            BatchConfig::max_size(3),
            move |_ctx, batch| {
                let (tx, calls) = (tx.clone(), Arc::clone(&calls));
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tx.send(Seen {
                        ids: batch.ids().cloned().collect(),
                        inputs: batch.iter().map(|(_, input)| input.clone()).collect(),
                        workflow_run_ids: batch
                            .items()
                            .map(|(_, item)| item.workflow_run_id().to_string())
                            .collect(),
                        batch_id: batch.batch_id().map(str::to_string),
                        batch_key: batch.batch_key().map(str::to_string),
                        trigger_reason: batch.trigger_reason().map(str::to_string),
                        expected_size: batch.expected_size(),
                        batch_size: batch.batch_size(),
                        batch_index: batch.batch_index(),
                    })
                    .unwrap();
                    Ok(batch
                        .iter()
                        .map(|(id, input)| (id.clone(), input.clone()))
                        .collect())
                }
            },
        )
    };
    let running = worker_for(&engine, &summarise).await;

    let batch_id = engine.push_batch_action(
        "dev_summarise:summarise",
        [
            item("run-a", json!({"n": 1})),
            item("run-b", json!({"n": 2})),
            item("run-c", json!({"n": 3})),
        ],
        start("batch size threshold 3 reached", 3),
        Some("acme"),
    );

    let seen = tokio::time::timeout(NEVER, seen.recv())
        .await
        .expect("the handler ran")
        .expect("the handler reported what it saw");

    assert_eq!(seen.ids, vec!["run-a", "run-b", "run-c"]);
    assert_eq!(
        seen.inputs,
        vec![json!({"n": 1}), json!({"n": 2}), json!({"n": 3})],
    );
    assert_eq!(
        seen.workflow_run_ids,
        vec!["run-a-wf", "run-b-wf", "run-c-wf"],
    );
    assert_eq!(seen.batch_id.as_deref(), Some(batch_id.as_str()));
    assert_eq!(seen.batch_key.as_deref(), Some("acme"));
    assert_eq!(
        seen.trigger_reason.as_deref(),
        Some("batch size threshold 3 reached"),
    );
    assert_eq!(seen.expected_size, Some(3));
    // Never sent by any engine that batches; `expected_size` and `len` are
    // what a handler reads instead.
    assert_eq!(seen.batch_size, None);
    assert_eq!(seen.batch_index, None);

    // STARTED names every member, and goes out before anything else.
    engine.wait_for_calls("SendBatchActionEvent", 2).await;
    assert_eq!(engine.batch_events().len(), 2, "exactly two reports");
    let events = engine.batch_events();
    assert_eq!(
        events[0].event_type,
        StepActionEventType::StepEventTypeStarted as i32,
    );
    assert_eq!(
        events[0]
            .items
            .iter()
            .map(|item| item.task_run_external_id.as_str())
            .collect::<Vec<_>>(),
        vec!["run-a", "run-b", "run-c"],
    );
    assert!(
        events[0]
            .items
            .iter()
            .all(|item| item.event_payload.is_empty())
    );
    assert_eq!(events[0].batch_id.as_deref(), Some(batch_id.as_str()));
    // "Called once", read after a second observable thing happened rather than
    // after a sleep.
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    drop(running);
}

/// Criterion 3: every member succeeding is one STARTED and one COMPLETED, each
/// member carrying its own output.
#[tokio::test]
async fn every_item_completing_is_one_started_and_one_completed() {
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
        BatchConfig::max_size(2),
        |_ctx, batch| async move {
            Ok(batch
                .iter()
                .map(|(id, input)| (id.clone(), json!({"echo": input})))
                .collect())
        },
    );
    let running = worker_for(&engine, &task).await;

    let batch_id = engine.push_batch_action(
        "dev_t:t",
        [item("run-a", json!(1)), item("run-b", json!(2))],
        start("batch size threshold 2 reached", 2),
        None,
    );

    engine.wait_for_calls("SendBatchActionEvent", 2).await;
    assert_eq!(engine.batch_events().len(), 2, "exactly two reports");
    let started = events_of(&engine, StepActionEventType::StepEventTypeStarted);
    let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
    assert_eq!(started.len(), 1, "STARTED is sent once for the whole batch");
    assert_eq!(completed.len(), 1);
    assert!(events_of(&engine, StepActionEventType::StepEventTypeFailed).is_empty());
    assert_eq!(
        payloads(&completed[0]),
        vec![
            ("run-a".to_string(), r#"{"echo":1}"#.to_string()),
            ("run-b".to_string(), r#"{"echo":2}"#.to_string()),
        ],
    );
    assert_eq!(completed[0].batch_id.as_deref(), Some(batch_id.as_str()));
    assert_eq!(completed[0].action_id, "dev_t:t");
    // Empty on the assignment, and copied rather than invented.
    assert_eq!(completed[0].job_id, "");
    // The per-item retry count is the engine's to decide.
    assert!(
        completed[0]
            .items
            .iter()
            .all(|item| item.retry_count.is_none())
    );
    assert!(
        completed[0]
            .items
            .iter()
            .all(|item| item.should_not_retry.is_none())
    );

    drop(running);
}

/// Criterion 4: a batch whose members disagree is two reports, because one
/// `event_type` covers a whole event.
#[tokio::test]
async fn a_mixed_batch_is_reported_as_one_completed_group_and_one_failed_group() {
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
        BatchConfig::max_size(3),
        |_ctx, _batch| async move {
            Ok(BatchOutput::new()
                .ok("run-a", json!("fine"))
                .fail("run-b", TaskError::non_retryable("no such account"))
                .fail("run-c", TaskError::new("try again")))
        },
    );
    let running = worker_for(&engine, &task).await;

    engine.push_batch_action(
        "dev_t:t",
        [
            item("run-a", json!(1)),
            item("run-b", json!(2)),
            item("run-c", json!(3)),
        ],
        start("batch size threshold 3 reached", 3),
        None,
    );

    engine.wait_for_calls("SendBatchActionEvent", 3).await;
    // STARTED, then the members that worked, then the ones that did not: if the
    // last report never goes through, the finished work is still recorded.
    assert_eq!(
        engine
            .batch_events()
            .iter()
            .map(|event| event.event_type)
            .collect::<Vec<_>>(),
        vec![
            StepActionEventType::StepEventTypeStarted as i32,
            StepActionEventType::StepEventTypeCompleted as i32,
            StepActionEventType::StepEventTypeFailed as i32,
        ],
    );
    let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
    let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
    assert_eq!(completed.len(), 1);
    assert_eq!(
        payloads(&completed[0]),
        vec![("run-a".to_string(), "\"fine\"".to_string())],
    );
    assert_eq!(failed.len(), 1);
    // Failure messages are JSON strings, exactly as an ordinary run's are.
    assert_eq!(
        payloads(&failed[0]),
        vec![
            ("run-b".to_string(), "\"no such account\"".to_string()),
            ("run-c".to_string(), "\"try again\"".to_string()),
        ],
    );
    // Whether to retry is per member, not per batch.
    assert_eq!(failed[0].items[0].should_not_retry, Some(true));
    assert_eq!(failed[0].items[1].should_not_retry, None);

    drop(running);
}

/// Criterion 5: a member the handler forgot is failed rather than left
/// waiting — the engine never re-assigns it, so silence would hang it.
#[tokio::test]
async fn an_item_the_handler_forgot_is_failed_rather_than_left_waiting() {
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
        BatchConfig::max_size(2),
        // Answers for one member and silently drops the other.
        |_ctx, _batch| async move { Ok(BatchOutput::new().ok("run-a", json!("fine"))) },
    );
    let running = worker_for(&engine, &task).await;

    engine.push_batch_action(
        "dev_t:t",
        [item("run-a", json!(1)), item("run-b", json!(2))],
        start("batch size threshold 2 reached", 2),
        None,
    );

    engine.wait_for_calls("SendBatchActionEvent", 3).await;
    // The answered member keeps its answer — the point of not failing the
    // whole batch — and the forgotten one is failed with a reason that names
    // what went wrong.
    let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
    assert_eq!(
        payloads(&completed[0]),
        vec![("run-a".to_string(), "\"fine\"".to_string())],
    );
    let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
    assert_eq!(failed[0].items.len(), 1);
    assert_eq!(failed[0].items[0].task_run_external_id, "run-b");
    assert!(
        failed[0].items[0].event_payload.contains("no output"),
        "{:?}",
        failed[0].items[0],
    );
    assert!(
        failed[0].items[0].event_payload.contains("`t`"),
        "the message names the task: {:?}",
        failed[0].items[0],
    );
    assert_eq!(failed[0].items[0].should_not_retry, Some(true));

    drop(running);
}

/// Criterion 6: a broadcast handler's one answer reaches every member.
#[tokio::test]
async fn a_broadcast_handler_answers_every_member_with_the_same_payload() {
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<Value, Value>::new("t")
        .batch_broadcast_handler(BatchConfig::max_size(3), |_ctx, batch| async move {
            Ok(json!({"for": batch.len()}))
        });
    let running = worker_for(&engine, &task).await;

    engine.push_batch_action(
        "dev_t:t",
        [
            item("run-a", json!(1)),
            item("run-b", json!(2)),
            item("run-c", json!(3)),
        ],
        start("batch max interval 5s elapsed", 3),
        None,
    );

    engine.wait_for_calls("SendBatchActionEvent", 2).await;
    assert_eq!(engine.batch_events().len(), 2, "exactly two reports");
    let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
    assert_eq!(completed.len(), 1);
    assert_eq!(
        payloads(&completed[0]),
        vec![
            ("run-a".to_string(), r#"{"for":3}"#.to_string()),
            ("run-b".to_string(), r#"{"for":3}"#.to_string()),
            ("run-c".to_string(), r#"{"for":3}"#.to_string()),
        ],
    );
    assert!(events_of(&engine, StepActionEventType::StepEventTypeFailed).is_empty());

    drop(running);
}

/// A handler that gives up on the whole batch, or blows up, still owes every
/// member an answer.
#[tokio::test]
async fn a_handler_that_fails_or_panics_fails_every_member() {
    for (what, task) in [
        (
            "returns an error",
            TaskBuilder::<Value, Value>::new("t").batch_handler(
                BatchConfig::max_size(2),
                |_ctx, _batch| async move {
                    Err::<BatchOutput<Value>, _>(TaskError::non_retryable("the model is down"))
                },
            ),
        ),
        (
            "panics",
            TaskBuilder::<Value, Value>::new("t").batch_handler(
                BatchConfig::max_size(2),
                |_ctx, _batch| async move {
                    panic!("boom");
                },
            ),
        ),
    ] {
        let engine = MockEngine::start().await;
        let running = worker_for(&engine, &task).await;

        engine.push_batch_action(
            "dev_t:t",
            [item("run-a", json!(1)), item("run-b", json!(2))],
            start("batch size threshold 2 reached", 2),
            None,
        );

        engine.wait_for_calls("SendBatchActionEvent", 2).await;
        assert_eq!(engine.batch_events().len(), 2, "exactly two reports");
        let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
        assert_eq!(failed.len(), 1, "{what}");
        assert_eq!(failed[0].items.len(), 2, "{what}");
        assert_eq!(
            failed[0]
                .items
                .iter()
                .map(|item| item.task_run_external_id.as_str())
                .collect::<Vec<_>>(),
            vec!["run-a", "run-b"],
            "{what}",
        );
        assert!(
            events_of(&engine, StepActionEventType::StepEventTypeCompleted).is_empty(),
            "{what}",
        );
        let message = failed[0].items[0].event_payload.clone();
        if what == "panics" {
            assert!(message.contains("boom"), "{what}: {message}");
            assert_eq!(
                failed[0].items[0].should_not_retry, None,
                "a panic might not repeat, so it stays retryable",
            );
        } else {
            assert!(message.contains("the model is down"), "{what}: {message}");
            assert_eq!(failed[0].items[0].should_not_retry, Some(true), "{what}");
        }

        drop(running);
    }
}

/// An input that does not match the handler's type is one member's problem:
/// the rest of the batch is answered as usual.
#[tokio::test]
async fn one_undecodable_input_fails_alone() {
    let engine = MockEngine::start().await;
    let task = TaskBuilder::<u32, u32>::new("t")
        .batch_handler(BatchConfig::max_size(2), |_ctx, batch| async move {
            Ok(batch.iter().map(|(id, n)| (id.clone(), n + 1)).collect())
        });
    let running = worker_for(&engine, &task).await;

    engine.push_batch_action(
        "dev_t:t",
        [
            item("run-a", json!(1)),
            item("run-b", json!("not a number")),
        ],
        start("batch size threshold 2 reached", 2),
        None,
    );

    engine.wait_for_calls("SendBatchActionEvent", 3).await;
    let completed = events_of(&engine, StepActionEventType::StepEventTypeCompleted);
    assert_eq!(
        payloads(&completed[0]),
        vec![("run-a".to_string(), "2".to_string())],
    );
    let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
    assert_eq!(failed[0].items.len(), 1);
    assert_eq!(failed[0].items[0].task_run_external_id, "run-b");
    assert!(
        failed[0].items[0].event_payload.contains("input type"),
        "{:?}",
        failed[0].items[0],
    );
    assert_eq!(failed[0].items[0].should_not_retry, Some(true));

    drop(running);
}

/// A payload whose items cannot be read at all names its members all the same,
/// and they all fail — without the handler ever being called, since there is
/// nothing to call it with.
#[tokio::test]
async fn a_batch_payload_that_cannot_be_read_fails_every_member_without_calling_the_handler() {
    let engine = MockEngine::start().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let task = {
        let calls = Arc::clone(&calls);
        TaskBuilder::<Value, Value>::new("t").batch_handler(
            BatchConfig::max_size(2),
            move |_ctx, _batch| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(BatchOutput::new())
                }
            },
        )
    };
    let running = worker_for(&engine, &task).await;

    // An object keyed by task run id, as a batch payload is, whose values are
    // nothing this SDK can read as items.
    let mut action = hatchet_testkit::batch_action(
        "dev_t:t",
        [item("run-a", json!(1)), item("run-b", json!(2))],
        start("batch size threshold 2 reached", 2),
        None,
    );
    action.action_payload = json!({"run-a": 7, "run-b": "?"}).to_string();
    engine.push_action(action);

    engine.wait_for_calls("SendBatchActionEvent", 2).await;
    assert_eq!(engine.batch_events().len(), 2, "exactly two reports");
    let failed = events_of(&engine, StepActionEventType::StepEventTypeFailed);
    assert_eq!(failed.len(), 1);
    assert_eq!(
        failed[0]
            .items
            .iter()
            .map(|item| item.task_run_external_id.as_str())
            .collect::<Vec<_>>(),
        vec!["run-a", "run-b"],
    );
    assert!(
        failed[0].items[0]
            .event_payload
            .contains("JSON object of items"),
        "{:?}",
        failed[0].items[0],
    );
    assert!(
        failed[0]
            .items
            .iter()
            .all(|item| item.should_not_retry == Some(true)),
        "a payload this worker cannot read will not read on a retry either",
    );
    assert!(events_of(&engine, StepActionEventType::StepEventTypeCompleted).is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the handler was called");

    drop(running);
}

/// A batch that is cancelled belongs to the engine: nothing terminal is
/// reported for any member. The control is the STARTED that *was* sent.
#[tokio::test]
async fn a_cancelled_batch_reports_no_outcome() {
    let engine = MockEngine::start().await;
    let (tx, mut entered) = mpsc::unbounded_channel::<()>();
    let task = TaskBuilder::<Value, Value>::new("t").batch_handler(
        BatchConfig::max_size(2),
        move |ctx, _batch| {
            let tx = tx.clone();
            async move {
                tx.send(()).unwrap();
                ctx.cancelled().await;
                Ok(BatchOutput::new().ok("run-a", json!("too late")))
            }
        },
    );
    let worker = client_for(&engine)
        .worker("w")
        // Long enough that the handler is certainly in its wait, short enough
        // that the test does not sit through a production grace period.
        .shutdown_grace(Duration::from_millis(50))
        .register(&task)
        .build()
        .await
        .unwrap();
    let shutdown = worker.shutdown_handle();
    let running = tokio::spawn(worker.run());
    engine.wait_for_listeners(1).await;

    engine.push_batch_action(
        "dev_t:t",
        [item("run-a", json!(1))],
        start("batch size threshold 1 reached", 1),
        None,
    );
    tokio::time::timeout(NEVER, entered.recv())
        .await
        .expect("the handler started")
        .unwrap();

    shutdown.shutdown();
    tokio::time::timeout(NEVER, running)
        .await
        .expect("the worker stopped")
        .unwrap()
        .unwrap();

    let events = engine.batch_events();
    assert_eq!(events.len(), 1, "only STARTED: {events:?}");
    assert_eq!(
        events[0].event_type,
        StepActionEventType::StepEventTypeStarted as i32,
    );
}
