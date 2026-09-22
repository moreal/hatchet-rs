//! Batch tasks against the mock engine: what a batch declaration sends, and
//! which engines a worker carrying one will start against.

use std::time::Duration;

use hatchet_client::hatchet_proto::v1::{CreateTaskOpts, CreateWorkflowVersionRequest};
use hatchet_client::{BatchConfig, BatchOutput, Client, Error, TaskBuilder, TlsStrategy, Workflow};
use hatchet_testkit::MockEngine;
use serde_json::{Value, json};

fn client_for(engine: &MockEngine) -> Client {
    Client::builder()
        .token(engine.token())
        .namespace("dev")
        .tls(TlsStrategy::None)
        .build()
        .unwrap()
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
