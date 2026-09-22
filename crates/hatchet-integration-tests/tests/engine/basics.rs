//! The round trip the rest of the suite stands on (criteria 1-4): the
//! engine's version, a standalone task that runs and answers, a result
//! collected after the run has already finished, a DAG whose child reads its
//! parent's output, an event that starts a run, and failures retried — or
//! not — as declared.

use std::time::Duration;

use hatchet_client::{Context, Error, PushOpts, RunOpts, TaskBuilder, TaskError, Workflow};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Greeting {
    name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Greeted {
    message: String,
    length: usize,
}

fn greet() -> hatchet_client::Task<Greeting, Greeted> {
    TaskBuilder::new("greet").handler(|_ctx, input: Greeting| async move {
        Ok(Greeted {
            length: input.name.chars().count(),
            message: format!("hello, {}", input.name),
        })
    })
}

/// The gate for every other test here: `WorkerBuilder::build` starts with
/// `check_engine_version`, so a version string this SDK cannot parse would
/// fail every worker test on that engine rather than just this one.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_engine_reports_a_supported_version() {
    let engine = harness::engine().await;
    let client = engine.client(&harness::namespace("version"));

    let reported = harness::within("GetVersion", client.engine_version())
        .await
        .expect("the engine answers GetVersion");
    assert_eq!(
        reported,
        harness::requested_version(),
        "the engine should report the image tag it was started from"
    );

    harness::within("the engine version check", client.check_engine_version())
        .await
        .expect("the reported version is parseable and supported");
}

/// Criterion 1: declare a task, let a worker pick it up, trigger it, get its
/// output back, and shut the worker down without losing the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_standalone_task_runs_and_returns_its_output() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("standalone-task");
    let client = engine.client(&namespace);
    let greet = greet();

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&greet)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let greeted = harness::within(
        "the standalone run",
        greet.run(
            &client,
            &Greeting {
                name: "hatchet-rs".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the run succeeds");

    assert_eq!(
        greeted,
        Greeted {
            message: "hello, hatchet-rs".to_string(),
            length: 10,
        }
    );

    running.stop().await;
}

/// A run that has already finished by the time anyone asks for its result
/// still yields it: the listener subscribes after the trigger, so this is
/// where a lost completion would show up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn run_no_wait_then_result_works_when_the_run_already_finished() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("finished-run");
    let client = engine.client(&namespace);
    let greet = greet();

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&greet)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        greet.run_no_wait(
            &client,
            &Greeting {
                name: "later".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");
    assert!(!handle.id().is_empty(), "a run id comes back");

    // Long enough for a task this small to be scheduled, run and reported.
    tokio::time::sleep(Duration::from_secs(3)).await;

    let greeted = harness::within("the finished run's result", handle.result())
        .await
        .expect("the result of a run that already finished");

    assert_eq!(
        greeted,
        Greeted {
            message: "hello, later".to_string(),
            length: 5,
        }
    );

    running.stop().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Order {
    id: String,
    items: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Fetched {
    id: String,
    total: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Reported {
    summary: String,
}

/// Criterion 2: two tasks in one workflow, the second declared a child of the
/// first, and the child reading what the parent produced.
///
/// The last assertion is the carry-over question about `StepRunResult`: the
/// engine reports each result under the task's *declared* name, un-namespaced
/// and with its case intact, which is what [`WorkflowResult::output`] looks
/// results up by. The lookup that fails on purpose is the only way to see the
/// names the engine actually sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_dag_child_reads_its_parent_output() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("dag-parent-output");
    let client = engine.client(&namespace);

    let fetch =
        TaskBuilder::<Order, Fetched>::new("fetch").handler(|_ctx, order: Order| async move {
            Ok(Fetched {
                total: order.items * 7,
                id: order.id,
            })
        });
    // `parent_output` is typed by the parent's declaration, so the child's
    // handler keeps a clone of it: the original is moved into the workflow.
    let parent = fetch.clone();
    let report = TaskBuilder::<Order, Reported>::new("report")
        .handler(move |ctx: Context, order: Order| {
            let parent = parent.clone();
            async move {
                let fetched: Fetched = ctx
                    .parent_output(&parent)
                    .map_err(|error| TaskError::non_retryable(error.to_string()))?;
                Ok(Reported {
                    summary: format!(
                        "{}: {} item(s) worth {}",
                        fetched.id, order.items, fetched.total
                    ),
                })
            }
        })
        .parent(&fetch);
    let workflow = Workflow::new("order-pipeline").task(&fetch).task(&report);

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
        "the DAG run",
        workflow.run(
            &client,
            &Order {
                id: "ord-42".to_string(),
                items: 3,
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the run succeeds");

    assert_eq!(
        result.output(&report).expect("the child's output"),
        Reported {
            summary: "ord-42: 3 item(s) worth 21".to_string(),
        },
        "the child saw its parent's output"
    );
    assert_eq!(
        result.output(&fetch).expect("the parent's output"),
        Fetched {
            id: "ord-42".to_string(),
            total: 21,
        }
    );

    // The message of a lookup that cannot succeed lists every name the engine
    // reported a result under — the only place those raw names are visible.
    let reported_names = result
        .output_by_name::<serde_json::Value>("no-such-task")
        .expect_err("the run has no task by that name")
        .to_string();
    assert!(
        reported_names.contains("\"fetch\"") && reported_names.contains("\"report\""),
        "the engine reports results under the declared task names, but said: {reported_names}"
    );

    running.stop().await;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct OrderCreated {
    order_id: String,
    total: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Acknowledged {
    order_id: String,
}

/// Criterion 3: an event pushed under a key a registered task listens for
/// starts a run, and the event's payload arrives as that run's input.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn an_event_triggers_its_workflow() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("event-trigger");
    let client = engine.client(&namespace);

    let (seen, mut arrivals) = mpsc::unbounded_channel();
    let acknowledge = TaskBuilder::<OrderCreated, Acknowledged>::new("acknowledge")
        .on_events(["order.created"])
        .handler(move |_ctx, input: OrderCreated| {
            let seen = seen.clone();
            async move {
                let order_id = input.order_id.clone();
                let _ = seen.send(input);
                Ok(Acknowledged { order_id })
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&acknowledge)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let pushed = OrderCreated {
        order_id: "ord-7".to_string(),
        total: 99,
    };
    let event = harness::within(
        "pushing the event",
        client
            .events()
            .push("order.created", &pushed, PushOpts::default()),
    )
    .await
    .expect("the push succeeds");

    assert!(!event.id.is_empty(), "the engine gives the event an id");
    assert_eq!(
        event.key,
        client.config().apply_namespace("order.created"),
        "the engine stores the event under the namespaced key it was pushed with"
    );

    let arrived = harness::within("the event-triggered run", arrivals.recv())
        .await
        .expect("the handler reports before the channel closes");
    assert_eq!(arrived, pushed, "the handler got the event's payload");

    running.stop().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Doomed {
    label: String,
}

/// Criterion 4: a retryable failure is retried exactly as often as the task
/// declared, the handler sees the attempt number, and the run as a whole
/// fails.
///
/// The engine schedules the retry itself, so the wait is bounded generously.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_failing_task_is_retried_as_configured() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("retries");
    let client = engine.client(&namespace);

    let (attempted, mut attempts) = mpsc::unbounded_channel();
    let doomed = TaskBuilder::<Doomed, Doomed>::new("doomed")
        .retries(1)
        .handler(move |ctx: Context, _input: Doomed| {
            let attempted = attempted.clone();
            async move {
                let _ = attempted.send(ctx.retry_count());
                Err(TaskError::new("this task never works"))
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&doomed)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let error = harness::within_for(
        "the retried run",
        RETRY_LIMIT,
        doomed.run(
            &client,
            &Doomed {
                label: "always".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect_err("a task that always fails fails its run");

    match &error {
        Error::RunFailed { run_id, errors } => {
            assert!(!run_id.is_empty(), "the failure names the run");
            assert_eq!(errors.len(), 1, "one task failed: {errors:?}");
            assert_eq!(errors[0].task_name, "doomed");
            assert!(
                errors[0].message.contains("this task never works"),
                "the handler's message reaches the caller: {:?}",
                errors[0].message
            );
        }
        other => panic!("expected Error::RunFailed, got {other:?}"),
    }

    assert_eq!(
        drain(&mut attempts).await,
        vec![0, 1],
        "retries(1) means two attempts, numbered from zero"
    );

    running.stop().await;
}

/// Criterion 4, the other half: a failure the handler marks non-retryable is
/// not retried, however many retries the task declared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_non_retryable_failure_is_not_retried() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("non-retryable");
    let client = engine.client(&namespace);

    let (attempted, mut attempts) = mpsc::unbounded_channel();
    let refused = TaskBuilder::<Doomed, Doomed>::new("refused")
        .retries(3)
        .handler(move |ctx: Context, _input: Doomed| {
            let attempted = attempted.clone();
            async move {
                let _ = attempted.send(ctx.retry_count());
                Err(TaskError::non_retryable("this input can never work"))
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&refused)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let error = harness::within_for(
        "the non-retryable run",
        RETRY_LIMIT,
        refused.run(
            &client,
            &Doomed {
                label: "never".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect_err("a non-retryable failure fails its run");
    assert!(
        matches!(&error, Error::RunFailed { errors, .. }
            if errors.len() == 1 && errors[0].message.contains("this input can never work")),
        "expected the handler's non-retryable message, got {error:?}"
    );

    assert_eq!(
        drain(&mut attempts).await,
        vec![0],
        "a non-retryable failure is not retried, whatever retries(3) said"
    );

    running.stop().await;
}

/// How long the retry tests give the engine: it decides when a retry runs,
/// and that is well past a plain run's budget.
const RETRY_LIMIT: Duration = Duration::from_secs(90);

/// Every attempt number the handler reported, in order.
///
/// Waits a little after the run is over: if the engine were to schedule an
/// attempt the task never asked for, this is where it would show up.
async fn drain(attempts: &mut mpsc::UnboundedReceiver<u32>) -> Vec<u32> {
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut seen = Vec::new();
    while let Ok(attempt) = attempts.try_recv() {
        seen.push(attempt);
    }
    seen
}

/// P3 gzip smoke test: a client that does not compress its requests still
/// registers and runs a task. `hatchet-lite` accepts uncompressed gRPC on
/// both supported versions — the header-level assertion that gzip is really
/// off (and that the response side still accepts it) lives in the mock-engine
/// tests already, since only a real transport gets in the way of reading
/// request headers back out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_client_with_gzip_turned_off_still_works() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("no-gzip");
    let client = engine
        .client_builder(&namespace)
        .gzip(false)
        .build()
        .expect("the client builds");
    let greet = greet();

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&greet)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let greeted = harness::within(
        "the standalone run",
        greet.run(
            &client,
            &Greeting {
                name: "no-gzip".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the run succeeds even without request compression");

    assert_eq!(
        greeted,
        Greeted {
            message: "hello, no-gzip".to_string(),
            length: 7,
        }
    );

    running.stop().await;
}
