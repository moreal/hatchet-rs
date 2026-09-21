//! The round trip the rest of the suite stands on: the engine's version, a
//! standalone task that runs and answers, and a result collected after the
//! run has already finished.

use std::time::Duration;

use hatchet_client::{RunOpts, TaskBuilder, Worker};
use serde::{Deserialize, Serialize};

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
    let running = spawn(worker);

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
    let running = spawn(worker);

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

/// A worker running in the background, with the handle needed to stop it.
///
/// `Worker::run` consumes the worker, so the shutdown handle has to be taken
/// before it starts.
struct Running {
    shutdown: hatchet_client::ShutdownHandle,
    task: tokio::task::JoinHandle<hatchet_client::Result<()>>,
}

fn spawn(worker: Worker) -> Running {
    let shutdown = worker.shutdown_handle();
    Running {
        shutdown,
        task: tokio::spawn(worker.run()),
    }
}

impl Running {
    /// Asks the worker to stop and waits for it to finish the runs in flight.
    async fn stop(self) {
        self.shutdown.shutdown();
        harness::within("the worker's shutdown", self.task)
            .await
            .expect("the worker task does not panic")
            .expect("the worker shuts down cleanly");
    }
}
