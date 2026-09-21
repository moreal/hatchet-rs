//! How the engine decides where and when a run happens, and what it does to
//! one already under way: cancellation (criterion 5), worker labels
//! (criterion 6), concurrency keys (criterion 7) and timeout extension
//! (criterion 8).

use std::time::{Duration, Instant};

use hatchet_client::{
    Client, Concurrency, ConcurrencyLimitStrategy, Context, DesiredLabel, Error, RunOpts,
    TaskBuilder, TaskError, Workflow,
    hatchet_proto::v1::{CancelTasksRequest, admin_service_client::AdminServiceClient},
    tonic::{Request, transport::Channel},
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Waiting {
    label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Waited {
    cancelled: bool,
}

/// How long the waiting handler sits there if nobody cancels it. Long enough
/// that reaching the end on its own is a real failure rather than a slow
/// engine, short enough that such a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(40);

/// Criterion 5: `v1.AdminService/CancelTasks` on a running task reaches that
/// task's handler as [`Context::cancelled`].
///
/// Two things this test is careful about:
///
/// - the id cancelled is the **task run's** external id, the one
///   [`Context::task_run_id`] reports — `CancelTasksRequest.external_ids` is
///   a list of task ids, not workflow run ids. The workflow here has two
///   tasks for exactly that reason: on a single-task run the engine gives the
///   task run the same external id as the workflow run, so such a run could
///   not tell the two apart.
/// - the run is started with `run_no_wait` and never waited on: a cancelled
///   run is not guaranteed to produce the FINISHED event `result()` waits
///   for, so waiting could only ever cost the test its time limit.
///
/// The SDK has no public cancellation API — out of scope for the MVP — so the
/// call goes out over the generated client, with the token the client is
/// configured with as its bearer credentials.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_cancelled_run_signals_its_handler() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("cancellation");
    let client = engine.client(&namespace);

    let (started, mut starts) = mpsc::unbounded_channel();
    let (observed, mut observations) = mpsc::unbounded_channel();
    let lead = TaskBuilder::<Waiting, Waited>::new("lead")
        .handler(|_ctx, _input: Waiting| async move { Ok(Waited { cancelled: false }) });
    let hold = TaskBuilder::<Waiting, Waited>::new("hold")
        // Comfortably longer than the handler's own patience, so what ends
        // this run is the cancellation and not the engine's timeout.
        .execution_timeout(Duration::from_secs(120))
        .handler(move |ctx: Context, _input: Waiting| {
            let started = started.clone();
            let observed = observed.clone();
            async move {
                let _ = started.send(ctx.task_run_id().to_string());
                tokio::select! {
                    () = ctx.cancelled() => {
                        let _ = observed.send(());
                        Err(TaskError::non_retryable("asked to stop"))
                    }
                    () = tokio::time::sleep(PATIENCE) => Ok(Waited { cancelled: false }),
                }
            }
        })
        .parent(&lead);
    let workflow = Workflow::new("cancellable").task(lead).task(hold);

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

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(
            &client,
            &Waiting {
                label: "waiting to be cancelled".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");
    assert!(!handle.id().is_empty(), "a run id comes back");

    let task_run_id = harness::within("the waiting handler starting", starts.recv())
        .await
        .expect("the handler reports before the channel closes");
    assert_ne!(
        task_run_id,
        handle.id(),
        "a task after the first has an external id of its own"
    );

    let cancelled = harness::within(
        "cancelling the task run",
        cancel_tasks(engine, &client, &task_run_id),
    )
    .await
    .expect("CancelTasks succeeds");
    assert_eq!(
        cancelled,
        vec![task_run_id.clone()],
        "the engine answers with the task it cancelled"
    );

    harness::within("the handler noticing the cancellation", observations.recv())
        .await
        .expect("the handler observes ctx.cancelled() before the channel closes");

    running.stop().await;
}

/// Cancels one task run over `v1.AdminService/CancelTasks` and hands back the
/// ids the engine said it cancelled.
///
/// Built from the SDK's own re-exports of `tonic` and `hatchet-proto`: a
/// separately versioned `tonic` would be a different `Channel` type.
async fn cancel_tasks(
    engine: &harness::Engine,
    client: &Client,
    task_run_id: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    let channel = Channel::from_shared(format!("http://{}", engine.grpc_host_port()))?
        .connect()
        .await?;
    let mut admin = AdminServiceClient::new(channel);
    let mut request = Request::new(CancelTasksRequest {
        external_ids: vec![task_run_id.to_string()],
        filter: None,
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", client.config().token()).parse()?,
    );
    Ok(admin
        .cancel_tasks(request)
        .await?
        .into_inner()
        .cancelled_tasks)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Attempt {
    attempt: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RanOn {
    worker_id: String,
}

/// How many runs criterion 6 sends through. Enough that a worker chosen at
/// random would have shown up by now: with two eligible workers the odds of
/// six runs all landing on the same one by chance are one in 32.
const LABEL_RUNS: u32 = 6;

/// Criterion 6: a task that requires a worker label only ever runs on a
/// worker that has it.
///
/// Both workers are in one namespace and register the *same* task, so they
/// listen on the same action id and the engine really does have a choice to
/// make — a second namespace would prove nothing. Both have slots to spare
/// too, so what keeps the runs away from the `macos` worker is the label and
/// not a full queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn desired_labels_route_runs_to_the_matching_worker() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("worker-labels");
    let client = engine.client(&namespace);

    let pinned = TaskBuilder::<Attempt, RanOn>::new("pinned")
        .worker_label("os", DesiredLabel::eq("linux").required())
        .handler(|ctx: Context, _input: Attempt| async move {
            Ok(RanOn {
                worker_id: ctx.worker_id().to_string(),
            })
        });

    let wanted = harness::within(
        "registering the labelled worker",
        client
            .worker(format!("linux-{namespace}"))
            .slots(4)
            .label("os", "linux")
            .register(&pinned)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let unwanted = harness::within(
        "registering the other worker",
        client
            .worker(format!("macos-{namespace}"))
            .slots(4)
            .label("os", "macos")
            .register(&pinned)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");

    let wanted_id = wanted.id().to_string();
    let unwanted_id = unwanted.id().to_string();
    assert_ne!(wanted_id, unwanted_id, "two workers, two ids");

    let wanted = harness::spawn(wanted);
    let unwanted = harness::spawn(unwanted);

    for attempt in 0..LABEL_RUNS {
        let ran = harness::within(
            "a run that wants a linux worker",
            pinned.run(&client, &Attempt { attempt }, RunOpts::default()),
        )
        .await
        .expect("the run succeeds");
        assert_eq!(
            ran.worker_id, wanted_id,
            "run {attempt} should have gone to the linux worker, not to {}",
            ran.worker_id
        );
    }

    wanted.stop().await;
    unwanted.stop().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    device: String,
    tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Handled {
    tag: String,
}

/// When a handler started and when it finished, as the handler itself saw it.
type Interval = (String, Instant, Instant);

/// How long a concurrency-test handler occupies its group. Long enough that
/// two runs the engine started together would visibly overlap, short enough
/// that serialising them costs the suite four seconds.
const HOLD: Duration = Duration::from_secs(2);

/// A task that holds its group for [`HOLD`] and reports the interval it held
/// it for, with `concurrency` as declared.
fn holding(
    name: &str,
    concurrency: Concurrency,
    reported: mpsc::UnboundedSender<Interval>,
) -> hatchet_client::Task<Job, Handled> {
    TaskBuilder::<Job, Handled>::new(name)
        .concurrency(concurrency)
        .handler(move |_ctx, input: Job| {
            let reported = reported.clone();
            async move {
                let started = Instant::now();
                tokio::time::sleep(HOLD).await;
                let _ = reported.send((input.tag.clone(), started, Instant::now()));
                Ok(Handled { tag: input.tag })
            }
        })
}

/// Criterion 7: two runs whose concurrency key is the same never execute at
/// the same time.
///
/// The worker has four slots on purpose. On a one-slot worker the two runs
/// could not overlap whatever the engine decided, so the test would pass
/// without the concurrency key doing anything at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_concurrency_key_serialises_runs() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("concurrency-key");
    let client = engine.client(&namespace);

    let (reported, mut intervals) = mpsc::unbounded_channel();
    let serialised = holding(
        "serialised",
        Concurrency::expr("input.device")
            .max_runs(1)
            .strategy(ConcurrencyLimitStrategy::GroupRoundRobin),
        reported,
    );

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&serialised)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handles = harness::within(
        "triggering both runs",
        serialised.run_many(
            &client,
            ["first", "second"].map(|tag| {
                (
                    Job {
                        device: "pixel-7".to_string(),
                        tag: tag.to_string(),
                    },
                    RunOpts::default(),
                )
            }),
        ),
    )
    .await
    .expect("both triggers succeed");
    assert_eq!(handles.len(), 2);

    for handle in handles {
        harness::within("a serialised run", handle.result())
            .await
            .expect("the run succeeds");
    }

    let (earlier, later) = two_intervals(&mut intervals).await;
    assert!(
        earlier.2 <= later.1,
        "runs sharing a concurrency key must not overlap: {} ran {:?}..{:?}, {} ran {:?}..{:?}",
        earlier.0,
        earlier.1,
        earlier.2,
        later.0,
        later.1,
        later.2
    );

    running.stop().await;
}

/// The control for [`a_concurrency_key_serialises_runs`]: with *different*
/// keys the same declaration lets the two runs overlap, so what separated
/// them there was the key and not the engine taking its time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn different_concurrency_keys_run_side_by_side() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("concurrency-groups");
    let client = engine.client(&namespace);

    let (reported, mut intervals) = mpsc::unbounded_channel();
    let grouped = holding(
        "grouped",
        Concurrency::expr("input.device")
            .max_runs(1)
            .strategy(ConcurrencyLimitStrategy::GroupRoundRobin),
        reported,
    );

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&grouped)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handles = harness::within(
        "triggering both runs",
        grouped.run_many(
            &client,
            ["pixel-7", "nexus-5"].map(|device| {
                (
                    Job {
                        device: device.to_string(),
                        tag: device.to_string(),
                    },
                    RunOpts::default(),
                )
            }),
        ),
    )
    .await
    .expect("both triggers succeed");

    for handle in handles {
        harness::within("a grouped run", handle.result())
            .await
            .expect("the run succeeds");
    }

    let (earlier, later) = two_intervals(&mut intervals).await;
    assert!(
        later.1 < earlier.2,
        "runs in different groups should overlap: {} ran {:?}..{:?}, {} ran {:?}..{:?}",
        earlier.0,
        earlier.1,
        earlier.2,
        later.0,
        later.1,
        later.2
    );

    running.stop().await;
}

/// The two intervals the handlers reported, earlier start first.
async fn two_intervals(intervals: &mut mpsc::UnboundedReceiver<Interval>) -> (Interval, Interval) {
    let one = harness::within("the first handler's interval", intervals.recv())
        .await
        .expect("a handler reports before the channel closes");
    let two = harness::within("the second handler's interval", intervals.recv())
        .await
        .expect("a handler reports before the channel closes");
    if one.1 <= two.1 {
        (one, two)
    } else {
        (two, one)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Slow {
    label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Finished {
    label: String,
}

/// The timeout the long-running tasks below declare.
const SHORT_TIMEOUT: Duration = Duration::from_secs(15);
/// How long the handler works before asking for more time.
const BEFORE_REFRESH: Duration = Duration::from_secs(8);
/// And after — so the run takes 20s in all, five seconds past its timeout.
const AFTER_REFRESH: Duration = Duration::from_secs(12);
/// What [`Context::refresh_timeout`] asks for.
const EXTENSION: Duration = Duration::from_secs(30);
/// How long a timeout test waits. The engine enforces timeouts with a
/// periodic sweep rather than a timer per run, so every number here is
/// generous on purpose.
const TIMEOUT_LIMIT: Duration = Duration::from_secs(90);

/// Criterion 8: a handler that asks for more time gets it, and a run that
/// would have been timed out finishes instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn refresh_timeout_extends_a_long_run() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("refresh-timeout");
    let client = engine.client(&namespace);

    let patient = TaskBuilder::<Slow, Finished>::new("patient")
        .execution_timeout(SHORT_TIMEOUT)
        .handler(|ctx: Context, input: Slow| async move {
            tokio::time::sleep(BEFORE_REFRESH).await;
            ctx.refresh_timeout(EXTENSION)
                .await
                .map_err(|error| TaskError::non_retryable(format!("refresh_timeout: {error}")))?;
            tokio::time::sleep(AFTER_REFRESH).await;
            Ok(Finished { label: input.label })
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&patient)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let finished = harness::within_for(
        "the extended run",
        TIMEOUT_LIMIT,
        patient.run(
            &client,
            &Slow {
                label: "needs more time".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .unwrap_or_else(|error| {
        panic!(
            "a run of {}s with a {}s timeout and a {}s extension should succeed, but: {error:?}",
            (BEFORE_REFRESH + AFTER_REFRESH).as_secs(),
            SHORT_TIMEOUT.as_secs(),
            EXTENSION.as_secs()
        )
    });
    assert_eq!(finished.label, "needs more time");

    running.stop().await;
}

/// The control for [`refresh_timeout_extends_a_long_run`]: without the
/// extension the same shape of run is ended by the engine.
///
/// What the caller is told is the engine's to decide — whether it fills in an
/// `error` string is what decides between [`Error::RunFailed`] and
/// `Error::RunOutput` — so the assertion below was written after watching a
/// real engine, not before. It fills it in: the failure arrives as
/// `RunFailed`, under the task's declared name, carrying the engine's own
/// wording, `"Task exceeded timeout of 15s"`. The handler notices the
/// cancellation the engine sends with the timeout, so the test does not sit
/// out the rest of the sleep afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_run_that_never_asks_for_more_time_is_timed_out() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("execution-timeout");
    let client = engine.client(&namespace);

    let impatient = TaskBuilder::<Slow, Finished>::new("impatient")
        .execution_timeout(SHORT_TIMEOUT)
        .handler(|ctx: Context, input: Slow| async move {
            tokio::select! {
                () = ctx.cancelled() => Err(TaskError::non_retryable("the engine called time")),
                () = tokio::time::sleep(BEFORE_REFRESH + AFTER_REFRESH) => {
                    Ok(Finished { label: input.label })
                }
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&impatient)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let error = harness::within_for(
        "the timed-out run",
        TIMEOUT_LIMIT,
        impatient.run(
            &client,
            &Slow {
                label: "asks for nothing".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect_err("a run past its timeout does not succeed");
    match &error {
        Error::RunFailed { run_id, errors } => {
            assert!(!run_id.is_empty(), "the failure names the run");
            assert_eq!(errors.len(), 1, "one task failed: {errors:?}");
            assert_eq!(errors[0].task_name, "impatient");
            assert!(
                errors[0].message.contains("timeout"),
                "the engine says why the run ended: {:?}",
                errors[0].message
            );
        }
        other => panic!("expected Error::RunFailed, got {other:?}"),
    }

    running.stop().await;
}
