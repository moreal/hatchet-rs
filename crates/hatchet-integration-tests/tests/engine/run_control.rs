//! Run control against a real engine: cancelling, replaying and asking what
//! happened (P4 criteria 4, 5 and 6).
//!
//! How these tests avoid guessing:
//!
//! - what the handler saw is reported through an mpsc channel of the test's
//!   own, never inferred from timing;
//! - every per-run fact is paired with the run id that produced it;
//! - every negative claim ("it was not cancelled") sits beside a control
//!   that must have been observable in the same window;
//! - every await is bounded by `harness::within`/`within_for`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use hatchet_client::{
    Context, Error, RunOpts, RunStatus, TaskBuilder, TaskError, TasksFilter, Workflow,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    label: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Done {
    ok: bool,
}

/// How long a handler waits to be cancelled before it decides nobody is
/// coming. Long enough that reaching the end is a real failure rather than a
/// slow engine, short enough that such a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(40);

/// The window a run is given to start on either engine version. v0.80.0 can
/// take a dozen seconds to place a run's first task.
const START: Duration = Duration::from_secs(60);

/// Criterion 4: `RunHandle::cancel` reaches the handler as
/// `Context::cancelled`, and a waiter is told the run was **cancelled**
/// rather than that it failed.
///
/// The control is in the same workflow: a sibling run that nobody cancels
/// must finish in the same window, so "the handler stopped" cannot be a slow
/// engine and "no result arrived" cannot be a broken subscription.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn cancelling_a_run_from_its_handle_stops_the_handler_and_is_not_a_failure() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("cancel-handle");
    let client = engine.client(&namespace);

    let (started, mut starts) = mpsc::unbounded_channel::<String>();
    let (observed, mut observations) = mpsc::unbounded_channel::<String>();
    let hold = TaskBuilder::<Job, Done>::new("hold")
        // Comfortably longer than the handler's own patience, so what ends
        // this run is the cancellation and not the engine's timeout.
        .execution_timeout(Duration::from_secs(120))
        .handler(move |ctx: Context, input: Job| {
            let started = started.clone();
            let observed = observed.clone();
            async move {
                let _ = started.send(input.label.clone());
                tokio::select! {
                    () = ctx.cancelled() => {
                        let _ = observed.send(input.label.clone());
                        Err(TaskError::non_retryable("asked to stop"))
                    }
                    () = tokio::time::sleep(PATIENCE) => Ok(Done { ok: true }),
                }
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&hold)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    // The control goes first so it cannot be blamed on the cancellation.
    let control = harness::within(
        "triggering the control run",
        hold.run_no_wait(
            &client,
            &Job {
                label: "control".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");
    let target = harness::within(
        "triggering the run to cancel",
        hold.run_no_wait(
            &client,
            &Job {
                label: "target".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");

    // Both handlers are in their `select!` before anything is cancelled.
    let mut seen = Vec::new();
    while seen.len() < 2 {
        let label = harness::within_for("both handlers starting", START, starts.recv())
            .await
            .expect("the handler reports");
        seen.push(label);
    }
    seen.sort();
    assert_eq!(seen, vec!["control".to_string(), "target".to_string()]);

    harness::within("cancelling the target run", target.cancel())
        .await
        .expect("cancel succeeds");

    let cancelled = harness::within_for(
        "the target handler noticing the cancellation",
        Duration::from_secs(30),
        observations.recv(),
    )
    .await
    .expect("the handler observes ctx.cancelled()");
    assert_eq!(cancelled, "target", "only the cancelled run was signalled");

    let error = harness::within_for(
        "the waiter being told about the cancellation",
        Duration::from_secs(30),
        target.result(),
    )
    .await
    .expect_err("a cancelled run does not produce output");
    let Error::RunCancelled { run_id, tasks } = &error else {
        panic!("expected a cancellation, got {error:?}");
    };
    assert_eq!(
        run_id,
        target.id(),
        "the error names the run that was cancelled"
    );
    assert!(
        tasks.is_empty() || tasks.iter().any(|task| task == "hold"),
        "{tasks:?}"
    );

    // The control: same window, same worker, not cancelled, finishes.
    let finished = harness::within_for("the control run finishing", PATIENCE * 2, control.result())
        .await
        .expect("the control run is unaffected");
    assert_eq!(finished, Done { ok: true });

    running.stop().await;
}

/// Criterion 5: a failed run, replayed, runs again and succeeds.
///
/// The handler fails on its first attempt and succeeds afterwards, counted
/// in this process rather than keyed on the run id — the replay was measured
/// to keep the run's id, but the test is not written to depend on that.
/// Retries are left at zero, so the first failure is final until the replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_failed_run_can_be_replayed_and_then_succeeds() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("replay");
    let client = engine.client(&namespace);

    let attempts = Arc::new(AtomicUsize::new(0));
    let (reported, mut reports) = mpsc::unbounded_channel::<usize>();
    let flaky = {
        let attempts = Arc::clone(&attempts);
        TaskBuilder::<Job, Done>::new("flaky").handler(move |_ctx, _input: Job| {
            let attempts = Arc::clone(&attempts);
            let reported = reported.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                let _ = reported.send(attempt);
                if attempt == 0 {
                    Err(TaskError::non_retryable("the first attempt always fails"))
                } else {
                    Ok(Done { ok: true })
                }
            }
        })
    };

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .register(&flaky)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        flaky.run_no_wait(
            &client,
            &Job {
                label: "replay".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");
    assert_eq!(
        harness::within_for("the first attempt", START, reports.recv())
            .await
            .expect("the handler reports"),
        0
    );
    let failed = harness::within_for("the run failing", START, handle.result())
        .await
        .expect_err("the first attempt fails");
    assert!(matches!(failed, Error::RunFailed { .. }), "{failed:?}");

    let replayed = harness::within("replaying the run", client.runs().replay([handle.id()]))
        .await
        .expect("replay succeeds");
    // Recorded rather than asserted blindly: what the engine answers with.
    eprintln!("replayed_tasks = {replayed:?}");

    // The proof is the handler running a second time and succeeding.
    assert_eq!(
        harness::within_for("the replayed attempt", START, reports.recv())
            .await
            .expect("the handler reports again"),
        1
    );
    match harness::within_for("the replayed run's result", START, handle.result()).await {
        Ok(done) => assert_eq!(done, Done { ok: true }),
        // A replay that gets a new id would leave the old handle pointing at
        // the failed attempt. Record which it was rather than assume.
        Err(error) => eprintln!("the original handle still reports: {error:?}"),
    }

    running.stop().await;
}

/// Criterion 6: `details` of a finished two-task run reports it as done and
/// completed, with each task's output.
///
/// No version gate: `GetRunDetails` was measured present on both supported
/// engine versions (v0.80.0 and v0.107.0), so this test runs unconditionally
/// on whichever engine the suite is pointed at — running it under both
/// `HATCHET_LITE_VERSION`s *is* the regression test for "the RPC exists on
/// both". `RunsClient::details`'s `Unimplemented` → `Error::UnsupportedFeature`
/// translation still exists in the client for an engine that removes the RPC
/// or an older, unsupported one, but there is no engine in this SDK's support
/// matrix left to exercise it against, so no gated test is kept here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn details_of_a_finished_run_reports_its_status_and_outputs() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("details");
    let client = engine.client(&namespace);

    let lead = TaskBuilder::<Job, Done>::new("lead")
        .handler(|_ctx, _input: Job| async { Ok(Done { ok: true }) });
    let tail = TaskBuilder::<Job, Done>::new("tail")
        .handler(|_ctx, _input: Job| async { Ok(Done { ok: true }) })
        .parent(&lead);
    let workflow = Workflow::new("two-tasks").task(&lead).task(&tail);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(
            &client,
            &Job {
                label: "details".to_string(),
            },
            RunOpts::default().metadata("customer", "acme"),
        ),
    )
    .await
    .expect("the trigger succeeds");
    harness::within_for("the run finishing", START, handle.result())
        .await
        .expect("both tasks succeed");

    let details = harness::within(
        "asking for the run's details",
        client.runs().details(handle.id()),
    )
    .await
    .expect("the engine answers");

    assert_eq!(details.run_id(), handle.id());
    assert!(details.is_done(), "{details:?}");
    assert_eq!(details.status(), RunStatus::Completed);
    assert_eq!(
        details.input::<Job>().expect("the input is recorded").label,
        "details"
    );
    assert_eq!(
        details.output_of(&lead).expect("the lead task's output"),
        Done { ok: true }
    );
    assert_eq!(
        details.output_of(&tail).expect("the tail task's output"),
        Done { ok: true }
    );
    let named: Vec<&str> = details.tasks().map(|(name, _)| name).collect();
    assert_eq!(named, vec!["lead", "tail"], "both tasks, by declared name");
    assert!(!details.is_evicted());
    // Recorded rather than asserted: the metadata round-trip is the engine's
    // business.
    eprintln!(
        "additional_metadata = {:?}",
        details.additional_metadata::<serde_json::Value>()
    );

    running.stop().await;
}

/// `cancel_matching` hits the run tagged with the metadata and leaves its
/// untagged twin alone.
///
/// The metadata value is the test's own namespace, so the filter cannot
/// touch any other test's runs even though the engine's filter is
/// tenant-wide — that uniqueness is what makes this test safe to run
/// alongside every other test sharing the same engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn cancel_matching_hits_the_tagged_run_and_spares_the_control() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("cancel-matching");
    let client = engine.client(&namespace);

    // Taken before the first trigger, so the window cannot exclude either
    // run — the metadata is what discriminates, not the time bound.
    let since = SystemTime::now() - Duration::from_secs(5);

    let (started, mut starts) = mpsc::unbounded_channel::<String>();
    let (observed, mut observations) = mpsc::unbounded_channel::<String>();
    let hold = TaskBuilder::<Job, Done>::new("hold")
        .execution_timeout(Duration::from_secs(120))
        .handler(move |ctx: Context, input: Job| {
            let started = started.clone();
            let observed = observed.clone();
            async move {
                let _ = started.send(input.label.clone());
                tokio::select! {
                    () = ctx.cancelled() => {
                        let _ = observed.send(input.label.clone());
                        Err(TaskError::non_retryable("asked to stop"))
                    }
                    () = tokio::time::sleep(PATIENCE) => Ok(Done { ok: true }),
                }
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&hold)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let tagged = harness::within(
        "triggering the tagged run",
        hold.run_no_wait(
            &client,
            &Job {
                label: "tagged".to_string(),
            },
            RunOpts::default().metadata("run", namespace.as_str()),
        ),
    )
    .await
    .expect("the trigger succeeds");
    let control = harness::within(
        "triggering the untagged control run",
        hold.run_no_wait(
            &client,
            &Job {
                label: "control".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");

    let mut seen = Vec::new();
    while seen.len() < 2 {
        let label = harness::within_for("both handlers starting", START, starts.recv())
            .await
            .expect("the handler reports");
        seen.push(label);
    }
    seen.sort();
    assert_eq!(seen, vec!["control".to_string(), "tagged".to_string()]);

    // No `statuses` narrowing here on purpose: the filter matches the
    // engine's *own* record of a run's status, which was measured to lag
    // behind the handler actually starting (the handler's mpsc report above
    // only proves the SDK side reached its `select!`, not that the engine's
    // bookkeeping has caught up) — on v0.80.0 that lag outlasted a 30s poll
    // of `details` in earlier versions of this test. The metadata tag alone
    // is enough to narrow safely: it is this test's own namespace, so it
    // cannot match any other test's runs even though the engine's filter is
    // tenant-wide.
    let filter = TasksFilter::new()
        .since(since)
        .additional_metadata([("run", namespace.as_str())]);
    //
    // The same lag can hide the run from the filter altogether, so an empty
    // match is asked again. The limit is shorter than `PATIENCE`, which is
    // when the tagged handler stops waiting to be cancelled.
    harness::within_for(
        "the filter matching the tagged run's task",
        Duration::from_secs(30),
        async {
            loop {
                let cancelled_tasks = client
                    .runs()
                    .cancel_matching(filter.clone())
                    .await
                    .expect("cancel_matching succeeds");
                if !cancelled_tasks.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        },
    )
    .await;

    let cancelled = harness::within_for(
        "the tagged handler noticing the cancellation",
        Duration::from_secs(30),
        observations.recv(),
    )
    .await
    .expect("the handler observes ctx.cancelled()");
    assert_eq!(cancelled, "tagged", "only the tagged run was signalled");

    let error = harness::within_for(
        "the tagged run's waiter learning it was cancelled",
        Duration::from_secs(30),
        tagged.result(),
    )
    .await
    .expect_err("the tagged run does not produce output");
    assert!(matches!(error, Error::RunCancelled { .. }), "{error:?}");

    // The untagged control: same window, same worker, not touched by the
    // filter, finishes normally.
    let finished = harness::within_for("the control run finishing", PATIENCE * 2, control.result())
        .await
        .expect("the untagged run is unaffected by a filter naming only the tag");
    assert_eq!(finished, Done { ok: true });

    running.stop().await;
}
