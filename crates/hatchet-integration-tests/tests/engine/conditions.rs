//! What a real engine does with `wait_for`, `skip_if` and `cancel_if`
//! (acceptance criterion 5).
//!
//! # How these tests avoid guessing
//!
//! * "It started" is only ever read from a value the handler itself sent down
//!   an mpsc channel. No test infers a start from the clock.
//! * "It has *not* started yet" is always paired with a control the engine
//!   would have run in the same window — an unconditioned sibling, or a task
//!   gated on the very event that was just pushed. The control's arrival is
//!   the proof that the worker is alive and the run is flowing, so the
//!   silence that follows belongs to the condition under test.
//! * The one lower bound on a duration is measured from the trigger, which is
//!   when the engine starts counting a sleep condition down: engine slowness
//!   can only make that number larger. It is never measured against another
//!   task's arrival, which is at the engine's mercy — v0.80.0 can take a
//!   dozen seconds to hand out the first task of a run, and v0.107.0 was seen
//!   varying between 0.4s and 4s for the same task. Upper bounds are
//!   generous, and enforced by [`harness::within_for`].
//! * A sleep condition is never shorter than five seconds: a one-second sleep
//!   was observed never to fire on either supported engine.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use hatchet_client::{
    Condition, Context, Error, PushOpts, RunOpts, TaskBuilder, Workflow, WorkflowResult,
    WorkflowRunHandle, any_of,
    hatchet_proto::v1::{
        Action, BaseMatchCondition, CreateTaskOpts, CreateWorkflowVersionRequest,
        ParentOverrideMatchCondition, TaskConditions, UserEventMatchCondition,
        admin_service_client::AdminServiceClient,
    },
    tonic::{Request, transport::Channel},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::mpsc;

use crate::harness;

/// How long a sleep condition waits wherever one is under test.
const SLEEP: Duration = Duration::from_secs(6);

/// How long a "this must not have started yet" window lasts. The control task
/// of every such window has already reported by the time it opens, so this is
/// pure grace for the condition under test — long enough to catch an engine
/// that releases it anyway, short enough to keep the suite quick.
const SILENCE: Duration = Duration::from_secs(8);

/// How long a whole conditioned run may take. Far above anything observed
/// (v0.80.0's slowest arrival in the spike was ~17s), because the point of
/// the bound is to name the wait that hung, not to police the engine's speed.
const RUN: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Done {
    ok: bool,
}

/// What `start` produces wherever a parent condition reads a parent's output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Counted {
    n: u32,
}

fn job() -> Job {
    Job {
        key: "k".to_string(),
    }
}

/// Starts waiting for the run's result at once, rather than at the end of the
/// test.
///
/// Every test here pushes an event that can end the run immediately, and the
/// result subscription is opened when `result` is first awaited — so awaiting
/// it after the push would be a race with the run finishing. Spawning it
/// before the push removes the race entirely.
fn awaiting(
    handle: WorkflowRunHandle,
) -> tokio::task::JoinHandle<hatchet_client::Result<WorkflowResult>> {
    tokio::spawn(async move { handle.result().await })
}

/// The result of a run spawned with [`awaiting`].
async fn finished(
    outcome: tokio::task::JoinHandle<hatchet_client::Result<WorkflowResult>>,
) -> hatchet_client::Result<WorkflowResult> {
    harness::within_for("the run finishing", RUN, outcome)
        .await
        .expect("the task waiting on the run is never cancelled")
}

/// Criterion 5a: a `wait_for` sleep condition holds its task back for about
/// the duration it names, while an unconditioned sibling runs anyway.
///
/// The lower bound is measured from the *trigger*, not from the sibling's
/// arrival. The sleep starts when the task becomes eligible, which for a
/// parentless task is the trigger, so nothing the engine does afterwards can
/// make this number too small — while the gap to the sibling says nothing at
/// all, because the sibling's own start is at the engine's mercy (it was seen
/// arriving anywhere between 0.4s and 4s into the same run).
///
/// The upper bound is generous for the opposite reason: it is there to catch
/// a task that was never released, not to police the engine's speed.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_wait_for_sleep_holds_a_task_back() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("wait-for-sleep");
    let client = engine.client(&namespace);

    let origin = Instant::now();
    let (reports, mut arrivals) = mpsc::unbounded_channel::<(&'static str, Duration)>();
    let ping = {
        let reports = reports.clone();
        TaskBuilder::<Job, Done>::new("ping").handler(move |_ctx, _input: Job| {
            let reports = reports.clone();
            async move {
                let _ = reports.send(("ping", origin.elapsed()));
                Ok(Done { ok: true })
            }
        })
    };
    let slept = {
        let reports = reports.clone();
        TaskBuilder::<Job, Done>::new("slept")
            .wait_for(Condition::sleep(SLEEP))
            .handler(move |_ctx, _input: Job| {
                let reports = reports.clone();
                async move {
                    let _ = reports.send(("slept", origin.elapsed()));
                    Ok(Done { ok: true })
                }
            })
    };
    let workflow = Workflow::new("sleeping").task(&ping).task(&slept);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let triggered_at = origin.elapsed();
    let result = harness::within_for(
        "running the workflow",
        RUN,
        workflow.run(&client, &job(), RunOpts::default()),
    )
    .await;
    running.stop().await;
    let result = result.expect("the workflow finishes");

    // The run is over, so both tasks have run and both reports are in.
    let mut which: Vec<(&'static str, Duration)> = Vec::new();
    while let Ok(arrival) = arrivals.try_recv() {
        which.push(arrival);
    }
    which.sort_unstable();
    let names: Vec<&'static str> = which.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        names,
        ["ping", "slept"],
        "both the unconditioned task and the sleeping one ran"
    );
    let held = which
        .iter()
        .find(|(name, _)| *name == "slept")
        .map(|(_, at)| at.saturating_sub(triggered_at))
        .expect("the sleeping task reported");
    assert!(
        held >= SLEEP - Duration::from_secs(1),
        "the sleep condition held the task back for about {SLEEP:?} after the \
         trigger, not {held:?}"
    );
    assert!(
        held < SLEEP + Duration::from_secs(60),
        "and it was released once the sleep was over, not left waiting: {held:?}"
    );
    assert_eq!(result.output(&slept).unwrap(), Done { ok: true });
    assert!(
        !result.was_skipped(&slept),
        "a released task is not skipped"
    );
}

/// Criterion 5b: a `wait_for` event condition holds its task until *this
/// SDK's* `events().push` sends the event — which is also the proof that the
/// condition's key is namespaced exactly the way the push is.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_wait_for_event_holds_a_task_until_this_sdk_pushes_the_event() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("wait-for-event");
    let client = engine.client(&namespace);

    let (pings, mut ping_arrivals) = mpsc::unbounded_channel::<()>();
    let (releases, mut release_arrivals) = mpsc::unbounded_channel::<()>();
    let ping = TaskBuilder::<Job, Done>::new("ping").handler(move |_ctx, _input: Job| {
        let pings = pings.clone();
        async move {
            let _ = pings.send(());
            Ok(Done { ok: true })
        }
    });
    let released = TaskBuilder::<Job, Done>::new("released")
        .wait_for(Condition::on_event("go"))
        .handler(move |_ctx, _input: Job| {
            let releases = releases.clone();
            async move {
                let _ = releases.send(());
                Ok(Done { ok: true })
            }
        });
    let workflow = Workflow::new("waiting").task(&ping).task(&released);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(&client, &job(), RunOpts::default()),
    )
    .await
    .expect("the run is triggered");
    let outcome = awaiting(handle);

    harness::within_for("the unconditioned task running", RUN, ping_arrivals.recv())
        .await
        .expect("the control task ran");
    assert!(
        tokio::time::timeout(SILENCE, release_arrivals.recv())
            .await
            .is_err(),
        "the event-gated task must not run before its event; the control task already had"
    );

    client
        .events()
        .push("go", &json!({ "ticket": "abc" }), PushOpts::default())
        .await
        .expect("the event is pushed");

    let result = finished(outcome).await.expect("the run finishes");
    running.stop().await;
    assert!(
        release_arrivals.try_recv().is_ok(),
        "the pushed event released the task"
    );
    assert_eq!(result.output(&released).unwrap(), Done { ok: true });
}

/// Criterion 5b, the expression half: a push that does not satisfy the
/// condition's CEL leaves the task waiting, and a later one that does
/// releases it.
///
/// The control is `any_push`, gated on the same event key with no expression:
/// it fires on the first push, which proves the push really reached the
/// engine's condition matching under the key the condition registered. The
/// silence that follows is therefore the expression's doing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_event_conditions_expression_decides_which_push_releases_it() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("event-expression");
    let client = engine.client(&namespace);

    let (anys, mut any_arrivals) = mpsc::unbounded_channel::<()>();
    let (bigs, mut big_arrivals) = mpsc::unbounded_channel::<()>();
    let any_push = TaskBuilder::<Job, Done>::new("any-push")
        .wait_for(Condition::on_event("go"))
        .handler(move |_ctx, _input: Job| {
            let anys = anys.clone();
            async move {
                let _ = anys.send(());
                Ok(Done { ok: true })
            }
        });
    let big = TaskBuilder::<Job, Done>::new("big")
        // The CEL root of an event condition is `input`: the event's payload.
        .wait_for(Condition::on_event("go").expression("input.n > 5"))
        .handler(move |_ctx, _input: Job| {
            let bigs = bigs.clone();
            async move {
                let _ = bigs.send(());
                Ok(Done { ok: true })
            }
        });
    let workflow = Workflow::new("filtering").task(&any_push).task(&big);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(&client, &job(), RunOpts::default()),
    )
    .await
    .expect("the run is triggered");
    let outcome = awaiting(handle);

    client
        .events()
        .push("go", &json!({ "n": 1 }), PushOpts::default())
        .await
        .expect("the non-matching event is pushed");
    harness::within_for(
        "the task gated on the bare event running",
        RUN,
        any_arrivals.recv(),
    )
    .await
    .expect("a push with no expression to satisfy releases its task");
    assert!(
        tokio::time::timeout(SILENCE, big_arrivals.recv())
            .await
            .is_err(),
        "`input.n > 5` must not be satisfied by n = 1; the task gated on the same \
         event without an expression already ran"
    );

    client
        .events()
        .push("go", &json!({ "n": 9 }), PushOpts::default())
        .await
        .expect("the matching event is pushed");

    let result = finished(outcome).await.expect("the run finishes");
    running.stop().await;
    assert!(
        big_arrivals.try_recv().is_ok(),
        "the matching event released the task"
    );
    assert_eq!(result.output(&big).unwrap(), Done { ok: true });
}

/// Criterion 5e: an or-group is satisfied by whichever of its members comes
/// first — the sleep on its own for one task, the event on its own for the
/// other.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_or_group_needs_only_one_of_its_conditions() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("any-of");
    let client = engine.client(&namespace);

    let (sleepers, mut sleep_arrivals) = mpsc::unbounded_channel::<()>();
    let (eventers, mut event_arrivals) = mpsc::unbounded_channel::<()>();
    // Released by its sleep, although its event is never pushed.
    let by_sleep = TaskBuilder::<Job, Done>::new("by-sleep")
        .wait_for(any_of([
            Condition::sleep(SLEEP),
            Condition::on_event("never"),
        ]))
        .handler(move |_ctx, _input: Job| {
            let sleepers = sleepers.clone();
            async move {
                let _ = sleepers.send(());
                Ok(Done { ok: true })
            }
        });
    // Released by its event, long before its ten-minute sleep is up.
    let by_event = TaskBuilder::<Job, Done>::new("by-event")
        .wait_for(any_of([
            Condition::sleep(Duration::from_secs(600)),
            Condition::on_event("go"),
        ]))
        .handler(move |_ctx, _input: Job| {
            let eventers = eventers.clone();
            async move {
                let _ = eventers.send(());
                Ok(Done { ok: true })
            }
        });
    let workflow = Workflow::new("racing").task(&by_sleep).task(&by_event);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(&client, &job(), RunOpts::default()),
    )
    .await
    .expect("the run is triggered");
    let outcome = awaiting(handle);

    harness::within_for("the sleep half of an or-group", RUN, sleep_arrivals.recv())
        .await
        .expect("a sleep releases its or-group on its own");
    // The control has fired, so the worker is alive and this run is flowing.
    assert!(
        tokio::time::timeout(SILENCE, event_arrivals.recv())
            .await
            .is_err(),
        "neither member of the other or-group is satisfied yet"
    );

    let began = Instant::now();
    client
        .events()
        .push("go", &json!({}), PushOpts::default())
        .await
        .expect("the event is pushed");

    let result = finished(outcome).await.expect("the run finishes");
    running.stop().await;
    assert!(
        event_arrivals.try_recv().is_ok(),
        "the event released the other or-group"
    );
    assert!(
        began.elapsed() < Duration::from_secs(300),
        "it did not wait out the 600s sleep beside the event: {:?}",
        began.elapsed()
    );
    assert_eq!(result.output(&by_event).unwrap(), Done { ok: true });
}

/// Criterion 5e, the other half: conditions given to separate `wait_for`
/// calls are ANDed — each is its own or-group on the wire — so the task waits
/// for both events.
#[tokio::test]
#[ignore = "needs Docker"]
async fn separate_wait_fors_must_all_be_satisfied() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("wait-for-and");
    let client = engine.client(&namespace);

    let (pings, mut ping_arrivals) = mpsc::unbounded_channel::<()>();
    let (boths, mut both_arrivals) = mpsc::unbounded_channel::<()>();
    let ping = TaskBuilder::<Job, Done>::new("ping").handler(move |_ctx, _input: Job| {
        let pings = pings.clone();
        async move {
            let _ = pings.send(());
            Ok(Done { ok: true })
        }
    });
    let both = TaskBuilder::<Job, Done>::new("both")
        .wait_for(Condition::on_event("first"))
        .wait_for(Condition::on_event("second"))
        .handler(move |_ctx, _input: Job| {
            let boths = boths.clone();
            async move {
                let _ = boths.send(());
                Ok(Done { ok: true })
            }
        });
    let workflow = Workflow::new("anding").task(&ping).task(&both);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(&client, &job(), RunOpts::default()),
    )
    .await
    .expect("the run is triggered");
    let outcome = awaiting(handle);

    harness::within_for("the unconditioned task running", RUN, ping_arrivals.recv())
        .await
        .expect("the control task ran");

    client
        .events()
        .push("first", &json!({}), PushOpts::default())
        .await
        .expect("the first event is pushed");
    assert!(
        tokio::time::timeout(SILENCE, both_arrivals.recv())
            .await
            .is_err(),
        "one of two ANDed conditions is not enough"
    );

    client
        .events()
        .push("second", &json!({}), PushOpts::default())
        .await
        .expect("the second event is pushed");

    let result = finished(outcome).await.expect("the run finishes");
    running.stop().await;
    assert!(
        both_arrivals.try_recv().is_ok(),
        "both conditions satisfied released the task"
    );
    assert_eq!(result.output(&both).unwrap(), Done { ok: true });
}

/// What a sibling of the skipped task saw.
type SkipReport = (bool, Option<String>);

/// Criterion 5c: a parent-condition `skip_if` skips its task; the skip
/// cascades to everything below it; a branch beside it runs and can tell the
/// skip apart; and the run as a whole *succeeds*.
///
/// `kept` carries the same kind of condition with an expression that does not
/// hold, and is the proof that it is the expression doing the skipping rather
/// than the mere presence of a `skip_if`.
///
/// `observer` is downstream of a task that takes several seconds, so by the
/// time it runs the engine has long since decided `maybe`'s fate — it cannot
/// be a child of `maybe` itself, because the skip would cascade onto it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_skip_if_skips_the_task_and_everything_below_it() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("skip-if");
    let client = engine.client(&namespace);

    let (ran, mut runs) = mpsc::unbounded_channel::<&'static str>();
    let (observed, mut observations) = mpsc::unbounded_channel::<SkipReport>();

    let start = TaskBuilder::<Job, Counted>::new("start")
        .handler(|_ctx, _input: Job| async move { Ok(Counted { n: 9 }) });
    let maybe = {
        let ran = ran.clone();
        TaskBuilder::<Job, Done>::new("maybe")
            // The CEL root of a parent condition is `output`.
            .skip_if(Condition::parent(&start).expression("output.n > 5"))
            .handler(move |_ctx, _input: Job| {
                let ran = ran.clone();
                async move {
                    let _ = ran.send("maybe");
                    Ok(Done { ok: true })
                }
            })
            .parent(&start)
    };
    let child = {
        let ran = ran.clone();
        TaskBuilder::<Job, Done>::new("child")
            .handler(move |_ctx, _input: Job| {
                let ran = ran.clone();
                async move {
                    let _ = ran.send("child");
                    Ok(Done { ok: true })
                }
            })
            .parent(&maybe)
    };
    let kept = {
        let ran = ran.clone();
        TaskBuilder::<Job, Done>::new("kept")
            .skip_if(Condition::parent(&start).expression("output.n > 100"))
            .handler(move |_ctx, _input: Job| {
                let ran = ran.clone();
                async move {
                    let _ = ran.send("kept");
                    Ok(Done { ok: true })
                }
            })
            .parent(&start)
    };
    // Nothing but a delay, so that `observer` runs well after the engine has
    // settled `maybe`.
    let gate = TaskBuilder::<Job, Done>::new("gate")
        .handler(|_ctx, _input: Job| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(Done { ok: true })
        })
        .parent(&start);
    let observer = {
        let maybe = maybe.clone();
        TaskBuilder::<Job, Done>::new("observer")
            .handler(move |ctx: Context, _input: Job| {
                let maybe = maybe.clone();
                let observed = observed.clone();
                async move {
                    let skipped = ctx.was_skipped(&maybe);
                    let reason =
                        ctx.parent_output::<Job, Done>(&maybe)
                            .err()
                            .map(|error| match error {
                                Error::ParentOutput { reason, .. } => reason,
                                other => format!("unexpected error: {other}"),
                            });
                    let _ = observed.send((skipped, reason));
                    Ok(Done { ok: true })
                }
            })
            .parent(&gate)
    };
    let workflow = Workflow::new("skipping")
        .task(&start)
        .task(&maybe)
        .task(&child)
        .task(&kept)
        .task(&gate)
        .task(&observer);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(8)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let result = harness::within_for(
        "running the workflow",
        RUN,
        workflow.run(&client, &job(), RunOpts::default()),
    )
    .await;
    running.stop().await;
    let result = result.expect("a skipped task does not fail the run");

    let mut which: Vec<&'static str> = Vec::new();
    while let Ok(name) = runs.try_recv() {
        which.push(name);
    }
    assert_eq!(
        which,
        ["kept"],
        "the skipped task and its child never ran, the task whose expression \
         did not hold did"
    );

    let (skipped, reason) = observations
        .try_recv()
        .expect("the branch beside the skipped task ran");
    assert!(
        skipped,
        "`Context::was_skipped` sees the skipped task: {reason:?}"
    );
    let reason = reason.expect("reading a skipped task's output is an error");
    assert!(
        reason.contains("skipped"),
        "the error says it was skipped rather than giving a serde message: {reason}"
    );

    assert!(
        result.was_skipped(&maybe),
        "the run result tells the skipped task apart: {result:?}"
    );
    assert!(
        result.was_skipped(&child),
        "the skip cascades to the child of the skipped task: {result:?}"
    );
    assert!(
        !result.was_skipped(&kept),
        "the task whose expression did not hold is not skipped: {result:?}"
    );
    let Err(Error::RunOutput { reason, .. }) = result.output(&maybe) else {
        panic!("reading a skipped task's output is an error: {result:?}");
    };
    assert!(
        reason.contains("skipped"),
        "and the error says it was skipped: {reason}"
    );
    assert_eq!(result.output(&kept).unwrap(), Done { ok: true });
    assert_eq!(result.output(&observer).unwrap(), Done { ok: true });
}

/// The carry-over from P1: an `on_success` task is an ordinary task parented
/// on every leaf, so what happens when the only leaf is skipped?
///
/// Pinned to what both supported engines do: the skip cascades onto the hook,
/// which is recorded skipped and never runs, and the run still succeeds.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_skipped_leaf_skips_the_on_success_hook() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("skipped-leaf");
    let client = engine.client(&namespace);

    let (announced, mut announcements) = mpsc::unbounded_channel::<()>();
    let start = TaskBuilder::<Job, Counted>::new("start")
        .handler(|_ctx, _input: Job| async move { Ok(Counted { n: 9 }) });
    let leaf = TaskBuilder::<Job, Done>::new("leaf")
        .skip_if(Condition::parent(&start).expression("output.n > 5"))
        .handler(|_ctx, _input: Job| async move { Ok(Done { ok: true }) })
        .parent(&start);
    let announce = TaskBuilder::<Job, Done>::new("announce").handler(move |_ctx, _input: Job| {
        let announced = announced.clone();
        async move {
            let _ = announced.send(());
            Ok(Done { ok: true })
        }
    });
    let workflow = Workflow::new("finishing")
        .task(&start)
        .task(&leaf)
        .on_success(&announce);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let result = harness::within_for(
        "running the workflow",
        RUN,
        workflow.run(&client, &job(), RunOpts::default()),
    )
    .await;
    running.stop().await;
    let result = result.expect("a skipped leaf does not fail the run");

    assert!(
        announcements.try_recv().is_err(),
        "the on-success hook did not run"
    );
    assert!(
        result.was_skipped(&leaf),
        "the leaf was skipped: {result:?}"
    );
    assert!(
        result.was_skipped(&announce),
        "and the hook parented on it is recorded skipped too: {result:?}"
    );
    assert_eq!(result.output(&start).unwrap(), Counted { n: 9 });
}

/// Criterion 5d: `cancel_if` is a gate on *queueing*, not a way to stop work
/// already under way.
///
/// Paired with a `wait_for` sleep long enough that the task cannot have
/// started on its own, the pushed event ends the run before the handler ever
/// runs: the awaiting client gets [`Error::RunCancelled`] naming the task the
/// engine cancelled, and the handler's channel stays silent. (Before P4 the
/// same event arrived as `Error::RunFailed` with an empty message; the shape
/// on the wire is unchanged — `error: Some("")` and no output — and it is the
/// SDK that now reads it as the cancellation it is.)
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cancel_if_event_ends_the_run_before_the_task_starts() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("cancel-if");
    let client = engine.client(&namespace);

    let (pings, mut ping_arrivals) = mpsc::unbounded_channel::<()>();
    let (starts, mut handler_starts) = mpsc::unbounded_channel::<()>();
    let ping = TaskBuilder::<Job, Done>::new("ping").handler(move |_ctx, _input: Job| {
        let pings = pings.clone();
        async move {
            let _ = pings.send(());
            Ok(Done { ok: true })
        }
    });
    let doomed = TaskBuilder::<Job, Done>::new("doomed")
        // Two minutes: the task cannot reach its handler by itself within
        // anything this test waits for.
        .wait_for(Condition::sleep(Duration::from_secs(120)))
        .cancel_if(Condition::on_event("stop"))
        .handler(move |_ctx, _input: Job| {
            let starts = starts.clone();
            async move {
                let _ = starts.send(());
                Ok(Done { ok: true })
            }
        });
    let workflow = Workflow::new("cancelling").task(&ping).task(&doomed);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(&client, &job(), RunOpts::default()),
    )
    .await
    .expect("the run is triggered");
    let outcome = awaiting(handle);

    harness::within_for("the unconditioned task running", RUN, ping_arrivals.recv())
        .await
        .expect("the control task ran, so the run is flowing");

    client
        .events()
        .push("stop", &json!({}), PushOpts::default())
        .await
        .expect("the event is pushed");

    let result = finished(outcome).await;
    running.stop().await;

    let Err(Error::RunCancelled { tasks, .. }) = &result else {
        panic!("a cancelled task ends the run as a cancellation: {result:?}");
    };
    assert!(
        tasks.iter().any(|task| task == "doomed"),
        "the cancelled task is named: {tasks:?}"
    );
    assert!(
        handler_starts.try_recv().is_err(),
        "the handler never ran: the cancellation happened before the task was queued"
    );
}

/// The question the spike left open, measured and pinned — and the reason
/// the SDK rejects this shape: a `wait_for` made of *parent* conditions does
/// **not** let a task with an event `skip_if` start. It hangs exactly as
/// probes E3–E5 did.
///
/// The spike found that a sleep-or-event `skip_if` gates queueing, so a task
/// carrying one and nothing else never starts (E3–E5), and that pairing it
/// with a `wait_for` *sleep* fixes that (E6–E9). A parent condition was never
/// tried. Three tasks settle it here, all children of `start`:
///
/// * `sibling` — no conditions at all: the control that says the run flows.
/// * `queued` — a parent-condition `wait_for` and nothing else: the control
///   that says such a `wait_for` is honoured on its own.
/// * `guarded` — the same `wait_for` *plus* an event `skip_if` whose event is
///   never pushed: the case under test.
///
/// `queued` runs and `guarded` does not, so it is the pairing that fails, not
/// the parent condition: only a sleep or event QUEUE condition counts towards
/// the pairing a sleep-or-event `skip_if`/`cancel_if` needs. The run never
/// finishes either.
///
/// # Why this one is registered by hand
///
/// That measurement is what `condition::validate` now enforces, so this
/// workflow can no longer be *declared* through the SDK —
/// `TaskBuilder::skip_if` would refuse it with `Error::InvalidDeclaration`
/// before any RPC. The shape is therefore put on the wire directly, as a
/// second version of a workflow the SDK did register: the SDK version gives
/// the worker its handlers (the engine hands out work by action id, and the
/// action ids of the two versions are identical), and the raw version adds
/// the one condition the SDK will not build. Nothing in
/// `crates/hatchet-client` is bypassed except the check under test.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_parent_condition_wait_for_does_not_release_an_event_skip_if() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("parent-wait-for");
    let client = engine.client(&namespace);

    let (ran, mut runs) = mpsc::unbounded_channel::<&'static str>();
    let reporting = |name: &'static str, ran: mpsc::UnboundedSender<&'static str>| {
        move |_ctx: Context, _input: Job| {
            let ran = ran.clone();
            async move {
                let _ = ran.send(name);
                Ok(Done { ok: true })
            }
        }
    };
    let start = TaskBuilder::<Job, Counted>::new("start")
        .handler(|_ctx, _input: Job| async move { Ok(Counted { n: 9 }) });
    let sibling = TaskBuilder::<Job, Done>::new("sibling")
        .handler(reporting("sibling", ran.clone()))
        .parent(&start);
    // Both of these carry the parent-condition `wait_for` in the registered
    // version; the raw version below is what adds `guarded`'s `skip_if`.
    let queued = TaskBuilder::<Job, Done>::new("queued")
        .wait_for(Condition::parent(&start).expression(PARENT_EXPRESSION))
        .handler(reporting("queued", ran.clone()))
        .parent(&start);
    let guarded = TaskBuilder::<Job, Done>::new("guarded")
        .wait_for(Condition::parent(&start).expression(PARENT_EXPRESSION))
        .handler(reporting("guarded", ran.clone()))
        .parent(&start);
    let workflow = Workflow::new("parent-gated")
        .task(&start)
        .task(&sibling)
        .task(&queued)
        .task(&guarded);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(8)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    // The same four tasks and the same action ids, but now `guarded` also
    // carries the event `skip_if` that the SDK refuses to declare.
    harness::within(
        "registering the hand-built version",
        put_parent_gated_with_a_skip_if(engine, &client, &namespace),
    )
    .await
    .expect("the raw version registers");

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(&client, &job(), RunOpts::default()),
    )
    .await
    .expect("the run is triggered");
    let mut outcome = awaiting(handle);

    // Whatever the engine means to release arrives within a beat of the first
    // arrival; the whole silence window is grace on top of that.
    let mut which: Vec<&'static str> = Vec::new();
    which.push(
        harness::within_for("the run's first task", RUN, runs.recv())
            .await
            .expect("the control task ran, so the run is flowing"),
    );
    let deadline = Instant::now() + SILENCE;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        match tokio::time::timeout(left, runs.recv()).await {
            Ok(Some(name)) => which.push(name),
            Ok(None) | Err(_) => break,
        }
    }
    which.sort_unstable();
    assert_eq!(
        which,
        ["queued", "sibling"],
        "a parent-condition `wait_for` is honoured on its own, but it does \
         not pair with an event `skip_if`: `guarded` was never released"
    );

    // And so the run itself never ends.
    assert!(
        tokio::time::timeout(SILENCE, &mut outcome).await.is_err(),
        "a run holding a task that can never be queued does not finish"
    );
    // The run is left unfinished on purpose — it cannot finish — in a
    // namespace no other test shares.
    outcome.abort();
    running.stop().await;
}

/// The expression `queued` and `guarded` both gate on. `start` returns
/// `{"n": 9}`, so it is satisfied as soon as `start` finishes.
const PARENT_EXPRESSION: &str = "output.n > 5";

/// Registers a second version of the `parent-gated` workflow, identical to
/// the one the SDK registered except that `guarded` also carries an event
/// `skip_if`.
///
/// Everything here mirrors what `WorkflowDef::to_request` would have built —
/// the wire name is `<namespace>_<lowercased name>`, an action id is
/// `<wire name>:<task>`, an event condition's key is namespaced the way
/// `EventsClient::push` namespaces it — because the worker that is already
/// running must recognise these action ids as its own.
async fn put_parent_gated_with_a_skip_if(
    engine: &harness::Engine,
    client: &hatchet_client::Client,
    namespace: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let wire_name = format!("{namespace}_parent-gated");
    let action = |task: &str| format!("{wire_name}:{task}");
    let task =
        |name: &str, parents: Vec<String>, conditions: Option<TaskConditions>| CreateTaskOpts {
            readable_id: name.to_string(),
            action: action(name),
            inputs: "{}".to_string(),
            parents,
            slot_requests: HashMap::from([("default".to_string(), 1)]),
            conditions,
            ..Default::default()
        };
    // Or-group ids must be UUIDs (the engine rejects anything else that is
    // not empty); these are fixed rather than minted so that the request is
    // the same on every run. Each condition is its own group, which is what
    // the SDK sends for conditions given separately.
    let parent_wait = |group: &str| TaskConditions {
        parent_override_conditions: vec![ParentOverrideMatchCondition {
            base: Some(BaseMatchCondition {
                readable_data_key: format!("start:{PARENT_EXPRESSION}"),
                action: Action::Queue as i32,
                or_group_id: group.to_string(),
                expression: PARENT_EXPRESSION.to_string(),
            }),
            parent_readable_id: "start".to_string(),
        }],
        ..Default::default()
    };
    let mut guarded = parent_wait("1f6b3a1e-2c4d-4f8a-9b7e-0d5c6a8f2b31");
    guarded.user_event_conditions = vec![UserEventMatchCondition {
        base: Some(BaseMatchCondition {
            readable_data_key: "never".to_string(),
            action: Action::Skip as i32,
            or_group_id: "8c2d7e94-5a13-4b62-8f0c-3e91d7a4b506".to_string(),
            expression: String::new(),
        }),
        // Never pushed, so the skip itself never fires — the question is
        // only whether the task is released at all.
        user_event_key: format!("{namespace}_never"),
        event_scope: None,
        consider_events_since: None,
    }];

    let parents = vec!["start".to_string()];
    let channel = Channel::from_shared(format!("http://{}", engine.grpc_host_port()))?
        .connect()
        .await?;
    let mut admin = AdminServiceClient::new(channel);
    let mut request = Request::new(CreateWorkflowVersionRequest {
        name: wire_name.clone(),
        tasks: vec![
            task("start", Vec::new(), None),
            task("sibling", parents.clone(), None),
            task(
                "queued",
                parents.clone(),
                Some(parent_wait("b4f0a27d-6e58-4c31-90ab-27d5e8c1f6a4")),
            ),
            task("guarded", parents, Some(guarded)),
        ],
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", client.config().token()).parse()?,
    );
    Ok(admin.put_workflow(request).await?.into_inner().workflow_id)
}
