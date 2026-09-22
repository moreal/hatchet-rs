//! Durable tasks against a real engine (P6 acceptance criteria 9, 10 and 11).
//!
//! The mock-engine tests prove what the SDK *sends*. Only a real engine can
//! say whether it sleeps for us, wakes us, and replays our event log — and
//! P1–P5 kept teaching the same lesson, that the engine accepting a
//! declaration is not the engine acting on it.
//!
//! # How these tests avoid guessing
//!
//! - what a handler saw is reported down an mpsc channel of the test's own,
//!   never inferred from timing;
//! - every observation carries `task_run_id` **and** `invocation_count`, so a
//!   fact is paired with the attempt that produced it rather than counted;
//! - the claim that matters in criterion 11 — "the finished work was not
//!   redone" — is settled by a *value*, not by a stopwatch: the replay is
//!   handed the string the first attempt computed, and the closure that would
//!   have computed a different one never ran;
//! - every await is bounded by `harness::within`/`within_for`.
//!
//! # Why the worker is stopped rather than killed
//!
//! Criteria 9 and 11 need a worker to go away *while a durable wait is
//! pending*. This does it with an ordinary graceful shutdown under a
//! one-second [`GRACE`], which is enough: the drain cancels the run, the
//! durable wait ends with an error, and the run's terminal event is
//! suppressed exactly as it is for a cancelled run — so the engine is left
//! with a task run that is still `RUNNING` on a worker that has stopped
//! heartbeating, which is the situation a crashed worker leaves behind too.
//! Measured, and it is the same situation: the engine assigned the task again
//! 28.7 s (v0.107.0) and 30.7 s (v0.80.0) after the stop, which is the
//! re-assignment time the P6 spike measured for a connection that was simply
//! killed (ruling R7). The farewell `Unsubscribe` does not shorten it.
//!
//! Aborting `Worker::run`'s task instead would be *less* honest in-process,
//! not more: the worker's durable stream and the handler tasks are spawned
//! tasks that are only stopped on the way out of `Worker::run`, so an aborted
//! worker would keep its durable stream open and its handler parked — a live
//! process with a detached stream, not a dead one.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use hatchet_client::{Client, DurableEvent, Error, PushOpts, Register, RunOpts, TaskBuilder};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::harness;

/// How long a durable task is given to report that it started.
///
/// Generous on purpose: v0.80.0 can take a dozen seconds to place a run's
/// first task, and a durable action also waits for the worker's durable
/// stream to be up.
const START_LIMIT: Duration = Duration::from_secs(90);

/// How long the engine is given to notice that a durable run's worker is gone
/// and assign the task again.
///
/// The P6 spike measured 28.7–30.2 s on both supported engines (ruling R7);
/// this is five times that, because a re-assignment that is merely slow must
/// not read as a re-assignment that never came.
const REASSIGN_LIMIT: Duration = Duration::from_secs(150);

/// How long a run that outlives a worker restart is given, end to end: the
/// re-assignment above, plus the replay's own work.
const RESTART_LIMIT: Duration = Duration::from_secs(240);

/// How long a wait that something has already released is given.
const RELEASE_LIMIT: Duration = Duration::from_secs(60);

/// The sleep criterion 9 uses. Six seconds, not one: a one-second sleep
/// condition was observed never firing on either engine (P2), and a
/// six-second durable sleep was measured completing 6.3–7.5 s after the
/// request (P6 spike, probe A).
const SLEEP: Duration = Duration::from_secs(6);

/// The sleep criterion 11 restarts in the middle of. Long enough that "the
/// replay did not sleep again" is a margin of seconds rather than
/// milliseconds.
const LONG_SLEEP: Duration = Duration::from_secs(20);

/// How long a worker being taken down waits for the runs in flight before it
/// asks them to stop. One second: these tests take a worker down *because* a
/// durable run is parked on it, so waiting for that run is the opposite of
/// what they want.
const GRACE: Duration = Duration::from_secs(1);

/// Comfortably longer than anything here, so that nothing is ended by the
/// engine's own execution timeout while the task waits to be assigned again.
const EXECUTION_TIMEOUT: Duration = Duration::from_secs(300);

/// The event key criterion 10 pushes.
///
/// Unique to this test without a suffix of its own: both the push and the
/// wait are namespaced by the client, and every test here takes a namespace
/// nothing else uses.
const EVENT_KEY: &str = "approve";

/// What a durable handler reports as it goes.
///
/// Every variant names the task run and the attempt, because "the memo came
/// back" is only worth anything paired with *which* attempt it came back on.
#[derive(Debug)]
enum Seen {
    /// The handler was entered.
    Started { run: String, invocation: i32 },
    /// A memo produced a value — computed here, or recorded by an earlier
    /// attempt.
    Memoised {
        run: String,
        invocation: i32,
        value: String,
    },
    /// A sleep is behind it.
    Woke { run: String, invocation: i32 },
    /// An event wait was released, and by what.
    Released {
        run: String,
        invocation: i32,
        event: DurableEvent,
    },
}

/// The next observation, or a panic naming `what` if none arrives in time.
async fn next(
    what: &str,
    limit: Duration,
    observations: &mut mpsc::UnboundedReceiver<Seen>,
) -> Seen {
    harness::within_for(what, limit, observations.recv())
        .await
        .expect("the handlers outlive the observation channel")
}

/// Everything reported so far, without waiting for anything more.
fn drained(observations: &mut mpsc::UnboundedReceiver<Seen>) -> Vec<Seen> {
    let mut seen = Vec::new();
    while let Ok(next) = observations.try_recv() {
        seen.push(next);
    }
    seen
}

/// Registers `task` on a worker called `name` and starts it.
async fn start(client: &Client, name: &str, task: &impl Register) -> harness::Running {
    let worker = harness::within(
        "registering the worker",
        client
            .worker(name)
            .shutdown_grace(GRACE)
            .register(task)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    harness::spawn(worker)
}

/// Criterion 9: a durable sleep is the *engine's* wait, not the worker's.
///
/// The run is triggered on one worker, that worker is taken down while the
/// six seconds are still running, and a second worker — registered for the
/// same task, in the same process — finishes it. The sleep therefore survived
/// a process that no longer exists as far as the engine is concerned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_durable_sleep_finishes_and_survives_a_worker_restart() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("durable-sleep");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let sleeper = TaskBuilder::<Value, Value>::new("sleeper")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let run = ctx.task_run_id().to_string();
                let invocation = ctx.invocation_count();
                let _ = observed.send(Seen::Started {
                    run: run.clone(),
                    invocation,
                });
                ctx.sleep_for(SLEEP).await?;
                let _ = observed.send(Seen::Woke { run, invocation });
                Ok(json!({"slept": true}))
            }
        });

    let first = start(&client, &format!("first-{namespace}"), &sleeper).await;
    let triggered = Instant::now();
    let handle = harness::within(
        "triggering the durable run",
        sleeper.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run, invocation } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing a durable handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");

    // Down it goes *while the sleep is pending*: the wait lives in the
    // engine's event log, not in this worker.
    first.stop().await;
    let second = start(&client, &format!("second-{namespace}"), &sleeper).await;

    let output: Value = harness::within_for(
        "the durable run finishing after the worker restart",
        RESTART_LIMIT,
        handle.result(),
    )
    .await
    .expect("a durable sleep outlives the worker that started it");
    assert_eq!(output, json!({"slept": true}));
    // The lower bound is measured from the trigger, as P2 established.
    assert!(
        triggered.elapsed() >= SLEEP,
        "a six-second durable sleep cannot finish sooner than six seconds: {:?}",
        triggered.elapsed()
    );

    // The handler sends `Woke` before it returns, and the run's output cannot
    // arrive before that, so everything worth reading is already here.
    let seen = drained(&mut observations);
    assert!(
        seen.iter()
            .any(|entry| matches!(entry, Seen::Woke { run: woke, .. } if *woke == run)),
        "the handler that woke was this run's: {seen:?}"
    );
    assert!(
        seen.iter().any(
            |entry| matches!(entry, Seen::Started { run: again, invocation: 2 } if *again == run)
        ),
        "the same task run was assigned again as invocation 2: {seen:?}"
    );

    second.stop().await;
}

/// Criterion 10: `wait_for_event` parks the handler on the engine, a pushed
/// event releases it, and the handler is handed the event's body.
///
/// The control that makes "it was waiting" a fact rather than a guess is the
/// five seconds of silence before the push: nothing at all is reported, and
/// the run finishes within seconds of the event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_durable_task_waits_for_an_event_and_is_released_by_it() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("durable-event");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let approval = TaskBuilder::<Value, Value>::new("approval")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let run = ctx.task_run_id().to_string();
                let invocation = ctx.invocation_count();
                let _ = observed.send(Seen::Started {
                    run: run.clone(),
                    invocation,
                });
                let event = ctx.wait_for_event(EVENT_KEY).await?;
                let _ = observed.send(Seen::Released {
                    run,
                    invocation,
                    event: event.clone(),
                });
                Ok(json!({"key": event.key, "payload": event.payload}))
            }
        });

    let worker = start(&client, &format!("worker-{namespace}"), &approval).await;
    let handle = harness::within(
        "triggering the durable run",
        approval.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run, invocation } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing a durable handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");

    // It really parked: five seconds, nothing pushed, nothing reported.
    if let Ok(seen) = tokio::time::timeout(Duration::from_secs(5), observations.recv()).await {
        panic!("the handler did not park on the event: {seen:?}");
    }

    let payload = json!({"by": "ops", "amount": 42});
    let pushed = Instant::now();
    harness::within(
        "pushing the event",
        client
            .events()
            .push(EVENT_KEY, &payload, PushOpts::default()),
    )
    .await
    .expect("the event is pushed");

    let Seen::Released {
        run: released,
        invocation,
        event,
    } = next(
        "the durable wait being released by the event",
        RELEASE_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("what follows a parked wait is the wait being released");
    };
    assert_eq!(released, run, "the event released this run");
    assert_eq!(invocation, 1, "no replay was needed");
    // P6 spike conclusion (c): a durable event wait carries the event's body
    // — which a *task* condition does not — and the key it comes back under
    // is the one the handler asked for, not the namespaced key it was pushed
    // as.
    assert_eq!(event.key, EVENT_KEY, "{event:?}");
    assert_eq!(event.payload, payload, "the payload arrives verbatim");
    assert!(
        pushed.elapsed() < Duration::from_secs(30),
        "the push released the wait rather than something else later: {:?}",
        pushed.elapsed()
    );

    let output: Value = harness::within("the durable run finishing", handle.result())
        .await
        .expect("the released run completes");
    assert_eq!(output, json!({"key": EVENT_KEY, "payload": payload}));

    worker.stop().await;
}

/// Criterion 11: a replayed attempt is handed what the first attempt already
/// did instead of doing it again.
///
/// The handler memoises, sleeps for twenty seconds, and memoises again. Its
/// worker is taken down in the middle of the sleep and a fresh one started,
/// so the second attempt replays from the top.
///
/// The load-bearing proof is not a timing one: the memo closure names the
/// attempt that ran it in the value it returns, so a replay that recomputed
/// would be handed `computed-on-invocation-2`, and the counter says how often
/// the closure ran at all. The stopwatch only confirms the sleep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_replayed_durable_task_is_not_made_to_redo_what_is_done() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("durable-replay");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();
    let computed = Arc::new(AtomicUsize::new(0));

    let counter = Arc::clone(&computed);
    let replayed = TaskBuilder::<Value, Value>::new("replayed")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            let counter = Arc::clone(&counter);
            async move {
                let run = ctx.task_run_id().to_string();
                let invocation = ctx.invocation_count();
                let _ = observed.send(Seen::Started {
                    run: run.clone(),
                    invocation,
                });
                let step1: String = ctx
                    .memo("step1", || async {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Ok(format!("computed-on-invocation-{invocation}"))
                    })
                    .await?;
                let _ = observed.send(Seen::Memoised {
                    run: run.clone(),
                    invocation,
                    value: step1.clone(),
                });
                ctx.sleep_for(LONG_SLEEP).await?;
                let _ = observed.send(Seen::Woke { run, invocation });
                let step2: String = ctx
                    .memo("step2", || async {
                        Ok(format!("computed-after-the-sleep-on-{invocation}"))
                    })
                    .await?;
                Ok(json!({"step1": step1, "step2": step2}))
            }
        });

    let first = start(&client, &format!("first-{namespace}"), &replayed).await;
    let handle = harness::within(
        "triggering the durable run",
        replayed.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run, invocation } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing a durable handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");

    let Seen::Memoised {
        run: memoised,
        value: first_value,
        invocation,
    } = next("the first memo", RELEASE_LIMIT, &mut observations).await
    else {
        panic!("what follows the start is the first memo");
    };
    assert_eq!(memoised, run, "this run's memo");
    assert_eq!(invocation, 1);
    assert_eq!(first_value, "computed-on-invocation-1");
    assert_eq!(
        computed.load(Ordering::SeqCst),
        1,
        "the first attempt computed it once"
    );

    // Down in the middle of the twenty-second sleep.
    first.stop().await;
    let second = start(&client, &format!("second-{namespace}"), &replayed).await;

    let Seen::Started {
        run: replaying,
        invocation,
    } = next(
        "the durable task being assigned again",
        REASSIGN_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("a re-assigned durable task starts from the top");
    };
    assert_eq!(replaying, run, "the same task run, not a new one");
    assert_eq!(invocation, 2, "R7: a re-assignment is the next invocation");
    let replay_started = Instant::now();

    let Seen::Memoised {
        run: memoised,
        value: second_value,
        invocation,
    } = next("the replayed memo", RELEASE_LIMIT, &mut observations).await
    else {
        panic!("the replay reaches the same first memo");
    };
    assert_eq!(memoised, run, "still this run's memo");
    assert_eq!(invocation, 2);
    // The proof, and it is not a timing one: the replay was handed the value
    // the first attempt computed, and the closure that would have produced
    // `computed-on-invocation-2` never ran.
    assert_eq!(second_value, first_value, "the recorded value came back");
    assert_eq!(
        computed.load(Ordering::SeqCst),
        1,
        "the memo closure ran once across both attempts"
    );

    let Seen::Woke { invocation, .. } = next(
        "the replayed sleep being answered",
        RELEASE_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("the replay reaches the sleep next");
    };
    assert_eq!(invocation, 2);
    // ...and the sleep that was already over was answered rather than slept
    // again. Secondary to the memo above, and deliberately loose: the spike
    // measured a finished sleep node being answered in 5–64 ms, so anything
    // under the sleep's own length settles it.
    assert!(
        replay_started.elapsed() < LONG_SLEEP,
        "the replay slept the twenty seconds all over again: {:?}",
        replay_started.elapsed()
    );

    let output: Value =
        harness::within_for("the replayed run finishing", RESTART_LIMIT, handle.result())
            .await
            .expect("the replayed run completes");
    assert_eq!(output["step1"], json!(first_value));
    assert_eq!(
        output["step2"],
        json!("computed-after-the-sleep-on-2"),
        "the step *after* the restart is the one the replay really did"
    );

    second.stop().await;
}

/// A replay that reaches a different durable step than the log records fails
/// the run, and retrying is not attempted.
///
/// The engine's own wording for this differs between the supported versions
/// (ruling R8), so what is asserted is the SDK's: `Error::Nondeterminism`'s
/// own sentence, which the handler returns as a non-retryable failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_replay_that_diverges_fails_the_run_without_a_retry() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("durable-nondeterminism");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let diverging = TaskBuilder::<Value, Value>::new("diverging")
        .execution_timeout(EXECUTION_TIMEOUT)
        // A *retryable* failure would show up as a third `Started`; a
        // non-retryable one ends the run at two.
        .retries(2)
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let run = ctx.task_run_id().to_string();
                let invocation = ctx.invocation_count();
                let _ = observed.send(Seen::Started {
                    run: run.clone(),
                    invocation,
                });
                // Branching on `invocation_count` is precisely what
                // `DurableContext` says never to do. This is the one place it
                // is on purpose: the replay asks for a memo where the event
                // log records a sleep.
                if invocation == 1 {
                    ctx.sleep_for(LONG_SLEEP).await?;
                } else {
                    let _: String = ctx
                        .memo("diverge", || async { Ok("never recorded".to_string()) })
                        .await?;
                }
                Ok(json!({"done": true}))
            }
        });

    let first = start(&client, &format!("first-{namespace}"), &diverging).await;
    let handle = harness::within(
        "triggering the durable run",
        diverging.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run, invocation } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing a durable handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");

    // Down in the middle of the sleep, so that the next attempt replays.
    first.stop().await;
    let second = start(&client, &format!("second-{namespace}"), &diverging).await;

    let Seen::Started {
        run: replaying,
        invocation,
    } = next(
        "the durable task being assigned again",
        REASSIGN_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("a re-assigned durable task starts from the top");
    };
    assert_eq!(replaying, run, "the same task run, not a new one");
    assert_eq!(invocation, 2, "R7: a re-assignment is the next invocation");

    let error = harness::within_for("the diverged run failing", RESTART_LIMIT, handle.result())
        .await
        .expect_err("a replay that takes a different path cannot succeed");
    match &error {
        Error::RunFailed { run_id, errors } => {
            assert!(!run_id.is_empty(), "the failure names the run");
            assert_eq!(errors.len(), 1, "one task failed: {errors:?}");
            assert_eq!(errors[0].task_name, "diverging");
            assert!(
                errors[0]
                    .message
                    .contains("diverged from its recorded event log"),
                "the SDK's own wording reaches the caller: {:?}",
                errors[0].message
            );
        }
        other => panic!("expected Error::RunFailed, got {other:?}"),
    }

    // Non-retryable: `retries(2)` would otherwise have shown as more attempts.
    let seen = drained(&mut observations);
    assert!(
        !seen
            .iter()
            .any(|entry| matches!(entry, Seen::Started { invocation, .. } if *invocation > 2)),
        "a nondeterminism failure is not retried: {seen:?}"
    );

    second.stop().await;
}
