//! Durable child runs and worker-initiated eviction against a real engine
//! (P7 acceptance criteria 6, 7 and 8, and `RunsClient::restore_evicted`).
//!
//! The mock-engine tests prove what the SDK *sends*. Only a real engine can
//! say whether a replay is handed **the same child run** it started the first
//! time, whether an eviction really frees the durable slot it was holding, and
//! whether an evicted task ever comes back — which is the lesson P1–P6 kept
//! teaching, that the engine accepting a request is not the engine acting on
//! it.
//!
//! # How these tests avoid guessing
//!
//! - what a handler saw is reported down an mpsc channel of the test's own,
//!   never inferred from timing;
//! - every observation carries `task_run_id` **and** `invocation_count`, so a
//!   fact is paired with the attempt that produced it;
//! - the claim in criterion 6b — "the replay did not start a second child" —
//!   is settled by a *value*, the child's run id, and by a counter the child
//!   itself increments, not by a stopwatch;
//! - every negative claim ("the second run cannot start") sits beside a
//!   control that had to be observable in the same window;
//! - every await is bounded by `harness::within`/`within_for`.
//!
//! # Why the two engines see different tests
//!
//! On v0.80.0 a `trigger_runs` request is neither refused nor fatal: the
//! engine consumes a log node, starts the child, and acknowledges it — with
//! `workflow_run_external_id` **empty**, so the SDK cannot say which run it
//! started (P7 spike, probe E; it corrects P6's conclusion that the request
//! killed the stream). The SDK therefore refuses the call below
//! [`DURABLE_SPAWN_MIN_ENGINE_VERSION`](hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION),
//! and criterion 6 is the fan-out on a new enough engine and the **gate** on
//! an older one. Eviction needs no such split: the spike measured it working
//! on both supported engines, so criteria 7 and 8 run everywhere.
//!
//! # Why a worker is stopped rather than killed
//!
//! Criterion 6b needs a worker to go away while a durable run is parked on it.
//! As in `durable.rs`, that is an ordinary graceful shutdown under a
//! one-second [`GRACE`]: the drain cancels the run, its terminal event is
//! suppressed, and the engine is left with a task run that is still `RUNNING`
//! on a worker that has stopped heartbeating — the situation a crashed worker
//! leaves behind, and measured to be re-assigned on the same ~30 s schedule.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use hatchet_client::{
    Client, Error, EvictionPolicy, PushOpts, RunOpts, TaskBuilder, WorkerBuilder,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::harness;

/// How long a durable task is given to report that it started.
///
/// Generous on purpose, and the same value `durable.rs` uses: v0.80.0 can take
/// a dozen seconds to place a run's first task, and a durable action also
/// waits for the worker's durable stream to be up.
const START_LIMIT: Duration = Duration::from_secs(90);

/// How long the engine is given to notice that a durable run's worker is gone
/// and assign the task again (P6 measured 28.7–30.2 s; this is five times it).
const REASSIGN_LIMIT: Duration = Duration::from_secs(150);

/// How long a run that outlives a worker restart is given, end to end.
const RESTART_LIMIT: Duration = Duration::from_secs(240);

/// How long a wait that something has already released is given.
const RELEASE_LIMIT: Duration = Duration::from_secs(60);

/// How long the worker's eviction manager is given to notice a wait that is
/// past its TTL and hand the run back.
///
/// The manager looks once a second; this is far more than that, because a scan
/// that is merely late must not read as one that never happened — and on
/// v0.80.0 the engine's own bookkeeping behind `details()` can lag by seconds.
const EVICT_LIMIT: Duration = Duration::from_secs(45);

/// How long a run that was evicted is given to come back and finish once what
/// it was waiting for has happened.
///
/// The spike measured the re-assignment itself at 40–57 ms after the wait
/// completed; this leaves room for the replay's own work and for an engine
/// that is busy with three other tests.
const RESTORE_LIMIT: Duration = Duration::from_secs(180);

/// The capacity rule's floor: a run must have been waiting this long before
/// congestion may evict it (`EvictionPolicy`'s `min_wait_for_capacity`), which
/// is why every budget around criterion 8 is counted from thirty seconds up.
const CAPACITY_FLOOR: Duration = Duration::from_secs(10);

/// The sleep criterion 6b restarts in the middle of. Six seconds, not one: a
/// one-second sleep condition was observed never firing on either engine (P2).
const SLEEP: Duration = Duration::from_secs(6);

/// The TTL the eviction tests declare. Long enough that a run reaching it is
/// certainly parked rather than merely slow, short enough to keep the tests
/// honest about waiting for a real scan.
const TTL: Duration = Duration::from_secs(2);

/// A TTL nothing here can reach, so that an eviction under it can only be the
/// capacity rule firing. (`Duration::ZERO` would say the same thing to the
/// rule, but registering a task with a zero TTL is refused.)
const UNREACHABLE_TTL: Duration = Duration::from_secs(600);

/// How long a worker being taken down waits for the runs in flight before it
/// asks them to stop. One second: these tests take a worker down *because* a
/// durable run is parked on it.
const GRACE: Duration = Duration::from_secs(1);

/// Comfortably longer than anything here, so that nothing is ended by the
/// engine's own execution timeout while a task waits to be assigned again.
const EXECUTION_TIMEOUT: Duration = Duration::from_secs(300);

/// What a handler reports as it goes.
///
/// Every variant names the task run and the attempt, because "the child came
/// back" is only worth anything paired with *which* attempt it came back on.
#[derive(Debug)]
enum Seen {
    /// The handler was entered.
    Started { run: String, invocation: i32 },
    /// A spawn returned, with the engine's id for every child it started.
    Spawned {
        run: String,
        invocation: i32,
        children: Vec<String>,
    },
    /// A spawn was refused by the SDK's own version gate.
    Refused { retryable: bool, message: String },
    /// A sleep is behind it.
    Woke { run: String, invocation: i32 },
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

/// How often [`releasing`] pushes its event again.
///
/// Under the capacity floor, so a run that holds the only durable slot is
/// answered before the eviction manager may take it for waiting too long.
const REPUSH: Duration = Duration::from_secs(5);

/// Awaits `done`, pushing `key` now and again every [`REPUSH`] until it
/// resolves.
///
/// For a run that has only just reported it started: that tells the test the
/// handler is running, not that its wait is on the engine yet, and a push that
/// lands first answers nothing. Nothing outside the SDK can observe the
/// registration, so the push is repeated rather than timed. Seen on a 2-vCPU
/// CI runner, where a single push after the start lost the race and the run
/// was then evicted for capacity and never assigned again; reproduced locally
/// by delaying the handler's wait by three seconds.
async fn releasing<T>(client: &Client, key: &str, done: impl Future<Output = T>) -> T {
    let pushing = async {
        loop {
            harness::within(
                "pushing the releasing event",
                client.events().push(key, &json!({}), PushOpts::default()),
            )
            .await
            .expect("the event is pushed");
            tokio::time::sleep(REPUSH).await;
        }
    };
    tokio::select! {
        value = done => value,
        never = pushing => match never {},
    }
}

/// Builds `builder` and starts the worker it describes.
async fn started(builder: WorkerBuilder) -> harness::Running {
    let worker = harness::within(
        "registering the worker",
        builder.shutdown_grace(GRACE).build(),
    )
    .await
    .expect("the worker registers with the engine");
    harness::spawn(worker)
}

/// Whether this engine is new enough for `DurableContext::spawn`.
///
/// This is the SDK's own rule written a second time — `hatchet_client` gates
/// the call on [`DURABLE_SPAWN_MIN_ENGINE_VERSION`](hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION)
/// but exposes no comparison — so both sides are parsed the same way rather
/// than compared as strings, where `v0.85.0` and `v0.107.0` would sort wrong.
fn spawn_supported(engine: &harness::Engine) -> bool {
    numeric(engine.version()) >= numeric(hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION)
}

/// `"v0.107.0"` → `(0, 107, 0)`; anything unparseable sorts lowest, which
/// makes an unreadable version refuse the feature rather than claim it.
fn numeric(version: &str) -> (u64, u64, u64) {
    let core = version.strip_prefix('v').unwrap_or(version);
    let core = core.split_once('-').map_or(core, |(core, _)| core);
    let mut parts = core
        .split('.')
        .map(|part| part.parse::<u64>().unwrap_or_default());
    (
        parts.next().unwrap_or_default(),
        parts.next().unwrap_or_default(),
        parts.next().unwrap_or_default(),
    )
}

/// Polls `details` until `task_run_id` is marked evicted, and returns how long
/// that took together with the run status the engine reported at that moment.
///
/// The status is *recorded*, not asserted: the proto says an evicted task
/// stays `RUNNING` (`api-contracts/v1/workflows.proto:225`), and the spike
/// measured exactly that, but it is the engine's business and not the SDK's.
async fn evicted(client: &Client, run_id: &str, task_run_id: &str) -> (Duration, String) {
    let since = Instant::now();
    harness::within_for("the engine marks the task evicted", EVICT_LIMIT, async {
        loop {
            let details = client
                .runs()
                .details(run_id)
                .await
                .expect("the run's details can be read");
            if details
                .tasks()
                .any(|(_, task)| task.id() == task_run_id && task.is_evicted())
            {
                return (since.elapsed(), format!("{:?}", details.status()));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
}

/// Criterion 6: a durable parent starts three children in one request and
/// collects every one of their results.
///
/// The ids are read *before* anything is awaited — that is what makes the
/// fan-out observable at all — and the children are awaited one at a time on
/// purpose: every handle has been waiting since it was spawned, so a slow
/// first child must not cost the others their results.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_durable_parent_spawns_three_children_and_collects_every_result() {
    let engine = harness::engine().await;
    if !spawn_supported(engine) {
        // The gate test below is this engine's half of criterion 6.
        eprintln!(
            "skipping the durable fan-out on {}: below {}",
            engine.version(),
            hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION
        );
        return;
    }
    let namespace = harness::namespace("durable-fanout");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();
    let ran = Arc::new(AtomicUsize::new(0));

    let counter = Arc::clone(&ran);
    let child = TaskBuilder::<Value, Value>::new("child")
        .execution_timeout(EXECUTION_TIMEOUT)
        .handler(move |_ctx, input: Value| {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                let n = input["n"].as_i64().unwrap_or_default();
                Ok(json!({"doubled": n * 2, "label": format!("child-{n}")}))
            }
        });
    let parent = TaskBuilder::<Value, Value>::new("parent")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler({
            let child = child.clone();
            move |ctx, _input| {
                let (child, observed) = (child.clone(), observed.clone());
                async move {
                    let run = ctx.task_run_id().to_string();
                    let invocation = ctx.invocation_count();
                    let handles = ctx
                        .spawn_many(
                            &child,
                            &[json!({"n": 1}), json!({"n": 2}), json!({"n": 3})],
                            RunOpts::default(),
                        )
                        .await?;
                    let _ = observed.send(Seen::Spawned {
                        run,
                        invocation,
                        children: handles.iter().map(|h| h.run_id().to_string()).collect(),
                    });
                    let mut doubled = Vec::new();
                    let mut labels = Vec::new();
                    for handle in handles {
                        let output: Value = handle.result().await?;
                        doubled.push(output["doubled"].as_i64().unwrap_or_default());
                        labels.push(output["label"].as_str().unwrap_or_default().to_string());
                    }
                    Ok(json!({"sum": doubled.iter().sum::<i64>(), "labels": labels.join(",")}))
                }
            }
        });

    // One worker for both: the parent holds a `durable` slot while its
    // children hold ordinary ones, so a worker that could not run the children
    // would deadlock the parent — and the default slot count is plenty.
    let worker = started(
        client
            .worker(format!("fanout-{namespace}"))
            .slots(8)
            .register(&parent)
            .register(&child),
    )
    .await;
    let handle = harness::within(
        "triggering the durable parent",
        parent.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Spawned {
        run,
        invocation,
        children,
    } = next(
        "the parent spawning its children",
        START_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("the first thing this handler reports is the spawn");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");
    assert!(
        !run.is_empty(),
        "the observation names the parent's task run"
    );
    assert_eq!(
        children.len(),
        3,
        "three inputs, three handles: {children:?}"
    );
    assert_eq!(
        children.iter().collect::<HashSet<_>>().len(),
        3,
        "three children, three run ids: {children:?}"
    );
    assert!(
        children.iter().all(|id| !id.is_empty()),
        "the engine named every child run: {children:?}"
    );

    let output: Value = harness::within_for(
        "the parent collecting its children",
        RESTORE_LIMIT,
        handle.result(),
    )
    .await
    .expect("a durable fan-out completes");
    assert_eq!(output["sum"], json!(12), "2 + 4 + 6, and in that order");
    assert_eq!(
        output["labels"],
        json!("child-1,child-2,child-3"),
        "the handles came back in the order the inputs went out"
    );
    assert_eq!(
        ran.load(Ordering::SeqCst),
        3,
        "one child ran per input, not one per await"
    );

    worker.stop().await;
}

/// Criterion 6, the other half: on an engine below the gate the SDK refuses
/// the spawn itself, the run fails once, and the worker's durable stream is
/// untouched.
///
/// The refusal is not the interesting part — what the engine would have done
/// is take the request, start a child, and acknowledge it with an **empty**
/// run id (spike, probe E). The proof is therefore what happens *after*: the
/// same worker's next durable run sleeps and finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn spawning_on_an_engine_that_cannot_take_it_is_refused_and_the_stream_survives() {
    let engine = harness::engine().await;
    if spawn_supported(engine) {
        eprintln!("skipping the spawn gate on {}", engine.version());
        return;
    }
    let namespace = harness::namespace("durable-spawn-gate");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let child = TaskBuilder::<Value, Value>::new("child")
        .execution_timeout(EXECUTION_TIMEOUT)
        .handler(|_ctx, _input: Value| async { Ok(json!({})) });
    let reporter = observed.clone();
    let parent = TaskBuilder::<Value, Value>::new("parent")
        .execution_timeout(EXECUTION_TIMEOUT)
        // A *retryable* refusal would show as a second `Started`.
        .retries(2)
        .durable_handler({
            let child = child.clone();
            move |ctx, _input| {
                let (child, observed) = (child.clone(), reporter.clone());
                async move {
                    let _ = observed.send(Seen::Started {
                        run: ctx.task_run_id().to_string(),
                        invocation: ctx.invocation_count(),
                    });
                    let error = ctx
                        .spawn(&child, &json!({}), RunOpts::default())
                        .await
                        .expect_err("an engine below the gate refuses the spawn");
                    let _ = observed.send(Seen::Refused {
                        retryable: error.is_retryable(),
                        message: error.message().to_string(),
                    });
                    Err(error)
                }
            }
        });
    // The control, on the same worker and therefore the same durable stream.
    let sleeper = TaskBuilder::<Value, Value>::new("sleeper")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let run = ctx.task_run_id().to_string();
                let invocation = ctx.invocation_count();
                ctx.sleep_for(SLEEP).await?;
                let _ = observed.send(Seen::Woke { run, invocation });
                Ok(json!({"stream": "alive"}))
            }
        });

    let worker = started(
        client
            .worker(format!("gate-{namespace}"))
            .register(&parent)
            .register(&child)
            .register(&sleeper),
    )
    .await;
    let handle = harness::within(
        "triggering the durable parent",
        parent.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { invocation, .. } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing this handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");

    let Seen::Refused { retryable, message } =
        next("the spawn being refused", RELEASE_LIMIT, &mut observations).await
    else {
        panic!("what follows the start is the refusal");
    };
    assert!(
        !retryable,
        "the same engine would refuse it again: {message}"
    );
    assert!(
        message.contains(engine.version()),
        "the refusal names the engine it found: {message}"
    );
    assert!(
        message.contains(hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION),
        "the refusal names the minimum: {message}"
    );

    let error = harness::within_for("the refused run failing", RESTART_LIMIT, handle.result())
        .await
        .expect_err("a handler that returns the refusal fails its run");
    match &error {
        Error::RunFailed { run_id, errors } => {
            assert!(!run_id.is_empty(), "the failure names the run");
            assert_eq!(errors.len(), 1, "one task failed: {errors:?}");
            assert_eq!(errors[0].task_name, "parent");
            assert!(
                errors[0]
                    .message
                    .contains(hatchet_client::DURABLE_SPAWN_MIN_ENGINE_VERSION),
                "the gate's own wording reaches the caller: {:?}",
                errors[0].message
            );
        }
        other => panic!("expected Error::RunFailed, got {other:?}"),
    }

    // The stream survived: the same worker's next durable run parks on the
    // engine for six seconds and comes back with its answer.
    let sleeping = harness::within(
        "triggering the durable sleeper",
        sleeper.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");
    let Seen::Woke {
        run: slept,
        invocation,
    } = next(
        "the durable sleeper waking after the refusal",
        RESTART_LIMIT,
        &mut observations,
    )
    .await
    else {
        // A `Started` here would be the parent being retried, which the next
        // assertion would have caught anyway.
        panic!("the next observation is the sleeper waking");
    };
    assert!(!slept.is_empty(), "the observation names the sleeper's run");
    assert_eq!(invocation, 1, "the sleeper needed no replay");
    let output: Value = harness::within_for(
        "the durable sleeper finishing after the refusal",
        RESTART_LIMIT,
        sleeping.result(),
    )
    .await
    .expect("a refused spawn costs the worker's durable stream nothing");
    assert_eq!(output, json!({"stream": "alive"}));

    // Non-retryable: `retries(2)` would otherwise have shown as more attempts
    // of the parent.
    let seen = drained(&mut observations);
    assert!(
        !seen
            .iter()
            .any(|entry| matches!(entry, Seen::Started { invocation, .. } if *invocation > 1)),
        "the gate's refusal is not retried: {seen:?}"
    );

    worker.stop().await;
}

/// Criterion 6b: a replayed spawn is handed **the same child run**, and the
/// child is not started a second time.
///
/// The parent spawns, then sleeps; its worker is taken down in the middle of
/// the sleep and a fresh one started, so the second attempt replays from the
/// top and reaches the same spawn again. The load-bearing proof is a value —
/// the child's run id, recorded by the first attempt and compared against the
/// second's — with the child's own counter as the control: a replay that
/// really started a new child would have run it twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_replayed_spawn_is_handed_the_same_child_run() {
    let engine = harness::engine().await;
    if !spawn_supported(engine) {
        eprintln!("skipping the spawn replay on {}", engine.version());
        return;
    }
    let namespace = harness::namespace("durable-spawn-replay");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();
    let ran = Arc::new(AtomicUsize::new(0));

    let counter = Arc::clone(&ran);
    let child = TaskBuilder::<Value, Value>::new("child")
        .execution_timeout(EXECUTION_TIMEOUT)
        .handler(move |_ctx, input: Value| {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"doubled": input["n"].as_i64().unwrap_or_default() * 2}))
            }
        });
    let parent = TaskBuilder::<Value, Value>::new("parent")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler({
            let child = child.clone();
            move |ctx, _input| {
                let (child, observed) = (child.clone(), observed.clone());
                async move {
                    let run = ctx.task_run_id().to_string();
                    let invocation = ctx.invocation_count();
                    let _ = observed.send(Seen::Started {
                        run: run.clone(),
                        invocation,
                    });
                    let handle = ctx
                        .spawn(&child, &json!({"n": 7}), RunOpts::default())
                        .await?;
                    let _ = observed.send(Seen::Spawned {
                        run: run.clone(),
                        invocation,
                        children: vec![handle.run_id().to_string()],
                    });
                    ctx.sleep_for(SLEEP).await?;
                    let _ = observed.send(Seen::Woke { run, invocation });
                    let output: Value = handle.result().await?;
                    Ok(json!({"child": output, "invocation": invocation}))
                }
            }
        });

    let first = started(
        client
            .worker(format!("first-{namespace}"))
            .slots(8)
            .register(&parent)
            .register(&child),
    )
    .await;
    let handle = harness::within(
        "triggering the durable parent",
        parent.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run, invocation } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing this handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");
    let Seen::Spawned {
        run: spawning,
        children,
        invocation,
    } = next("the first spawn", RELEASE_LIMIT, &mut observations).await
    else {
        panic!("what follows the start is the spawn");
    };
    assert_eq!(invocation, 1);
    assert_eq!(spawning, run, "this run's spawn");
    let spawned = children
        .first()
        .cloned()
        .expect("one input, one child run id");
    assert!(!spawned.is_empty(), "the engine named the child run");

    // Down it goes *while the sleep is pending*, so the next attempt replays
    // through the spawn.
    first.stop().await;
    let second = started(
        client
            .worker(format!("second-{namespace}"))
            .slots(8)
            .register(&parent)
            .register(&child),
    )
    .await;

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
    assert_eq!(invocation, 2, "a re-assignment is the next invocation");

    let Seen::Spawned {
        run: spawning,
        children,
        invocation,
    } = next("the replayed spawn", RELEASE_LIMIT, &mut observations).await
    else {
        panic!("the replay reaches the same spawn");
    };
    assert_eq!(invocation, 2);
    assert_eq!(spawning, run, "still this run's spawn");
    // The proof, and it is not a timing one: the replay was handed the run the
    // first attempt started.
    assert_eq!(
        children,
        vec![spawned.clone()],
        "the replay was handed the same child run"
    );

    let output: Value = harness::within_for(
        "the replayed parent finishing",
        RESTART_LIMIT,
        handle.result(),
    )
    .await
    .expect("the replayed parent completes");
    assert_eq!(output["child"], json!({"doubled": 14}));
    assert_eq!(
        output["invocation"],
        json!(2),
        "the attempt that finished is the replay"
    );
    assert_eq!(
        ran.load(Ordering::SeqCst),
        1,
        "the child ran once across both attempts"
    );

    second.stop().await;
}

/// Criterion 7: a wait past its TTL is handed back to the engine, and the run
/// comes back when what it was waiting for happens.
///
/// The eviction is read from the *engine's* side — `details()` — rather than
/// from the worker's logs, and the return is read from the handler's side: the
/// same task run, a new invocation, and the event's own body in the output.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_wait_past_its_ttl_is_evicted_and_comes_back_when_the_event_arrives() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("durable-eviction-ttl");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let approve = TaskBuilder::<Value, Value>::new("approve")
        .execution_timeout(EXECUTION_TIMEOUT)
        .eviction_policy(EvictionPolicy::ttl(TTL))
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::Started {
                    run: ctx.task_run_id().to_string(),
                    invocation: ctx.invocation_count(),
                });
                let event = ctx.wait_for_event("approve").await?;
                Ok(json!({"invocation": ctx.invocation_count(), "by": event.payload["by"]}))
            }
        });

    let worker = started(
        client
            .worker(format!("evicting-{namespace}"))
            .durable_slots(1)
            .register(&approve),
    )
    .await;
    let handle = harness::within(
        "triggering the durable run",
        approve.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run, invocation } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing this handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");

    let (took, status) = evicted(&client, handle.id(), &run).await;
    eprintln!(
        "TTL eviction on {}: seen after {took:?}, run status {status}",
        engine.version()
    );

    // And the return: the event releases the wait, the engine hands the task
    // out again, and the handler runs from the top with a new invocation.
    let pushed = Instant::now();
    harness::within(
        "pushing the event",
        client
            .events()
            .push("approve", &json!({"by": "ops"}), PushOpts::default()),
    )
    .await
    .expect("the event is pushed");

    let Seen::Started {
        run: again,
        invocation: second,
    } = next(
        "the evicted task being assigned again",
        RESTORE_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("an evicted task that is assigned again starts from the top");
    };
    assert_eq!(again, run, "the same task run came back");
    assert_eq!(second, 2, "a re-assignment is the next invocation");
    eprintln!(
        "re-assignment after the event on {}: {:?}",
        engine.version(),
        pushed.elapsed()
    );

    let output: Value =
        harness::within_for("the restored run finishing", RESTORE_LIMIT, handle.result())
            .await
            .expect("the run that was evicted finishes once its wait is released");
    assert_eq!(output["by"], json!("ops"), "the event's body reached it");
    assert!(
        output["invocation"].as_i64().unwrap_or_default() >= 2,
        "the attempt that finished is a replay: {output}"
    );

    worker.stop().await;
}

/// Criterion 8: one durable slot holds two runs only when a policy lets the
/// waiting one go.
///
/// Both halves are in the same test on purpose. The control — no policy — is
/// what makes "the second run started" mean something: without one the second
/// run cannot start at all while the first holds the slot, and the first
/// having started in the same window is what makes *that* a fact rather than a
/// slow engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn one_durable_slot_holds_two_runs_only_when_a_policy_lets_the_waiting_one_go() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("durable-capacity");
    let client = engine.client(&namespace);

    // A. The control: no policy, one durable slot, two runs.
    let (patient_observed, mut patient) = mpsc::unbounded_channel();
    let patient_task = TaskBuilder::<Value, Value>::new("patient")
        .execution_timeout(EXECUTION_TIMEOUT)
        .durable_handler(move |ctx, _input| {
            let observed = patient_observed.clone();
            async move {
                let _ = observed.send(Seen::Started {
                    run: ctx.task_run_id().to_string(),
                    invocation: ctx.invocation_count(),
                });
                ctx.wait_for_event("release-control").await?;
                Ok(json!({"released": true}))
            }
        });
    let control = started(
        client
            .worker(format!("patient-{namespace}"))
            .durable_slots(1)
            .register(&patient_task),
    )
    .await;
    let first = harness::within(
        "triggering the first control run",
        patient_task.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");
    let second = harness::within(
        "triggering the second control run",
        patient_task.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run: holder, .. } =
        next("the first control run starting", START_LIMIT, &mut patient).await
    else {
        panic!("a durable handler reports that it started");
    };
    // Well past the capacity floor and a dozen manager ticks: with no policy
    // anywhere on this worker there is no manager at all, and nothing gives.
    tokio::time::sleep(CAPACITY_FLOOR * 2).await;
    let waiting = drained(&mut patient);
    assert!(
        waiting.is_empty(),
        "the second run cannot start while the first holds the only durable slot: {waiting:?}"
    );

    // ...and the slot is not stuck either: release the first and the second
    // gets it.
    // Re-pushed until the run finishes, for the same reason as `releasing`'s
    // doc: a slow runner can still be registering the wait.
    let _: Value = releasing(&client, "release-control", async {
        harness::within_for(
            "the first control run finishing",
            RESTORE_LIMIT,
            first.result(),
        )
        .await
        .expect("the released run completes")
    })
    .await;
    let Seen::Started {
        run: next_holder, ..
    } = next(
        "the second control run starting once the slot is free",
        RESTORE_LIMIT,
        &mut patient,
    )
    .await
    else {
        panic!("a durable handler reports that it started");
    };
    assert_ne!(next_holder, holder, "the slot went to the other run");
    // The second run registers its own wait after that push, so it needs one
    // of its own — pushed until it lands, since the start is no proof the wait
    // is on the engine yet.
    let _: Value = releasing(
        &client,
        "release-control",
        harness::within_for(
            "the second control run finishing",
            RESTORE_LIMIT,
            second.result(),
        ),
    )
    .await
    .expect("the released run completes");
    control.stop().await;

    // B. The same shape with a policy that allows capacity eviction and
    //    nothing else: a TTL nothing here can reach, so an eviction under it
    //    can only be the capacity rule firing.
    let (observed, mut observations) = mpsc::unbounded_channel();
    let sheddable = TaskBuilder::<Value, Value>::new("sheddable")
        .execution_timeout(EXECUTION_TIMEOUT)
        .eviction_policy(EvictionPolicy::ttl(UNREACHABLE_TTL).allow_capacity_eviction(true))
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::Started {
                    run: ctx.task_run_id().to_string(),
                    invocation: ctx.invocation_count(),
                });
                ctx.wait_for_event("release-shed").await?;
                Ok(json!({"released": true}))
            }
        });
    let worker = started(
        client
            .worker(format!("shedding-{namespace}"))
            .durable_slots(1)
            .register(&sheddable),
    )
    .await;
    let a = harness::within(
        "triggering the first sheddable run",
        sheddable.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");
    let b = harness::within(
        "triggering the second sheddable run",
        sheddable.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started {
        run: first_id,
        invocation,
    } = next(
        "the first sheddable run starting",
        START_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("a durable handler reports that it started");
    };
    assert_eq!(invocation, 1);
    let shed = Instant::now();
    let Seen::Started { run: second_id, .. } = next(
        "the waiting run being shed so the other can start",
        EVICT_LIMIT + RESTORE_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("a durable handler reports that it started");
    };
    assert_ne!(
        second_id, first_id,
        "the slot the waiting run was holding went to the other run"
    );
    assert!(
        shed.elapsed() >= CAPACITY_FLOOR,
        "the capacity rule waits its floor out first: {:?}",
        shed.elapsed()
    );
    eprintln!(
        "capacity eviction on {}: the slot changed hands after {:?}",
        engine.version(),
        shed.elapsed()
    );

    // Both finish: the one that kept the slot and the one that was shed, each
    // replaying its wait and finding it already answered. B has only just
    // started, so the event is pushed until both are done (see `releasing`): a
    // push that beat B's wait onto the engine would answer only A's, and B
    // would be shed for capacity with nothing ever coming back for it.
    releasing(&client, "release-shed", async {
        let _: Value = harness::within_for("run A finishing", RESTORE_LIMIT, a.result())
            .await
            .expect("the run that was shed comes back and completes");
        let _: Value = harness::within_for("run B finishing", RESTORE_LIMIT, b.result())
            .await
            .expect("the run that kept the slot completes");
    })
    .await;

    worker.stop().await;
}

/// `RunsClient::restore_evicted` brings an evicted task back *before* what it
/// was waiting for has happened.
///
/// That is the whole difference from criterion 7, and the reason the call
/// exists: nothing about the run's wait has changed, so an engine that only
/// re-assigned on a completed wait would leave it where it is. The control is
/// in the same test — the restored attempt parks again, and only the event
/// finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn restoring_an_evicted_task_brings_it_back_before_its_wait_is_released() {
    let engine = harness::engine().await;
    if engine.version() != "v0.107.0" {
        // Scoped to the newest supported engine; the spike measured the same
        // ~20 ms re-assignment on v0.80.0, which is recorded in the plan.
        eprintln!("skipping the restore round trip on {}", engine.version());
        return;
    }
    let namespace = harness::namespace("durable-restore");
    let client = engine.client(&namespace);
    let (observed, mut observations) = mpsc::unbounded_channel();

    let approve = TaskBuilder::<Value, Value>::new("approve")
        .execution_timeout(EXECUTION_TIMEOUT)
        .eviction_policy(EvictionPolicy::ttl(TTL))
        .durable_handler(move |ctx, _input| {
            let observed = observed.clone();
            async move {
                let _ = observed.send(Seen::Started {
                    run: ctx.task_run_id().to_string(),
                    invocation: ctx.invocation_count(),
                });
                let event = ctx.wait_for_event("restore-me").await?;
                Ok(json!({"invocation": ctx.invocation_count(), "by": event.payload["by"]}))
            }
        });

    let worker = started(
        client
            .worker(format!("restoring-{namespace}"))
            .durable_slots(1)
            .register(&approve),
    )
    .await;
    let handle = harness::within(
        "triggering the durable run",
        approve.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    let Seen::Started { run, invocation } =
        next("the durable task starting", START_LIMIT, &mut observations).await
    else {
        panic!("the first thing this handler reports is that it started");
    };
    assert_eq!(invocation, 1, "the first attempt is invocation 1");
    let (took, status) = evicted(&client, handle.id(), &run).await;
    eprintln!("TTL eviction before a restore: seen after {took:?}, run status {status}");

    // Nothing has happened to the wait: only the call below can bring it back.
    let restored = Instant::now();
    let requeued = harness::within(
        "restoring the evicted task",
        client.runs().restore_evicted(&run),
    )
    .await
    .expect("the engine takes the restore");
    let Seen::Started {
        run: again,
        invocation: second,
    } = next(
        "the restored task being assigned again",
        RELEASE_LIMIT,
        &mut observations,
    )
    .await
    else {
        panic!("a restored task starts from the top");
    };
    assert_eq!(again, run, "the same task run came back");
    assert_eq!(second, 2, "a re-assignment is the next invocation");
    eprintln!(
        "restore_evicted returned {requeued} and the task was assigned again after {:?}",
        restored.elapsed()
    );

    // And it parked again rather than finishing: nothing has answered its
    // wait yet.
    if let Ok(result) = tokio::time::timeout(Duration::from_secs(5), handle.result()).await {
        panic!("the restored attempt did not park on its event: {result:?}");
    }

    harness::within(
        "pushing the event",
        client
            .events()
            .push("restore-me", &json!({"by": "ops"}), PushOpts::default()),
    )
    .await
    .expect("the event is pushed");
    let output: Value =
        harness::within_for("the restored run finishing", RESTORE_LIMIT, handle.result())
            .await
            .expect("the restored run finishes once its wait is released");
    assert_eq!(output["by"], json!("ops"), "the event's body reached it");
    assert!(
        output["invocation"].as_i64().unwrap_or_default() >= 2,
        "the attempt that finished is a replay: {output}"
    );

    worker.stop().await;
}
