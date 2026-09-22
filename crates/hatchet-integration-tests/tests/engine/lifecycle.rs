//! How a worker starts, stops and reaches back into the engine while a run is
//! under way: graceful shutdown (criterion 9) and the handful of questions H7
//! left for a real engine to answer.

use std::{sync::Arc, time::Duration};

use hatchet_client::{Context, RunOpts, TaskBuilder, TaskError, Workflow};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Held {
    label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Released {
    label: String,
}

/// How long the shutdown test watches the worker stay up before it opens the
/// gate. Short — it only has to outlast the round trip of `Unsubscribe`.
const WATCH: Duration = Duration::from_secs(3);

/// Criterion 9: `shutdown()` during a run does not abandon it. The worker
/// keeps going until the handler is done, and the caller waiting on that run
/// gets its output.
///
/// This is also the evidence for the carried-over question about our shutdown
/// order. The SDK unsubscribes *first* and drains afterwards, where today's
/// Python SDK drains first; the worry was that an engine might take
/// `Unsubscribe` as leave to reassign whatever that worker still holds. It
/// does not: the run in flight is still the shutting-down worker's, and it is
/// the output *this* handler produced that reaches the caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn graceful_shutdown_finishes_the_run_in_flight() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("graceful-shutdown");
    let client = engine.client(&namespace);

    let (started, mut starts) = mpsc::unbounded_channel();
    let gate = Arc::new(Notify::new());
    let opened = Arc::clone(&gate);
    let gated = TaskBuilder::<Held, Released>::new("gated").handler(move |_ctx, input: Held| {
        let started = started.clone();
        let gate = Arc::clone(&gate);
        async move {
            let _ = started.send(());
            gate.notified().await;
            Ok(Released { label: input.label })
        }
    });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&gated)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    // The caller is a task of its own so that what it is told can be checked
    // too — a shutdown that swallowed the result would still let the worker
    // stop cleanly.
    let caller = tokio::spawn({
        let client = client.clone();
        let gated = gated.clone();
        async move {
            gated
                .run(
                    &client,
                    &Held {
                        label: "in flight".to_string(),
                    },
                    RunOpts::default(),
                )
                .await
        }
    });

    harness::within("the gated handler starting", starts.recv())
        .await
        .expect("the handler reports before the channel closes");

    running.ask_to_stop();
    tokio::time::sleep(WATCH).await;
    assert!(
        !running.has_stopped(),
        "the worker stopped while a run was still in flight"
    );

    opened.notify_one();

    running.wait().await;

    let released = harness::within("the caller's result", caller)
        .await
        .expect("the caller does not panic")
        .expect("the run in flight succeeds");
    assert_eq!(released.label, "in flight");
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Note {
    text: String,
}

/// Carry-over (a): `execution_timeout` is optional. H7 left the empty
/// `timeout` field on `CreateTaskOpts` untested against a real engine — an
/// engine that insisted on a duration string would reject the declaration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_task_without_an_execution_timeout_runs() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("no-timeout");
    let client = engine.client(&namespace);

    let untimed = TaskBuilder::<Note, Note>::new("untimed")
        .handler(|_ctx, input: Note| async move { Ok(input) });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&untimed)
            .build(),
    )
    .await
    .expect("a task without an execution timeout is accepted");
    let running = harness::spawn(worker);

    let note = Note {
        text: "no deadline of its own".to_string(),
    };
    let echoed = harness::within(
        "the untimed run",
        untimed.run(&client, &note, RunOpts::default()),
    )
    .await
    .expect("the run succeeds");
    assert_eq!(echoed, note);

    running.stop().await;
}

/// Carry-over (b): a cron trigger without a `cron_input`.
///
/// Its own test, its own workflow and its own namespace, because a rejected
/// declaration fails the whole `PutWorkflow` — mixed into another test it
/// would take that test's subject down with it and say nothing about why.
///
/// Nothing runs here: the expression is midnight on the first of January, and
/// what is under test is whether the engine accepts the registration at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_cron_workflow_without_a_cron_input_registers() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("cron-without-input");
    let client = engine.client(&namespace);

    let yearly = Workflow::new("yearly").cron("0 0 1 1 *").task(
        &TaskBuilder::<Note, Note>::new("chime")
            .handler(|_ctx, input: Note| async move { Ok(input) }),
    );

    let worker = harness::within(
        "registering a cron workflow with no cron input",
        client
            .worker(format!("worker-{namespace}"))
            .slots(1)
            .register(&yearly)
            .build(),
    )
    .await
    .expect("a cron trigger without a cron input is accepted");
    harness::spawn(worker).stop().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Seed {
    tag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Spawned {
    first: String,
    again: String,
    other: String,
}

/// Carry-over (c): the engine deduplicates children by `child_key`.
///
/// Two spawns under one key give one run; a third under another key gives a
/// second. That is what makes a retried parent safe to re-run: it spawns the
/// same children again and gets the same runs back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn the_same_child_key_spawns_one_run() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("child-key");
    let client = engine.client(&namespace);

    let child = TaskBuilder::<Seed, Seed>::new("child")
        .handler(|_ctx, input: Seed| async move { Ok(input) });
    let spawned = child.clone();
    let parent =
        TaskBuilder::<Seed, Spawned>::new("parent").handler(move |ctx: Context, input: Seed| {
            let child = spawned.clone();
            async move {
                let keyed = RunOpts::default().child_key("one");
                let spawn = async |opts| {
                    ctx.spawn(&child, &input, opts)
                        .await
                        .map_err(|error| TaskError::non_retryable(format!("spawn: {error}")))
                };
                Ok(Spawned {
                    first: spawn(keyed.clone()).await?,
                    again: spawn(keyed).await?,
                    other: spawn(RunOpts::default().child_key("two")).await?,
                })
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&parent)
            .register(&child)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let spawned = harness::within(
        "the spawning run",
        parent.run(
            &client,
            &Seed {
                tag: "seed".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the run succeeds");

    assert_eq!(
        spawned.first, spawned.again,
        "the same child key must name the same run"
    );
    assert_ne!(
        spawned.first, spawned.other,
        "a different child key must start a run of its own"
    );

    running.stop().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Item {
    index: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Doubled {
    index: u32,
    doubled: u32,
}

/// Carry-over (d): `run_many` hands back handles in input order, and each one
/// really is the handle for *its* input.
///
/// The engine answers `BulkTriggerWorkflow` with a list of ids, and pairing
/// those with the inputs by position is only right if the engine keeps the
/// order. Distinct inputs are what makes a shuffle visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn run_many_pairs_every_handle_with_its_own_input() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("run-many");
    let client = engine.client(&namespace);

    let double =
        TaskBuilder::<Item, Doubled>::new("double").handler(|_ctx, input: Item| async move {
            Ok(Doubled {
                index: input.index,
                doubled: input.index * 2,
            })
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(5)
            .register(&double)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let inputs: Vec<Item> = [11, 22, 33, 44, 55]
        .into_iter()
        .map(|index| Item { index })
        .collect();
    let handles = harness::within(
        "triggering five runs",
        double.run_many(
            &client,
            inputs
                .iter()
                .map(|input| (input.clone(), RunOpts::default())),
        ),
    )
    .await
    .expect("the bulk trigger succeeds");
    assert_eq!(handles.len(), inputs.len(), "one handle per input");

    for (position, (handle, input)) in handles.iter().zip(&inputs).enumerate() {
        let doubled = harness::within("a bulk-triggered run", handle.result())
            .await
            .expect("the run succeeds");
        assert_eq!(
            doubled,
            Doubled {
                index: input.index,
                doubled: input.index * 2,
            },
            "handle {position} ({}) answered for the wrong input",
            handle.id()
        );
    }

    running.stop().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Occupier {
    hold: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Occupied {
    held: bool,
}

/// How long the tripwire below waits for a second run while the first still
/// holds the worker's only slot. It is not a budget for the engine to be
/// quick in: the probing that produced this test watched for 90 seconds and
/// saw nothing, then saw the second run start 77 ms after the first ended.
const SLOT_TRIPWIRE: Duration = Duration::from_secs(20);

/// Carry-over (e): what `release_slot` does on a real engine.
///
/// The assumption in [`Context::release_slot`]'s own documentation was that
/// giving the slot back lets the worker start another run at once. Half of
/// that holds: the call round-trips and the local slot is freed (the runner's
/// unit tests cover that half). The other half does not — `hatchet-lite`
/// answers `ReleaseSlot` with `OK` and still will not assign this worker
/// another run until the releasing run itself ends. See the report for the
/// timings.
///
/// So this test asserts what is, and is written to fail loudly if that ever
/// changes: if a second run *does* start while the first holds the slot, the
/// engine has begun honouring the release and both this test and the doc
/// comment want rewriting. One slot is the whole point — on a worker with
/// two, a second run would prove nothing either way.
///
/// Re-confirmed against v0.107.0 during P4 (2026-09-22): the same behaviour
/// holds, so this carry-over is closed for both supported engine versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn release_slot_is_accepted_but_does_not_free_the_worker() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("release-slot");
    let client = engine.client(&namespace);

    let (started, mut starts) = mpsc::unbounded_channel();
    let gate = Arc::new(Notify::new());
    let opened = Arc::clone(&gate);
    let occupy = TaskBuilder::<Occupier, Occupied>::new("occupy").handler(
        move |ctx: Context, input: Occupier| {
            let started = started.clone();
            let gate = Arc::clone(&gate);
            async move {
                if !input.hold {
                    let _ = started.send("the second run started");
                    return Ok(Occupied { held: false });
                }
                // The engine has to accept this: a failure here is an SDK
                // problem, not a scheduling observation.
                ctx.release_slot()
                    .await
                    .map_err(|error| TaskError::non_retryable(format!("release_slot: {error}")))?;
                let _ = started.send("the first run gave its slot back");
                gate.notified().await;
                Ok(Occupied { held: true })
            }
        },
    );

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(1)
            .register(&occupy)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let holding = harness::within(
        "triggering the holding run",
        occupy.run_no_wait(&client, &Occupier { hold: true }, RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    assert_eq!(
        harness::within("the holding handler giving its slot back", starts.recv())
            .await
            .expect("the handler reports before the channel closes"),
        "the first run gave its slot back",
        "release_slot is accepted by the engine"
    );

    let second = harness::within(
        "triggering the second run",
        occupy.run_no_wait(&client, &Occupier { hold: false }, RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");

    if let Ok(Some(message)) = tokio::time::timeout(SLOT_TRIPWIRE, starts.recv()).await {
        panic!(
            "{message}: this engine now honours ReleaseSlot, so \
             Context::release_slot's documentation and this test are out of date"
        );
    }

    // And the queued run really was only waiting for the slot: it goes the
    // moment the first handler returns.
    opened.notify_one();
    assert_eq!(
        harness::within("the holding run's result", holding.result())
            .await
            .expect("the held run succeeds once it is let go"),
        Occupied { held: true }
    );
    assert_eq!(
        harness::within(
            "the second run, once the slot is really free",
            second.result()
        )
        .await
        .expect("the second run succeeds"),
        Occupied { held: false }
    );

    running.stop().await;
}
