//! Reading a run's output stream against a real engine (P5 criteria 6 and
//! 7).
//!
//! How these tests avoid guessing:
//!
//! - what the handler published is reported through an mpsc channel of the
//!   test's own, never inferred from timing;
//! - every per-run fact is paired with the run id that produced it;
//! - every negative claim sits beside a control that must have been
//!   observable in the same window;
//! - every await is bounded by `harness::within`/`within_for`;
//! - `event_index` arrives on both supported engines (Task 0 conclusion R1),
//!   so order is asserted the same way on both — no version branch.

use std::time::Duration;

use hatchet_client::{Context, RunOpts, StreamChunk, TaskBuilder, TaskError};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    label: String,
    chunks: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Done {
    pushed: usize,
}

/// How long the whole hundred-chunk exchange is given. Far past the
/// five-second floor for anything time-sensitive, and past the dozen
/// seconds v0.80.0 can take to place a run's first task.
const STREAM_BUDGET: Duration = Duration::from_secs(90);

/// How long the handler waits before its first chunk, so the subscription
/// opened after the trigger is comfortably in place. This is the margin
/// Task 0 conclusion R5 measured (the +4 s race lost chunk 0 on v0.80.0); it
/// is not a guess.
const WARM_UP: Duration = Duration::from_secs(5);

/// The task these tests trigger: it waits, then publishes `chunks`
/// numbered chunks as fast as it can.
fn emitter(published: mpsc::UnboundedSender<(String, String)>) -> hatchet_client::Task<Job, Done> {
    TaskBuilder::<Job, Done>::new("emit")
        .execution_timeout(Duration::from_secs(120))
        .handler(move |ctx: Context, input: Job| {
            let published = published.clone();
            async move {
                tokio::time::sleep(WARM_UP).await;
                for n in 0..input.chunks {
                    ctx.put_stream(format!("{}-{n}", input.label))
                        .await
                        .map_err(|error| TaskError::new(error.to_string()))?;
                }
                // The run id is not knowable here, but the task run id is
                // — and that is what a chunk carries.
                let _ = published.send((input.label.clone(), ctx.task_run_id().to_string()));
                Ok(Done {
                    pushed: input.chunks,
                })
            }
        })
}

/// Criterion 6: a handler publishes a hundred chunks and the trigger side
/// receives all hundred, in order — both supported engines send
/// `event_index` (R1), so the SDK's own reordering makes this hold whatever
/// the engine's own delivery order was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_hundred_chunks_all_reach_the_trigger_side() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("stream-hundred");
    let client = engine.client(&namespace);
    let (published, mut publishes) = mpsc::unbounded_channel::<(String, String)>();
    let emit = emitter(published);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&emit)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let run = harness::within(
        "triggering the run",
        emit.run_no_wait(
            &client,
            &Job {
                label: "chunk".to_string(),
                chunks: 100,
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");
    // Opened straight after the trigger; the handler's WARM_UP is what
    // makes that safe here (Task 0 conclusion R5).
    let mut chunks = harness::within("opening the output stream", run.stream())
        .await
        .expect("the subscription opens");

    let mut received: Vec<StreamChunk> = Vec::new();
    while received.len() < 100 {
        let chunk = harness::within_for("the next chunk", STREAM_BUDGET, chunks.next())
            .await
            .expect("the stream ended before all hundred chunks arrived")
            .expect("a chunk rather than a stream error");
        received.push(chunk);
    }

    // Every chunk belongs to this run and to the task run the handler
    // reported — paired by id, not counted.
    let (_, task_run_id) = harness::within("the handler reporting", publishes.recv())
        .await
        .expect("the handler published");
    assert!(
        received
            .iter()
            .all(|chunk| chunk.run_id == run.id() && chunk.task_run_id == task_run_id),
        "chunks from somewhere else: {:?}",
        received
            .iter()
            .filter(|chunk| chunk.run_id != run.id())
            .collect::<Vec<_>>(),
    );

    // All hundred, whatever order they came in.
    let mut payloads: Vec<&str> = received
        .iter()
        .map(|chunk| chunk.payload.as_str())
        .collect();
    payloads.sort_by_key(|payload| {
        payload
            .rsplit_once('-')
            .and_then(|(_, n)| n.parse::<usize>().ok())
            .expect("every payload carries its number")
    });
    let expected: Vec<String> = (0..100).map(|n| format!("chunk-{n}")).collect();
    assert_eq!(payloads, expected, "every chunk arrived exactly once");

    // And in order — the SDK reorders by `event_index`, which both engines
    // send (Task 0 conclusion R1), so this holds regardless of the engine's
    // own delivery order.
    let in_arrival_order: Vec<&str> = received
        .iter()
        .map(|chunk| chunk.payload.as_str())
        .collect();
    assert_eq!(in_arrival_order, expected, "delivered in index order");

    running.stop().await;
}

/// Criterion 7 and the race-free pattern in one: the subscription is opened
/// by metadata **before** anything is triggered, and two runs' chunks
/// arrive on it, told apart by `run_id`.
///
/// The control is the run-id subscription on one of the same runs: if the
/// metadata subscription sees nothing while the control sees chunks, the
/// difference would be the engine's and not the runs'. Task 0's corrected
/// Probe D found metadata subscription works on both supported engines
/// (R3), so both halves are asserted directly, on both engines — no gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_metadata_subscription_opened_before_the_trigger_sees_both_runs() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("stream-metadata");
    let client = engine.client(&namespace);
    let (published, mut publishes) = mpsc::unbounded_channel::<(String, String)>();
    let emit = emitter(published);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&emit)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    // A tag no other test uses, so the subscription cannot match anything
    // this test did not trigger.
    let tag = namespace.clone();
    let mut chunks = harness::within(
        "opening the metadata subscription",
        client.runs().stream_by_metadata("job", &tag),
    )
    .await
    .expect("the subscription opens");

    // Both runs are triggered *concurrently*, not one after another, and run
    // one's control subscription is opened on the same task as its own
    // trigger rather than after both. A metadata subscription hangs up once
    // every run it has seen match is done (R3/R4) — not once every run that
    // will ever match is done — so a sequential "trigger one, then trigger
    // two" leaves a window in which a busy engine can finish and hang up on
    // run one before run two is even triggered, ending the subscription with
    // only half the chunks. Firing them together does not close that window;
    // it narrows it to the skew between the two triggers landing, against the
    // emitter's own five-second WARM_UP before any run can publish or finish
    // (the same margin `a_hundred_chunks_all_reach_the_trigger_side` relies
    // on).
    let job_one = Job {
        label: "one".to_string(),
        chunks: 3,
    };
    let job_two = Job {
        label: "two".to_string(),
        chunks: 3,
    };
    let (one, two) = harness::within("triggering both runs", async {
        tokio::join!(
            async {
                let run = emit
                    .run_no_wait(
                        &client,
                        &job_one,
                        RunOpts::default().metadata("job", tag.as_str()),
                    )
                    .await?;
                // The control: the same run, subscribed to by id. It is the
                // run-id half of the comparison — if the metadata
                // subscription saw nothing while this saw chunks, the
                // difference would be the engine's and not the runs'.
                let control = run.stream().await?;
                Ok::<_, hatchet_client::Error>((run, control))
            },
            emit.run_no_wait(
                &client,
                &job_two,
                RunOpts::default().metadata("job", tag.as_str()),
            ),
        )
    })
    .await;
    let (run_one, mut control) = one.expect("the trigger and its control subscription succeed");
    let runs = vec![
        ("one", run_one),
        ("two", two.expect("the trigger succeeds")),
    ];

    // Both handlers publish; the ids they report are how the chunks are
    // matched, rather than counted.
    let mut reported = Vec::new();
    while reported.len() < 2 {
        reported.push(
            harness::within_for("a handler publishing", STREAM_BUDGET, publishes.recv())
                .await
                .expect("the handler published"),
        );
    }

    // The control first: it proves the runs really produced output.
    let control_chunk =
        harness::within_for("a chunk on the control", STREAM_BUDGET, control.next())
            .await
            .expect("the control stream ended early")
            .expect("a chunk rather than a stream error");
    assert_eq!(control_chunk.run_id, runs[0].1.id());

    // Six chunks, three from each run — collected by run id.
    let mut by_run: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    while by_run.values().map(Vec::len).sum::<usize>() < 6 {
        let chunk = harness::within_for("the next metadata chunk", STREAM_BUDGET, chunks.next())
            .await
            .expect("the metadata stream ended early")
            .expect("a chunk rather than a stream error");
        by_run.entry(chunk.run_id).or_default().push(chunk.payload);
    }
    for (label, run) in &runs {
        let mine = by_run
            .get(run.id())
            .unwrap_or_else(|| panic!("no chunks for the {label} run ({})", run.id()));
        assert_eq!(
            mine,
            &(0..3).map(|n| format!("{label}-{n}")).collect::<Vec<_>>(),
        );
    }

    running.stop().await;
}

/// What a subscription opened *after* the trigger misses, measured rather
/// than assumed — and the pattern that does not miss it, side by side.
///
/// The handler publishes its first chunk the moment it starts, so the
/// window is real. Whichever way this comes out, it is what the rustdoc on
/// `RunsClient::stream` says, and this test is what keeps the two
/// together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn subscribing_before_the_trigger_is_the_way_not_to_miss_the_first_chunk() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("stream-race");
    let client = engine.client(&namespace);
    let (published, mut publishes) = mpsc::unbounded_channel::<(String, String)>();
    // No warm-up: this task publishes as it starts.
    let eager = TaskBuilder::<Job, Done>::new("eager")
        .execution_timeout(Duration::from_secs(120))
        .handler(move |ctx: Context, input: Job| {
            let published = published.clone();
            async move {
                for n in 0..input.chunks {
                    ctx.put_stream(format!("{}-{n}", input.label))
                        .await
                        .map_err(|error| TaskError::new(error.to_string()))?;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                let _ = published.send((input.label.clone(), ctx.task_run_id().to_string()));
                Ok(Done {
                    pushed: input.chunks,
                })
            }
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&eager)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let tag = namespace.clone();
    // The race-free half: listening before there is anything to listen to.
    let mut early = harness::within(
        "opening the metadata subscription",
        client.runs().stream_by_metadata("job", &tag),
    )
    .await
    .expect("the subscription opens");

    let run = harness::within(
        "triggering the run",
        eager.run_no_wait(
            &client,
            &Job {
                label: "eager".to_string(),
                chunks: 6,
            },
            RunOpts::default().metadata("job", tag.as_str()),
        ),
    )
    .await
    .expect("the trigger succeeds");
    // The racy half: opened after the trigger, as `RunHandle::stream` must
    // be.
    let mut late = harness::within("opening the run subscription", run.stream())
        .await
        .expect("the subscription opens");

    let first_early = harness::within_for(
        "the first chunk on the early stream",
        STREAM_BUDGET,
        early.next(),
    )
    .await
    .expect("the early stream ended early")
    .expect("a chunk rather than a stream error");
    let first_late = harness::within_for(
        "the first chunk on the late stream",
        STREAM_BUDGET,
        late.next(),
    )
    .await
    .expect("the late stream ended early")
    .expect("a chunk rather than a stream error");
    println!(
        "early saw {:?} first, late saw {:?} first",
        first_early.payload, first_late.payload,
    );
    // The early subscription cannot have missed the first chunk: it was
    // open before the run existed.
    assert_eq!(first_early.payload, "eager-0");
    assert_eq!(first_early.run_id, run.id());
    // What the late one saw is recorded rather than asserted — it is the
    // engine's timing (Task 0 conclusion R5), and the SDK's rustdoc quotes
    // it. The one thing it must not do is invent a chunk.
    assert!(first_late.payload.starts_with("eager-"));

    let _ = harness::within_for("the handler finishing", STREAM_BUDGET, publishes.recv()).await;
    running.stop().await;
}

/// After a run completes, its output stream ends on its own within a
/// bounded wait.
///
/// Per Task 0 conclusion R4, `hangup` does not mean every chunk preceded
/// it — a multi-task DAG on v0.80.0 hung up before its chunks arrived. So
/// this test uses a single-task run and asserts only that the stream
/// terminates, never that every chunk was seen first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn the_stream_ends_on_its_own_once_the_run_completes() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("stream-hangup");
    let client = engine.client(&namespace);
    let (published, mut publishes) = mpsc::unbounded_channel::<(String, String)>();
    let emit = emitter(published);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&emit)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let run = harness::within(
        "triggering the run",
        emit.run_no_wait(
            &client,
            &Job {
                label: "hangup".to_string(),
                chunks: 3,
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");
    let mut chunks = harness::within("opening the output stream", run.stream())
        .await
        .expect("the subscription opens");

    // Drain until the stream ends on its own — bounded, and not asserting
    // an exact chunk count first (R4: a single-task run is used precisely
    // so hangup timing does not need to be second-guessed, but the
    // termination guarantee itself is still exercised on whatever this
    // engine actually sends).
    let ended = harness::within_for("the stream to end", STREAM_BUDGET, async {
        loop {
            match chunks.next().await {
                Some(Ok(_)) => continue,
                Some(Err(error)) => break format!("error: {error}"),
                None => break "clean end".to_string(),
            }
        }
    })
    .await;
    assert_eq!(ended, "clean end", "the stream must terminate on its own");

    let _ = harness::within_for("the handler finishing", STREAM_BUDGET, publishes.recv()).await;
    running.stop().await;
}
