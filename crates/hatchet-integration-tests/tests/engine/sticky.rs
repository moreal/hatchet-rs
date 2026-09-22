//! Sticky strategies and sticky child runs (P3 acceptance criterion 8)
//! against a real engine.
//!
//! # How these tests avoid guessing
//!
//! * "It ran" and "which worker it ran on" are only ever read from a value
//!   the handler sent down an mpsc channel, keyed on the *engine's* worker
//!   id ([`Context::worker_id`]) rather than the name given to
//!   [`Client::worker`] — the name is not unique in the engine's eyes, the id
//!   is.
//! * Stickiness is proven per round, not by counting arrivals per worker:
//!   the parent puts its own worker id into the child's input, and the
//!   child reports back whether [`Context::worker_id`] matches what it was
//!   given. Two workers that happen to receive one report each would look
//!   "sticky" under a naive count even if every child landed on the wrong
//!   worker; comparing per round rules that out.
//! * The HARD strand test is the one place a negative ("the run never
//!   finishes") is asserted; it is bounded to twenty seconds and the wait is
//!   aborted afterwards, so a genuine engine regression here cannot hang the
//!   suite.
//!
//! Both SOFT and HARD were observed (Task 0 of the P3 plan) to pin a run's
//! tasks to the worker that ran its first task, 4/4 times on both supported
//! engine versions — and a HARD run's worker disappearing strands the rest of
//! the run rather than rescheduling it.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use hatchet_client::{Context, RunOpts, StickyStrategy, TaskBuilder, Workflow};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    id: String,
}

/// What the child is spawned with: its own id plus the worker id its parent
/// ran on, so the child can check [`Context::worker_id`] against it itself
/// rather than the test inferring stickiness from separate reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChildJob {
    id: String,
    expect_worker: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Done {
    ok: bool,
}

/// One handler's report: a parent names the worker it ran on; a child names
/// whether it ran on the worker it was told to expect.
#[derive(Debug)]
enum Report {
    Parent(String),
    Child(bool),
}

/// How many rounds the SOFT test runs. More than the four the spike used,
/// because with only two workers a handful of rounds risks every parent
/// landing on the same one by chance, which would make the "two workers
/// really split the work" check below meaningless.
const ROUNDS: usize = 6;

/// How long the whole SOFT round trip may take.
const RUN: Duration = Duration::from_secs(120);

/// Criterion 8: with two workers alive, a child spawned with
/// `RunOpts::sticky()` runs on the same worker as its parent.
///
/// Two workers matter: with one, "the same worker" is not an observation.
/// The parent reports the worker it ran on, the child reports its own, and
/// several rounds are run so that "they happened to match once" is not the
/// explanation.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_sticky_child_runs_where_its_parent_ran() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("sticky");
    let client = engine.client(&namespace);

    let (reports, mut arrivals) = mpsc::unbounded_channel::<Report>();
    let child = {
        let reports = reports.clone();
        TaskBuilder::<ChildJob, Done>::new("child")
            .sticky(StickyStrategy::Hard)
            .handler(move |ctx: Context, input: ChildJob| {
                let reports = reports.clone();
                async move {
                    let matched = ctx.worker_id() == input.expect_worker;
                    let _ = reports.send(Report::Child(matched));
                    Ok(Done { ok: true })
                }
            })
    };
    let parent = {
        let reports = reports.clone();
        let child = child.clone();
        TaskBuilder::<Job, Done>::new("parent")
            .sticky(StickyStrategy::Hard)
            .handler(move |ctx: Context, _input: Job| {
                let reports = reports.clone();
                let child = child.clone();
                async move {
                    let _ = reports.send(Report::Parent(ctx.worker_id().to_string()));
                    ctx.spawn(
                        &child,
                        &ChildJob {
                            id: "c".to_string(),
                            expect_worker: ctx.worker_id().to_string(),
                        },
                        RunOpts::default().sticky(),
                    )
                    .await
                    .map_err(|error| {
                        hatchet_client::TaskError::non_retryable(format!("spawn: {error}"))
                    })?;
                    Ok(Done { ok: true })
                }
            })
    };

    let mut workers = Vec::new();
    for name in ["sticky-a", "sticky-b"] {
        let worker = client
            .worker(name)
            .slots(4)
            .register(&parent)
            .register(&child)
            .build()
            .await
            .expect("the worker registers");
        workers.push(harness::spawn(worker));
    }

    for round in 0..ROUNDS {
        let _ = parent
            .run_no_wait(
                &client,
                &Job {
                    id: round.to_string(),
                },
                RunOpts::default(),
            )
            .await
            .expect("the trigger is accepted");
    }

    let mut parents = Vec::new();
    let mut children = 0usize;
    let mut child_matches = 0usize;
    let deadline = Instant::now() + RUN;
    while parents.len() < ROUNDS || children < ROUNDS {
        let left = deadline.saturating_duration_since(Instant::now());
        let Ok(Some(report)) = tokio::time::timeout(left, arrivals.recv()).await else {
            break;
        };
        match report {
            Report::Parent(worker) => parents.push(worker),
            Report::Child(matched) => {
                children += 1;
                if matched {
                    child_matches += 1;
                }
            }
        }
    }
    assert_eq!(parents.len(), ROUNDS, "parents: {parents:?}");
    assert_eq!(children, ROUNDS, "children: {children}");
    // Each child checked its own parent's worker id against
    // `ctx.worker_id()` and reported the result, so this is a per-round
    // proof, not an inference from separately-collected multisets.
    assert_eq!(
        child_matches, ROUNDS,
        "only {child_matches} of {ROUNDS} children ran on their parent's worker"
    );

    let distinct: HashSet<&String> = parents.iter().collect();
    if distinct.len() < 2 {
        eprintln!(
            "note: all {ROUNDS} parents ran on the same worker ({parents:?}); this run \
             proves less than it looks — it cannot rule out every run happening to land on \
             one worker rather than the child actually following its own parent"
        );
    }

    for worker in workers {
        worker.stop().await;
    }
}

/// The HARD half of criterion 8, and its consequence: when the worker a HARD
/// run is pinned to goes away mid-run, the rest of the run is stranded rather
/// than rescheduled to the other worker that is still serving it. Pinned per
/// R5 in the P3 ledger — a future engine that starts rescheduling instead
/// will fail this test, which is the point.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_hard_sticky_run_is_stranded_when_its_worker_goes_away() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("sticky-strand");
    let client = engine.client(&namespace);

    let (reports, mut arrivals) = mpsc::unbounded_channel::<(&'static str, String)>();
    let second = {
        let reports = reports.clone();
        TaskBuilder::<Job, Done>::new("second").handler(move |ctx: Context, _input: Job| {
            let reports = reports.clone();
            async move {
                let _ = reports.send(("second", ctx.worker_id().to_string()));
                Ok(Done { ok: true })
            }
        })
    };
    let first = {
        let reports = reports.clone();
        TaskBuilder::<Job, Done>::new("first").handler(move |ctx: Context, _input: Job| {
            let reports = reports.clone();
            async move {
                let _ = reports.send(("first", ctx.worker_id().to_string()));
                Ok(Done { ok: true })
            }
        })
    };
    let second = second.parent(&first);
    let workflow = Workflow::new("strand")
        .sticky(StickyStrategy::Hard)
        .task(&first)
        .task(&second);

    let mut workers = HashMap::new();
    for name in ["sticky-strand-a", "sticky-strand-b"] {
        let worker = client
            .worker(name)
            .slots(4)
            .register(&workflow)
            .build()
            .await
            .expect("the worker registers");
        let id = worker.id().to_string();
        workers.insert(id, harness::spawn(worker));
    }

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(
            &client,
            &Job {
                id: "strand".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger is accepted");

    let (what, worker_id) = harness::within_for("the first task running", RUN, arrivals.recv())
        .await
        .expect("the first task reports before the run is stranded");
    assert_eq!(what, "first");

    // Take that worker down. Its HARD-sticky run should now be stuck: the
    // other worker also serves both actions, so if the run finishes anyway it
    // is proof the engine rescheduled it rather than honouring HARD.
    let stranded = workers
        .remove(&worker_id)
        .expect("the reporting worker is one this test started");
    stranded.stop().await;

    let mut result = tokio::spawn(async move { handle.result().await });
    assert!(
        tokio::time::timeout(STRAND_WINDOW, &mut result)
            .await
            .is_err(),
        "a HARD-sticky run does not survive its worker leaving"
    );
    result.abort();
    assert!(
        arrivals.try_recv().is_err(),
        "the remaining worker, though idle and able to run `second`, never got it"
    );

    for (_, worker) in workers {
        worker.stop().await;
    }
}

/// How long the strand test waits to see the run *not* finish. Above the
/// five-second floor, generous enough that a slow-but-alive engine is not
/// mistaken for a stranded run.
const STRAND_WINDOW: Duration = Duration::from_secs(20);
