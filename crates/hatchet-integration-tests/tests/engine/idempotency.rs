//! Idempotency (P3 acceptance criterion 6) against a real engine.
//!
//! # How these tests avoid guessing
//!
//! * "It ran" is only ever read from a value the handler sent down an mpsc
//!   channel.
//! * A refusal is only ever a control-checked one: a different key (or, for
//!   the bulk case, a different item in the same call) is triggered right
//!   alongside the one expected to collide, so a healthy engine is what the
//!   silence or the collision is measured against, not a guess about what
//!   "should" happen.
//! * Windows are `WINDOW = 8s` (the P2-established floor of five seconds,
//!   plus grace) and up, never one second — a one-second window was observed
//!   never to fire on either supported engine.
//!
//! Idempotency itself was observed (Task 0 of the P3 plan) to be enforced on
//! `hatchet-lite` v0.107.0 and *silently ignored* on v0.80.0, which is why
//! [`WorkerBuilder::build`](hatchet_client::WorkerBuilder::build) refuses to
//! register a declaration carrying it against an older engine
//! ([`Error::UnsupportedFeature`]) rather than letting the engine quietly
//! drop it. The behaviour tests below therefore only run on v0.107.0; the gate
//! itself is what runs on the other supported version.

use std::time::Duration;

use hatchet_client::{Error, Idempotency, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

/// How long an idempotency key is held. The P2-established floor (five
/// seconds) plus grace, and short enough that the "key is free again" half of
/// the first test does not make the suite slow.
const WINDOW: Duration = Duration::from_secs(8);

/// How long the test waits for every handler report to settle once the run
/// shape is known.
const SETTLE: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    id: String,
}

impl Job {
    fn new(id: &str) -> Self {
        Self { id: id.to_string() }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Done {
    ok: bool,
}

/// Criterion 6: two triggers whose expression yields the same key — the
/// second is refused and names the run that holds it — a different key is
/// not refused — and after the window the key is free again.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_second_run_with_the_same_idempotency_key_is_refused() {
    let engine = harness::engine().await;
    if engine.version() != "v0.107.0" {
        eprintln!(
            "skipped on {}: idempotency is only enforced on v0.107.0, see \
             idempotency_is_gated_on_older_engines for what this engine does instead",
            engine.version()
        );
        return;
    }
    let namespace = harness::namespace("idem");
    let client = engine.client(&namespace);

    let (reports, mut arrivals) = mpsc::unbounded_channel::<String>();
    let charge = TaskBuilder::<Job, Done>::new("charge")
        .idempotency(Idempotency::ttl("input.id", WINDOW))
        .handler(move |_ctx, input: Job| {
            let reports = reports.clone();
            async move {
                let _ = reports.send(input.id.clone());
                Ok(Done { ok: true })
            }
        });
    let worker = client
        .worker(format!("worker-{namespace}"))
        .register(&charge)
        .build()
        .await
        .expect("the worker registers");
    let running = harness::spawn(worker);

    let first = charge
        .run_no_wait(&client, &Job::new("order-1"), RunOpts::default())
        .await
        .expect("the first trigger starts a run");

    let error = charge
        .run_no_wait(&client, &Job::new("order-1"), RunOpts::default())
        .await
        .expect_err("the second trigger is refused");
    let Error::IdempotencyCollision(collision) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(collision.existing_run_id, first.id());

    // The control: a different key is not refused, so the rejection above
    // belongs to the key and not to the engine being unwell.
    let other = charge
        .run_no_wait(&client, &Job::new("order-2"), RunOpts::default())
        .await
        .expect("a different key starts a run");
    assert_ne!(other.id(), first.id());

    // …and after the window the key is free again.
    tokio::time::sleep(WINDOW + Duration::from_secs(4)).await;
    let again = charge
        .run_no_wait(&client, &Job::new("order-1"), RunOpts::default())
        .await
        .expect("the key is free once the window has passed");
    assert_ne!(again.id(), first.id());

    let mut seen = Vec::new();
    while let Ok(Some(id)) = tokio::time::timeout(SETTLE, arrivals.recv()).await {
        seen.push(id);
    }
    assert_eq!(
        seen.iter().filter(|id| *id == "order-1").count(),
        2,
        "the first and the post-window run both reached the handler: {seen:?}"
    );
    assert!(
        seen.iter().any(|id| id == "order-2"),
        "the control ran too: {seen:?}"
    );
    running.stop().await;
}

/// Criterion 6, the bulk half: a batch with one colliding item reports which
/// runs the call did start and which items collided, without losing the
/// runs that succeeded.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_bulk_trigger_reports_a_positional_collision() {
    let engine = harness::engine().await;
    if engine.version() != "v0.107.0" {
        eprintln!("skipped on {}: see the single-run test", engine.version());
        return;
    }
    let namespace = harness::namespace("idem-bulk");
    let client = engine.client(&namespace);

    let (reports, mut arrivals) = mpsc::unbounded_channel::<String>();
    let charge = TaskBuilder::<Job, Done>::new("charge")
        .idempotency(Idempotency::ttl("input.id", WINDOW))
        .handler(move |_ctx, input: Job| {
            let reports = reports.clone();
            async move {
                let _ = reports.send(input.id.clone());
                Ok(Done { ok: true })
            }
        });
    let worker = client
        .worker(format!("worker-{namespace}"))
        .register(&charge)
        .build()
        .await
        .expect("the worker registers");
    let running = harness::spawn(worker);

    // Claim the key first, on its own, so the bulk call below collides with
    // a run that already exists.
    let existing = charge
        .run_no_wait(&client, &Job::new("held"), RunOpts::default())
        .await
        .expect("the key is claimed");

    let error = charge
        .run_many(
            &client,
            [
                (Job::new("held"), RunOpts::default()),
                (Job::new("fresh"), RunOpts::default()),
            ],
        )
        .await
        .expect_err("a batch with a colliding item is refused as a whole");
    let Error::BulkIdempotencyCollision {
        started,
        collisions,
    } = &error
    else {
        panic!("{error:?}")
    };
    assert_eq!(
        started.len(),
        1,
        "the non-colliding item still started: {started:?}"
    );
    assert_eq!(collisions.len(), 1, "one item collided: {collisions:?}");
    assert_eq!(collisions[0].existing_run_id, existing.id());

    let mut seen = Vec::new();
    while let Ok(Some(id)) = tokio::time::timeout(SETTLE, arrivals.recv()).await {
        seen.push(id);
    }
    assert!(
        seen.iter().any(|id| id == "fresh"),
        "the item that did start also ran: {seen:?}"
    );
    assert_eq!(
        seen.iter().filter(|id| *id == "held").count(),
        1,
        "the collision did not start a second run of the held key: {seen:?}"
    );
    running.stop().await;
}

/// The other half of criterion 6: on an engine older than v0.107.0, the SDK
/// refuses to register a declaration carrying idempotency rather than
/// registering it and letting the engine quietly ignore it (Task 0 of the P3
/// plan measured v0.80.0 doing exactly that).
#[tokio::test]
#[ignore = "needs Docker"]
async fn idempotency_is_gated_on_older_engines() {
    let engine = harness::engine().await;
    if engine.version() == "v0.107.0" {
        eprintln!("skipped on v0.107.0: idempotency is enforced there, see the other tests");
        return;
    }
    let namespace = harness::namespace("idem-gate");
    let client = engine.client(&namespace);

    let charge = TaskBuilder::<Job, Done>::new("charge")
        .idempotency(Idempotency::ttl("input.id", WINDOW))
        .handler(|_ctx, _input: Job| async move { Ok(Done { ok: true }) });

    let error = client
        .worker(format!("worker-{namespace}"))
        .register(&charge)
        .build()
        .await
        .expect_err("registering idempotency against an older engine is refused");
    let Error::UnsupportedFeature { feature, found, .. } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(feature, "idempotency");
    assert_eq!(found, engine.version());
}
