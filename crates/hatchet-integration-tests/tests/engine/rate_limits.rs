//! Static and dynamic rate limits (P3 acceptance criterion 9, split per
//! "Corrections" 15 of the P3 plan) against a real engine.
//!
//! # How these tests avoid guessing
//!
//! * "It ran" is only ever read from a value the handler sent down an mpsc
//!   channel.
//! * "It has *not* run yet" is always paired with a control that ran in the
//!   same window — an unlimited sibling task for the static case, a
//!   different tenant sharing the same declaration for the dynamic case —
//!   so a worker that is simply slow or dead cannot be mistaken for the
//!   limit holding.
//! * The rate limit window used throughout is `MINUTE`, far longer than the
//!   `WINDOW` these tests observe (25s): if the second run were let through
//!   only because the limit's own window had already rolled over, `WINDOW`
//!   would have to be a large fraction of a minute, and it is not. Passing
//!   is therefore not a timing accident.
//! * Rate limit keys are **tenant-global** (see
//!   [`RateLimitsClient`](hatchet_client::RateLimitsClient)), not namespaced,
//!   and every test in this binary shares one tenant — so every key here is
//!   built from this test's own unique namespace by hand.

use std::time::Duration;

use hatchet_client::{RateLimit, RateLimitDuration, RunOpts, TaskBuilder};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

/// The window these tests observe. Far shorter than the rate limits under
/// test (`MINUTE`), so nothing here is let through merely because the
/// allowance already refilled.
const WINDOW: Duration = Duration::from_secs(25);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TenantJob {
    tenant: String,
}

/// Criterion 9a: a static rate limit of one per minute lets exactly one of
/// two runs through within the observation window, while an unlimited
/// sibling runs in the same window.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_static_rate_limit_holds_the_second_run_back() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rate-static");
    let client = engine.client(&namespace);
    // Rate limit keys are tenant-global — the namespace is not applied, so
    // it goes in the key by hand or the whole suite shares one allowance.
    let key = format!("{namespace}-static");

    client
        .rate_limits()
        .put(&key, 1, RateLimitDuration::Minute)
        .await
        .expect("the allowance is created");

    let (reports, mut arrivals) = mpsc::unbounded_channel::<(&'static str, String)>();
    let limited = {
        let reports = reports.clone();
        TaskBuilder::<Job, ()>::new("limited")
            .rate_limit(RateLimit::new(&key, 1))
            .handler(move |_ctx, input: Job| {
                let reports = reports.clone();
                async move {
                    let _ = reports.send(("limited", input.id));
                    Ok(())
                }
            })
    };
    let free = {
        let reports = reports.clone();
        TaskBuilder::<Job, ()>::new("free").handler(move |_ctx, input: Job| {
            let reports = reports.clone();
            async move {
                let _ = reports.send(("free", input.id));
                Ok(())
            }
        })
    };
    let worker = client
        .worker(format!("worker-{namespace}"))
        .slots(4)
        .register(&limited)
        .register(&free)
        .build()
        .await
        .expect("the worker registers");
    let running = harness::spawn(worker);

    for id in ["a", "b"] {
        let _ = limited
            .run_no_wait(&client, &Job { id: id.to_string() }, RunOpts::default())
            .await
            .expect("the trigger is accepted");
    }
    let _ = free
        .run_no_wait(
            &client,
            &Job {
                id: "control".to_string(),
            },
            RunOpts::default(),
        )
        .await
        .expect("the trigger is accepted");

    let mut seen = Vec::new();
    while let Ok(Some(arrival)) = tokio::time::timeout(WINDOW, arrivals.recv()).await {
        seen.push(arrival);
    }
    assert!(
        seen.iter().any(|(what, _)| *what == "free"),
        "the control never ran, so this window proves nothing: {seen:?}"
    );
    assert_eq!(
        seen.iter().filter(|(what, _)| *what == "limited").count(),
        1,
        "{seen:?}"
    );
    running.stop().await;
}

/// Criterion 9b: a dynamic rate limit keyed on the run's input throttles
/// runs sharing a tenant while leaving a different tenant untouched — the
/// control lives inside the declaration itself, so no separate unlimited
/// task is needed.
///
/// `units_expr` is set below although
/// [`RateLimit::limit_expr`](hatchet_client::RateLimit::limit_expr) alone
/// looks sufficient by the rustdoc: without a `units`/`units_expr`,
/// `hatchet-lite` v0.107.0 was observed failing *every* run of a task
/// carrying such a declaration with `RunFailed` ("failed to parse step
/// expression ()"), not just the ones the limit is meant to hold back —
/// discovered writing this test, not something the SDK's own validation
/// catches (`RateLimit::validate` only requires `limit_expr` on a dynamic
/// limit). Left as a test-level workaround per this task's brief rather than
/// changed in `crates/hatchet-client/src`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_dynamic_rate_limit_is_scoped_per_key() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rate-dynamic");
    let client = engine.client(&namespace);

    let (reports, mut arrivals) = mpsc::unbounded_channel::<String>();
    let limited = TaskBuilder::<TenantJob, ()>::new("limited")
        .rate_limit(
            RateLimit::dynamic("input.tenant")
                .limit_expr("1")
                // See the function doc comment: required in practice.
                .units_expr("1")
                .duration(RateLimitDuration::Minute),
        )
        .handler(move |_ctx, input: TenantJob| {
            let reports = reports.clone();
            async move {
                let _ = reports.send(input.tenant);
                Ok(())
            }
        });
    let worker = client
        .worker(format!("worker-{namespace}"))
        .slots(4)
        .register(&limited)
        .build()
        .await
        .expect("the worker registers");
    let running = harness::spawn(worker);

    for tenant in ["x", "x", "y"] {
        let _ = limited
            .run_no_wait(
                &client,
                &TenantJob {
                    tenant: tenant.to_string(),
                },
                RunOpts::default(),
            )
            .await
            .expect("the trigger is accepted");
    }

    let mut seen = Vec::new();
    while let Ok(Some(arrival)) = tokio::time::timeout(WINDOW, arrivals.recv()).await {
        seen.push(arrival);
    }
    assert!(
        seen.iter().any(|tenant| tenant == "y"),
        "the other tenant is its own control: it never shared the key under \
         test, so its arrival proves the worker is alive and flowing: {seen:?}"
    );
    assert_eq!(
        seen.iter().filter(|tenant| *tenant == "x").count(),
        1,
        "only one of the two same-tenant runs got through: {seen:?}"
    );
    running.stop().await;
}
