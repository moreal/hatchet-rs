//! Batch tasks against a real engine (P8 acceptance criteria 8 and 9).
//!
//! The mock-engine tests prove what the SDK *sends* when a `START_BATCH`
//! arrives. Only a real engine can say whether it **buffers** concurrent
//! runs into one assignment at all, whether a partly filled batch is handed
//! over once its interval runs out, whether `group_key` really partitions by
//! its CEL value, and whether the per-member reports really finish the runs
//! behind them.
//!
//! # How these tests avoid guessing
//!
//! - the handler reports what it saw down an mpsc channel of the test's
//!   own, and counts its calls in an `AtomicUsize`; neither is inferred
//!   from timing;
//! - "the handler ran once" is asserted **beside** a positive observation
//!   that had to happen in the same window — all runs getting their own
//!   result — so a slow engine cannot pass for a batched one;
//! - every member's output carries its own id or input value, so results
//!   are paired with triggers by value rather than by order;
//! - every trigger that must land in the same batch goes through one
//!   `run_many` call;
//! - every wait is bounded by `harness::within`/`within_for`, timed from
//!   the trigger.
//!
//! # Why the two engines see different tests
//!
//! Batching needs an engine of at least
//! [`BATCH_MIN_ENGINE_VERSION`](hatchet_client::BATCH_MIN_ENGINE_VERSION).
//! On anything older the SDK refuses to build the worker, so criteria 8a-8c
//! and the mixed-failure test run on new engines and criterion 9 — the
//! gate, with a control that an ordinary task still registers on the same
//! engine — runs on old ones.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use hatchet_client::{BatchConfig, BatchOutput, Error, RunOpts, TaskBuilder, TaskError};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

/// How long a batch is given to be assigned, handled and reported, timed
/// from the trigger. The engine buffers before it assigns, so this is well
/// past `harness::RUN_LIMIT`.
const BATCH_LIMIT: Duration = Duration::from_secs(120);

/// The flush interval criterion 8b uses. Comfortably above the default
/// ~1s flush the spike measured, so a slow tick cannot be mistaken for one
/// driven by this interval, and short enough that the test does not sit
/// idle for long.
const FLUSH_INTERVAL: Duration = Duration::from_secs(6);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct Item {
    n: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct Handled {
    /// Which item this output belongs to — the pairing is by value.
    n: u32,
    /// How many items were in the batch that produced it.
    batch: usize,
    /// Why the engine flushed that batch.
    reason: String,
}

/// What one handler call saw.
#[derive(Debug)]
struct Seen {
    size: usize,
    batch_id: Option<String>,
    reason: Option<String>,
    expected: Option<i32>,
    key: Option<String>,
    elapsed: Duration,
}

fn batch_supported(engine: &harness::Engine) -> bool {
    numeric(engine.version()) >= numeric(hatchet_client::BATCH_MIN_ENGINE_VERSION)
}

/// `"v0.107.0"` -> `(0, 107, 0)`; anything unparseable sorts lowest, so an
/// unreadable version refuses the feature rather than claiming it.
fn numeric(version: &str) -> (u64, u64, u64) {
    let core = version.strip_prefix('v').unwrap_or(version);
    let core = core.split_once('-').map_or(core, |(core, _)| core);
    let mut parts = core.split('.').map(|part| part.parse::<u64>().unwrap_or(0));
    (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    )
}

/// Criterion 8a: five runs triggered together are handed to the handler as
/// one batch of five, and each of the five [`RunHandle`](hatchet_client::RunHandle)s
/// still resolves to its own output.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn five_runs_are_handled_as_one_batch_and_each_gets_its_own_result() {
    let engine = harness::engine().await;
    if !batch_supported(engine) {
        println!(
            "skipping: {} is below {}",
            engine.version(),
            hatchet_client::BATCH_MIN_ENGINE_VERSION,
        );
        return;
    }
    let namespace = harness::namespace("batch-size");
    let client = engine.client(&namespace);
    let (tx, mut seen) = mpsc::unbounded_channel::<Seen>();
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();

    let handle_all = {
        let (tx, calls) = (tx.clone(), Arc::clone(&calls));
        TaskBuilder::<Item, Handled>::new("handle-all").batch_handler(
            BatchConfig::max_size(5),
            move |_ctx, batch| {
                let (tx, calls) = (tx.clone(), Arc::clone(&calls));
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let reason = batch.trigger_reason().unwrap_or_default().to_string();
                    let _ = tx.send(Seen {
                        size: batch.len(),
                        batch_id: batch.batch_id().map(str::to_string),
                        reason: batch.trigger_reason().map(str::to_string),
                        expected: batch.expected_size(),
                        key: batch.batch_key().map(str::to_string),
                        elapsed: started.elapsed(),
                    });
                    let size = batch.len();
                    Ok(batch
                        .iter()
                        .map(|(id, item)| {
                            (
                                id.clone(),
                                Handled {
                                    n: item.n,
                                    batch: size,
                                    reason: reason.clone(),
                                },
                            )
                        })
                        .collect::<BatchOutput<Handled>>())
                }
            },
        )
    };

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&handle_all)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    // Five runs started in one bulk-trigger call: the engine has to buffer
    // them to fill a batch of five, and this is the only way to make sure
    // they land together rather than trickling in one gRPC call at a time.
    let handles = handle_all
        .run_many(&client, (0..5u32).map(|n| (Item { n }, RunOpts::default())))
        .await
        .expect("the runs are triggered together");

    // The positive observation first: every run gets its own answer.
    let mut outputs = Vec::new();
    for handle in &handles {
        outputs.push(
            harness::within_for("a batched run's result", BATCH_LIMIT, handle.result())
                .await
                .expect("the run completes"),
        );
    }
    outputs.sort_by_key(|handled| handled.n);
    assert_eq!(
        outputs.iter().map(|handled| handled.n).collect::<Vec<_>>(),
        vec![0, 1, 2, 3, 4],
        "each run must get the output computed for its own input",
    );
    assert!(
        outputs.iter().all(|handled| handled.batch == 5),
        "every output came from a batch of five: {outputs:?}",
    );

    // Only now is the count read - beside an observation that had to have
    // happened in the same window.
    let first = harness::within("the handler reporting", seen.recv())
        .await
        .expect("the handler ran");
    println!(
        "[batch] {} item(s) after {:?}, batch_id={:?}, reason={:?}, expected={:?}, key={:?}",
        first.size, first.elapsed, first.batch_id, first.reason, first.expected, first.key,
    );
    assert_eq!(first.size, 5);
    assert!(first.batch_id.is_some(), "a real batch names itself");
    assert_eq!(first.expected, Some(5));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "one handler call for five runs"
    );

    running.stop().await;
}

/// Criterion 8b: a batch far below its `max_size` still arrives once its
/// `max_interval` runs out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_partly_filled_batch_is_flushed_by_its_interval() {
    let engine = harness::engine().await;
    if !batch_supported(engine) {
        println!("skipping: {} cannot batch", engine.version());
        return;
    }
    let namespace = harness::namespace("batch-interval");
    let client = engine.client(&namespace);
    let (tx, mut seen) = mpsc::unbounded_channel::<Seen>();
    let started = Instant::now();

    let handle_all = {
        let tx = tx.clone();
        TaskBuilder::<Item, Handled>::new("handle-all").batch_handler(
            // Fifty is far more than will ever be buffered: only the
            // interval can flush this.
            BatchConfig::max_size(50).max_interval(FLUSH_INTERVAL),
            move |_ctx, batch| {
                let tx = tx.clone();
                async move {
                    let reason = batch.trigger_reason().unwrap_or_default().to_string();
                    let _ = tx.send(Seen {
                        size: batch.len(),
                        batch_id: batch.batch_id().map(str::to_string),
                        reason: batch.trigger_reason().map(str::to_string),
                        expected: batch.expected_size(),
                        key: batch.batch_key().map(str::to_string),
                        elapsed: started.elapsed(),
                    });
                    let size = batch.len();
                    Ok(batch
                        .iter()
                        .map(|(id, item)| {
                            (
                                id.clone(),
                                Handled {
                                    n: item.n,
                                    batch: size,
                                    reason: reason.clone(),
                                },
                            )
                        })
                        .collect::<BatchOutput<Handled>>())
                }
            },
        )
    };

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&handle_all)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let triggered = Instant::now();
    let handles = handle_all
        .run_many(&client, (0..3u32).map(|n| (Item { n }, RunOpts::default())))
        .await
        .expect("the runs are triggered together");

    for handle in &handles {
        let handled = harness::within_for("an interval-flushed run", BATCH_LIMIT, handle.result())
            .await
            .expect("the run completes");
        assert!(handled.batch <= 3, "a batch of at most three: {handled:?}");
    }
    let first = harness::within("the handler reporting", seen.recv())
        .await
        .expect("the handler ran");
    println!(
        "[interval] {} item(s) {:?} after the trigger, reason={:?}, expected={:?}",
        first.size,
        triggered.elapsed(),
        first.reason,
        first.expected,
    );
    assert_eq!(first.size, 3, "all three runs were in the one batch");
    assert!(
        first
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("interval")),
        "expected an interval trigger reason, got {:?}",
        first.reason,
    );
    // The claim is "the interval flushed it", so the elapsed time must be at
    // least the interval (minus a small tolerance for scheduling jitter): a
    // batch that arrived meaningfully sooner was flushed by something else,
    // and this test would be proving nothing.
    let tolerance = Duration::from_millis(500);
    assert!(
        triggered.elapsed() + tolerance >= FLUSH_INTERVAL,
        "the batch arrived before its interval was up ({:?})",
        triggered.elapsed(),
    );

    running.stop().await;
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct TenantItem {
    tenant: String,
    n: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct TenantHandled {
    tenant: String,
    n: u32,
    batch: usize,
}

/// Criterion 8c: `group_key` partitions concurrent runs by the CEL
/// expression's value, so two tenants triggered together never share a
/// batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn group_key_splits_batches_by_its_evaluated_value() {
    let engine = harness::engine().await;
    if !batch_supported(engine) {
        println!("skipping: {} cannot batch", engine.version());
        return;
    }
    let namespace = harness::namespace("batch-group");
    let client = engine.client(&namespace);
    let (tx, mut seen) = mpsc::unbounded_channel::<Seen>();
    let calls = Arc::new(AtomicUsize::new(0));

    let handle_all = {
        let (tx, calls) = (tx.clone(), Arc::clone(&calls));
        TaskBuilder::<TenantItem, TenantHandled>::new("handle-all").batch_handler(
            BatchConfig::max_size(50).group_key("input.tenant"),
            move |_ctx, batch| {
                let (tx, calls) = (tx.clone(), Arc::clone(&calls));
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let _ = tx.send(Seen {
                        size: batch.len(),
                        batch_id: batch.batch_id().map(str::to_string),
                        reason: batch.trigger_reason().map(str::to_string),
                        expected: batch.expected_size(),
                        key: batch.batch_key().map(str::to_string),
                        elapsed: Duration::default(),
                    });
                    let size = batch.len();
                    Ok(batch
                        .iter()
                        .map(|(id, item)| {
                            (
                                id.clone(),
                                TenantHandled {
                                    tenant: item.tenant.clone(),
                                    n: item.n,
                                    batch: size,
                                },
                            )
                        })
                        .collect::<BatchOutput<TenantHandled>>())
                }
            },
        )
    };

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&handle_all)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    // Two runs each of two tenants, all triggered together.
    let inputs = [
        TenantItem {
            tenant: "acme".to_string(),
            n: 0,
        },
        TenantItem {
            tenant: "globex".to_string(),
            n: 1,
        },
        TenantItem {
            tenant: "acme".to_string(),
            n: 2,
        },
        TenantItem {
            tenant: "globex".to_string(),
            n: 3,
        },
    ];
    let handles = handle_all
        .run_many(
            &client,
            inputs.into_iter().map(|item| (item, RunOpts::default())),
        )
        .await
        .expect("the runs are triggered together");

    let mut outputs = Vec::new();
    for handle in &handles {
        outputs.push(
            harness::within_for("a grouped run's result", BATCH_LIMIT, handle.result())
                .await
                .expect("the run completes"),
        );
    }
    outputs.sort_by_key(|handled| handled.n);
    assert_eq!(
        outputs.iter().map(|handled| handled.n).collect::<Vec<_>>(),
        vec![0, 1, 2, 3],
    );

    // Two handler calls, one per tenant, each homogeneous, each carrying its
    // tenant as the batch key.
    let first = harness::within_for("the first grouped batch", BATCH_LIMIT, seen.recv())
        .await
        .expect("the handler ran once");
    let second = harness::within_for("the second grouped batch", BATCH_LIMIT, seen.recv())
        .await
        .expect("the handler ran twice");
    println!("[group] first={first:?} second={second:?}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "one handler call per tenant"
    );

    let mut by_key: BTreeMap<String, usize> = BTreeMap::new();
    for seen in [&first, &second] {
        let key = seen.key.clone().expect("a grouped batch names its key");
        assert!(
            key == "acme" || key == "globex",
            "batch_key should be the evaluated tenant, got {key:?}",
        );
        by_key.insert(key, seen.size);
    }
    assert_eq!(
        by_key.get("acme"),
        Some(&2),
        "acme's two runs shared a batch"
    );
    assert_eq!(
        by_key.get("globex"),
        Some(&2),
        "globex's two runs shared a batch"
    );

    // Every output's tenant matches the batch_key its handler call reported,
    // and each tenant's outputs stayed together (batch == 2).
    for handled in &outputs {
        assert_eq!(
            handled.batch, 2,
            "{handled:?} did not come from a batch of two"
        );
    }
    let acme_ns: Vec<u32> = outputs
        .iter()
        .filter(|handled| handled.tenant == "acme")
        .map(|handled| handled.n)
        .collect();
    let globex_ns: Vec<u32> = outputs
        .iter()
        .filter(|handled| handled.tenant == "globex")
        .map(|handled| handled.n)
        .collect();
    assert_eq!(acme_ns, vec![0, 2]);
    assert_eq!(globex_ns, vec![1, 3]);

    running.stop().await;
}

/// A batch handler that fails one member non-retryably still lets the other
/// members succeed - the engine reports per-member results independently.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_non_retryable_member_failure_does_not_sink_the_rest_of_the_batch() {
    let engine = harness::engine().await;
    if !batch_supported(engine) {
        println!("skipping: {} cannot batch", engine.version());
        return;
    }
    let namespace = harness::namespace("batch-mixed");
    let client = engine.client(&namespace);

    let handle_all = TaskBuilder::<Item, Handled>::new("handle-all").batch_handler(
        BatchConfig::max_size(4),
        |_ctx, batch| async move {
            let size = batch.len();
            let mut output = BatchOutput::new();
            for (id, item) in batch.iter() {
                if item.n == 2 {
                    output = output.fail(
                        id.clone(),
                        TaskError::non_retryable("member 2 always fails"),
                    );
                } else {
                    output = output.ok(
                        id.clone(),
                        Handled {
                            n: item.n,
                            batch: size,
                            reason: String::new(),
                        },
                    );
                }
            }
            Ok(output)
        },
    );

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&handle_all)
            .build(),
    )
    .await
    .expect("the worker registers");
    let running = harness::spawn(worker);

    let handles = handle_all
        .run_many(&client, (0..4u32).map(|n| (Item { n }, RunOpts::default())))
        .await
        .expect("the runs are triggered together");

    for (n, handle) in handles.iter().enumerate() {
        let n = n as u32;
        let outcome = harness::within_for("a mixed-batch run", BATCH_LIMIT, handle.result()).await;
        if n == 2 {
            let error = outcome.expect_err("member 2 was made to fail");
            match &error {
                Error::RunFailed { errors, .. } => {
                    assert!(
                        errors
                            .iter()
                            .any(|failure| failure.message.contains("member 2 always fails")),
                        "expected the failure message in {errors:?}",
                    );
                }
                other => panic!("expected Error::RunFailed, got {other:?}"),
            }
        } else {
            let handled = outcome.expect("the other members succeed");
            assert_eq!(handled.n, n);
            assert_eq!(handled.batch, 4);
        }
    }

    running.stop().await;
}

/// Criterion 9: an engine below [`hatchet_client::BATCH_MIN_ENGINE_VERSION`]
/// refuses to build a worker that registers a batch task, and the same
/// engine still takes an ordinary task - the control that proves the
/// refusal is about batching, not about the engine being unreachable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn an_engine_that_cannot_batch_refuses_the_worker() {
    let engine = harness::engine().await;
    if batch_supported(engine) {
        println!(
            "skipping: {} is at or above {}",
            engine.version(),
            hatchet_client::BATCH_MIN_ENGINE_VERSION,
        );
        return;
    }
    let namespace = harness::namespace("batch-gate");
    let client = engine.client(&namespace);

    let batched = TaskBuilder::<Item, Handled>::new("handle-all").batch_handler(
        BatchConfig::max_size(5),
        |_ctx, batch| async move {
            let size = batch.len();
            Ok(batch
                .iter()
                .map(|(id, item)| {
                    (
                        id.clone(),
                        Handled {
                            n: item.n,
                            batch: size,
                            reason: String::new(),
                        },
                    )
                })
                .collect::<BatchOutput<Handled>>())
        },
    );

    let error = harness::within(
        "the refused registration",
        client
            .worker(format!("worker-{namespace}"))
            .register(&batched)
            .build(),
    )
    .await
    .expect_err("a batch task cannot be registered on this engine");
    assert!(
        matches!(error, Error::UnsupportedFeature { .. }),
        "{error:?}"
    );
    let message = error.to_string();
    println!("[gate] {} refused with: {message}", engine.version());
    assert!(message.contains("batch"), "{message}");
    assert!(
        message.contains(hatchet_client::BATCH_MIN_ENGINE_VERSION),
        "{message}"
    );
    assert!(message.contains(engine.version()), "{message}");

    // The control: the very same engine, one moment later, takes an
    // ordinary task - so the refusal above is about batching and not about
    // the engine being unreachable.
    let ordinary = TaskBuilder::<Item, u32>::new("plain")
        .handler(|_ctx, item: Item| async move { Ok(item.n) });
    let worker = harness::within(
        "registering an ordinary task on the same engine",
        client
            .worker(format!("worker-{namespace}-plain"))
            .register(&ordinary)
            .build(),
    )
    .await
    .expect("an ordinary task still registers");
    let running = harness::spawn(worker);
    let n = harness::within(
        "the ordinary run",
        ordinary.run(&client, &Item { n: 7 }, RunOpts::default()),
    )
    .await
    .expect("the ordinary run succeeds");
    assert_eq!(n, 7);
    running.stop().await;
}
