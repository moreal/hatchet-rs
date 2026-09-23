//! `Context::run`: a handler that triggers a child and waits for its output.
//!
//! Pins a hang seen against a real engine: the parent's own result was being
//! waited for on the same client, and the listener only sent the child's id
//! once the engine had answered the stream the parent's id was on — which it
//! does not do until something finishes.

use std::time::Duration;

use hatchet_client::{Client, Context, RunOpts, Task, TaskBuilder};
use serde::{Deserialize, Serialize};

use crate::harness;

/// Generous for two trivial runs, well short of the three minutes the hang
/// was observed to last.
const LIMIT: Duration = Duration::from_secs(60);

/// A task's input and output alike: the engine wants a JSON object, not a
/// bare number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct N {
    n: u32,
}

fn child() -> Task<N, N> {
    TaskBuilder::new("child").handler(|_ctx, input: N| async move { Ok(N { n: input.n + 1 }) })
}

fn parent(child: &Task<N, N>) -> Task<N, N> {
    let child = child.clone();
    TaskBuilder::new("parent").handler(move |ctx: Context, input: N| {
        let child = child.clone();
        async move {
            let output = ctx.run(&child, &input, RunOpts::default()).await?;
            Ok(N { n: output.n * 10 })
        }
    })
}

async fn worker(client: &Client, name: String, tasks: &[&Task<N, N>]) -> harness::Running {
    let mut builder = client.worker(name).slots(4);
    for task in tasks {
        builder = builder.register(*task);
    }
    let worker = harness::within("registering the worker", builder.build())
        .await
        .expect("the worker registers with the engine");
    harness::spawn(worker)
}

/// The parent is waited for on the very client its worker runs on — the
/// shape of the original report — and the child runs on the same worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_parent_waited_for_on_its_workers_client_gets_its_childs_output() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("child-run-same-client");
    let client = engine.client(&namespace);
    let child = child();
    let parent = parent(&child);
    let running = worker(&client, format!("worker-{namespace}"), &[&parent, &child]).await;

    let output = harness::within_for(
        "the parent's run",
        LIMIT,
        parent.run(&client, &N { n: 4 }, RunOpts::default()),
    )
    .await
    .expect("the parent gets its child's output");
    assert_eq!(output, N { n: 50 });

    running.stop().await;
}

/// The same, with the child on a worker of its own (still the same client).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_child_on_another_worker_is_waited_for_too() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("child-run-two-workers");
    let client = engine.client(&namespace);
    let child = child();
    let parent = parent(&child);
    let parents = worker(&client, format!("parents-{namespace}"), &[&parent]).await;
    let children = worker(&client, format!("children-{namespace}"), &[&child]).await;

    let output = harness::within_for(
        "the parent's run",
        LIMIT,
        parent.run(&client, &N { n: 1 }, RunOpts::default()),
    )
    .await
    .expect("the parent gets its child's output");
    assert_eq!(output, N { n: 20 });

    parents.stop().await;
    children.stop().await;
}

/// The parent is triggered and waited for from a client of its own, so the
/// worker's client waits only for the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_parent_waited_for_on_another_client_gets_its_childs_output() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("child-run-other-client");
    let worker_client = engine.client(&namespace);
    let caller = engine.client(&namespace);
    let child = child();
    let parent = parent(&child);
    let running = worker(
        &worker_client,
        format!("worker-{namespace}"),
        &[&parent, &child],
    )
    .await;

    let output = harness::within_for(
        "the parent's run",
        LIMIT,
        parent.run(&caller, &N { n: 2 }, RunOpts::default()),
    )
    .await
    .expect("the parent gets its child's output");
    assert_eq!(output, N { n: 30 });

    running.stop().await;
}

/// Two waits on one client, the first for a run that is still going when
/// the second is registered: the second must not have to wait for the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_second_wait_is_answered_while_the_first_is_still_pending() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("child-run-second-wait");
    let client = engine.client(&namespace);
    let (started, mut slow_started) = tokio::sync::mpsc::unbounded_channel::<()>();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let released = std::sync::Arc::new(tokio::sync::Mutex::new(Some(released)));
    let slow = TaskBuilder::<N, N>::new("slow").handler(move |_ctx, input: N| {
        let (released, started) = (released.clone(), started.clone());
        async move {
            let _ = started.send(());
            if let Some(released) = released.lock().await.take() {
                let _ = released.await;
            }
            Ok(input)
        }
    });
    let quick = child();
    let running = worker(&client, format!("worker-{namespace}"), &[&slow, &quick]).await;

    let slow_run = {
        let (client, slow) = (client.clone(), slow.clone());
        tokio::spawn(async move { slow.run(&client, &N { n: 7 }, RunOpts::default()).await })
    };
    // The slow run has started, so its trigger has returned and its wait —
    // registered straight after — has opened the subscription, which the
    // engine will not answer until that run finishes.
    harness::within("the slow run's start", slow_started.recv())
        .await
        .expect("the slow handler reports its start");

    let output = harness::within_for(
        "the quick run, while the slow one is still waited for",
        LIMIT,
        quick.run(&client, &N { n: 1 }, RunOpts::default()),
    )
    .await
    .expect("the quick run succeeds");
    assert_eq!(output, N { n: 2 });

    let _ = release.send(());
    let slow_output = harness::within("the slow run", slow_run)
        .await
        .expect("the slow run's task does not panic")
        .expect("the slow run succeeds");
    assert_eq!(slow_output, N { n: 7 });

    running.stop().await;
}
