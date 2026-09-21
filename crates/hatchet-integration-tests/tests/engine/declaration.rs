//! What the engine does with the declaration fields P1 added:
//! `on_failure` (criterion 5), `on_success` (criterion 6), workflow-level
//! concurrency on a standalone task (criterion 7), and whether registered
//! workflow names are case-sensitive to the engine (criterion 8).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use hatchet_client::{
    Concurrency, ConcurrencyLimitStrategy, Context, Error, RunOpts, TaskBuilder, TaskError,
    Workflow,
    hatchet_proto::v1::{
        CreateTaskOpts, CreateWorkflowVersionRequest, admin_service_client::AdminServiceClient,
    },
    tonic::{Request, transport::Channel},
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Done {
    ok: bool,
}

/// Criterion 5: a workflow whose only task fails runs its `on_failure`
/// task, and that task sees the failure in `Context::step_run_errors`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_on_failure_task_runs_and_sees_the_failure() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("on-failure");
    let client = engine.client(&namespace);

    let (reported, mut reports) = mpsc::unbounded_channel();
    let boom = TaskBuilder::<Job, Done>::new("boom")
        .handler(|_ctx, _input: Job| async move { Err(TaskError::new("the task gave up")) });
    let cleanup =
        TaskBuilder::<Job, Done>::new("cleanup").handler(move |ctx: Context, _input: Job| {
            let reported = reported.clone();
            async move {
                let errors: BTreeMap<String, String> = ctx.step_run_errors().clone();
                let _ = reported.send(errors);
                Ok(Done { ok: true })
            }
        });
    let workflow = Workflow::new("failing").task(&boom).on_failure(&cleanup);

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(2)
            .register(&workflow)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let result = harness::within(
        "running the failing workflow",
        workflow.run(
            &client,
            &Job {
                key: "k".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await;
    assert!(
        matches!(result, Err(Error::RunFailed { .. })),
        "the workflow fails: {result:?}"
    );

    let errors = harness::within("the on-failure task reporting", reports.recv())
        .await
        .expect("the on-failure task ran before the channel closed");
    running.stop().await;

    assert!(
        errors.contains_key("boom"),
        "step_run_errors is keyed by task name: {errors:?}"
    );
    assert!(
        errors["boom"].contains("the task gave up"),
        "the failing task's message comes through: {errors:?}"
    );
}

/// Criterion 6: a two-task DAG with an `on_success` task runs it last, and
/// only when both upstream tasks succeeded.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_on_success_task_runs_last_and_only_on_success() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("on-success");
    let client = engine.client(&namespace);

    let (announced, mut announcements) = mpsc::unbounded_channel();
    let fetch = TaskBuilder::<Job, Done>::new("fetch")
        .handler(|_ctx, _input: Job| async move { Ok(Done { ok: true }) });
    let build = TaskBuilder::<Job, Done>::new("build")
        .handler(|_ctx, input: Job| async move {
            if input.key == "fail" {
                return Err(TaskError::new("asked to fail"));
            }
            Ok(Done { ok: true })
        })
        .parent(&fetch);
    let announce =
        TaskBuilder::<Job, Done>::new("announce").handler(move |ctx: Context, _input: Job| {
            let announced = announced.clone();
            async move {
                // Announce first, whatever the parent's output looks like:
                // the failing half of the test relies on *any* run of this
                // task reaching the channel.
                let upstream = ctx.parent_output_by_name::<Done>("build");
                let _ = announced.send(upstream.map(|done| done.ok).ok());
                Ok(Done { ok: true })
            }
        });
    let workflow = Workflow::new("finishing")
        .task(&fetch)
        .task(&build)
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

    let result = harness::within(
        "running the succeeding workflow",
        workflow.run(
            &client,
            &Job {
                key: "ok".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the workflow succeeds");
    let announced_ok = harness::within("the on-success task reporting", announcements.recv())
        .await
        .expect("the on-success task ran");
    assert_eq!(announced_ok, Some(true), "it read the leaf task's output");
    let _: Done = result
        .output_by_name("announce")
        .expect("the on-success task is one of the run's results");

    // And now the failing half: nothing should reach the channel.
    let result = harness::within(
        "running the failing workflow",
        workflow.run(
            &client,
            &Job {
                key: "fail".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await;
    assert!(
        matches!(result, Err(Error::RunFailed { .. })),
        "the workflow fails: {result:?}"
    );
    // The run is already over; give the engine a grace period in which it
    // could wrongly assign the on-success task, then insist it did not.
    tokio::time::sleep(Duration::from_secs(10)).await;
    running.stop().await;
    assert!(
        announcements.try_recv().is_err(),
        "the on-success task must not run when a task failed"
    );
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Span {
    started_ms: u128,
    ended_ms: u128,
}

/// Criterion 7: `TaskBuilder::workflow_concurrency` on a standalone task
/// reaches `concurrency_arr`, and two runs sharing a key do not overlap.
#[tokio::test]
#[ignore = "needs Docker"]
async fn workflow_concurrency_serialises_a_standalone_tasks_runs() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("wf-concurrency");
    let client = engine.client(&namespace);

    let origin = Instant::now();
    let work = TaskBuilder::<Job, Span>::new("work")
        // Without an explicit strategy the engine applies its default, which
        // cancels instead of queueing; round-robin is the one that waits.
        .workflow_concurrency(
            Concurrency::expr("input.key")
                .max_runs(1)
                .strategy(ConcurrencyLimitStrategy::GroupRoundRobin),
        )
        .handler(move |_ctx: Context, _input: Job| async move {
            let started_ms = origin.elapsed().as_millis();
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(Span {
                started_ms,
                ended_ms: origin.elapsed().as_millis(),
            })
        });

    let worker = harness::within(
        "registering the worker",
        client
            .worker(format!("worker-{namespace}"))
            .slots(4)
            .register(&work)
            .build(),
    )
    .await
    .expect("the worker registers with the engine");
    let running = harness::spawn(worker);

    let input = Job {
        key: "same".to_string(),
    };
    let first = harness::within(
        "triggering the first run",
        work.run_no_wait(&client, &input, RunOpts::default()),
    )
    .await
    .expect("the first trigger succeeds");
    let second = harness::within(
        "triggering the second run",
        work.run_no_wait(&client, &input, RunOpts::default()),
    )
    .await
    .expect("the second trigger succeeds");

    let a = harness::within_for("the first run", Duration::from_secs(90), first.result())
        .await
        .expect("the first run finishes");
    let b = harness::within_for("the second run", Duration::from_secs(90), second.result())
        .await
        .expect("the second run finishes");
    running.stop().await;

    let (early, late) = if a.started_ms <= b.started_ms {
        (a, b)
    } else {
        (b, a)
    };
    assert!(
        late.started_ms >= early.ended_ms,
        "runs sharing a concurrency key must not overlap: {early:?} and {late:?}"
    );
}

/// Criterion 8: is a registered workflow name a case-sensitive key to the
/// engine?
///
/// Registering `<ns>_agent-run` and `<ns>_Agent-Run` and comparing the
/// `workflow_id` the engine answers with settles it. The requests go out
/// through `hatchet_proto`'s generated client rather than through this
/// SDK, because this SDK lowercases the whole registered name and so
/// cannot express the second one — and because the official Go and Python
/// SDKs send `CreateWorkflowVersionRequest.name` with the declared case
/// intact (`sdks/go/internal/declaration.go:747` with `:166-172`;
/// `sdks/python/hatchet_sdk/runnables/workflow.py:195` with `:382-387`;
/// both lowercase only the action id). So these two requests are what a
/// Rust worker and a Go or Python worker would send as far as the `name`
/// goes, which is the only thing compared here.
#[tokio::test]
#[ignore = "needs Docker"]
async fn workflow_names_are_case_sensitive_to_the_engine() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("name-case");
    let client = engine.client(&namespace);

    // `harness::namespace` has no trailing `_`; the client normalises one
    // on (`crates/hatchet-client/src/config/namespace.rs:6-16`), so a
    // registered name looks like `<namespace>_agent-run`.
    let lower = format!("{namespace}_agent-run");
    let mixed = format!("{namespace}_Agent-Run");
    let first = harness::within(
        "registering the lowercase name",
        put_workflow(engine, &client, &lower),
    )
    .await
    .expect("lowercase registers");
    let second = harness::within(
        "registering the mixed-case name",
        put_workflow(engine, &client, &mixed),
    )
    .await
    .expect("mixed case registers");

    assert!(
        !first.is_empty() && !second.is_empty(),
        "both got a workflow id"
    );
    // The assertion is written to the *observed* outcome once, and then
    // pinned: whichever way it goes, the README says the same thing.
    assert_ne!(
        first, second,
        "differently-cased names are different workflows to the engine"
    );
}

/// Registers a one-task workflow under `name` verbatim — no lowercasing,
/// no namespacing beyond what the caller put in `name` — and returns the
/// `workflow_id` the engine answers with.
async fn put_workflow(
    engine: &harness::Engine,
    client: &hatchet_client::Client,
    name: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let channel = Channel::from_shared(format!("http://{}", engine.grpc_host_port()))?
        .connect()
        .await?;
    let mut admin = AdminServiceClient::new(channel);
    let mut request = Request::new(CreateWorkflowVersionRequest {
        name: name.to_string(),
        tasks: vec![CreateTaskOpts {
            readable_id: "work".to_string(),
            action: format!("{}:work", name.to_lowercase()),
            inputs: "{}".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", client.config().token()).parse()?,
    );
    Ok(admin.put_workflow(request).await?.into_inner().workflow_id)
}
