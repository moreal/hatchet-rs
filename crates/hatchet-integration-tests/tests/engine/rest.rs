//! The REST management API (`hatchet-rest`) against a real engine (P9
//! criteria 5 and 6).
//!
//! - [`every_operation_is_served_or_clearly_not`] calls each of the 37
//!   operations once and sorts the answers. A transport, auth or
//!   **decoding** failure fails it on either engine; "not served" must be
//!   empty on both (ruling R1: no operation is gated to v0.107.0), and every
//!   refusal must be one the Task 0 spike recorded. It is the coverage guard:
//!   it checks that it called every entry of [`Operation::ALL`].
//! - The other tests check that what a call claims actually happened: a
//!   cancel reaches the handler, a replay runs a failed task again, a cron is
//!   listed and then gone, a log line comes back.
//! - The engine is shared with every other test, so each test takes its own
//!   namespace, worker name and metadata tag, and every list is narrowed to
//!   them (or searched for this test's own row).

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use hatchet_client::{Context, RateLimitDuration, RunOpts, TaskBuilder, TaskError};
use hatchet_rest::{
    CelDebugRequest, CelDebugStatus, CronListQuery, Error, FilterListQuery, FilterSpec,
    FilterUpdate, LogListQuery, Operation, QueueMetricsQuery, RateLimitListQuery, RestClient,
    RunListQuery, RunSelector, ScheduleListQuery, TaskStatus, TriggerOpts, WebhookAuth,
    WebhookListQuery, WebhookSource, WebhookSpec, WebhookUpdate, WorkerListQuery, WorkerStatus,
    WorkflowListQuery, WorkflowMetricsQuery,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::harness;

/// The gap between two polls of the REST API. Not shorter: the engine
/// answers bursts with 429 (Task 0 Probe 5), and a dozen tests poll at once.
const POLL: Duration = Duration::from_millis(500);

/// A well-formed id no engine has handed out.
const NIL: &str = "00000000-0000-4000-8000-000000000000";

/// The window a run is given to start on either engine version.
const START: Duration = Duration::from_secs(60);

/// Polls `probe` until it returns `Some`, within [`harness::RUN_LIMIT`].
async fn eventually<T, F, Fut>(what: &str, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    harness::within(what, async {
        loop {
            if let Some(value) = probe().await {
                return value;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
}

/// Awaits one REST call, bounded.
async fn call<T>(
    what: &str,
    future: impl Future<Output = hatchet_rest::Result<T>>,
) -> hatchet_rest::Result<T> {
    harness::within(what, future).await
}

/// The first task of run `run_id`, once the engine lists one.
async fn task_of(rest: &RestClient, run_id: &str) -> String {
    eventually("the run's task in runs().get", || async {
        let details = rest.runs().get(run_id).await.ok()?;
        details
            .tasks
            .first()
            .map(|task| task.task_external_id.clone())
    })
    .await
}

/// A task that echoes its input.
fn echo(name: &str) -> hatchet_client::Task<Value, Value> {
    TaskBuilder::<Value, Value>::new(name).handler(|_ctx, input: Value| async move { Ok(input) })
}

/// Smoke: the tenant is the harness's, and the rate-limit list reads — and
/// finds a limit put over gRPC.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn the_tenant_and_the_rate_limits_read() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-smoke");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);

    let tenant = call("tenant:get", rest.tenant().get())
        .await
        .expect("tenant:get");
    assert_eq!(tenant.metadata.id, harness::TENANT_ID);
    assert_eq!(
        rest.tenant_id(),
        harness::TENANT_ID,
        "the tenant id comes from the token"
    );

    // Rate limit keys are tenant-global: the namespace goes in by hand.
    let key = format!("{namespace}-limit");
    harness::within(
        "putting a rate limit",
        client.rate_limits().put(&key, 7, RateLimitDuration::Minute),
    )
    .await
    .expect("the limit is put");
    let ours = eventually("the limit in rate-limit:list", || async {
        let page = rest
            .rate_limits()
            .list(RateLimitListQuery::new().search(&key))
            .await
            .ok()?;
        page.rows.into_iter().find(|limit| limit.key == key)
    })
    .await;
    assert_eq!(ours.limit_value, 7);
    assert_eq!(ours.tenant_id, harness::TENANT_ID);
}

/// A finished run is found three ways (`get`, `status`, a tag-narrowed
/// `list`), and the line its handler logged comes back. Through
/// `Client::rest()`, so the client's `rest` feature is exercised too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_run_is_found_three_ways_and_its_log_line_comes_back() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-run-reads");
    let client = engine.client(&namespace);
    let rest = client
        .rest()
        .expect("Client::rest builds on the harness config");
    assert_eq!(
        rest.base_url().trim_end_matches('/'),
        engine.rest_base_url()
    );

    let line = format!("hello from rest {namespace}");
    let logged = line.clone();
    let task =
        TaskBuilder::<Value, Value>::new("logged").handler(move |ctx: Context, input: Value| {
            let logged = logged.clone();
            async move {
                ctx.log(&logged)
                    .await
                    .map_err(|error| TaskError::new(error.to_string()))?;
                Ok(json!({ "echo": input }))
            }
        });
    let running = harness::spawn(
        harness::within(
            "registering the worker",
            client
                .worker(format!("worker-{namespace}"))
                .register(&task)
                .build(),
        )
        .await
        .expect("the worker registers"),
    );

    let since = SystemTime::now() - Duration::from_secs(60);
    let handle = harness::within(
        "triggering the run",
        task.run_no_wait(
            &client,
            &json!({"n": 1}),
            RunOpts::default().metadata("p9", namespace.as_str()),
        ),
    )
    .await
    .expect("the trigger succeeds");
    let output = harness::within_for("the run", START, handle.result())
        .await
        .expect("the run succeeds");
    assert_eq!(output, json!({"echo": {"n": 1}}));
    let run_id = handle.id().to_string();

    // The engine's status row may trail the result: poll until it is final.
    let status = eventually("the REST status to be final", || async {
        let status = rest.runs().status(&run_id).await.ok()?;
        status.is_done().then_some(status)
    })
    .await;
    assert_eq!(status, TaskStatus::Completed);

    let details = eventually("runs().get to report the run completed", || async {
        let details = rest.runs().get(&run_id).await.ok()?;
        (details.run.status == TaskStatus::Completed && !details.tasks.is_empty())
            .then_some(details)
    })
    .await;
    assert_eq!(details.run.metadata.id, run_id);
    // The task's output is there on both engines. The run's own `output`
    // is filled on v0.107.0 but is `{}` on v0.80.0 (measured, both runs
    // of this suite) — the engine's answer, not a decoding gap.
    assert_eq!(
        details.tasks[0].output,
        json!({"echo": {"n": 1}}),
        "{details:#?}"
    );
    let run_output = if harness::requested_version() == "v0.80.0" {
        json!({})
    } else {
        json!({"echo": {"n": 1}})
    };
    assert_eq!(details.run.output, run_output, "{details:#?}");
    let task_run_id = details.tasks[0].task_external_id.clone();

    let found = eventually("the run in a tag-narrowed list", || async {
        let page = rest
            .runs()
            .list(
                RunListQuery::new()
                    .since(since)
                    .additional_metadata([("p9", namespace.as_str())]),
            )
            .await
            .ok()?;
        page.rows
            .into_iter()
            .find(|row| row.workflow_run_external_id == run_id || row.metadata.id == run_id)
    })
    .await;
    assert_eq!(found.status, TaskStatus::Completed);
    // The tag narrows: a run of another test never shows up here.
    let page = call(
        "v1-workflow-run:list",
        rest.runs().list(
            RunListQuery::new()
                .since(since)
                .additional_metadata([("p9", namespace.as_str())]),
        ),
    )
    .await
    .expect("the list reads");
    assert_eq!(page.rows.len(), 1, "{:#?}", page.rows);

    let log = eventually("the log line", || async {
        let page = rest
            .logs()
            .list(&task_run_id, LogListQuery::new())
            .await
            .ok()?;
        page.rows.into_iter().find(|row| row.message == line)
    })
    .await;
    assert_eq!(log.message, line);

    running.stop().await;
}

/// `runs().cancel` over REST reaches the handler as `Context::cancelled`,
/// and the run ends cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn cancel_over_rest_reaches_the_handler() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-cancel");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);

    let (started, mut starts) = mpsc::unbounded_channel::<()>();
    let (stopped, mut stops) = mpsc::unbounded_channel::<()>();
    let hold = TaskBuilder::<Value, Value>::new("hold")
        .execution_timeout(Duration::from_secs(120))
        .handler(move |ctx: Context, _input: Value| {
            let started = started.clone();
            let stopped = stopped.clone();
            async move {
                let _ = started.send(());
                tokio::select! {
                    () = ctx.cancelled() => {
                        let _ = stopped.send(());
                        Err(TaskError::non_retryable("cancelled over REST"))
                    }
                    () = tokio::time::sleep(Duration::from_secs(40)) => Ok(json!({"ok": true})),
                }
            }
        });
    let running = harness::spawn(
        harness::within(
            "registering the worker",
            client
                .worker(format!("worker-{namespace}"))
                .register(&hold)
                .build(),
        )
        .await
        .expect("the worker registers"),
    );

    let handle = harness::within(
        "triggering the run",
        hold.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");
    harness::within_for("the handler starting", START, starts.recv())
        .await
        .expect("the handler reports");
    let task_run_id = task_of(&rest, handle.id()).await;

    let cancelled = call(
        "v1-task:cancel",
        rest.runs().cancel(RunSelector::ids([task_run_id.as_str()])),
    )
    .await
    .expect("cancel is accepted");
    eprintln!(
        "{}: cancel answered ids {cancelled:?}",
        harness::requested_version()
    );
    harness::within_for(
        "the handler seeing the cancellation",
        Duration::from_secs(30),
        stops.recv(),
    )
    .await
    .expect("the handler observes ctx.cancelled()");

    let status = eventually("the REST status to be final", || async {
        let status = rest.runs().status(handle.id()).await.ok()?;
        status.is_done().then_some(status)
    })
    .await;
    assert_eq!(status, TaskStatus::Cancelled);

    running.stop().await;
}

/// `runs().replay` over REST runs a failed task again (the handler's second
/// attempt succeeds); `runs().restore` on a task that was never evicted is
/// accepted — recorded, since the spike saw `requeued: true` for a finished
/// task without checking whether anything was requeued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn replay_over_rest_reruns_a_failed_run() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-replay");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);

    let attempts = Arc::new(AtomicUsize::new(0));
    let (reported, mut reports) = mpsc::unbounded_channel::<usize>();
    let flaky = {
        let attempts = Arc::clone(&attempts);
        TaskBuilder::<Value, Value>::new("flaky").handler(move |_ctx, _input: Value| {
            let attempts = Arc::clone(&attempts);
            let reported = reported.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                let _ = reported.send(attempt);
                if attempt == 0 {
                    Err(TaskError::non_retryable("the first attempt always fails"))
                } else {
                    Ok(json!({"attempt": attempt}))
                }
            }
        })
    };
    let running = harness::spawn(
        harness::within(
            "registering the worker",
            client
                .worker(format!("worker-{namespace}"))
                .register(&flaky)
                .build(),
        )
        .await
        .expect("the worker registers"),
    );

    let handle = harness::within(
        "triggering the run",
        flaky.run_no_wait(&client, &json!({}), RunOpts::default()),
    )
    .await
    .expect("the trigger succeeds");
    assert_eq!(
        harness::within_for("the first attempt", START, reports.recv()).await,
        Some(0)
    );
    harness::within_for("the run failing", START, handle.result())
        .await
        .expect_err("the first attempt fails");
    let status = eventually("the REST status to be FAILED", || async {
        let status = rest.runs().status(handle.id()).await.ok()?;
        status.is_done().then_some(status)
    })
    .await;
    assert_eq!(status, TaskStatus::Failed);
    let task_run_id = task_of(&rest, handle.id()).await;

    let replayed = call(
        "v1-task:replay",
        rest.runs().replay(RunSelector::ids([task_run_id.as_str()])),
    )
    .await
    .expect("replay is accepted");
    eprintln!(
        "{}: replay answered ids {replayed:?}",
        harness::requested_version()
    );
    assert_eq!(
        harness::within_for("the replayed attempt", START, reports.recv()).await,
        Some(1),
        "the replay ran the handler again"
    );
    let status = eventually(
        "the REST status to be COMPLETED after the replay",
        || async {
            let status = rest.runs().status(handle.id()).await.ok()?;
            (status == TaskStatus::Completed).then_some(status)
        },
    )
    .await;
    assert_eq!(status, TaskStatus::Completed);

    // Restore on a task that was never evicted: accepted, as the spike saw
    // for a finished task. Whether anything was requeued is not checked —
    // nothing observable follows (the handler is not called again).
    let restored = call("v1-task:restore", rest.runs().restore(&task_run_id)).await;
    eprintln!(
        "{}: restore of a finished task answered {restored:?}",
        harness::requested_version()
    );
    assert!(restored.is_ok(), "{restored:?}");

    running.stop().await;
}

/// A cron is created, listed, read and deleted — and is gone after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_cron_lives_and_dies() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-crons");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);
    // Building the worker registers the workflow the cron needs; it never
    // has to run, and the expression would not fire before midnight anyway.
    let task = echo("nightly");
    let worker = harness::within(
        "registering the workflow",
        client
            .worker(format!("worker-{namespace}"))
            .register(&task)
            .build(),
    )
    .await
    .expect("the worker registers");
    let cron_name = format!("{namespace}-cron");

    let cron = call(
        "cron-workflow-trigger:create",
        rest.crons().create(
            "nightly",
            &cron_name,
            "0 0 * * *",
            TriggerOpts::new()
                .input(&json!({"full": true}))
                .additional_metadata([("p9", namespace.as_str())])
                .priority(2),
        ),
    )
    .await
    .expect("the cron is created");
    assert_eq!(cron.workflow_name, rest.workflow_name("nightly"));
    assert_eq!(cron.cron, "0 0 * * *");
    assert_eq!(cron.name.as_deref(), Some(cron_name.as_str()));

    let listed = call(
        "cron-workflow:list",
        rest.crons().list(
            CronListQuery::new()
                .workflow_name("nightly")
                .cron_name(&cron_name),
        ),
    )
    .await
    .expect("the list reads");
    assert!(
        listed
            .rows
            .iter()
            .any(|c| c.metadata.id == cron.metadata.id),
        "{listed:#?}"
    );
    assert!(
        listed
            .rows
            .iter()
            .all(|c| c.workflow_name == rest.workflow_name("nightly"))
    );

    let read = call("workflow-cron:get", rest.crons().get(&cron.metadata.id))
        .await
        .expect("get");
    assert_eq!(read.name.as_deref(), Some(cron_name.as_str()));
    assert_eq!(read.input, json!({"full": true}).as_object().cloned());
    assert_eq!(read.priority, Some(2));

    call(
        "workflow-cron:delete",
        rest.crons().delete(&cron.metadata.id),
    )
    .await
    .expect("the cron is deleted");
    let gone = call(
        "workflow-cron:get after delete",
        rest.crons().get(&cron.metadata.id),
    )
    .await
    .expect_err("the cron is gone");
    eprintln!(
        "{}: cron get after delete: {gone:?}",
        harness::requested_version()
    );
    // Both supported engines answer a missing cron with 500 (Task 0 Probe
    // 3); a later engine answering 404 would be the better outcome.
    assert!(
        matches!(
            gone,
            Error::Http { status: 500, .. } | Error::NotFound { .. }
        ),
        "{gone:?}"
    );
    let listed = call(
        "cron-workflow:list after delete",
        rest.crons().list(
            CronListQuery::new()
                .workflow_name("nightly")
                .cron_name(&cron_name),
        ),
    )
    .await
    .expect("the list reads");
    assert!(
        listed
            .rows
            .iter()
            .all(|c| c.metadata.id != cron.metadata.id),
        "{listed:#?}"
    );

    drop(worker);
}

/// A scheduled run is created, listed, read and deleted — and is gone after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_scheduled_run_lives_and_dies() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-schedules");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);
    let task = echo("later");
    let worker = harness::within(
        "registering the workflow",
        client
            .worker(format!("worker-{namespace}"))
            .register(&task)
            .build(),
    )
    .await
    .expect("the worker registers");

    let at = SystemTime::now() + Duration::from_secs(3600);
    let scheduled = call(
        "scheduled-workflow-run:create",
        rest.schedules().create(
            "later",
            at,
            TriggerOpts::new().additional_metadata([("p9", namespace.as_str())]),
        ),
    )
    .await
    .expect("the run is scheduled");
    assert_eq!(scheduled.workflow_name, rest.workflow_name("later"));
    let drift = scheduled
        .trigger_at
        .duration_since(at)
        .unwrap_or_else(|early| early.duration());
    assert!(
        drift < Duration::from_secs(1),
        "trigger_at drifted by {drift:?}"
    );

    let listed = call(
        "workflow-scheduled:list",
        rest.schedules().list(
            ScheduleListQuery::new()
                .workflow_id(&scheduled.workflow_id)
                .additional_metadata([("p9", namespace.as_str())]),
        ),
    )
    .await
    .expect("the list reads");
    assert_eq!(
        listed
            .rows
            .iter()
            .map(|s| s.metadata.id.as_str())
            .collect::<Vec<_>>(),
        vec![scheduled.metadata.id.as_str()]
    );
    let read = call(
        "workflow-scheduled:get",
        rest.schedules().get(&scheduled.metadata.id),
    )
    .await
    .expect("get");
    assert_eq!(read.workflow_id, scheduled.workflow_id);

    call(
        "workflow-scheduled:delete",
        rest.schedules().delete(&scheduled.metadata.id),
    )
    .await
    .expect("the scheduled run is deleted");
    let gone = call(
        "workflow-scheduled:get after delete",
        rest.schedules().get(&scheduled.metadata.id),
    )
    .await
    .expect_err("the scheduled run is gone");
    assert!(matches!(gone, Error::NotFound { .. }), "{gone:?}");

    drop(worker);
}

/// A registered workflow is listed and found by name; deleting one makes
/// `find` come back empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn workflows_are_listed_found_and_deleted() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-workflows");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);
    let keep = echo("keep");
    let throwaway = echo("throwaway");
    let worker = harness::within(
        "registering the workflows",
        client
            .worker(format!("worker-{namespace}"))
            .register(&keep)
            .register(&throwaway)
            .build(),
    )
    .await
    .expect("the worker registers");

    // `name` is a substring search of the namespaced name.
    let page = call(
        "workflow:list",
        rest.workflows().list(WorkflowListQuery::new().name("keep")),
    )
    .await
    .expect("the list reads");
    assert!(
        page.rows
            .iter()
            .any(|w| w.name == rest.workflow_name("keep")),
        "{:?}",
        page.rows.iter().map(|w| &w.name).collect::<Vec<_>>()
    );

    let kept = call("find keep", rest.workflows().find("keep"))
        .await
        .expect("find")
        .expect("the registered workflow is found");
    let doomed = call("find throwaway", rest.workflows().find("throwaway"))
        .await
        .expect("find")
        .expect("the registered workflow is found");
    assert_ne!(kept.metadata.id, doomed.metadata.id);

    call(
        "workflow:delete",
        rest.workflows().delete(&doomed.metadata.id),
    )
    .await
    .expect("the workflow is deleted");
    let after = call(
        "find throwaway after delete",
        rest.workflows().find("throwaway"),
    )
    .await
    .expect("find");
    assert!(after.is_none(), "{after:?}");
    assert!(
        call("find keep after delete", rest.workflows().find("keep"))
            .await
            .expect("find")
            .is_some(),
        "the other workflow is untouched"
    );

    drop(worker);
}

/// `workers().pause`/`unpause` decode on both supported engines even though
/// the `worker:update` answer carries `"actions": null` and omits `labels`
/// and `registeredWorkflows` (a `null` list reads as empty).
fn worker_update_answer<T: std::fmt::Debug>(result: &hatchet_rest::Result<T>) {
    assert!(result.is_ok(), "worker:update decodes: {result:?}");
}

/// Our worker is listed and read; `pause` and `unpause` take effect (a
/// `get` reads `PAUSED`, then `ACTIVE`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn our_worker_is_listed_and_can_be_paused() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-workers");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);
    let task = echo("idle");
    let name = format!("worker-{namespace}");
    let running = harness::spawn(
        harness::within(
            "registering the worker",
            client.worker(name.as_str()).register(&task).build(),
        )
        .await
        .expect("the worker registers"),
    );

    let ours = eventually("our worker in worker:list", || async {
        let page = rest.workers().list(WorkerListQuery::new()).await.ok()?;
        page.rows.into_iter().find(|w| w.name == name)
    })
    .await;
    let detail = call("worker:get", rest.workers().get(&ours.metadata.id))
        .await
        .expect("get");
    assert_eq!(detail.name, name);
    assert!(
        detail
            .registered_workflows
            .iter()
            .any(|w| w.name == rest.workflow_name("idle")),
        "{:?}",
        detail.registered_workflows
    );
    eprintln!(
        "{}: worker status {:?}, runtime info {:?}, slots {:?}",
        harness::requested_version(),
        detail.status,
        detail.runtime_info,
        detail.slot_config
    );

    // The engine applies both calls: a `get` afterwards reads `PAUSED`, then
    // `ACTIVE`. Its `worker:update` answer carries `"actions": null` (a
    // `get` of the same worker has the array); `Worker` reads that as empty.
    let paused = call(
        "worker:update (pause)",
        rest.workers().pause(&ours.metadata.id),
    )
    .await;
    worker_update_answer(&paused);
    let read = call(
        "worker:get after pause",
        rest.workers().get(&ours.metadata.id),
    )
    .await
    .expect("get");
    assert_eq!(read.status, Some(WorkerStatus::Paused));
    let resumed = call(
        "worker:update (unpause)",
        rest.workers().unpause(&ours.metadata.id),
    )
    .await;
    worker_update_answer(&resumed);
    let read = call(
        "worker:get after unpause",
        rest.workers().get(&ours.metadata.id),
    )
    .await
    .expect("get");
    assert_eq!(read.status, Some(WorkerStatus::Active));

    running.stop().await;
}

/// Metrics: the task-queue counts read; the deprecated queue metrics are a
/// 400 `Error::Api`; the workflow metrics answer as pinned below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn metrics_answer_as_recorded() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-metrics");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);
    let task = echo("measured");
    let worker = harness::within(
        "registering the workflow",
        client
            .worker(format!("worker-{namespace}"))
            .register(&task)
            .build(),
    )
    .await
    .expect("the worker registers");
    let workflow = call("find", rest.workflows().find("measured"))
        .await
        .expect("find")
        .expect("the registered workflow is found");

    let queues = call(
        "tenant:get:step-run-queue-metrics",
        rest.metrics().task_queue(),
    )
    .await;
    assert!(queues.is_ok(), "{queues:?}");

    let deprecated = call(
        "tenant:get:queue-metrics",
        rest.metrics().queue(QueueMetricsQuery::new()),
    )
    .await
    .expect_err("the engine refuses the deprecated call");
    let Error::Api {
        status: 400,
        errors,
        ..
    } = &deprecated
    else {
        panic!("expected a 400 Error::Api, got {deprecated:?}");
    };
    assert!(
        errors.iter().any(|e| e.description.contains("deprecated")),
        "{errors:?}"
    );

    let metrics = call(
        "workflow:get:metrics",
        rest.metrics()
            .workflow(&workflow.metadata.id, WorkflowMetricsQuery::new()),
    )
    .await;
    eprintln!(
        "{}: workflow metrics answered {metrics:?}",
        harness::requested_version()
    );
    assert!(
        matches!(metrics, Err(Error::Http { status: 500, .. })),
        "the spike saw 500 on both engines: {metrics:?}"
    );

    drop(worker);
}

/// A filter goes create → get → list → update → delete, and is gone after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_filter_goes_round_trip() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-filters");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);
    let task = echo("filtered");
    let worker = harness::within(
        "registering the workflow",
        client
            .worker(format!("worker-{namespace}"))
            .register(&task)
            .build(),
    )
    .await
    .expect("the worker registers");
    let workflow = call("find", rest.workflows().find("filtered"))
        .await
        .expect("find")
        .expect("the registered workflow is found");
    let scope = format!("{namespace}-scope");

    let created = call(
        "v1-filter:create",
        rest.filters().create(
            FilterSpec::new(&workflow.metadata.id, &scope, "input.x == 1")
                .payload(&json!({"k": 1})),
        ),
    )
    .await
    .expect("the filter is created");
    assert_eq!(created.workflow_id, workflow.metadata.id);
    assert_eq!(created.scope, scope);
    assert_eq!(created.expression, "input.x == 1");
    assert_eq!(created.payload, json!({"k": 1}).as_object().cloned());

    let read = call("v1-filter:get", rest.filters().get(&created.metadata.id))
        .await
        .expect("get");
    assert_eq!(read.expression, "input.x == 1");
    let listed = call(
        "v1-filter:list",
        rest.filters()
            .list(FilterListQuery::new().scopes([scope.as_str()])),
    )
    .await
    .expect("the list reads");
    assert_eq!(
        listed
            .rows
            .iter()
            .map(|f| f.metadata.id.as_str())
            .collect::<Vec<_>>(),
        vec![created.metadata.id.as_str()]
    );

    let updated = call(
        "v1-filter:update",
        rest.filters().update(
            &created.metadata.id,
            FilterUpdate::new().expression("input.x == 2"),
        ),
    )
    .await
    .expect("the filter is updated");
    assert_eq!(updated.expression, "input.x == 2");
    assert_eq!(updated.scope, scope, "an update leaves the rest alone");

    let deleted = call(
        "v1-filter:delete",
        rest.filters().delete(&created.metadata.id),
    )
    .await
    .expect("the filter is deleted");
    assert_eq!(
        deleted.metadata.id, created.metadata.id,
        "delete returns the resource"
    );
    let gone = call(
        "v1-filter:get after delete",
        rest.filters().get(&created.metadata.id),
    )
    .await
    .expect_err("the filter is gone");
    assert!(matches!(gone, Error::NotFound { .. }), "{gone:?}");

    drop(worker);
}

/// A webhook goes create → get → list → update → delete, and is gone after;
/// its secret is never echoed back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn a_webhook_goes_round_trip() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-webhooks");
    let rest = engine.rest(&namespace);
    let hook = format!("{namespace}-hook");

    let created = call(
        "v1-webhook:create",
        rest.webhooks().create(WebhookSpec::new(
            &hook,
            WebhookSource::Generic,
            "input.type",
            WebhookAuth::basic("user", "s3cret-password"),
        )),
    )
    .await
    .expect("the webhook is created");
    assert_eq!(created.name, hook);
    assert_eq!(created.event_key_expression, "input.type");
    assert!(
        !format!("{created:?}").contains("s3cret-password"),
        "the password is not echoed back: {created:?}"
    );

    let read = call("v1-webhook:get", rest.webhooks().get(&hook))
        .await
        .expect("get");
    assert_eq!(read.metadata.id, created.metadata.id);
    let listed = call(
        "v1-webhook:list",
        rest.webhooks()
            .list(WebhookListQuery::new().webhook_names([hook.as_str()])),
    )
    .await
    .expect("the list reads");
    assert_eq!(
        listed
            .rows
            .iter()
            .map(|w| w.name.as_str())
            .collect::<Vec<_>>(),
        vec![hook.as_str()]
    );

    let updated = call(
        "v1-webhook:update",
        rest.webhooks().update(
            &hook,
            WebhookUpdate::new().event_key_expression("input.kind"),
        ),
    )
    .await
    .expect("the webhook is updated");
    assert_eq!(updated.event_key_expression, "input.kind");

    let deleted = call("v1-webhook:delete", rest.webhooks().delete(&hook))
        .await
        .expect("delete");
    assert_eq!(deleted.name, hook, "delete returns the resource");
    let gone = call("v1-webhook:get after delete", rest.webhooks().get(&hook))
        .await
        .expect_err("the webhook is gone");
    assert!(matches!(gone, Error::NotFound { .. }), "{gone:?}");
}

/// CEL: a true expression is `Ok` with a true output; a syntax error, which
/// the engine answers with 200 and an `error` field, is an `Err`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn cel_evaluates_and_a_syntax_error_is_an_error() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-cel");
    let rest = engine.rest(&namespace);

    let verdict = call(
        "v1-cel:debug",
        rest.cel()
            .debug(CelDebugRequest::new("input.x > 1", &json!({"x": 2}))),
    )
    .await
    .expect("a valid expression evaluates");
    assert_eq!(verdict.output, Some(true), "{verdict:?}");
    assert_eq!(verdict.status, Some(CelDebugStatus::Success), "{verdict:?}");

    let falsy = call(
        "v1-cel:debug (false)",
        rest.cel()
            .debug(CelDebugRequest::new("input.x > 1", &json!({"x": 0}))),
    )
    .await
    .expect("a valid expression evaluates");
    assert_eq!(falsy.output, Some(false), "{falsy:?}");

    let broken = call(
        "v1-cel:debug (syntax error)",
        rest.cel()
            .debug(CelDebugRequest::new("this is not cel ((", &json!({"x": 2}))),
    )
    .await
    .expect_err("a syntax error is an error");
    let Error::Api {
        status: 200,
        errors,
        ..
    } = &broken
    else {
        panic!("expected Error::Api with status 200, got {broken:?}");
    };
    assert!(!errors.is_empty(), "{broken:?}");
}

/// What the engine answers maps to the documented `Error` variants: a
/// refused token is `Forbidden`, an unknown id is `NotFound`.
///
/// An unknown *route* is not tested: `hatchet-rest` sends only the 37
/// operations of [`Operation::ALL`] and exposes no raw request, so no call
/// can reach a path the engine does not route. (The spike saw such a path
/// answered `403` with a `null` body — see Task 0 Probe 3.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn errors_map_on_a_real_engine() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-errors");
    let rest = engine.rest(&namespace);

    // Same claims, broken signature: the client builds (it reads the claims
    // without checking the signature) and the engine refuses it.
    let token = engine.token();
    let (unsigned, _signature) = token.rsplit_once('.').expect("a JWT has three parts");
    let forged = format!("{unsigned}.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
    let impostor = engine
        .rest_builder()
        .token(forged)
        .namespace(namespace.as_str())
        .build()
        .expect("the claims still parse");
    let refused = call("tenant:get with a forged token", impostor.tenant().get())
        .await
        .expect_err("the engine refuses a forged token");
    assert!(
        matches!(refused, Error::Forbidden { status: 403, .. }),
        "{refused:?}"
    );
    assert_eq!(refused.operation(), Some(Operation::TenantGet));
    let refused = call(
        "workflow:list with a forged token",
        impostor.workflows().list(WorkflowListQuery::new()),
    )
    .await
    .expect_err("the engine refuses a forged token");
    assert!(
        matches!(refused, Error::Forbidden { status: 403, .. }),
        "{refused:?}"
    );

    for (what, result) in [
        (
            "v1-workflow-run:get",
            call("run get", rest.runs().get(NIL)).await.map(drop),
        ),
        (
            "v1-workflow-run:get-status",
            call("run status", rest.runs().status(NIL)).await.map(drop),
        ),
        (
            "v1-task:restore",
            call("restore", rest.runs().restore(NIL)).await.map(drop),
        ),
        (
            "v1-filter:get",
            call("filter get", rest.filters().get(NIL)).await.map(drop),
        ),
        (
            "worker:get",
            call("worker get", rest.workers().get(NIL)).await.map(drop),
        ),
        (
            "workflow-scheduled:get",
            call("schedule get", rest.schedules().get(NIL))
                .await
                .map(drop),
        ),
        (
            "v1-webhook:get",
            call(
                "webhook get",
                rest.webhooks().get(&format!("{namespace}-none")),
            )
            .await
            .map(drop),
        ),
    ] {
        let error = result.expect_err(what);
        assert!(matches!(error, Error::NotFound { .. }), "{what}: {error:?}");
        assert_eq!(error.status(), Some(404), "{what}");
    }
}

/// How one call came out.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    /// 2xx, and the body decoded.
    Ok,
    /// The engine does not serve it (router 404 or 501).
    NotSupported,
    /// The engine answered with an error about *this* request — served,
    /// just refused.
    Answered(u16),
    /// Our side is wrong: no connection, a refused token, or a 2xx this
    /// crate could not decode.
    Broken(String),
}

fn outcome<T>(result: Result<T, Error>) -> Outcome {
    match result {
        Ok(_) => Outcome::Ok,
        Err(Error::NotSupportedByEngine { .. }) => Outcome::NotSupported,
        Err(error @ (Error::Transport { .. } | Error::Forbidden { .. } | Error::Json { .. })) => {
            Outcome::Broken(error.to_string())
        }
        Err(error) => Outcome::Answered(error.status().unwrap_or(0)),
    }
}

/// The refusals the Task 0 spike recorded, on both engines alike:
/// branching a task that is not durable is `500`, the deprecated queue
/// metrics are `400`, and the workflow metrics were `500` for every
/// workflow tried.
const ANSWERED_BY_DESIGN: &[(Operation, u16)] = &[
    (Operation::V1DurableTaskBranch, 500),
    (Operation::WorkflowGetMetrics, 500),
    (Operation::TenantGetQueueMetrics, 400),
];

/// Every operation once, on whatever engine this binary runs against; the
/// coverage guard for criteria 5 and 6.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn every_operation_is_served_or_clearly_not() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("rest-every-op");
    let client = engine.client(&namespace);
    let rest = engine.rest(&namespace);

    // Fixtures: a workflow with a finished run and a log line, a worker, a
    // throwaway workflow to delete, a rate limit.
    let greet = TaskBuilder::<Value, Value>::new("greet").handler(
        |ctx: Context, input: Value| async move {
            let _ = ctx.log("rest every-op line").await;
            Ok(input)
        },
    );
    let throwaway = echo("throwaway");
    let worker_name = format!("worker-{namespace}");
    let running = harness::spawn(
        harness::within(
            "registering the worker",
            client
                .worker(worker_name.as_str())
                .register(&greet)
                .register(&throwaway)
                .build(),
        )
        .await
        .expect("the worker registers"),
    );
    let key = format!("{namespace}-limit");
    harness::within(
        "putting a rate limit",
        client.rate_limits().put(&key, 5, RateLimitDuration::Minute),
    )
    .await
    .expect("the limit is put");
    let since = SystemTime::now() - Duration::from_secs(60);
    let handle = harness::within(
        "triggering the fixture run",
        greet.run_no_wait(
            &client,
            &json!({"x": 1}),
            RunOpts::default().metadata("p9", namespace.as_str()),
        ),
    )
    .await
    .expect("the trigger succeeds");
    harness::within_for("the fixture run", START, handle.result())
        .await
        .expect("the fixture run succeeds");
    let run_id = handle.id().to_string();
    let task_id = task_of(&rest, &run_id).await;

    let mut outcomes: Vec<(Operation, Outcome)> = Vec::new();
    let mut record = |op: Operation, result: Outcome| outcomes.push((op, result));

    // runs + logs
    record(
        Operation::V1WorkflowRunGet,
        outcome(rest.runs().get(&run_id).await),
    );
    record(
        Operation::V1WorkflowRunGetStatus,
        outcome(rest.runs().status(&run_id).await),
    );
    record(
        Operation::V1WorkflowRunList,
        outcome(
            rest.runs()
                .list(
                    RunListQuery::new()
                        .since(since)
                        .additional_metadata([("p9", namespace.as_str())]),
                )
                .await,
        ),
    );
    record(
        Operation::V1LogLineList,
        outcome(rest.logs().list(&task_id, LogListQuery::new()).await),
    );
    record(
        Operation::V1TaskRestore,
        outcome(rest.runs().restore(&task_id).await),
    );
    record(
        Operation::V1DurableTaskBranch,
        outcome(rest.runs().branch_durable_task(&task_id, 1, 1).await),
    );
    record(
        Operation::V1TaskCancel,
        outcome(
            rest.runs()
                .cancel(RunSelector::ids([task_id.as_str()]))
                .await,
        ),
    );
    record(
        Operation::V1TaskReplay,
        outcome(
            rest.runs()
                .replay(RunSelector::ids([task_id.as_str()]))
                .await,
        ),
    );

    // workflows (list first: several operations need the id)
    let workflows = rest
        .workflows()
        .list(WorkflowListQuery::new().name("greet"))
        .await;
    let workflow_id = workflows
        .as_ref()
        .ok()
        .and_then(|page| {
            page.rows
                .iter()
                .find(|w| w.name == rest.workflow_name("greet"))
        })
        .map(|w| w.metadata.id.clone())
        .unwrap_or_else(|| NIL.to_string());
    record(Operation::WorkflowList, outcome(workflows));

    // crons
    let cron = rest
        .crons()
        .create(
            "greet",
            &format!("{namespace}-cron"),
            "0 0 1 1 *",
            TriggerOpts::new(),
        )
        .await;
    let cron_id = cron
        .as_ref()
        .map(|c| c.metadata.id.clone())
        .unwrap_or_else(|_| NIL.to_string());
    record(Operation::CronWorkflowTriggerCreate, outcome(cron));
    record(
        Operation::CronWorkflowList,
        outcome(
            rest.crons()
                .list(CronListQuery::new().workflow_name("greet"))
                .await,
        ),
    );
    record(
        Operation::WorkflowCronGet,
        outcome(rest.crons().get(&cron_id).await),
    );
    record(
        Operation::WorkflowCronDelete,
        outcome(rest.crons().delete(&cron_id).await),
    );

    // schedules
    let scheduled = rest
        .schedules()
        .create(
            "greet",
            SystemTime::now() + Duration::from_secs(3600),
            TriggerOpts::new(),
        )
        .await;
    let scheduled_id = scheduled
        .as_ref()
        .map(|s| s.metadata.id.clone())
        .unwrap_or_else(|_| NIL.to_string());
    record(Operation::ScheduledWorkflowRunCreate, outcome(scheduled));
    record(
        Operation::WorkflowScheduledList,
        outcome(
            rest.schedules()
                .list(ScheduleListQuery::new().workflow_id(&workflow_id))
                .await,
        ),
    );
    record(
        Operation::WorkflowScheduledGet,
        outcome(rest.schedules().get(&scheduled_id).await),
    );
    record(
        Operation::WorkflowScheduledDelete,
        outcome(rest.schedules().delete(&scheduled_id).await),
    );

    // workers
    let workers = rest.workers().list(WorkerListQuery::new()).await;
    let worker_id = workers
        .as_ref()
        .ok()
        .and_then(|page| page.rows.iter().find(|w| w.name == worker_name))
        .map(|w| w.metadata.id.clone())
        .unwrap_or_else(|| NIL.to_string());
    record(Operation::WorkerList, outcome(workers));
    record(
        Operation::WorkerGet,
        outcome(rest.workers().get(&worker_id).await),
    );
    record(
        Operation::WorkerUpdate,
        outcome(rest.workers().unpause(&worker_id).await),
    );

    // metrics, rate limits, tenant
    record(
        Operation::WorkflowGetMetrics,
        outcome(
            rest.metrics()
                .workflow(&workflow_id, WorkflowMetricsQuery::new())
                .await,
        ),
    );
    record(
        Operation::TenantGetQueueMetrics,
        outcome(rest.metrics().queue(QueueMetricsQuery::new()).await),
    );
    record(
        Operation::TenantGetStepRunQueueMetrics,
        outcome(rest.metrics().task_queue().await),
    );
    record(
        Operation::RateLimitList,
        outcome(
            rest.rate_limits()
                .list(RateLimitListQuery::new().search(&key))
                .await,
        ),
    );
    record(Operation::TenantGet, outcome(rest.tenant().get().await));

    // filters
    let scope = format!("{namespace}-scope");
    let filter = rest
        .filters()
        .create(FilterSpec::new(&workflow_id, &scope, "input.x == 1"))
        .await;
    let filter_id = filter
        .as_ref()
        .map(|f| f.metadata.id.clone())
        .unwrap_or_else(|_| NIL.to_string());
    record(Operation::V1FilterCreate, outcome(filter));
    record(
        Operation::V1FilterList,
        outcome(
            rest.filters()
                .list(FilterListQuery::new().scopes([scope.as_str()]))
                .await,
        ),
    );
    record(
        Operation::V1FilterGet,
        outcome(rest.filters().get(&filter_id).await),
    );
    record(
        Operation::V1FilterUpdate,
        outcome(
            rest.filters()
                .update(&filter_id, FilterUpdate::new().expression("input.x == 2"))
                .await,
        ),
    );
    record(
        Operation::V1FilterDelete,
        outcome(rest.filters().delete(&filter_id).await),
    );

    // webhooks
    let hook = format!("{namespace}-hook");
    record(
        Operation::V1WebhookCreate,
        outcome(
            rest.webhooks()
                .create(WebhookSpec::new(
                    &hook,
                    WebhookSource::Generic,
                    "input.type",
                    WebhookAuth::basic("u", "p"),
                ))
                .await,
        ),
    );
    record(
        Operation::V1WebhookList,
        outcome(
            rest.webhooks()
                .list(WebhookListQuery::new().webhook_names([hook.as_str()]))
                .await,
        ),
    );
    record(
        Operation::V1WebhookGet,
        outcome(rest.webhooks().get(&hook).await),
    );
    record(
        Operation::V1WebhookUpdate,
        outcome(
            rest.webhooks()
                .update(
                    &hook,
                    WebhookUpdate::new().event_key_expression("input.kind"),
                )
                .await,
        ),
    );
    record(
        Operation::V1WebhookDelete,
        outcome(rest.webhooks().delete(&hook).await),
    );

    // CEL
    record(
        Operation::V1CelDebug,
        outcome(
            rest.cel()
                .debug(CelDebugRequest::new("input.x == 1", &json!({"x": 1})))
                .await,
        ),
    );

    // workflow delete last: it removes a fixture
    let throwaway_id = rest
        .workflows()
        .find("throwaway")
        .await
        .ok()
        .flatten()
        .map(|w| w.metadata.id)
        .unwrap_or_else(|| NIL.to_string());
    record(
        Operation::WorkflowDelete,
        outcome(rest.workflows().delete(&throwaway_id).await),
    );

    running.stop().await;

    // The table, in the log whatever happens next.
    let version = harness::requested_version();
    for (op, result) in &outcomes {
        eprintln!("TABLE\t{version}\t{}\t{result:?}", op.route().operation_id);
    }
    let seen: BTreeSet<Operation> = outcomes.iter().map(|(op, _)| *op).collect();
    let all: BTreeSet<Operation> = Operation::ALL.iter().copied().collect();
    assert_eq!(seen, all, "every operation is called");
    assert_eq!(
        outcomes.len(),
        Operation::ALL.len(),
        "and each exactly once"
    );
    assert_eq!(Operation::ALL.len(), 37);

    let broken: Vec<_> = outcomes
        .iter()
        .filter(|(_, o)| matches!(o, Outcome::Broken(_)))
        .collect();
    assert!(broken.is_empty(), "our side failed: {broken:#?}");
    let not_supported: Vec<_> = outcomes
        .iter()
        .filter(|(_, o)| *o == Outcome::NotSupported)
        .collect();
    assert!(
        not_supported.is_empty(),
        "ruling R1: both engines serve all 37: {not_supported:#?}"
    );
    let answered: BTreeSet<(Operation, u16)> = outcomes
        .iter()
        .filter_map(|(op, o)| match o {
            Outcome::Answered(status) => Some((*op, *status)),
            _ => None,
        })
        .collect();
    let expected: BTreeSet<(Operation, u16)> = ANSWERED_BY_DESIGN.iter().copied().collect();
    assert_eq!(
        answered, expected,
        "a refusal differs from what the spike recorded"
    );
}
