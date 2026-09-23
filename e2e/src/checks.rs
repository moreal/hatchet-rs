//! The scenarios `e2e-check` runs against the worker, from outside it:
//! each one triggers work over gRPC or REST and waits — always with a
//! limit — for what should follow.

use std::future::Future;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hatchet_client::{
    BATCH_MIN_ENGINE_VERSION, Client, Error, OutputStream, PushOpts, RunOpts, RunStatus, Task,
};
use hatchet_rest::{
    LogListQuery, RestClient, RunListQuery, TaskStatus, TriggerOpts, Worker as RestWorker,
    WorkerListQuery, WorkerStatus,
};
use serde_json::{Value, json};

use crate::declare::{
    self, Approval, Chunks, Cleaned, Declarations, Greeting, Hold, Order, OrderCreated, Word,
};
use crate::report::{Report, Row, Status};
use crate::wait::{bounded, engine_version, eventually};

/// How long the engine and its REST API get to answer at all.
const ENGINE_LIMIT: Duration = Duration::from_secs(120);
/// How long the worker gets to show up, registered and active.
const REGISTER_LIMIT: Duration = Duration::from_secs(90);
/// How long one run (or one thing a run leaves behind) gets.
const RUN_LIMIT: Duration = Duration::from_secs(60);
/// A scheduled run waits for the engine's scheduler to pick it up.
const SCHEDULE_LIMIT: Duration = Duration::from_secs(90);
/// The outer bound on any one scenario.
const SCENARIO_LIMIT: Duration = Duration::from_secs(120);
/// How long the durable scenario waits after each approval event before
/// pushing it again — never under five seconds (AGENTS.md).
const PUSH_EVERY: Duration = Duration::from_secs(10);
/// How many approval events it pushes at most.
const MAX_PUSHES: u32 = 6;
/// How many chunks the output-stream scenario asks for.
const STREAM_CHUNKS: usize = 3;
/// The metadata key every triggered run is tagged with.
const TAG_KEY: &str = "e2e";

/// A scenario that did not fail.
#[derive(Debug)]
pub enum Verdict {
    /// It showed what it set out to show.
    Pass(String),
    /// It does not apply to this engine.
    Skip(String),
}

/// A scenario's outcome: a verdict, or why it failed.
pub type Outcome = Result<Verdict, String>;

/// What every scenario needs.
pub struct Env {
    /// The gRPC client, configured from the environment.
    pub client: Client,
    /// The REST client, on the same configuration.
    pub rest: RestClient,
    /// The declarations the worker registered.
    pub decl: Declarations,
    /// The version the engine reports.
    pub version: String,
    /// Whether the engine batches (`BATCH_MIN_ENGINE_VERSION` or newer).
    pub batching: bool,
    run_tag: String,
}

impl Env {
    /// Connects, waits for gRPC and REST to answer, and checks the engine
    /// is the version this run was asked to test (when `expected` is set).
    ///
    /// # Errors
    ///
    /// Why the engine is not usable, as a sentence for the report.
    pub async fn connect(expected: Option<&str>) -> Result<Self, String> {
        let client =
            Client::from_env().map_err(|error| format!("client configuration: {error}"))?;
        let version = engine_version(&client, ENGINE_LIMIT).await?;
        if let Some(expected) = expected
            && crate::version::same(&version, expected) != Some(true)
        {
            return Err(format!(
                "the engine reports {version}, but this run was asked to test {expected}"
            ));
        }
        let rest = client
            .rest()
            .map_err(|error| format!("REST client: {error}"))?;
        let rest_ref = &rest;
        eventually(
            "the REST API to answer tenant:get",
            ENGINE_LIMIT,
            move || tenant_answers(rest_ref),
        )
        .await?;
        let batching =
            crate::version::at_least(&version, BATCH_MIN_ENGINE_VERSION).ok_or_else(|| {
                format!(
                    "cannot compare the engine version {version:?} with {BATCH_MIN_ENGINE_VERSION}"
                )
            })?;
        Ok(Self {
            client,
            rest,
            decl: declare::declarations(),
            version,
            batching,
            run_tag: run_tag(),
        })
    }

    /// A tag no other run of this check has used, for one scenario.
    fn tag(&self, scenario: &str) -> String {
        format!("{}-{scenario}", self.run_tag)
    }
}

/// Runs every scenario after `engine-ready`, in order, into `report`.
///
/// If the worker never shows up, the rest are reported as failed without
/// being run — each would only wait out its own limit.
pub async fn run_all(env: &Env, report: &mut Report, forced: Option<&str>) {
    let registered = measure("worker-registered", worker_registered(env)).await;
    let worker_up = registered.status == Status::Pass;
    report.push(registered.forced(forced));

    macro_rules! then {
        ($name:literal, $scenario:expr) => {{
            let row = if worker_up {
                measure($name, $scenario).await
            } else {
                Row::new(
                    $name,
                    Status::Fail,
                    "not run: worker-registered failed",
                    Duration::ZERO,
                )
            };
            report.push(row.forced(forced));
        }};
    }

    then!("standalone-grpc", standalone_grpc(env));
    then!("task-log-rest", task_log_rest(env));
    then!("schedule-rest", schedule_rest(env));
    then!("dag-success", dag_success(env));
    then!("dag-on-failure", dag_on_failure(env));
    then!("event-trigger", event_trigger(env));
    then!("durable-event", durable_event(env));
    then!("batch", batch(env));
    then!("output-stream", output_stream(env));
    then!("cancel", cancel(env));
}

/// Runs one scenario under [`SCENARIO_LIMIT`], times it, and says so on
/// stdout as it goes (the table comes at the end).
async fn measure(name: &'static str, scenario: impl Future<Output = Outcome>) -> Row {
    let started = Instant::now();
    let (status, detail) = match tokio::time::timeout(SCENARIO_LIMIT, scenario).await {
        Ok(Ok(Verdict::Pass(detail))) => (Status::Pass, detail),
        Ok(Ok(Verdict::Skip(reason))) => (Status::Skip, reason),
        Ok(Err(reason)) => (Status::Fail, reason),
        Err(_) => (
            Status::Fail,
            format!("did not finish within {}s", SCENARIO_LIMIT.as_secs()),
        ),
    };
    let elapsed = started.elapsed();
    println!(
        "e2e-check: {name}: {} ({:.1}s)",
        status.as_str(),
        elapsed.as_secs_f64()
    );
    Row::new(name, status, detail, elapsed)
}

// ---------------------------------------------------------------------
// Scenarios.

async fn worker_registered(env: &Env) -> Outcome {
    let rest = &env.rest;
    let batching = env.batching;
    let worker = eventually(
        "the e2e worker to be ACTIVE with every action",
        REGISTER_LIMIT,
        move || active_worker(rest, batching),
    )
    .await?;
    let has_batch = has_action(&worker, declare::WORD_LENGTHS);
    if has_batch != env.batching {
        return Err(format!(
            "the batch task is {}registered, but engine {} is {} {BATCH_MIN_ENGINE_VERSION} \
             (BATCH_MIN_ENGINE_VERSION)",
            if has_batch { "" } else { "not " },
            env.version,
            if env.batching { "at least" } else { "below" },
        ));
    }
    Ok(Verdict::Pass(format!(
        "worker {} ACTIVE with {} action(s); batch task registered: {has_batch}",
        worker.metadata.id,
        worker.actions.len()
    )))
}

async fn standalone_grpc(env: &Env) -> Outcome {
    let tag = env.tag("grpc");
    let handle = env
        .decl
        .greet
        .run_no_wait(
            &env.client,
            &Greeting {
                name: "grpc".to_string(),
            },
            RunOpts::default().metadata(TAG_KEY, tag.as_str()),
        )
        .await
        .map_err(|error| format!("trigger: {error}"))?;
    let greeted = bounded("the run's result", RUN_LIMIT, handle.result())
        .await?
        .map_err(|error| format!("run {}: {error}", handle.id()))?;
    expect_eq("the output", &greeted.message, &"Hello, grpc!".to_string())?;
    Ok(Verdict::Pass(format!(
        "run {} said {:?}",
        handle.id(),
        greeted.message
    )))
}

async fn task_log_rest(env: &Env) -> Outcome {
    let name = format!("log-{}", env.run_tag);
    let handle = env
        .decl
        .greet
        .run_no_wait(
            &env.client,
            &Greeting { name: name.clone() },
            RunOpts::default(),
        )
        .await
        .map_err(|error| format!("trigger: {error}"))?;
    bounded("the run's result", RUN_LIMIT, handle.result())
        .await?
        .map_err(|error| format!("run {}: {error}", handle.id()))?;

    let rest = &env.rest;
    let run_id = handle.id();
    let task_run_id = eventually("the run's task row in runs().get", RUN_LIMIT, move || {
        first_task_run(rest, run_id)
    })
    .await?;
    let line = declare::greeting_log_line(&name);
    let (task, wanted) = (task_run_id.as_str(), line.as_str());
    eventually("the handler's log line over REST", RUN_LIMIT, move || {
        has_log_line(rest, task, wanted)
    })
    .await?;
    Ok(Verdict::Pass(format!(
        "task run {task_run_id} logged {line:?}"
    )))
}

async fn schedule_rest(env: &Env) -> Outcome {
    let tag = env.tag("rest");
    let since = SystemTime::now() - Duration::from_secs(60);
    let scheduled = env
        .rest
        .schedules()
        .create(
            declare::GREET,
            SystemTime::now(),
            TriggerOpts::new()
                .input(&Greeting {
                    name: "rest".to_string(),
                })
                .additional_metadata([(TAG_KEY, tag.as_str())]),
        )
        .await
        .map_err(|error| format!("scheduled-workflow-run:create: {error}"))?;
    let rest = &env.rest;
    let tag_ref = tag.as_str();
    let output = eventually("the scheduled run to complete", SCHEDULE_LIMIT, move || {
        completed_output_by_tag(rest, since, tag_ref)
    })
    .await?;
    expect_eq("the output", &output, &json!({"message": "Hello, rest!"}))?;
    Ok(Verdict::Pass(format!(
        "schedule {} ran and said \"Hello, rest!\"",
        scheduled.metadata.id
    )))
}

async fn dag_success(env: &Env) -> Outcome {
    let order = Order {
        id: format!("ord-{}", env.run_tag),
        items: 3,
        fail: false,
    };
    let result = bounded(
        "the DAG run",
        RUN_LIMIT,
        env.decl
            .order_flow
            .run(&env.client, &order, RunOpts::default()),
    )
    .await?
    .map_err(|error| error.to_string())?;
    let fetched = result
        .output(&env.decl.fetch)
        .map_err(|error| error.to_string())?;
    let summary = result
        .output(&env.decl.summarize)
        .map_err(|error| error.to_string())?;
    expect_eq("fetch's total", &fetched.total, &21)?;
    expect_eq(
        "summarize's message",
        &summary.message,
        &format!("order {} has 3 item(s) worth 21", order.id),
    )?;
    Ok(Verdict::Pass(format!(
        "run {}: {}",
        result.run_id(),
        summary.message
    )))
}

async fn dag_on_failure(env: &Env) -> Outcome {
    let order = Order {
        id: format!("fail-{}", env.run_tag),
        items: 1,
        fail: true,
    };
    let handle = env
        .decl
        .order_flow
        .run_no_wait(&env.client, &order, RunOpts::default())
        .await
        .map_err(|error| format!("trigger: {error}"))?;
    match bounded("the failing DAG run", RUN_LIMIT, handle.result()).await? {
        Err(error @ Error::RunFailed { .. }) => {
            let text = error.to_string();
            if !text.contains(declare::FAIL_MARKER) {
                return Err(format!(
                    "the run failed, but its error does not say {:?}: {text}",
                    declare::FAIL_MARKER
                ));
            }
        }
        Err(other) => return Err(format!("expected Error::RunFailed, got: {other}")),
        Ok(_) => return Err("the run succeeded although fetch was told to fail".to_string()),
    }
    let client = &env.client;
    let run_id = handle.id();
    let cleanup = &env.decl.cleanup;
    let cleaned = eventually("the on_failure task to complete", RUN_LIMIT, move || {
        cleanup_output(client, run_id, cleanup)
    })
    .await?;
    if !cleaned.saw.iter().any(|task| task == declare::FETCH) {
        return Err(format!(
            "{} ran but did not see {} fail: {:?}",
            declare::CLEANUP,
            declare::FETCH,
            cleaned.saw
        ));
    }
    Ok(Verdict::Pass(format!(
        "run {run_id} failed as asked; {} saw {:?}",
        declare::CLEANUP,
        cleaned.saw
    )))
}

async fn event_trigger(env: &Env) -> Outcome {
    let order_id = format!("evt-{}", env.run_tag);
    let since = SystemTime::now() - Duration::from_secs(60);
    let workflow = env
        .rest
        .workflows()
        .find(declare::ACKNOWLEDGE)
        .await
        .map_err(|error| format!("workflow:list: {error}"))?
        .ok_or_else(|| format!("no workflow named {} is registered", declare::ACKNOWLEDGE))?;
    let pushed = env
        .client
        .events()
        .push(
            declare::ORDER_EVENT,
            &OrderCreated {
                order_id: order_id.clone(),
            },
            PushOpts::default(),
        )
        .await
        .map_err(|error| format!("push: {error}"))?;
    let rest = &env.rest;
    let workflow_id = workflow.metadata.id.as_str();
    let want = json!({ "order_id": &order_id });
    let want = &want;
    let run_id = eventually(
        "the event-triggered run to complete",
        RUN_LIMIT,
        move || completed_run_with_output(rest, since, workflow_id, want),
    )
    .await?;
    Ok(Verdict::Pass(format!(
        "event {} started run {run_id} for {order_id}",
        pushed.id
    )))
}

async fn durable_event(env: &Env) -> Outcome {
    let tag = env.tag("durable");
    // Subscribe before triggering: chunks are not stored.
    let mut chunks = env
        .client
        .runs()
        .stream_by_metadata(TAG_KEY, &tag)
        .await
        .map_err(|error| format!("subscribe: {error}"))?;
    let handle = env
        .decl
        .approve
        .run_no_wait(
            &env.client,
            &Approval { id: tag.clone() },
            RunOpts::default().metadata(TAG_KEY, tag.as_str()),
        )
        .await
        .map_err(|error| format!("trigger: {error}"))?;
    wait_for_chunk(&mut chunks, handle.id(), declare::WAITING_CHUNK).await?;
    drop(chunks);

    // The chunk goes out just before the wait is registered, and an event
    // that arrives before it is not seen — so push until the run ends.
    let mut pushes = 0;
    let approved = loop {
        pushes += 1;
        env.client
            .events()
            .push(
                declare::APPROVAL_EVENT,
                &json!({ "by": "e2e-check" }),
                PushOpts::default(),
            )
            .await
            .map_err(|error| format!("push #{pushes}: {error}"))?;
        match tokio::time::timeout(PUSH_EVERY, handle.result()).await {
            Ok(result) => break result.map_err(|error| format!("run {}: {error}", handle.id()))?,
            Err(_) if pushes < MAX_PUSHES => {}
            Err(_) => {
                return Err(format!(
                    "run {} had not finished {}s after each of {pushes} approval event(s)",
                    handle.id(),
                    PUSH_EVERY.as_secs()
                ));
            }
        }
    };
    expect_eq(
        "the memoised quote",
        &approved.quote_id,
        &format!("Q-{tag}"),
    )?;
    expect_eq(
        "who approved",
        &approved.approved_by,
        &Some("e2e-check".to_string()),
    )?;
    Ok(Verdict::Pass(format!(
        "run {} released by the event after {pushes} push(es), quote {}",
        handle.id(),
        approved.quote_id
    )))
}

async fn batch(env: &Env) -> Outcome {
    if !env.batching {
        return Ok(Verdict::Skip(format!(
            "engine {} is below BATCH_MIN_ENGINE_VERSION ({BATCH_MIN_ENGINE_VERSION}); \
             the worker registered no batch task",
            env.version
        )));
    }
    let words = ["alpha", "be", "gamma"];
    let handles = env
        .decl
        .word_lengths
        .run_many(
            &env.client,
            words.iter().map(|word| {
                (
                    Word {
                        text: (*word).to_string(),
                    },
                    RunOpts::default(),
                )
            }),
        )
        .await
        .map_err(|error| format!("run_many: {error}"))?;
    expect_eq("runs started", &handles.len(), &words.len())?;
    let mut sizes = Vec::with_capacity(handles.len());
    for (word, handle) in words.iter().zip(&handles) {
        let measured = bounded("a batch member's result", RUN_LIMIT, handle.result())
            .await?
            .map_err(|error| format!("run {}: {error}", handle.id()))?;
        expect_eq(
            &format!("the length of {word:?}"),
            &measured.len,
            &word.len(),
        )?;
        sizes.push(measured.batch_size);
    }
    if sizes.iter().any(|size| *size != words.len()) {
        return Err(format!(
            "the runs were handled in batches of {sizes:?}, not in one batch of {}",
            words.len()
        ));
    }
    Ok(Verdict::Pass(format!(
        "{} runs answered by one batch of {}",
        words.len(),
        words.len()
    )))
}

async fn output_stream(env: &Env) -> Outcome {
    let tag = env.tag("stream");
    let mut chunks = env
        .client
        .runs()
        .stream_by_metadata(TAG_KEY, &tag)
        .await
        .map_err(|error| format!("subscribe: {error}"))?;
    let handle = env
        .decl
        .stream
        .run_no_wait(
            &env.client,
            &Chunks {
                count: STREAM_CHUNKS,
            },
            RunOpts::default().metadata(TAG_KEY, tag.as_str()),
        )
        .await
        .map_err(|error| format!("trigger: {error}"))?;
    let run_id = handle.id();
    let payloads = bounded("the run's chunks", RUN_LIMIT, async {
        let mut payloads = Vec::new();
        while payloads.len() < STREAM_CHUNKS {
            match chunks.next().await {
                Some(Ok(chunk)) if chunk.run_id == run_id => payloads.push(chunk.payload),
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(format!("output stream: {error}")),
                None => {
                    return Err(format!(
                        "the stream ended after {} chunk(s)",
                        payloads.len()
                    ));
                }
            }
        }
        Ok(payloads)
    })
    .await??;
    drop(chunks);
    let expected: Vec<String> = (0..STREAM_CHUNKS).map(declare::stream_chunk).collect();
    expect_eq("the chunks, in order", &payloads, &expected)?;
    let streamed = bounded("the run's result", RUN_LIMIT, handle.result())
        .await?
        .map_err(|error| format!("run {run_id}: {error}"))?;
    expect_eq("chunks sent", &streamed.sent, &STREAM_CHUNKS)?;
    Ok(Verdict::Pass(format!("run {run_id} streamed {payloads:?}")))
}

async fn cancel(env: &Env) -> Outcome {
    let tag = env.tag("cancel");
    let mut chunks = env
        .client
        .runs()
        .stream_by_metadata(TAG_KEY, &tag)
        .await
        .map_err(|error| format!("subscribe: {error}"))?;
    let handle = env
        .decl
        .hold
        .run_no_wait(
            &env.client,
            &Hold { seconds: 90 },
            RunOpts::default().metadata(TAG_KEY, tag.as_str()),
        )
        .await
        .map_err(|error| format!("trigger: {error}"))?;
    wait_for_chunk(&mut chunks, handle.id(), declare::HOLDING_CHUNK).await?;
    drop(chunks);
    handle
        .cancel()
        .await
        .map_err(|error| format!("cancel: {error}"))?;
    match bounded("the cancelled run's result", RUN_LIMIT, handle.result()).await? {
        Err(Error::RunCancelled { .. }) => {}
        Err(other) => return Err(format!("expected Error::RunCancelled, got: {other}")),
        Ok(held) => {
            return Err(format!(
                "the run finished ({held:?}) instead of being cancelled"
            ));
        }
    }
    let rest = &env.rest;
    let run_id = handle.id();
    eventually("REST to report the run CANCELLED", RUN_LIMIT, move || {
        has_status(rest, run_id, TaskStatus::Cancelled)
    })
    .await?;
    Ok(Verdict::Pass(format!(
        "run {run_id} cancelled while holding; REST says CANCELLED"
    )))
}

// ---------------------------------------------------------------------
// Probes: one look each; `Err` means "not yet, because …".

async fn tenant_answers(rest: &RestClient) -> Result<(), String> {
    rest.tenant()
        .get()
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

async fn active_worker(rest: &RestClient, batching: bool) -> Result<RestWorker, String> {
    let page = rest
        .workers()
        .list(WorkerListQuery::new())
        .await
        .map_err(|error| error.to_string())?;
    let worker = page
        .rows
        .into_iter()
        .find(|worker| {
            worker.name == declare::WORKER_NAME
                && matches!(worker.status, Some(WorkerStatus::Active))
        })
        .ok_or_else(|| format!("no ACTIVE worker named {} yet", declare::WORKER_NAME))?;
    let missing: Vec<&str> = declare::expected_actions(batching)
        .into_iter()
        .filter(|task| !has_action(&worker, task))
        .collect();
    if missing.is_empty() {
        Ok(worker)
    } else {
        Err(format!(
            "worker {} lacks {missing:?}; it has {:?}",
            worker.metadata.id, worker.actions
        ))
    }
}

/// Action ids are `<namespace><workflow>:<task>`, lowercased; matching the
/// `:<task>` suffix leaves the namespace rule to the SDK.
fn has_action(worker: &RestWorker, task: &str) -> bool {
    let suffix = format!(":{task}");
    worker
        .actions
        .iter()
        .any(|action| action.ends_with(&suffix))
}

async fn first_task_run(rest: &RestClient, run_id: &str) -> Result<String, String> {
    let details = rest
        .runs()
        .get(run_id)
        .await
        .map_err(|error| error.to_string())?;
    details
        .tasks
        .first()
        .map(|task| task.task_external_id.clone())
        .ok_or_else(|| format!("run {run_id} has no task rows yet"))
}

async fn first_task_output(rest: &RestClient, run_id: &str) -> Result<Value, String> {
    let details = rest
        .runs()
        .get(run_id)
        .await
        .map_err(|error| error.to_string())?;
    // The task row's output: the run's own `output` is `{}` on v0.80.0
    // (hatchet-integration-tests, tests/engine/rest.rs).
    details
        .tasks
        .first()
        .map(|task| task.output.clone())
        .ok_or_else(|| format!("run {run_id} has no task rows yet"))
}

async fn has_log_line(rest: &RestClient, task_run_id: &str, line: &str) -> Result<(), String> {
    let page = rest
        .logs()
        .list(task_run_id, LogListQuery::new())
        .await
        .map_err(|error| error.to_string())?;
    if page.rows.iter().any(|row| row.message == line) {
        Ok(())
    } else {
        Err(format!(
            "{} line(s) so far, none is {line:?}",
            page.rows.len()
        ))
    }
}

async fn completed_output_by_tag(
    rest: &RestClient,
    since: SystemTime,
    tag: &str,
) -> Result<Value, String> {
    let page = rest
        .runs()
        .list(
            RunListQuery::new()
                .since(since)
                .additional_metadata([(TAG_KEY, tag)]),
        )
        .await
        .map_err(|error| error.to_string())?;
    let row = page
        .rows
        .into_iter()
        .next()
        .ok_or_else(|| "no run carries the tag yet".to_string())?;
    if row.status != TaskStatus::Completed {
        return Err(format!(
            "run {} is {}",
            row.workflow_run_external_id,
            row.status.as_str()
        ));
    }
    first_task_output(rest, &row.workflow_run_external_id).await
}

async fn completed_run_with_output(
    rest: &RestClient,
    since: SystemTime,
    workflow_id: &str,
    want: &Value,
) -> Result<String, String> {
    let page = rest
        .runs()
        .list(RunListQuery::new().since(since).workflow_ids([workflow_id]))
        .await
        .map_err(|error| error.to_string())?;
    let mut seen = Vec::new();
    for row in page.rows {
        if row.status != TaskStatus::Completed {
            seen.push(format!(
                "{} {}",
                row.workflow_run_external_id,
                row.status.as_str()
            ));
            continue;
        }
        let output = first_task_output(rest, &row.workflow_run_external_id).await?;
        if &output == want {
            return Ok(row.workflow_run_external_id);
        }
        seen.push(format!(
            "{} completed with {output}",
            row.workflow_run_external_id
        ));
    }
    Err(format!("no completed run with {want} yet; seen: {seen:?}"))
}

async fn cleanup_output(
    client: &Client,
    run_id: &str,
    cleanup: &Task<Order, Cleaned>,
) -> Result<Cleaned, String> {
    let details = client
        .runs()
        .details(run_id)
        .await
        .map_err(|error| error.to_string())?;
    let task = details
        .task(cleanup)
        .ok_or_else(|| format!("run {run_id} has no {} task yet", declare::CLEANUP))?;
    if task.status() != RunStatus::Completed {
        return Err(format!("{} is {}", declare::CLEANUP, task.status()));
    }
    task.output::<Cleaned>().map_err(|error| error.to_string())
}

async fn has_status(rest: &RestClient, run_id: &str, want: TaskStatus) -> Result<(), String> {
    let status = rest
        .runs()
        .status(run_id)
        .await
        .map_err(|error| error.to_string())?;
    if status == want {
        Ok(())
    } else {
        Err(format!("the status is {}", status.as_str()))
    }
}

// ---------------------------------------------------------------------
// Helpers.

/// Reads `chunks` until `run_id` publishes `payload`, for at most
/// [`RUN_LIMIT`]. Other runs' chunks and gaps are passed over.
async fn wait_for_chunk(
    chunks: &mut OutputStream,
    run_id: &str,
    payload: &str,
) -> Result<(), String> {
    bounded(
        &format!("the chunk {payload:?} from run {run_id}"),
        RUN_LIMIT,
        async {
            loop {
                match chunks.next().await {
                    Some(Ok(chunk)) if chunk.run_id == run_id && chunk.payload == payload => {
                        return Ok(());
                    }
                    Some(Ok(_) | Err(Error::StreamGap { .. })) => {}
                    Some(Err(error)) => return Err(format!("output stream: {error}")),
                    None => return Err("the output stream ended".to_string()),
                }
            }
        },
    )
    .await?
}

fn expect_eq<T: PartialEq + std::fmt::Debug>(what: &str, got: &T, want: &T) -> Result<(), String> {
    if got == want {
        Ok(())
    } else {
        Err(format!("{what}: got {got:?}, want {want:?}"))
    }
}

/// `<pid>-<unix millis>`: unique per run of the check, lowercase, and safe
/// as a metadata value.
fn run_tag() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis())
        .unwrap_or_default();
    format!("{}-{millis}", std::process::id())
}
