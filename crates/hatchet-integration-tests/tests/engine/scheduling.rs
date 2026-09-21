//! What the engine does to a run after it has started it: cancellation for
//! now (criterion 5).

use std::time::Duration;

use hatchet_client::{
    Client, Context, RunOpts, TaskBuilder, TaskError, Workflow,
    hatchet_proto::v1::{CancelTasksRequest, admin_service_client::AdminServiceClient},
    tonic::{Request, transport::Channel},
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::harness;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Waiting {
    label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Waited {
    cancelled: bool,
}

/// How long the waiting handler sits there if nobody cancels it. Long enough
/// that reaching the end on its own is a real failure rather than a slow
/// engine, short enough that such a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(40);

/// Criterion 5: `v1.AdminService/CancelTasks` on a running task reaches that
/// task's handler as [`Context::cancelled`].
///
/// Two things this test is careful about:
///
/// - the id cancelled is the **task run's** external id, the one
///   [`Context::task_run_id`] reports — `CancelTasksRequest.external_ids` is
///   a list of task ids, not workflow run ids. The workflow here has two
///   tasks for exactly that reason: on a single-task run the engine gives the
///   task run the same external id as the workflow run, so such a run could
///   not tell the two apart.
/// - the run is started with `run_no_wait` and never waited on: a cancelled
///   run is not guaranteed to produce the FINISHED event `result()` waits
///   for, so waiting could only ever cost the test its time limit.
///
/// The SDK has no public cancellation API — out of scope for the MVP — so the
/// call goes out over the generated client, with the token the client is
/// configured with as its bearer credentials.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Docker"]
async fn a_cancelled_run_signals_its_handler() {
    let engine = harness::engine().await;
    let namespace = harness::namespace("cancellation");
    let client = engine.client(&namespace);

    let (started, mut starts) = mpsc::unbounded_channel();
    let (observed, mut observations) = mpsc::unbounded_channel();
    let lead = TaskBuilder::<Waiting, Waited>::new("lead")
        .handler(|_ctx, _input: Waiting| async move { Ok(Waited { cancelled: false }) });
    let hold = TaskBuilder::<Waiting, Waited>::new("hold")
        // Comfortably longer than the handler's own patience, so what ends
        // this run is the cancellation and not the engine's timeout.
        .execution_timeout(Duration::from_secs(120))
        .handler(move |ctx: Context, _input: Waiting| {
            let started = started.clone();
            let observed = observed.clone();
            async move {
                let _ = started.send(ctx.task_run_id().to_string());
                tokio::select! {
                    () = ctx.cancelled() => {
                        let _ = observed.send(());
                        Err(TaskError::non_retryable("asked to stop"))
                    }
                    () = tokio::time::sleep(PATIENCE) => Ok(Waited { cancelled: false }),
                }
            }
        })
        .parent(&lead);
    let workflow = Workflow::new("cancellable").task(lead).task(hold);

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

    let handle = harness::within(
        "triggering the run",
        workflow.run_no_wait(
            &client,
            &Waiting {
                label: "waiting to be cancelled".to_string(),
            },
            RunOpts::default(),
        ),
    )
    .await
    .expect("the trigger succeeds");
    assert!(!handle.id().is_empty(), "a run id comes back");

    let task_run_id = harness::within("the waiting handler starting", starts.recv())
        .await
        .expect("the handler reports before the channel closes");
    assert_ne!(
        task_run_id,
        handle.id(),
        "a task after the first has an external id of its own"
    );

    let cancelled = harness::within(
        "cancelling the task run",
        cancel_tasks(engine, &client, &task_run_id),
    )
    .await
    .expect("CancelTasks succeeds");
    assert_eq!(
        cancelled,
        vec![task_run_id.clone()],
        "the engine answers with the task it cancelled"
    );

    harness::within("the handler noticing the cancellation", observations.recv())
        .await
        .expect("the handler observes ctx.cancelled() before the channel closes");

    running.stop().await;
}

/// Cancels one task run over `v1.AdminService/CancelTasks` and hands back the
/// ids the engine said it cancelled.
///
/// Built from the SDK's own re-exports of `tonic` and `hatchet-proto`: a
/// separately versioned `tonic` would be a different `Channel` type.
async fn cancel_tasks(
    engine: &harness::Engine,
    client: &Client,
    task_run_id: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    let channel = Channel::from_shared(format!("http://{}", engine.grpc_host_port()))?
        .connect()
        .await?;
    let mut admin = AdminServiceClient::new(channel);
    let mut request = Request::new(CancelTasksRequest {
        external_ids: vec![task_run_id.to_string()],
        filter: None,
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", client.config().token()).parse()?,
    );
    Ok(admin
        .cancel_tasks(request)
        .await?
        .into_inner()
        .cancelled_tasks)
}
