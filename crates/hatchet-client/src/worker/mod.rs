//! The worker runtime: the pieces that keep a worker connected to the engine
//! and run the actions it hands out.
//!
//! [`WorkerBuilder`] assembles them and owns the startup order; [`Worker::run`]
//! owns what happens while the worker is up and how it comes down.

pub(crate) mod events;
pub(crate) mod heartbeat;
pub(crate) mod listener;
pub(crate) mod runner;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use hatchet_proto::prost_types::Timestamp;
use hatchet_proto::root::{
    AssignedAction, HeartbeatRequest, RuntimeInfo, Sdks, StepActionEvent, WorkerLabels,
    WorkerListenRequest, WorkerRegisterRequest, WorkerUnsubscribeRequest,
};
use hatchet_proto::v1;
use tokio_stream::Stream;
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::declare::{ErasedHandler, Register, WorkflowDef};
use crate::worker::runner::{Reporter, Runner};
use crate::{Client, Error, LabelValue, Result, retry};

/// How many runs a worker takes on at once unless it says otherwise. The same
/// default as the official Go SDK.
const DEFAULT_SLOTS: u32 = 100;

/// How long a shutting-down worker waits for the runs in flight by default.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

/// The action stream, boxed so the listener loop has one type to work with
/// whatever the transport hands back.
type ActionStream = Pin<Box<dyn Stream<Item = std::result::Result<AssignedAction, Status>> + Send>>;

/// Configures a worker: what it can run, how much of it at once, and how it
/// describes itself to the engine.
///
/// Start one with [`Client::worker`].
///
/// ```no_run
/// # use std::time::Duration;
/// # async fn example(client: hatchet_client::Client) -> hatchet_client::Result<()> {
/// # let agent_run = hatchet_client::TaskBuilder::<(), ()>::new("agent-run")
/// #     .handler(|_ctx, _input| async { Ok(()) });
/// let worker = client
///     .worker("mac-studio-1")
///     .slots(8)
///     .label("os", "macos")
///     .register(&agent_run)
///     .build()
///     .await?;
/// worker.run_until_shutdown().await
/// # }
/// ```
pub struct WorkerBuilder {
    client: Client,
    name: String,
    slots: u32,
    /// Ordered so a registration request is the same from run to run.
    labels: BTreeMap<String, LabelValue>,
    declarations: Vec<WorkflowDef>,
    grace: Duration,
}

impl fmt::Debug for WorkerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerBuilder")
            .field("name", &self.name)
            .field("slots", &self.slots)
            .field("labels", &self.labels)
            .field("declarations", &self.declarations.len())
            .field("shutdown_grace", &self.grace)
            .finish_non_exhaustive()
    }
}

impl WorkerBuilder {
    pub(crate) fn new(client: Client, name: impl Into<String>) -> Self {
        Self {
            client,
            name: name.into(),
            slots: DEFAULT_SLOTS,
            labels: BTreeMap::new(),
            declarations: Vec::new(),
            grace: DEFAULT_SHUTDOWN_GRACE,
        }
    }

    /// How many runs this worker executes at once. Defaults to 100; zero is
    /// rejected by [`build`](Self::build).
    pub fn slots(mut self, slots: u32) -> Self {
        self.slots = slots;
        self
    }

    /// Describes the worker to the engine, so tasks can ask for a worker with
    /// this label. Setting the same key twice keeps the last value.
    pub fn label(mut self, key: impl Into<String>, value: impl Into<LabelValue>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }

    /// Adds a [`Task`](crate::Task) or [`Workflow`](crate::Workflow) this
    /// worker declares and runs.
    pub fn register(mut self, declaration: &impl Register) -> Self {
        self.declarations.push(declaration.definition());
        self
    }

    /// How long [`Worker::run`] waits for the runs in flight before it asks
    /// them to stop. Defaults to 30 seconds.
    pub fn shutdown_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Declares everything this worker runs and registers it with the engine.
    ///
    /// In order: the engine's version is checked, every declaration is sent to
    /// `PutWorkflow`, and the worker is registered. The worker is known to the
    /// engine when this returns, but takes no work until [`Worker::run`].
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the worker has no slots,
    /// [`Error::InvalidDeclaration`] when it has nothing to run, when a
    /// declaration is invalid, or when two declarations serve the same action.
    /// All of those are found before the first RPC.
    /// [`Error::UnsupportedEngine`] when the engine is too old, and
    /// [`Error::Grpc`] when a call fails.
    pub async fn build(self) -> Result<Worker> {
        if self.slots == 0 {
            return Err(Error::Config(format!(
                "worker `{}` was given no slots; it could never run anything",
                self.name
            )));
        }
        if self.declarations.is_empty() {
            return Err(Error::InvalidDeclaration(format!(
                "worker `{}` has nothing to run; register a task or a workflow",
                self.name
            )));
        }

        // Everything that can be decided without the engine is decided here,
        // so a mistake in a declaration cannot leave half of it registered.
        let namespace = self.client.config().namespace().to_string();
        let mut requests = Vec::with_capacity(self.declarations.len());
        let mut handlers: HashMap<String, ErasedHandler> = HashMap::new();
        for declaration in &self.declarations {
            requests.push(declaration.to_request(&namespace)?);
            for (action, handler) in declaration.actions(&namespace)? {
                if handlers.insert(action.clone(), handler).is_some() {
                    return Err(Error::InvalidDeclaration(format!(
                        "more than one registered declaration serves the action `{action}`"
                    )));
                }
            }
        }
        let registration = self.registration(handlers.keys().cloned().collect());

        self.client.check_engine_version().await?;
        for request in requests {
            put_workflow(&self.client, &request).await?;
        }
        let worker_id = register(&self.client, &registration).await?;
        tracing::info!(
            worker_id,
            worker_name = %self.name,
            slots = self.slots,
            actions = handlers.len(),
            "registered a worker with the engine",
        );

        let report = reporter(self.client.clone());
        let runner = Runner::new(
            worker_id.clone(),
            Some(self.client.clone()),
            handlers,
            self.slots as usize,
            report,
        );
        Ok(Worker {
            client: self.client,
            id: worker_id,
            slots: self.slots,
            grace: self.grace,
            runner: Arc::new(runner),
            shutdown: CancellationToken::new(),
        })
    }

    /// The registration request for this worker.
    fn registration(&self, mut actions: Vec<String>) -> WorkerRegisterRequest {
        // The engine does not care about the order, but a stable one keeps
        // the request comparable between runs.
        actions.sort();
        WorkerRegisterRequest {
            worker_name: self.name.clone(),
            actions,
            labels: self
                .labels
                .iter()
                .map(|(key, value)| (key.clone(), worker_label(value)))
                .collect(),
            runtime_info: Some(RuntimeInfo {
                sdk_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                // The `SDKS` enum has no Rust entry, so the engine is told
                // nothing rather than something wrong.
                language: Some(Sdks::Unknown as i32),
                // Deliberately absent: the rustc version is not knowable at
                // runtime, and sending the MSRV would be a false claim.
                language_version: None,
                os: Some(std::env::consts::OS.to_string()),
                extra: Some("rust".to_string()),
            }),
            slot_config: HashMap::from([(
                "default".to_string(),
                i32::try_from(self.slots).unwrap_or(i32::MAX),
            )]),
            // `slots` is the deprecated spelling of `slot_config`; sending
            // both would let them disagree.
            slots: None,
            ..WorkerRegisterRequest::default()
        }
    }
}

/// A registered worker: it runs the actions the engine assigns until it is
/// asked to stop.
///
/// Build one with [`Client::worker`].
pub struct Worker {
    client: Client,
    id: String,
    slots: u32,
    grace: Duration,
    runner: Arc<Runner>,
    shutdown: CancellationToken,
}

impl fmt::Debug for Worker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Worker")
            .field("id", &self.id)
            .field("slots", &self.slots)
            .field("in_flight", &self.runner.in_flight())
            .field("shutdown_grace", &self.grace)
            .field("shutting_down", &self.shutdown.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl Worker {
    /// The id the engine gave this worker when it registered.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// A handle that stops this worker, from anywhere and as often as you
    /// like. Take it before [`run`](Self::run), which consumes the worker.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle {
            token: self.shutdown.clone(),
        }
    }

    /// Runs until [`ShutdownHandle::shutdown`] is called or the engine ends
    /// the action stream in a way reconnecting cannot fix.
    ///
    /// Shutting down is graceful: the worker stops taking work, unsubscribes,
    /// and waits up to [`shutdown_grace`](WorkerBuilder::shutdown_grace) for
    /// the runs in flight — it keeps heartbeating meanwhile, so the engine
    /// does not give the worker up for dead — before it asks the stragglers to
    /// stop. A fatal stream error drops the runs in flight instead: with the
    /// connection in that state, nothing could be reported about them anyway.
    ///
    /// # Errors
    ///
    /// [`Error::Grpc`] with the status that ended the action stream.
    pub async fn run(self) -> Result<()> {
        let heartbeat_stop = CancellationToken::new();
        // The heartbeat outlives this future unless it is told not to, so it is
        // told on every way out — including a caller that drops `run` rather
        // than shutting the worker down.
        let _stop_the_heartbeat = heartbeat_stop.clone().drop_guard();
        let heartbeat = tokio::spawn(heartbeat::run(
            beating(self.client.clone(), self.id.clone()),
            heartbeat_stop.clone(),
        ));

        let runner = Arc::clone(&self.runner);
        let outcome = listener::run(
            connecting(self.client.clone(), self.id.clone()),
            move |action| runner.dispatch(action),
            self.shutdown.clone(),
        )
        .await;

        let result = match outcome {
            Ok(()) => {
                tracing::info!(worker_id = %self.id, "the worker is shutting down");
                self.unsubscribe().await;
                // Heartbeating right through the drain is deliberate: a worker
                // that goes quiet while it finishes its last runs looks dead
                // to the engine, which would hand those runs to someone else.
                self.runner.drain(self.grace).await;
                Ok(())
            }
            Err(error) => {
                tracing::error!(
                    worker_id = %self.id,
                    %error,
                    "the worker's action stream ended for good; dropping the runs in flight",
                );
                self.runner.abort_all().await;
                Err(error)
            }
        };

        heartbeat_stop.cancel();
        if let Err(error) = heartbeat.await {
            tracing::warn!(%error, "the heartbeat task did not end cleanly");
        }
        result
    }

    /// [`run`](Self::run), and also stops on `SIGINT` or `SIGTERM` (on unix)
    /// or `Ctrl-C` (elsewhere).
    ///
    /// # Errors
    ///
    /// Whatever [`run`](Self::run) returns, or [`Error::Config`] when the
    /// signal handlers cannot be installed.
    pub async fn run_until_shutdown(self) -> Result<()> {
        let signal = shutdown_signal()?;
        let handle = self.shutdown_handle();
        let watcher = tokio::spawn(async move {
            signal.await;
            tracing::info!("received a shutdown signal");
            handle.shutdown();
        });

        let result = self.run().await;
        // Nothing left to stop; the task would otherwise sit on the signal
        // for as long as the process lives.
        watcher.abort();
        result
    }

    /// Tells the engine this worker is not listening any more. A failure is
    /// worth a warning and nothing more: the shutdown is under way either way,
    /// and the engine times the worker out on its own.
    async fn unsubscribe(&self) {
        let request = WorkerUnsubscribeRequest {
            worker_id: self.id.clone(),
        };
        let sent = retry::unary(|| {
            let mut dispatcher = self.client.dispatcher();
            let request = retry::timed(request.clone());
            async move { dispatcher.unsubscribe(request).await }
        })
        .await;
        if let Err(status) = sent {
            tracing::warn!(
                worker_id = %self.id,
                code = ?status.code(),
                message = status.message(),
                "could not unsubscribe from the engine",
            );
        }
    }
}

/// Stops a [`Worker`]. Cloning it is cheap, and every clone stops the same
/// worker; calling [`shutdown`](Self::shutdown) more than once is harmless.
#[derive(Clone, Debug)]
pub struct ShutdownHandle {
    token: CancellationToken,
}

impl ShutdownHandle {
    /// Asks the worker to stop. Returns at once — the worker is stopped when
    /// [`Worker::run`] returns.
    pub fn shutdown(&self) {
        self.token.cancel();
    }
}

/// Opens one `ListenV2` stream for `worker_id`.
///
/// Reconnecting re-opens the *stream* and nothing else: the worker keeps the
/// id it registered with, so the engine sees one worker coming back rather
/// than a new one arriving.
fn connecting(
    client: Client,
    worker_id: String,
) -> impl FnMut() -> Pin<Box<dyn Future<Output = std::result::Result<ActionStream, Status>> + Send>>
{
    move || {
        let mut dispatcher = client.dispatcher();
        let worker_id = worker_id.clone();
        // No `set_timeout` here, and no `retry::unary`: a deadline would cut
        // the stream off mid-flight, and reconnecting is the listener's job.
        Box::pin(async move {
            let actions = dispatcher
                .listen_v2(WorkerListenRequest { worker_id })
                .await?
                .into_inner();
            Ok(Box::pin(actions) as ActionStream)
        })
    }
}

/// Sends one heartbeat for `worker_id`.
///
/// One attempt, not [`retry::unary`]: a retried beat could outlast the
/// interval and delay the next one, and a missed beat matters far less than a
/// late one — the engine allows for several.
fn beating(
    client: Client,
    worker_id: String,
) -> impl FnMut() -> Pin<Box<dyn Future<Output = std::result::Result<(), Status>> + Send>> {
    move || {
        let mut dispatcher = client.dispatcher();
        let worker_id = worker_id.clone();
        Box::pin(async move {
            dispatcher
                .heartbeat(retry::timed(HeartbeatRequest {
                    worker_id,
                    heartbeat_at: Some(Timestamp::from(SystemTime::now())),
                }))
                .await
                .map(|_| ())
        })
    }
}

/// Reports a run's events to the engine, under the unary retry policy.
///
/// A report that will not go through is logged and dropped: a run must never
/// be held up by one, and the engine re-schedules what it never heard about.
fn reporter(client: Client) -> Reporter {
    Arc::new(move |event: StepActionEvent| {
        let client = client.clone();
        Box::pin(async move {
            let sent = retry::unary(|| {
                let mut dispatcher = client.dispatcher();
                let request = retry::timed(event.clone());
                async move { dispatcher.send_step_action_event(request).await }
            })
            .await;
            if let Err(status) = sent {
                tracing::error!(
                    task_run_external_id = %event.task_run_external_id,
                    event_type = event.event_type,
                    code = ?status.code(),
                    message = status.message(),
                    "could not report a task run event to the engine",
                );
            }
        })
    })
}

async fn put_workflow(client: &Client, request: &v1::CreateWorkflowVersionRequest) -> Result<()> {
    retry::unary(|| {
        let mut admin = client.admin();
        let request = retry::timed(request.clone());
        async move { admin.put_workflow(request).await }
    })
    .await?;
    Ok(())
}

/// Registers the worker and returns the id the engine gave it.
async fn register(client: &Client, request: &WorkerRegisterRequest) -> Result<String> {
    let response = retry::unary(|| {
        let mut dispatcher = client.dispatcher();
        let request = retry::timed(request.clone());
        async move { dispatcher.register(request).await }
    })
    .await?;
    Ok(response.into_inner().worker_id)
}

fn worker_label(value: &LabelValue) -> WorkerLabels {
    match value {
        LabelValue::Str(value) => WorkerLabels {
            str_value: Some(value.clone()),
            int_value: None,
        },
        LabelValue::Int(value) => WorkerLabels {
            str_value: None,
            int_value: Some(*value),
        },
    }
}

/// Completes on the first signal that means "stop".
#[cfg(unix)]
fn shutdown_signal() -> Result<impl Future<Output = ()> + Send + 'static> {
    use tokio::signal::unix::{SignalKind, signal};

    let install = |kind: SignalKind, name: &str| {
        signal(kind).map_err(|error| Error::Config(format!("could not listen for {name}: {error}")))
    };
    let mut interrupt = install(SignalKind::interrupt(), "SIGINT")?;
    let mut terminate = install(SignalKind::terminate(), "SIGTERM")?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

/// Completes on `Ctrl-C`.
#[cfg(not(unix))]
fn shutdown_signal() -> Result<impl Future<Output = ()> + Send + 'static> {
    // Unlike the unix handlers, this one is only installed when it is awaited,
    // so a failure cannot be reported from here.
    Ok(async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "could not listen for Ctrl-C; the worker will not stop on it");
            std::future::pending::<()>().await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TaskBuilder, TlsStrategy, Workflow};
    use serde_json::Value;

    const TOKEN: &str = "e30.eyJzdWIiOiJ0Iiwic2VydmVyX3VybCI6Imh0dHA6Ly9sb2NhbGhvc3Q6ODg4OCIsImdycGNfYnJvYWRjYXN0X2FkZHJlc3MiOiJsb2NhbGhvc3Q6NzA3NyJ9.sig";

    fn client() -> Client {
        Client::builder()
            .token(TOKEN)
            .namespace("dev")
            .tls(TlsStrategy::None)
            .build()
            .expect("the test token is well formed")
    }

    fn echo(name: &str) -> crate::Task<Value, Value> {
        TaskBuilder::new(name).handler(|_ctx, input| async move { Ok(input) })
    }

    #[tokio::test]
    async fn the_registration_request_describes_the_worker() {
        let builder = client()
            .worker("mac-studio-1")
            .slots(4)
            .label("os", "macos")
            .label("cores", 12)
            .register(&echo("agent-run"));

        let request = builder.registration(vec!["dev_agent-run:agent-run".to_string()]);

        assert_eq!(request.worker_name, "mac-studio-1");
        assert_eq!(request.actions, ["dev_agent-run:agent-run"]);
        assert_eq!(request.slot_config["default"], 4);
        assert_eq!(request.slots, None);
        assert_eq!(request.labels["os"].str_value.as_deref(), Some("macos"));
        assert_eq!(request.labels["cores"].int_value, Some(12));
        let runtime = request.runtime_info.expect("runtime info is always sent");
        assert_eq!(runtime.language, Some(Sdks::Unknown as i32));
        assert_eq!(runtime.language_version, None);
        assert_eq!(runtime.extra.as_deref(), Some("rust"));
    }

    #[tokio::test]
    async fn a_label_set_twice_keeps_the_last_value() {
        let builder = client()
            .worker("w")
            .label("os", "linux")
            .label("os", "macos")
            .register(&echo("a"));

        let request = builder.registration(Vec::new());

        assert_eq!(request.labels.len(), 1);
        assert_eq!(request.labels["os"].str_value.as_deref(), Some("macos"));
    }

    #[tokio::test]
    async fn a_worker_without_slots_is_rejected_before_it_talks_to_the_engine() {
        let error = client()
            .worker("w")
            .slots(0)
            .register(&echo("a"))
            .build()
            .await
            .expect_err("no slots is a configuration mistake");

        assert!(matches!(error, Error::Config(_)), "{error:?}");
    }

    #[tokio::test]
    async fn a_worker_with_nothing_to_run_is_rejected() {
        let error = client()
            .worker("w")
            .build()
            .await
            .expect_err("a worker that runs nothing is a mistake");

        let Error::InvalidDeclaration(message) = &error else {
            panic!("{error:?}")
        };
        assert!(message.contains('w'), "{message}");
    }

    #[tokio::test]
    async fn two_declarations_serving_the_same_action_are_rejected_by_name() {
        let error = client()
            .worker("w")
            .register(&Workflow::new("pipeline").task(echo("build")))
            .register(&Workflow::new("Pipeline").task(echo("Build")))
            .build()
            .await
            .expect_err("two declarations cannot serve one action");

        let Error::InvalidDeclaration(message) = &error else {
            panic!("{error:?}")
        };
        assert!(message.contains("dev_pipeline:build"), "{message}");
    }

    #[tokio::test]
    async fn an_invalid_declaration_is_rejected() {
        let error = client()
            .worker("w")
            .register(&Workflow::new("empty"))
            .build()
            .await
            .expect_err("a workflow without tasks is invalid");

        assert!(matches!(error, Error::InvalidDeclaration(_)), "{error:?}");
    }

    #[tokio::test]
    async fn debug_output_names_the_worker_without_its_token() {
        let builder = client().worker("mac-studio-1").label("os", "macos");
        let debug = format!("{builder:?}");
        assert!(debug.starts_with("WorkerBuilder"), "{debug}");
        assert!(debug.contains("mac-studio-1"), "{debug}");
        assert!(debug.contains(".."), "{debug}");
        assert!(!debug.contains(TOKEN), "{debug}");

        // A `Worker` needs an engine to be built, so this is one by hand.
        let client = client();
        let worker = Worker {
            id: "worker-1".to_string(),
            slots: 4,
            grace: DEFAULT_SHUTDOWN_GRACE,
            runner: Arc::new(Runner::new(
                "worker-1".to_string(),
                Some(client.clone()),
                HashMap::new(),
                4,
                reporter(client.clone()),
            )),
            shutdown: CancellationToken::new(),
            client,
        };
        let debug = format!("{worker:?}");
        assert!(debug.starts_with("Worker"), "{debug}");
        assert!(debug.contains("worker-1"), "{debug}");
        assert!(debug.contains("in_flight: 0"), "{debug}");
        assert!(!debug.contains(TOKEN), "{debug}");

        assert!(!format!("{:?}", worker.shutdown_handle()).contains(TOKEN));
    }
}
