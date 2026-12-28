//! A scriptable fake Hatchet engine, for testing the SDK over a real gRPC
//! connection.
//!
//! [`MockEngine::start`] binds a tonic server to `127.0.0.1:0` and answers the
//! Hatchet services from one shared state. A test scripts what the engine does
//! ([`push_action`](MockEngine::push_action),
//! [`fail_next`](MockEngine::fail_next),
//! [`disconnect_listeners`](MockEngine::disconnect_listeners)) and then asserts
//! on what the SDK sent ([`calls_to`](MockEngine::calls_to),
//! [`requests`](MockEngine::requests)).
//!
//! Waiting is always for a condition, never for a duration: the
//! `wait_for_*`/[`wait_until`](MockEngine::wait_until) methods return as soon
//! as the engine sees what they wait for, and panic after five seconds of
//! *real* time. A test that also pauses tokio's clock
//! (`#[tokio::test(start_paused = true)]`) should hold a
//! [`pin_paused_clock`] guard, or the fake clock will jump over the engine's
//! real socket round trips.
//!
//! # What the mock does not model
//!
//! It is a wire double, not an engine: it answers the RPCs the SDK makes and
//! records what it was sent, and almost nothing else follows from that.
//!
//! - **No worker registry.** `Register` hands out an id and forgets it;
//!   `ListenV2` ignores `worker_id` and feeds every stream from the one action
//!   queue; `Heartbeat` and `Unsubscribe` are stateless acknowledgements, and
//!   `Unsubscribe` in particular does *not* end that worker's listen stream
//!   (only [`disconnect_listeners`](MockEngine::disconnect_listeners) does).
//! - **No routing of run events.** [`send_run_event`](MockEngine::send_run_event)
//!   goes to every open `SubscribeToWorkflowRuns` stream, whatever run ids
//!   those subscribers asked about.
//! - **No routing of workflow events either.**
//!   [`push_workflow_event`](MockEngine::push_workflow_event) goes to every
//!   open `SubscribeToWorkflowEvents` stream, whatever run id or metadata
//!   pair those subscribers asked about.
//! - **No routing of durable responses either.**
//!   [`complete_durable_entry`](MockEngine::complete_durable_entry) and its
//!   friends reach every open `DurableTask` stream, while the answers to a
//!   worker's own requests — a `wait_for` ack, a `trigger_runs` ack, an
//!   `eviction_ack` — go back down the stream they came from.
//! - **No validation.** Nothing checks tokens, tenants, workflow names or
//!   whether a task run exists; an id in a request is only ever recorded.
//!
//! So a test cannot conclude "the SDK addressed the right worker/run" from the
//! fact that it got an answer: assert on the recorded requests
//! ([`requests_to`](MockEngine::requests_to), [`Call::message`]) instead.
//!
//! ```
//! # use hatchet_proto::root::dispatcher_client::DispatcherClient;
//! # use hatchet_proto::root::GetVersionRequest;
//! # use hatchet_testkit::MockEngine;
//! # async fn example() {
//! let engine = MockEngine::start().await;
//! let mut client = DispatcherClient::connect(format!("http://{}", engine.host_port()))
//!     .await
//!     .unwrap();
//!
//! client.get_version(GetVersionRequest {}).await.unwrap();
//!
//! assert_eq!(engine.calls_to("GetVersion").len(), 1);
//! # }
//! ```
//!
//! The crate is a test tool and is never published; it deliberately does not
//! depend on `hatchet-client`, so the SDK can depend on it in tests.
//!
//! With the `http` feature, `MockRest` is the same kind of double for the
//! engine's REST API: a table of canned responses and a log of requests.

#![warn(missing_docs)]

mod dispatcher;
#[cfg(feature = "http")]
mod rest;
mod services;
mod state;
mod v1_dispatcher;

#[cfg(feature = "http")]
pub use rest::{MockResponse, MockRest, RecordedRequest};

use std::any::Any;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hatchet_proto::root::dispatcher_server::DispatcherServer;
use hatchet_proto::root::events_service_server::EventsServiceServer;
use hatchet_proto::root::workflow_service_server::WorkflowServiceServer;
use hatchet_proto::root::{AssignedAction, WorkflowEvent, WorkflowRunEvent};
use hatchet_proto::v1::admin_service_server::AdminServiceServer;
use hatchet_proto::v1::v1_dispatcher_server::V1DispatcherServer;
use hatchet_proto::v1::{
    DurableEventLogEntryRef, DurableTaskErrorResponse, DurableTaskErrorType,
    DurableTaskEventLogEntryCompletedResponse, DurableTaskEvictInvocationRequest,
    DurableTaskRequest, DurableTaskResponse, DurableTaskServerEvictNotice, durable_task_request,
    durable_task_response,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::Status;
use tonic::codec::CompressionEncoding;
use tonic::metadata::MetadataMap;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

use crate::dispatcher::MockDispatcher;
use crate::services::{MockAdmin, MockEvents, MockWorkflows};
use crate::state::State;
use crate::v1_dispatcher::MockV1Dispatcher;

/// What the mock would answer on its own, for a rule scripted with
/// [`MockEngine::durable_respond`] to fall back to.
pub use crate::state::DurableReplies;

/// The generated protos, so a test that scripts the engine needs no
/// `hatchet-proto` dependency of its own.
pub use hatchet_proto;
/// tonic, for the [`Status`] and metadata types the engine takes and hands
/// back.
pub use hatchet_proto::tonic;

/// The version a fresh engine reports from `GetVersion`.
const DEFAULT_VERSION: &str = "v0.107.0";

/// How long a `wait_for_*` call waits before it panics.
pub(crate) const WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// How far a paused clock can jump in one park while a [`ClockPin`] is held.
///
/// A millisecond is the compromise: fine enough that the timers a test cares
/// about (a 30 s RPC deadline, a 5 s wait, a reconnect backoff) need thousands
/// of parks to reach, and coarse enough that virtual time still runs fast —
/// four seconds of it costs about four thousand cheap park cycles.
const CLOCK_PIN_GRANULARITY: Duration = Duration::from_millis(1);

/// Keeps tokio's paused clock from jumping over a real socket round trip.
///
/// Under `#[tokio::test(start_paused = true)]` the runtime advances the fake
/// clock to the next pending timer whenever it parks with nothing ready —
/// including while it is parked waiting for bytes from the mock engine. A
/// round trip that takes microseconds of real time can therefore consume
/// minutes of virtual time and fire timers that were never meant to fire, such
/// as the SDK's 30-second per-attempt deadline, which turns one RPC into a
/// retried one.
///
/// This spawns a task that sleeps in a loop, so a timer is always one
/// millisecond away and a single park can skip no more than that — while
/// virtual time still runs thousands of times faster than real time, since
/// four seconds of it is only about four thousand cheap park cycles. Hold the
/// guard for as long as the test uses the engine; dropping it stops the task.
///
/// ```
/// # use hatchet_testkit::{MockEngine, pin_paused_clock};
/// # async fn example() {
/// let _pin = pin_paused_clock();
/// let engine = MockEngine::start().await;
/// // … the fake clock now moves in 1 ms steps, not in 30 s leaps.
/// # let _ = engine;
/// # }
/// ```
///
/// # Panics
///
/// If it is called outside a tokio runtime.
#[must_use = "the clock is only pinned while the guard is alive"]
pub fn pin_paused_clock() -> ClockPin {
    ClockPin(tokio::spawn(async {
        loop {
            tokio::time::sleep(CLOCK_PIN_GRANULARITY).await;
        }
    }))
}

/// Pins the paused clock for as long as it is alive; see
/// [`pin_paused_clock`].
#[derive(Debug)]
pub struct ClockPin(tokio::task::JoinHandle<()>);

impl Drop for ClockPin {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The `START_BATCH` action an engine sends for `action_id`, carrying one
/// buffered item per `(task run id, workflow run id, input)` triple.
///
/// Returned rather than pushed so a test can change what this leaves alone
/// before handing it to [`MockEngine::push_action`];
/// [`MockEngine::push_batch_action`] is the one-step form.
///
/// Everything here is shaped as a real engine's assignment was measured to be,
/// which is the contract the SDK's parser is held to:
///
/// - The payload is a JSON object **keyed by each item's task run external
///   id**, whose values are `{"workflow_run_id": …, "payload": …}` — and
///   `payload` is the *whole* ordinary action payload (`input`, `parents`,
///   `triggers`, `overrides`, `user_data`, `triggered_by`), not just `input`.
/// - Every scalar identifier is an **empty string**: `task_run_external_id`,
///   `workflow_run_id`, `job_id`, `job_run_id`, `job_name`, `task_id` and
///   `task_name` say nothing about a batch, and `retry_count` is `0`.
/// - `batch_size` and `batch_index` are `None`. No engine measured fills them
///   in, however full the batch; the count lives in
///   `batch_start_payload.expected_size`.
///
/// Each call gets a fresh `batch_id`, so two batches in one test are told
/// apart.
#[must_use]
pub fn batch_action<T, W>(
    action_id: &str,
    items: impl IntoIterator<Item = (T, W, serde_json::Value)>,
    start: hatchet_proto::root::BatchStartPayload,
    key: Option<&str>,
) -> AssignedAction
where
    T: Into<String>,
    W: Into<String>,
{
    static NEXT_BATCH: AtomicU64 = AtomicU64::new(1);
    let batch_id = format!("mock-batch-{}", NEXT_BATCH.fetch_add(1, Ordering::Relaxed));
    let payload: serde_json::Map<String, serde_json::Value> = items
        .into_iter()
        .map(|(task_run_id, workflow_run_id, input)| {
            (
                task_run_id.into(),
                serde_json::json!({
                    "workflow_run_id": workflow_run_id.into(),
                    "payload": {
                        "input": input,
                        "parents": {},
                        "triggers": {"filter_payload": null},
                        "overrides": null,
                        "user_data": null,
                        "triggered_by": "manual",
                    },
                }),
            )
        })
        .collect();
    AssignedAction {
        tenant_id: MockEngine::TENANT_ID.to_string(),
        action_id: action_id.to_string(),
        action_type: hatchet_proto::root::ActionType::StartBatch as i32,
        action_payload: serde_json::Value::Object(payload).to_string(),
        batch_id: Some(batch_id),
        batch_key: key.map(ToString::to_string),
        batch_start_payload: Some(start),
        ..AssignedAction::default()
    }
}

/// The status an RPC the mock does not answer replies with.
pub(crate) fn unsupported<T>(rpc: &str) -> Result<T, Status> {
    Err(Status::unimplemented(format!(
        "{rpc} is not supported by MockEngine"
    )))
}

/// One call the engine received.
#[derive(Clone)]
pub struct Call {
    /// The RPC's method name, for example `"Register"`, `"ListenV2"`,
    /// `"SendStepActionEvent"` or `"PutWorkflow"`.
    pub rpc: &'static str,
    /// The gRPC metadata (HTTP headers) the request arrived with.
    pub metadata: MetadataMap,
    /// The request message, type-erased. Read it with [`Call::message`].
    pub(crate) message: Arc<dyn Any + Send + Sync>,
}

impl Call {
    /// This call's request message, if it is a `T`, and `None` otherwise.
    ///
    /// Use it to read a body and its metadata together, which
    /// [`MockEngine::requests`] cannot do:
    ///
    /// ```
    /// # use hatchet_proto::root::WorkerRegisterRequest;
    /// # use hatchet_testkit::MockEngine;
    /// # fn example(engine: &MockEngine) {
    /// let call = &engine.calls_to("Register")[0];
    /// let worker = call.message::<WorkerRegisterRequest>().unwrap().worker_name;
    /// let token = call.metadata.get("authorization").unwrap();
    /// # let _ = (worker, token);
    /// # }
    /// ```
    ///
    /// A call that opened a client-streaming RPC has no body of its own; the
    /// messages that arrived on it are recorded as calls in their own right.
    pub fn message<T: Clone + Send + Sync + 'static>(&self) -> Option<T> {
        self.message.downcast_ref::<T>().cloned()
    }
}

impl fmt::Debug for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Call")
            .field("rpc", &self.rpc)
            .field("metadata", &self.metadata)
            .finish_non_exhaustive()
    }
}

/// A fake Hatchet engine listening on a loopback port.
///
/// Dropping it shuts the server down.
pub struct MockEngine {
    state: Arc<State>,
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
}

impl fmt::Debug for MockEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockEngine")
            .field("addr", &self.addr)
            .field("listeners", &self.listener_count())
            .field("run_subscribers", &self.run_subscriber_count())
            .field("event_subscribers", &self.event_subscriber_count())
            .field("durable_streams", &self.durable_stream_count())
            .field("calls", &self.state.calls().len())
            .finish_non_exhaustive()
    }
}

impl MockEngine {
    /// The tenant every response claims to belong to.
    pub const TENANT_ID: &'static str = "707d0855-80ab-4e1f-a156-f1c4546cbf52";

    /// Binds a server to `127.0.0.1:0` and serves it in the background.
    ///
    /// The port is open by the time this returns, so a client can connect
    /// straight away.
    ///
    /// # Panics
    ///
    /// If the loopback port cannot be bound.
    pub async fn start() -> MockEngine {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a mock engine to 127.0.0.1:0");
        let addr = listener.local_addr().expect("read the bound address");
        let state = Arc::new(State::new(DEFAULT_VERSION));
        let (shutdown, shutdown_rx) = oneshot::channel();

        let dispatcher = DispatcherServer::new(MockDispatcher::new(Arc::clone(&state)))
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Gzip);
        let admin = AdminServiceServer::new(MockAdmin::new(Arc::clone(&state)))
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Gzip);
        let workflows = WorkflowServiceServer::new(MockWorkflows::new(Arc::clone(&state)))
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Gzip);
        let events = EventsServiceServer::new(MockEvents::new(Arc::clone(&state)))
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Gzip);
        let v1_dispatcher = V1DispatcherServer::new(MockV1Dispatcher::new(Arc::clone(&state)))
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Gzip);
        tokio::spawn(async move {
            // Without this, Nagle's algorithm holds a small frame back until the
            // client acknowledges the one before it, which takes up to 40 ms
            // of real time. Under a paused clock that is seconds of virtual
            // time, long enough for unrelated timers to fire first.
            let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
            let served = Server::builder()
                .add_service(dispatcher)
                .add_service(admin)
                .add_service(workflows)
                .add_service(events)
                .add_service(v1_dispatcher)
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = shutdown_rx.await;
                })
                .await;
            // A test whose engine died would otherwise only see its calls
            // failing, with no hint as to why.
            if let Err(error) = served {
                eprintln!("the mock engine on {addr} stopped serving: {error}");
            }
        });

        MockEngine {
            state,
            addr,
            shutdown: Some(shutdown),
        }
    }

    /// The address the engine listens on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The engine's address as `"127.0.0.1:<port>"`.
    pub fn host_port(&self) -> String {
        self.addr.to_string()
    }

    /// A JWT-shaped, unsigned token whose claims point at this engine.
    ///
    /// The SDK reads `sub`, `server_url` and `grpc_broadcast_address` out of
    /// the token to learn where the engine lives; nothing verifies the
    /// signature.
    pub fn token(&self) -> String {
        let host_port = self.host_port();
        let claims = serde_json::json!({
            "sub": Self::TENANT_ID,
            "server_url": format!("http://{host_port}"),
            "grpc_broadcast_address": host_port,
        });
        let header = URL_SAFE_NO_PAD.encode("{}");
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
        format!("{header}.{payload}.signature")
    }

    /// Sets the version `GetVersion` reports from now on.
    pub fn set_version(&self, version: impl Into<String>) {
        self.state.set_version(version.into());
    }

    /// Queues an action for whichever `ListenV2` stream asks for one next.
    ///
    /// Actions pushed while nobody is listening wait in the queue for the next
    /// listener, so a test can disconnect, push, and reconnect without losing
    /// them.
    pub fn push_action(&self, action: AssignedAction) {
        self.state.push_action(action);
    }

    /// Queues a `START_BATCH` for whichever `ListenV2` stream asks next, and
    /// returns the batch id it was given so a test can pair the reports with
    /// it.
    ///
    /// See [`batch_action`] for the shape of what is pushed. The mock never
    /// *makes* a batch — buffering, flushing and grouping are the engine's, and
    /// only a real engine proves them; a test assembles the assignment it wants
    /// and asserts on what the worker sent back
    /// ([`batch_events`](MockEngine::batch_events)).
    pub fn push_batch_action<T, W>(
        &self,
        action_id: &str,
        items: impl IntoIterator<Item = (T, W, serde_json::Value)>,
        start: hatchet_proto::root::BatchStartPayload,
        key: Option<&str>,
    ) -> String
    where
        T: Into<String>,
        W: Into<String>,
    {
        let action = batch_action(action_id, items, start, key);
        let batch_id = action.batch_id.clone().unwrap_or_default();
        self.push_action(action);
        batch_id
    }

    /// Ends every `ListenV2` stream open right now with end-of-stream.
    ///
    /// Disconnect first, then [`push_action`](MockEngine::push_action).
    /// Pushing first is racy on a multi-thread runtime: the task feeding a
    /// still-open stream may already have moved that action into the stream's
    /// buffer, where it dies with the stream instead of waiting in the queue
    /// for the next listener. In the other order the stream is already ending
    /// and takes nothing more out of the queue.
    pub fn disconnect_listeners(&self) {
        self.state.disconnect_listeners(None);
    }

    /// Ends every `ListenV2` stream open right now with `status`.
    ///
    /// Disconnect before pushing, for the reason given on
    /// [`disconnect_listeners`](MockEngine::disconnect_listeners).
    pub fn disconnect_listeners_with(&self, status: Status) {
        self.state.disconnect_listeners(Some(status));
    }

    /// Fails the next call to `rpc` with `status`, and only that one call.
    ///
    /// Calling it several times for the same RPC fails that many calls, in the
    /// order the failures were queued. A failed call is still recorded.
    /// Equivalent to `fail_after(rpc, 0, status)`.
    pub fn fail_next(&self, rpc: &'static str, status: Status) {
        self.state.fail_next(rpc, status);
    }

    /// Lets the next `skip` calls to `rpc` through unharmed, then fails the
    /// one right after that with `status`.
    ///
    /// `fail_after(rpc, 0, status)` is exactly [`fail_next`](MockEngine::fail_next).
    /// Every call to `rpc` is recorded whether or not it is made to fail, so
    /// call-count assertions still hold across a scripted failure.
    ///
    /// ```
    /// # use hatchet_testkit::MockEngine;
    /// # use hatchet_testkit::tonic::Status;
    /// # async fn example() {
    /// let engine = MockEngine::start().await;
    /// // Calls 1 and 2 to "Push" succeed; call 3 fails; call 4 succeeds again.
    /// engine.fail_after("Push", 2, Status::unavailable("engine restarting"));
    /// # }
    /// ```
    pub fn fail_after(&self, rpc: &'static str, skip: usize, status: Status) {
        self.state.fail_after(rpc, skip, status);
    }

    /// Makes the next `BulkTriggerWorkflow` call answer with `missing` fewer
    /// run ids than it was sent requests, as an engine that half-answered
    /// would.
    ///
    /// One-shot: the call after that answers in full again. The ids that *are*
    /// returned are ordinary fresh run ids, because in a real engine a
    /// short answer still names runs that were started — which is what the SDK
    /// has to hold on to rather than discard.
    ///
    /// `missing` larger than the chunk simply empties the answer.
    ///
    /// ```
    /// # use hatchet_testkit::MockEngine;
    /// # async fn example() {
    /// let engine = MockEngine::start().await;
    /// // The next bulk trigger of n requests comes back with n - 1 ids.
    /// engine.short_change_next_bulk_trigger(1);
    /// # }
    /// ```
    pub fn short_change_next_bulk_trigger(&self, missing: usize) {
        self.state.short_change_next_bulk_trigger(missing);
    }

    /// What the next filter-only `CancelTasks`/`ReplayTasks` is answered
    /// with. A request that names ids is always answered with those ids.
    pub fn set_matching_tasks(&self, ids: impl IntoIterator<Item = impl Into<String>>) {
        self.state
            .set_matching_tasks(ids.into_iter().map(Into::into).collect());
    }

    /// What `GetRunDetails` answers for `external_id`. Nothing is answered
    /// for an id that was never set: the call fails with `NotFound`.
    pub fn set_run_details(
        &self,
        external_id: impl Into<String>,
        details: hatchet_proto::v1::GetRunDetailsResponse,
    ) {
        self.state.set_run_details(external_id.into(), details);
    }

    /// Sends `event` to every `SubscribeToWorkflowRuns` stream open right now.
    ///
    /// Nobody listening means nobody hears it: unlike
    /// [`push_action`](MockEngine::push_action), a run event is not queued for
    /// a later subscriber. A subscriber that is not reading, and whose buffer
    /// has filled, loses the event rather than holding up the caller.
    pub fn send_run_event(&self, event: WorkflowRunEvent) {
        self.state.send_run_event(event);
    }

    /// Ends every `SubscribeToWorkflowRuns` stream open right now with
    /// end-of-stream.
    pub fn disconnect_run_subscribers(&self) {
        self.state.disconnect_run_subscribers(None);
    }

    /// Ends every `SubscribeToWorkflowRuns` stream open right now with
    /// `status`.
    ///
    /// The status is delivered even to a subscriber that has stopped reading
    /// and filled its buffer, so a test can script a fatal stream error
    /// without also having to drain the events it sent earlier.
    pub fn disconnect_run_subscribers_with(&self, status: Status) {
        self.state.disconnect_run_subscribers(Some(status));
    }

    /// Sends `event` to every `SubscribeToWorkflowEvents` stream open right
    /// now.
    ///
    /// Nobody listening means nobody hears it: like
    /// [`send_run_event`](MockEngine::send_run_event) and unlike
    /// [`push_action`](MockEngine::push_action), a workflow event is not
    /// queued for a later subscriber. **It also goes to every open
    /// subscription whatever that subscription asked for** — the mock does not
    /// route by run id or metadata — so a test proves the SDK subscribed to
    /// the right thing by looking at the recorded request, not at what it
    /// received.
    pub fn push_workflow_event(&self, event: WorkflowEvent) {
        self.state.push_workflow_event(event);
    }

    /// Holds back the response headers of every `SubscribeToWorkflowEvents`
    /// call from now on for `delay`, with the subscription registered all the
    /// while.
    ///
    /// That order is the point: both supported engines register a
    /// subscription and then send nothing — not even headers — until they have
    /// an event for it, which has been measured at nineteen seconds and more.
    /// Events pushed during the delay are not lost; they are delivered when
    /// the call is finally answered. Pass [`Duration::ZERO`] to answer
    /// straight away again.
    pub fn delay_event_subscription_headers(&self, delay: Duration) {
        self.state.set_event_subscription_delay(delay);
    }

    /// Ends every `SubscribeToWorkflowEvents` stream open right now with
    /// end-of-stream, which is what the SDK treats as a reconnectable drop.
    pub fn disconnect_event_subscribers(&self) {
        self.state.disconnect_event_subscribers(None);
    }

    /// Ends every `SubscribeToWorkflowEvents` stream open right now with
    /// `status`.
    ///
    /// The status is delivered even to a subscriber that has stopped reading
    /// and filled its buffer, so a test can script a fatal stream error
    /// without also having to drain the events it sent earlier.
    pub fn disconnect_event_subscribers_with(&self, status: Status) {
        self.state.disconnect_event_subscribers(Some(status));
    }

    /// Every `DurableTask` request the SDK has sent, in arrival order.
    ///
    /// Shorthand for `requests_to::<DurableTaskRequest>("DurableTask")`.
    #[must_use]
    pub fn durable_requests(&self) -> Vec<DurableTaskRequest> {
        self.requests_to("DurableTask")
    }

    /// Answers durable requests with `rule` instead of the default rules.
    ///
    /// The rule is handed [`DurableReplies`] so it can fall back for the
    /// requests it does not care about (`replies.default_reply(request)`) and
    /// hand out log entry refs (`replies.next_ref(..)`). Returning `None` means
    /// "say nothing", which is how a test makes the SDK wait.
    ///
    /// ```
    /// # use hatchet_testkit::MockEngine;
    /// # use hatchet_testkit::hatchet_proto::v1::{
    /// #     DurableTaskEventWaitForAckResponse, DurableTaskResponse, durable_task_request,
    /// #     durable_task_response,
    /// # };
    /// # async fn example() {
    /// let engine = MockEngine::start().await;
    /// // Hand out a deliberately surprising ref, to prove the SDK uses the
    /// // engine's and never invents one of its own.
    /// engine.durable_respond(|request, replies| match request.message.as_ref()? {
    ///     durable_task_request::Message::WaitFor(wait) => {
    ///         let mut reference = replies.next_ref(&wait.durable_task_external_id, 7);
    ///         reference.node_id = 41;
    ///         Some(DurableTaskResponse {
    ///             message: Some(durable_task_response::Message::WaitForAck(
    ///                 DurableTaskEventWaitForAckResponse {
    ///                     r#ref: Some(reference),
    ///                 },
    ///             )),
    ///         })
    ///     }
    ///     _ => replies.default_reply(request),
    /// });
    /// # }
    /// ```
    pub fn durable_respond(
        &self,
        rule: impl Fn(&DurableTaskRequest, &DurableReplies) -> Option<DurableTaskResponse>
        + Send
        + Sync
        + 'static,
    ) {
        self.state.set_durable_rule(Arc::new(rule));
    }

    /// Fixes the `workflow_run_external_id`s the mock's `trigger_runs` ack
    /// hands out, oldest first. Ids beyond the list are generated, so a test
    /// that does not care never sees an empty one.
    ///
    /// ```
    /// # use hatchet_testkit::MockEngine;
    /// # async fn example() {
    /// let engine = MockEngine::start().await;
    /// engine.durable_trigger_run_ids(["child-a", "child-b"]);
    /// # }
    /// ```
    pub fn durable_trigger_run_ids(&self, ids: impl IntoIterator<Item = impl Into<String>>) {
        self.state
            .set_trigger_run_ids(ids.into_iter().map(Into::into).collect());
    }

    /// Waits for the worker to send one `evict_invocation`, and returns it.
    ///
    /// The answer is the default rules' business — they already reply with
    /// `eviction_ack` — so this is only the "has it asked yet?" half.
    ///
    /// # Panics
    ///
    /// If no `evict_invocation` arrives within five seconds of real time.
    pub async fn expect_evict_invocation(&self) -> DurableTaskEvictInvocationRequest {
        let deadline = std::time::Instant::now() + WAIT_TIMEOUT;
        loop {
            // Registered before the requests are looked at, so one that lands
            // in between is not missed — the shape `wait_for_calls` keeps.
            let notified = self.state.changed();
            if let Some(request) = self.evict_invocations().into_iter().next() {
                return request;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for an evict_invocation",
            );
            let _ = tokio::time::timeout(WAIT_TIMEOUT, notified).await;
        }
    }

    /// Every `evict_invocation` the SDK has sent, in arrival order.
    #[must_use]
    pub fn evict_invocations(&self) -> Vec<DurableTaskEvictInvocationRequest> {
        self.durable_requests()
            .into_iter()
            .filter_map(|request| match request.message {
                Some(durable_task_request::Message::EvictInvocation(evict)) => Some(evict),
                _ => None,
            })
            .collect()
    }

    /// What the mock's `Dispatcher/RestoreEvictedTask` answers. `true` by
    /// default, which is what both supported engines were measured answering
    /// for *every* id, existing or not.
    pub fn set_restore_evicted(&self, requeued: bool) {
        self.state.set_restore_evicted(requeued);
    }

    /// Completes one durable log entry on every open durable stream.
    ///
    /// Like [`send_run_event`](MockEngine::send_run_event) and unlike
    /// [`push_action`](MockEngine::push_action), it is not queued for a stream
    /// that opens later, and it goes to *every* open stream whatever ref it
    /// carries — the mock does not route.
    pub fn complete_durable_entry(
        &self,
        reference: DurableEventLogEntryRef,
        payload: impl Into<Vec<u8>>,
        is_failure: bool,
    ) {
        self.state.push_durable_response(DurableTaskResponse {
            message: Some(durable_task_response::Message::EntryCompleted(
                DurableTaskEventLogEntryCompletedResponse {
                    r#ref: Some(reference),
                    payload: payload.into(),
                    is_failure,
                    error_message: None,
                },
            )),
        });
    }

    /// Fails one durable log entry with `message`.
    pub fn fail_durable_entry(
        &self,
        reference: DurableEventLogEntryRef,
        message: impl Into<String>,
    ) {
        self.state.push_durable_response(DurableTaskResponse {
            message: Some(durable_task_response::Message::EntryCompleted(
                DurableTaskEventLogEntryCompletedResponse {
                    r#ref: Some(reference),
                    payload: Vec::new(),
                    is_failure: true,
                    error_message: Some(message.into()),
                },
            )),
        });
    }

    /// Answers one durable log entry with the engine's non-determinism error.
    ///
    /// The real engine's wording differs between supported versions, so a test
    /// picks its own and asserts on the error *kind*, never on the text.
    pub fn durable_nondeterminism(
        &self,
        reference: DurableEventLogEntryRef,
        message: impl Into<String>,
    ) {
        self.state.push_durable_response(DurableTaskResponse {
            message: Some(durable_task_response::Message::Error(
                DurableTaskErrorResponse {
                    r#ref: Some(reference),
                    error_type: DurableTaskErrorType::Nondeterminism as i32,
                    error_message: message.into(),
                },
            )),
        });
    }

    /// Tells the worker one invocation is stale and must be cancelled.
    ///
    /// No real engine has been observed sending this — it is scripted here so
    /// the SDK's handling of it can be pinned all the same.
    pub fn server_evict(
        &self,
        task_id: impl Into<String>,
        invocation_count: i32,
        reason: impl Into<String>,
    ) {
        self.state.push_durable_response(DurableTaskResponse {
            message: Some(durable_task_response::Message::ServerEvict(
                DurableTaskServerEvictNotice {
                    durable_task_external_id: task_id.into(),
                    invocation_count,
                    reason: reason.into(),
                },
            )),
        });
    }

    /// Ends every `DurableTask` stream open right now with end-of-stream.
    pub fn disconnect_durable_streams(&self) {
        self.state.disconnect_durable_streams(None);
    }

    /// Ends every `DurableTask` stream open right now with `status`.
    ///
    /// The status is delivered even to a worker that has stopped reading and
    /// filled its buffer, so a test can script a fatal stream error without
    /// also having to drain the answers it sent earlier.
    pub fn disconnect_durable_streams_with(&self, status: Status) {
        self.state.disconnect_durable_streams(Some(status));
    }

    /// How many `DurableTask` streams are open right now.
    #[must_use]
    pub fn durable_stream_count(&self) -> usize {
        self.state.durable_stream_count()
    }

    /// Waits until exactly `count` `DurableTask` streams are open.
    ///
    /// Edge-triggered, with the same trap as
    /// [`wait_for_listeners`](MockEngine::wait_for_listeners): a worker that
    /// drops one stream and opens the next in between two looks takes the count
    /// 1 → 0 → 1 without this ever seeing the 0. To wait for a *reconnect*,
    /// count the calls instead — `wait_for_calls("DurableTask", 2)` only ever
    /// grows.
    ///
    /// # Panics
    ///
    /// If that has not happened within five seconds.
    pub async fn wait_for_durable_streams(&self, count: usize) {
        self.wait_until(&format!("{count} open DurableTask stream(s)"), |engine| {
            engine.durable_stream_count() == count
        })
        .await;
    }

    /// Every call the engine received, in arrival order.
    pub fn calls(&self) -> Vec<Call> {
        self.state.calls()
    }

    /// The calls to one RPC, in arrival order.
    ///
    /// An RPC goes by its method name, which two services can share: the v0
    /// `WorkflowService/PutWorkflow` is recorded as
    /// `"WorkflowService.PutWorkflow"` so that `"PutWorkflow"` means the
    /// `v1.AdminService` call the SDK actually makes.
    ///
    /// A client-streaming RPC is recorded under that one name twice over:
    /// `calls_to("SubscribeToWorkflowRuns")` counts one call for opening the
    /// stream — which carries the metadata but no body — plus one for every
    /// message sent on it. For the run ids alone, ask for the bodies:
    /// `requests_to::<SubscribeToWorkflowRunsRequest>("SubscribeToWorkflowRuns")`.
    pub fn calls_to(&self, rpc: &str) -> Vec<Call> {
        self.state
            .calls()
            .into_iter()
            .filter(|call| call.rpc == rpc)
            .collect()
    }

    /// Every request message of type `T` the engine received, in arrival
    /// order.
    ///
    /// Two RPCs can take the same message type — `Listen` and `ListenV2` both
    /// take a `WorkerListenRequest` — and this cannot tell them apart;
    /// [`requests_to`](MockEngine::requests_to) can.
    pub fn requests<T: Clone + Send + Sync + 'static>(&self) -> Vec<T> {
        self.state
            .calls()
            .iter()
            .filter_map(Call::message)
            .collect()
    }

    /// Every request message of type `T` that arrived on `rpc`, in arrival
    /// order.
    pub fn requests_to<T: Clone + Send + Sync + 'static>(&self, rpc: &str) -> Vec<T> {
        self.state
            .calls()
            .iter()
            .filter(|call| call.rpc == rpc)
            .filter_map(Call::message)
            .collect()
    }

    /// Every `SendBatchActionEvent` the worker has sent, in order.
    ///
    /// Shorthand for
    /// `requests_to::<BatchActionEvent>("SendBatchActionEvent")`. Wait for them
    /// with `wait_for_calls("SendBatchActionEvent", n)`.
    #[must_use]
    pub fn batch_events(&self) -> Vec<hatchet_proto::root::BatchActionEvent> {
        self.requests_to("SendBatchActionEvent")
    }

    /// How many `ListenV2` streams are open right now.
    pub fn listener_count(&self) -> usize {
        self.state.listener_count()
    }

    /// How many `SubscribeToWorkflowRuns` streams are open right now.
    pub fn run_subscriber_count(&self) -> usize {
        self.state.run_subscriber_count()
    }

    /// How many `SubscribeToWorkflowEvents` streams are open right now.
    pub fn event_subscriber_count(&self) -> usize {
        self.state.event_subscriber_count()
    }

    /// Waits until `rpc` has been called `count` times, then returns those
    /// calls.
    ///
    /// # Panics
    ///
    /// If that has not happened within five seconds.
    pub async fn wait_for_calls(&self, rpc: &str, count: usize) -> Vec<Call> {
        self.wait_until(&format!("{count} call(s) to {rpc}"), |engine| {
            engine.calls_to(rpc).len() >= count
        })
        .await;
        self.calls_to(rpc)
    }

    /// Waits until exactly `count` `ListenV2` streams are open.
    ///
    /// The count is exact and the wait is edge-triggered: it looks at the
    /// engine only when something about it changes, so a client that drops a
    /// stream and opens the next one in between two of those looks — an
    /// instant reconnect, which is what a paused clock produces — takes the
    /// count 1 → 0 → 1 without this ever seeing the 0, and
    /// `wait_for_listeners(0)` then waits until it panics. To wait for a
    /// reconnect, count the calls instead: `wait_for_calls("ListenV2", 2)`
    /// only ever grows, so it cannot be stepped over.
    ///
    /// # Panics
    ///
    /// If that has not happened within five seconds.
    pub async fn wait_for_listeners(&self, count: usize) {
        self.wait_until(&format!("{count} open ListenV2 stream(s)"), |engine| {
            engine.listener_count() == count
        })
        .await;
    }

    /// Waits until exactly `count` `SubscribeToWorkflowRuns` streams are open.
    ///
    /// # Panics
    ///
    /// If that has not happened within five seconds.
    pub async fn wait_for_run_subscribers(&self, count: usize) {
        self.wait_until(
            &format!("{count} open SubscribeToWorkflowRuns stream(s)"),
            |engine| engine.run_subscriber_count() == count,
        )
        .await;
    }

    /// Waits until exactly `count` `SubscribeToWorkflowEvents` streams are
    /// open.
    ///
    /// The count is exact and the wait is edge-triggered, with the same trap
    /// as [`wait_for_listeners`](MockEngine::wait_for_listeners): a client
    /// that drops one stream and opens the next in between two looks takes the
    /// count 1 → 0 → 1 without this ever seeing the 0. To wait for a
    /// *reconnect*, count the calls instead —
    /// `wait_for_calls("SubscribeToWorkflowEvents", 2)` only ever grows.
    ///
    /// # Panics
    ///
    /// If that has not happened within five seconds.
    pub async fn wait_for_event_subscribers(&self, count: usize) {
        self.wait_until(
            &format!("{count} open SubscribeToWorkflowEvents stream(s)"),
            |engine| engine.event_subscriber_count() == count,
        )
        .await;
    }

    /// Waits until `condition` holds, re-checking it whenever anything
    /// observable about the engine changes.
    ///
    /// Only the engine wakes the check. A condition over state that lives
    /// outside it — an `AtomicBool` a task handler sets, a channel a test
    /// drains — can become true without anything telling this wait to look
    /// again, and the wait then stalls until it panics; wait on your own
    /// [`Notify`](tokio::sync::Notify) or channel for that.
    ///
    /// The five-second budget is *real* time: the tokio timer is only a
    /// wake-up, so a paused clock that jumps (see [`pin_paused_clock`]) makes
    /// this wait look again rather than give up.
    ///
    /// # Panics
    ///
    /// If `condition` does not hold within five seconds of real time; `what`
    /// names what was waited for in the panic message.
    pub async fn wait_until(&self, what: &str, condition: impl Fn(&MockEngine) -> bool) {
        let started = std::time::Instant::now();
        loop {
            let wait = async {
                loop {
                    // Enabled before the condition is checked, so a change that
                    // lands in between still wakes this wait. That also holds
                    // across turns of the outer loop: a change that arrives
                    // while no `Notified` is registered is one this fresh
                    // `condition` call sees for itself.
                    let changed = self.state.changed();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    if condition(self) {
                        return;
                    }
                    changed.await;
                }
            };
            if tokio::time::timeout(WAIT_TIMEOUT, wait).await.is_ok() {
                return;
            }
            if started.elapsed() >= WAIT_TIMEOUT {
                let seen: Vec<&str> = self.calls().iter().map(|call| call.rpc).collect();
                panic!("timed out waiting for {what}; calls so far: {seen:?}");
            }
            // The timer fired but no real time passed: a paused clock jumped
            // over the wait. Give the runtime back to the tasks that could
            // still make the condition true before looking again, so this
            // cannot starve them by spinning on the check alone.
            tokio::task::yield_now().await;
        }
    }
}

impl Drop for MockEngine {
    fn drop(&mut self) {
        // Open streams would hold up the graceful shutdown below.
        self.disconnect_listeners();
        self.disconnect_run_subscribers();
        self.disconnect_event_subscribers();
        self.disconnect_durable_streams();
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hatchet_proto::root::{ActionType, BatchStartPayload};
    use serde_json::json;

    /// The shape this builds is the contract the SDK's batch parser is written
    /// against, so it is asserted here rather than only where it is used.
    #[test]
    fn a_batch_action_carries_its_items_as_a_real_engine_does() {
        let action = batch_action(
            "dev_summarise:summarise",
            [
                ("run-a", "wf-a", json!({"n": 1})),
                ("run-b", "wf-b", json!({"n": 2})),
            ],
            BatchStartPayload {
                trigger_reason: "batch size threshold 2 reached".to_string(),
                trigger_time: None,
                expected_size: 2,
            },
            Some("acme"),
        );

        assert_eq!(action.action_type, ActionType::StartBatch as i32);
        assert_eq!(action.action_id, "dev_summarise:summarise");
        assert!(action.batch_id.is_some());
        assert_eq!(action.batch_key.as_deref(), Some("acme"));
        assert_eq!(action.batch_start_payload.unwrap().expected_size, 2);
        // Measured: the engine leaves both of these unset, even for a batch
        // that filled up.
        assert_eq!(action.batch_size, None);
        assert_eq!(action.batch_index, None);
        // …and says nothing about any single run.
        assert_eq!(action.task_run_external_id, "");
        assert_eq!(action.workflow_run_id, "");
        assert_eq!(action.job_id, "");
        assert_eq!(action.job_run_id, "");
        assert_eq!(action.task_id, "");
        assert_eq!(action.retry_count, 0);

        let payload: serde_json::Value = serde_json::from_str(&action.action_payload).unwrap();
        assert_eq!(payload.pointer("/run-a/payload/input/n"), Some(&json!(1)));
        assert_eq!(
            payload.pointer("/run-b/workflow_run_id"),
            Some(&json!("wf-b"))
        );
        // The item's `payload` is the whole ordinary action payload, not just
        // its `input`: a parser that assumes otherwise is not reading the wire.
        assert_eq!(
            payload.pointer("/run-a/payload/triggered_by"),
            Some(&json!("manual")),
        );
        assert_eq!(payload.pointer("/run-a/payload/parents"), Some(&json!({})));
    }

    #[test]
    fn every_batch_action_gets_an_id_of_its_own() {
        let one = batch_action(
            "a",
            [("r", "w", json!(1))],
            BatchStartPayload::default(),
            None,
        );
        let two = batch_action(
            "a",
            [("r", "w", json!(1))],
            BatchStartPayload::default(),
            None,
        );
        assert_ne!(one.batch_id, two.batch_id);
        assert_eq!(one.batch_key, None);
    }

    #[tokio::test]
    async fn the_engine_answers_a_batch_action_event_and_records_it() {
        use hatchet_proto::root::dispatcher_client::DispatcherClient;
        use hatchet_proto::root::{BatchActionEvent, BatchActionEventItem, StepActionEventType};

        let engine = MockEngine::start().await;
        let mut client = DispatcherClient::connect(format!("http://{}", engine.host_port()))
            .await
            .unwrap();

        let response = client
            .send_batch_action_event(BatchActionEvent {
                worker_id: "worker-1".to_string(),
                action_id: "dev_t:t".to_string(),
                batch_id: Some("b-1".to_string()),
                event_type: StepActionEventType::StepEventTypeStarted as i32,
                items: vec![BatchActionEventItem {
                    task_run_external_id: "run-a".to_string(),
                    ..BatchActionEventItem::default()
                }],
                ..BatchActionEvent::default()
            })
            .await
            .expect("the mock answers rather than refusing")
            .into_inner();

        assert_eq!(response.worker_id, "worker-1");
        assert_eq!(response.tenant_id, MockEngine::TENANT_ID);
        let events = engine.batch_events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].batch_id.as_deref(), Some("b-1"));
        assert_eq!(events[0].items[0].task_run_external_id, "run-a");
    }
}
