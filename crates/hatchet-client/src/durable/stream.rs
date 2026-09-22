//! The worker's `DurableTask` stream: one per worker, for every durable run it
//! is executing.
//!
//! Network-agnostic on purpose, exactly like [`crate::runs::listener`]: [`run`]
//! is handed a function that opens one stream, so the register-on-connect rule,
//! the two tables and the completion buffer can be tested against a scripted
//! stream rather than a socket.
//!
//! Five rules matter more than the rest:
//!
//! * **The engine assigns `node_id` and `branch_id`, not this SDK.** No request
//!   carries them (`api-contracts/v1/dispatcher.proto:99-141`); every ack hands
//!   one back (`:39-60`). What the SDK must get right is the *order* of its
//!   requests, which is why one invocation's requests are serialised by its
//!   caller rather than here.
//! * **Every connection starts with `register_worker`, queued before the call
//!   is awaited** — unlike `ListenV2`, whose one request opens the stream for
//!   good. Queuing first is not a nicety: both supported engines send no
//!   response headers on this RPC until the worker has said something, so
//!   awaiting the call with an empty request stream never returns.
//! * **`worker_status` goes out every second, not once.** It is how the engine
//!   learns which entries this worker is still waiting for, and a single
//!   announcement after a reconnect was measured to deliver *nothing*: a
//!   completed entry then sat in the engine's log for as long as the worker
//!   cared to wait. The ticker is correctness, not insurance. Re-sending the
//!   `wait_for` instead would not recover it either — that makes a *second* log
//!   entry and breaks the next attempt's determinism.
//! * **An ack does not survive a reconnect; a wait does.** A request that was
//!   in flight may or may not have reached the engine, and sending it again
//!   would make a second log entry — so the attempt fails. A wait lives in the
//!   engine's event log, so the new connection announces it with
//!   `worker_status` and carries on waiting.
//! * **A completion can arrive before anything waits for it** — between an ack
//!   and the caller registering, and for the node an inline-payload `memo`
//!   creates, which is completed at once and which nobody ever waits for.
//!   Unclaimed completions are kept for [`COMPLETION_TTL`] and then dropped.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use hatchet_proto::v1::v1_dispatcher_client::V1DispatcherClient;
use hatchet_proto::v1::{
    DurableEventListenerConditions, DurableEventLogEntryRef, DurableTaskAwaitedCompletedEntry,
    DurableTaskCompleteMemoRequest, DurableTaskErrorResponse, DurableTaskErrorType,
    DurableTaskEventLogEntryCompletedResponse, DurableTaskEventMemoAckResponse,
    DurableTaskMemoRequest, DurableTaskRequest, DurableTaskRequestRegisterWorker,
    DurableTaskResponse, DurableTaskServerEvictNotice, DurableTaskWaitForRequest,
    DurableTaskWorkerStatusRequest, durable_task_request, durable_task_response,
};
// Only the tests reach `send_evict` until P7 adds the eviction manager.
#[cfg(test)]
use hatchet_proto::v1::DurableTaskEvictInvocationRequest;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tonic::codec::CompressionEncoding;

use crate::Error;
use crate::retry::{
    STREAM_MAX_CONSECUTIVE_OTHER_FAILURES, StreamErrorClass, classify_stream_end, full_jitter,
    stream_backoff_cap,
};
use crate::transport::GrpcService;

/// How long a caller waits for the engine to acknowledge a durable request
/// before the attempt is failed.
///
/// The same sixty seconds the official Python SDK uses
/// (`durable_event_listener.py:587`), for the same reason: a request lost on
/// the stream would otherwise stop the handler for ever.
const ACK_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a completion nobody is waiting for is kept, in case its waiter is
/// still being registered. The official Go SDK's value
/// (`durable_task_listener.go:22`).
const COMPLETION_TTL: Duration = Duration::from_secs(10);

/// How often the worker re-announces what it is waiting for. Go and Python both
/// use one second (`durable_task_listener.go:21`,
/// `durable_event_listener.py:313-318`), and both supported engines were
/// measured needing it: one announcement per connection delivered nothing at
/// all.
const WORKER_STATUS_INTERVAL: Duration = Duration::from_secs(1);

/// How many durable requests may sit unsent on one connection.
///
/// Bounded for the same reason as the run listener's queue: a connection the
/// engine has stopped reading errors the reserve, which ends the stream and
/// reconnects.
const REQUEST_BUFFER: usize = 64;

/// The requests one connection is handed.
pub(crate) type RequestStream = ReceiverStream<DurableTaskRequest>;

/// The responses one connection is answered with.
type ResponseStream =
    Pin<Box<dyn Stream<Item = Result<DurableTaskResponse, Status>> + Send + 'static>>;

/// The connect function [`DurableStream::new`] is handed against a real engine:
/// it opens one `DurableTask` stream, with `requests` as the worker's half.
///
/// No `set_timeout` and no [`crate::retry::unary`], for the same reasons as the
/// worker's action stream: a deadline would cut off a durable wait that is
/// simply taking its time, and reconnecting is the loop's own job.
pub(crate) fn connect(
    service: GrpcService,
    gzip: bool,
) -> impl FnMut(RequestStream) -> Pin<Box<dyn Future<Output = Result<ResponseStream, Status>> + Send>>
{
    move |requests| {
        let dispatcher =
            V1DispatcherClient::new(service.clone()).accept_compressed(CompressionEncoding::Gzip);
        let mut dispatcher = if gzip {
            dispatcher.send_compressed(CompressionEncoding::Gzip)
        } else {
            dispatcher
        };
        Box::pin(async move {
            let responses = dispatcher.durable_task(requests).await?.into_inner();
            Ok(Box::pin(responses) as ResponseStream)
        })
    }
}

/// The loop, built at construction and spawned by [`DurableStream::start`].
type LoopFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What the worker does when the engine evicts one invocation.
type EvictHook = Arc<dyn Fn(&str, i32) + Send + Sync>;

/// Sends durable requests and answers durable waits for one worker.
///
/// Cheap to clone; every clone talks to the same stream.
#[derive(Clone)]
pub(crate) struct DurableStream {
    shared: Arc<Shared>,
    /// The loop, until [`start`](DurableStream::start) spawns it.
    ///
    /// Held beside `shared` rather than inside it: the future owns an
    /// `Arc<Shared>`, so parking it *in* `Shared` would be a cycle that never
    /// frees a worker which never started.
    task: Arc<Mutex<Option<LoopFuture>>>,
}

impl DurableStream {
    /// Builds a stream that opens its connections with `connect` and ends for
    /// good when `stop` fires.
    ///
    /// Nothing is spawned here: a worker with no durable tasks holds no stream.
    pub(crate) fn new<C, Fut, S>(worker_id: String, connect: C, stop: CancellationToken) -> Self
    where
        C: FnMut(RequestStream) -> Fut + Send + 'static,
        Fut: Future<Output = Result<S, Status>> + Send + 'static,
        S: Stream<Item = Result<DurableTaskResponse, Status>> + Send + Unpin + 'static,
    {
        Self::with_backoff(worker_id, connect, stop, |attempt| {
            full_jitter(stream_backoff_cap(attempt), &mut rand::rng())
        })
    }

    /// [`new`](DurableStream::new) with the delay before reconnect number
    /// `attempt` (0-based) chosen by `backoff` rather than by the SDK's policy.
    ///
    /// The seam exists for the tests: under full jitter the real delay may be
    /// any length including zero, so no assertion on elapsed time can tell a
    /// backoff that is there from one that was deleted.
    fn with_backoff<C, Fut, S, B>(
        worker_id: String,
        connect: C,
        stop: CancellationToken,
        backoff: B,
    ) -> Self
    where
        C: FnMut(RequestStream) -> Fut + Send + 'static,
        Fut: Future<Output = Result<S, Status>> + Send + 'static,
        S: Stream<Item = Result<DurableTaskResponse, Status>> + Send + Unpin + 'static,
        B: FnMut(u32) -> Duration + Send + 'static,
    {
        let shared = Arc::new(Shared::new(worker_id));
        let task: LoopFuture = Box::pin(run(connect, Arc::clone(&shared), stop, backoff));
        Self {
            shared,
            task: Arc::new(Mutex::new(Some(task))),
        }
    }

    /// Spawns the loop, which opens the stream and holds it open. Called by the
    /// worker; calling it again does nothing.
    pub(crate) fn start(&self) {
        // Taken out of the lock before spawning: `tokio::spawn` may poll the
        // future straight away, and it must not find this lock held.
        let task = lock(&self.task).take();
        if let Some(task) = task {
            tokio::spawn(task);
        }
    }

    /// Sends `wait_for` and hands back the log entry the engine made for it.
    ///
    /// Bounded by [`ACK_TIMEOUT`]; waiting for that entry to *complete* is
    /// [`wait_for_entry`](DurableStream::wait_for_entry), which is not bounded
    /// — a durable wait may take as long as its condition takes.
    ///
    /// The caller serialises one invocation's requests: the engine's ack says
    /// only which `(task, invocation)` it belongs to, so two requests in flight
    /// for one invocation cannot be told apart. A second one that arrives while
    /// the first is unanswered is refused rather than allowed to steal its ack.
    pub(crate) async fn send_wait_for(
        &self,
        task_id: String,
        invocation_count: i32,
        conditions: DurableEventListenerConditions,
        label: Option<String>,
    ) -> crate::Result<DurableEventLogEntryRef> {
        let request = request(durable_task_request::Message::WaitFor(
            DurableTaskWaitForRequest {
                invocation_count,
                durable_task_external_id: task_id.clone(),
                wait_for_conditions: Some(conditions),
                label,
            },
        ));
        match self.acked(&task_id, invocation_count, request).await? {
            Ack::Wait(reference) => Ok(reference),
            Ack::Memo(_) => Err(mismatched_ack(&task_id, invocation_count)),
        }
    }

    /// Sends `memo` and hands back what the engine knows about that key.
    ///
    /// `payload` is `None` for a lookup — "do you already have this?" — and
    /// `Some` to record the value in the same breath, which the engine
    /// completes straight away.
    pub(crate) async fn send_memo(
        &self,
        task_id: String,
        invocation_count: i32,
        key: &str,
        payload: Option<Vec<u8>>,
    ) -> crate::Result<MemoAck> {
        let request = request(durable_task_request::Message::Memo(
            DurableTaskMemoRequest {
                invocation_count,
                durable_task_external_id: task_id.clone(),
                // The user's string, byte for byte, as the Go SDK sends it
                // (`pkg/worker/context.go:1285`).
                key: key.as_bytes().to_vec(),
                payload,
            },
        ));
        match self.acked(&task_id, invocation_count, request).await? {
            Ack::Memo(ack) => Ok(ack),
            Ack::Wait(_) => Err(mismatched_ack(&task_id, invocation_count)),
        }
    }

    /// Sends `complete_memo`: the value for an entry an earlier
    /// [`send_memo`](DurableStream::send_memo) opened.
    ///
    /// Fire and forget, as in both official SDKs: the engine sends no ack for
    /// it, and the handler has the value already.
    pub(crate) fn send_complete_memo(
        &self,
        reference: DurableEventLogEntryRef,
        key: &str,
        payload: Vec<u8>,
    ) {
        self.queue(request(durable_task_request::Message::CompleteMemo(
            DurableTaskCompleteMemoRequest {
                r#ref: Some(reference),
                payload,
                memo_key: key.as_bytes().to_vec(),
            },
        )));
    }

    /// Sends `evict_invocation`: this worker is giving up on one invocation.
    ///
    /// Fire and forget in this milestone — the engine's `eviction_ack` is read
    /// and ignored.
    ///
    /// Nothing in the worker reaches this yet: the *worker-initiated* eviction
    /// is the eviction manager's, which P7 adds (the official SDKs call it
    /// from there alone — `sdks/go/client.go:294`,
    /// `sdks/python/…/runner/runner.py:270`). Compiled for the tests until
    /// then rather than left to rot untested.
    #[cfg(test)]
    pub(crate) fn send_evict(&self, task_id: &str, invocation_count: i32, reason: Option<String>) {
        self.queue(request(durable_task_request::Message::EvictInvocation(
            DurableTaskEvictInvocationRequest {
                invocation_count,
                durable_task_external_id: task_id.to_string(),
                reason,
            },
        )));
    }

    /// Waits for one log entry to complete, and hands back its payload.
    ///
    /// No time limit: a durable wait takes as long as its condition takes.
    /// Dropping the returned future deregisters the waiter — but **not** the
    /// log entry, which the engine has already made; a completion that arrives
    /// for it afterwards expires out of the buffer.
    pub(crate) async fn wait_for_entry(
        &self,
        reference: DurableEventLogEntryRef,
    ) -> crate::Result<Vec<u8>> {
        let answered = {
            let mut state = self.shared.lock();
            if state.stopped {
                return Err(stopped());
            }
            state.prune_expired();
            // The buffer first: for an inline memo the engine completes the
            // entry before the ack is even read, and for anything else the
            // completion can overtake the caller between the two.
            if let Some((completed, _)) = state.unclaimed.remove(&reference) {
                return completed.into_payload(&reference);
            }
            if state.waits.contains_key(&reference) {
                return Err(duplicate_wait(&reference));
            }
            let (answer, answered) = oneshot::channel();
            state.waits.insert(reference.clone(), answer);
            // The new entry goes into the next `worker_status`, which is how
            // the engine learns to deliver its completion here.
            state.announce = true;
            answered
        };
        self.shared.work.notify_one();
        let _registered = WaitGuard {
            shared: Arc::clone(&self.shared),
            reference: reference.clone(),
        };
        match answered.await {
            Ok(completed) => completed?.into_payload(&reference),
            Err(_) => Err(stopped()),
        }
    }

    /// Ends every wait and ack for `task_id` at or below `invocation_count`,
    /// and forgets the completions buffered for them.
    ///
    /// What an eviction means for this table: that invocation is stale, so
    /// nothing it is waiting for will ever be delivered here.
    ///
    /// The live path into this is [`Shared::cleanup`], which the `server_evict`
    /// branch calls as the response arrives; this wrapper is what lets a test
    /// exercise the same table without a response to deliver.
    #[cfg(test)]
    pub(crate) fn cleanup(&self, task_id: &str, invocation_count: i32, reason: &str) {
        self.shared.cleanup(task_id, invocation_count, reason);
    }

    /// What to do when the engine evicts an invocation. Set once by the worker;
    /// the runner's cancellation is what it reaches.
    pub(crate) fn on_server_evict(&self, hook: impl Fn(&str, i32) + Send + Sync + 'static) {
        *lock(&self.shared.evict) = Some(Arc::new(hook));
    }

    /// Completes with the error that ended this stream for good, and never
    /// completes otherwise — including when the worker stopped it on purpose.
    ///
    /// The worker selects on it beside the action stream: a durable stream
    /// that has been given up on has already failed every wait on it, and
    /// every durable task assigned from then on would fail on its first step,
    /// so it is as fatal to the worker as an action stream that ended.
    pub(crate) fn given_up(&self) -> impl Future<Output = Error> + Send + 'static {
        let shared = Arc::clone(&self.shared);
        async move {
            shared.gave_up.cancelled().await;
            let status = lock(&shared.fatal)
                .clone()
                .unwrap_or_else(|| Status::unknown("the durable task stream ended"));
            Error::Grpc(Box::new(status))
        }
    }

    /// Queues a request that has no ack of its own.
    fn queue(&self, request: DurableTaskRequest) {
        {
            let mut state = self.shared.lock();
            if state.stopped {
                return;
            }
            state.outgoing.push_back(request);
        }
        self.shared.work.notify_one();
    }

    /// Queues `request` and waits for the engine to name the entry it made.
    async fn acked(
        &self,
        task_id: &str,
        invocation_count: i32,
        request: DurableTaskRequest,
    ) -> crate::Result<Ack> {
        let key = (task_id.to_string(), invocation_count);
        let answered = {
            let mut state = self.shared.lock();
            if state.stopped {
                return Err(stopped());
            }
            if state.acks.contains_key(&key) {
                return Err(overlapping_request(task_id, invocation_count));
            }
            let (answer, answered) = oneshot::channel();
            // Registered before the request is queued: an ack that comes back
            // before the caller is in the table would have nowhere to go.
            state.acks.insert(key.clone(), answer);
            state.outgoing.push_back(request);
            answered
        };
        self.shared.work.notify_one();
        let _registered = AckGuard {
            shared: Arc::clone(&self.shared),
            key,
        };
        match tokio::time::timeout(ACK_TIMEOUT, answered).await {
            Ok(Ok(ack)) => ack,
            Ok(Err(_)) => Err(stopped()),
            Err(_) => Err(ack_timed_out(task_id, invocation_count)),
        }
    }

    /// How many completions nobody has claimed are still live. Expired ones are
    /// dropped as they are counted, exactly as a waiter arriving would.
    #[cfg(test)]
    fn buffered_completions(&self) -> usize {
        let mut state = self.shared.lock();
        state.prune_expired();
        state.unclaimed.len()
    }
}

/// What the engine knows about one memo key.
#[derive(Debug)]
pub(crate) struct MemoAck {
    /// The log entry the engine made for this memo.
    pub(crate) reference: DurableEventLogEntryRef,
    /// The value an earlier invocation recorded, if there is one.
    pub(crate) existing: Option<Vec<u8>>,
}

/// One answered durable request.
#[derive(Debug)]
enum Ack {
    Wait(DurableEventLogEntryRef),
    Memo(MemoAck),
}

/// One completed log entry.
struct Completed {
    payload: Vec<u8>,
    is_failure: bool,
    error_message: Option<String>,
}

impl Completed {
    /// The payload, or the failure the engine reported instead of it.
    ///
    /// A failed entry is never quietly turned into an empty success: the engine
    /// is saying the thing that was waited for went wrong.
    fn into_payload(self, reference: &DurableEventLogEntryRef) -> crate::Result<Vec<u8>> {
        if self.is_failure {
            return Err(Error::DurableEntryFailed {
                task_run_id: reference.durable_task_external_id.clone(),
                invocation_count: reference.invocation_count,
                node_id: reference.node_id,
                message: self
                    .error_message
                    .unwrap_or_else(|| "the engine reported no reason".to_string()),
            });
        }
        Ok(self.payload)
    }
}

/// Everything the loop and the callers share.
struct Shared {
    worker_id: String,
    state: Mutex<State>,
    /// Wakes the loop when there is a request to send or a wait to announce.
    work: Notify,
    evict: Mutex<Option<EvictHook>>,
    /// Fires when the loop gives up for good — a fatal status, or too many
    /// unclassified failures in a row. A `stop` that the worker asked for does
    /// **not** fire it: there is nothing to report about a clean shutdown.
    gave_up: CancellationToken,
    /// What ended it, read once `gave_up` has fired.
    fatal: Mutex<Option<Status>>,
}

#[derive(Default)]
struct State {
    /// Requests queued for the current connection, in order.
    outgoing: VecDeque<DurableTaskRequest>,
    /// Whether the outstanding waits are due to be announced again.
    announce: bool,
    /// Waiting for the engine to name the log entry: one per
    /// `(task, invocation)`, because that is all the engine's ack carries to
    /// route by (`dispatcher.proto:39-53`).
    acks: HashMap<(String, i32), oneshot::Sender<crate::Result<Ack>>>,
    /// Waiting for a log entry to complete, by the ref the engine gave.
    waits: HashMap<DurableEventLogEntryRef, oneshot::Sender<crate::Result<Completed>>>,
    /// Completions nobody has asked for yet, with the instant they expire.
    unclaimed: HashMap<DurableEventLogEntryRef, (Completed, Instant)>,
    /// The stream has ended for good: its worker is gone, or it was given up
    /// on.
    stopped: bool,
}

impl State {
    /// Forgets the completions whose waiter never came.
    fn prune_expired(&mut self) {
        let now = Instant::now();
        self.unclaimed.retain(|_, (_, expires)| *expires > now);
    }

    /// Whether there is anything to put on the wire right now.
    fn has_pending(&self) -> bool {
        !self.outgoing.is_empty() || (self.announce && !self.waits.is_empty())
    }
}

impl Shared {
    fn new(worker_id: String) -> Self {
        Self {
            worker_id,
            state: Mutex::new(State::default()),
            work: Notify::new(),
            evict: Mutex::new(None),
            gave_up: CancellationToken::new(),
            fatal: Mutex::new(None),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    fn has_pending(&self) -> bool {
        self.lock().has_pending()
    }

    /// The next request to put on the wire: the announcement first, because a
    /// completion the engine is holding is worth more than anything queued
    /// behind it.
    fn take_pending(&self) -> Option<DurableTaskRequest> {
        let mut state = self.lock();
        if state.announce && !state.waits.is_empty() {
            state.announce = false;
            return Some(self.status_from(&state));
        }
        state.outgoing.pop_front()
    }

    /// Asks for the outstanding waits to be announced again, and drops the
    /// completions that expired in the meantime.
    fn announce(&self) {
        let mut state = self.lock();
        state.prune_expired();
        state.announce = true;
    }

    /// The `worker_status` a freshly opened connection starts with, or `None`
    /// when nothing is being waited for.
    fn worker_status(&self) -> Option<DurableTaskRequest> {
        let state = self.lock();
        (!state.waits.is_empty()).then(|| self.status_from(&state))
    }

    fn status_from(&self, state: &State) -> DurableTaskRequest {
        let mut waiting_entries: Vec<DurableTaskAwaitedCompletedEntry> = state
            .waits
            .keys()
            .map(|reference| DurableTaskAwaitedCompletedEntry {
                durable_task_external_id: reference.durable_task_external_id.clone(),
                branch_id: reference.branch_id,
                node_id: reference.node_id,
                invocation_count: reference.invocation_count,
            })
            .collect();
        // Sorted so the same set of waits always produces the same message,
        // whatever order the table happens to be in.
        waiting_entries.sort_by(|left, right| {
            (
                &left.durable_task_external_id,
                left.invocation_count,
                left.branch_id,
                left.node_id,
            )
                .cmp(&(
                    &right.durable_task_external_id,
                    right.invocation_count,
                    right.branch_id,
                    right.node_id,
                ))
        });
        request(durable_task_request::Message::WorkerStatus(
            DurableTaskWorkerStatusRequest {
                worker_id: self.worker_id.clone(),
                waiting_entries,
            },
        ))
    }

    /// Fails every request still waiting for an ack, because the connection it
    /// went out on is gone.
    ///
    /// The requests themselves are dropped rather than re-sent: one that did
    /// reach the engine made a log entry, and a second copy would make another.
    /// Only the requests with no ack of their own — `complete_memo`, which
    /// names an entry that already exists, and `evict_invocation` — are kept
    /// for the next connection.
    fn fail_acks(&self, status: Option<&Status>) {
        let acks = {
            let mut state = self.lock();
            state.outgoing.retain(|request| {
                matches!(
                    request.message,
                    Some(
                        durable_task_request::Message::CompleteMemo(_)
                            | durable_task_request::Message::EvictInvocation(_)
                    )
                )
            });
            std::mem::take(&mut state.acks)
        };
        if acks.is_empty() {
            return;
        }
        let status = status.cloned().unwrap_or_else(|| {
            Status::unavailable("the durable task stream ended before the engine answered")
        });
        for answer in acks.into_values() {
            drop(answer.send(Err(Error::Grpc(Box::new(status.clone())))));
        }
    }

    /// Fails everything, because the stream was given up on.
    fn fail_all(&self, status: &Status) {
        let (acks, waits) = {
            let mut state = self.lock();
            state.outgoing.clear();
            state.unclaimed.clear();
            (
                std::mem::take(&mut state.acks),
                std::mem::take(&mut state.waits),
            )
        };
        for answer in acks.into_values() {
            drop(answer.send(Err(Error::Grpc(Box::new(status.clone())))));
        }
        for answer in waits.into_values() {
            drop(answer.send(Err(Error::Grpc(Box::new(status.clone())))));
        }
    }

    /// Ends the stream: nothing will ever answer again.
    fn stop(&self) {
        {
            let mut state = self.lock();
            state.stopped = true;
        }
        self.fail_all(&Status::cancelled(GONE));
    }

    fn cleanup(&self, task_id: &str, invocation_count: i32, reason: &str) {
        let (acks, waits) = {
            let mut state = self.lock();
            state
                .unclaimed
                .retain(|reference, _| !stale(reference, task_id, invocation_count));
            let acks: Vec<_> = state
                .acks
                .keys()
                .filter(|(id, invocation)| id == task_id && *invocation <= invocation_count)
                .cloned()
                .collect();
            let acks: Vec<_> = acks
                .into_iter()
                .filter_map(|key| state.acks.remove(&key))
                .collect();
            let refs: Vec<_> = state
                .waits
                .keys()
                .filter(|reference| stale(reference, task_id, invocation_count))
                .cloned()
                .collect();
            let waits: Vec<_> = refs
                .into_iter()
                .filter_map(|reference| state.waits.remove(&reference))
                .collect();
            (acks, waits)
        };
        for answer in acks {
            drop(answer.send(Err(evicted(reason))));
        }
        for answer in waits {
            drop(answer.send(Err(evicted(reason))));
        }
    }
}

/// Whether `reference` belongs to an invocation of `task_id` at or below
/// `invocation_count`, which an eviction of that invocation makes stale.
fn stale(reference: &DurableEventLogEntryRef, task_id: &str, invocation_count: i32) -> bool {
    reference.durable_task_external_id == task_id && reference.invocation_count <= invocation_count
}

/// Keeps one pending ack in the table for as long as its caller is waiting.
struct AckGuard {
    shared: Arc<Shared>,
    key: (String, i32),
}

impl Drop for AckGuard {
    fn drop(&mut self) {
        self.shared.lock().acks.remove(&self.key);
    }
}

/// Keeps one waiter in the table for as long as its future lives.
struct WaitGuard {
    shared: Arc<Shared>,
    reference: DurableEventLogEntryRef,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.shared.lock().waits.remove(&self.reference);
    }
}

/// What a caller is told when the stream it was waiting on has ended.
const GONE: &str = "the worker holding the durable task stream is gone";

fn stopped() -> Error {
    Error::Grpc(Box::new(Status::cancelled(GONE)))
}

fn evicted(reason: &str) -> Error {
    Error::Grpc(Box::new(Status::cancelled(format!(
        "the engine evicted this durable invocation: {reason}"
    ))))
}

fn ack_timed_out(task_id: &str, invocation_count: i32) -> Error {
    Error::Grpc(Box::new(Status::deadline_exceeded(format!(
        "the engine did not acknowledge a durable request for task run {task_id} (invocation \
         {invocation_count}) within {ACK_TIMEOUT:?}; the request may have been lost on the stream, \
         so this attempt fails rather than sending it again"
    ))))
}

fn overlapping_request(task_id: &str, invocation_count: i32) -> Error {
    Error::Grpc(Box::new(Status::failed_precondition(format!(
        "a durable request for task run {task_id} (invocation {invocation_count}) is already \
         waiting to be acknowledged; one invocation's requests must go out one at a time"
    ))))
}

fn mismatched_ack(task_id: &str, invocation_count: i32) -> Error {
    Error::Grpc(Box::new(Status::internal(format!(
        "the engine acknowledged a durable request for task run {task_id} (invocation \
         {invocation_count}) with an ack of the wrong kind"
    ))))
}

fn duplicate_wait(reference: &DurableEventLogEntryRef) -> Error {
    Error::Grpc(Box::new(Status::failed_precondition(format!(
        "durable log entry {}:{} of task run {} is already being waited for",
        reference.node_id, reference.branch_id, reference.durable_task_external_id
    ))))
}

/// A poisoned lock means another thread panicked while holding it; the state
/// behind it is a plain table, so carrying on with it is better than failing
/// every caller over someone else's panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn request(message: durable_task_request::Message) -> DurableTaskRequest {
    DurableTaskRequest {
        message: Some(message),
    }
}

fn register(worker_id: &str) -> DurableTaskRequest {
    request(durable_task_request::Message::RegisterWorker(
        DurableTaskRequestRegisterWorker {
            worker_id: worker_id.to_string(),
        },
    ))
}

/// How one connection ended.
enum Outcome {
    /// `stop` fired: the worker is gone.
    Stopped,
    /// The stream ended; `status` is `None` when it ended cleanly.
    Ended {
        status: Option<Status>,
        /// Whether this connection delivered at least one response.
        received: bool,
    },
}

/// Holds one `DurableTask` stream open, reopening it for as long as the engine
/// keeps dropping it, until `stop` fires.
///
/// Unlike the run listener this never goes idle: a worker with durable tasks
/// holds the stream from the moment it starts, because the engine will not
/// assign it a durable task otherwise, and because a handler that reaches its
/// first durable step should not also have to wait for a connection.
///
/// A failure that reconnecting cannot fix — or too many unclassified ones in a
/// row — fails every ack *and* every wait and ends the loop for good; the
/// durable runs in flight then fail as ordinary, retryable task failures and
/// the engine assigns them again.
async fn run<C, Fut, S, B>(
    mut connect: C,
    shared: Arc<Shared>,
    stop: CancellationToken,
    mut backoff: B,
) where
    C: FnMut(RequestStream) -> Fut,
    Fut: Future<Output = Result<S, Status>>,
    S: Stream<Item = Result<DurableTaskResponse, Status>> + Unpin,
    B: FnMut(u32) -> Duration,
{
    // The backoff exponent and the run of unclassified failures. Both are reset
    // by a single received response: a stream the engine answered on was
    // healthy, whatever it did afterwards.
    let mut attempt: u32 = 0;
    let mut consecutive_other: u32 = 0;

    while !stop.is_cancelled() {
        let (requests, received_by_engine) = mpsc::channel(REQUEST_BUFFER);
        // Queued *before* the call is awaited, and first of all: the engine
        // sends no response headers until the worker has said something, so
        // awaiting an empty stream would hang for ever. Every connection is
        // registered again — unlike `ListenV2`, one registration does not last.
        let _ = requests.try_send(register(&shared.worker_id));
        // And straight after it, what this worker is still waiting for, so the
        // new connection can be handed the completions the old one missed.
        if let Some(status) = shared.worker_status() {
            let _ = requests.try_send(status);
        }

        let outcome = tokio::select! {
            () = stop.cancelled() => Outcome::Stopped,
            connected = connect(ReceiverStream::new(received_by_engine)) => match connected {
                Ok(responses) => serve(responses, &requests, &shared, &stop).await,
                // No difference, for what happens next, between "the stream
                // could not be opened" and "it closed immediately".
                Err(status) => Outcome::Ended { status: Some(status), received: false },
            }
        };
        // Half-closing the request stream is what tells the engine this
        // connection is over.
        drop(requests);

        let (status, received) = match outcome {
            Outcome::Stopped => break,
            Outcome::Ended { status, received } => (status, received),
        };
        shared.fail_acks(status.as_ref());
        if received {
            attempt = 0;
            consecutive_other = 0;
        }

        let give_up = match classify_stream_end(status.as_ref()) {
            // `Cancelled` is another stream's clean stop, and
            // `classify_stream_end` is shared with it: a cancelled durable
            // stream with waits still on it is just one more to reopen.
            StreamErrorClass::StopClean | StreamErrorClass::Transient => false,
            StreamErrorClass::Fatal => true,
            StreamErrorClass::Other => {
                consecutive_other += 1;
                consecutive_other >= STREAM_MAX_CONSECUTIVE_OTHER_FAILURES
            }
        };
        if give_up {
            let status = status.unwrap_or_else(|| Status::unknown("the durable task stream ended"));
            tracing::warn!(
                code = ?status.code(),
                message = status.message(),
                consecutive_other,
                "giving up on the durable task stream; every durable wait fails",
            );
            shared.fail_all(&status);
            *lock(&shared.fatal) = Some(status);
            shared.gave_up.cancel();
            break;
        }

        let delay = backoff(attempt);
        attempt = attempt.saturating_add(1);
        log_reconnect(attempt, consecutive_other, delay, status.as_ref());

        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(delay) => {}
        }
    }
    shared.stop();
}

/// Hands every response to the tables, every queued request to the engine, and
/// the outstanding waits to the engine once a second, until the stream ends or
/// `stop` fires.
async fn serve<S>(
    mut responses: S,
    requests: &mpsc::Sender<DurableTaskRequest>,
    shared: &Shared,
    stop: &CancellationToken,
) -> Outcome
where
    S: Stream<Item = Result<DurableTaskResponse, Status>> + Unpin,
{
    let mut received = false;
    let mut ticker = tokio::time::interval(WORKER_STATUS_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick is immediate, and this connection already carries a
    // `worker_status`; taking it here starts the second from now.
    ticker.tick().await;

    loop {
        if !send_pending(shared, requests, stop).await {
            return if stop.is_cancelled() {
                Outcome::Stopped
            } else {
                // The engine stopped reading; nothing more can be sent on this
                // connection, so it is worth no more than a reconnect.
                Outcome::Ended {
                    status: None,
                    received,
                }
            };
        }
        tokio::select! {
            () = stop.cancelled() => return Outcome::Stopped,
            () = shared.work.notified() => {}
            _ = ticker.tick() => shared.announce(),
            item = responses.next() => match item {
                Some(Ok(response)) => {
                    received = true;
                    deliver(shared, response);
                }
                Some(Err(status)) => return Outcome::Ended { status: Some(status), received },
                None => return Outcome::Ended { status: None, received },
            }
        }
    }
}

/// Sends everything queued for this connection. `false` means the connection is
/// gone or `stop` fired.
async fn send_pending(
    shared: &Shared,
    requests: &mpsc::Sender<DurableTaskRequest>,
    stop: &CancellationToken,
) -> bool {
    while shared.has_pending() {
        // Room first, then the request: taking one out of the queue and finding
        // nowhere to put it would lose it.
        let permit = tokio::select! {
            () = stop.cancelled() => return false,
            reserved = requests.reserve() => match reserved {
                Ok(permit) => permit,
                Err(_) => return false,
            }
        };
        let Some(request) = shared.take_pending() else {
            return true;
        };
        permit.send(request);
    }
    true
}

/// Routes one response from the engine.
fn deliver(shared: &Shared, response: DurableTaskResponse) {
    match response.message {
        // Informational: the engine echoing the worker id back.
        Some(durable_task_response::Message::RegisterWorker(_)) => {}
        Some(durable_task_response::Message::WaitForAck(ack)) => {
            answer_ack(shared, ack.r#ref.clone(), |_| {
                ack.r#ref.clone().map(Ack::Wait)
            });
        }
        Some(durable_task_response::Message::MemoAck(ack)) => {
            answer_ack(shared, ack.r#ref.clone(), |_| memo_ack(&ack));
        }
        Some(durable_task_response::Message::EntryCompleted(done)) => complete(shared, done),
        Some(durable_task_response::Message::Error(error)) => fail_ref(shared, &error),
        Some(durable_task_response::Message::ServerEvict(notice)) => evict(shared, &notice),
        // P7's: `trigger_runs_ack` and `eviction_ack`. Read and dropped, so a
        // response this SDK does not use yet is harmless.
        Some(
            durable_task_response::Message::TriggerRunsAck(_)
            | durable_task_response::Message::EvictionAck(_),
        ) => {
            tracing::debug!("ignoring a durable response this SDK does not use yet");
        }
        None => tracing::debug!("ignoring an empty durable response"),
    }
}

/// What a `memo_ack` tells the caller: the entry it made, and the value an
/// earlier invocation recorded under that key, if there is one.
fn memo_ack(ack: &DurableTaskEventMemoAckResponse) -> Option<Ack> {
    if ack.memo_already_existed && ack.memo_result_payload.is_none() {
        // The engine knows the key but has no value for it; the caller will
        // compute and record it again, which is worth noticing.
        tracing::warn!(reference = ?ack.r#ref, "a memo exists on the engine but carries no payload");
    }
    Some(Ack::Memo(MemoAck {
        reference: ack.r#ref.clone()?,
        existing: ack
            .memo_already_existed
            .then(|| ack.memo_result_payload.clone())
            .flatten(),
    }))
}

/// Hands one ack to whoever is waiting for it. The engine's ack says only which
/// `(task, invocation)` it belongs to, which is why only one request per
/// invocation may be in flight.
fn answer_ack(
    shared: &Shared,
    reference: Option<DurableEventLogEntryRef>,
    ack: impl FnOnce(&DurableEventLogEntryRef) -> Option<Ack>,
) {
    let Some(reference) = reference else {
        tracing::warn!("the engine acknowledged a durable request without a log entry ref");
        return;
    };
    let key = (
        reference.durable_task_external_id.clone(),
        reference.invocation_count,
    );
    let Some(answer) = shared.lock().acks.remove(&key) else {
        tracing::debug!(
            task_run_id = %reference.durable_task_external_id,
            invocation_count = reference.invocation_count,
            "a durable ack arrived for a request nobody is waiting for",
        );
        return;
    };
    match ack(&reference) {
        Some(ack) => drop(answer.send(Ok(ack))),
        None => drop(answer.send(Err(mismatched_ack(
            &reference.durable_task_external_id,
            reference.invocation_count,
        )))),
    }
}

/// Wakes the waiter for one completed entry, or keeps the completion for the
/// waiter that has not arrived yet.
fn complete(shared: &Shared, done: DurableTaskEventLogEntryCompletedResponse) {
    let Some(reference) = done.r#ref else {
        tracing::warn!("the engine completed a durable log entry without a ref");
        return;
    };
    let completed = Completed {
        payload: done.payload,
        is_failure: done.is_failure,
        error_message: done.error_message,
    };
    let mut state = shared.lock();
    state.prune_expired();
    if let Some(answer) = state.waits.remove(&reference) {
        drop(state);
        drop(answer.send(Ok(completed)));
    } else {
        state
            .unclaimed
            .insert(reference, (completed, Instant::now() + COMPLETION_TTL));
    }
}

/// Hands the engine's error to the request and the wait it names — either may
/// be the one that is outstanding, and non-determinism can land on both.
fn fail_ref(shared: &Shared, error: &DurableTaskErrorResponse) {
    let Some(reference) = error.r#ref.clone() else {
        tracing::warn!(
            message = %error.error_message,
            "the engine sent a durable error without a log entry ref",
        );
        return;
    };
    let nondeterminism = error.error_type == DurableTaskErrorType::Nondeterminism as i32;
    let make = || {
        if nondeterminism {
            Error::Nondeterminism {
                task_run_id: reference.durable_task_external_id.clone(),
                invocation_count: reference.invocation_count,
                node_id: reference.node_id,
                message: error.error_message.clone(),
            }
        } else {
            Error::Grpc(Box::new(Status::internal(error.error_message.clone())))
        }
    };
    let (ack, wait) = {
        let mut state = shared.lock();
        let key = (
            reference.durable_task_external_id.clone(),
            reference.invocation_count,
        );
        state.unclaimed.remove(&reference);
        (state.acks.remove(&key), state.waits.remove(&reference))
    };
    if let Some(answer) = ack {
        drop(answer.send(Err(make())));
    }
    if let Some(answer) = wait {
        drop(answer.send(Err(make())));
    }
}

/// The engine says one invocation is stale: everything it is waiting for ends,
/// and the worker is told so it can cancel the run.
fn evict(shared: &Shared, notice: &DurableTaskServerEvictNotice) {
    tracing::warn!(
        task_run_id = %notice.durable_task_external_id,
        invocation_count = notice.invocation_count,
        reason = %notice.reason,
        "the engine evicted a durable invocation",
    );
    shared.cleanup(
        &notice.durable_task_external_id,
        notice.invocation_count,
        &notice.reason,
    );
    let hook = lock(&shared.evict).clone();
    if let Some(hook) = hook {
        hook(&notice.durable_task_external_id, notice.invocation_count);
    }
}

/// Reconnecting is normal, so only the first attempt and every fifth one are
/// worth a warning; the rest would drown a long outage in log lines.
fn log_reconnect(attempt: u32, consecutive_other: u32, delay: Duration, status: Option<&Status>) {
    let code = status.map(Status::code);
    let message = status.map(Status::message).unwrap_or_default();
    if attempt == 1 || attempt.is_multiple_of(5) {
        tracing::warn!(
            attempt,
            consecutive_other,
            ?delay,
            ?code,
            message,
            "reconnecting to the engine's durable task stream",
        );
    } else {
        tracing::debug!(
            attempt,
            consecutive_other,
            ?delay,
            ?code,
            message,
            "reconnecting to the engine's durable task stream",
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use hatchet_proto::v1::{
        DurableTaskErrorResponse, DurableTaskEventMemoAckResponse,
        DurableTaskEventWaitForAckResponse,
    };
    use hatchet_testkit::MockEngine;
    use tokio::sync::mpsc;
    use tonic::Code;

    use super::*;
    use crate::{Client, TlsStrategy};

    /// Nothing here may block for ever: a regression should fail the test
    /// rather than hang the suite. The clock is paused, so a wait that is going
    /// to be answered costs no real time, and one that is not jumps straight
    /// here.
    const NEVER: Duration = Duration::from_secs(10 * 60);

    /// How long a condition the loop is not going to notify about is given, in
    /// *real* time, before the test gives up on it.
    const SETTLE_BUDGET: Duration = Duration::from_secs(5);

    const WORKER: &str = "worker-1";

    /// The responses of one scripted connection.
    type ScriptedStream = ReceiverStream<Result<DurableTaskResponse, Status>>;
    /// What the test pushes them in through; taking one out ends its stream.
    type ScriptedSender = mpsc::Sender<Result<DurableTaskResponse, Status>>;
    /// Every connection the scripted `connect` has opened, by number.
    type Connections = Arc<Mutex<Vec<Option<ScriptedSender>>>>;

    /// A `connect` function that hands every connection to the test, and
    /// records every request the stream sends on it.
    #[derive(Clone)]
    struct Script {
        calls: Arc<AtomicUsize>,
        responses: Connections,
        requests: mpsc::UnboundedSender<(usize, DurableTaskRequest)>,
    }

    impl Script {
        async fn connect(self, requests: RequestStream) -> Result<ScriptedStream, Status> {
            let connection = self.calls.fetch_add(1, Ordering::SeqCst);
            let (responses, received) = mpsc::channel(32);
            lock(&self.responses).push(Some(responses));
            tokio::spawn(record(connection, requests, self.requests.clone()));
            Ok(ReceiverStream::new(received))
        }
    }

    /// Records every request one connection was sent, tagged with its number.
    async fn record(
        connection: usize,
        mut requests: RequestStream,
        recorder: mpsc::UnboundedSender<(usize, DurableTaskRequest)>,
    ) {
        while let Some(request) = requests.next().await {
            let _ = recorder.send((connection, request));
        }
    }

    /// The connections the scripted `connect` opened, and what was sent on
    /// them.
    struct Opened {
        responses: Connections,
        incoming: mpsc::UnboundedReceiver<(usize, DurableTaskRequest)>,
        seen: Vec<(usize, DurableTaskRequest)>,
        calls: Arc<AtomicUsize>,
    }

    impl Opened {
        /// Waits until connection `n` has been sent at least `count` requests,
        /// and returns them in order.
        async fn requests(&mut self, n: usize, count: usize) -> Vec<DurableTaskRequest> {
            loop {
                let sent: Vec<DurableTaskRequest> = self
                    .seen
                    .iter()
                    .filter(|(connection, _)| *connection == n)
                    .map(|(_, request)| request.clone())
                    .collect();
                if sent.len() >= count {
                    return sent;
                }
                let item = tokio::time::timeout(NEVER, self.incoming.recv())
                    .await
                    .expect("timed out waiting for a durable request")
                    .expect("the durable stream dropped the recorder");
                self.seen.push(item);
            }
        }

        /// Sends one response down connection `n`.
        fn push(&self, n: usize, response: DurableTaskResponse) {
            lock(&self.responses)[n]
                .as_ref()
                .expect("the connection is still open")
                .try_send(Ok(response))
                .expect("room in the connection's buffer");
        }

        /// Ends connection `n`, with `status` if given.
        fn end(&self, n: usize, status: Option<Status>) {
            let responses = lock(&self.responses)[n]
                .take()
                .expect("the connection is still open");
            if let Some(status) = status {
                let _ = responses.try_send(Err(status));
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    /// A stream over scripted connections, with a token that ends it. The
    /// reconnect delay is zero so a test never waits for one.
    fn scripted() -> (DurableStream, Opened, CancellationToken) {
        let calls = Arc::new(AtomicUsize::new(0));
        let responses = Arc::new(Mutex::new(Vec::new()));
        let (requests, incoming) = mpsc::unbounded_channel();
        let script = Script {
            calls: Arc::clone(&calls),
            responses: Arc::clone(&responses),
            requests,
        };
        let stop = CancellationToken::new();
        let stream = DurableStream::with_backoff(
            WORKER.to_string(),
            move |requests| script.clone().connect(requests),
            stop.clone(),
            |_| Duration::ZERO,
        );
        (
            stream,
            Opened {
                responses,
                incoming,
                seen: Vec::new(),
                calls,
            },
            stop,
        )
    }

    /// Waits for `condition` by handing the runtime back to the tasks that
    /// could make it true. Used only for the few conditions the stream does not
    /// notify about, such as a completion landing in the buffer.
    ///
    /// The budget is real time and no tokio timer is involved, so a paused
    /// clock cannot cut the wait short.
    ///
    /// # Panics
    ///
    /// If `condition` does not hold within [`SETTLE_BUDGET`].
    async fn until(what: &str, condition: impl Fn() -> bool) {
        let started = std::time::Instant::now();
        while !condition() {
            assert!(
                started.elapsed() < SETTLE_BUDGET,
                "timed out waiting for {what}"
            );
            tokio::task::yield_now().await;
        }
    }

    /// What a spawned task returned, or a failed test rather than a hung one.
    async fn joined<T>(handle: tokio::task::JoinHandle<T>) -> T {
        tokio::time::timeout(NEVER, handle)
            .await
            .expect("timed out waiting for a durable caller")
            .expect("the waiting task panicked")
    }

    fn reference(
        task_id: &str,
        invocation: i32,
        branch: i64,
        node: i64,
    ) -> DurableEventLogEntryRef {
        DurableEventLogEntryRef {
            durable_task_external_id: task_id.to_string(),
            invocation_count: invocation,
            branch_id: branch,
            node_id: node,
        }
    }

    fn conditions() -> DurableEventListenerConditions {
        DurableEventListenerConditions::default()
    }

    fn response(message: durable_task_response::Message) -> DurableTaskResponse {
        DurableTaskResponse {
            message: Some(message),
        }
    }

    fn wait_for_ack(reference: DurableEventLogEntryRef) -> DurableTaskResponse {
        response(durable_task_response::Message::WaitForAck(
            DurableTaskEventWaitForAckResponse {
                r#ref: Some(reference),
            },
        ))
    }

    fn memo_ack(
        reference: DurableEventLogEntryRef,
        existing: Option<&[u8]>,
    ) -> DurableTaskResponse {
        response(durable_task_response::Message::MemoAck(
            DurableTaskEventMemoAckResponse {
                r#ref: Some(reference),
                memo_already_existed: existing.is_some(),
                memo_result_payload: existing.map(<[u8]>::to_vec),
            },
        ))
    }

    fn entry_completed(reference: DurableEventLogEntryRef, payload: &[u8]) -> DurableTaskResponse {
        response(durable_task_response::Message::EntryCompleted(
            DurableTaskEventLogEntryCompletedResponse {
                r#ref: Some(reference),
                payload: payload.to_vec(),
                is_failure: false,
                error_message: None,
            },
        ))
    }

    fn nondeterminism(reference: DurableEventLogEntryRef) -> DurableTaskResponse {
        response(durable_task_response::Message::Error(
            DurableTaskErrorResponse {
                r#ref: Some(reference),
                error_type: DurableTaskErrorType::Nondeterminism as i32,
                error_message: "expected: sleep(10m0s)\n  received: memo".to_string(),
            },
        ))
    }

    fn server_evict(task_id: &str, invocation: i32) -> DurableTaskResponse {
        response(durable_task_response::Message::ServerEvict(
            DurableTaskServerEvictNotice {
                durable_task_external_id: task_id.to_string(),
                invocation_count: invocation,
                reason: "a newer invocation took over".to_string(),
            },
        ))
    }

    fn is_register(request: &DurableTaskRequest, worker_id: &str) -> bool {
        matches!(
            &request.message,
            Some(durable_task_request::Message::RegisterWorker(register))
                if register.worker_id == worker_id
        )
    }

    /// The tasks named in every `worker_status` `request` carries, if it is
    /// one.
    fn announced(request: &DurableTaskRequest) -> Option<Vec<String>> {
        match &request.message {
            Some(durable_task_request::Message::WorkerStatus(status)) => Some(
                status
                    .waiting_entries
                    .iter()
                    .map(|entry| entry.durable_task_external_id.clone())
                    .collect(),
            ),
            _ => None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_message_on_every_connection_registers_the_worker() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();

        let first = opened.requests(0, 1).await;
        assert!(is_register(&first[0], WORKER), "{:?}", first[0].message);

        // A dropped connection is reopened, and the new one is registered too:
        // unlike `ListenV2`, one registration does not last.
        opened.end(0, Some(Status::unavailable("gone")));
        let second = opened.requests(1, 1).await;
        assert!(is_register(&second[0], WORKER), "{:?}", second[0].message);
        assert_eq!(opened.calls(), 2);
    }

    /// The engine's ref is deliberately surprising — node 41 on branch 7 — so
    /// nothing here could have produced it: the SDK never invents node ids.
    #[tokio::test(start_paused = true)]
    async fn a_wait_is_answered_with_the_ref_the_engine_chose() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        let chosen = reference("run-1", 1, 7, 41);
        let waiting = tokio::spawn({
            let stream = stream.clone();
            let chosen = chosen.clone();
            async move {
                let reference = stream
                    .send_wait_for("run-1".to_string(), 1, conditions(), None)
                    .await
                    .expect("the engine acknowledged the wait");
                assert_eq!(reference, chosen, "the SDK must use the engine's ref");
                stream.wait_for_entry(reference).await
            }
        });

        let sent = opened.requests(0, 2).await;
        assert!(matches!(
            sent[1].message,
            Some(durable_task_request::Message::WaitFor(_))
        ));
        opened.push(0, wait_for_ack(chosen.clone()));

        // The ack is not the answer: the new entry is announced and then
        // waited for.
        let announcing = opened.requests(0, 3).await;
        assert_eq!(
            announced(&announcing[2]).as_deref(),
            Some(&["run-1".to_string()][..])
        );
        assert!(
            !waiting.is_finished(),
            "nothing is answered until it completes"
        );

        opened.push(0, entry_completed(chosen, br#"{"CREATE":{}}"#));
        let payload = joined(waiting).await.expect("the wait is answered");
        assert_eq!(payload, br#"{"CREATE":{}}"#.to_vec());
    }

    /// The memo path: the engine completes the node while the SDK is still
    /// deciding to wait for it (Task 0 conclusion (b)).
    #[tokio::test(start_paused = true)]
    async fn a_completion_that_arrives_before_its_waiter_is_kept_for_it() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        let early = reference("run-1", 1, 1, 1);
        opened.push(0, entry_completed(early.clone(), b"{\"amount\":7}"));
        until("the completion to be buffered", || {
            stream.buffered_completions() == 1
        })
        .await;

        let payload = stream
            .wait_for_entry(early)
            .await
            .expect("answered from the buffer");
        assert_eq!(payload, b"{\"amount\":7}".to_vec());
        assert_eq!(stream.buffered_completions(), 0, "and taken out of it");
    }

    #[tokio::test(start_paused = true)]
    async fn an_unclaimed_completion_is_forgotten_after_its_ttl() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        opened.push(0, entry_completed(reference("run-1", 1, 1, 1), b"{}"));
        until("the completion to be buffered", || {
            stream.buffered_completions() == 1
        })
        .await;

        tokio::time::advance(COMPLETION_TTL + Duration::from_secs(1)).await;

        assert_eq!(stream.buffered_completions(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reconnect_fails_the_acks_and_keeps_the_waits() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        // A wait the engine has already named, which lives in its event log.
        let kept = reference("run-2", 1, 1, 1);
        let waiting = tokio::spawn({
            let stream = stream.clone();
            let kept = kept.clone();
            async move { stream.wait_for_entry(kept).await }
        });
        opened.requests(0, 2).await;
        // And a request that has not been acknowledged yet.
        let acking = tokio::spawn({
            let stream = stream.clone();
            async move {
                stream
                    .send_wait_for("run-1".to_string(), 1, conditions(), None)
                    .await
            }
        });
        opened.requests(0, 3).await;

        opened.end(0, Some(Status::unavailable("gone")));

        // The request may never have reached the engine, so the attempt fails
        // rather than being sent again — a second send would make a second
        // log entry and break the next attempt's determinism.
        let failed = joined(acking)
            .await
            .expect_err("the ack cannot survive the stream");
        let Error::Grpc(status) = &failed else {
            panic!("{failed:?}")
        };
        assert_eq!(status.code(), Code::Unavailable);
        assert!(!waiting.is_finished(), "the wait survives the reconnect");

        // The new connection registers and announces what is still waited for.
        let announcing = opened.requests(1, 2).await;
        assert!(is_register(&announcing[0], WORKER));
        assert!(
            announcing
                .iter()
                .any(|request| announced(request).is_some_and(|tasks| tasks == ["run-2"])),
            "{announcing:?}",
        );
        // And nothing re-sends the `wait_for` that was lost.
        assert!(
            !announcing.iter().any(|request| matches!(
                request.message,
                Some(durable_task_request::Message::WaitFor(_))
            )),
            "{announcing:?}",
        );

        opened.push(1, entry_completed(kept, b"{}"));
        assert_eq!(joined(waiting).await.expect("answered"), b"{}".to_vec());
    }

    /// Both tables are keyed off the same ref, and the engine's error can land
    /// on either one.
    #[tokio::test(start_paused = true)]
    async fn a_nondeterminism_error_answers_the_ack_and_the_wait_for_that_ref() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        // On a request still waiting for its ack.
        let acking = tokio::spawn({
            let stream = stream.clone();
            async move {
                stream
                    .send_wait_for("run-1".to_string(), 2, conditions(), None)
                    .await
            }
        });
        opened.requests(0, 2).await;
        opened.push(0, nondeterminism(reference("run-1", 2, 1, 3)));
        let failed = joined(acking).await.expect_err("the engine refused it");
        let Error::Nondeterminism {
            task_run_id,
            invocation_count,
            node_id,
            ..
        } = &failed
        else {
            panic!("{failed:?}")
        };
        assert_eq!(
            (task_run_id.as_str(), *invocation_count, *node_id),
            ("run-1", 2, 3)
        );

        // And on a wait that is already registered.
        let diverged = reference("run-1", 2, 1, 4);
        let waiting = tokio::spawn({
            let stream = stream.clone();
            let diverged = diverged.clone();
            async move { stream.wait_for_entry(diverged).await }
        });
        opened.requests(0, 3).await;
        opened.push(0, nondeterminism(diverged));
        let failed = joined(waiting).await.expect_err("the engine refused it");
        assert!(
            matches!(failed, Error::Nondeterminism { node_id: 4, .. }),
            "{failed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_server_evict_ends_the_invocations_waits_and_tells_the_worker() {
        let (stream, mut opened, _stop) = scripted();
        let evicted: Arc<Mutex<Vec<(String, i32)>>> = Arc::new(Mutex::new(Vec::new()));
        stream.on_server_evict({
            let evicted = Arc::clone(&evicted);
            move |task_id, invocation| lock(&evicted).push((task_id.to_string(), invocation))
        });
        stream.start();
        opened.requests(0, 1).await;

        let stale = reference("run-1", 1, 1, 1);
        let current = reference("run-1", 2, 1, 1);
        let ending = tokio::spawn({
            let stream = stream.clone();
            let stale = stale.clone();
            async move { stream.wait_for_entry(stale).await }
        });
        let surviving = tokio::spawn({
            let stream = stream.clone();
            let current = current.clone();
            async move { stream.wait_for_entry(current).await }
        });
        opened.requests(0, 2).await;
        until("both waits to be registered", || {
            lock(&stream.shared.state).waits.len() == 2
        })
        .await;

        opened.push(0, server_evict("run-1", 1));

        let failed = joined(ending).await.expect_err("the invocation is stale");
        let Error::Grpc(status) = &failed else {
            panic!("{failed:?}")
        };
        assert_eq!(status.code(), Code::Cancelled);
        // Only that invocation's waits: the one that took over is untouched.
        assert!(!surviving.is_finished());
        until("the worker to be told", || !lock(&evicted).is_empty()).await;
        assert_eq!(*lock(&evicted), [("run-1".to_string(), 1)]);

        opened.push(0, entry_completed(current, b"{}"));
        assert_eq!(joined(surviving).await.expect("answered"), b"{}".to_vec());
    }

    /// One invocation's requests go out one at a time, because the engine's ack
    /// says only which `(task, invocation)` it belongs to. A second one that
    /// slipped through would steal the first one's ack.
    #[tokio::test(start_paused = true)]
    async fn a_second_request_for_one_invocation_is_refused_rather_than_stealing_the_ack() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        let first = tokio::spawn({
            let stream = stream.clone();
            async move {
                stream
                    .send_wait_for("run-1".to_string(), 1, conditions(), None)
                    .await
            }
        });
        opened.requests(0, 2).await;

        let refused = stream
            .send_memo("run-1".to_string(), 1, "key", None)
            .await
            .expect_err("one ack at a time");
        assert!(matches!(refused, Error::Grpc(_)), "{refused:?}");

        opened.push(0, wait_for_ack(reference("run-1", 1, 1, 1)));
        assert_eq!(
            joined(first).await.expect("acknowledged"),
            reference("run-1", 1, 1, 1),
        );
    }

    /// A memo the engine already has hands the recorded value back; a fresh one
    /// hands back only the entry it made.
    #[tokio::test(start_paused = true)]
    async fn a_memo_ack_carries_the_value_an_earlier_invocation_recorded() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        let asking = tokio::spawn({
            let stream = stream.clone();
            async move { stream.send_memo("run-1".to_string(), 2, "now", None).await }
        });
        opened.requests(0, 2).await;
        opened.push(
            0,
            memo_ack(reference("run-1", 2, 1, 1), Some(b"{\"value\":1}")),
        );

        let ack = joined(asking).await.expect("acknowledged");
        assert_eq!(ack.reference, reference("run-1", 2, 1, 1));
        assert_eq!(ack.existing.as_deref(), Some(&b"{\"value\":1}"[..]));

        // The same key on a fresh run: nothing recorded yet.
        let asking = tokio::spawn({
            let stream = stream.clone();
            async move { stream.send_memo("run-2".to_string(), 1, "now", None).await }
        });
        opened.requests(0, 3).await;
        opened.push(0, memo_ack(reference("run-2", 1, 1, 1), None));
        assert!(
            joined(asking)
                .await
                .expect("acknowledged")
                .existing
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unacknowledged_request_gives_up_after_the_ack_timeout() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        // The engine never answers, and the clock is paused, so the whole
        // minute costs nothing.
        let failed = stream
            .send_wait_for("run-1".to_string(), 1, conditions(), None)
            .await
            .expect_err("the request was lost on the stream");
        let Error::Grpc(status) = &failed else {
            panic!("{failed:?}")
        };
        assert_eq!(status.code(), Code::DeadlineExceeded);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fatal_status_fails_every_wait_and_ends_the_loop() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        let waiting = tokio::spawn({
            let stream = stream.clone();
            async move { stream.wait_for_entry(reference("run-1", 1, 1, 1)).await }
        });
        opened.requests(0, 2).await;

        opened.end(0, Some(Status::unauthenticated("revoked")));

        let failed = joined(waiting).await.expect_err("a fatal stream error");
        let Error::Grpc(status) = &failed else {
            panic!("{failed:?}")
        };
        assert_eq!(status.code(), Code::Unauthenticated);
        // And nothing reopens: the loop is over.
        let refused = stream
            .wait_for_entry(reference("run-1", 1, 1, 2))
            .await
            .expect_err("the stream has ended");
        assert!(matches!(refused, Error::Grpc(_)), "{refused:?}");
        assert_eq!(opened.calls(), 1);
    }

    /// The two requests that have no ack of their own go out as they are:
    /// nothing waits for an answer to either.
    #[tokio::test(start_paused = true)]
    async fn complete_memo_and_evict_are_sent_and_not_waited_for() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        stream.send_complete_memo(reference("run-1", 1, 1, 1), "now", b"{\"at\":1}".to_vec());
        stream.send_evict("run-1", 1, Some("shutting down".to_string()));

        let sent = opened.requests(0, 3).await;
        let Some(durable_task_request::Message::CompleteMemo(completed)) = &sent[1].message else {
            panic!("{:?}", sent[1].message)
        };
        assert_eq!(completed.r#ref, Some(reference("run-1", 1, 1, 1)));
        assert_eq!(completed.memo_key, b"now".to_vec());
        assert_eq!(completed.payload, b"{\"at\":1}".to_vec());
        let Some(durable_task_request::Message::EvictInvocation(evict)) = &sent[2].message else {
            panic!("{:?}", sent[2].message)
        };
        assert_eq!(evict.durable_task_external_id, "run-1");
        assert_eq!(evict.invocation_count, 1);
        assert_eq!(evict.reason.as_deref(), Some("shutting down"));
    }

    /// What a reconnect does to the queue, without a loop in the way: the
    /// requests waiting for an ack are failed *and dropped* — sending one again
    /// would make a second log entry — while the ones with no ack of their own
    /// stay queued for the next connection.
    #[test]
    fn a_reconnect_drops_the_unanswered_requests_and_keeps_the_rest() {
        let shared = Shared::new(WORKER.to_string());
        let (answer, mut answered) = oneshot::channel();
        {
            let mut state = shared.lock();
            state.acks.insert(("run-1".to_string(), 1), answer);
            state
                .outgoing
                .push_back(request(durable_task_request::Message::WaitFor(
                    DurableTaskWaitForRequest {
                        invocation_count: 1,
                        durable_task_external_id: "run-1".to_string(),
                        wait_for_conditions: Some(conditions()),
                        label: None,
                    },
                )));
            state
                .outgoing
                .push_back(request(durable_task_request::Message::CompleteMemo(
                    DurableTaskCompleteMemoRequest {
                        r#ref: Some(reference("run-1", 1, 1, 1)),
                        payload: b"{}".to_vec(),
                        memo_key: b"now".to_vec(),
                    },
                )));
        }

        shared.fail_acks(Some(&Status::unavailable("gone")));

        let failed = answered
            .try_recv()
            .expect("the ack was answered")
            .expect_err("with the status the stream ended with");
        assert!(matches!(failed, Error::Grpc(_)), "{failed:?}");
        let state = shared.lock();
        assert!(state.acks.is_empty());
        assert_eq!(state.outgoing.len(), 1);
        assert!(matches!(
            state.outgoing[0].message,
            Some(durable_task_request::Message::CompleteMemo(_))
        ));
    }

    /// The worker giving up on an invocation itself: every wait at or below it
    /// ends, so the handler stops rather than waiting for a completion the
    /// engine will send to whoever took over.
    #[tokio::test(start_paused = true)]
    async fn cleanup_ends_the_waits_of_the_invocations_it_names() {
        let (stream, mut opened, _stop) = scripted();
        stream.start();
        opened.requests(0, 1).await;

        let ending = tokio::spawn({
            let stream = stream.clone();
            async move { stream.wait_for_entry(reference("run-1", 1, 1, 1)).await }
        });
        let untouched = tokio::spawn({
            let stream = stream.clone();
            async move { stream.wait_for_entry(reference("run-9", 1, 1, 1)).await }
        });
        until("both waits to be registered", || {
            lock(&stream.shared.state).waits.len() == 2
        })
        .await;

        stream.cleanup("run-1", 1, "the worker is shutting down");

        let failed = joined(ending).await.expect_err("that invocation is over");
        assert!(matches!(failed, Error::Grpc(_)), "{failed:?}");
        assert!(!untouched.is_finished(), "another run is not touched");
    }

    /// Against a real socket: the worker registers on the connection it opens,
    /// and on every one it opens after that.
    #[tokio::test]
    async fn the_engine_sees_a_register_on_every_connection() {
        let engine = MockEngine::start().await;
        let client = client_for(&engine);
        let stop = CancellationToken::new();
        let stream = DurableStream::with_backoff(
            WORKER.to_string(),
            connect(client.grpc_service(), client.config().gzip()),
            stop.clone(),
            |_| Duration::ZERO,
        );
        stream.start();

        engine.wait_for_calls("DurableTask", 1).await;
        engine.disconnect_durable_streams_with(Status::unavailable("gone"));
        engine.wait_for_calls("DurableTask", 2).await;
        engine
            .wait_until("two register_worker requests", |engine| {
                engine
                    .durable_requests()
                    .iter()
                    .filter(|request| is_register(request, WORKER))
                    .count()
                    >= 2
            })
            .await;

        stop.cancel();
    }

    /// Against a real socket: the outstanding waits are announced again every
    /// second, not once per connection. One announcement per connection was
    /// measured to deliver *nothing* on both supported engines — a completed
    /// entry then sat in the log for as long as the worker cared to wait.
    #[tokio::test(start_paused = true)]
    async fn the_outstanding_waits_are_announced_every_second() {
        let _clock = hatchet_testkit::pin_paused_clock();
        let engine = MockEngine::start().await;
        let client = client_for(&engine);
        let stop = CancellationToken::new();
        let stream = DurableStream::new(
            WORKER.to_string(),
            connect(client.grpc_service(), client.config().gzip()),
            stop.clone(),
        );
        stream.start();
        engine.wait_for_durable_streams(1).await;

        let waiting = tokio::spawn({
            let stream = stream.clone();
            async move { stream.wait_for_entry(reference("run-1", 1, 1, 1)).await }
        });

        // One for registering the wait, and then one per second.
        engine
            .wait_until("three worker_status requests", |engine| {
                engine
                    .durable_requests()
                    .iter()
                    .filter(|request| announced(request).is_some_and(|tasks| tasks == ["run-1"]))
                    .count()
                    >= 3
            })
            .await;

        assert!(!waiting.is_finished(), "and it is still waiting");
        waiting.abort();
        stop.cancel();
    }

    fn client_for(engine: &MockEngine) -> Client {
        Client::builder()
            .token(engine.token())
            .namespace("dev")
            .tls(TlsStrategy::None)
            .build()
            .expect("a client pointed at the mock engine")
    }
}
