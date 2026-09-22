//! The state every mock service shares: the call log, injected failures, the
//! action queue that feeds `ListenV2`, the disconnect signal, the open
//! run-event subscriptions, and the open durable-task streams.

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use hatchet_proto::root::{
    AssignedAction, SubscribeToWorkflowRunsRequest, WorkflowEvent, WorkflowRunEvent,
};
use hatchet_proto::v1::{
    DurableEventLogEntryRef, DurableTaskEventLogEntryCompletedResponse,
    DurableTaskEventMemoAckResponse, DurableTaskEventTriggerRunsAckResponse,
    DurableTaskEventWaitForAckResponse, DurableTaskEvictionAckResponse, DurableTaskRequest,
    DurableTaskResponse, DurableTaskResponseRegisterWorker, DurableTaskRunAckEntry,
    durable_task_request, durable_task_response,
};
use tokio::sync::futures::Notified;
use tokio::sync::{Notify, mpsc, watch};
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataMap;
use tonic::{Request, Status, Streaming};

use crate::Call;

/// How many actions the mock hands to tonic ahead of the client reading them.
///
/// One: the queue, not this buffer, is where a pushed action waits, so
/// [`MockEngine::disconnect_listeners`](crate::MockEngine::disconnect_listeners)
/// loses as little as possible. The channel holds one slot more, reserved for
/// the status a disconnect ends the stream with.
const LISTEN_BUFFER: usize = 1;

/// How many run events the mock holds for a subscriber that is not reading.
///
/// [`MockEngine::send_run_event`](crate::MockEngine::send_run_event) is not
/// async, so it cannot wait for room; a test that sends more than this to a
/// subscriber it never reads loses the rest. The channel holds one slot more,
/// reserved for the status a disconnect ends the subscription with.
const RUN_EVENT_BUFFER: usize = 32;

/// How many workflow events the mock holds for a subscriber that is not
/// reading.
///
/// Larger than [`RUN_EVENT_BUFFER`] because a stream test pushes chunks in
/// bursts — a hundred of them in the acceptance criteria — and
/// [`MockEngine::push_workflow_event`](crate::MockEngine::push_workflow_event)
/// is not async, so it cannot wait for room. The channel holds one slot more,
/// reserved for the status a disconnect ends the subscription with.
const WORKFLOW_EVENT_BUFFER: usize = 256;

/// How many durable responses the mock holds for a stream that is not reading.
///
/// Generous: a test can push a completion for every outstanding wait at once,
/// and [`State::push_durable_response`] is not async, so it cannot wait for
/// room. The channel holds one slot more, reserved for the status a disconnect
/// ends the stream with.
const DURABLE_RESPONSE_BUFFER: usize = 64;

/// The first node id the mock's default rules hand out for a
/// `(durable_task_external_id, invocation_count)` pair.
///
/// One, because that is what both supported engines were measured to hand out
/// for the first node-creating request of an invocation (Task 0 conclusion
/// (a)); the SDK itself never assigns node ids.
const FIRST_NODE_ID: i64 = 1;

/// The branch id the mock's default rules put on every ref.
///
/// One, for the same reason: every frame observed on both supported engines
/// carried `branch_id: 1`. Branching is `AdminService.BranchDurableTask`, which
/// this SDK does not call.
const DEFAULT_BRANCH_ID: i64 = 1;

/// A test's stand-in for the engine's durable rules.
///
/// Returning `None` means "say nothing", which is how a test makes the SDK
/// wait.
pub(crate) type DurableRule =
    Arc<dyn Fn(&DurableTaskRequest, &DurableReplies) -> Option<DurableTaskResponse> + Send + Sync>;

/// A disconnect generation and the status to end the current listeners with.
///
/// The generation only ever grows; a listener compares it against the one it
/// opened with, so it cannot miss or re-read a disconnect.
type DisconnectSignal = (u64, Option<Status>);

/// Everything the mock engine records and everything tests can script.
pub(crate) struct State {
    version: Mutex<String>,
    calls: Mutex<Vec<Call>>,
    /// Notified after every change a `wait_until` condition could observe.
    changed: Notify,
    failures: Mutex<HashMap<&'static str, VecDeque<Option<Status>>>>,
    ids: AtomicU64,
    actions: Mutex<VecDeque<AssignedAction>>,
    /// Notified once per queued action.
    actions_available: Notify,
    disconnect: watch::Sender<DisconnectSignal>,
    listeners: AtomicUsize,
    /// The `SubscribeToWorkflowRuns` streams open right now.
    run_subscribers: Subscribers<WorkflowRunEvent>,
    /// The `SubscribeToWorkflowEvents` streams open right now. Separate from
    /// the run subscriptions in every way: a test can disconnect one without
    /// touching the other.
    event_subscribers: Subscribers<WorkflowEvent>,
    /// How long a `SubscribeToWorkflowEvents` call holds back its response
    /// headers, with the subscription already registered.
    event_subscription_delay: Mutex<Duration>,
    /// How many ids the next `BulkTriggerWorkflow` answer is short of what was
    /// asked for, if a test scripted one. Taken out by that one call.
    short_bulk_trigger: Mutex<Option<usize>>,
    /// What a filter-only `CancelTasks`/`ReplayTasks` is answered with.
    matching_tasks: Mutex<Vec<String>>,
    /// What `GetRunDetails` answers, by external id.
    run_details: Mutex<HashMap<String, hatchet_proto::v1::GetRunDetailsResponse>>,
    /// The `DurableTask` streams open right now. Independent of the other two
    /// kinds in every way, and unlike them **bidirectional**: the worker keeps
    /// sending on the same call.
    durable_streams: Subscribers<DurableTaskResponse>,
    /// The node id the next default reply hands out, per
    /// `(durable_task_external_id, invocation_count)` — the mock plays the part
    /// of the engine, which is the only party that assigns node ids.
    durable_nodes: Mutex<HashMap<(String, i32), i64>>,
    /// The run ids the mock's `trigger_runs` ack hands out, oldest first.
    ///
    /// A test that cares which child is which fixes them with
    /// [`MockEngine::durable_trigger_run_ids`](crate::MockEngine::durable_trigger_run_ids);
    /// one that does not gets generated ids rather than empty strings, so it
    /// can still tell the entries apart.
    trigger_run_ids: Mutex<VecDeque<String>>,
    /// How many ids have been generated, so the generated ones differ.
    generated_run_ids: AtomicUsize,
    /// What `Dispatcher/RestoreEvictedTask` answers.
    restore_evicted: Mutex<bool>,
    /// What a test scripted in place of the default rules, if anything.
    durable_rule: Mutex<Option<DurableRule>>,
}

/// One open server-streaming subscription.
struct Subscriber<T> {
    events: mpsc::Sender<Result<T, Status>>,
    /// A slot reserved while the channel was still empty, so ending this
    /// subscription with a status never has to wait for room. A client can be
    /// subscribed without reading, and then nothing frees a slot: the status
    /// would be dropped — leaving the client with a clean end of stream — for
    /// exactly the subscribers a test is most likely to script a failure for.
    ending: Option<mpsc::OwnedPermit<Result<T, Status>>>,
}

/// Every open subscription of one kind, by subscription number, so a departing
/// subscriber removes its own entry and never one that opened after it.
///
/// Shared by the two server streams the mock serves — run results and workflow
/// events — because the awkward parts (the reserved slot above, and never
/// blocking a test that pushes to a subscriber which is not reading) are the
/// same for both and must not drift apart.
struct Subscribers<T> {
    open: Mutex<HashMap<u64, Subscriber<T>>>,
    next: AtomicU64,
}

impl<T> Default for Subscribers<T> {
    fn default() -> Self {
        Self {
            open: Mutex::new(HashMap::new()),
            next: AtomicU64::new(0),
        }
    }
}

impl<T: Clone> Subscribers<T> {
    /// Registers one subscription and hands back its number and the stream to
    /// answer with.
    fn open(&self, buffer: usize) -> (u64, ReceiverStream<Result<T, Status>>) {
        // One slot more than the buffer: the extra one is reserved below for
        // the status a disconnect ends this subscription with.
        let (tx, rx) = mpsc::channel(buffer + 1);
        // Reserved while the channel is still empty, so it cannot fail —
        // asserted rather than shrugged off, because a `None` here would
        // silently turn a scripted fatal status into a clean end of stream.
        let ending = Some(
            tx.clone()
                .try_reserve_owned()
                .expect("a fresh channel has room for the terminal status"),
        );
        let id = self.next.fetch_add(1, Ordering::SeqCst);
        lock(&self.open).insert(id, Subscriber { events: tx, ending });
        (id, ReceiverStream::new(rx))
    }

    /// Sends `event` to every subscription open right now.
    fn send(&self, event: &T) {
        let senders: Vec<_> = lock(&self.open)
            .values()
            .map(|subscriber| subscriber.events.clone())
            .collect();
        for sender in senders {
            // Never waits: a subscriber that is not reading loses the event
            // rather than blocking the test that sent it.
            let _ = sender.try_send(Ok(event.clone()));
        }
    }

    /// Ends every subscription open right now, with `status` if given and with
    /// end-of-stream otherwise.
    fn disconnect(&self, status: Option<Status>) {
        // Taken out of the lock before anything is sent or dropped, so nothing
        // this wakes can run while the map is locked.
        let subscribers = std::mem::take(&mut *lock(&self.open));
        for subscriber in subscribers.into_values() {
            if let (Some(status), Some(ending)) = (status.clone(), subscriber.ending) {
                // Into the slot reserved when the subscription opened, so the
                // status arrives behind whatever is already buffered however
                // full that buffer is — and never goes missing.
                drop(ending.send(Err(status)));
            }
        }
    }

    fn count(&self) -> usize {
        lock(&self.open).len()
    }

    /// The channel one open subscription is fed through, for an answer meant
    /// for that subscription alone.
    ///
    /// The bidirectional `DurableTask` stream needs this and the server streams
    /// do not: an ack belongs to the worker that asked for it, and a broadcast
    /// would hand one worker's `wait_for_ack` to another.
    fn sender(&self, id: u64) -> Option<mpsc::Sender<Result<T, Status>>> {
        lock(&self.open)
            .get(&id)
            .map(|subscriber| subscriber.events.clone())
    }

    /// Forgets subscription `id`, which has ended.
    fn remove(&self, id: u64) {
        let subscriber = lock(&self.open).remove(&id);
        drop(subscriber);
    }
}

impl State {
    /// Creates the state of a fresh engine reporting `version`.
    pub(crate) fn new(version: impl Into<String>) -> Self {
        Self {
            version: Mutex::new(version.into()),
            calls: Mutex::new(Vec::new()),
            changed: Notify::new(),
            failures: Mutex::new(HashMap::new()),
            ids: AtomicU64::new(0),
            actions: Mutex::new(VecDeque::new()),
            actions_available: Notify::new(),
            disconnect: watch::Sender::new((0, None)),
            listeners: AtomicUsize::new(0),
            run_subscribers: Subscribers::default(),
            event_subscribers: Subscribers::default(),
            event_subscription_delay: Mutex::new(Duration::ZERO),
            short_bulk_trigger: Mutex::new(None),
            matching_tasks: Mutex::new(Vec::new()),
            run_details: Mutex::new(HashMap::new()),
            durable_streams: Subscribers::default(),
            durable_nodes: Mutex::new(HashMap::new()),
            trigger_run_ids: Mutex::new(VecDeque::new()),
            generated_run_ids: AtomicUsize::new(0),
            // What both supported engines answered for every id it was asked
            // about, existing or not (P7 Task 0 probe D).
            restore_evicted: Mutex::new(true),
            durable_rule: Mutex::new(None),
        }
    }

    /// Records `request` as a call to `rpc`, then fails it if a failure was
    /// injected for `rpc`.
    ///
    /// Every unary RPC of every mock service goes through here.
    pub(crate) fn enter<T: Clone + Send + Sync + 'static>(
        &self,
        rpc: &'static str,
        request: &Request<T>,
    ) -> Result<(), Status> {
        self.record(
            rpc,
            request.metadata().clone(),
            Arc::new(request.get_ref().clone()),
        );
        self.take_failure(rpc)
    }

    /// [`State::enter`] for a client-streaming RPC, whose request body cannot
    /// be cloned: records the metadata of the opening call only.
    pub(crate) fn enter_stream(
        &self,
        rpc: &'static str,
        metadata: &MetadataMap,
    ) -> Result<(), Status> {
        self.record(rpc, metadata.clone(), Arc::new(()));
        self.take_failure(rpc)
    }

    /// Records one message that arrived on a client-streaming RPC opened with
    /// [`State::enter_stream`], so it shows up in
    /// [`MockEngine::requests`](crate::MockEngine::requests).
    pub(crate) fn record_message<T: Clone + Send + Sync + 'static>(
        &self,
        rpc: &'static str,
        message: T,
    ) {
        self.record(rpc, MetadataMap::new(), Arc::new(message));
    }

    fn record(
        &self,
        rpc: &'static str,
        metadata: MetadataMap,
        message: Arc<dyn Any + Send + Sync>,
    ) {
        lock(&self.calls).push(Call {
            rpc,
            metadata,
            message,
        });
        self.changed.notify_waiters();
    }

    /// The calls recorded so far, in arrival order.
    pub(crate) fn calls(&self) -> Vec<Call> {
        lock(&self.calls).clone()
    }

    /// `"<prefix>-<n>"`, where `n` counts every id the engine has ever handed
    /// out, so ids of different kinds never collide.
    pub(crate) fn next_id(&self, prefix: &str) -> String {
        format!("{prefix}-{}", self.ids.fetch_add(1, Ordering::Relaxed) + 1)
    }

    /// The version `GetVersion` reports.
    pub(crate) fn version(&self) -> String {
        lock(&self.version).clone()
    }

    pub(crate) fn set_version(&self, version: String) {
        *lock(&self.version) = version;
        self.changed.notify_waiters();
    }

    /// Queues one failure for the next call to `rpc`.
    pub(crate) fn fail_next(&self, rpc: &'static str, status: Status) {
        self.fail_after(rpc, 0, status);
    }

    /// Lets the next `skip` calls to `rpc` through, then fails the one after
    /// that with `status`.
    ///
    /// Queued failures (and pass-throughs) for the same RPC apply in the
    /// order they were queued, so several calls to `fail_after`/`fail_next`
    /// for one RPC script a sequence of outcomes across as many calls.
    pub(crate) fn fail_after(&self, rpc: &'static str, skip: usize, status: Status) {
        let mut failures = lock(&self.failures);
        let queue = failures.entry(rpc).or_default();
        queue.extend(std::iter::repeat_n(None, skip));
        queue.push_back(Some(status));
        drop(failures);
        self.changed.notify_waiters();
    }

    fn take_failure(&self, rpc: &'static str) -> Result<(), Status> {
        match lock(&self.failures)
            .get_mut(rpc)
            .and_then(VecDeque::pop_front)
        {
            // Queued as a pass-through by `fail_after`'s `skip`: this one
            // call goes through, but the entry is still consumed so the
            // queued failure behind it applies to a later call, not this one.
            Some(None) | None => Ok(()),
            Some(Some(status)) => Err(status),
        }
    }

    /// Makes the next `BulkTriggerWorkflow` answer `missing` ids short.
    pub(crate) fn short_change_next_bulk_trigger(&self, missing: usize) {
        *lock(&self.short_bulk_trigger) = Some(missing);
        self.changed.notify_waiters();
    }

    /// How many ids this `BulkTriggerWorkflow` call is to leave out — zero
    /// unless a test scripted it, and scripted only for one call.
    pub(crate) fn take_short_bulk_trigger(&self) -> usize {
        lock(&self.short_bulk_trigger).take().unwrap_or(0)
    }

    pub(crate) fn set_matching_tasks(&self, ids: Vec<String>) {
        *lock(&self.matching_tasks) = ids;
        self.changed.notify_waiters();
    }

    /// The ids a cancel or replay is answered with: the ones asked for, or —
    /// when the request named none, so it was a filter — whatever the test
    /// said the filter matches.
    pub(crate) fn answer_for(&self, asked: Vec<String>) -> Vec<String> {
        if asked.is_empty() {
            lock(&self.matching_tasks).clone()
        } else {
            asked
        }
    }

    pub(crate) fn set_run_details(
        &self,
        external_id: String,
        details: hatchet_proto::v1::GetRunDetailsResponse,
    ) {
        lock(&self.run_details).insert(external_id, details);
        self.changed.notify_waiters();
    }

    pub(crate) fn run_details(
        &self,
        external_id: &str,
    ) -> Option<hatchet_proto::v1::GetRunDetailsResponse> {
        lock(&self.run_details).get(external_id).cloned()
    }

    /// Queues an action for whichever listener asks for one next.
    pub(crate) fn push_action(&self, action: AssignedAction) {
        lock(&self.actions).push_back(action);
        self.actions_available.notify_one();
        self.changed.notify_waiters();
    }

    /// Returns an action taken from the queue but never delivered.
    fn unpop_action(&self, action: AssignedAction) {
        lock(&self.actions).push_front(action);
        self.actions_available.notify_one();
        self.changed.notify_waiters();
    }

    fn pop_action(&self) -> Option<AssignedAction> {
        lock(&self.actions).pop_front()
    }

    /// Ends every `ListenV2` stream open right now, with `status` if given and
    /// with end-of-stream otherwise.
    pub(crate) fn disconnect_listeners(&self, status: Option<Status>) {
        self.disconnect.send_modify(|signal| {
            signal.0 += 1;
            signal.1 = status;
        });
        self.changed.notify_waiters();
    }

    /// How many `ListenV2` streams are open right now.
    pub(crate) fn listener_count(&self) -> usize {
        self.listeners.load(Ordering::SeqCst)
    }

    /// A future that resolves the next time anything a test can observe
    /// changes. Enable it *before* checking the condition it waits on.
    pub(crate) fn changed(&self) -> Notified<'_> {
        self.changed.notified()
    }

    /// Opens a `ListenV2` stream: spawns the task that feeds it from the
    /// action queue and returns the receiving half.
    pub(crate) fn open_listener(
        self: &Arc<Self>,
    ) -> mpsc::Receiver<Result<AssignedAction, Status>> {
        // One slot more than the buffer: the extra one is reserved below for
        // the status a disconnect ends this stream with.
        let (tx, rx) = mpsc::channel(LISTEN_BUFFER + 1);
        // Subscribing here, before the task starts, pins the generation to the
        // moment the client asked: an earlier disconnect cannot end this
        // stream, and a later one cannot be missed.
        let disconnect = self.disconnect.subscribe();
        let opened_at = disconnect.borrow().0;
        let state = Arc::clone(self);
        tokio::spawn(state.forward_actions(tx, disconnect, opened_at));
        rx
    }

    /// Feeds one `ListenV2` stream until it is disconnected or goes away.
    async fn forward_actions(
        self: Arc<Self>,
        tx: mpsc::Sender<Result<AssignedAction, Status>>,
        mut disconnect: watch::Receiver<DisconnectSignal>,
        opened_at: u64,
    ) {
        let _open = ListenerGuard::new(Arc::clone(&self));
        // Reserved while the channel is still empty, so ending this stream
        // never has to wait for room. A client can be connected without
        // reading, and then nothing would ever free a slot: the disconnect
        // would hang, and with it this task and the listener count.
        let ending = tx.reserve().await.ok();

        loop {
            // A disconnect outranks anything queued: an action taken out now
            // would be sent to a stream that is already ending, and lost.
            if let Some(status) = self.disconnect_since(opened_at) {
                if let (Some(status), Some(ending)) = (status, ending) {
                    ending.send(Err(status));
                }
                return;
            }
            // The client dropped the stream: leave without taking an action,
            // so the next listener still gets it.
            if tx.is_closed() {
                return;
            }

            // Register interest before looking at the queue, so a push that
            // lands in between still wakes the wait below.
            let available = self.actions_available.notified();
            tokio::pin!(available);
            available.as_mut().enable();

            if let Some(action) = self.pop_action() {
                tokio::select! {
                    biased;
                    _ = disconnect.changed() => self.unpop_action(action),
                    result = tx.send(Ok(action.clone())) => {
                        if result.is_err() {
                            self.unpop_action(action);
                            return;
                        }
                    }
                }
                continue;
            }

            tokio::select! {
                biased;
                _ = disconnect.changed() => {}
                () = tx.closed() => return,
                () = &mut available => {}
            }
        }
    }

    /// The status to end a listener opened at generation `opened_at` with, or
    /// `None` if it has not been disconnected.
    fn disconnect_since(&self, opened_at: u64) -> Option<Option<Status>> {
        let signal = self.disconnect.borrow();
        (signal.0 != opened_at).then(|| signal.1.clone())
    }

    /// Opens a `SubscribeToWorkflowRuns` subscription: registers it, spawns
    /// the task that records the ids the client asks about, and returns the
    /// stream of run events to answer with.
    pub(crate) fn open_run_subscription(
        self: &Arc<Self>,
        requests: Streaming<SubscribeToWorkflowRunsRequest>,
    ) -> SubscriberStream<WorkflowRunEvent> {
        // Registered before the recording task is spawned: on a multi-thread
        // runtime that task can record a request the moment it starts, and a
        // test woken by that record would otherwise look at the subscriber
        // count before this subscription was in the map.
        let stream = self.open_run_subscriber();
        tokio::spawn(Arc::clone(self).record_run_requests(requests));
        stream
    }

    /// [`State::open_run_subscription`] without the client's request stream,
    /// which only the recording half needs — so the delivery half can be
    /// tested without a socket.
    pub(crate) fn open_run_subscriber(self: &Arc<Self>) -> SubscriberStream<WorkflowRunEvent> {
        let (id, events) = self.run_subscribers.open(RUN_EVENT_BUFFER);
        self.changed.notify_waiters();
        SubscriberStream {
            _subscribed: SubscriberGuard {
                state: Arc::clone(self),
                id,
                remove: State::remove_run_subscriber,
            },
            events,
        }
    }

    /// Opens a `SubscribeToWorkflowEvents` subscription and returns the stream
    /// of workflow events to answer with.
    pub(crate) fn open_event_subscriber(self: &Arc<Self>) -> SubscriberStream<WorkflowEvent> {
        let (id, events) = self.event_subscribers.open(WORKFLOW_EVENT_BUFFER);
        self.changed.notify_waiters();
        SubscriberStream {
            _subscribed: SubscriberGuard {
                state: Arc::clone(self),
                id,
                remove: State::remove_event_subscriber,
            },
            events,
        }
    }

    /// Records every request one subscriber sends, until it half-closes the
    /// request stream or goes away.
    ///
    /// The subscription itself outlives this: a client that has said all it
    /// wants to say still waits for run events.
    async fn record_run_requests(
        self: Arc<Self>,
        mut requests: Streaming<SubscribeToWorkflowRunsRequest>,
    ) {
        while let Ok(Some(request)) = requests.message().await {
            self.record_message("SubscribeToWorkflowRuns", request);
        }
    }

    /// Sends `event` to every run subscription open right now.
    pub(crate) fn send_run_event(&self, event: WorkflowRunEvent) {
        self.run_subscribers.send(&event);
        self.changed.notify_waiters();
    }

    /// Sends `event` to every workflow-event subscription open right now.
    pub(crate) fn push_workflow_event(&self, event: WorkflowEvent) {
        self.event_subscribers.send(&event);
        self.changed.notify_waiters();
    }

    /// Ends every run subscription open right now, with `status` if given and
    /// with end-of-stream otherwise.
    pub(crate) fn disconnect_run_subscribers(&self, status: Option<Status>) {
        self.run_subscribers.disconnect(status);
        self.changed.notify_waiters();
    }

    /// Ends every workflow-event subscription open right now, with `status` if
    /// given and with end-of-stream otherwise.
    pub(crate) fn disconnect_event_subscribers(&self, status: Option<Status>) {
        self.event_subscribers.disconnect(status);
        self.changed.notify_waiters();
    }

    /// Sets how long a later `SubscribeToWorkflowEvents` call waits before it
    /// answers.
    pub(crate) fn set_event_subscription_delay(&self, delay: Duration) {
        *lock(&self.event_subscription_delay) = delay;
    }

    /// How long this `SubscribeToWorkflowEvents` call should wait before it
    /// answers.
    pub(crate) fn event_subscription_delay(&self) -> Duration {
        *lock(&self.event_subscription_delay)
    }

    /// How many run subscriptions are open right now.
    pub(crate) fn run_subscriber_count(&self) -> usize {
        self.run_subscribers.count()
    }

    /// How many workflow-event subscriptions are open right now.
    pub(crate) fn event_subscriber_count(&self) -> usize {
        self.event_subscribers.count()
    }

    fn remove_run_subscriber(&self, id: u64) {
        self.run_subscribers.remove(id);
        self.changed.notify_waiters();
    }

    fn remove_event_subscriber(&self, id: u64) {
        self.event_subscribers.remove(id);
        self.changed.notify_waiters();
    }

    /// Opens one `DurableTask` stream: registers it, starts recording the
    /// requests that arrive on it, and answers each one.
    pub(crate) fn open_durable_stream(
        self: &Arc<Self>,
        requests: Streaming<DurableTaskRequest>,
    ) -> SubscriberStream<DurableTaskResponse> {
        // Registered before the serving task is spawned, for the same reason as
        // `open_run_subscription`.
        let (id, stream) = self.open_durable_subscriber();
        tokio::spawn(Arc::clone(self).serve_durable_stream(id, requests));
        stream
    }

    /// [`State::open_durable_stream`] without the client's half, so the
    /// delivery side can be tested without a socket.
    pub(crate) fn open_durable_subscriber(
        self: &Arc<Self>,
    ) -> (u64, SubscriberStream<DurableTaskResponse>) {
        let (id, events) = self.durable_streams.open(DURABLE_RESPONSE_BUFFER);
        self.changed.notify_waiters();
        (
            id,
            SubscriberStream {
                _subscribed: SubscriberGuard {
                    state: Arc::clone(self),
                    id,
                    remove: State::remove_durable_stream,
                },
                events,
            },
        )
    }

    /// Records every request one durable stream sends and answers it, until the
    /// client half-closes or goes away.
    async fn serve_durable_stream(
        self: Arc<Self>,
        id: u64,
        mut requests: Streaming<DurableTaskRequest>,
    ) {
        let replies = DurableReplies {
            state: Arc::clone(&self),
        };
        while let Ok(Some(request)) = requests.message().await {
            self.record_message("DurableTask", request.clone());
            let scripted = lock(&self.durable_rule).clone();
            let answer = match scripted {
                Some(rule) => rule(&request, &replies),
                None => replies.default_reply(&request),
            };
            // The follow-up goes out behind the answer, in that order, because
            // that is the order the real engine was measured in: the ack names
            // the node, and only then is the node completed.
            let follow_up = answer
                .as_ref()
                .and_then(|answer| DurableReplies::follow_up(&request, answer));
            for response in answer.into_iter().chain(follow_up) {
                let Some(sender) = self.durable_streams.sender(id) else {
                    break;
                };
                // Never waits: a worker that is not reading loses the answer
                // rather than blocking the mock's request loop.
                let _ = sender.try_send(Ok(response));
            }
            self.changed.notify_waiters();
        }
    }

    /// Sends `response` to every durable stream open right now.
    pub(crate) fn push_durable_response(&self, response: DurableTaskResponse) {
        self.durable_streams.send(&response);
        self.changed.notify_waiters();
    }

    /// Fixes the run ids the `trigger_runs` ack hands out, oldest first.
    pub(crate) fn set_trigger_run_ids(&self, ids: Vec<String>) {
        *lock(&self.trigger_run_ids) = ids.into();
        self.changed.notify_waiters();
    }

    /// The next `workflow_run_external_id` for a `trigger_runs` ack: the oldest
    /// one a test fixed, or a generated one.
    ///
    /// Never empty. The real v0.80.0 engine *does* answer with empty ids (P7
    /// Task 0 probe E), but that is what
    /// [`MockEngine::set_version`](crate::MockEngine::set_version) plus the
    /// SDK's own gate is for; a mock that handed out empty ids by default would
    /// make every other test unable to tell two children apart.
    fn next_run_id(&self) -> String {
        lock(&self.trigger_run_ids).pop_front().unwrap_or_else(|| {
            let nth = self.generated_run_ids.fetch_add(1, Ordering::SeqCst);
            format!("mock-child-run-{nth}")
        })
    }

    /// Fixes what `Dispatcher/RestoreEvictedTask` answers.
    pub(crate) fn set_restore_evicted(&self, requeued: bool) {
        *lock(&self.restore_evicted) = requeued;
        self.changed.notify_waiters();
    }

    /// What `Dispatcher/RestoreEvictedTask` answers right now.
    pub(crate) fn restore_evicted(&self) -> bool {
        *lock(&self.restore_evicted)
    }

    pub(crate) fn set_durable_rule(&self, rule: DurableRule) {
        *lock(&self.durable_rule) = Some(rule);
        self.changed.notify_waiters();
    }

    /// Ends every durable stream open right now, with `status` if given and
    /// with end-of-stream otherwise.
    pub(crate) fn disconnect_durable_streams(&self, status: Option<Status>) {
        self.durable_streams.disconnect(status);
        self.changed.notify_waiters();
    }

    /// How many `DurableTask` streams are open right now.
    pub(crate) fn durable_stream_count(&self) -> usize {
        self.durable_streams.count()
    }

    fn remove_durable_stream(&self, id: u64) {
        self.durable_streams.remove(id);
        self.changed.notify_waiters();
    }
}

/// What the mock would answer on its own, handed to a scripted rule so it can
/// fall back to the default for the requests it does not care about.
///
/// The node ids come from here because **the engine is the only party that
/// assigns them** (`api-contracts/v1/dispatcher.proto:99-141` has no node field
/// on any request); a test that wants to prove the SDK does not invent them
/// scripts a rule that hands out surprising ones.
pub struct DurableReplies {
    pub(crate) state: Arc<State>,
}

impl fmt::Debug for DurableReplies {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableReplies").finish_non_exhaustive()
    }
}

impl DurableReplies {
    /// The next log entry ref for `(task_id, invocation_count)`.
    ///
    /// Node ids count from one and go up by one per node-creating request, per
    /// invocation, and the branch id is always one — what both supported
    /// engines were measured doing.
    #[must_use]
    pub fn next_ref(&self, task_id: &str, invocation_count: i32) -> DurableEventLogEntryRef {
        let mut nodes = lock(&self.state.durable_nodes);
        let next = nodes
            .entry((task_id.to_string(), invocation_count))
            .or_insert(FIRST_NODE_ID);
        let node_id = *next;
        *next += 1;
        DurableEventLogEntryRef {
            durable_task_external_id: task_id.to_string(),
            invocation_count,
            branch_id: DEFAULT_BRANCH_ID,
            node_id,
        }
    }

    /// What the mock answers when no rule is scripted.
    ///
    /// `register_worker` is echoed, `wait_for` and `memo` are acked with a
    /// fresh ref, `trigger_runs` gets one run entry per trigger,
    /// `evict_invocation` gets its `eviction_ack`, and the rest —
    /// `worker_status` and `complete_memo` — are not answered at all, so a test
    /// that expects an answer to one hangs visibly rather than passing on a
    /// made-up reply. Completions are a test's to push, save the one a `memo`
    /// carrying a payload is completed with straight away.
    #[must_use]
    pub fn default_reply(&self, request: &DurableTaskRequest) -> Option<DurableTaskResponse> {
        let message = match request.message.as_ref()? {
            durable_task_request::Message::RegisterWorker(register) => {
                durable_task_response::Message::RegisterWorker(DurableTaskResponseRegisterWorker {
                    worker_id: register.worker_id.clone(),
                })
            }
            durable_task_request::Message::WaitFor(wait) => {
                durable_task_response::Message::WaitForAck(DurableTaskEventWaitForAckResponse {
                    r#ref: Some(
                        self.next_ref(&wait.durable_task_external_id, wait.invocation_count),
                    ),
                })
            }
            durable_task_request::Message::Memo(memo) => {
                durable_task_response::Message::MemoAck(DurableTaskEventMemoAckResponse {
                    r#ref: Some(
                        self.next_ref(&memo.durable_task_external_id, memo.invocation_count),
                    ),
                    memo_already_existed: false,
                    memo_result_payload: memo.payload.clone(),
                })
            }
            durable_task_request::Message::TriggerRuns(trigger) => {
                // One log node per trigger, in the order they were sent — what
                // the engine was measured doing (P7 Task 0 conclusion (a): a
                // request carrying three triggers consumed nodes 2, 3 and 4 and
                // answered with three entries in input order). `run_entries` is
                // what the SDK pairs its handles with, so the order is part of
                // the contract.
                durable_task_response::Message::TriggerRunsAck(
                    DurableTaskEventTriggerRunsAckResponse {
                        durable_task_external_id: trigger.durable_task_external_id.clone(),
                        invocation_count: trigger.invocation_count,
                        run_entries: trigger
                            .trigger_opts
                            .iter()
                            .map(|_| {
                                let reference = self.next_ref(
                                    &trigger.durable_task_external_id,
                                    trigger.invocation_count,
                                );
                                DurableTaskRunAckEntry {
                                    node_id: reference.node_id,
                                    branch_id: reference.branch_id,
                                    workflow_run_external_id: self.state.next_run_id(),
                                }
                            })
                            .collect(),
                    },
                )
            }
            durable_task_request::Message::EvictInvocation(evict) => {
                durable_task_response::Message::EvictionAck(DurableTaskEvictionAckResponse {
                    invocation_count: evict.invocation_count,
                    durable_task_external_id: evict.durable_task_external_id.clone(),
                })
            }
            _ => return None,
        };
        Some(DurableTaskResponse {
            message: Some(message),
        })
    }

    /// The extra frame the engine sends on its own right after `answer`, if
    /// any.
    ///
    /// There is exactly one: a `memo` that carried a payload has nothing left
    /// to wait for, so the engine completes the node it just created straight
    /// away (Task 0 probe B). A lookup memo — one with no payload — gets **no**
    /// completion, before or after `complete_memo`, which is why the SDK keeps
    /// unclaimed completions in a short-lived buffer rather than registering a
    /// waiter for every memo.
    fn follow_up(
        request: &DurableTaskRequest,
        answer: &DurableTaskResponse,
    ) -> Option<DurableTaskResponse> {
        let (
            durable_task_request::Message::Memo(memo),
            durable_task_response::Message::MemoAck(ack),
        ) = (request.message.as_ref()?, answer.message.as_ref()?)
        else {
            return None;
        };
        let payload = memo.payload.clone()?;
        Some(DurableTaskResponse {
            message: Some(durable_task_response::Message::EntryCompleted(
                DurableTaskEventLogEntryCompletedResponse {
                    r#ref: ack.r#ref.clone(),
                    payload,
                    is_failure: false,
                    error_message: None,
                },
            )),
        })
    }
}

/// The events one server-streaming subscription is answered with.
///
/// tonic drops this stream when the RPC ends — including when the client goes
/// away — and the subscription is forgotten with it, so the subscriber counts
/// follow the clients that are really there.
pub(crate) struct SubscriberStream<T> {
    // Declared before `events`: fields drop in declaration order, and the
    // guard's unregister must run before the receiver is dropped, so a
    // departing subscriber is never observed as still registered in the
    // moment between the two.
    _subscribed: SubscriberGuard,
    events: ReceiverStream<Result<T, Status>>,
}

impl<T> Stream for SubscriberStream<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.events).poll_next(cx)
    }
}

/// Keeps one subscription registered for as long as its stream lives.
///
/// `remove` is what tells the two kinds apart; everything else about them is
/// the same.
struct SubscriberGuard {
    state: Arc<State>,
    id: u64,
    remove: fn(&State, u64),
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        (self.remove)(&self.state, self.id);
    }
}

/// Counts one open `ListenV2` stream for as long as it is alive.
struct ListenerGuard(Arc<State>);

impl ListenerGuard {
    fn new(state: Arc<State>) -> Self {
        state.listeners.fetch_add(1, Ordering::SeqCst);
        state.changed.notify_waiters();
        Self(state)
    }
}

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        self.0.listeners.fetch_sub(1, Ordering::SeqCst);
        self.0.changed.notify_waiters();
    }
}

/// Locks `mutex`, ignoring poisoning: a panicking test should fail on its own
/// assertion, not on every later lock.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use hatchet_proto::v1::{
        DurableTaskEvictInvocationRequest, DurableTaskMemoRequest,
        DurableTaskRequestRegisterWorker, DurableTaskTriggerRunsRequest, DurableTaskWaitForRequest,
        DurableTaskWorkerStatusRequest, TriggerWorkflowRequest,
    };
    use tonic::Code;

    use super::*;

    fn action(id: &str) -> AssignedAction {
        AssignedAction {
            task_run_external_id: id.to_string(),
            ..Default::default()
        }
    }

    /// How many actions are waiting for a listener.
    fn queued(state: &State) -> usize {
        lock(&state.actions).len()
    }

    /// Waits for `condition` by handing the runtime back to the tasks that
    /// could make it true. The conditions below are ones the engine does not
    /// notify on, so this yields rather than waiting to be told.
    ///
    /// The budget is real time and no tokio timer is involved, so a paused
    /// clock — which would otherwise jump straight to the deadline the moment
    /// the runtime idles — cannot cut the wait short.
    ///
    /// # Panics
    ///
    /// If `condition` does not hold within five seconds of real time.
    async fn until(what: &str, condition: impl Fn() -> bool) {
        let started = Instant::now();
        while !condition() {
            assert!(
                started.elapsed() < crate::WAIT_TIMEOUT,
                "timed out waiting for {what}"
            );
            tokio::task::yield_now().await;
        }
    }

    /// A client can be connected without reading, and then nothing frees a
    /// slot in its stream's buffer. Waiting for one would leave the stream —
    /// and the listener count with it — hanging for as long as that client
    /// stayed away.
    #[tokio::test]
    async fn a_stream_whose_buffer_is_full_is_still_disconnected() {
        let state = Arc::new(State::new("v0.107.0"));
        state.push_action(AssignedAction::default());
        state.push_action(AssignedAction::default());
        let mut stream = state.open_listener();
        until("the stream's buffer to fill up", || {
            stream.len() == LISTEN_BUFFER
        })
        .await;

        state.disconnect_listeners(Some(Status::unauthenticated("token revoked")));

        until("the listener to end", || state.listener_count() == 0).await;
        // What was already buffered arrives first, and the status after it.
        assert!(stream.recv().await.expect("the buffered action").is_ok());
        let status = stream
            .recv()
            .await
            .expect("the disconnect status")
            .expect_err("a disconnect with a status is an error");
        assert_eq!(status.code(), Code::Unauthenticated);
        assert!(stream.recv().await.is_none(), "and then the stream ends");
    }

    /// A subscriber that has stopped reading fills its buffer, and
    /// [`State::send_run_event`] then drops what does not fit. The status a
    /// disconnect ends it with is not allowed to be one of those: a test that
    /// scripts a fatal stream error would otherwise see a clean end of stream
    /// instead, which the SDK treats quite differently.
    #[tokio::test]
    async fn a_full_run_subscriber_still_gets_the_status_it_is_disconnected_with() {
        use tokio_stream::StreamExt;

        let state = Arc::new(State::new("v0.107.0"));
        let mut events = state.open_run_subscriber();
        for n in 0..RUN_EVENT_BUFFER + 5 {
            state.send_run_event(WorkflowRunEvent {
                workflow_run_id: format!("run-{n}"),
                ..Default::default()
            });
        }

        state.disconnect_run_subscribers(Some(Status::unauthenticated("token revoked")));

        let mut delivered = 0;
        loop {
            match events.next().await {
                Some(Ok(_)) => delivered += 1,
                Some(Err(status)) => {
                    assert_eq!(status.code(), Code::Unauthenticated);
                    break;
                }
                None => panic!("the stream ended without the disconnect status"),
            }
        }
        assert_eq!(
            delivered, RUN_EVENT_BUFFER,
            "the buffer was full when the disconnect arrived"
        );
        assert!(events.next().await.is_none(), "and then the stream ends");
    }

    /// The two kinds of subscription are separate: pushing to one does not
    /// reach the other, and disconnecting one leaves the other alive. They
    /// share their implementation, which is exactly why this is worth pinning.
    #[tokio::test]
    async fn event_subscribers_and_run_subscribers_are_independent() {
        use tokio_stream::StreamExt;

        let state = Arc::new(State::new("v0.107.0"));
        let mut events = state.open_event_subscriber();
        let mut runs = state.open_run_subscriber();
        assert_eq!(state.event_subscriber_count(), 1);
        assert_eq!(state.run_subscriber_count(), 1);

        state.push_workflow_event(WorkflowEvent {
            workflow_run_id: "run-1".to_string(),
            event_payload: "chunk".to_string(),
            ..Default::default()
        });
        state.send_run_event(WorkflowRunEvent {
            workflow_run_id: "run-1".to_string(),
            ..Default::default()
        });

        let event = events
            .next()
            .await
            .expect("an event")
            .expect("not a status");
        assert_eq!(event.event_payload, "chunk");
        let run_event = runs
            .next()
            .await
            .expect("a run event")
            .expect("not a status");
        assert_eq!(run_event.workflow_run_id, "run-1");

        state.disconnect_event_subscribers(Some(Status::unauthenticated("token revoked")));

        let status = events
            .next()
            .await
            .expect("the disconnect status")
            .expect_err("a disconnect with a status is an error");
        assert_eq!(status.code(), Code::Unauthenticated);
        assert!(events.next().await.is_none(), "and then the stream ends");
        // The run subscription is untouched.
        assert_eq!(state.run_subscriber_count(), 1);
        state.send_run_event(WorkflowRunEvent {
            workflow_run_id: "run-2".to_string(),
            ..Default::default()
        });
        let run_event = runs
            .next()
            .await
            .expect("a run event")
            .expect("not a status");
        assert_eq!(run_event.workflow_run_id, "run-2");
    }

    /// `fail_after(rpc, 2, status)`: the first two calls to `rpc` pass, the
    /// third fails with `status`, and a fourth passes again — nothing further
    /// was queued for it.
    #[tokio::test]
    async fn fail_after_skips_then_fails_once_then_lets_calls_through_again() {
        let state = State::new("v0.107.0");
        state.fail_after("Thing", 2, Status::invalid_argument("nope"));

        assert!(state.take_failure("Thing").is_ok(), "call 1");
        assert!(state.take_failure("Thing").is_ok(), "call 2");
        let status = state.take_failure("Thing").expect_err("call 3");
        assert_eq!(status.code(), Code::InvalidArgument);
        assert!(state.take_failure("Thing").is_ok(), "call 4");
    }

    /// An action the feeding task took out of the queue but could not hand
    /// over goes back to the *front*, ahead of anything pushed later, so a
    /// client that reconnects still sees its actions in the order the engine
    /// produced them.
    ///
    /// The one action tonic had already buffered for the departed client is
    /// gone with it; keeping [`LISTEN_BUFFER`] at one slot is what keeps that
    /// loss to a single action.
    #[tokio::test]
    async fn an_action_that_could_not_be_delivered_is_put_back_at_the_front() {
        let state = Arc::new(State::new("v0.107.0"));
        state.push_action(action("buffered"));
        state.push_action(action("undelivered"));
        let stream = state.open_listener();
        // "buffered" is in the stream's buffer, and "undelivered" has left the
        // queue for a send that cannot finish until the client reads one.
        until("the queue to drain into the stream", || {
            stream.len() == LISTEN_BUFFER && queued(&state) == 0
        })
        .await;

        drop(stream);

        until("the undelivered action to come back", || {
            queued(&state) == 1
        })
        .await;
        // Pushed after the put-back, so arriving second is what proves "front".
        state.push_action(action("pushed-later"));

        let mut stream = state.open_listener();
        let delivered = [
            stream.recv().await.expect("an action").unwrap(),
            stream.recv().await.expect("an action").unwrap(),
        ]
        .map(|action| action.task_run_external_id);
        assert_eq!(delivered, ["undelivered", "pushed-later"]);
    }

    /// The two halves of a durable stream: an answer belongs to the worker that
    /// asked for it, and a completion the test pushes belongs to everyone.
    /// Getting this the wrong way round would hand one run's `wait_for_ack` to
    /// another run and make the "two runs share a stream" criterion unprovable.
    #[tokio::test]
    async fn a_durable_answer_goes_to_one_stream_and_a_push_goes_to_all() {
        use tokio_stream::StreamExt;

        let state = Arc::new(State::new("v0.107.0"));
        let (first_id, mut first) = state.open_durable_subscriber();
        let (_second_id, mut second) = state.open_durable_subscriber();
        assert_eq!(state.durable_stream_count(), 2);

        // An answer addressed at one stream reaches only that one.
        let sender = state
            .durable_streams
            .sender(first_id)
            .expect("the stream is still open");
        sender
            .try_send(Ok(DurableTaskResponse {
                message: Some(durable_task_response::Message::RegisterWorker(
                    DurableTaskResponseRegisterWorker {
                        worker_id: "w-1".to_string(),
                    },
                )),
            }))
            .expect("room in a fresh channel");
        assert!(matches!(
            first.next().await,
            Some(Ok(DurableTaskResponse {
                message: Some(durable_task_response::Message::RegisterWorker(_))
            }))
        ));

        // A push reaches every open stream.
        state.push_durable_response(DurableTaskResponse {
            message: Some(durable_task_response::Message::EntryCompleted(
                DurableTaskEventLogEntryCompletedResponse {
                    r#ref: Some(DurableEventLogEntryRef {
                        durable_task_external_id: "run-1".to_string(),
                        invocation_count: 1,
                        branch_id: 1,
                        node_id: 1,
                    }),
                    payload: b"{}".to_vec(),
                    is_failure: false,
                    error_message: None,
                },
            )),
        });
        for stream in [&mut first, &mut second] {
            assert!(matches!(
                stream.next().await,
                Some(Ok(DurableTaskResponse {
                    message: Some(durable_task_response::Message::EntryCompleted(_))
                }))
            ));
        }

        // And the run/event subscriptions are untouched by any of it.
        assert_eq!(state.run_subscriber_count(), 0);
        assert_eq!(state.event_subscriber_count(), 0);
    }

    /// The default rules, which most durable tests never replace.
    #[test]
    fn the_default_rules_answer_the_requests_a_worker_sends() {
        let state = Arc::new(State::new("v0.107.0"));
        let replies = DurableReplies {
            state: Arc::clone(&state),
        };

        let registered = replies.default_reply(&request(
            durable_task_request::Message::RegisterWorker(DurableTaskRequestRegisterWorker {
                worker_id: "w-1".to_string(),
            }),
        ));
        assert!(matches!(
            registered.and_then(|r| r.message),
            Some(durable_task_response::Message::RegisterWorker(ack)) if ack.worker_id == "w-1"
        ));

        // Node ids count up per (task, invocation) and start where the real
        // engine was observed to start — Task 0 conclusion (a).
        let wait = |invocation| {
            replies.default_reply(&request(durable_task_request::Message::WaitFor(
                DurableTaskWaitForRequest {
                    invocation_count: invocation,
                    durable_task_external_id: "run-1".to_string(),
                    wait_for_conditions: None,
                    label: None,
                },
            )))
        };
        let first = ref_of(wait(1)).expect("a wait_for ack");
        let second = ref_of(wait(1)).expect("a wait_for ack");
        let other_invocation = ref_of(wait(2)).expect("a wait_for ack");
        assert_eq!(first.node_id, FIRST_NODE_ID);
        assert_eq!(first.branch_id, DEFAULT_BRANCH_ID);
        assert_eq!(second.node_id, first.node_id + 1);
        assert_eq!(other_invocation.node_id, first.node_id);
        assert_eq!(first.durable_task_external_id, "run-1");
        assert_eq!(first.invocation_count, 1);

        // A lookup memo is acked as "not there yet" and nothing follows it: the
        // real engine never completes that node (Task 0 conclusion (b)).
        let lookup = request(durable_task_request::Message::Memo(
            DurableTaskMemoRequest {
                invocation_count: 1,
                durable_task_external_id: "run-1".to_string(),
                key: b"k".to_vec(),
                payload: None,
            },
        ));
        let acked = replies.default_reply(&lookup).expect("a memo ack");
        assert!(matches!(
            acked.message,
            Some(durable_task_response::Message::MemoAck(ref ack)) if !ack.memo_already_existed
        ));
        assert!(DurableReplies::follow_up(&lookup, &acked).is_none());

        // A memo that carried a payload is completed straight away, and that
        // completion is what nobody is waiting for.
        let inline = request(durable_task_request::Message::Memo(
            DurableTaskMemoRequest {
                invocation_count: 1,
                durable_task_external_id: "run-1".to_string(),
                key: b"k".to_vec(),
                payload: Some(b"{\"amount\":7}".to_vec()),
            },
        ));
        let acked = replies.default_reply(&inline).expect("a memo ack");
        let completed =
            DurableReplies::follow_up(&inline, &acked).expect("an immediate completion");
        assert!(matches!(
            completed.message,
            Some(durable_task_response::Message::EntryCompleted(done))
                if done.payload == b"{\"amount\":7}" && done.r#ref == ref_of(Some(acked))
        ));

        // `worker_status` is one-way.
        assert!(
            replies
                .default_reply(&request(durable_task_request::Message::WorkerStatus(
                    DurableTaskWorkerStatusRequest::default()
                )))
                .is_none()
        );
        // An eviction the worker asks for is acknowledged, as both engines do.
        assert!(matches!(
            replies
                .default_reply(&request(durable_task_request::Message::EvictInvocation(
                    DurableTaskEvictInvocationRequest {
                        invocation_count: 2,
                        durable_task_external_id: "run-1".to_string(),
                        reason: None,
                    }
                )))
                .and_then(|r| r.message),
            Some(durable_task_response::Message::EvictionAck(ack))
                if ack.invocation_count == 2 && ack.durable_task_external_id == "run-1"
        ));
    }

    /// The two things easy to get wrong here: how many nodes one request
    /// consumes, and which ids the entries carry.
    #[test]
    fn trigger_runs_is_acked_with_one_entry_and_one_node_per_trigger() {
        let state = Arc::new(State::new("v0.107.0"));
        state.set_trigger_run_ids(vec!["child-a".to_string(), "child-b".to_string()]);
        let replies = DurableReplies {
            state: Arc::clone(&state),
        };
        let ack = replies.default_reply(&request(durable_task_request::Message::TriggerRuns(
            DurableTaskTriggerRunsRequest {
                invocation_count: 1,
                durable_task_external_id: "run-1".to_string(),
                trigger_opts: vec![
                    TriggerWorkflowRequest::default(),
                    TriggerWorkflowRequest::default(),
                ],
            },
        )));
        let Some(durable_task_response::Message::TriggerRunsAck(ack)) = ack.and_then(|r| r.message)
        else {
            panic!("a trigger_runs ack");
        };
        assert_eq!(ack.durable_task_external_id, "run-1");
        assert_eq!(ack.invocation_count, 1);
        let ids: Vec<&str> = ack
            .run_entries
            .iter()
            .map(|entry| entry.workflow_run_external_id.as_str())
            .collect();
        assert_eq!(ids, ["child-a", "child-b"]);
        // Node ids come from the same counter every other node-creating
        // request draws on, one per trigger — Task 0 conclusion (a).
        assert_eq!(ack.run_entries[0].node_id, FIRST_NODE_ID);
        assert_eq!(ack.run_entries[1].node_id, FIRST_NODE_ID + 1);
        assert!(
            ack.run_entries
                .iter()
                .all(|entry| entry.branch_id == DEFAULT_BRANCH_ID)
        );
    }

    #[test]
    fn a_trigger_runs_with_no_ids_left_still_gets_an_answer() {
        let state = Arc::new(State::new("v0.107.0"));
        let replies = DurableReplies {
            state: Arc::clone(&state),
        };
        let ack = replies.default_reply(&request(durable_task_request::Message::TriggerRuns(
            DurableTaskTriggerRunsRequest {
                invocation_count: 1,
                durable_task_external_id: "run-1".to_string(),
                trigger_opts: vec![TriggerWorkflowRequest::default()],
            },
        )));
        let Some(durable_task_response::Message::TriggerRunsAck(ack)) = ack.and_then(|r| r.message)
        else {
            panic!("a trigger_runs ack");
        };
        assert!(
            !ack.run_entries[0].workflow_run_external_id.is_empty(),
            "a test that does not care about ids still gets usable ones",
        );
    }

    fn request(message: durable_task_request::Message) -> DurableTaskRequest {
        DurableTaskRequest {
            message: Some(message),
        }
    }

    fn ref_of(response: Option<DurableTaskResponse>) -> Option<DurableEventLogEntryRef> {
        match response?.message? {
            durable_task_response::Message::WaitForAck(ack) => ack.r#ref,
            durable_task_response::Message::MemoAck(ack) => ack.r#ref,
            _ => None,
        }
    }
}
