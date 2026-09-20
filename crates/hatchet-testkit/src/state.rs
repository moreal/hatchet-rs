//! The state every mock service shares: the call log, injected failures, the
//! action queue that feeds `ListenV2`, and the disconnect signal.

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use hatchet_proto::root::AssignedAction;
use tokio::sync::futures::Notified;
use tokio::sync::{Notify, mpsc, watch};
use tonic::metadata::MetadataMap;
use tonic::{Request, Status};

use crate::Call;

/// How many actions the mock hands to tonic ahead of the client reading them.
///
/// One: the queue, not this buffer, is where a pushed action waits, so
/// [`MockEngine::disconnect_listeners`](crate::MockEngine::disconnect_listeners)
/// loses as little as possible.
const LISTEN_BUFFER: usize = 1;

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
    failures: Mutex<HashMap<&'static str, VecDeque<Status>>>,
    ids: AtomicU64,
    actions: Mutex<VecDeque<AssignedAction>>,
    /// Notified once per queued action.
    actions_available: Notify,
    disconnect: watch::Sender<DisconnectSignal>,
    listeners: AtomicUsize,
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
    #[expect(
        dead_code,
        reason = "the SubscribeToWorkflowRuns request stream is read by a later milestone task"
    )]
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
        lock(&self.failures)
            .entry(rpc)
            .or_default()
            .push_back(status);
        self.changed.notify_waiters();
    }

    fn take_failure(&self, rpc: &'static str) -> Result<(), Status> {
        match lock(&self.failures)
            .get_mut(rpc)
            .and_then(VecDeque::pop_front)
        {
            Some(status) => Err(status),
            None => Ok(()),
        }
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
        let (tx, rx) = mpsc::channel(LISTEN_BUFFER);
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

        loop {
            // A disconnect outranks anything queued: an action taken out now
            // would be sent to a stream that is already ending, and lost.
            if let Some(status) = self.disconnect_since(opened_at) {
                if let Some(status) = status {
                    let _ = tx.send(Err(status)).await;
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
