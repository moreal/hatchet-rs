//! The shared, reconnecting listener for run results.
//!
//! One background task per [`Client`](crate::Client) owns a single
//! `SubscribeToWorkflowRuns` stream and a table of the runs being waited for.
//! Everything that waits for a result — [`RunHandle::result`], `Task::run`,
//! `Context::run` — goes through it, so a client that is waiting for a hundred
//! runs holds one stream rather than a hundred.
//!
//! Network-agnostic on purpose, exactly like the worker's
//! [`listener`](crate::worker::listener): [`run`] is handed a function that
//! opens one stream, so the ordering rules, the reconnect policy and the
//! give-up rule can be tested against a scripted stream rather than a socket.
//!
//! Two rules matter more than the rest:
//!
//! * A waiter is put in the table **before** its id goes out on the request
//!   stream. The other way round loses the result of a run that finishes
//!   between the two: the event would arrive for an id the table does not
//!   know yet and be dropped.
//! * A new stream knows nothing about what the last one was asked, so every
//!   id still in the table is sent again on reconnect.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use hatchet_proto::root::{SubscribeToWorkflowRunsRequest, WorkflowRunEvent, WorkflowRunEventType};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::Error;
use crate::retry::{
    STREAM_MAX_CONSECUTIVE_OTHER_FAILURES, StreamErrorClass, classify_stream_end, full_jitter,
    stream_backoff_cap,
};

/// The subscribe requests one connection is handed. Bounded: a client that
/// registers waiters faster than the engine reads them waits rather than
/// buffering without limit.
pub(crate) type RequestStream = ReceiverStream<SubscribeToWorkflowRunsRequest>;

/// How many run ids may sit unread in one connection's request channel.
///
/// Sending an id awaits room in this channel while the loop is not polling
/// events, so a full channel does stall deliveries — which is bounded in
/// practice, because 64 of these one-field messages fit in an HTTP/2 window
/// several times over, and self-healing when it is not: a connection the
/// engine has stopped reading errors the reserve, which ends the stream and
/// reconnects. `stop` interrupts the wait either way.
const REQUEST_BUFFER: usize = 64;

/// The loop, built at construction and spawned on the first wait.
type LoopFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What a waiter is answered with.
type Answer = crate::Result<WorkflowRunEvent>;

/// Waits for run results on one shared, reconnecting subscription.
///
/// Cheap to clone; every clone waits on the same table and the same stream.
#[derive(Clone)]
pub(crate) struct RunListener {
    shared: Arc<Shared>,
    /// The loop, until the first [`wait`](RunListener::wait) spawns it.
    ///
    /// Held beside `shared` rather than inside it: the future owns an
    /// `Arc<Shared>`, so parking it *in* `Shared` would be a cycle that never
    /// frees a client which never waited for anything.
    task: Arc<Mutex<Option<LoopFuture>>>,
}

impl RunListener {
    /// Builds a listener that opens its streams with `connect`, and ends for
    /// good when `stop` fires — which is when the last [`Client`](crate::Client)
    /// clone is dropped.
    ///
    /// Nothing is spawned here: an idle client holds no task and no stream.
    pub(crate) fn new<C, Fut, S>(connect: C, stop: CancellationToken) -> Self
    where
        C: FnMut(RequestStream) -> Fut + Send + 'static,
        Fut: Future<Output = Result<S, Status>> + Send + 'static,
        S: Stream<Item = Result<WorkflowRunEvent, Status>> + Send + Unpin + 'static,
    {
        Self::with_backoff(connect, stop, |attempt| {
            full_jitter(stream_backoff_cap(attempt), &mut rand::rng())
        })
    }

    /// [`new`](RunListener::new) with the delay before reconnect number
    /// `attempt` (0-based) chosen by `backoff` rather than by the SDK's
    /// policy.
    ///
    /// The seam exists for the tests: under full jitter the real delay may be
    /// any length including zero, so no assertion on elapsed time can tell a
    /// backoff that is there from one that was deleted. A test that hands in a
    /// fixed delay can.
    fn with_backoff<C, Fut, S, B>(connect: C, stop: CancellationToken, backoff: B) -> Self
    where
        C: FnMut(RequestStream) -> Fut + Send + 'static,
        Fut: Future<Output = Result<S, Status>> + Send + 'static,
        S: Stream<Item = Result<WorkflowRunEvent, Status>> + Send + Unpin + 'static,
        B: FnMut(u32) -> Duration + Send + 'static,
    {
        let shared = Arc::new(Shared::default());
        let task: LoopFuture = Box::pin(run(connect, Arc::clone(&shared), stop, backoff));
        Self {
            shared,
            task: Arc::new(Mutex::new(Some(task))),
        }
    }

    /// Waits for `run_id` to finish, subscribing to it if nothing else is.
    ///
    /// There is no time limit: an unfinished run is waited for as long as it
    /// takes, which is what the official SDKs do. Callers that need a bound
    /// wrap this in [`tokio::time::timeout`].
    ///
    /// Dropping the returned future deregisters the waiter; the run itself is
    /// unaffected.
    pub(crate) async fn wait(&self, run_id: String) -> crate::Result<WorkflowRunEvent> {
        // Registering before the first `await` is what makes this safe to
        // drop: a future polled even once is in the table, and one that is
        // never polled never subscribed to anything.
        let (registration, answer) = self.register(run_id)?;
        let answered = answer.await;
        drop(registration);
        answered.unwrap_or_else(|_| Err(stopped()))
    }

    /// Puts a waiter in the table and asks the loop to subscribe to its run.
    ///
    /// Synchronous on purpose: see [`wait`](RunListener::wait).
    fn register(&self, run_id: String) -> crate::Result<(Registration, oneshot::Receiver<Answer>)> {
        self.spawn_loop();
        let (answer, answered) = oneshot::channel();
        let ticket = {
            let mut state = self.shared.lock();
            if state.stopped {
                return Err(stopped());
            }
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            let first = {
                let waiters = state.waiters.entry(run_id.clone()).or_default();
                let first = waiters.is_empty();
                waiters.insert(ticket, answer);
                first
            };
            // One subscription per run, however many are waiting on it.
            if first {
                state.unsent.push_back(run_id.clone());
            }
            ticket
        };
        self.shared.work.notify_one();
        Ok((
            Registration {
                shared: Arc::clone(&self.shared),
                run_id,
                ticket,
            },
            answered,
        ))
    }

    /// Starts the loop the first time anything waits, and does nothing
    /// afterwards.
    fn spawn_loop(&self) {
        // Taken out of the lock before spawning: `tokio::spawn` may poll the
        // future straight away, and it must not find this lock held.
        let task = lock(&self.task).take();
        if let Some(task) = task {
            tokio::spawn(task);
        }
    }
}

/// Everything the loop and the waiters share.
#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    /// Wakes the loop when a run is registered, or when the last waiter for
    /// one leaves.
    work: Notify,
}

#[derive(Default)]
struct State {
    /// Every run being waited for, and the waiters on it by ticket.
    waiters: HashMap<String, HashMap<u64, oneshot::Sender<Answer>>>,
    /// Runs registered but not yet subscribed to on the current connection.
    unsent: VecDeque<String>,
    /// The listener has ended for good: its client is gone.
    stopped: bool,
    /// Tickets are handed out once and never reused, so a waiter can only
    /// ever deregister itself.
    next_ticket: u64,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    /// Whether any run is being waited for. `false` means the stream can be
    /// closed.
    fn has_waiters(&self) -> bool {
        !self.lock().waiters.is_empty()
    }

    fn has_unsent(&self) -> bool {
        !self.lock().unsent.is_empty()
    }

    /// Queues every run still being waited for, for a connection that has
    /// just been opened and knows nothing about the last one.
    fn resend_all(&self) {
        let mut state = self.lock();
        state.unsent = state.waiters.keys().cloned().collect();
    }

    /// The next run to subscribe to, skipping any that stopped being waited
    /// for before their id went out.
    fn take_unsent(&self) -> Option<String> {
        let mut state = self.lock();
        while let Some(run_id) = state.unsent.pop_front() {
            if state.waiters.contains_key(&run_id) {
                return Some(run_id);
            }
        }
        None
    }

    /// Hands a finished run's event to everything waiting on it. Events for
    /// runs nobody is waiting for, and events that do not say the run is over,
    /// are dropped.
    fn deliver(&self, event: &WorkflowRunEvent) {
        if event.event_type != WorkflowRunEventType::Finished as i32 {
            return;
        }
        // Taken out of the lock before the waiters are woken.
        let waiters = self.lock().waiters.remove(&event.workflow_run_id);
        let Some(waiters) = waiters else {
            return;
        };
        for answer in waiters.into_values() {
            drop(answer.send(Ok(event.clone())));
        }
    }

    /// Fails everything being waited for, because the stream was given up on.
    /// The runs themselves are unaffected, and the loop stays alive: waiting
    /// again opens a new subscription.
    fn fail_all(&self, status: &Status) {
        let waiters = {
            let mut state = self.lock();
            state.unsent.clear();
            std::mem::take(&mut state.waiters)
        };
        fail(waiters, status);
    }

    /// Ends the listener: its client is gone, so nothing will ever answer.
    fn stop(&self) {
        let waiters = {
            let mut state = self.lock();
            state.stopped = true;
            state.unsent.clear();
            std::mem::take(&mut state.waiters)
        };
        fail(waiters, &Status::cancelled(GONE));
    }
}

/// Keeps one waiter in the table for as long as its `wait` future lives.
struct Registration {
    shared: Arc<Shared>,
    run_id: String,
    ticket: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let forgotten = {
            let mut state = self.shared.lock();
            match state.waiters.get_mut(&self.run_id) {
                Some(waiters) => {
                    waiters.remove(&self.ticket);
                    let last = waiters.is_empty();
                    if last {
                        state.waiters.remove(&self.run_id);
                    }
                    last
                }
                // Already answered, or already failed.
                None => false,
            }
        };
        // The loop decides what that means: one run fewer to resubscribe to
        // after a reconnect, and perhaps no reason to hold the stream open.
        if forgotten {
            self.shared.work.notify_one();
        }
    }
}

/// Answers every waiter in `waiters` with `status`.
fn fail(waiters: HashMap<String, HashMap<u64, oneshot::Sender<Answer>>>, status: &Status) {
    for answer in waiters.into_values().flat_map(HashMap::into_values) {
        drop(answer.send(Err(Error::ResultStream(Box::new(status.clone())))));
    }
}

/// What a waiter is told when the client it belongs to is gone.
const GONE: &str = "the client that was waiting for this run was dropped";

fn stopped() -> Error {
    Error::ResultStream(Box::new(Status::cancelled(GONE)))
}

/// A poisoned lock means another thread panicked while holding it; the state
/// behind it is a plain table, so carrying on with it is better than failing
/// every waiter over someone else's panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One subscribe request.
fn subscribe(run_id: String) -> SubscribeToWorkflowRunsRequest {
    SubscribeToWorkflowRunsRequest {
        workflow_run_id: run_id,
    }
}

/// How one connection ended.
enum Outcome {
    /// `stop` fired: the client is gone.
    Stopped,
    /// Nothing is being waited for any more, so the stream was closed.
    Idle,
    /// The stream ended; `status` is `None` when it ended cleanly.
    Ended {
        status: Option<Status>,
        /// Whether this connection delivered at least one event.
        received: bool,
    },
}

/// Holds one subscription open for as long as runs are being waited for,
/// reopening it for as long as the engine keeps dropping it, until `stop`
/// fires.
///
/// Reconnecting is *not* the same as retrying a call: the waiters survive it,
/// and every id still in the table goes out again on the new stream. A failure
/// that reconnecting cannot fix — or too many unclassified ones in a row —
/// fails the waiters instead, and the loop goes back to idle: the next wait
/// opens a fresh subscription.
async fn run<C, Fut, S, B>(
    mut connect: C,
    shared: Arc<Shared>,
    stop: CancellationToken,
    mut backoff: B,
) where
    C: FnMut(RequestStream) -> Fut,
    Fut: Future<Output = Result<S, Status>>,
    S: Stream<Item = Result<WorkflowRunEvent, Status>> + Unpin,
    B: FnMut(u32) -> Duration,
{
    // The backoff exponent and the run of unclassified failures. Both are
    // reset by a single received event: a stream that delivered a result was
    // healthy, whatever it did afterwards.
    let mut attempt: u32 = 0;
    let mut consecutive_other: u32 = 0;

    while idle(&shared, &stop).await {
        shared.resend_all();
        if !shared.has_waiters() {
            // The waiter that woke the loop gave up again before it got here;
            // opening a stream to ask about nothing would only close it again.
            continue;
        }
        let (requests, received_by_engine) = mpsc::channel(REQUEST_BUFFER);
        // Queued before the call is made, so the ids are on their way even if
        // this connection never opens.
        queue_pending(&shared, &requests);

        let connecting = connect(ReceiverStream::new(received_by_engine));
        tokio::pin!(connecting);
        let outcome = loop {
            // The engine sends no response headers on this stream until it
            // has an event to send, so `connecting` does not finish while
            // every run on it is still going. A run waited for in the
            // meantime is sent from here, on the request stream that is
            // already open — or a handler waiting for its child, on the
            // client its own run is waited for on, would wait for ever.
            queue_pending(&shared, &requests);
            tokio::select! {
                () = stop.cancelled() => break Outcome::Stopped,
                connected = &mut connecting => break match connected {
                    Ok(events) => serve(events, &requests, &shared, &stop).await,
                    // No difference, for what happens next, between "the
                    // stream could not be opened" and "it closed
                    // immediately".
                    Err(status) => Outcome::Ended { status: Some(status), received: false },
                },
                () = shared.work.notified() => {}
                // A full request channel: wait for room rather than for the
                // next registration. `false` once the connection has dropped
                // its end, when `connecting` is about to say why.
                reserved = requests.reserve(), if shared.has_unsent() && !requests.is_closed() => {
                    if let Ok(permit) = reserved
                        && let Some(run_id) = shared.take_unsent()
                    {
                        permit.send(subscribe(run_id));
                    }
                }
            }
        };
        // Half-closing the request stream is what tells the engine this
        // subscription is over.
        drop(requests);

        let (status, received) = match outcome {
            Outcome::Stopped => break,
            Outcome::Idle => {
                attempt = 0;
                consecutive_other = 0;
                continue;
            }
            Outcome::Ended { status, received } => (status, received),
        };
        if received {
            attempt = 0;
            consecutive_other = 0;
        }

        let give_up = match classify_stream_end(status.as_ref()) {
            // `Cancelled` is the *worker* listener's clean stop, and
            // `classify_stream_end` is shared with it, so the override lives
            // here: a cancelled subscription with runs still waiting on it is
            // just one more stream to reopen.
            StreamErrorClass::StopClean | StreamErrorClass::Transient => false,
            StreamErrorClass::Fatal => true,
            StreamErrorClass::Other => {
                consecutive_other += 1;
                consecutive_other >= STREAM_MAX_CONSECUTIVE_OTHER_FAILURES
            }
        };
        if give_up {
            let status = status.unwrap_or_else(|| Status::unknown("the run result stream ended"));
            tracing::warn!(
                code = ?status.code(),
                message = status.message(),
                consecutive_other,
                "giving up on the run result stream; every run being waited for fails",
            );
            shared.fail_all(&status);
            attempt = 0;
            consecutive_other = 0;
            continue;
        }

        let delay = backoff(attempt);
        attempt = attempt.saturating_add(1);
        log_reconnect(attempt, consecutive_other, delay, status.as_ref());

        // A `wait` that arrives during the backoff does not cut it short: its
        // id waits in `unsent` and goes out with the next connection. Waking
        // early would mean reconnecting at the rate new waiters appear, which
        // is exactly what the backoff is there to prevent.
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(delay) => {}
        }
    }
    shared.stop();
}

/// Blocks until there is a run to wait for. `false` means `stop` fired.
///
/// This is what "an idle client holds no subscription open" means: between
/// runs the loop sits here, with no stream and nothing registered with the
/// engine.
async fn idle(shared: &Shared, stop: &CancellationToken) -> bool {
    loop {
        // Created before the check: a registration that lands between the two
        // leaves a permit behind, which this future takes rather than sleeping
        // through it.
        let woken = shared.work.notified();
        // Asked before the table is: a client that is already gone never opens
        // one last connection for waiters that nothing will ever answer.
        if stop.is_cancelled() {
            return false;
        }
        if shared.has_waiters() {
            return true;
        }
        tokio::select! {
            () = stop.cancelled() => return false,
            () = woken => {}
        }
    }
}

/// Hands every event on `events` to the waiters, and every newly registered
/// run to the engine, until the stream ends, nothing is waited for any more,
/// or `stop` fires.
async fn serve<S>(
    mut events: S,
    requests: &mpsc::Sender<SubscribeToWorkflowRunsRequest>,
    shared: &Shared,
    stop: &CancellationToken,
) -> Outcome
where
    S: Stream<Item = Result<WorkflowRunEvent, Status>> + Unpin,
{
    let mut received = false;
    loop {
        if !send_pending(shared, requests, stop).await {
            return if stop.is_cancelled() {
                Outcome::Stopped
            } else {
                // The engine stopped reading; nothing else can be subscribed
                // to on this stream, so it is worth no more than a reconnect.
                Outcome::Ended {
                    status: None,
                    received,
                }
            };
        }
        if !shared.has_waiters() {
            return Outcome::Idle;
        }
        tokio::select! {
            () = stop.cancelled() => return Outcome::Stopped,
            () = shared.work.notified() => {}
            item = events.next() => match item {
                Some(Ok(event)) => {
                    received = true;
                    shared.deliver(&event);
                }
                Some(Err(status)) => return Outcome::Ended { status: Some(status), received },
                None => return Outcome::Ended { status: None, received },
            }
        }
    }
}

/// Subscribes to every run registered but not yet sent on this connection.
/// `false` means the connection is gone or `stop` fired.
async fn send_pending(
    shared: &Shared,
    requests: &mpsc::Sender<SubscribeToWorkflowRunsRequest>,
    stop: &CancellationToken,
) -> bool {
    while shared.has_unsent() {
        // Room first, then the id: taking one out of the table and finding
        // nowhere to put it would lose a subscription.
        let permit = tokio::select! {
            () = stop.cancelled() => return false,
            reserved = requests.reserve() => match reserved {
                Ok(permit) => permit,
                Err(_) => return false,
            }
        };
        let Some(run_id) = shared.take_unsent() else {
            return true;
        };
        permit.send(subscribe(run_id));
    }
    true
}

/// [`send_pending`] for a connection that is not open yet: fills the request
/// channel as far as it goes and leaves the rest to [`send_pending`].
///
/// The ids are queued before `connect` is even called, so a connection that
/// fails to open has still been told what it was wanted for — which is what
/// the engine sees as soon as the call does go through.
fn queue_pending(shared: &Shared, requests: &mpsc::Sender<SubscribeToWorkflowRunsRequest>) {
    while shared.has_unsent() {
        let Ok(permit) = requests.try_reserve() else {
            return;
        };
        let Some(run_id) = shared.take_unsent() else {
            return;
        };
        permit.send(subscribe(run_id));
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
            "reconnecting to the engine's run result stream",
        );
    } else {
        tracing::debug!(
            attempt,
            consecutive_other,
            ?delay,
            ?code,
            message,
            "reconnecting to the engine's run result stream",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use hatchet_proto::root::{StepRunResult, WorkflowRunEvent, WorkflowRunEventType};
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tokio::time::Instant;
    use tokio_stream::StreamExt;
    use tokio_stream::wrappers::ReceiverStream;
    use tokio_util::sync::CancellationToken;
    use tonic::{Code, Status};

    /// Nothing here may block for ever: a regression should fail the test
    /// rather than hang the suite. The clock is paused, so a wait that is
    /// going to be answered costs no real time, and one that is not jumps
    /// straight here. It is generous because the policy's own backoffs are
    /// virtual time too — ten failures in a row sleep through more than two
    /// virtual minutes of them.
    const NEVER: Duration = Duration::from_secs(10 * 60);

    /// The events of one scripted connection.
    type ScriptedStream = ReceiverStream<std::result::Result<WorkflowRunEvent, Status>>;
    /// What the test pushes them in through; dropping it ends the stream.
    type ScriptedSender = mpsc::Sender<std::result::Result<WorkflowRunEvent, Status>>;

    /// One scripted connection: a stream the test drives, or a failure to
    /// connect at all.
    enum Step {
        Stream(mpsc::Receiver<std::result::Result<WorkflowRunEvent, Status>>),
        /// A stream the engine does not answer — no response headers, so
        /// the call that opens it does not return — until the sender is
        /// dropped or fired. What a real engine does until it has an event
        /// to send.
        Opening(
            tokio::sync::oneshot::Receiver<()>,
            mpsc::Receiver<std::result::Result<WorkflowRunEvent, Status>>,
        ),
        Fail(Status),
    }

    /// A connection the test drives: the script's step, and the sender that
    /// feeds it.
    fn stream() -> (ScriptedSender, Step) {
        let (tx, rx) = mpsc::channel(8);
        (tx, Step::Stream(rx))
    }

    /// A `connect` function driven by a script, which also records the run ids
    /// every connection was asked to subscribe to. Once the script runs out it
    /// blocks for ever, so the loop sits waiting.
    #[derive(Clone)]
    struct Script {
        steps: Arc<Mutex<VecDeque<Step>>>,
        calls: Arc<AtomicUsize>,
        ids: mpsc::UnboundedSender<(usize, String)>,
        closed: mpsc::UnboundedSender<usize>,
    }

    /// What the script recorded: the ids each connection was sent, and the
    /// connections whose request stream ended.
    struct Recorder {
        ids: mpsc::UnboundedReceiver<(usize, String)>,
        closed: mpsc::UnboundedReceiver<usize>,
    }

    impl Script {
        fn new(steps: Vec<Step>) -> (Self, Recorder) {
            let (ids, ids_rx) = mpsc::unbounded_channel();
            let (closed, closed_rx) = mpsc::unbounded_channel();
            (
                Self {
                    steps: Arc::new(Mutex::new(steps.into())),
                    calls: Arc::new(AtomicUsize::new(0)),
                    ids,
                    closed,
                },
                Recorder {
                    ids: ids_rx,
                    closed: closed_rx,
                },
            )
        }

        async fn connect(
            self,
            requests: RequestStream,
        ) -> std::result::Result<ScriptedStream, Status> {
            let connection = self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(record(connection, requests, self.ids, self.closed));
            let step = self.steps.lock().unwrap().pop_front();
            match step {
                Some(Step::Stream(events)) => Ok(ReceiverStream::new(events)),
                Some(Step::Opening(answered, events)) => {
                    let _ = answered.await;
                    Ok(ReceiverStream::new(events))
                }
                Some(Step::Fail(status)) => Err(status),
                None => std::future::pending().await,
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    /// Records every id one connection was asked to subscribe to, and then
    /// that the client half-closed its request stream.
    async fn record(
        connection: usize,
        mut requests: RequestStream,
        ids: mpsc::UnboundedSender<(usize, String)>,
        closed: mpsc::UnboundedSender<usize>,
    ) {
        while let Some(request) = requests.next().await {
            let _ = ids.send((connection, request.workflow_run_id));
        }
        let _ = closed.send(connection);
    }

    impl Recorder {
        /// The next `count` ids, sorted, so a test that starts several waits
        /// at once does not depend on which of them registered first.
        async fn ids(&mut self, count: usize) -> Vec<(usize, String)> {
            let mut seen = Vec::with_capacity(count);
            for _ in 0..count {
                seen.push(next(&mut self.ids).await);
            }
            seen.sort();
            seen
        }

        /// The number of the next connection whose request stream ended.
        async fn closed(&mut self) -> usize {
            next(&mut self.closed).await
        }
    }

    /// The next value on `rx`, or a failed test rather than a hung one.
    async fn next<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
        tokio::time::timeout(NEVER, rx.recv())
            .await
            .expect("timed out waiting for the listener")
            .expect("the listener dropped the recording channel")
    }

    /// A listener over `steps`, with a token that ends it.
    fn listener(steps: Vec<Step>) -> (RunListener, Script, Recorder, CancellationToken) {
        let (script, recorder) = Script::new(steps);
        let stop = CancellationToken::new();
        let listener = RunListener::new(
            {
                let script = script.clone();
                move |requests| script.clone().connect(requests)
            },
            stop.clone(),
        );
        (listener, script, recorder, stop)
    }

    /// [`listener`] whose reconnect delay is `backoff(attempt)` instead of the
    /// policy's jittered one.
    fn listener_with_backoff(
        steps: Vec<Step>,
        backoff: impl FnMut(u32) -> Duration + Send + 'static,
    ) -> (RunListener, Script, Recorder, CancellationToken) {
        let (script, recorder) = Script::new(steps);
        let stop = CancellationToken::new();
        let listener = RunListener::with_backoff(
            {
                let script = script.clone();
                move |requests| script.clone().connect(requests)
            },
            stop.clone(),
            backoff,
        );
        (listener, script, recorder, stop)
    }

    /// Starts waiting for `run_id` in a task of its own.
    fn waiting(
        listener: &RunListener,
        run_id: &str,
    ) -> tokio::task::JoinHandle<crate::Result<WorkflowRunEvent>> {
        let listener = listener.clone();
        let run_id = run_id.to_string();
        tokio::spawn(async move { listener.wait(run_id).await })
    }

    /// What a waiting task returned, or a failed test rather than a hung one.
    async fn waited(
        handle: tokio::task::JoinHandle<crate::Result<WorkflowRunEvent>>,
    ) -> crate::Result<WorkflowRunEvent> {
        tokio::time::timeout(NEVER, handle)
            .await
            .expect("timed out waiting for a result")
            .expect("the waiting task panicked")
    }

    /// Polls `future` exactly once, which is what registers a waiter, and
    /// leaves it unfinished.
    async fn poll_once<F: Future + Unpin>(future: &mut F) {
        tokio::select! {
            biased;
            _ = &mut *future => unreachable!("nothing has finished yet"),
            () = std::future::ready(()) => {}
        }
    }

    /// A FINISHED event for `run_id`, carrying `task`'s result so that two
    /// events for the same run can be told apart.
    fn finished(run_id: &str, task: &str) -> WorkflowRunEvent {
        WorkflowRunEvent {
            workflow_run_id: run_id.to_string(),
            event_type: WorkflowRunEventType::Finished as i32,
            results: vec![StepRunResult {
                task_name: task.to_string(),
                ..StepRunResult::default()
            }],
            ..WorkflowRunEvent::default()
        }
    }

    /// The task name the delivered event carried.
    fn task_of(event: &WorkflowRunEvent) -> &str {
        &event.results[0].task_name
    }

    #[tokio::test(start_paused = true)]
    async fn delivers_a_finished_event_to_its_waiter() {
        let (events, step) = stream();
        let (listener, _script, mut recorder, _stop) = listener(vec![step]);

        let waiter = waiting(&listener, "run-1");
        assert_eq!(recorder.ids(1).await, [(0, "run-1".to_string())]);
        events
            .send(Ok(finished("run-1", "agent-run")))
            .await
            .unwrap();

        let event = waited(waiter).await.expect("the run finished");
        assert_eq!(event.workflow_run_id, "run-1");
        assert_eq!(task_of(&event), "agent-run");
    }

    /// A real engine sends no response headers on `SubscribeToWorkflowRuns`
    /// until it has an event to send, so the call that opens the stream does
    /// not return while the first run waited for is still going. A run
    /// waited for in the meantime must still go out on that stream — or a
    /// parent waiting on its child, from the client its own result is waited
    /// for on, waits for ever.
    #[tokio::test(start_paused = true)]
    async fn a_run_waited_for_while_the_stream_is_opening_is_subscribed_to_at_once() {
        let (answer, answered) = tokio::sync::oneshot::channel();
        let (events, receiver) = mpsc::channel(8);
        let (listener, script, mut recorder, _stop) =
            listener(vec![Step::Opening(answered, receiver)]);

        let parent = waiting(&listener, "parent");
        assert_eq!(recorder.ids(1).await, [(0, "parent".to_string())]);
        let child = waiting(&listener, "child");
        // Still the first connection, and it has still not been answered.
        assert_eq!(recorder.ids(1).await, [(0, "child".to_string())]);
        assert_eq!(script.calls(), 1);

        answer.send(()).unwrap();
        events
            .send(Ok(finished("child", "child-task")))
            .await
            .unwrap();
        let event = waited(child).await.expect("the child finished");
        assert_eq!(event.workflow_run_id, "child");
        events
            .send(Ok(finished("parent", "parent-task")))
            .await
            .unwrap();
        let event = waited(parent).await.expect("the parent finished");
        assert_eq!(event.workflow_run_id, "parent");
    }

    #[tokio::test(start_paused = true)]
    async fn two_waiters_for_one_run_both_get_the_result() {
        let (events, step) = stream();
        let (listener, _script, mut recorder, _stop) = listener(vec![step]);

        // Polled here rather than spawned, so both are demonstrably in the
        // table before the event is sent: a waiter that registered afterwards
        // would be waiting for a run the engine has already reported on.
        let mut first = Box::pin(listener.wait("run-1".to_string()));
        let mut second = Box::pin(listener.wait("run-1".to_string()));
        poll_once(&mut first).await;
        poll_once(&mut second).await;
        // One subscription for the run, however many are waiting on it.
        assert_eq!(recorder.ids(1).await, [(0, "run-1".to_string())]);
        events
            .send(Ok(finished("run-1", "agent-run")))
            .await
            .unwrap();

        let (first, second) = tokio::time::timeout(NEVER, async { tokio::join!(first, second) })
            .await
            .expect("timed out waiting for a result");
        for event in [first, second] {
            assert_eq!(event.expect("the run finished").workflow_run_id, "run-1");
        }
        assert!(
            recorder.ids.try_recv().is_err(),
            "the second waiter must not subscribe again",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn events_for_unknown_runs_and_non_finished_events_are_ignored() {
        let (events, step) = stream();
        let (listener, _script, mut recorder, _stop) = listener(vec![step]);

        let waiter = waiting(&listener, "run-1");
        assert_eq!(recorder.ids(1).await, [(0, "run-1".to_string())]);

        // A run nobody here is waiting for.
        events
            .send(Ok(finished("run-other", "elsewhere")))
            .await
            .unwrap();
        // This run, but not the event that says it is over.
        let mut not_finished = finished("run-1", "still-going");
        not_finished.event_type = WorkflowRunEventType::Finished as i32 + 1;
        events.send(Ok(not_finished)).await.unwrap();
        events
            .send(Ok(finished("run-1", "agent-run")))
            .await
            .unwrap();

        let event = waited(waiter).await.expect("the run finished");
        assert_eq!(task_of(&event), "agent-run");
    }

    #[tokio::test(start_paused = true)]
    async fn resends_every_pending_id_after_a_reconnect() {
        let (first_events, first) = stream();
        let (second_events, second) = stream();
        let (listener, script, mut recorder, _stop) = listener(vec![first, second]);

        let one = waiting(&listener, "run-1");
        let two = waiting(&listener, "run-2");
        assert_eq!(
            recorder.ids(2).await,
            [(0, "run-1".to_string()), (0, "run-2".to_string())]
        );

        // The engine hangs up without saying why.
        drop(first_events);

        assert_eq!(
            recorder.ids(2).await,
            [(1, "run-1".to_string()), (1, "run-2".to_string())],
            "both pending runs are subscribed to again",
        );
        second_events
            .send(Ok(finished("run-1", "agent-run")))
            .await
            .unwrap();
        second_events
            .send(Ok(finished("run-2", "agent-run")))
            .await
            .unwrap();

        assert_eq!(
            waited(one).await.expect("run-1 finished").workflow_run_id,
            "run-1"
        );
        assert_eq!(
            waited(two).await.expect("run-2 finished").workflow_run_id,
            "run-2"
        );
        assert_eq!(script.calls(), 2);
    }

    /// The delay is fixed here rather than drawn: under full jitter the real
    /// one can be anything from zero to the cap, so no bound on elapsed time
    /// could tell a backoff that ran from a `sleep` that was deleted. With a
    /// known delay the lower bound is exact, and what the policy would have
    /// done with those attempt numbers is asserted beside it.
    #[tokio::test(start_paused = true)]
    async fn a_transient_error_reconnects_with_backoff() {
        let (events, step) = stream();
        let attempts: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
        let (listener, script, mut recorder, _stop) = listener_with_backoff(
            vec![
                Step::Fail(Status::unavailable("engine restarting")),
                Step::Fail(Status::unavailable("engine restarting")),
                step,
            ],
            {
                let attempts = Arc::clone(&attempts);
                move |attempt| {
                    attempts.lock().unwrap().push(attempt);
                    Duration::from_secs(u64::from(attempt) + 1)
                }
            },
        );

        let started = Instant::now();
        let waiter = waiting(&listener, "run-1");
        // The third connection is the one that stays open.
        recorder.ids(3).await;
        events
            .send(Ok(finished("run-1", "agent-run")))
            .await
            .unwrap();
        waited(waiter).await.expect("the run finished");

        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_secs(3),
            "{elapsed:?}: the loop must wait 1 s and then 2 s before reconnecting",
        );
        assert!(
            elapsed < Duration::from_secs(4),
            "{elapsed:?}: and no longer"
        );
        assert_eq!(
            *attempts.lock().unwrap(),
            [0, 1],
            "one backoff per reconnect, with a growing exponent",
        );
        // Which is what the real policy turns those attempt numbers into: the
        // delay is drawn from [0, cap], and the cap doubles.
        assert_eq!(stream_backoff_cap(0), Duration::from_secs(1));
        assert_eq!(stream_backoff_cap(1), Duration::from_secs(2));
        assert_eq!(script.calls(), 3);
    }

    /// A connection that delivered a result was healthy, whatever it did
    /// afterwards, so the run of unclassified failures starts over. Without
    /// that reset the tenth failure of the second stretch would fail every
    /// waiter. Mirrors the worker listener's
    /// `a_received_message_resets_the_failure_count`.
    #[tokio::test(start_paused = true)]
    async fn a_received_event_resets_the_other_failure_count() {
        fn odd(n: usize) -> Step {
            Step::Fail(Status::unknown(format!("odd failure {n}")))
        }

        // The tenth connection hands over run-1's result and then ends.
        let (delivering, delivering_step) = stream();
        delivering
            .send(Ok(finished("run-1", "agent-run")))
            .await
            .unwrap();
        drop(delivering);
        let (last_events, last_step) = stream();

        let mut steps: Vec<Step> = (0..9).map(odd).collect();
        steps.push(delivering_step);
        steps.extend((10..19).map(odd));
        steps.push(last_step);
        let (listener, script, mut recorder, _stop) = listener(steps);

        // Both wait from the start: with run-1 alone, the tenth connection
        // would go idle the moment it was answered, and going idle resets the
        // count too — which would prove nothing about the event.
        let one = waiting(&listener, "run-1");
        let two = waiting(&listener, "run-2");
        recorder.ids(2).await;
        last_events
            .send(Ok(finished("run-2", "agent-run")))
            .await
            .unwrap();

        assert_eq!(
            waited(one).await.expect("run-1 finished").workflow_run_id,
            "run-1",
        );
        // Eighteen failures in all, nine of them after the reset: the listener
        // must not have given up on the waiter that was still there.
        assert_eq!(
            waited(two).await.expect("run-2 finished").workflow_run_id,
            "run-2",
        );
        assert_eq!(script.calls(), 20);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fatal_status_fails_every_waiter_and_the_next_wait_reconnects() {
        let (first_events, first) = stream();
        let (second_events, second) = stream();
        let (listener, script, mut recorder, _stop) = listener(vec![first, second]);

        let one = waiting(&listener, "run-1");
        let two = waiting(&listener, "run-2");
        recorder.ids(2).await;

        first_events
            .send(Err(Status::unauthenticated("revoked")))
            .await
            .unwrap();

        for waiter in [one, two] {
            let error = waited(waiter).await.expect_err("a fatal stream error");
            let Error::ResultStream(status) = &error else {
                panic!("{error:?}")
            };
            assert_eq!(status.code(), Code::Unauthenticated);
            assert_eq!(status.message(), "revoked");
        }
        assert_eq!(
            script.calls(),
            1,
            "nothing is waited for, so nothing reopens"
        );

        // The run itself is unaffected: waiting again opens a new stream.
        let three = waiting(&listener, "run-3");
        assert_eq!(recorder.ids(1).await, [(1, "run-3".to_string())]);
        second_events
            .send(Ok(finished("run-3", "agent-run")))
            .await
            .unwrap();
        waited(three).await.expect("the run finished");
        assert_eq!(script.calls(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn ten_consecutive_other_failures_fail_the_waiters() {
        let steps = (0..10)
            .map(|n| Step::Fail(Status::unknown(format!("odd failure {n}"))))
            .collect();
        let (listener, script, _recorder, _stop) = listener(steps);

        let waiter = waiting(&listener, "run-1");

        let error = waited(waiter).await.expect_err("ten failures in a row");
        let Error::ResultStream(status) = &error else {
            panic!("{error:?}")
        };
        assert_eq!(status.code(), Code::Unknown);
        assert_eq!(status.message(), "odd failure 9");
        assert_eq!(script.calls(), 10);
    }

    #[tokio::test(start_paused = true)]
    async fn the_stream_closes_when_nobody_waits() {
        let (first_events, first) = stream();
        let (second_events, second) = stream();
        let (listener, script, mut recorder, _stop) = listener(vec![first, second]);

        let waiter = waiting(&listener, "run-1");
        assert_eq!(recorder.ids(1).await, [(0, "run-1".to_string())]);
        first_events
            .send(Ok(finished("run-1", "agent-run")))
            .await
            .unwrap();
        waited(waiter).await.expect("the run finished");

        assert_eq!(
            recorder.closed().await,
            0,
            "an idle client holds no subscription open",
        );

        let waiter = waiting(&listener, "run-2");
        assert_eq!(recorder.ids(1).await, [(1, "run-2".to_string())]);
        second_events
            .send(Ok(finished("run-2", "agent-run")))
            .await
            .unwrap();
        waited(waiter).await.expect("the run finished");
        assert_eq!(script.calls(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_wait_future_forgets_the_run() {
        let (first_events, first) = stream();
        let (second_events, second) = stream();
        let (listener, _script, mut recorder, _stop) = listener(vec![first, second]);

        let mut abandoned = Box::pin({
            let listener = listener.clone();
            async move { listener.wait("run-1".to_string()).await }
        });
        // One poll, which is what registers the waiter.
        poll_once(&mut abandoned).await;
        let kept = waiting(&listener, "run-2");
        assert_eq!(
            recorder.ids(2).await,
            [(0, "run-1".to_string()), (0, "run-2".to_string())]
        );

        drop(abandoned);
        drop(first_events);

        assert_eq!(recorder.ids(1).await, [(1, "run-2".to_string())]);
        second_events
            .send(Ok(finished("run-2", "agent-run")))
            .await
            .unwrap();
        waited(kept).await.expect("the run finished");
        // Both connections are closed by now — the first when the engine hung
        // up on it, the second once nothing was waited for any more — so every
        // id either of them was ever sent has been recorded.
        assert_eq!(recorder.closed().await, 0, "the one that was hung up on");
        assert_eq!(recorder.closed().await, 1, "and the one that answered");
        assert!(
            recorder.ids.try_recv().is_err(),
            "the abandoned run was subscribed to again",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_loop_ends_when_the_client_goes_away() {
        let (_events, step) = stream();
        let (listener, _script, mut recorder, stop) = listener(vec![step]);

        let waiter = waiting(&listener, "run-1");
        assert_eq!(recorder.ids(1).await, [(0, "run-1".to_string())]);

        // What dropping the last `Client` clone does.
        stop.cancel();

        assert_eq!(recorder.closed().await, 0);
        let error = waited(waiter).await.expect_err("nothing will answer now");
        assert!(matches!(error, Error::ResultStream(_)), "{error:?}");

        // And a wait that starts afterwards is refused rather than hung.
        let error = listener
            .wait("run-2".to_string())
            .await
            .expect_err("the listener has ended");
        assert!(matches!(error, Error::ResultStream(_)), "{error:?}");
    }
}
