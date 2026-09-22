//! Durable tasks: the `V1Dispatcher.DurableTask` stream and the handler-facing
//! pieces built on it.
//!
//! A durable task's handler is re-executed from the top every time the engine
//! assigns the task — after a worker dies, say — but the durable steps it
//! already got through are *not* waited for again: the engine keeps an event
//! log per run and replays the entries this attempt reaches in the same order.
//! All the SDK guarantees is that it makes **the same requests in the same
//! order**; diverging from the log is
//! [`Error::Nondeterminism`](crate::Error::Nondeterminism), and that failure is
//! not retried.

pub(crate) mod stream;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::declare::condition::to_durable_proto;
use crate::durable::stream::DurableStream;
use crate::{Condition, ConditionSet, Context, Error, TaskError};

/// How a durable failure reaches the engine.
///
/// The blanket `From<E: std::error::Error> for TaskError` makes every `?`
/// retryable, which would be wrong for exactly one case: a run that diverged
/// from its event log fails the same way however often it is retried, so it is
/// reported with `should_not_retry`.
pub(crate) fn task_error(error: Error) -> TaskError {
    match error {
        Error::Nondeterminism { .. } => TaskError::non_retryable(error.to_string()),
        other => TaskError::new(other.to_string()),
    }
}

/// One assignment of one durable task run: the stream it talks to, which
/// attempt it is, and the two pieces of per-attempt state the durable
/// operations keep.
///
/// Built by the runner when it dispatches a durable action, and reachable only
/// through a [`DurableContext`].
pub(crate) struct DurableInvocation {
    stream: DurableStream,
    /// `AssignedAction.task_run_external_id`: the durable task run the engine
    /// keeps an event log for.
    task_id: String,
    /// `AssignedAction.durable_task_invocation_count`, never below 1.
    invocation_count: i32,
    /// Held across "queue the request, wait for its ack".
    ///
    /// The engine's ack names only `(task, invocation)`, so two requests in
    /// flight for one invocation could not be told apart — and the node ids
    /// would be handed out in whichever order won the race, which the next
    /// attempt could not repeat.
    sending: tokio::sync::Mutex<()>,
    /// The memo values this attempt has already seen, by key. The engine makes
    /// a fresh log entry for every `memo` request, even for a key it was asked
    /// about a moment ago, so asking twice would leave the attempts unable to
    /// match: this is the dedup.
    memos: Mutex<HashMap<String, Vec<u8>>>,
}

impl DurableInvocation {
    pub(crate) fn new(stream: DurableStream, task_id: String, invocation_count: i32) -> Self {
        Self {
            stream,
            task_id,
            invocation_count,
            sending: tokio::sync::Mutex::new(()),
            memos: Mutex::new(HashMap::new()),
        }
    }

    /// The value this attempt already has for `key`, if it has one.
    fn cached(&self, key: &str) -> Option<Vec<u8>> {
        self.memos
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }

    /// Remembers `payload` as this attempt's value for `key`.
    fn remember(&self, key: &str, payload: &[u8]) {
        self.memos
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.to_string(), payload.to_vec());
    }
}

/// The context a durable task's handler is given.
///
/// Everything a [`Context`] can do — it derefs to one — plus the durable
/// operations. Only
/// [`TaskBuilder::durable_handler`](crate::TaskBuilder::durable_handler) can
/// produce one, so an ordinary handler cannot reach them by accident.
///
/// # Determinism
///
/// A durable handler is re-run **from the top** every time its task is
/// assigned again: the SDK skips nothing. What makes that cheap is the
/// engine's event log — every durable step this attempt reaches is answered
/// from the log if the previous attempt already got through it, so a sleep
/// that is over returns at once and a memo that was computed comes back with
/// its recorded value.
///
/// The bargain is that the handler must reach the same durable operations in
/// the same order on every attempt. Diverge from the log and the engine
/// answers [`Error::Nondeterminism`](crate::Error::Nondeterminism), which
/// fails the run **without a retry**. So:
///
/// * anything that must not be recomputed — a payment, a random number, the
///   clock — goes through [`memo`](Self::memo) or [`now`](Self::now);
/// * never branch on [`invocation_count`](Self::invocation_count) or on
///   [`retry_count`](Context::retry_count);
/// * never cut a durable wait short with `tokio::time::timeout` or a
///   `select!` arm that goes somewhere else — express the alternative as a
///   condition of the wait itself
///   ([`wait_for`](Self::wait_for) with [`any_of`](crate::any_of)).
///
/// A durable request is also **irreversible the moment it is queued**:
/// dropping the future that was waiting for it does not un-make the engine's
/// log entry.
///
/// # Cancellation
///
/// A durable wait ends with an error as soon as the run is cancelled — by the
/// engine, by an eviction, or by a worker shutting down — so a handler parked
/// on the engine stops rather than standing there. That failure is not
/// reported: a cancelled run belongs to the engine, and the worker suppresses
/// its terminal event exactly as it does for an ordinary one.
#[derive(Clone)]
pub struct DurableContext {
    context: Context,
    durable: Arc<DurableInvocation>,
}

/// As thin as [`Context`]'s, and for the same reason: a durable handler's
/// input and metadata are no more printable than an ordinary one's.
impl std::fmt::Debug for DurableContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurableContext")
            .field("task_run_id", &self.context.task_run_id())
            .field("invocation_count", &self.durable.invocation_count)
            .finish_non_exhaustive()
    }
}

impl std::ops::Deref for DurableContext {
    type Target = Context;

    fn deref(&self) -> &Context {
        &self.context
    }
}

impl DurableContext {
    /// Wraps the context the runner built for a durable action.
    ///
    /// Fails when there is no durable invocation attached, which is a worker
    /// bug rather than a user error — so it is reported as a failed run rather
    /// than panicked on.
    pub(crate) fn attach(context: Context) -> Result<Self, TaskError> {
        let durable = context.durable().cloned().ok_or_else(|| {
            TaskError::non_retryable(
                "this task is declared durable, but the action it was given carries no durable \
                 invocation; the worker has no durable stream",
            )
        })?;
        Ok(Self { context, durable })
    }

    /// Which attempt at this task run is executing.
    ///
    /// `1` on the first, and one more each time the engine assigns the task
    /// again — after an eviction, or a worker that went away. Useful in a log
    /// line; **never branch on it**, or the attempts stop matching each other.
    #[must_use]
    pub fn invocation_count(&self) -> i32 {
        self.durable.invocation_count
    }

    /// Waits `duration` on the engine, not on this worker.
    ///
    /// The wait survives a worker that dies: the engine records it in the
    /// task run's event log, so the task is assigned again and the handler
    /// re-runs with this sleep answered as soon as it is reached — the
    /// remaining time is not restarted.
    ///
    /// Sleeps under a second are not dependable: the engine polls, and a
    /// six-second sleep was measured completing between 6.3 and 7.5 seconds
    /// after the request on both supported engines. Prefer a few seconds or
    /// more.
    ///
    /// # Errors
    ///
    /// [`TaskError`], non-retryable when the engine answers
    /// [`Error::Nondeterminism`] — this attempt reached a different durable
    /// step than the log records, and retrying would reach the same one.
    /// Retryable for anything else: a stream that ended, an ack that never
    /// came, an eviction.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use hatchet_client::TaskBuilder;
    /// let wait = TaskBuilder::<(), ()>::new("wait")
    ///     .durable_handler(|ctx, _input| async move {
    ///         ctx.sleep_for(Duration::from_secs(60)).await?;
    ///         Ok(())
    ///     });
    /// # let _ = wait;
    /// ```
    pub async fn sleep_for(&self, duration: Duration) -> Result<(), TaskError> {
        self.wait(Condition::sleep(duration).into(), None).await?;
        Ok(())
    }

    /// Waits for an event pushed under `key`, namespaced exactly as
    /// [`EventsClient::push`](crate::EventsClient::push) namespaces it, and
    /// hands back what was pushed.
    ///
    /// Unlike a task condition — which the engine answers with nothing but the
    /// fact that it matched — a durable event wait carries the event's body,
    /// measured on both supported engines.
    ///
    /// # Errors
    ///
    /// [`TaskError`], on the same terms as [`sleep_for`](Self::sleep_for).
    /// Also an error when the engine completed the wait with no match at all,
    /// which would otherwise be an empty [`DurableEvent`] the handler could
    /// not tell from a real one.
    ///
    /// ```
    /// # use hatchet_client::TaskBuilder;
    /// let approve = TaskBuilder::<(), String>::new("approve")
    ///     .durable_handler(|ctx, _input| async move {
    ///         let event = ctx.wait_for_event("approval.granted").await?;
    ///         Ok(event.payload.to_string())
    ///     });
    /// # let _ = approve;
    /// ```
    pub async fn wait_for_event(&self, key: &str) -> Result<DurableEvent, TaskError> {
        let matched = self.wait(Condition::on_event(key).into(), None).await?;
        matched.into_iter().next().ok_or_else(|| {
            TaskError::new(format!(
                "the engine completed the durable wait for the event `{key}` without naming \
                 what matched"
            ))
        })
    }

    /// Waits for `conditions` — a sleep, an event, or an
    /// [`any_of`](crate::any_of) of them.
    ///
    /// Everything given must be satisfied; the matches come back in
    /// readable-key order, which is stable from attempt to attempt. A
    /// [`Condition::parent`](crate::Condition::parent) cannot be waited for
    /// here: the engine takes only sleeps and events on a durable wait.
    ///
    /// # Errors
    ///
    /// [`TaskError`], on the same terms as [`sleep_for`](Self::sleep_for), and
    /// non-retryable when the conditions themselves cannot be sent — no
    /// condition at all, a parent condition, or two conditions sharing a
    /// readable key (the engine indexes the result by that key, so one of the
    /// matches would be lost).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use hatchet_client::{Condition, TaskBuilder, any_of};
    /// let approve = TaskBuilder::<(), bool>::new("approve")
    ///     .durable_handler(|ctx, _input| async move {
    ///         // Whoever gets there first: the reviewer, or the deadline.
    ///         let matched = ctx
    ///             .wait_for(any_of([
    ///                 Condition::on_event("approval.granted"),
    ///                 Condition::sleep(Duration::from_secs(24 * 3600)),
    ///             ]))
    ///             .await?;
    ///         Ok(matched.iter().any(|event| event.key == "approval.granted"))
    ///     });
    /// # let _ = approve;
    /// ```
    pub async fn wait_for(
        &self,
        conditions: impl Into<ConditionSet>,
    ) -> Result<Vec<DurableEvent>, TaskError> {
        self.wait(conditions.into(), None).await
    }

    /// [`wait_for`](Self::wait_for) with a label the dashboard shows beside
    /// the wait, e.g. `"Waiting for payment confirmation"`.
    ///
    /// The label is a Python-SDK feature: the official Go SDK always sends an
    /// empty one (`pkg/worker/context.go:1207`). Both supported engines accept
    /// a filled one; what the dashboard does with it was not observed from
    /// here.
    ///
    /// # Errors
    ///
    /// The same as [`wait_for`](Self::wait_for).
    pub async fn wait_for_labeled(
        &self,
        label: &str,
        conditions: impl Into<ConditionSet>,
    ) -> Result<Vec<DurableEvent>, TaskError> {
        self.wait(conditions.into(), Some(label)).await
    }

    /// Waits until `at`, using [`now`](Self::now) as the clock so this
    /// attempt and its replays agree on how long is left.
    ///
    /// A deadline that has already passed sends nothing at all and returns —
    /// the same as the official Go SDK
    /// (`pkg/worker/context.go:1352-1362`). That branch is safe to replay
    /// because it depends only on the memoised `now`: every attempt reads the
    /// same clock and so takes the same path.
    ///
    /// # Errors
    ///
    /// [`TaskError`], on the same terms as [`sleep_for`](Self::sleep_for).
    /// The memo behind [`now`](Self::now) may fail the same way.
    pub async fn sleep_until(&self, at: SystemTime) -> Result<(), TaskError> {
        let now = self.now().await?;
        match at.duration_since(now) {
            Ok(remaining) if !remaining.is_zero() => self.sleep_for(remaining).await,
            // Already past, so there is nothing to wait for.
            _ => Ok(()),
        }
    }

    /// Computes a value once per task run, however often the handler is
    /// re-run.
    ///
    /// The engine is asked about `key` first. If it has a value recorded —
    /// because an earlier attempt computed one — that value comes back and
    /// **`f` is not called**; otherwise `f` runs and its result is recorded
    /// for the attempts that follow. Asking for the same key twice in one
    /// attempt is answered from memory, so it makes one log entry rather than
    /// two (the engine makes a fresh entry per request, so a second one would
    /// leave the attempts unable to match).
    ///
    /// This is where anything that cannot be repeated belongs: charging a
    /// card, drawing a random number, reading the clock (see
    /// [`now`](Self::now)), calling an API that is not idempotent. A value is
    /// recorded **per task run**, not per workflow: two tasks cannot share a
    /// memo.
    ///
    /// The key is sent as bytes exactly as written, as the official Go SDK
    /// sends it (`pkg/worker/context.go:1285`; the Python SDK hashes the
    /// arguments instead), and must be unique within the task.
    ///
    /// Recording the computed value is fire and forget, as in both official
    /// SDKs: a notification that does not reach the engine costs a
    /// recomputation on the next attempt, not correctness.
    ///
    /// # Errors
    ///
    /// [`TaskError`], on the same terms as [`sleep_for`](Self::sleep_for),
    /// plus whatever `f` itself returns, and non-retryable when the value
    /// cannot be serialized or the recorded one does not deserialize into `T`.
    ///
    /// ```
    /// # use hatchet_client::TaskBuilder;
    /// # use serde_json::Value;
    /// let charge = TaskBuilder::<Value, Value>::new("charge")
    ///     .durable_handler(|ctx, _input| async move {
    ///         let receipt: String = ctx
    ///             .memo("charge-the-card", || async { Ok("receipt-1".to_string()) })
    ///             .await?;
    ///         Ok(Value::String(receipt))
    ///     });
    /// # let _ = charge;
    /// ```
    pub async fn memo<T, F, Fut>(&self, key: &str, f: F) -> Result<T, TaskError>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, TaskError>>,
    {
        // 1. This attempt's own cache: one log entry per key, however many
        //    calls. The engine has no dedup of its own — asking twice was
        //    measured making a second node on both supported engines.
        if let Some(cached) = self.durable.cached(key) {
            return decode(key, &cached);
        }
        // 2. Ask the engine. One durable request at a time per invocation.
        let ack = {
            let _sending = self.durable.sending.lock().await;
            self.durable
                .stream
                .send_memo(
                    self.durable.task_id.clone(),
                    self.durable.invocation_count,
                    key,
                    None,
                )
                .await
        }
        .map_err(task_error)?;
        // 3. The engine already has it: nothing is computed, and `f` is
        //    dropped un-called.
        if let Some(recorded) = ack.existing {
            self.durable.remember(key, &recorded);
            return decode(key, &recorded);
        }
        // 4. It does not: compute, remember locally, and tell the engine.
        let value = f().await?;
        let payload = serde_json::to_vec(&value).map_err(|error| {
            TaskError::non_retryable(format!(
                "the memo `{key}` could not be serialized to JSON: {error}"
            ))
        })?;
        self.durable.remember(key, &payload);
        self.durable
            .stream
            .send_complete_memo(ack.reference, key, payload);
        Ok(value)
    }

    /// The current time, fixed for this task run.
    ///
    /// A replayed attempt gets the time the **first** attempt read, so a
    /// deadline computed from it does not move. Memoised under the key
    /// `__now__` — the official Go SDK's key
    /// (`pkg/worker/context.go:1332-1334`) — which is therefore reserved.
    ///
    /// The recorded value is `serde`'s own encoding of [`SystemTime`]
    /// (`{"secs_since_epoch": …, "nanos_since_epoch": …}`). Nothing else reads
    /// it, so there is no cross-SDK compatibility to keep.
    ///
    /// # Errors
    ///
    /// [`TaskError`], on the same terms as [`memo`](Self::memo).
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use hatchet_client::TaskBuilder;
    /// let deadline = TaskBuilder::<(), ()>::new("deadline")
    ///     .durable_handler(|ctx, _input| async move {
    ///         // The same instant on every attempt, so the deadline is fixed.
    ///         let started = ctx.now().await?;
    ///         ctx.sleep_until(started + Duration::from_secs(3600)).await?;
    ///         Ok(())
    ///     });
    /// # let _ = deadline;
    /// ```
    pub async fn now(&self) -> Result<SystemTime, TaskError> {
        self.memo(NOW_KEY, || async { Ok(SystemTime::now()) }).await
    }

    /// The one path every durable wait takes.
    async fn wait(
        &self,
        conditions: ConditionSet,
        label: Option<&str>,
    ) -> Result<Vec<DurableEvent>, TaskError> {
        let namespace = self.namespace()?;
        let conditions =
            to_durable_proto(&namespace, &conditions).map_err(TaskError::non_retryable)?;
        // One durable request at a time per invocation: the engine's ack
        // carries only `(task, invocation)` to route by, so two in flight
        // would race for one slot — and their node ids would be handed out in
        // whichever order won, which the next attempt could not repeat. The
        // lock is given up as soon as the engine has named the entry; waiting
        // for that entry to *complete* happens outside it, so several waits
        // can be outstanding at once.
        let reference = {
            let _sending = self.durable.sending.lock().await;
            self.durable
                .stream
                .send_wait_for(
                    self.durable.task_id.clone(),
                    self.durable.invocation_count,
                    conditions,
                    label.map(str::to_string),
                )
                .await
        }
        .map_err(task_error)?;
        // A cancelled run wakes out of its wait rather than standing there
        // until the worker's drain drops it. The stream's own eviction
        // handling fails the waits it can find, but a wait registered in the
        // moment *between* the ack and here would not be among them — and a
        // run cancelled from the engine or by a shutdown has no eviction at
        // all. Either way the run is over and its terminal event is
        // suppressed, so ending the wait takes nothing away.
        let payload = tokio::select! {
            () = self.context.cancelled() => {
                return Err(TaskError::new(
                    "the run was cancelled while it waited on the engine",
                ));
            }
            payload = self.durable.stream.wait_for_entry(reference) => payload,
        }
        .map_err(task_error)?;
        Ok(matches(&payload))
    }

    /// The namespace this worker's client applies to event keys.
    fn namespace(&self) -> Result<String, TaskError> {
        Ok(self
            .context
            .client()
            .ok_or_else(|| {
                TaskError::non_retryable(
                    "a durable wait talks to the engine, and this context was built without a \
                     connection to one",
                )
            })?
            .config()
            .namespace()
            .to_string())
    }
}

/// The memo key [`DurableContext::now`] uses, as the official Go SDK spells
/// it. Reserved: a handler that memoises under it would fight the clock.
const NOW_KEY: &str = "__now__";

/// One recorded memo value, as the handler's own type.
fn decode<T: DeserializeOwned>(key: &str, payload: &[u8]) -> Result<T, TaskError> {
    serde_json::from_slice(payload).map_err(|error| {
        TaskError::non_retryable(format!(
            "the value recorded for the memo `{key}` does not match the type it was asked for: \
             {error}"
        ))
    })
}

/// One condition that was satisfied, and what satisfied it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableEvent {
    /// The condition's readable key: the event key as asked for — *before*
    /// namespacing, which is how the engine echoes it back — or
    /// `sleep:<n>ms` for a sleep, or whatever
    /// [`Condition::readable_key`](crate::Condition::readable_key) set.
    ///
    /// Empty when the engine answered in a shape this SDK does not recognise;
    /// `payload` then holds the whole answer, so nothing is lost.
    pub key: String,
    /// What the engine recorded for that match: the event's payload, exactly
    /// as it was pushed. A sleep is answered with the engine's own note
    /// (`{"sleep_duration": "6000ms"}` on both supported engines).
    pub payload: Value,
}

/// The matches in one completed durable wait.
///
/// The engine answers with `{"<Action>": {"<readable key>": [payload, …]}}` —
/// the outer key is the condition action (`CREATE`), which the SDK does not
/// need. Anything that does not have that shape is handed back whole under an
/// empty key rather than dropped: a newer engine that changes the wrapping
/// must not silently lose the handler's answer.
///
/// The matches are sorted by key, so the same answer always reaches the
/// handler in the same order.
fn matches(payload: &[u8]) -> Vec<DurableEvent> {
    let whole = |payload: Value| {
        vec![DurableEvent {
            key: String::new(),
            payload,
        }]
    };

    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        return whole(Value::String(String::from_utf8_lossy(payload).into_owned()));
    };
    let Some(inner) = unwrap_action(&value) else {
        return whole(value);
    };
    let mut keys: Vec<&String> = inner.keys().collect();
    keys.sort();
    let mut events = Vec::new();
    for key in keys {
        match &inner[key] {
            // The usual shape: one entry per thing that matched this key.
            Value::Array(payloads) if !payloads.is_empty() => {
                events.extend(payloads.iter().map(|payload| DurableEvent {
                    key: key.clone(),
                    payload: payload.clone(),
                }));
            }
            // It matched, but the engine recorded nothing for it.
            Value::Array(_) => events.push(DurableEvent {
                key: key.clone(),
                payload: Value::Object(Map::new()),
            }),
            other => events.push(DurableEvent {
                key: key.clone(),
                payload: other.clone(),
            }),
        }
    }
    events
}

/// The `{"<readable key>": …}` map inside the action envelope, or `None` when
/// the answer is not one.
///
/// The envelope's key is matched by *shape* rather than by the name `CREATE`:
/// the SDK does not need which action it was, and an engine that renamed it
/// would otherwise cost every handler its answer.
fn unwrap_action(value: &Value) -> Option<&Map<String, Value>> {
    let outer = value.as_object()?;
    if outer.len() != 1 {
        return None;
    }
    outer.values().next()?.as_object()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_diverged_run_is_never_retried() {
        let error = task_error(Error::Nondeterminism {
            task_run_id: "run-1".to_string(),
            invocation_count: 2,
            node_id: 3,
            message: "expected: sleep(10m0s)\n  received: memo".to_string(),
        });
        assert!(!error.is_retryable());
        assert!(
            error.message().contains("received: memo"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn every_other_durable_failure_may_be_retried() {
        let error = task_error(Error::Grpc(Box::new(tonic::Status::unavailable(
            "engine restarting",
        ))));
        assert!(error.is_retryable());
    }

    fn event(key: &str, payload: Value) -> DurableEvent {
        DurableEvent {
            key: key.to_string(),
            payload,
        }
    }

    #[test]
    fn a_completion_is_unwrapped_out_of_its_action_envelope() {
        // The shape both supported engines were measured sending for a sleep.
        assert_eq!(
            matches(br#"{"CREATE":{"sleep:6000ms":[{"sleep_duration":"6000ms"}]}}"#),
            [event(
                "sleep:6000ms",
                serde_json::json!({"sleep_duration": "6000ms"})
            )]
        );
        // …and for an event, whose body comes back verbatim.
        assert_eq!(
            matches(br#"{"CREATE":{"approve":[{"by":"ops","amount":42}]}}"#),
            [event(
                "approve",
                serde_json::json!({"by": "ops", "amount": 42})
            )]
        );
    }

    #[test]
    fn several_matches_come_back_in_key_order() {
        let matched = matches(br#"{"CREATE":{"go":[{"n":1}],"sleep:5000ms":[{}],"halt":[{}]}}"#);
        let keys: Vec<&str> = matched.iter().map(|event| event.key.as_str()).collect();
        assert_eq!(keys, ["go", "halt", "sleep:5000ms"]);
    }

    #[test]
    fn a_key_with_several_payloads_keeps_every_one_of_them() {
        assert_eq!(
            matches(br#"{"CREATE":{"go":[{"n":1},{"n":2}]}}"#),
            [
                event("go", serde_json::json!({"n": 1})),
                event("go", serde_json::json!({"n": 2})),
            ]
        );
    }

    #[test]
    fn an_empty_envelope_matches_nothing() {
        assert!(matches(br#"{"CREATE":{}}"#).is_empty());
        // A key the engine recorded nothing for still counts as a match.
        assert_eq!(
            matches(br#"{"CREATE":{"go":[]}}"#),
            [event("go", serde_json::json!({}))]
        );
    }

    #[test]
    fn an_answer_in_an_unknown_shape_is_handed_back_whole_rather_than_dropped() {
        // Two envelopes, a bare array, a scalar: none of them is the shape
        // this SDK knows, and none of them may cost the handler its answer.
        for raw in [
            br#"{"CREATE":{"go":[{}]},"QUEUE":{"x":[{}]}}"#.as_slice(),
            br#"["go"]"#.as_slice(),
            br#"42"#.as_slice(),
            br#"{"go":["ok"]}"#.as_slice(),
        ] {
            let matched = matches(raw);
            assert_eq!(matched.len(), 1, "{}", String::from_utf8_lossy(raw));
            assert_eq!(matched[0].key, "");
            assert_eq!(
                matched[0].payload,
                serde_json::from_slice::<Value>(raw).unwrap()
            );
        }
    }

    #[test]
    fn bytes_that_are_not_json_are_handed_back_as_text() {
        let matched = matches(b"not json at all");
        assert_eq!(
            matched,
            [event("", Value::String("not json at all".into()))]
        );
    }
}
