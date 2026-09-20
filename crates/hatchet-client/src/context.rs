//! The context handed to a task handler.

use std::collections::HashMap;
use std::sync::Arc;

use hatchet_proto::root::AssignedAction;
use serde::Deserialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::Client;

/// What a running task knows about itself and can ask of the engine.
///
/// A handler receives its own context; cloning one is cheap and every clone
/// observes the same cancellation.
///
/// Pre-alpha: parent outputs, child spawning, and logging arrive later.
#[derive(Debug, Clone)]
pub struct Context {
    inner: Arc<Inner>,
}

/// The marker below is per field rather than on the whole struct: `payload`
/// and `cancel` are read today, and a blanket one would go on hiding a field
/// that stops being read later.
#[derive(Debug)]
struct Inner {
    // `action`, `worker_id` and `client` are what the context will answer from
    // once it can look things up (parent outputs, child runs, logging);
    // nothing in the worker reads them yet. `expect` rather than `allow`, so
    // the marker fails the build the moment it stops being true, and only
    // outside `cfg(test)` because the tests below read every one of them.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the context's own state, read from H6 on")
    )]
    action: AssignedAction,
    payload: ActionPayload,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the context's own state, read from H6 on")
    )]
    worker_id: String,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the context's own state, read from H6 on")
    )]
    client: Option<Client>,
    cancel: CancellationToken,
}

/// The engine's `action_payload`, as far as this SDK reads it today. Unknown
/// fields are ignored so a newer engine does not break a running worker.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(crate) struct ActionPayload {
    /// The task's own input.
    pub(crate) input: Value,
    /// Outputs of the parent tasks, by task name.
    pub(crate) parents: HashMap<String, Value>,
}

impl Context {
    /// Whether the engine has asked for this task to stop, or the worker is
    /// shutting down.
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancel.is_cancelled()
    }

    /// Completes once this task is cancelled; never completes otherwise.
    ///
    /// Long-running handlers should select on this so a cancelled run stops
    /// promptly — the worker never aborts a handler outright.
    pub async fn cancelled(&self) {
        self.inner.cancel.cancelled().await;
    }
}

/// What the worker and, from H6 on, the context's own methods read. The
/// accessors nothing calls yet are marked one by one, for the reason given on
/// [`Inner`]: `new` and `input` are called today.
impl Context {
    /// Builds the context for one assigned action. Fails, with an explanation,
    /// when the action's payload is not the JSON object the engine promises;
    /// the worker reports that as a failed task rather than dying.
    pub(crate) fn new(
        action: AssignedAction,
        worker_id: String,
        client: Option<Client>,
        cancel: CancellationToken,
    ) -> Result<Self, String> {
        let payload = parse_payload(&action.action_payload)?;
        Ok(Self {
            inner: Arc::new(Inner {
                action,
                payload,
                worker_id,
                client,
                cancel,
            }),
        })
    }

    /// The task's input, as the engine sent it.
    pub(crate) fn input(&self) -> &Value {
        &self.inner.payload.input
    }

    /// Outputs of the parent tasks, by task name.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the context's own accessors, used from H6 on")
    )]
    pub(crate) fn parents(&self) -> &HashMap<String, Value> {
        &self.inner.payload.parents
    }

    /// The action this task is running.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the context's own accessors, used from H6 on")
    )]
    pub(crate) fn action(&self) -> &AssignedAction {
        &self.inner.action
    }

    /// The id of the worker running this task.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the context's own accessors, used from H6 on")
    )]
    pub(crate) fn worker_id(&self) -> &str {
        &self.inner.worker_id
    }

    /// The client the worker was built from, when it has one.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the context's own accessors, used from H6 on")
    )]
    pub(crate) fn client(&self) -> Option<&Client> {
        self.inner.client.as_ref()
    }

    /// A context with nothing behind it, for exercising handlers in tests
    /// without a worker.
    #[cfg(test)]
    pub(crate) fn placeholder() -> Self {
        Self::new(
            AssignedAction::default(),
            String::new(),
            None,
            CancellationToken::new(),
        )
        .expect("an empty payload parses")
    }
}

/// An empty payload means an empty object: the engine sends `""` rather than
/// `"{}"` for actions that carry nothing.
fn parse_payload(raw: &str) -> Result<ActionPayload, String> {
    if raw.is_empty() {
        return Ok(ActionPayload::default());
    }
    serde_json::from_str(raw).map_err(|error| format!("could not read the action payload: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hatchet_proto::root::AssignedAction;
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    fn action_with_payload(payload: &str) -> AssignedAction {
        AssignedAction {
            action_payload: payload.to_string(),
            action_id: "pipeline:step".to_string(),
            ..AssignedAction::default()
        }
    }

    fn context_for(payload: &str, cancel: CancellationToken) -> Result<Context, String> {
        Context::new(
            action_with_payload(payload),
            "worker-1".to_string(),
            None,
            cancel,
        )
    }

    #[test]
    fn parses_input_and_parents_from_the_payload() {
        let payload = json!({
            "input": {"repo": "hatchet-rs"},
            "parents": {"fetch": {"count": 3}},
        })
        .to_string();
        let ctx = context_for(&payload, CancellationToken::new()).unwrap();
        assert_eq!(ctx.input(), &json!({"repo": "hatchet-rs"}));
        assert_eq!(ctx.parents().get("fetch"), Some(&json!({"count": 3})));
        assert_eq!(ctx.worker_id(), "worker-1");
        assert_eq!(ctx.action().action_id, "pipeline:step");
        assert!(ctx.client().is_none());
    }

    #[test]
    fn an_empty_payload_is_an_empty_object() {
        let ctx = context_for("", CancellationToken::new()).unwrap();
        assert_eq!(ctx.input(), &serde_json::Value::Null);
        assert!(ctx.parents().is_empty());
    }

    #[test]
    fn a_payload_that_is_not_json_is_an_error() {
        let error = context_for("not json at all", CancellationToken::new()).unwrap_err();
        assert!(error.contains("payload"), "{error}");
    }

    #[test]
    fn unknown_payload_fields_are_ignored() {
        let payload = json!({
            "input": 7,
            "triggers": ["cron"],
            "user_data": {"anything": true},
        })
        .to_string();
        let ctx = context_for(&payload, CancellationToken::new()).unwrap();
        assert_eq!(ctx.input(), &json!(7));
        assert!(ctx.parents().is_empty());
    }

    #[tokio::test]
    async fn cancellation_is_observable() {
        let cancel = CancellationToken::new();
        let ctx = context_for("", cancel.clone()).unwrap();
        assert!(!ctx.is_cancelled());
        let clone = ctx.clone();
        let waiting = tokio::spawn(async move {
            clone.cancelled().await;
            clone.is_cancelled()
        });
        cancel.cancel();
        assert!(waiting.await.unwrap());
        assert!(ctx.is_cancelled());
        // Awaiting an already-cancelled context returns at once.
        ctx.cancelled().await;
    }
}
