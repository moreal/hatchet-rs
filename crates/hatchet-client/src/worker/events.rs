//! Assembling the `StepActionEvent`s a worker reports for a run.
//!
//! Pure functions: everything the engine needs to match a report to its run
//! is copied from the action that asked for it, so a report can be built
//! without holding any of the run's state.

use std::time::SystemTime;

use hatchet_proto::prost_types::Timestamp;
use hatchet_proto::root::{AssignedAction, StepActionEvent, StepActionEventType};
use serde_json::Value;

use crate::TaskError;

/// The run has begun. The engine wants no payload with it.
pub(crate) fn started(action: &AssignedAction, worker_id: &str) -> StepActionEvent {
    event(
        action,
        worker_id,
        StepActionEventType::StepEventTypeStarted,
        String::new(),
        None,
    )
}

/// The run succeeded; the payload is the task's output as JSON.
pub(crate) fn completed(
    action: &AssignedAction,
    worker_id: &str,
    output: &Value,
) -> StepActionEvent {
    event(
        action,
        worker_id,
        StepActionEventType::StepEventTypeCompleted,
        output.to_string(),
        None,
    )
}

/// The run failed; the payload is the message, encoded as a JSON string.
///
/// `should_not_retry` is only ever `Some(true)`: the engine reads the absent
/// flag as "retry as configured", and saying `Some(false)` would be a claim
/// this SDK has no business making.
pub(crate) fn failed(
    action: &AssignedAction,
    worker_id: &str,
    error: &TaskError,
) -> StepActionEvent {
    event(
        action,
        worker_id,
        StepActionEventType::StepEventTypeFailed,
        Value::String(error.message().to_string()).to_string(),
        (!error.is_retryable()).then_some(true),
    )
}

fn event(
    action: &AssignedAction,
    worker_id: &str,
    event_type: StepActionEventType,
    event_payload: String,
    should_not_retry: Option<bool>,
) -> StepActionEvent {
    StepActionEvent {
        worker_id: worker_id.to_string(),
        job_id: action.job_id.clone(),
        job_run_id: action.job_run_id.clone(),
        task_id: action.task_id.clone(),
        task_run_external_id: action.task_run_external_id.clone(),
        action_id: action.action_id.clone(),
        // The engine stamps its own receipt time too; this is when the worker
        // saw it happen.
        event_timestamp: Some(Timestamp::from(SystemTime::now())),
        event_type: event_type as i32,
        event_payload,
        // Reporting the attempt the engine asked for keeps a late report from
        // being attributed to a newer attempt.
        retry_count: Some(action.retry_count),
        should_not_retry,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// An action with every id field the engine expects back, so a report
    /// that drops one is visible.
    fn action() -> AssignedAction {
        AssignedAction {
            job_id: "job-1".to_string(),
            job_run_id: "job-run-1".to_string(),
            task_id: "task-1".to_string(),
            task_run_external_id: "run-1".to_string(),
            action_id: "pipeline:build".to_string(),
            retry_count: 2,
            ..AssignedAction::default()
        }
    }

    #[test]
    fn started_copies_the_ids_and_has_an_empty_payload() {
        let event = started(&action(), "worker-1");

        assert_eq!(
            event.event_type,
            StepActionEventType::StepEventTypeStarted as i32
        );
        assert_eq!(event.worker_id, "worker-1");
        assert_eq!(event.job_id, "job-1");
        assert_eq!(event.job_run_id, "job-run-1");
        assert_eq!(event.task_id, "task-1");
        assert_eq!(event.task_run_external_id, "run-1");
        assert_eq!(event.action_id, "pipeline:build");
        assert_eq!(event.retry_count, Some(2));
        assert_eq!(event.should_not_retry, None);
        assert!(event.event_timestamp.is_some());
        assert_eq!(event.event_payload, "");
    }

    #[test]
    fn completed_carries_the_output_as_json() {
        let event = completed(&action(), "worker-1", &json!({"pr": null}));

        assert_eq!(
            event.event_type,
            StepActionEventType::StepEventTypeCompleted as i32
        );
        assert_eq!(event.event_payload, r#"{"pr":null}"#);
        assert_eq!(event.task_run_external_id, "run-1");
        assert_eq!(event.retry_count, Some(2));
        assert_eq!(event.should_not_retry, None);
        assert!(event.event_timestamp.is_some());
    }

    #[test]
    fn failed_encodes_the_message_as_a_json_string() {
        let event = failed(&action(), "worker-1", &TaskError::new("bad \"thing\""));

        assert_eq!(
            event.event_type,
            StepActionEventType::StepEventTypeFailed as i32
        );
        assert_eq!(event.event_payload, "\"bad \\\"thing\\\"\"");
        assert_eq!(event.should_not_retry, None);
        assert_eq!(event.task_run_external_id, "run-1");
        assert_eq!(event.retry_count, Some(2));
        assert!(event.event_timestamp.is_some());
    }

    /// A blank message is how the *engine* records a task it cancelled, and
    /// the client side tells a cancellation from a failure by exactly that
    /// shape (`crate::runs::cancelled_shape`). Encoding the message as a JSON
    /// string is what keeps the two apart: a failure with nothing to say goes
    /// out as `"\"\""`, which is not blank, so it is never mistaken for
    /// someone's decision to stop the run. Pinned here because that safety
    /// now rests on it.
    #[test]
    fn a_blank_failure_message_is_never_sent_blank() {
        for blank in ["", "   ", "\n"] {
            let event = failed(&action(), "worker-1", &TaskError::new(blank));
            assert_eq!(
                event.event_payload,
                Value::String(blank.to_string()).to_string(),
                "{blank:?}"
            );
            assert!(
                !event.event_payload.trim().is_empty(),
                "a blank message must not go out blank: {:?}",
                event.event_payload
            );
        }
        assert_eq!(
            failed(&action(), "worker-1", &TaskError::new("")).event_payload,
            "\"\"",
        );
    }

    #[test]
    fn non_retryable_failures_say_so() {
        let event = failed(
            &action(),
            "worker-1",
            &TaskError::non_retryable("no point trying again"),
        );

        assert_eq!(
            event.event_type,
            StepActionEventType::StepEventTypeFailed as i32
        );
        assert_eq!(event.should_not_retry, Some(true));
        assert_eq!(event.event_payload, "\"no point trying again\"");
    }
}
