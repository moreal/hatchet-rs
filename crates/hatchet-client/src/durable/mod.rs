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

use crate::{Error, TaskError};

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
}
