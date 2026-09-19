//! The error a task handler returns.

use std::fmt;

/// Why a task run failed, and whether Hatchet should retry it.
///
/// Any `std::error::Error` converts into a retryable `TaskError`, so `?`
/// works inside handlers. Use [`TaskError::non_retryable`] when retrying
/// cannot help.
///
/// `TaskError` deliberately does not implement `std::error::Error`: that
/// would conflict with the blanket `From` conversion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskError {
    message: String,
    retryable: bool,
}

impl TaskError {
    /// A failure Hatchet may retry, if the task has retries left.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
        }
    }

    /// A failure Hatchet must not retry.
    pub fn non_retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
        }
    }

    /// The message reported to the engine.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Whether Hatchet may retry the task.
    pub fn is_retryable(&self) -> bool {
        self.retryable
    }
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl<E: std::error::Error> From<E> for TaskError {
    fn from(error: E) -> Self {
        Self::new(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_errors_are_retryable() {
        let error = TaskError::new("flaky network");
        assert!(error.is_retryable());
        assert_eq!(error.message(), "flaky network");
        assert_eq!(error.to_string(), "flaky network");
    }

    #[test]
    fn non_retryable_errors_say_so() {
        let error = TaskError::non_retryable("bad input");
        assert!(!error.is_retryable());
        assert_eq!(error.message(), "bad input");
    }

    #[test]
    fn question_mark_converts_any_std_error_into_a_retryable_task_error() {
        fn parse() -> Result<i32, TaskError> {
            Ok("not a number".parse::<i32>()?)
        }
        let error = parse().unwrap_err();
        assert!(error.is_retryable());
        assert!(error.message().contains("invalid digit"), "{error}");
    }
}
