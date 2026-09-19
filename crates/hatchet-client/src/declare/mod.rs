//! Declaring tasks and workflows, and mapping them to the registration
//! request the engine expects.

mod options;
mod task;

use std::time::Duration;

pub use options::{
    Concurrency, ConcurrencyLimitStrategy, DesiredLabel, LabelValue, Priority, RateLimit,
};
#[allow(unused_imports)] // Used by the request mapping (next task).
pub(crate) use task::{ErasedHandler, TaskDef, TaskOptions, WorkflowOptions};
pub use task::{Task, TaskBuilder};

/// The engine takes timeouts as whole seconds with an `s` suffix.
#[allow(dead_code)] // Used by the request mapping in the next task.
pub(crate) fn timeout_string(timeout: Duration) -> String {
    format!("{}s", timeout.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn timeouts_are_whole_seconds_with_an_s_suffix() {
        assert_eq!(timeout_string(Duration::from_secs(2 * 3600)), "7200s");
        assert_eq!(timeout_string(Duration::from_millis(1500)), "1s");
        assert_eq!(timeout_string(Duration::ZERO), "0s");
    }
}
