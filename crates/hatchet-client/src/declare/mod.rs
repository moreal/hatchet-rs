//! Declaring tasks and workflows, and mapping them to the registration
//! request the engine expects.

mod options;
mod task;
mod workflow;

use std::time::Duration;

pub use options::{
    Concurrency, ConcurrencyLimitStrategy, DesiredLabel, LabelValue, Priority, RateLimit,
};
#[allow(unused_imports)] // Used by the worker (H5).
pub(crate) use task::{ErasedHandler, TaskDef, TaskOptions, WorkflowOptions};
pub use task::{Task, TaskBuilder};
pub use workflow::{Register, Workflow};

use crate::config::namespace;

/// The engine takes timeouts as whole seconds with an `s` suffix.
#[allow(dead_code)] // Used by the worker (H5).
pub(crate) fn timeout_string(timeout: Duration) -> String {
    format!("{}s", timeout.as_secs())
}

/// The workflow name as the engine knows it: lowercased, then prefixed with
/// the namespace unless it already carries it.
#[allow(dead_code)] // Used by the worker (H5).
pub(crate) fn wire_name(namespace: &str, name: &str) -> String {
    namespace::apply(namespace, &name.to_lowercase())
}

/// `lower(<workflow>:<task>)`.
#[allow(dead_code)] // Used by the worker (H5).
pub(crate) fn action_id(workflow_wire_name: &str, task_name: &str) -> String {
    format!("{workflow_wire_name}:{task_name}").to_lowercase()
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
