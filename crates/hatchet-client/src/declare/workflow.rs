//! Workflows, and the mapping from a declaration to the registration request.

use std::collections::{HashMap, HashSet};

use hatchet_proto::v1;
use serde_json::Value;

use super::task::Task;
use super::{
    Concurrency, ErasedHandler, Priority, TaskDef, WorkflowOptions, action_id, timeout_string,
    wire_name,
};
use crate::config::namespace;
use crate::{Error, Result};

mod sealed {
    pub trait Sealed {}
}

/// Something a worker can register: a standalone [`Task`] or a [`Workflow`].
pub trait Register: sealed::Sealed {
    /// The type-erased declaration.
    #[doc(hidden)]
    fn definition(&self) -> WorkflowDef;
}

/// A named set of tasks, ordered into a DAG by their parents.
#[derive(Clone)]
pub struct Workflow {
    name: String,
    options: WorkflowOptions,
    tasks: Vec<TaskDef>,
    /// Tasks that carried standalone-only options; reported at registration.
    misplaced_trigger_options: Vec<String>,
}

impl Workflow {
    /// Starts declaring a workflow.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            options: WorkflowOptions::default(),
            tasks: Vec::new(),
            misplaced_trigger_options: Vec::new(),
        }
    }

    /// The workflow's name as declared.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Describes the workflow.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.options.description = Some(description.into());
        self
    }

    /// Labels this version of the workflow.
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.options.version = Some(version.into());
        self
    }

    /// Runs the workflow whenever one of these event keys is pushed.
    pub fn on_events(mut self, keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.options
            .on_events
            .extend(keys.into_iter().map(Into::into));
        self
    }

    /// Runs the workflow on a cron schedule. May be called repeatedly.
    pub fn cron(mut self, expression: impl Into<String>) -> Self {
        self.options.on_crons.push(expression.into());
        self
    }

    /// The input given to cron-triggered runs.
    pub fn cron_input(mut self, input: Value) -> Self {
        self.options.cron_input = Some(input);
        self
    }

    /// The priority of runs that do not specify one.
    pub fn default_priority(mut self, priority: Priority) -> Self {
        self.options.default_priority = Some(priority);
        self
    }

    /// Adds a concurrency limit across runs of the whole workflow.
    pub fn concurrency(mut self, concurrency: Concurrency) -> Self {
        self.options.concurrency.push(concurrency);
        self
    }

    /// Adds a task. Its parents must be added to this workflow too.
    ///
    /// Mistakes (duplicate names, unknown parents, trigger options set on the
    /// task instead of the workflow) are reported as
    /// [`Error::InvalidDeclaration`] when the workflow is registered.
    pub fn task<I, O>(mut self, task: Task<I, O>) -> Self {
        if !task.standalone.is_empty() {
            self.misplaced_trigger_options.push(task.def.name.clone());
        }
        self.tasks.push(task.def);
        self
    }
}

impl sealed::Sealed for Workflow {}

impl Register for Workflow {
    fn definition(&self) -> WorkflowDef {
        WorkflowDef {
            name: self.name.clone(),
            options: self.options.clone(),
            tasks: self.tasks.clone(),
            misplaced_trigger_options: self.misplaced_trigger_options.clone(),
        }
    }
}

impl<I, O> sealed::Sealed for Task<I, O> {}

impl<I, O> Register for Task<I, O> {
    fn definition(&self) -> WorkflowDef {
        WorkflowDef {
            name: self.def.name.clone(),
            options: self.standalone.clone(),
            tasks: vec![self.def.clone()],
            misplaced_trigger_options: Vec::new(),
        }
    }
}

/// A declaration with its types erased. Not nameable outside this crate.
#[derive(Clone)]
pub struct WorkflowDef {
    #[allow(dead_code)] // Used by the worker (H5).
    name: String,
    #[allow(dead_code)] // Used by the worker (H5).
    options: WorkflowOptions,
    #[allow(dead_code)] // Used by the worker (H5).
    tasks: Vec<TaskDef>,
    #[allow(dead_code)] // Used by the worker (H5).
    misplaced_trigger_options: Vec<String>,
}

impl WorkflowDef {
    #[allow(dead_code)] // Used by the worker (H5).
    pub(crate) fn wire_name(&self, namespace: &str) -> String {
        wire_name(namespace, &self.name)
    }

    /// Every action this declaration serves, with its handler.
    ///
    /// Fails exactly when [`to_request`](Self::to_request) fails.
    #[allow(dead_code)] // Used by the worker (H5).
    pub(crate) fn actions(&self, namespace: &str) -> Result<Vec<(String, ErasedHandler)>> {
        self.validate()?;
        let workflow = self.wire_name(namespace);
        Ok(self
            .tasks
            .iter()
            .map(|task| (action_id(&workflow, &task.name), task.handler.clone()))
            .collect())
    }

    /// Validates the declaration and maps it to the registration request.
    #[allow(dead_code)] // Used by the worker (H5).
    pub(crate) fn to_request(&self, namespace: &str) -> Result<v1::CreateWorkflowVersionRequest> {
        self.validate()?;
        let workflow = self.wire_name(namespace);
        let options = &self.options;

        Ok(v1::CreateWorkflowVersionRequest {
            tasks: self
                .tasks
                .iter()
                .map(|task| task_opts(&workflow, task))
                .collect(),
            description: options.description.clone().unwrap_or_default(),
            version: options.version.clone().unwrap_or_default(),
            event_triggers: options
                .on_events
                .iter()
                .map(|key| namespace::apply(namespace, key))
                .collect(),
            cron_triggers: options.on_crons.clone(),
            cron_input: options.cron_input.as_ref().map(Value::to_string),
            default_priority: options.default_priority.map(Priority::to_proto),
            concurrency_arr: options
                .concurrency
                .iter()
                .map(Concurrency::to_proto)
                .collect(),
            name: workflow,
            ..Default::default()
        })
    }

    #[allow(dead_code)] // Used by the worker (H5).
    fn validate(&self) -> Result<()> {
        let name = &self.name;

        if name.is_empty() {
            return Err(Error::InvalidDeclaration(
                "a workflow or standalone task needs a non-empty name".to_string(),
            ));
        }
        if self.tasks.is_empty() {
            return Err(Error::InvalidDeclaration(format!(
                "workflow `{name}` has no tasks"
            )));
        }
        if let Some(task) = self.misplaced_trigger_options.first() {
            return Err(Error::InvalidDeclaration(format!(
                "task `{task}` in workflow `{name}` sets trigger or description options; set them on the workflow instead"
            )));
        }

        let mut seen = HashSet::new();
        for task in &self.tasks {
            if task.name.is_empty() {
                return Err(Error::InvalidDeclaration(format!(
                    "workflow `{name}` has a task with an empty name"
                )));
            }
            if !seen.insert(task.name.to_lowercase()) {
                return Err(Error::InvalidDeclaration(format!(
                    "workflow `{name}` has more than one task named `{}` (names are compared case-insensitively)",
                    task.name
                )));
            }
        }

        let known: HashSet<&str> = self.tasks.iter().map(|task| task.name.as_str()).collect();
        for task in &self.tasks {
            if let Some(parent) = task
                .parents
                .iter()
                .find(|parent| !known.contains(parent.as_str()))
            {
                return Err(Error::InvalidDeclaration(format!(
                    "task `{}` has parent `{parent}`, which is not part of workflow `{name}`",
                    task.name
                )));
            }
        }
        Ok(())
    }
}

#[allow(dead_code)] // Used by the worker (H5).
fn task_opts(workflow_wire_name: &str, task: &TaskDef) -> v1::CreateTaskOpts {
    let options = &task.options;
    v1::CreateTaskOpts {
        readable_id: task.name.clone(),
        action: action_id(workflow_wire_name, &task.name),
        timeout: options
            .execution_timeout
            .map(timeout_string)
            .unwrap_or_default(),
        schedule_timeout: options.schedule_timeout.map(timeout_string),
        inputs: "{}".to_string(),
        parents: task.parents.clone(),
        retries: super::options::saturating_i32(options.retries),
        backoff_factor: options.backoff.map(|(factor, _)| factor),
        backoff_max_seconds: options
            .backoff
            .map(|(_, max)| super::options::saturating_i32(max)),
        rate_limits: options
            .rate_limits
            .iter()
            .map(|limit| limit.to_proto())
            .collect(),
        concurrency: options
            .concurrency
            .iter()
            .map(Concurrency::to_proto)
            .collect(),
        worker_labels: options
            .worker_labels
            .iter()
            .map(|(key, label)| (key.clone(), label.to_proto()))
            .collect(),
        slot_requests: HashMap::from([("default".to_string(), 1)]),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Concurrency, ConcurrencyLimitStrategy, DesiredLabel, Error, Priority, RateLimit,
        TaskBuilder,
    };
    use hatchet_proto::v1;
    use serde_json::json;
    use std::collections::HashMap;
    use std::time::Duration;

    fn task(name: &str) -> crate::Task<serde_json::Value, serde_json::Value> {
        TaskBuilder::new(name).handler(|_ctx, input| async move { Ok(input) })
    }

    fn default_slots() -> HashMap<String, i32> {
        HashMap::from([("default".to_string(), 1)])
    }

    #[test]
    fn standalone_task_maps_to_a_one_task_workflow() {
        let agent_run = TaskBuilder::<serde_json::Value, serde_json::Value>::new("Agent-Run")
            .retries(1)
            .execution_timeout(Duration::from_secs(2 * 3600))
            .handler(|_ctx, input| async move { Ok(input) });

        let request = agent_run.definition().to_request("dev_").unwrap();

        assert_eq!(
            request,
            v1::CreateWorkflowVersionRequest {
                name: "dev_agent-run".to_string(),
                tasks: vec![v1::CreateTaskOpts {
                    readable_id: "Agent-Run".to_string(),
                    action: "dev_agent-run:agent-run".to_string(),
                    timeout: "7200s".to_string(),
                    inputs: "{}".to_string(),
                    retries: 1,
                    slot_requests: default_slots(),
                    ..Default::default()
                }],
                ..Default::default()
            }
        );
    }

    #[test]
    fn without_a_namespace_names_are_only_lowercased() {
        let request = task("Agent-Run").definition().to_request("").unwrap();
        assert_eq!(request.name, "agent-run");
        assert_eq!(request.tasks[0].action, "agent-run:agent-run");
    }

    #[test]
    fn a_name_that_already_carries_the_namespace_is_not_prefixed_again() {
        let request = task("dev_agent-run")
            .definition()
            .to_request("dev_")
            .unwrap();
        assert_eq!(request.name, "dev_agent-run");
    }

    #[test]
    fn dag_parents_are_readable_ids() {
        let fetch = task("Fetch");
        let build = task("build").parent(&fetch);
        let workflow = Workflow::new("Pipeline").task(fetch).task(build);

        let request = workflow.definition().to_request("dev_").unwrap();

        assert_eq!(request.name, "dev_pipeline");
        assert_eq!(request.tasks.len(), 2);
        assert_eq!(request.tasks[0].readable_id, "Fetch");
        assert_eq!(request.tasks[0].action, "dev_pipeline:fetch");
        assert!(request.tasks[0].parents.is_empty());
        assert_eq!(request.tasks[1].readable_id, "build");
        assert_eq!(request.tasks[1].action, "dev_pipeline:build");
        assert_eq!(request.tasks[1].parents, ["Fetch"]);
    }

    #[test]
    fn task_level_options_map_onto_create_task_opts() {
        let task = TaskBuilder::<serde_json::Value, serde_json::Value>::new("agent-run")
            .retries(2)
            .retry_backoff(1.5, 120)
            .execution_timeout(Duration::from_secs(90))
            .schedule_timeout(Duration::from_secs(30))
            .concurrency(
                Concurrency::expr("input.device_id")
                    .max_runs(1)
                    .strategy(ConcurrencyLimitStrategy::GroupRoundRobin),
            )
            .rate_limit(RateLimit::new("github-api", 2))
            .worker_label("os", DesiredLabel::eq("macos").required())
            .worker_label("mem", DesiredLabel::gte(8).weight(50))
            .handler(|_ctx, input| async move { Ok(input) });

        let request = task.definition().to_request("").unwrap();

        assert_eq!(
            request.tasks[0],
            v1::CreateTaskOpts {
                readable_id: "agent-run".to_string(),
                action: "agent-run:agent-run".to_string(),
                timeout: "90s".to_string(),
                schedule_timeout: Some("30s".to_string()),
                inputs: "{}".to_string(),
                retries: 2,
                backoff_factor: Some(1.5),
                backoff_max_seconds: Some(120),
                concurrency: vec![v1::Concurrency {
                    expression: "input.device_id".to_string(),
                    max_runs: Some(1),
                    limit_strategy: Some(v1::ConcurrencyLimitStrategy::GroupRoundRobin as i32),
                    ..Default::default()
                }],
                rate_limits: vec![v1::CreateTaskRateLimit {
                    key: "github-api".to_string(),
                    units: Some(2),
                    ..Default::default()
                }],
                worker_labels: HashMap::from([
                    (
                        "os".to_string(),
                        v1::DesiredWorkerLabels {
                            str_value: Some("macos".to_string()),
                            required: Some(true),
                            comparator: Some(v1::WorkerLabelComparator::Equal as i32),
                            ..Default::default()
                        },
                    ),
                    (
                        "mem".to_string(),
                        v1::DesiredWorkerLabels {
                            int_value: Some(8),
                            required: Some(false),
                            comparator: Some(v1::WorkerLabelComparator::GreaterThanOrEqual as i32),
                            weight: Some(50),
                            ..Default::default()
                        },
                    ),
                ]),
                slot_requests: default_slots(),
                ..Default::default()
            }
        );
        assert!(
            request.concurrency_arr.is_empty(),
            "task concurrency stays on the task"
        );
        assert!(request.concurrency.is_none());
    }

    #[test]
    fn workflow_options_map_onto_the_request() {
        let workflow = Workflow::new("pipeline")
            .description("Build and ship")
            .version("v3")
            .on_events(["approval.granted"])
            .cron("0 * * * *")
            .cron_input(json!({"repo": "hatchet-rs"}))
            .default_priority(Priority::High)
            .concurrency(Concurrency::expr("input.repo").max_runs(2))
            .task(task("build"));

        let request = workflow.definition().to_request("dev_").unwrap();

        assert_eq!(request.description, "Build and ship");
        assert_eq!(request.version, "v3");
        assert_eq!(
            request.event_triggers,
            ["dev_approval.granted"],
            "event keys are namespaced"
        );
        assert_eq!(
            request.cron_triggers,
            ["0 * * * *"],
            "cron expressions are not"
        );
        assert_eq!(
            request.cron_input.as_deref(),
            Some(r#"{"repo":"hatchet-rs"}"#)
        );
        assert_eq!(request.default_priority, Some(3));
        assert_eq!(
            request.concurrency_arr,
            [v1::Concurrency {
                expression: "input.repo".to_string(),
                max_runs: Some(2),
                ..Default::default()
            }]
        );
        assert!(
            request.concurrency.is_none(),
            "the singular field is never used"
        );
    }

    #[test]
    fn standalone_trigger_options_map_onto_the_request() {
        let task = TaskBuilder::<serde_json::Value, serde_json::Value>::new("on-approval")
            .on_events(["approval.granted"])
            .cron("*/5 * * * *")
            .default_priority(Priority::Low)
            .handler(|_ctx, input| async move { Ok(input) });

        let request = task.definition().to_request("dev_").unwrap();

        assert_eq!(request.event_triggers, ["dev_approval.granted"]);
        assert_eq!(request.cron_triggers, ["*/5 * * * *"]);
        assert_eq!(request.default_priority, Some(1));
    }

    #[test]
    fn duplicate_task_names_are_an_error_not_a_panic() {
        let workflow = Workflow::new("pipeline")
            .task(task("build"))
            .task(task("build"));
        let err = workflow.definition().to_request("").unwrap_err();
        assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
        assert!(err.to_string().contains("build"), "{err}");
    }

    #[test]
    fn task_names_that_collide_after_lowercasing_are_an_error() {
        let workflow = Workflow::new("pipeline")
            .task(task("Build"))
            .task(task("build"));
        let err = workflow.definition().to_request("").unwrap_err();
        assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
    }

    #[test]
    fn a_parent_outside_the_workflow_is_an_error_naming_it() {
        let fetch = task("fetch");
        let workflow = Workflow::new("pipeline").task(task("build").parent(&fetch));
        let err = workflow.definition().to_request("").unwrap_err();
        assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
        assert!(err.to_string().contains("fetch"), "{err}");
    }

    #[test]
    fn a_workflow_without_tasks_is_an_error() {
        let err = Workflow::new("empty")
            .definition()
            .to_request("")
            .unwrap_err();
        assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
    }

    #[test]
    fn empty_names_are_errors() {
        assert!(task("").definition().to_request("").is_err());
        assert!(
            Workflow::new("")
                .task(task("a"))
                .definition()
                .to_request("")
                .is_err()
        );
    }

    #[test]
    fn trigger_options_on_a_task_inside_a_workflow_are_an_error() {
        let triggered = TaskBuilder::<serde_json::Value, serde_json::Value>::new("build")
            .on_events(["push"])
            .handler(|_ctx, input| async move { Ok(input) });
        let err = Workflow::new("pipeline")
            .task(triggered)
            .definition()
            .to_request("")
            .unwrap_err();
        assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
        assert!(err.to_string().contains("build"), "{err}");
    }

    #[test]
    fn standalone_parents_are_an_error() {
        let fetch = task("fetch");
        let err = task("build")
            .parent(&fetch)
            .definition()
            .to_request("")
            .unwrap_err();
        assert!(matches!(err, Error::InvalidDeclaration(_)), "{err:?}");
    }

    #[test]
    fn actions_pair_each_action_id_with_its_handler() {
        let fetch = task("Fetch");
        let build = task("build").parent(&fetch);
        let definition = Workflow::new("Pipeline")
            .task(fetch)
            .task(build)
            .definition();

        let ids: Vec<String> = definition
            .actions("dev_")
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();

        assert_eq!(ids, ["dev_pipeline:fetch", "dev_pipeline:build"]);
        assert_eq!(definition.wire_name("dev_"), "dev_pipeline");
    }

    #[test]
    fn actions_reject_what_to_request_rejects() {
        let definition = Workflow::new("pipeline")
            .task(task("build"))
            .task(task("build"))
            .definition();

        assert!(
            matches!(definition.actions(""), Err(Error::InvalidDeclaration(_))),
            "actions should reject what to_request rejects"
        );
        assert!(matches!(
            definition.to_request(""),
            Err(Error::InvalidDeclaration(_))
        ));
    }
}
