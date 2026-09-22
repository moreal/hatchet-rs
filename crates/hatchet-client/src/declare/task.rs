//! Declaring a task: options, a typed handler, and its type-erased form.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::{
    Concurrency, ConditionSet, DesiredLabel, Idempotency, Priority, RateLimit, StickyStrategy,
};
use crate::{Context, DurableContext, EvictionPolicy, TaskError};

/// A handler with its input and output types erased at the JSON boundary,
/// so the worker can run any task without knowing its types.
// The function-pointer-like trait object is inherent to type erasure here;
// splitting it up would not make it clearer.
#[allow(clippy::type_complexity)]
pub(crate) type ErasedHandler = Arc<
    dyn Fn(Context, Value) -> Pin<Box<dyn Future<Output = Result<Value, TaskError>> + Send>>
        + Send
        + Sync,
>;

/// Per-task scheduling options.
#[derive(Clone, Default)]
pub(crate) struct TaskOptions {
    pub(crate) retries: u32,
    /// `(factor, max_seconds)`.
    pub(crate) backoff: Option<(f32, u32)>,
    pub(crate) execution_timeout: Option<Duration>,
    pub(crate) schedule_timeout: Option<Duration>,
    pub(crate) concurrency: Vec<Concurrency>,
    pub(crate) rate_limits: Vec<RateLimit>,
    pub(crate) worker_labels: BTreeMap<String, DesiredLabel>,
    /// What holds the task back, what skips it and what cancels it. All
    /// three leave as one `CreateTaskOpts.conditions`, told apart by the
    /// engine's `Action`.
    pub(crate) wait_for: ConditionSet,
    pub(crate) skip_if: ConditionSet,
    pub(crate) cancel_if: ConditionSet,
    /// When a waiting run of this task may be handed back to the engine.
    /// Worker-side only: it is never sent anywhere.
    pub(crate) eviction_policy: Option<EvictionPolicy>,
}

/// Options that belong to a workflow as a whole: how it is triggered and
/// described. A standalone task carries them for its implicit workflow.
#[derive(Clone, Default)]
pub(crate) struct WorkflowOptions {
    pub(crate) description: Option<String>,
    pub(crate) version: Option<String>,
    pub(crate) on_events: Vec<String>,
    pub(crate) on_crons: Vec<String>,
    pub(crate) cron_input: Option<Value>,
    pub(crate) default_priority: Option<Priority>,
    pub(crate) concurrency: Vec<Concurrency>,
    pub(crate) sticky: Option<StickyStrategy>,
    pub(crate) idempotency: Option<Idempotency>,
}

impl WorkflowOptions {
    pub(crate) fn is_empty(&self) -> bool {
        self.description.is_none()
            && self.version.is_none()
            && self.on_events.is_empty()
            && self.on_crons.is_empty()
            && self.cron_input.is_none()
            && self.default_priority.is_none()
            && self.concurrency.is_empty()
            && self.sticky.is_none()
            && self.idempotency.is_none()
    }
}

/// A task with its types erased: what a workflow and the worker hold.
#[derive(Clone)]
pub(crate) struct TaskDef {
    pub(crate) name: String,
    pub(crate) options: TaskOptions,
    pub(crate) parents: Vec<String>,
    pub(crate) handler: ErasedHandler,
    /// Set by [`TaskBuilder::durable_handler`]: the engine sends this action a
    /// durable invocation, and it asks for a `durable` slot rather than a
    /// `default` one.
    pub(crate) durable: bool,
}

/// One action a worker serves: its handler, and whether the engine will send
/// it a durable invocation.
#[derive(Clone)]
pub(crate) struct RegisteredAction {
    pub(crate) handler: ErasedHandler,
    pub(crate) durable: bool,
    /// The policy the task declared, if any: the worker's eviction book reads
    /// it when this action is assigned.
    pub(crate) eviction_policy: Option<EvictionPolicy>,
}

/// Configures a task before its handler is attached.
///
/// `I` is the input the handler receives and `O` the output it returns; both
/// cross the wire as JSON. [`handler`](TaskBuilder::handler) finishes the
/// declaration and hands back a [`Task`], which a worker registers and a
/// client triggers.
///
/// The options set here are per task. The ones marked "standalone
/// registration only" — [`on_events`](TaskBuilder::on_events),
/// [`cron`](TaskBuilder::cron), [`cron_input`](TaskBuilder::cron_input),
/// [`description`](TaskBuilder::description),
/// [`version`](TaskBuilder::version),
/// [`default_priority`](TaskBuilder::default_priority),
/// [`workflow_concurrency`](TaskBuilder::workflow_concurrency),
/// [`sticky`](TaskBuilder::sticky), [`idempotency`](TaskBuilder::idempotency)
/// — belong to the
/// workflow a standalone task implies; setting them on a task that is then
/// added to a [`Workflow`](crate::Workflow) is an
/// [`Error::InvalidDeclaration`](crate::Error::InvalidDeclaration) at
/// registration.
///
/// ```
/// use std::time::Duration;
///
/// use hatchet_client::{Concurrency, ConcurrencyLimitStrategy, DesiredLabel, TaskBuilder};
///
/// let agent_run = TaskBuilder::<String, String>::new("agent-run")
///     .retries(1)
///     .retry_backoff(2.0, 60)
///     .execution_timeout(Duration::from_secs(2 * 3600))
///     .concurrency(
///         Concurrency::expr("input.device_id")
///             .max_runs(1)
///             .strategy(ConcurrencyLimitStrategy::GroupRoundRobin),
///     )
///     .worker_label("os", DesiredLabel::eq("macos").required())
///     .on_events(["approval.granted"])
///     .handler(|_ctx, repo: String| async move { Ok(format!("reviewed {repo}")) });
///
/// assert_eq!(agent_run.name(), "agent-run");
/// ```
#[must_use = "a task builder declares nothing until `handler` is called"]
pub struct TaskBuilder<I, O> {
    name: String,
    options: TaskOptions,
    standalone: WorkflowOptions,
    _types: PhantomData<fn(I) -> O>,
}

/// Shows what a declaration is, not what it does: the handler is a closure
/// with nothing to print, and the options are the caller's own values.
impl<I, O> fmt::Debug for TaskBuilder<I, O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskBuilder")
            .field("name", &self.name)
            .field("retries", &self.options.retries)
            .finish_non_exhaustive()
    }
}

impl<I, O> TaskBuilder<I, O> {
    /// Starts declaring a task. Registered on its own, the task name is also
    /// the workflow name used to trigger it.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            options: TaskOptions::default(),
            standalone: WorkflowOptions::default(),
            _types: PhantomData,
        }
    }

    /// How many times Hatchet retries the task after a retryable failure.
    pub fn retries(mut self, retries: u32) -> Self {
        self.options.retries = retries;
        self
    }

    /// Exponential backoff between retries: multiply the delay by `factor`
    /// each time, up to `max_seconds`.
    pub fn retry_backoff(mut self, factor: f32, max_seconds: u32) -> Self {
        self.options.backoff = Some((factor, max_seconds));
        self
    }

    /// How long a run may execute before the engine times it out.
    pub fn execution_timeout(mut self, timeout: Duration) -> Self {
        self.options.execution_timeout = Some(timeout);
        self
    }

    /// How long a run may wait for a worker before the engine gives up.
    pub fn schedule_timeout(mut self, timeout: Duration) -> Self {
        self.options.schedule_timeout = Some(timeout);
        self
    }

    /// Adds a concurrency limit on this task.
    pub fn concurrency(mut self, concurrency: Concurrency) -> Self {
        self.options.concurrency.push(concurrency);
        self
    }

    /// Holds the task back until these conditions are satisfied.
    ///
    /// May be called repeatedly; everything given must be satisfied for the
    /// task to start. Use [`any_of`](crate::any_of) for "whichever comes
    /// first".
    ///
    /// A [`Condition::parent`](crate::Condition::parent) condition may only
    /// name a task this one runs after — set the parents with
    /// [`Task::parent`](crate::Task::parent) after the handler, as usual:
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use hatchet_client::{Condition, TaskBuilder, Workflow, any_of};
    ///
    /// let fetch = TaskBuilder::<(), u32>::new("fetch").handler(|_ctx, _input| async { Ok(1) });
    /// let publish = TaskBuilder::<(), ()>::new("publish")
    ///     .wait_for(any_of([
    ///         Condition::on_event("publish.approved"),
    ///         Condition::sleep(Duration::from_secs(600)),
    ///     ]))
    ///     .skip_if(Condition::parent(&fetch).expression("output == 0"))
    ///     .handler(|_ctx, _input| async { Ok(()) })
    ///     .parent(&fetch);
    ///
    /// let pipeline = Workflow::new("pipeline").task(&fetch).task(&publish);
    /// # let _ = pipeline;
    /// ```
    pub fn wait_for(mut self, conditions: impl Into<ConditionSet>) -> Self {
        self.options.wait_for.extend(conditions.into());
        self
    }

    /// Skips the task — without failing the workflow — when these
    /// conditions are satisfied.
    ///
    /// A skipped task runs nothing and produces no output of its own: the
    /// engine records `{"skipped": true}` for it instead, and skips
    /// everything downstream of it too, including the
    /// [`on_success`](crate::Workflow::on_success) task; the run itself
    /// still succeeds. Read that marker rather than the output — a
    /// downstream handler tells a skipped parent apart from one that ran with
    /// [`Context::was_skipped`](crate::Context::was_skipped), and a caller
    /// waiting on the run does the same with
    /// [`WorkflowResult::was_skipped`](crate::WorkflowResult::was_skipped).
    ///
    /// A sleep or event condition here is weighed only while the task waits
    /// to be queued, so it must be paired with a
    /// [`wait_for`](TaskBuilder::wait_for) *on a sleep or an event* —
    /// otherwise the task would wait for ever, and the declaration is
    /// rejected. Neither having parents nor a `wait_for` made only of parent
    /// conditions counts: a task in that shape was measured, on both
    /// supported engines, never to start while an otherwise identical
    /// sibling did. A parent condition needs no pairing at all: it is weighed
    /// as soon as the parent finishes.
    ///
    /// May be called repeatedly; everything given must be satisfied.
    ///
    /// ```
    /// use hatchet_client::{Condition, TaskBuilder, Workflow};
    ///
    /// let fetch = TaskBuilder::<(), u32>::new("fetch").handler(|_ctx, _input| async { Ok(0) });
    /// let publish = TaskBuilder::<(), ()>::new("publish")
    ///     // Nothing was fetched, so there is nothing to publish.
    ///     .skip_if(Condition::parent(&fetch).expression("output == 0"))
    ///     .handler(|_ctx, _input| async { Ok(()) })
    ///     .parent(&fetch);
    ///
    /// let pipeline = Workflow::new("pipeline").task(&fetch).task(&publish);
    /// # let _ = pipeline;
    /// ```
    pub fn skip_if(mut self, conditions: impl Into<ConditionSet>) -> Self {
        self.options.skip_if.extend(conditions.into());
        self
    }

    /// Cancels the task when these conditions are satisfied.
    ///
    /// What was measured, on both supported engines: the engine weighs the
    /// condition while the task is *waiting to start*, and when it fired the
    /// task was cancelled before its handler ever ran — so the handler's
    /// [`Context::cancelled`](crate::Context::cancelled) token never
    /// triggered either. A caller waiting on the run then gets
    /// [`Error::RunCancelled`](crate::Error::RunCancelled).
    ///
    /// **This is a queuing gate, not a stop button.** A condition that
    /// becomes true *after* the handler has started does not interrupt it:
    /// measured on both supported engines, a task that had reported itself
    /// started ran to completion and its run succeeded, with
    /// `Context::cancelled` never triggering. For a handler that has to be
    /// able to stop what it is doing, cancel the run —
    /// [`RunHandle::cancel`](crate::RunHandle::cancel),
    /// [`RunsClient::cancel`](crate::RunsClient::cancel), or the dashboard —
    /// and watch `Context::cancelled`.
    ///
    /// The same pairing rule as [`skip_if`](TaskBuilder::skip_if) applies,
    /// and for the same reason.
    ///
    /// The current official Go SDK exposes no equivalent option — only
    /// `WithWaitFor` and `WithSkipIf`; a `CancelIf` field survives on the
    /// deprecated `pkg/client/create` task struct. This follows the official
    /// Python SDK.
    ///
    /// May be called repeatedly; everything given must be satisfied.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use hatchet_client::{Condition, TaskBuilder};
    ///
    /// let deploy = TaskBuilder::<(), ()>::new("deploy")
    ///     // Deploy five minutes from now, unless someone calls it off.
    ///     .wait_for(Condition::sleep(Duration::from_secs(300)))
    ///     .cancel_if(Condition::on_event("deploy.aborted"))
    ///     .handler(|_ctx, _input| async { Ok(()) });
    /// # let _ = deploy;
    /// ```
    pub fn cancel_if(mut self, conditions: impl Into<ConditionSet>) -> Self {
        self.options.cancel_if.extend(conditions.into());
        self
    }

    /// Adds a concurrency limit across *runs of this task as a workflow*,
    /// rather than on the task itself — `CreateWorkflowVersionRequest`'s
    /// `concurrency_arr` instead of `CreateTaskOpts.concurrency`. Standalone
    /// registration only; inside a [`Workflow`](crate::Workflow), use
    /// [`Workflow::concurrency`](crate::Workflow::concurrency).
    ///
    /// ```
    /// use hatchet_client::{Concurrency, ConcurrencyLimitStrategy, TaskBuilder};
    ///
    /// // One run per tenant at a time; the rest wait their turn.
    /// let agent_run = TaskBuilder::<(), ()>::new("agent-run")
    ///     .workflow_concurrency(
    ///         Concurrency::expr("input.tenant")
    ///             .max_runs(1)
    ///             .strategy(ConcurrencyLimitStrategy::GroupRoundRobin),
    ///     )
    ///     .handler(|_ctx, _input| async move { Ok(()) });
    /// ```
    pub fn workflow_concurrency(mut self, concurrency: Concurrency) -> Self {
        self.standalone.concurrency.push(concurrency);
        self
    }

    /// Makes each run consume units of a static rate limit.
    pub fn rate_limit(mut self, rate_limit: RateLimit) -> Self {
        self.options.rate_limits.push(rate_limit);
        self
    }

    /// Asks for a worker whose label `key` satisfies `label`.
    pub fn worker_label(mut self, key: impl Into<String>, label: DesiredLabel) -> Self {
        self.options.worker_labels.insert(key.into(), label);
        self
    }

    /// Describes the task. Standalone registration only.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.standalone.description = Some(description.into());
        self
    }

    /// Labels this version of the task. Standalone registration only.
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.standalone.version = Some(version.into());
        self
    }

    /// Runs the task whenever one of these event keys is pushed. May be
    /// called repeatedly; event keys accumulate. Standalone registration
    /// only; inside a workflow, set triggers on the workflow.
    pub fn on_events(mut self, keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.standalone
            .on_events
            .extend(keys.into_iter().map(Into::into));
        self
    }

    /// Runs the task on a cron schedule. May be called repeatedly; cron
    /// expressions accumulate. Standalone registration only.
    pub fn cron(mut self, expression: impl Into<String>) -> Self {
        self.standalone.on_crons.push(expression.into());
        self
    }

    /// The input given to cron-triggered runs. Standalone registration only.
    pub fn cron_input(mut self, input: Value) -> Self {
        self.standalone.cron_input = Some(input);
        self
    }

    /// The priority of runs that do not specify one. Standalone registration only.
    pub fn default_priority(mut self, priority: Priority) -> Self {
        self.standalone.default_priority = Some(priority);
        self
    }

    /// Pins this task's runs to one worker. Standalone registration only;
    /// inside a [`Workflow`](crate::Workflow), use
    /// [`Workflow::sticky`](crate::Workflow::sticky).
    ///
    /// ```
    /// use hatchet_client::{StickyStrategy, TaskBuilder};
    ///
    /// let warm = TaskBuilder::<(), ()>::new("warm")
    ///     .sticky(StickyStrategy::Soft)
    ///     .handler(|_ctx, _input| async { Ok(()) });
    /// # let _ = warm;
    /// ```
    pub fn sticky(mut self, strategy: StickyStrategy) -> Self {
        self.standalone.sticky = Some(strategy);
        self
    }

    /// Makes the engine refuse a second run whose key matches a claimed one.
    /// Standalone registration only; inside a [`Workflow`](crate::Workflow),
    /// use [`Workflow::idempotency`](crate::Workflow::idempotency).
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use hatchet_client::{Idempotency, TaskBuilder};
    ///
    /// let send = TaskBuilder::<(), ()>::new("send-receipt")
    ///     .idempotency(Idempotency::until_run_ends("input.order_id", Duration::from_secs(60)))
    ///     .handler(|_ctx, _input| async { Ok(()) });
    /// # let _ = send;
    /// ```
    pub fn idempotency(mut self, idempotency: Idempotency) -> Self {
        self.standalone.idempotency = Some(idempotency);
        self
    }

    /// Lets this task's runs be handed back to the engine while they wait.
    ///
    /// **Durable tasks only.** A policy on an ordinary
    /// [`handler`](Self::handler) is an
    /// [`Error::InvalidDeclaration`](crate::Error::InvalidDeclaration) at
    /// registration rather than a policy that silently never fires: an
    /// ordinary run is never parked on the engine, so a policy on one nearly
    /// always means the handler was meant to be a
    /// [`durable_handler`](Self::durable_handler).
    ///
    /// Nothing about the policy is sent anywhere — the registration request is
    /// byte for byte the one this task would send without it. See
    /// [`EvictionPolicy`] for what the worker does with it.
    ///
    /// A [`ttl`](EvictionPolicy::ttl) of [`Duration::ZERO`] is refused for the
    /// same reason: it would leave a policy that can only ever fire under
    /// capacity pressure, which is not what a zero usually means.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use hatchet_client::{EvictionPolicy, TaskBuilder};
    ///
    /// let approve = TaskBuilder::<(), ()>::new("approve")
    ///     .eviction_policy(EvictionPolicy::ttl(Duration::from_secs(60)))
    ///     .durable_handler(|ctx, _input| async move {
    ///         ctx.wait_for_event("approved").await?;
    ///         Ok(())
    ///     });
    /// # let _ = approve;
    /// ```
    pub fn eviction_policy(mut self, policy: EvictionPolicy) -> Self {
        self.options.eviction_policy = Some(policy);
        self
    }

    /// Attaches the handler and finishes the declaration.
    pub fn handler<F, Fut>(self, handler: F) -> Task<I, O>
    where
        F: Fn(Context, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
        I: DeserializeOwned + Send + 'static,
        O: Serialize + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |context, input| {
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                let input: I = match serde_json::from_value(input) {
                    Ok(input) => input,
                    Err(e) => {
                        return Err(TaskError::non_retryable(format!(
                            "the input does not match the task's input type: {e}"
                        )));
                    }
                };
                let output = handler(context, input).await?;
                serde_json::to_value(output).map_err(|e| {
                    TaskError::non_retryable(format!(
                        "the output could not be serialized to JSON: {e}"
                    ))
                })
            })
        });
        Task {
            def: TaskDef {
                name: self.name,
                options: self.options,
                parents: Vec::new(),
                handler: erased,
                durable: false,
            },
            standalone: self.standalone,
            _types: PhantomData,
        }
    }

    /// Attaches a **durable** handler and finishes the declaration.
    ///
    /// A durable task may pause on the engine rather than on the worker:
    /// [`DurableContext::sleep_for`](crate::DurableContext::sleep_for) and
    /// [`wait_for_event`](crate::DurableContext::wait_for_event) record the
    /// wait in the engine's event log, so a worker that dies while waiting
    /// does not lose it — the task is assigned again and the handler is run
    /// **from the top**, with the waits that already finished answered at
    /// once.
    ///
    /// That replay is what makes determinism a rule rather than a nicety: the
    /// handler must reach the same durable operations in the same order on
    /// every attempt, or the engine answers
    /// [`Error::Nondeterminism`](crate::Error::Nondeterminism) and the run
    /// fails without a retry. Anything that must not be recomputed goes
    /// through [`memo`](crate::DurableContext::memo) or
    /// [`now`](crate::DurableContext::now); see [`DurableContext`] for the
    /// whole of the bargain.
    ///
    /// The task asks the engine for a `durable` slot rather than a `default`
    /// one, and its worker registers a durable slot pool
    /// ([`WorkerBuilder::durable_slots`](crate::WorkerBuilder::durable_slots),
    /// 1000 by default) — a waiting durable task is not doing any work, so
    /// those slots are cheap.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use hatchet_client::TaskBuilder;
    ///
    /// let approve = TaskBuilder::<(), String>::new("approve")
    ///     .durable_handler(|ctx, _input| async move {
    ///         ctx.sleep_for(Duration::from_secs(60)).await?;
    ///         let event = ctx.wait_for_event("approved").await?;
    ///         Ok(event.key)
    ///     });
    /// # let _ = approve;
    /// ```
    ///
    /// [`DurableContext`]: crate::DurableContext
    pub fn durable_handler<F, Fut>(self, handler: F) -> Task<I, O>
    where
        F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
        I: DeserializeOwned + Send + 'static,
        O: Serialize + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedHandler = Arc::new(move |context, input| {
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                // The only place a `DurableContext` is ever made, which is
                // what keeps the durable operations out of an ordinary
                // handler's reach. A durable action always arrives with a
                // durable invocation attached; anything else is a worker bug,
                // so it is reported rather than panicked on.
                let context = DurableContext::attach(context)?;
                let input: I = match serde_json::from_value(input) {
                    Ok(input) => input,
                    Err(e) => {
                        return Err(TaskError::non_retryable(format!(
                            "the input does not match the task's input type: {e}"
                        )));
                    }
                };
                let output = handler(context, input).await?;
                serde_json::to_value(output).map_err(|e| {
                    TaskError::non_retryable(format!(
                        "the output could not be serialized to JSON: {e}"
                    ))
                })
            })
        });
        Task {
            def: TaskDef {
                name: self.name,
                options: self.options,
                parents: Vec::new(),
                handler: erased,
                durable: true,
            },
            standalone: self.standalone,
            _types: PhantomData,
        }
    }
}

/// A declared task: register it on a worker by itself, or add it to a
/// [`Workflow`](crate::Workflow).
#[must_use = "a declared task runs nothing until it is registered on a worker"]
pub struct Task<I, O> {
    pub(crate) def: TaskDef,
    pub(crate) standalone: WorkflowOptions,
    _types: PhantomData<fn(I) -> O>,
}

impl<I, O> fmt::Debug for Task<I, O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Task")
            .field("name", &self.def.name)
            .field("parents", &self.def.parents)
            .finish_non_exhaustive()
    }
}

impl<I, O> Clone for Task<I, O> {
    fn clone(&self) -> Self {
        Self {
            def: self.def.clone(),
            standalone: self.standalone.clone(),
            _types: PhantomData,
        }
    }
}

impl<I, O> Task<I, O> {
    /// The task's name as declared.
    pub fn name(&self) -> &str {
        &self.def.name
    }

    /// Makes this task run after `parent` within a workflow. Call once per
    /// parent. The parent must be added to the same workflow.
    ///
    /// `parent` is taken by reference, so parents must be attached *before*
    /// the parent task is moved into the workflow (or cloned first):
    ///
    /// ```
    /// # use hatchet_client::{TaskBuilder, Workflow};
    /// let fetch = TaskBuilder::<(), u32>::new("fetch").handler(|_ctx, _input| async { Ok(1) });
    /// let report = TaskBuilder::<(), ()>::new("report")
    ///     .handler(|_ctx, _input| async { Ok(()) })
    ///     .parent(&fetch);
    /// let workflow = Workflow::new("pipeline").task(&fetch).task(&report);
    /// ```
    pub fn parent<PI, PO>(mut self, parent: &Task<PI, PO>) -> Self {
        self.def.parents.push(parent.def.name.clone());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::super::Condition;
    use super::*;
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::time::Duration;

    #[derive(Deserialize, Serialize)]
    struct In {
        repo: String,
    }

    #[derive(Deserialize, Serialize, Debug, PartialEq)]
    struct Out {
        pr: Option<String>,
    }

    fn echo_task(name: &str) -> Task<In, Out> {
        TaskBuilder::<In, Out>::new(name).handler(|_ctx, input: In| async move {
            Ok(Out {
                pr: Some(input.repo),
            })
        })
    }

    #[test]
    fn builder_collects_task_options() {
        let task = TaskBuilder::<In, Out>::new("agent-run")
            .retries(3)
            .retry_backoff(2.0, 60)
            .execution_timeout(Duration::from_secs(7200))
            .schedule_timeout(Duration::from_secs(300))
            .concurrency(Concurrency::expr("input.device_id").max_runs(1))
            .rate_limit(RateLimit::new("github-api", 1))
            .worker_label("os", DesiredLabel::eq("macos").required())
            .handler(|_ctx, _input: In| async move { Ok(Out { pr: None }) });

        assert_eq!(task.name(), "agent-run");
        let options = &task.def.options;
        assert_eq!(options.retries, 3);
        assert_eq!(options.backoff, Some((2.0, 60)));
        assert_eq!(options.execution_timeout, Some(Duration::from_secs(7200)));
        assert_eq!(options.schedule_timeout, Some(Duration::from_secs(300)));
        assert_eq!(
            options.concurrency,
            [Concurrency::expr("input.device_id").max_runs(1)]
        );
        assert_eq!(options.rate_limits, [RateLimit::new("github-api", 1)]);
        assert_eq!(
            options.worker_labels["os"],
            DesiredLabel::eq("macos").required()
        );
        assert!(task.standalone.is_empty());
        assert!(task.def.parents.is_empty());
    }

    #[test]
    fn builder_collects_standalone_trigger_options() {
        let task = TaskBuilder::<In, Out>::new("nightly")
            .description("Nightly sweep")
            .version("v2")
            .on_events(["approval.granted", "approval.revoked"])
            .cron("0 * * * *")
            .cron("30 2 * * *")
            .cron_input(json!({"repo": "hatchet-rs"}))
            .default_priority(Priority::High)
            .handler(|_ctx, _input: In| async move { Ok(Out { pr: None }) });

        let standalone = &task.standalone;
        assert!(!standalone.is_empty());
        assert_eq!(standalone.description.as_deref(), Some("Nightly sweep"));
        assert_eq!(standalone.version.as_deref(), Some("v2"));
        assert_eq!(
            standalone.on_events,
            ["approval.granted", "approval.revoked"]
        );
        assert_eq!(standalone.on_crons, ["0 * * * *", "30 2 * * *"]);
        assert_eq!(standalone.cron_input, Some(json!({"repo": "hatchet-rs"})));
        assert_eq!(standalone.default_priority, Some(Priority::High));
    }

    #[test]
    fn builder_collects_conditions_per_gate_and_accumulates() {
        let task = TaskBuilder::<In, Out>::new("gated")
            .wait_for(Condition::sleep(Duration::from_secs(5)))
            .wait_for(Condition::on_event("go"))
            .skip_if(Condition::on_event("skip"))
            .cancel_if(Condition::on_event("stop"))
            .handler(|_ctx, _input: In| async move { Ok(Out { pr: None }) });

        let options = &task.def.options;
        assert_eq!(
            options.wait_for,
            ConditionSet::from(Condition::sleep(Duration::from_secs(5)))
                .and(Condition::on_event("go")),
            "repeated calls accumulate rather than replace"
        );
        assert_eq!(options.skip_if, Condition::on_event("skip").into());
        assert_eq!(options.cancel_if, Condition::on_event("stop").into());
    }

    #[test]
    fn a_task_without_conditions_has_three_empty_gates() {
        let task = echo_task("plain");
        assert!(task.def.options.wait_for.is_empty());
        assert!(task.def.options.skip_if.is_empty());
        assert!(task.def.options.cancel_if.is_empty());
    }

    #[test]
    fn parents_are_recorded_by_name_across_input_and_output_types() {
        let a = echo_task("fetch");
        let b =
            TaskBuilder::<(), u32>::new("count").handler(|_ctx, _input: ()| async move { Ok(1) });
        let c = echo_task("report").parent(&a).parent(&b);
        assert_eq!(c.def.parents, ["fetch", "count"]);
    }

    #[tokio::test]
    async fn erased_handler_round_trips_json() {
        let task = echo_task("agent-run");
        let output = (task.def.handler)(Context::placeholder(), json!({"repo": "hatchet-rs"}))
            .await
            .unwrap();
        assert_eq!(output, json!({"pr": "hatchet-rs"}));
    }

    #[tokio::test]
    async fn input_of_the_wrong_shape_is_a_non_retryable_error() {
        let task = echo_task("agent-run");
        let error = (task.def.handler)(Context::placeholder(), json!({"repo": 42}))
            .await
            .unwrap_err();
        assert!(!error.is_retryable());
        assert!(error.message().contains("input"), "{error}");
    }

    #[tokio::test]
    async fn handler_errors_pass_through_unchanged() {
        let task = TaskBuilder::<In, Out>::new("fails")
            .handler(|_ctx, _input: In| async move { Err(TaskError::non_retryable("nope")) });
        let error = (task.def.handler)(Context::placeholder(), json!({"repo": "x"}))
            .await
            .unwrap_err();
        assert_eq!(error, TaskError::non_retryable("nope"));
    }

    #[tokio::test]
    async fn output_that_cannot_be_serialized_is_a_non_retryable_error() {
        use std::collections::HashMap;
        // JSON object keys must be strings; a tuple key cannot be serialized.
        let task = TaskBuilder::<(), HashMap<(i32, i32), i32>>::new("bad-output")
            .handler(|_ctx, _input: ()| async move { Ok(HashMap::from([((1, 2), 3)])) });
        let error = (task.def.handler)(Context::placeholder(), json!(null))
            .await
            .unwrap_err();
        assert!(!error.is_retryable());
        assert!(error.message().contains("output"), "{error}");
    }

    #[test]
    fn debug_names_the_declaration_and_says_it_is_not_all_of_it() {
        let builder = TaskBuilder::<In, Out>::new("agent-run").retries(3);
        let debug = format!("{builder:?}");
        assert!(debug.starts_with("TaskBuilder"), "{debug}");
        assert!(debug.contains("agent-run"), "{debug}");
        assert!(debug.contains(".."), "{debug}");

        let task = echo_task("report").parent(&echo_task("fetch"));
        let debug = format!("{task:?}");
        assert!(debug.starts_with("Task"), "{debug}");
        assert!(debug.contains("report"), "{debug}");
        assert!(debug.contains("fetch"), "{debug}");
        assert!(debug.contains(".."), "{debug}");
    }

    #[test]
    fn tasks_are_cheap_to_clone_and_share_the_handler() {
        let task = echo_task("agent-run");
        let clone = task.clone();
        assert!(Arc::ptr_eq(&task.def.handler, &clone.def.handler));
    }
}
