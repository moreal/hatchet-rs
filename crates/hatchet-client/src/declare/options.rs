//! Options that refine how Hatchet schedules a task.

use hatchet_proto::root::WorkerLabels;
use hatchet_proto::v1;

/// What happens to runs beyond a concurrency limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConcurrencyLimitStrategy {
    /// Cancel the oldest running run to make room (the engine default).
    CancelInProgress,
    /// Queue runs and take them round-robin across groups.
    GroupRoundRobin,
    /// Cancel the newly arriving run.
    CancelNewest,
}

/// How a workflow's runs are pinned to the worker that started them.
///
/// Set it with [`Workflow::sticky`](crate::Workflow::sticky), or with
/// [`TaskBuilder::sticky`](crate::TaskBuilder::sticky) for a standalone
/// task. It is also what makes a child run's own sticky pinning
/// meaningful: the engine's own comment on `desired_worker_id` says it
/// "requires the workflow definition to have a sticky strategy".
///
/// ```
/// use hatchet_client::{StickyStrategy, Workflow, TaskBuilder};
///
/// let load = TaskBuilder::<(), ()>::new("load").handler(|_ctx, _input| async { Ok(()) });
/// let index = TaskBuilder::<(), ()>::new("index").handler(|_ctx, _input| async { Ok(()) });
/// // Both tasks want the same machine's warm cache.
/// let build = Workflow::new("build-index")
///     .sticky(StickyStrategy::Soft)
///     .task(&load)
///     .task(&index);
/// # let _ = build;
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StickyStrategy {
    /// Prefer the worker that ran the first task of the run, and fall back
    /// to another when it cannot be used. Observed against `hatchet-lite`
    /// (both supported versions): a run's tasks landed on the same worker
    /// 4/4 times, against 2/4 (v0.107.0) and 0/4 (v0.80.0) for a run with no
    /// sticky strategy.
    Soft,
    /// Only that worker may run the rest of the run. Observed against
    /// `hatchet-lite` (both supported versions): a run's tasks landed on the
    /// same worker 4/4 times, **and when that worker was gone (a graceful
    /// shutdown), the run's remaining tasks never ran** — not even when
    /// another worker was registered and serving the same action. A `HARD`
    /// run whose worker disappears is stranded, not rescheduled.
    Hard,
}

impl StickyStrategy {
    pub(crate) fn to_proto(self) -> i32 {
        let proto = match self {
            Self::Soft => v1::StickyStrategy::Soft,
            Self::Hard => v1::StickyStrategy::Hard,
        };
        proto as i32
    }
}

/// A concurrency limit keyed by a CEL expression over the run's input.
///
/// Set a [`strategy`](Concurrency::strategy) if runs beyond the limit should
/// *wait*: without one the engine applies its own default, and that default
/// does not queue. Observed against `hatchet-lite`: with
/// [`max_runs(1)`](Concurrency::max_runs), no strategy and two runs sharing a
/// key, one of the two ended as
/// [`Error::RunFailed`](crate::Error::RunFailed) with an empty message —
/// cancelled rather than queued (which of the two it was, was not
/// determined). With
/// [`ConcurrencyLimitStrategy::GroupRoundRobin`] the second run waits for the
/// first and then runs.
///
/// ```
/// use hatchet_client::{Concurrency, ConcurrencyLimitStrategy, TaskBuilder};
///
/// let sync = TaskBuilder::<(), ()>::new("sync")
///     .workflow_concurrency(
///         Concurrency::expr("input.account_id")
///             .max_runs(1)
///             .strategy(ConcurrencyLimitStrategy::GroupRoundRobin),
///     )
///     .handler(|_ctx, _input| async { Ok(()) });
/// # let _ = sync;
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Concurrency {
    expression: String,
    max_runs: Option<u32>,
    strategy: Option<ConcurrencyLimitStrategy>,
    name: Option<String>,
    is_tenant_scoped: bool,
    max_runs_expression: Option<String>,
}

impl Concurrency {
    /// Groups runs by the value of a CEL expression such as `input.device_id`.
    pub fn expr(expression: impl Into<String>) -> Self {
        Self {
            expression: expression.into(),
            max_runs: None,
            strategy: None,
            name: None,
            is_tenant_scoped: false,
            max_runs_expression: None,
        }
    }

    /// How many runs of one group may execute at once (engine default: 1).
    pub fn max_runs(mut self, max_runs: u32) -> Self {
        self.max_runs = Some(max_runs);
        self
    }

    /// What to do with runs beyond the limit.
    ///
    /// Leaving this unset leaves the choice to the engine, which cancels
    /// rather than queues: observed against `hatchet-lite`, the run that lost
    /// ended as [`Error::RunFailed`](crate::Error::RunFailed) with an empty
    /// message. [`ConcurrencyLimitStrategy::GroupRoundRobin`] is the strategy
    /// that makes a run wait its turn.
    pub fn strategy(mut self, strategy: ConcurrencyLimitStrategy) -> Self {
        self.strategy = Some(strategy);
        self
    }

    /// Names this entry. Required for a tenant-scoped strategy, where the
    /// name is what makes two workflows share one limit. What the engine does
    /// with the name of an entry that is not tenant-scoped was not verified.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Shares this limit with every other workflow declaring a tenant-scoped
    /// entry of the same [`name`](Concurrency::name), rather than keeping it
    /// to this workflow.
    ///
    /// A tenant-scoped entry without a name is an
    /// [`Error::InvalidDeclaration`](crate::Error::InvalidDeclaration) at
    /// registration.
    pub fn tenant_scoped(mut self) -> Self {
        self.is_tenant_scoped = true;
        self
    }

    /// Takes the limit from a CEL expression over the run's input instead of
    /// a fixed number, evaluated per group; the group's effective limit is
    /// the value from its most recently created task. Overrides
    /// [`max_runs`](Concurrency::max_runs) for the groups it applies to; both
    /// may be set, and `max_runs` then stays the static default.
    pub fn max_runs_expression(mut self, expression: impl Into<String>) -> Self {
        self.max_runs_expression = Some(expression.into());
        self
    }

    /// Checks that this concurrency limit can be sent to the engine.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.max_runs == Some(0) {
            return Err("concurrency max_runs must be at least 1".to_string());
        }
        if self.is_tenant_scoped && self.name.is_none() {
            return Err(
                "a tenant-scoped concurrency entry needs a name; it is what makes two \
                 workflows share one limit"
                    .to_string(),
            );
        }
        Ok(())
    }

    pub(crate) fn to_proto(&self) -> v1::Concurrency {
        v1::Concurrency {
            expression: self.expression.clone(),
            max_runs: self.max_runs.map(saturating_i32),
            limit_strategy: self.strategy.map(|strategy| {
                let proto = match strategy {
                    ConcurrencyLimitStrategy::CancelInProgress => {
                        v1::ConcurrencyLimitStrategy::CancelInProgress
                    }
                    ConcurrencyLimitStrategy::GroupRoundRobin => {
                        v1::ConcurrencyLimitStrategy::GroupRoundRobin
                    }
                    ConcurrencyLimitStrategy::CancelNewest => {
                        v1::ConcurrencyLimitStrategy::CancelNewest
                    }
                };
                proto as i32
            }),
            name: self.name.clone(),
            is_tenant_scoped: self.is_tenant_scoped.then_some(true),
            max_runs_expression: self.max_runs_expression.clone(),
        }
    }
}

/// Consumption of a static rate limit that already exists on the engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RateLimit {
    key: String,
    units: u32,
}

impl RateLimit {
    /// Each run consumes `units` of the rate limit named `key`.
    pub fn new(key: impl Into<String>, units: u32) -> Self {
        Self {
            key: key.into(),
            units,
        }
    }

    pub(crate) fn to_proto(&self) -> v1::CreateTaskRateLimit {
        v1::CreateTaskRateLimit {
            key: self.key.clone(),
            units: Some(saturating_i32(self.units)),
            ..Default::default()
        }
    }
}

/// A worker label value: a string or an integer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LabelValue {
    /// A string label such as `"macos"`.
    Str(String),
    /// An integer label such as `16`.
    Int(i32),
}

impl From<&str> for LabelValue {
    fn from(value: &str) -> Self {
        Self::Str(value.to_string())
    }
}

impl From<String> for LabelValue {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<i32> for LabelValue {
    fn from(value: i32) -> Self {
        Self::Int(value)
    }
}

impl LabelValue {
    /// The label as the engine takes it, whether it is being registered with
    /// a worker or upserted from a running task.
    pub(crate) fn to_proto(&self) -> WorkerLabels {
        match self {
            Self::Str(value) => WorkerLabels {
                str_value: Some(value.clone()),
                int_value: None,
            },
            Self::Int(value) => WorkerLabels {
                str_value: None,
                int_value: Some(*value),
            },
        }
    }
}

/// A label a task wants its worker to have.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DesiredLabel {
    value: LabelValue,
    comparator: v1::WorkerLabelComparator,
    required: bool,
    weight: Option<i32>,
}

impl DesiredLabel {
    fn new(value: impl Into<LabelValue>, comparator: v1::WorkerLabelComparator) -> Self {
        Self {
            value: value.into(),
            comparator,
            required: false,
            weight: None,
        }
    }

    /// The worker's label equals `value`.
    #[allow(clippy::should_implement_trait)]
    pub fn eq(value: impl Into<LabelValue>) -> Self {
        Self::new(value, v1::WorkerLabelComparator::Equal)
    }

    /// The worker's label differs from `value`.
    #[allow(clippy::should_implement_trait)]
    pub fn ne(value: impl Into<LabelValue>) -> Self {
        Self::new(value, v1::WorkerLabelComparator::NotEqual)
    }

    /// The worker's label is greater than `value`.
    pub fn gt(value: impl Into<LabelValue>) -> Self {
        Self::new(value, v1::WorkerLabelComparator::GreaterThan)
    }

    /// The worker's label is at least `value`.
    pub fn gte(value: impl Into<LabelValue>) -> Self {
        Self::new(value, v1::WorkerLabelComparator::GreaterThanOrEqual)
    }

    /// The worker's label is less than `value`.
    pub fn lt(value: impl Into<LabelValue>) -> Self {
        Self::new(value, v1::WorkerLabelComparator::LessThan)
    }

    /// The worker's label is at most `value`.
    pub fn lte(value: impl Into<LabelValue>) -> Self {
        Self::new(value, v1::WorkerLabelComparator::LessThanOrEqual)
    }

    /// Only workers satisfying this label may take the task.
    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }

    /// How strongly to prefer workers satisfying this label.
    pub fn weight(mut self, weight: i32) -> Self {
        self.weight = Some(weight);
        self
    }

    pub(crate) fn to_proto(&self) -> v1::DesiredWorkerLabels {
        let (str_value, int_value) = match &self.value {
            LabelValue::Str(value) => (Some(value.clone()), None),
            LabelValue::Int(value) => (None, Some(*value)),
        };
        v1::DesiredWorkerLabels {
            str_value,
            int_value,
            required: Some(self.required),
            comparator: Some(self.comparator as i32),
            weight: self.weight,
        }
    }
}

/// Run priority; higher runs are scheduled first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Priority {
    /// Priority 1.
    Low,
    /// Priority 2.
    Medium,
    /// Priority 3.
    High,
}

impl Priority {
    pub(crate) fn to_proto(self) -> i32 {
        match self {
            Self::Low => 1,
            Self::Medium => 2,
            Self::High => 3,
        }
    }
}

pub(crate) fn saturating_i32(value: u32) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hatchet_proto::v1;

    #[test]
    fn concurrency_maps_expression_max_runs_and_strategy() {
        let concurrency = Concurrency::expr("input.device_id")
            .max_runs(1)
            .strategy(ConcurrencyLimitStrategy::GroupRoundRobin);
        assert_eq!(
            concurrency.to_proto(),
            v1::Concurrency {
                expression: "input.device_id".to_string(),
                max_runs: Some(1),
                limit_strategy: Some(v1::ConcurrencyLimitStrategy::GroupRoundRobin as i32),
                ..Default::default()
            }
        );
    }

    #[test]
    fn concurrency_max_runs_zero_is_invalid() {
        let err = Concurrency::expr("input.user")
            .max_runs(0)
            .validate()
            .unwrap_err();
        assert!(err.contains("max_runs"), "{err}");
    }

    #[test]
    fn concurrency_without_max_runs_or_with_a_positive_one_is_valid() {
        assert!(Concurrency::expr("input.user").validate().is_ok());
        assert!(
            Concurrency::expr("input.user")
                .max_runs(1)
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn concurrency_leaves_unset_fields_to_the_engine_defaults() {
        assert_eq!(
            Concurrency::expr("input.user").to_proto(),
            v1::Concurrency {
                expression: "input.user".to_string(),
                ..Default::default()
            }
        );
    }

    #[test]
    fn every_strategy_maps_to_its_proto_value() {
        use ConcurrencyLimitStrategy::*;
        for (ours, theirs) in [
            (
                CancelInProgress,
                v1::ConcurrencyLimitStrategy::CancelInProgress,
            ),
            (
                GroupRoundRobin,
                v1::ConcurrencyLimitStrategy::GroupRoundRobin,
            ),
            (CancelNewest, v1::ConcurrencyLimitStrategy::CancelNewest),
        ] {
            let proto = Concurrency::expr("x").strategy(ours).to_proto();
            assert_eq!(proto.limit_strategy, Some(theirs as i32));
        }
    }

    #[test]
    fn concurrency_maps_the_name_tenant_scope_and_max_runs_expression() {
        let concurrency = Concurrency::expr("input.tenant")
            .name("per-tenant")
            .tenant_scoped()
            .max_runs_expression("input.limit");
        assert_eq!(
            concurrency.to_proto(),
            v1::Concurrency {
                expression: "input.tenant".to_string(),
                name: Some("per-tenant".to_string()),
                is_tenant_scoped: Some(true),
                max_runs_expression: Some("input.limit".to_string()),
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_workflow_scoped_entry_sends_neither_the_tenant_flag_nor_a_name() {
        // The Go SDK sets `Name` only when it is non-empty and
        // `IsTenantScoped` only when true (declaration.go:763-791); an
        // unset optional is how the engine hears "default".
        let proto = Concurrency::expr("input.user").max_runs(2).to_proto();
        assert_eq!(proto.name, None);
        assert_eq!(proto.is_tenant_scoped, None);
        assert_eq!(proto.max_runs_expression, None);
    }

    #[test]
    fn a_tenant_scoped_entry_without_a_name_is_invalid() {
        let err = Concurrency::expr("input.tenant")
            .tenant_scoped()
            .validate()
            .unwrap_err();
        assert!(err.contains("name"), "{err}");
    }

    #[test]
    fn static_rate_limit_maps_key_and_units() {
        assert_eq!(
            RateLimit::new("github-api", 2).to_proto(),
            v1::CreateTaskRateLimit {
                key: "github-api".to_string(),
                units: Some(2),
                ..Default::default()
            }
        );
    }

    #[test]
    fn required_string_label() {
        assert_eq!(
            DesiredLabel::eq("macos").required().to_proto(),
            v1::DesiredWorkerLabels {
                str_value: Some("macos".to_string()),
                int_value: None,
                required: Some(true),
                comparator: Some(v1::WorkerLabelComparator::Equal as i32),
                weight: None,
            }
        );
    }

    #[test]
    fn weighted_integer_label() {
        assert_eq!(
            DesiredLabel::gte(8).weight(50).to_proto(),
            v1::DesiredWorkerLabels {
                str_value: None,
                int_value: Some(8),
                required: Some(false),
                comparator: Some(v1::WorkerLabelComparator::GreaterThanOrEqual as i32),
                weight: Some(50),
            }
        );
    }

    #[test]
    fn every_comparator_maps_to_its_proto_value() {
        use v1::WorkerLabelComparator as C;
        for (label, comparator) in [
            (DesiredLabel::eq(1), C::Equal),
            (DesiredLabel::ne(1), C::NotEqual),
            (DesiredLabel::gt(1), C::GreaterThan),
            (DesiredLabel::gte(1), C::GreaterThanOrEqual),
            (DesiredLabel::lt(1), C::LessThan),
            (DesiredLabel::lte(1), C::LessThanOrEqual),
        ] {
            assert_eq!(label.to_proto().comparator, Some(comparator as i32));
        }
    }

    #[test]
    fn priorities_are_one_to_three() {
        assert_eq!(Priority::Low.to_proto(), 1);
        assert_eq!(Priority::Medium.to_proto(), 2);
        assert_eq!(Priority::High.to_proto(), 3);
    }

    #[test]
    fn every_sticky_strategy_maps_to_its_proto_value() {
        assert_eq!(
            StickyStrategy::Soft.to_proto(),
            v1::StickyStrategy::Soft as i32
        );
        assert_eq!(
            StickyStrategy::Hard.to_proto(),
            v1::StickyStrategy::Hard as i32
        );
    }
}
