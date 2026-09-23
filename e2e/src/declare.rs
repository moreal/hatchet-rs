//! What the worker registers and the check triggers — one definition for
//! both containers, so a task name or an input type cannot drift between
//! the one that runs a task and the one that asks for it.
//!
//! The check builds these too, handlers and all, but never registers them:
//! it only uses them to trigger typed runs and read typed results.

use std::time::Duration;

use hatchet_client::{
    BatchConfig, BatchOutput, Condition, Context, DurableContext, Task, TaskBuilder, TaskError,
    Workflow, any_of,
};
use serde::{Deserialize, Serialize};

/// The name the worker registers under; the check finds it by this name
/// in the REST worker list (worker names carry no namespace).
pub const WORKER_NAME: &str = "e2e-worker";

/// A standalone task that logs a line and greets.
pub const GREET: &str = "e2e-greet";
/// The two-task DAG with an `on_failure` task.
pub const ORDER_FLOW: &str = "e2e-order-flow";
/// The DAG's first task; fails when the order says so.
pub const FETCH: &str = "e2e-fetch";
/// The DAG's second task, reading `FETCH`'s output.
pub const SUMMARIZE: &str = "e2e-summarize";
/// The DAG's `on_failure` task.
pub const CLEANUP: &str = "e2e-cleanup";
/// A task started by the `ORDER_EVENT` event.
pub const ACKNOWLEDGE: &str = "e2e-acknowledge";
/// A durable task that memoises a quote and waits for `APPROVAL_EVENT`.
pub const APPROVE: &str = "e2e-approve";
/// A batch task (registered only on an engine that batches).
pub const WORD_LENGTHS: &str = "e2e-word-lengths";
/// A task that publishes chunks on its output stream.
pub const STREAM: &str = "e2e-stream";
/// A task that holds until it is cancelled.
pub const HOLD: &str = "e2e-hold";

/// The event key `ACKNOWLEDGE` is registered on.
pub const ORDER_EVENT: &str = "e2e.order-created";
/// The event key `APPROVE` waits for.
pub const APPROVAL_EVENT: &str = "e2e.approved";
/// What `APPROVE` publishes once its quote is memoised and it is about to
/// wait — the check pushes the event only after seeing it.
pub const WAITING_CHUNK: &str = "waiting-for-approval";
/// What `HOLD` publishes once it is running — the check cancels only after
/// seeing it.
pub const HOLDING_CHUNK: &str = "holding";
/// What `FETCH`'s failure message says, for the check to find in the run's
/// error.
pub const FAIL_MARKER: &str = "was told to fail";
/// How many runs of `WORD_LENGTHS` the engine hands over at once.
pub const BATCH_SIZE: u32 = 3;
/// `APPROVE`'s fallback: the event, or this. The check pushes the event
/// long before.
pub const APPROVAL_DEADLINE: Duration = Duration::from_secs(3600);

/// The line `GREET` logs for `name`.
#[must_use]
pub fn greeting_log_line(name: &str) -> String {
    format!("greeting {name}")
}

/// The `index`th chunk `STREAM` publishes.
#[must_use]
pub fn stream_chunk(index: usize) -> String {
    format!("chunk-{index}")
}

/// The tasks the worker takes, by name; `WORD_LENGTHS` only when the
/// engine batches.
#[must_use]
pub fn expected_actions(batching: bool) -> Vec<&'static str> {
    let mut tasks = vec![
        GREET,
        FETCH,
        SUMMARIZE,
        CLEANUP,
        ACKNOWLEDGE,
        APPROVE,
        STREAM,
        HOLD,
    ];
    if batching {
        tasks.push(WORD_LENGTHS);
    }
    tasks
}

/// `GREET`'s input.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Greeting {
    /// Who to greet.
    pub name: String,
}

/// `GREET`'s output.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Greeted {
    /// `"Hello, <name>!"`.
    pub message: String,
}

/// `ORDER_FLOW`'s input, which every task in it receives.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Order {
    /// The order.
    pub id: String,
    /// How many items.
    pub items: u32,
    /// Makes `FETCH` fail, so `CLEANUP` runs.
    pub fail: bool,
}

/// `FETCH`'s output.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Fetched {
    /// `items * 7`.
    pub total: u32,
}

/// `SUMMARIZE`'s output.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Summary {
    /// `"order <id> has <items> item(s) worth <total>"`.
    pub message: String,
}

/// `CLEANUP`'s output.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Cleaned {
    /// The tasks `Context::step_run_errors` named.
    pub saw: Vec<String>,
}

/// `ACKNOWLEDGE`'s input: the event's payload.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct OrderCreated {
    /// The order.
    pub order_id: String,
}

/// `ACKNOWLEDGE`'s output.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Acknowledged {
    /// The order from the event.
    pub order_id: String,
}

/// `APPROVE`'s input.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Approval {
    /// What is being approved.
    pub id: String,
}

/// `APPROVE`'s output.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Approved {
    /// `"Q-<id>"`, memoised before the wait.
    pub quote_id: String,
    /// The `by` of the approval event's payload; `None` if the deadline
    /// fired instead.
    pub approved_by: Option<String>,
}

/// `WORD_LENGTHS`'s input.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Word {
    /// The word.
    pub text: String,
}

/// `WORD_LENGTHS`'s output, per run.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Measured {
    /// The word's length.
    pub len: usize,
    /// How many runs the handler was given together with this one.
    pub batch_size: usize,
}

/// `STREAM`'s input.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Chunks {
    /// How many chunks to publish.
    pub count: usize,
}

/// `STREAM`'s output.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Streamed {
    /// How many chunks it published.
    pub sent: usize,
}

/// `HOLD`'s input.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Hold {
    /// How long to hold if nobody cancels.
    pub seconds: u64,
}

/// `HOLD`'s output, if it is never cancelled.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Held {
    /// Always `true`.
    pub finished: bool,
}

/// Every declaration, built once.
pub struct Declarations {
    /// [`GREET`].
    pub greet: Task<Greeting, Greeted>,
    /// [`FETCH`], inside [`ORDER_FLOW`].
    pub fetch: Task<Order, Fetched>,
    /// [`SUMMARIZE`], inside [`ORDER_FLOW`].
    pub summarize: Task<Order, Summary>,
    /// [`CLEANUP`], [`ORDER_FLOW`]'s `on_failure` task.
    pub cleanup: Task<Order, Cleaned>,
    /// [`ORDER_FLOW`].
    pub order_flow: Workflow,
    /// [`ACKNOWLEDGE`].
    pub acknowledge: Task<OrderCreated, Acknowledged>,
    /// [`APPROVE`].
    pub approve: Task<Approval, Approved>,
    /// [`WORD_LENGTHS`].
    pub word_lengths: Task<Word, Measured>,
    /// [`STREAM`].
    pub stream: Task<Chunks, Streamed>,
    /// [`HOLD`].
    pub hold: Task<Hold, Held>,
}

/// Builds every declaration.
#[must_use]
pub fn declarations() -> Declarations {
    let greet = TaskBuilder::<Greeting, Greeted>::new(GREET).handler(
        |ctx: Context, input: Greeting| async move {
            // A log line that does not reach the engine is the check's to
            // notice (scenario `task-log-rest`), not a reason to fail the run.
            if let Err(error) = ctx.log(greeting_log_line(&input.name)).await {
                tracing::warn!(%error, "the log line was not delivered");
            }
            Ok(Greeted {
                message: format!("Hello, {}!", input.name),
            })
        },
    );

    let fetch = TaskBuilder::<Order, Fetched>::new(FETCH).handler(
        |_ctx: Context, order: Order| async move {
            if order.fail {
                return Err(TaskError::non_retryable(format!(
                    "order {} {FAIL_MARKER}",
                    order.id
                )));
            }
            Ok(Fetched {
                total: order.items * 7,
            })
        },
    );

    let fetch_for_summary = fetch.clone();
    let summarize = TaskBuilder::<Order, Summary>::new(SUMMARIZE)
        .handler(move |ctx: Context, order: Order| {
            let fetch = fetch_for_summary.clone();
            async move {
                let fetched: Fetched = ctx.parent_output(&fetch)?;
                Ok(Summary {
                    message: format!(
                        "order {} has {} item(s) worth {}",
                        order.id, order.items, fetched.total
                    ),
                })
            }
        })
        .parent(&fetch);

    let cleanup = TaskBuilder::<Order, Cleaned>::new(CLEANUP).handler(
        |ctx: Context, order: Order| async move {
            let saw: Vec<String> = ctx.step_run_errors().keys().cloned().collect();
            if let Err(error) = ctx
                .log(format!(
                    "cleanup of order {} saw failures in {saw:?}",
                    order.id
                ))
                .await
            {
                tracing::warn!(%error, "the log line was not delivered");
            }
            Ok(Cleaned { saw })
        },
    );

    let order_flow = Workflow::new(ORDER_FLOW)
        .task(&fetch)
        .task(&summarize)
        .on_failure(&cleanup);

    let acknowledge = TaskBuilder::<OrderCreated, Acknowledged>::new(ACKNOWLEDGE)
        .on_events([ORDER_EVENT])
        .handler(|_ctx: Context, input: OrderCreated| async move {
            Ok(Acknowledged {
                order_id: input.order_id,
            })
        });

    let approve = TaskBuilder::<Approval, Approved>::new(APPROVE).durable_handler(
        |ctx: DurableContext, input: Approval| async move {
            let quote_id: String = ctx
                .memo(&format!("quote-{}", input.id), || async {
                    Ok(format!("Q-{}", input.id))
                })
                .await?;
            // Tells the check the wait is next. The chunk goes out before
            // the wait is registered, so the check re-pushes the event
            // until the run ends (plan, Corrections 11).
            if let Err(error) = ctx.put_stream(WAITING_CHUNK).await {
                tracing::warn!(%error, "the waiting chunk was not published");
            }
            let matched = ctx
                .wait_for(any_of([
                    Condition::on_event(APPROVAL_EVENT),
                    Condition::sleep(APPROVAL_DEADLINE),
                ]))
                .await?;
            let approved_by = matched
                .iter()
                .find(|event| event.key == APPROVAL_EVENT)
                .and_then(|event| event.payload.get("by"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            Ok(Approved {
                quote_id,
                approved_by,
            })
        },
    );

    let word_lengths = TaskBuilder::<Word, Measured>::new(WORD_LENGTHS).batch_handler(
        // `max_interval` only so that a batch the engine never fills still
        // ends, as a failure the check can report rather than a hang.
        BatchConfig::max_size(BATCH_SIZE).max_interval(Duration::from_secs(2)),
        |_ctx, batch| async move {
            let size = batch.len();
            let mut output = BatchOutput::new();
            for (id, word) in batch.iter() {
                output = output.ok(
                    id.clone(),
                    Measured {
                        len: word.text.len(),
                        batch_size: size,
                    },
                );
            }
            Ok(output)
        },
    );

    let stream = TaskBuilder::<Chunks, Streamed>::new(STREAM).handler(
        |ctx: Context, input: Chunks| async move {
            for index in 0..input.count {
                // A chunk that fails to publish fails the run: the check is
                // there to see that every chunk arrives.
                ctx.put_stream(stream_chunk(index)).await?;
                // Pacing, not synchronisation: separate chunks, as a real
                // handler's progress would be.
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok(Streamed { sent: input.count })
        },
    );

    let hold = TaskBuilder::<Hold, Held>::new(HOLD)
        .execution_timeout(Duration::from_secs(300))
        .handler(|ctx: Context, input: Hold| async move {
            if let Err(error) = ctx.put_stream(HOLDING_CHUNK).await {
                tracing::warn!(%error, "the holding chunk was not published");
            }
            tokio::select! {
                () = ctx.cancelled() => Err(TaskError::non_retryable("cancelled while holding")),
                () = tokio::time::sleep(Duration::from_secs(input.seconds)) => {
                    Ok(Held { finished: true })
                }
            }
        });

    Declarations {
        greet,
        fetch,
        summarize,
        cleanup,
        order_flow,
        acknowledge,
        approve,
        word_lengths,
        stream,
        hold,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{
        ACKNOWLEDGE, APPROVE, CLEANUP, FETCH, GREET, HOLD, ORDER_FLOW, STREAM, SUMMARIZE,
        WORD_LENGTHS, declarations, expected_actions,
    };

    #[test]
    fn every_declaration_carries_the_name_its_constant_says() {
        let d = declarations();
        assert_eq!(d.greet.name(), GREET);
        assert_eq!(d.fetch.name(), FETCH);
        assert_eq!(d.summarize.name(), SUMMARIZE);
        assert_eq!(d.cleanup.name(), CLEANUP);
        assert_eq!(d.order_flow.name(), ORDER_FLOW);
        assert_eq!(d.acknowledge.name(), ACKNOWLEDGE);
        assert_eq!(d.approve.name(), APPROVE);
        assert_eq!(d.word_lengths.name(), WORD_LENGTHS);
        assert_eq!(d.stream.name(), STREAM);
        assert_eq!(d.hold.name(), HOLD);
    }

    #[test]
    fn the_batch_task_is_expected_only_where_the_engine_batches() {
        assert!(expected_actions(true).contains(&WORD_LENGTHS));
        assert!(!expected_actions(false).contains(&WORD_LENGTHS));
        assert_eq!(
            expected_actions(true).len(),
            expected_actions(false).len() + 1
        );
    }

    /// The SDK lowercases registered names, and the check matches actions
    /// by `:<task>` suffix — so names must be lowercase and distinct.
    #[test]
    fn task_names_are_lowercase_and_distinct() {
        let names = expected_actions(true);
        let distinct: BTreeSet<_> = names.iter().collect();
        assert_eq!(distinct.len(), names.len(), "{names:?}");
        for name in names {
            assert_eq!(name, name.to_ascii_lowercase());
        }
    }
}
