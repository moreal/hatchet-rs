 -  Durable tasks. `TaskBuilder::durable_handler` declares a task whose handler
    is given a `DurableContext` instead of a `Context`, and which may pause on
    the *engine* rather than on the worker: a worker that dies while a durable
    task is waiting does not lose the wait, because the engine keeps an event
    log per task run. The task is assigned again, the handler runs **from the
    top**, and every durable step it already got through is answered at once.
    Only `durable_handler` can produce a `DurableContext`, so an ordinary
    handler cannot reach any of this by accident.

     -  `DurableContext::sleep_for`, `sleep_until`, `wait_for_event`,
        `wait_for` and `wait_for_labeled` wait on the engine. Conditions are
        the same `Condition`/`any_of` as a task's gates, so
        `wait_for(any_of([Condition::on_event("approved"), Condition::sleep(Duration::from_secs(86_400))]))`
        is "whichever comes first". Unlike a task condition, a durable event
        wait hands back what was pushed: each satisfied condition arrives as a
        `DurableEvent { key, payload }`, keyed by the condition's readable key
        and ordered by it. `wait_for_labeled` follows the official Python SDK;
        the official Go SDK has no equivalent and always sends an empty label.
     -  `DurableContext::memo(key, f)` computes a value once per task run,
        however often the handler re-runs: the engine is asked about `key`
        first, and `f` is not called at all when a value is already recorded.
        `now()` is a memo under the reserved key `__now__`, so a deadline
        computed from it does not move between attempts, and `sleep_until`
        uses it as its clock.
     -  `WorkerBuilder::durable_slots` sizes the durable slot pool, which is
        separate from `slots` and defaults to 1000 — a durable run waiting on
        the engine is not doing any work, so parked runs cannot starve the
        worker of the slots it executes ordinary tasks with. The number only
        reaches the engine when a durable task is registered; registering one
        with `durable_slots(0)` is an `Error::Config` rather than a worker the
        engine would never assign anything to.
     -  Determinism is the bargain: the handler must reach the same durable
        operations in the same order on every attempt, or the engine answers
        `Error::Nondeterminism` and the run fails **without a retry**. Do not
        branch on `invocation_count` or `retry_count`, and do not cut a durable
        wait short with `tokio::time::timeout` or a `select!` arm that goes
        elsewhere — express the alternative as a condition of the wait. A
        durable wait does end early on one thing only: the run being
        cancelled, which suppresses its report anyway.
