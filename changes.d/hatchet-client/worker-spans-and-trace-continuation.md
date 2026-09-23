 -  A worker runs each action inside a `tracing` span named
    `hatchet.start_step_run`, as the official Go SDK's middleware does: a
    consumer span with `instrumentor`, `hatchet.tenant_id`,
    `hatchet.worker_id`, `hatchet.workflow_run_id`, `hatchet.step_run_id`,
    `hatchet.step_id`, `hatchet.action_name`, `hatchet.step_name` and
    `hatchet.retry_count`, plus `hatchet.workflow_id`,
    `hatchet.workflow_version_id`, `hatchet.parent_workflow_run_id`,
    `hatchet.child_workflow_index` and `hatchet.child_workflow_key` when the
    action has them. Durable runs get the same span. The handler runs inside
    it, and it ends with an `Ok` status, or an error status carrying the
    message when the handler fails or panics; a cancelled run's status is
    left unset. A batch is one such span for the whole batch, with
    `hatchet.action_name`, `hatchet.batch_id` and `hatchet.batch_size` (the
    last two are this SDK's own; Go defines no batch attribute). An
    engine-sent cancellation opens `hatchet.cancel_step_run` with
    `hatchet.step_run_id`, as the official Python SDK does; Go opens no span
    there. No span records a run's input, output or metadata.

 -  With the `otel` feature, a worker makes `hatchet.start_step_run` a child
    of the `traceparent` in the action's additional metadata, so a trace
    started by a trigger continues in the run. A value that is not a valid
    W3C `traceparent` (missing, not a string, empty, the wrong length,
    uppercase hex, version `ff`, an all-zero id) is ignored and the run starts
    a trace of its own. Only `traceparent` is read; a `tracestate` is left in
    the metadata as it arrived. When a `traceparent` arrives and the
    subscriber has no `tracing-opentelemetry` 0.33 layer, the worker warns
    once per process.

 -  `Context::spawn`, `Context::spawn_workflow` and `Context::run` open
    `hatchet.run_workflow` (`Context::run` holds it until the child's result)
    and `DurableContext::spawn` and `DurableContext::spawn_many` open
    `hatchet.run_workflow` and `hatchet.run_workflows`, inside the run's span,
    with `hatchet.child_workflow_run_id` once the engine has answered. With
    the `otel` feature each child's trigger carries its span's
    `traceparent`, so the child continues the parent's trace. A durable spawn
    replayed after a restart sends a new `traceparent`.

 -  `EventsClient::push` opens `hatchet.push_event` (`hatchet.event_key`, the
    key as given, before the namespace) and `EventsClient::bulk_push` one
    `hatchet.bulk_push_event` (`hatchet.num_events`), both producer spans, as
    the official Go SDK does. With the `otel` feature every pushed event
    carries its span's `traceparent` in its additional metadata, replacing a
    value the caller put there.
