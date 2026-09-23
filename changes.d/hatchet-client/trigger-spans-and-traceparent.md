 -  Triggering a run opens a `tracing` span named and attributed the way the
    official Go SDK names its own: `hatchet.run_workflow` around
    `Task::run_no_wait`/`run` and `Workflow::run_no_wait`/`run` (for `run`,
    held open until the result arrives), and a single `hatchet.run_workflows`
    around `Task::run_many`/`Workflow::run_many`. They are `INFO` spans with
    `instrumentor = "hatchet"`, `hatchet.workflow_name` (the name as
    declared), `hatchet.child_workflow_run_id` once the engine has answered,
    or `hatchet.num_workflows` for a bulk trigger, and they carry the
    `otel.kind`/`otel.status_code`/`otel.status_description` fields a
    `tracing-opentelemetry` layer reads, so they are exported as producer
    spans with an `Ok` or error status. No span records a run's input or
    metadata. They need no feature.

 -  A new `otel` feature (off by default) carries the trace across the engine:
    a trigger writes its span's W3C `traceparent` (version `00`) into the
    run's additional metadata under the key `"traceparent"`, the key the
    official SDKs use, and a `run_many` writes its one span's value into every
    run. This only happens when the application's subscriber has a
    `tracing-opentelemetry` 0.33 layer (the pair built on `opentelemetry`
    0.32, which is what the feature links) and the span is enabled by the
    subscriber's filter; otherwise the metadata goes out exactly as given.
    The feature links the OpenTelemetry API only, never its SDK or an
    exporter, and no OpenTelemetry type appears in this crate's API.

     -  Behaviour change with the feature and such a layer: a `traceparent`
        the caller put in `RunOpts::metadata` is replaced by the trigger's
        own, as the official Go and Python SDKs do, and the key is visible in
        the run's metadata (and in `Context::additional_metadata` on the
        worker that runs it).
