 -  `SchedulesApi::create` opens a `tracing` span named
    `hatchet.schedule_workflow`, as the official Go SDK's schedules client
    does: `instrumentor`, `hatchet.workflow_name` (the name as the caller gave
    it) and `hatchet.trigger_at` (RFC 3339), with the fields a
    `tracing-opentelemetry` layer reads for a producer span and its `Ok` or
    error status. Like Go, it adds no trace context to the scheduled run's
    metadata, and the crate links no OpenTelemetry crate.
