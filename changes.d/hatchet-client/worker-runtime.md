 -  `WorkerBuilder`/`Worker`: `Register` with worker labels, slot config and
    runtime info; a `ListenV2` loop that reconnects with full-jitter backoff and
    classifies stream errors; a 4-second heartbeat measured from the end of each
    beat; a slot semaphore; a cancellation token per run; panic capture;
    STARTED/COMPLETED/FAILED reporting, with `should_not_retry` for
    non-retryable failures.
 -  Graceful shutdown that waits for the runs in flight (the Python SDK's
    behaviour, not Go's): stop listening, `Unsubscribe`, keep heartbeating, wait
    up to `WorkerBuilder::shutdown_grace` (default 30 s), then cancel the
    stragglers. `Worker::run_until_shutdown()` wires that to `SIGINT`/`SIGTERM`,
    and a second signal gives up on the drain immediately.
 -  `ShutdownHandle`, for stopping a worker from anywhere.
