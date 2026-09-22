 -  `WorkerBuilder::stream_error_drain(Duration)`: how long `Worker::run`
    gives the runs in flight to report when the engine ends the action stream
    in a way reconnecting cannot fix. Defaults to 30 seconds, the same as
    `shutdown_grace`, because it is the drain of a graceful shutdown reached
    by another route. `Duration::ZERO` restores the old behaviour.

 -  **breaking (behaviour):** a fatal stream error no longer drops the runs in
    flight without reporting them. Only the credential codes still do:
    `Unauthenticated` and `PermissionDenied` mean nothing this worker says
    would be accepted over that connection, so its runs are dropped where
    they stand and no `Unsubscribe` is attempted. Every other fatal end —
    `InvalidArgument`, `FailedPrecondition`, `NotFound`, `Unimplemented`, or
    too many unclassified failures in a row — leaves a working connection:
    the worker unsubscribes at once, keeps heartbeating so the engine does
    not give it up for dead and hand its runs to someone else, waits up to
    `stream_error_drain` for the runs to report, asks the stragglers to stop,
    and only then returns the error. Work that could have been reported was
    being thrown away in four of the six fatal cases, which is the more
    expensive of the two mistakes.

    The *classification* of stream errors is unchanged and still matches the
    official Go SDK (`pkg/client/retry/stream.go:77-79`); what differs is
    what happens after a fatal one. The Go SDK's listen loop surfaces the
    error and drops what was in flight, so this is a deliberate difference,
    in the same spirit as the graceful-shutdown one already listed.

    ~~~~ rust
    let worker = client
        .worker("mac-studio-1")
        .register(&task)
        // Long runs: give them longer than the default half-minute.
        .stream_error_drain(Duration::from_secs(120))
        .build()
        .await?;
    ~~~~
