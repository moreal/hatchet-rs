 -  Groundwork for durable tasks: the SDK can now hold the engine's
    `v1.V1Dispatcher/DurableTask` stream open, and `Error` has gained the two
    variants a durable run can fail with. Nothing reaches them yet — declaring
    a durable task comes next — and neither is a breaking change, because
    `Error` is `#[non_exhaustive]` and code matching on it already needs a
    catch-all arm.

     -  `Error::Nondeterminism { task_run_id, invocation_count, node_id, message }`
        is the engine refusing a durable request because this attempt did not
        repeat what the last one did. A durable handler runs from the top again
        on every attempt and the engine matches each durable step against its
        event log by position, so reaching a different step — or the same steps
        in a different order — ends the run, and **retrying cannot help**: it
        is reported with `should_not_retry`. The wording of `message` comes
        from the engine and differs between supported versions, so match on the
        variant rather than on the text.
     -  `Error::DurableEntryFailed { task_run_id, invocation_count, node_id, message }`
        is a durable wait the engine ended as a failure rather than with a
        value. It could have been turned into an empty success; it is not,
        because the engine is saying the thing that was waited for went wrong.
