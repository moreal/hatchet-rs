 -  Batch tasks. `TaskBuilder::batch_handler(BatchConfig, handler)` declares a
    task whose concurrent runs the engine **buffers** and hands to one worker as
    a single action: the handler is called once with every buffered input
    (`BatchInput<I>`, keyed by `BatchMemberId`) and answers with one output per
    input (`BatchOutput<O>`), each of which is reported separately so the runs
    behind them complete or fail independently.
    `TaskBuilder::batch_broadcast_handler` is the other shape — one value for
    the whole batch, which every buffered run receives — and which of the two
    methods was called is what sets the registration's `broadcast_output`, so
    the handler's return type and the wire can never disagree.

    `BatchConfig::max_size(n)` is required; `max_interval`, `group_key` (a CEL
    expression over each run's input, such as `"input.tenant"`, which splits the
    buffer into independent per-value batches) and `group_max_runs` are
    optional. A config the engine would read as nothing — a zero size, an
    interval that rounds down to zero milliseconds, a zero group max, a blank
    group key — is an `Error::InvalidDeclaration` at registration.

     -  A member the handler leaves out of its `BatchOutput` is reported
        **failed**, and a member whose input does not deserialize into `I` fails
        on its own without ever reaching the handler. Neither costs the other
        members their outputs. Both official SDKs instead fail the whole batch
        when a member is missing, throwing away the outputs the handler did
        produce; this SDK keeps them. Reporting something for every member is
        not a nicety: a member that is never reported was measured to stay
        `Running` until the task times out, and is never assigned again.
     -  A batch task cannot set `retries`, and cannot be an `on_failure` or
        `on_success` hook — both are refused with `Error::InvalidDeclaration`
        rather than quietly changed. Engines do honour `retries` on a batch
        task, but both official SDKs force it to zero without a word; failing a
        member with a retryable `TaskError` has the engine re-batch that member
        on its own, which is what the option was reaching for. A batch task
        cannot be durable either, which the type system already sees to.
     -  Everything batch-specific is on the `BatchInput`, not on the `Context`:
        a `START_BATCH` carries no per-run identifiers at all, so
        `Context::task_run_id`, `workflow_run_id` and `retry_count` are empty
        inside a batch handler. Use `BatchInput::items` for each member's
        workflow run, `batch_id`/`batch_key` for logs, `expected_size` for the
        engine's count and `trigger_reason` for why it flushed now.
        `batch_index` and `batch_size` are `Option` because no engine measured
        has ever set them.

 -  `BATCH_MIN_ENGINE_VERSION` (`v0.98.0`) gates batch tasks, and a worker
    registering one on an older engine is refused by `WorkerBuilder::build` with
    `Error::UnsupportedFeature` before anything is registered. The value is
    measured over eleven tags: every engine from v0.80.0 up **accepts** the
    `batch` registration field, but v0.80.0 through v0.97.0 then ignore it and
    assign each run singly, while v0.98.0 and up buffer them into one
    `START_BATCH`. The official Python SDK writes down `v0.88.1` instead, but no
    code in that SDK reads that constant and the measurement contradicts it.
    Refusing is the point: an engine below the gate does not fail, it succeeds
    differently — every run is handed to a handler that expects a whole batch.
