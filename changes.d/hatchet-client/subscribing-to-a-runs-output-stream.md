 -  Reading back what `Context::put_stream` publishes, which until now had no
    reader at all. Four ways in, all `async fn -> Result<OutputStream>`:
    `RunsClient::stream(run_id)`, `RunsClient::stream_by_metadata(key, value)`,
    `RunHandle::stream()` and `WorkflowRunHandle::stream()`. `OutputStream` is
    a named type (not `impl Stream`), so it can be stored in a struct and moved
    into a task: it is `Send`, `Unpin` and `'static`, implements
    `futures_core::Stream<Item = Result<StreamChunk>>` — through the
    `tokio_stream::Stream` re-export, so **no new dependency** — and has an
    inherent `next()` for callers who would rather not import a trait.
    Dropping it closes the subscription. Opening one waits up to five seconds
    for the engine to answer and then hands the stream back still opening —
    neither supported engine sends anything on a fresh subscription until it
    has an event — and the subscription that waited is the one the stream goes
    on with, so nothing published in the meantime is lost.

    ~~~~ rust
    let mut chunks = client.runs().stream(run.id()).await?;
    while let Some(chunk) = chunks.next().await {
        print!("{}", chunk?.payload);
    }
    ~~~~

 -  `StreamChunk { run_id, task_run_id, index: Option<i64>, payload: String }`.
    `run_id` is what splits a metadata subscription that covers several runs;
    `task_run_id` is what splits two tasks of one workflow run streaming at
    once, because `put_stream` numbers chunks per task run. `index` is
    `Option` because the wire field is `optional` — both supported engines do
    fill it, with exactly the 0-based numbers `put_stream` sent, so no version
    gate was needed.

 -  Chunks are put back into `event_index` order per task run, and a hole is
    reported rather than waited out:
    `Error::StreamGap { task_run_id, expected, got }` is yielded as **one item
    of the stream** — one item per missing stretch, in the place that stretch
    would have taken — and the stream then carries on from where the engine
    is. (Adding a variant is not a breaking change — `Error` is
    `#[non_exhaustive]`.) A sequence starts at the first index that
    subscription sees, so joining a run in progress is not reported as having
    lost everything before it; an index at or below the last one delivered is
    dropped rather than handed over twice, which is what makes reconnecting
    safe. None of the three official SDKs uses `event_index` at all, so the
    ordering rules here are this SDK's own — and they are needed: a v0.107.0
    engine was observed dropping chunks silently.

 -  The subscription reconnects under the SDK's existing stream backoff, which
    is a deliberate difference from the official Go SDK (it reconnects only
    metadata subscriptions, and lets a run-id stream end at EOF). `hangup`
    ends the stream cleanly and is never followed by a reconnect — reattaching
    to a finished run would loop for ever — and what is still held is released
    before the end. A failure reconnecting cannot fix is the stream's last
    item (`Error::ResultStream`) rather than silence, which would be
    indistinguishable from a run with no output. Only `event_type == STREAM`
    is treated as a chunk, as in the official Go SDK; `resource_type` is not
    looked at, so a chunk cannot disappear if the engine labels it
    differently.

 -  **Read the stream before you trigger, if you need the first chunk.** A run
    id does not exist until the run is triggered (the engine answers `NotFound`
    for one it does not know, which `stream` reports as `Error::Grpc`), so a
    run-id subscription is opened after the run has started and can miss what
    was published in between: against v0.80.0, a subscription opened four
    seconds after the trigger began at chunk 1 and chunk 0 never arrived. The
    race-free pattern is a metadata subscription opened *first*:

    ~~~~ rust
    let mut chunks = client.runs().stream_by_metadata("job", &tag).await?;
    let run = summarise
        .run_no_wait(&client, &input, RunOpts::default().metadata("job", tag.as_str()))
        .await?;
    ~~~~

    Both halves of the pair must be non-blank (`Error::InvalidArgument`, before
    the wire); neither is checked for `':'`, unlike `TasksFilter`'s metadata,
    because these are two separate proto fields with no encoding ambiguity.

 -  `Context::put_stream` now warns what it could not refuse: a chunk goes out
    as `bytes` and comes back as `string`, so a payload that is not UTF-8
    poisons that run's whole output stream — every subscriber is ended with
    `Internal: … string field contains invalid UTF-8`, and resubscribing
    breaks on the same event. A reader sees a few reconnects (that code is
    worth retrying in general) and then one `Error::ResultStream` carrying it,
    after which the stream ends — it does not hang. The signature takes
    `impl Into<Vec<u8>>` and cannot reject it at compile time; send text.
