 -  `RunHandle::cancel()` and `WorkflowRunHandle::cancel()` stop the run the
    handle names. Each is one `CancelTasks` call carrying that run id and
    nothing else — measured on both supported engine versions: a workflow run
    id cancels every task of the run that exists when the call arrives, so no
    lookup of the run's tasks is needed first. A task the engine has not
    created yet is *not* covered and will still run, so a run that fans out
    over time may need cancelling more than once. Nothing is handed back,
    because there would be nothing to check: the engine echoes the ids it was
    given, and a run that is already over — or an id that names nothing at
    all — comes back as "cancelled" too. The run's handler sees the
    cancellation as `Context::cancelled`; a waiter sees
    `Error::RunCancelled`.

 -  **breaking (behaviour, not signatures):** a run handle now holds a clone
    of the `Client` it was started from, which is what lets it cancel and
    wait on its own. No signature changes, and a `Client` is one `Arc`, so
    the cost is a reference. What changes is lifetime: a handle used to
    *borrow* the client's subscription, so once the last `Client` clone was
    dropped, `result()` failed with `Error::ResultStream` however long you
    waited. That trap is gone — a handle stays usable after the client it
    came from goes out of scope. Code that relied on the old failure (there
    is no good reason to) would now wait for the run instead. Nothing leaks:
    the client's result listener holds no `Client`, so a handle cannot make a
    reference cycle.

    Before:

    ~~~~ rust
    let handle = {
        let client = Client::builder().build()?;
        task.run_no_wait(&client, &input, RunOpts::default()).await?
    };
    // Err(Error::ResultStream(..)): the subscription went with the client.
    let output = handle.result().await;
    ~~~~

    After:

    ~~~~ rust
    let handle = {
        let client = Client::builder().build()?;
        task.run_no_wait(&client, &input, RunOpts::default()).await?
    };
    // Waits for the run, and can stop it: the handle kept the client alive.
    let output = handle.result().await?;
    ~~~~
