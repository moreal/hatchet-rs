 -  **breaking:** a run that was cancelled now arrives as
    `Error::RunCancelled { run_id, tasks }` instead of an
    `Error::RunFailed` whose messages were all empty. Every path that waits
    for a result can return it: `Task::run`, `RunHandle::result`,
    `Workflow::run`, `WorkflowRunHandle::result` and `Context::run`. Code
    that matches on the error has to name the new variant to keep telling a
    cancellation from a failure — retrying a cancellation would undo
    someone's decision to stop the run, which is why it is no longer spelled
    as a failure.

    Before:

    ~~~~ rust
    match task.run(&client, &input, RunOpts::default()).await {
        Ok(output) => Ok(output),
        // A cancellation landed here too, as a failure with an empty message.
        Err(Error::RunFailed { run_id, errors }) => retry(&run_id, &errors),
        Err(other) => Err(other),
    }
    ~~~~

    After:

    ~~~~ rust
    match task.run(&client, &input, RunOpts::default()).await {
        Ok(output) => Ok(output),
        Err(Error::RunCancelled { run_id, tasks }) => {
            // Someone stopped it on purpose; do not start it again.
            Err(Error::RunCancelled { run_id, tasks })
        }
        Err(Error::RunFailed { run_id, errors }) => retry(&run_id, &errors),
        Err(other) => Err(other),
    }
    ~~~~

    How the two are told apart, measured on both supported engine versions
    rather than guessed: the result stream offers nothing else to go on — it
    has a single event type (`FINISHED`) and its rows carry no status field —
    so the signal is the shape of a row. A cancelled task is recorded with an
    `error` the engine never filled in *and* no output. Both halves matter,
    because cancelling by workflow run id adds a blank-error row for a task
    that had already succeeded, right next to that task's own success row: on
    "blank error" alone, a run that finished would have been reported as
    cancelled. A run that holds both a real failure and a cancelled task is
    still `Error::RunFailed`, naming only the task that really failed — that
    is the part someone has to fix, and the cancellation is usually its
    consequence. This SDK's own worker cannot produce the cancelled shape by
    failing: it sends a failure message as a JSON string, so even an empty
    one goes out as `"\"\""`.

 -  The rustdoc for `Concurrency` and `TaskBuilder::cancel_if`, which said a
    cancellation surfaces as an empty-message `RunFailed`, is corrected, and
    two things it left open are now measured. A concurrency limit with no
    `strategy` cancels the run **already under way** and lets the newcomer
    through. A `cancel_if` condition is a queuing gate, not a stop button: a
    condition that becomes true after the handler has started does not
    interrupt it, and `Context::cancelled` does not fire — for a handler that
    has to be able to stop, cancel the run.
