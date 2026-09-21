 -  **breaking:** `Workflow::task` now borrows the task instead of consuming
    it, matching `Task::parent`. A task handle stays usable after it is added
    to a workflow, so reading a run's output no longer needs a clone made in
    advance.

    Before:

    ~~~~ rust
    let fetch_handle = fetch.clone();
    let workflow = Workflow::new("pipeline").task(fetch);
    let total: u32 = workflow.run(&client, &input, RunOpts::default()).await?.output(&fetch_handle)?;
    ~~~~

    After:

    ~~~~ rust
    let workflow = Workflow::new("pipeline").task(&fetch);
    let total: u32 = workflow.run(&client, &input, RunOpts::default()).await?.output(&fetch)?;
    ~~~~
