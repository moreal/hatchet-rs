 -  `Workflow::on_failure(&Task)`: runs a task once, with the workflow's own
    input, when the workflow fails. It is not one of the workflow's tasks — it
    cannot have parents, nothing depends on it, and it maps to
    `CreateWorkflowVersionRequest.on_failure_task` rather than to `tasks` —
    but its action is registered on the worker like any other. It keeps the
    name it was declared with, where the official Go SDK renames the task to
    `on-failure` and the official Python SDK appends `-on-failure` to the
    declared name. Only a `Workflow` declares one; a standalone task cannot,
    so wrap it in a one-task workflow. Declaring it twice, giving it a parent,
    reusing a task already in the workflow, or setting standalone-only options
    on it are all `Error::InvalidDeclaration` at registration.
 -  `Context::step_run_errors()`: the failure messages of the tasks that
    already failed in this run, by task name — populated only for a task
    declared with `Workflow::on_failure`. A message a real engine sends
    JSON-string-encoded is decoded to plain text; anything else is kept
    verbatim.
