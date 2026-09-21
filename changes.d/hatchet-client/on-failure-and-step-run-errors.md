 -  `Workflow::on_failure(&Task)`: runs a task once, with the workflow's own
    input, when the workflow fails. It keeps its declared name (it is not one
    of the workflow's tasks, it cannot have parents, and it maps to
    `CreateWorkflowVersionRequest.on_failure_task` rather than to `tasks`),
    and its action is registered on the worker like any other. Declaring it
    twice, giving it a parent, reusing a task already in the workflow, or
    setting standalone-only options on it are all `Error::InvalidDeclaration`
    at registration.
 -  `Context::step_run_errors()`: the failure messages of the tasks that
    already failed in this run, by task name — populated only for a task
    declared with `Workflow::on_failure`. A message a real engine sends
    JSON-string-encoded is decoded to plain text; anything else is kept
    verbatim.
