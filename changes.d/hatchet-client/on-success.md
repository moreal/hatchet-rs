 -  `Workflow::on_success(&Task)`: runs a task once, after every other task
    in the workflow has succeeded. The engine has no dedicated field for
    this, so it is registered as an ordinary task in `tasks` whose parents
    are set automatically to every leaf of the workflow (the tasks nothing
    else depends on) — the same approach the official Python SDK uses, while
    the official Go SDK has no `on_success` at all. It keeps the name it was
    declared with, where Python appends `-on-success` to it.
    Because it is an ordinary task, it can read its parents' outputs with
    `Context::parent_output`, and `WorkflowResult::output` reads its output
    like any other task's. Declaring it twice, giving it parents of its own,
    reusing a task already in the workflow or the on-failure task (names are
    compared case-insensitively), or setting standalone-only options on it
    are all `Error::InvalidDeclaration` at registration.
