 -  `TaskBuilder::workflow_concurrency(Concurrency)`: a concurrency limit on
    *runs of a standalone task as a workflow*, mapped to
    `CreateWorkflowVersionRequest.concurrency_arr` rather than to
    `CreateTaskOpts.concurrency` (that is still what `TaskBuilder::concurrency`
    maps to). Inside a `Workflow`, the equivalent is `Workflow::concurrency`;
    calling `workflow_concurrency` on a task that is then added to a
    `Workflow` is an `Error::InvalidDeclaration` at registration, like the
    other standalone-only options.
 -  `Concurrency::name`, `Concurrency::tenant_scoped` and
    `Concurrency::max_runs_expression`, mapped to the proto's `name`,
    `is_tenant_scoped` and `max_runs_expression` fields. A tenant-scoped entry
    without a name is an `Error::InvalidDeclaration` at registration (the
    proto marks `name` "required when is\_tenant\_scoped").
    `max_runs_expression` may be set alongside `max_runs`, matching the engine
    and the Go SDK: the expression overrides `max_runs` per group once it has
    priced that group.
