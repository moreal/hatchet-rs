 -  `Context::was_skipped(&Task)` / `was_skipped_by_name(name)`, and
    `WorkflowResult::was_skipped(&Task)` / `was_skipped_by_name(name)`: whether
    a parent, or a task in a finished run, was skipped by its `skip_if`
    conditions rather than run. A task is read as skipped when the engine
    recorded `{"skipped": true}` for it — the same marker the official Go and
    Python SDKs key on — which a task whose real output happens to be exactly
    that object is, by construction, indistinguishable from.
 -  Reading a skipped parent's or task's output — `Context::parent_output`,
    `parent_output_by_name`, `WorkflowResult::output`, `output_by_name` — now
    says plainly that it was skipped, instead of a confusing serde error about
    a missing field or a generic "no output" message.
