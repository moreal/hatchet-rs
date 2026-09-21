 -  `TaskBuilder::wait_for`, `TaskBuilder::skip_if` and
    `TaskBuilder::cancel_if`: when a task may start, when it is skipped, and
    when it is cancelled. All three accumulate — everything given to one gate
    must be satisfied — and travel as the one `CreateTaskOpts.conditions`
    field, told apart by the engine's `Action` (`QUEUE`, `SKIP`, `CANCEL`).
 -  `Condition::sleep(Duration)`, `Condition::on_event(key)`,
    `Condition::parent(&Task)` and `Condition::parent_by_name(name)`, refined
    with `expression` (CEL), `readable_key`, and — for event conditions —
    `scope` and `since`. A parent condition's expression reads the parent's
    output as `output`; an event condition's reads the event payload as
    `input`. The engine does not check CEL at registration: a bad expression
    shows up as a task that never starts.
 -  `any_of([..])` and `ConditionSet` (with `and`): conditions given
    separately are ANDed, the ones inside one `any_of` are ORed, which is what
    the wire's `or_group_id` means. The ids are fresh UUID v4s minted while the
    registration request is built, so a declaration stays comparable and
    testable.
 -  An event condition's key is namespaced exactly as `EventsClient::push`
    namespaces it, so `Condition::on_event("go")` is satisfied by
    `push("go", ..)` from a client with the same namespace; a key that already
    carries the namespace is left alone. The official Go SDK does not namespace
    condition keys — this follows the official Python SDK, or a namespaced
    client could never satisfy its own condition.
 -  A sleep duration is sent as whole milliseconds (`"30000ms"`), as the
    official Go SDK does, rather than the official Python SDK's `"30s"`, so
    sub-second waits survive. Both engines accept either. Short sleeps are not
    dependable: a one-second sleep condition was observed never to fire on
    v0.80.0 or v0.107.0, while a five-second one fired as expected.
 -  `cancel_if` has no equivalent in the official Go SDK, which exposes only
    `WithWaitFor` and `WithSkipIf`; this follows the official Python SDK. It
    cancels a task *before* it starts rather than interrupting a running
    handler — for that, a handler still watches `Context::cancelled`.
 -  Misuse is `Error::InvalidDeclaration` at registration, never a panic: an
    option that does not fit its kind (an expression on a sleep, a scope on a
    parent condition, `since` without `scope`), a zero-length sleep, an empty
    `any_of`, two conditions on one task sharing a readable key, a parent
    condition naming a task that is not one of that task's parents, and
    conditions on an `on_failure` task (the engine is never sent them). A sleep
    or event `skip_if`/`cancel_if` must be paired with a `wait_for`: the engine
    weighs such a condition only while the task waits to be queued, so on its
    own it would leave the task — and the run — waiting for ever. A parent
    condition needs no pairing, and the `on_success` task may carry conditions
    on the leaves it is parented on.
