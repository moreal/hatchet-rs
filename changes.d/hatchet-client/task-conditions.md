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
 -  A condition still waiting is weighed against every later push of the same
    event key, not only the first: a push its `expression` rejects leaves it
    pending, and a later push that satisfies it releases the task. A sleep
    condition counts from the moment the run was triggered, not from the
    moment the engine got round to the task.
 -  `any_of([..])` and `ConditionSet` (with `and`): conditions given
    separately are ANDed, the ones inside one `any_of` are ORed, which is what
    the wire's `or_group_id` means. The ids are fresh UUID v4s minted while the
    registration request is built, so a declaration stays comparable and
    testable. A condition's `readable_data_key` — what the engine tells one
    task's conditions apart by — defaults to `sleep:<duration>`, the event key
    before namespacing, or the parent's name plus `:<expression>` when there
    is one, so that two conditions reading the same parent through different
    expressions do not collide. (The official Python SDK folds the current
    time into that key as well; it is left out here so that the same
    declaration always maps to the same request.)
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
 -  `cancel_if` has no equivalent in the current official Go SDK, which
    exposes only `WithWaitFor` and `WithSkipIf` (a `CancelIf` field survives
    on the deprecated `pkg/client/create` task struct); this follows the
    official Python SDK. What was measured on both engines: the condition is
    weighed while the task waits to start, and when it fired the task was
    cancelled before its handler ever ran, so the handler's
    `Context::cancelled` token never triggered either; the caller waiting on
    the run got `Error::RunFailed` with an empty message for that task.
    Whether a `cancel_if` can interrupt a handler that is *already running*
    was not measured — neither answer should be relied on.
 -  A task skipped by `skip_if` runs nothing and produces no output of its
    own: the engine records `{"skipped": true}` for it, which
    `Context::was_skipped` and `WorkflowResult::was_skipped` read. Skipping
    cascades to everything declared below the skipped task, the `on_success`
    task included, and the run still succeeds — so a handler that wants to
    tell a skip apart sits *beside* the skipped task rather than below it.
 -  The payload of the event that released a task does not reach that task.
    The official Go and Python SDKs expose it (`Context.TriggerData`,
    `Context.trigger_data`), but on both supported engines the worker was
    handed nothing beyond what a run with no conditions gets, so this SDK has
    no accessor for it rather than one that is always empty.
 -  Misuse is `Error::InvalidDeclaration` at registration, never a panic: an
    option that does not fit its kind (an expression on a sleep, a scope on a
    parent condition, `since` without `scope`), a zero-length sleep, an empty
    `any_of`, two conditions on one task sharing a readable key, a parent
    condition naming a task that is not one of that task's parents, and
    conditions on an `on_failure` task (the engine is never sent them), and a
    blank string anywhere on a condition (an event key, a parent name, a
    `readable_key`, an `expression`, a `scope`), which the engine would match
    on verbatim. A sleep shorter than one millisecond is a zero-length sleep,
    since whole milliseconds are what goes on the wire. A sleep or event
    `skip_if`/`cancel_if` must be paired with a `wait_for` *that is itself a
    sleep or an event*: the engine weighs such a condition only while the task
    waits to be queued, and a task with a parent-condition `wait_for` and an
    event `skip_if` was measured, on both supported engines, never starting
    while an otherwise identical sibling ran — so having parents, or a
    `wait_for` made only of parent conditions, does not settle it. A parent
    `skip_if`/`cancel_if` needs no pairing at all, and the `on_success` task
    may carry conditions on the leaves it is parented on.
