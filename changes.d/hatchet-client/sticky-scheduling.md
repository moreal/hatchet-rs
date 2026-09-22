 -  `StickyStrategy` (`Soft`/`Hard`), `Workflow::sticky` and
    `TaskBuilder::sticky` for a standalone task: pins a run's tasks to the
    worker that ran its first task (`CreateWorkflowVersionRequest.sticky`).
    Standalone-only on a task inside a `Workflow`, like `on_events` and
    `default_priority`. Observed against `hatchet-lite` (both supported
    engine versions): with either strategy a run's tasks landed on the same
    worker 4/4 times, against 2/4 (v0.107.0) and 0/4 (v0.80.0) with no
    strategy. `Hard` strands a run when its worker disappears — a graceful
    shutdown of the pinned worker left the run's remaining tasks never
    running, even with another worker registered and serving the same
    action — so it never falls back to another worker the way `Soft` does.
