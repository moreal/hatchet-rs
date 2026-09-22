 -  `RunsClient::restore_evicted(task_run_id)` asks the engine to queue an
    evicted task run again now, rather than waiting for what it was parked on
    (`Dispatcher/RestoreEvictedTask`). On v0.107.0 the engine was measured
    re-assigning the task about a second later, even with a longer sleep
    still outstanding. It takes a **task run** id — a
    `TaskRunDetail::id` from `RunsClient::details` — not a workflow run id.

    Its `bool` is the engine's `requeued` flag and is **not proof of
    anything**: both versions answer `true` unconditionally, including for a
    random UUID naming no run at all. Read `RunsClient::details` to learn what
    actually happened; an evicted task run is the one whose
    `TaskRunDetail::is_evicted` is set, and whose status stays `Running`.
