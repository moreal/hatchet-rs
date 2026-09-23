 -  `RestClient::runs()`: `get` (a run with its tasks, events and shape),
    `status`, `list` (`RunListQuery`: time window, statuses, workflow ids,
    worker, metadata pairs, parent task, triggering event, payloads,
    running filter, idempotency keys, paging; `since` is always sent and
    defaults to 1970-01-01, because v0.107.0 refuses a run list without it),
    `cancel` and `replay` by ids or by a `TaskFilter` (sent once, never
    retried; a filter that narrows by no status, workflow id or metadata is
    refused with `Error::InvalidArgument`, the same rule as
    `hatchet-client`'s `TasksFilter`), `restore` and
    `branch_durable_task`. Statuses are `TaskStatus`, which has no
    `EVICTED`; eviction shows as `TaskSummary::is_evicted`.
 -  `RestClient::logs().list(task_run_id, LogListQuery)`: a task run's log
    lines, by level, text, time window, attempt and direction.
