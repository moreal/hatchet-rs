 -  `RestClient::workers()`: `list(WorkerListQuery)`, `get(id)`, `pause(id)`
    and `unpause(id)`. A `WorkerListQuery` with nothing set sends no query
    at all, since none of `worker:list`'s parameters exists on v0.80.0.
    `Worker::runtime_info` and its `language` are optional: a
    `hatchet-client` worker reports no language. `pause`/`unpause` do turn a
    worker `PAUSED`/`ACTIVE`, verified against real engines.
 -  `RestClient::metrics()`: `workflow(id, WorkflowMetricsQuery)`,
    `queue(QueueMetricsQuery)` and `task_queue()`;
    `WorkflowMetricsQuery::status` takes a `WorkflowRunStatus`. Both supported
    engines refuse `queue` as deprecated (`Error::Api`, HTTP 400); `task_queue`
    is the one that answers.
