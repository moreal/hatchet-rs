 -  `Context`: the task's input, its parents' outputs (`parent_output`,
    `parent_output_by_name`), additional metadata, retry count, and the run,
    task, action and worker ids.
 -  `Context::refresh_timeout`, `release_slot`, `log` (truncated at 10,000
    characters), `put_stream` (monotonically indexed) and `upsert_labels`.
 -  `Context::is_cancelled()` / `cancelled()`, and `Context::spawn`,
    `spawn_workflow` and `run` for child runs, with the engine's `child_index`
    and `child_key` deduplication.
