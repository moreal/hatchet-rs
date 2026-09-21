 -  `TaskBuilder`/`Task` for standalone tasks, with retries, exponential
    backoff, execution and schedule timeouts, CEL concurrency keys, static rate
    limits, per-task desired worker labels (`DesiredLabel`), event and cron
    triggers, cron input, and a default priority.
 -  `Workflow` for DAGs: `Workflow::task` plus `Task::parent`, with duplicate
    names, unknown parents and misplaced trigger options reported as
    `Error::InvalidDeclaration` at registration.
 -  Registration through `v1.AdminService/PutWorkflow`, with action ids
    `lower(<namespace><workflow>:<task>)`.
