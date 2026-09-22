 -  `Client::runs() -> RunsClient` (a new sub-client, in the shape of
    `Client::rate_limits()`): `.cancel(ids)`, `.replay(ids)`,
    `.cancel_matching(filter)`, `.replay_matching(filter)` and
    `.details(run_id)`, all over the already-generated `v1.AdminService`
    `CancelTasks`/`ReplayTasks`/`GetRunDetails` — no new dependency and no
    REST client, unlike the official Go and Python SDKs, which cancel and
    replay over REST instead. `cancel`/`replay` take
    `impl IntoIterator<Item = impl Into<String>>`, so a `Vec<String>`, a
    `&[&str]` or an iterator of either goes in directly. An empty id list, or
    one holding a blank id, is `Error::InvalidArgument` before any call — the
    engine's own handling of an empty `external_ids` with no filter was not
    going to be a safe default to fall back on silently. The ids the engine
    echoes back are not proof a run was actually stopped or re-run, only that
    the engine accepted the id; an id it does not know, or one belonging to a
    run that is already over, is simply left out of the answer rather than
    reported as an error.
 -  `TasksFilter::new()` with `.since(..)`, `.until(..)`, `.statuses(..)`,
    `.workflow_ids(..)` and `.additional_metadata(..)` (pairs, encoded on
    the wire as `"key:value"`, the same encoding the official Python SDK's
    REST filter uses), plus `RunStatus` (`#[non_exhaustive]`, since the set
    is the engine's to grow — it already grew once, with `EVICTED`, which
    the official Python SDK still cannot decode). `cancel_matching`/
    `replay_matching` refuse a filter that has no `statuses`, `workflow_ids`
    or `additional_metadata` at all: `since`/`until` alone still match every
    run of the whole tenant in the window, so a filter that narrow would
    have canceled or replayed everything rather than nothing.
 -  `RunsClient::details(run_id) -> RunDetails`, decoded from
    `GetRunDetailsResponse` (whose `input`, `output` and
    `additional_metadata` are `bytes`, unlike the `string` a trigger
    sends):
    `RunDetails::{status, is_done, is_evicted, input::<T>(), additional_metadata::<T>(), task(&task), task_by_name, tasks()}`
    and `TaskRunDetail::{id, name, status, error, is_evicted, output::<T>()}`.
    `RunDetails::tasks()` is keyed by each task's `readable_id` field rather
    than by the response's own map key — the proto comment calls that key the
    task run's external id, but both the official Go and Python SDKs read it as
    the readable id, so the map key on the wire is not trusted here either.
    `TaskRunDetail::error()` is `None` both when nothing was recorded and when
    the engine recorded an empty error string, which was observed even on a
    task that succeeded. A run status this SDK does not know is
    `Error::UnknownRunStatus` rather than being silently rounded to `Queued`,
    which is what the official Go SDK does. An engine without `GetRunDetails`
    (its `Unimplemented` is translated rather than gated by a version check
    before every lookup) answers
    `Error::UnsupportedFeature { feature: "run details (GetRunDetails)", .. }`.
 -  **Breaking (internal only):** the crate-private `Client::runs()`
    accessor for the run-result listener is renamed to
    `Client::run_listener()`, freeing the name for the public
    `RunsClient` above. It was never public, so no downstream code is
    affected.
