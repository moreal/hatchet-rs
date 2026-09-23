 -  `RestClient::crons()` and `RestClient::schedules()`: `create`, `list`,
    `get` and `delete`, with `TriggerOpts` for the runs' input, metadata and
    priority. The workflow is named as declared and gets the client's
    namespace, lowercased, as `hatchet-client` registers it (the official Go
    SDK leaves the namespace off a cron's workflow; this follows Python);
    the cron expression is sent as given. Deletes accept any 2xx (the engine
    answers `204`). A cron id the engine does not know is answered with
    `500` by both supported engines, so `crons().get` reports it as
    `Error::Http`, not `Error::NotFound`.
 -  `RestClient::workflows()`: `list`, `find` (the exact registered name,
    where the engine's own name search matches substrings) and `delete`.
