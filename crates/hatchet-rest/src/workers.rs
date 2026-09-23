//! Workers: list, inspect, pause and unpause (`worker:list`, `worker:get`,
//! `worker:update`).

use std::collections::BTreeMap;
use std::time::SystemTime;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::transport::Query;
use crate::types::string_enum;
use crate::{Error, JsonObject, Operation, Page, ResourceMeta, RestClient, Result};

string_enum! {
    /// A worker's state (`WorkerStatus`).
    WorkerStatus {
        /// Connected and taking work.
        Active => "ACTIVE",
        /// Gone: no recent heartbeat.
        Inactive => "INACTIVE",
        /// Connected, but paused: it is given no new work.
        Paused => "PAUSED",
    }
}

string_enum! {
    /// How a worker runs (`WorkerType`).
    WorkerKind {
        /// A process of yours, like a `hatchet-client` worker.
        SelfHosted => "SELFHOSTED",
        /// Run by Hatchet.
        Managed => "MANAGED",
        /// A webhook worker.
        Webhook => "WEBHOOK",
    }
}

/// A workflow a worker registered (`RegisteredWorkflow`).
#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct RegisteredWorkflow {
    /// The workflow's id.
    pub id: String,
    /// Its name as registered.
    pub name: String,
}

/// One slot type's capacity (`WorkerSlotConfig`).
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[non_exhaustive]
pub struct SlotCapacity {
    /// How many slots of this type the worker has.
    pub limit: i64,
    /// How many of them are free.
    #[serde(default)]
    pub available: Option<i64>,
}

/// A worker label (`WorkerLabel`).
#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct WorkerLabel {
    /// The key.
    pub key: String,
    /// The value.
    #[serde(default)]
    pub value: Option<String>,
    /// Fields this crate does not model (`metadata`), as the engine sent
    /// them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// What a worker reported about itself (`WorkerRuntimeInfo`).
///
/// A `hatchet-client` worker shows as
/// `{"languageVersion":"","os":"macos","runtimeExtra":"rust","sdkVersion":"0.1.0"}`
/// on both v0.80.0 and v0.107.0 (observed with `curl` while planning; no
/// integration test pins it): there is no `language` at all, since the
/// spec's `WorkerRuntimeSDKs` has no Rust. So every field is optional and
/// `language` is plain text — whatever an official SDK's worker sends
/// (`GOLANG`, `PYTHON`, …) or `None`. Empty strings are kept as sent.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WorkerRuntime {
    /// The SDK's version.
    #[serde(default)]
    pub sdk_version: Option<String>,
    /// The SDK's language, as the engine spells it; absent for a
    /// `hatchet-client` worker.
    #[serde(default)]
    pub language: Option<String>,
    /// The language's version.
    #[serde(default)]
    pub language_version: Option<String>,
    /// The operating system.
    #[serde(default)]
    pub os: Option<String>,
    /// Anything else the worker said (`"rust"` for `hatchet-client`).
    #[serde(default)]
    pub runtime_extra: Option<String>,
}

/// A worker (`Worker`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Worker {
    /// Id and timestamps; `metadata.id` is the worker id.
    pub metadata: ResourceMeta,
    /// The name it registered with.
    pub name: String,
    /// How it runs.
    #[serde(rename = "type")]
    pub kind: WorkerKind,
    /// Its state.
    #[serde(default)]
    pub status: Option<WorkerStatus>,
    /// Its last heartbeat.
    #[serde(default, deserialize_with = "deserialize_option_time")]
    pub last_heartbeat_at: Option<SystemTime>,
    /// When its action listener last connected.
    #[serde(default, deserialize_with = "deserialize_option_time")]
    pub last_listener_established: Option<SystemTime>,
    /// The action ids it takes.
    #[serde(default)]
    pub actions: Vec<String>,
    /// The workflows it registered.
    #[serde(default)]
    pub registered_workflows: Vec<RegisteredWorkflow>,
    /// Capacity per slot type (`default`, `durable`, …).
    #[serde(default)]
    pub slot_config: BTreeMap<String, SlotCapacity>,
    /// Its labels.
    #[serde(default)]
    pub labels: Vec<WorkerLabel>,
    /// What it reported about itself.
    #[serde(default)]
    pub runtime_info: Option<WorkerRuntime>,
    /// The dispatcher it is connected to.
    #[serde(default)]
    pub dispatcher_id: Option<String>,
    /// Fields this crate does not model (`slots`, `recentStepRuns`,
    /// `webhookUrl`, `operatorId`, …), as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Which workers [`WorkersApi::list`] returns. Only the settings given a
/// value are sent — and **none of these parameters is in the v0.80.0
/// spec**, so a query with nothing set sends no query at all, which is
/// what works on every supported engine.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct WorkerListQuery {
    offset: Option<i64>,
    limit: Option<i64>,
    statuses: Vec<WorkerStatus>,
    labels: Vec<String>,
    include_operators: Option<bool>,
}

impl WorkerListQuery {
    /// Every worker, in the engine's default page size.
    pub fn new() -> Self {
        Self::default()
    }

    /// Skip this many.
    pub fn offset(mut self, offset: i64) -> Self {
        self.offset = Some(offset);
        self
    }

    /// At most this many.
    pub fn limit(mut self, limit: i64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Only workers in these states.
    pub fn statuses(mut self, statuses: impl IntoIterator<Item = WorkerStatus>) -> Self {
        self.statuses.extend(statuses);
        self
    }

    /// Only workers with these labels, sent as `key:value`.
    pub fn labels<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        self.labels.extend(
            pairs
                .into_iter()
                .map(|(key, value)| format!("{}:{}", key.as_ref(), value.as_ref())),
        );
        self
    }

    /// Whether to include the engine's own operator workers (hidden by
    /// default).
    pub fn include_operators(mut self, include: bool) -> Self {
        self.include_operators = Some(include);
        self
    }

    fn query(&self) -> Query {
        let mut query = Query::new();
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        for status in &self.statuses {
            query.push("statuses", status);
        }
        for label in &self.labels {
            query.push("labels", label);
        }
        query.push_opt("includeOperators", self.include_operators);
        query
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UpdateBody {
    is_paused: bool,
}

/// Workers; from [`RestClient::workers`].
#[derive(Clone, Copy, Debug)]
pub struct WorkersApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl RestClient {
    /// Workers (`worker:list`, `worker:get`, `worker:update`).
    pub fn workers(&self) -> WorkersApi<'_> {
        WorkersApi { client: self }
    }
}

impl WorkersApi<'_> {
    /// Lists the tenant's workers (`worker:list`). v0.80.0 reports no
    /// pagination for this list, so [`Page::pagination`] is `None` there.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::{WorkerListQuery, WorkerStatus};
    ///
    /// let page = rest.workers().list(WorkerListQuery::new()).await?;
    /// for worker in &page.rows {
    ///     let active = worker.status == Some(WorkerStatus::Active);
    ///     println!("{} {} active={active}", worker.metadata.id, worker.name);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call; see [`Error`].
    pub async fn list(&self, query: WorkerListQuery) -> Result<Page<Worker>> {
        self.client
            .inner
            .call(Operation::WorkerList, &[], query.query())
            .await
    }

    /// One worker, by id (`worker:get`).
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for an id the engine does not know (both
    /// supported engines answer `404` `{"message":"not found"}`);
    /// [`Error::InvalidArgument`] for an empty id; otherwise as for any
    /// call.
    pub async fn get(&self, worker_id: &str) -> Result<Worker> {
        self.client
            .inner
            .call(Operation::WorkerGet, &[worker_id], Query::new())
            .await
    }

    /// Stops a worker being given new work (`worker:update` with
    /// `isPaused: true`) and returns it as the engine now reports it.
    ///
    /// Both supported engines accept the call with `200`, but whether the
    /// worker's `status` then reads `PAUSED` has **not been verified
    /// against a real engine** (the worker observed while planning had
    /// already stopped, and stayed `INACTIVE`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, worker_id: &str) -> hatchet_rest::Result<()> {
    /// let worker = rest.workers().pause(worker_id).await?;
    /// println!("{} is now {:?}", worker.name, worker.status);
    /// rest.workers().unpause(worker_id).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`get`](Self::get). Sent once, never retried.
    pub async fn pause(&self, worker_id: &str) -> Result<Worker> {
        self.set_paused(worker_id, true).await
    }

    /// Lets a paused worker take work again (`worker:update` with
    /// `isPaused: false`). Not verified against a real engine either; see
    /// [`pause`](Self::pause).
    ///
    /// # Errors
    ///
    /// As for [`get`](Self::get). Sent once, never retried.
    pub async fn unpause(&self, worker_id: &str) -> Result<Worker> {
        self.set_paused(worker_id, false).await
    }

    async fn set_paused(&self, worker_id: &str, is_paused: bool) -> Result<Worker> {
        send_json(
            self.client,
            Operation::WorkerUpdate,
            &[worker_id],
            &UpdateBody { is_paused },
        )
        .await
    }
}

/// Sends `operation` with `body` as JSON and decodes its 2xx answer (an
/// empty one reads as JSON `null`). Shared by the bundles with a request
/// body: workers, filters, webhooks, CEL.
pub(crate) async fn send_json<T: DeserializeOwned>(
    client: &RestClient,
    operation: Operation,
    args: &[&str],
    body: &impl Serialize,
) -> Result<T> {
    let body = serde_json::to_vec(body).map_err(|source| Error::Json { operation, source })?;
    let bytes = client
        .inner
        .send(operation, args, Query::new(), Some(body))
        .await?;
    let bytes = if bytes.iter().all(u8::is_ascii_whitespace) {
        b"null".as_slice()
    } else {
        bytes.as_slice()
    };
    serde_json::from_slice(bytes).map_err(|source| Error::Json { operation, source })
}

/// An optional RFC 3339 timestamp: absent, `null`, `""` and Go's zero time
/// (`0001-01-01T00:00:00Z`, which the engine sends for a timestamp nobody
/// set) all read as `None`. A private copy of `time::deserialize_option`,
/// which is test-only at this bundle's base commit; drop it for that one
/// once the runs bundle makes it a library item.
fn deserialize_option_time<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<SystemTime>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;
    let Some(text) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };
    if text.is_empty() || text.starts_with("0001-01-01T00:00:00") {
        return Ok(None);
    }
    crate::time::parse_rfc3339(&text)
        .map(Some)
        .ok_or_else(|| D::Error::custom(format!("not an RFC 3339 timestamp: {text:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_worker_observed_on_both_engines_decodes() {
        // `worker:get` on v0.107.0 and v0.80.0, trimmed (Task 0 (f)).
        let worker: Worker = serde_json::from_value(serde_json::json!({
            "metadata": {"id": "w", "createdAt": "2026-09-23T02:12:29.8364Z",
                         "updatedAt": "2026-09-23T02:12:29.171789Z"},
            "name": "standalone", "type": "SELFHOSTED", "status": "INACTIVE",
            "lastHeartbeatAt": "2026-09-23T02:13:00.1Z",
            "lastListenerEstablished": "0001-01-01T00:00:00Z",
            "slotConfig": {"default": {"available": 100, "limit": 100}},
            "runtimeInfo": {"languageVersion": "", "os": "macos",
                            "runtimeExtra": "rust", "sdkVersion": "0.1.0"}
        }))
        .unwrap();
        assert_eq!(worker.kind, WorkerKind::SelfHosted);
        assert_eq!(worker.status, Some(WorkerStatus::Inactive));
        assert!(worker.last_heartbeat_at.is_some());
        assert_eq!(worker.last_listener_established, None, "Go's zero time");
        let runtime = worker.runtime_info.unwrap();
        assert_eq!(runtime.language, None, "a hatchet-client worker sends none");
        assert_eq!(runtime.runtime_extra.as_deref(), Some("rust"));
        assert_eq!(runtime.language_version.as_deref(), Some(""));
        assert!(worker.labels.is_empty() && worker.actions.is_empty());
    }
}
