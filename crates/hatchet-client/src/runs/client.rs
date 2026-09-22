//! Controlling runs that already exist: cancelling, replaying, and asking
//! what happened.

use hatchet_proto::v1::{CancelTasksRequest, GetRunDetailsRequest, ReplayTasksRequest};
use tonic::Code;

use crate::error::{Error, Result};
use crate::runs::details::RunDetails;
use crate::runs::filter::TasksFilter;
use crate::{Client, retry};

/// Cancels, replays and inspects runs the engine already knows about.
///
/// Get one from [`Client::runs`]. Everything here is `v1.AdminService` over
/// the same gRPC connection the rest of the SDK uses — no REST client and no
/// extra credentials. The official Go and Python SDKs cancel and replay over
/// the REST API instead (`sdks/go/features/runs.go:130-147`), which is why
/// their argument shapes differ from these.
///
/// ```no_run
/// # async fn example(client: hatchet_client::Client) -> hatchet_client::Result<()> {
/// # let task = hatchet_client::TaskBuilder::<(), ()>::new("t")
/// #     .handler(|_ctx, _input| async { Ok(()) });
/// let run = task
///     .run_no_wait(&client, &(), hatchet_client::RunOpts::default())
///     .await?;
///
/// // Somewhere else, later: stop it.
/// let cancelled = client.runs().cancel([run.id()]).await?;
/// println!("cancelled {} run(s)", cancelled.len());
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct RunsClient {
    client: Client,
}

impl RunsClient {
    pub(crate) fn new(client: Client) -> Self {
        Self { client }
    }

    /// Cancels the runs named by `ids`, and hands back the ids the engine
    /// says it cancelled.
    ///
    /// `ids` are workflow run ids — the same ids a [`RunHandle::id`](crate::RunHandle::id)
    /// or [`WorkflowRunHandle::id`](crate::WorkflowRunHandle::id) hands back,
    /// or a `run_id` you got from [`RunsClient::details`].
    ///
    /// The answer is an echo of the request, not a report of effect: both
    /// supported engine versions echoed back an id they did not know, an
    /// already-cancelled run and an already-finished run alike, and refused
    /// only a malformed id (`InvalidArgument`). To learn whether a run was
    /// actually stopped, wait on its handle (it ends as
    /// [`Error::RunCancelled`]) or ask [`RunsClient::details`].
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] when `ids` is empty or holds a blank id —
    /// checked before any call, because an empty request is not a no-op to
    /// the engine. Otherwise [`Error::Grpc`].
    pub async fn cancel(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Vec<String>> {
        let external_ids = checked_ids(ids, "cancel")?;
        let request = CancelTasksRequest {
            external_ids,
            filter: None,
        };
        let response = retry::unary(|| {
            let mut admin = self.client.admin_grpc();
            let request = retry::timed(request.clone());
            async move { admin.cancel_tasks(request).await }
        })
        .await?;
        Ok(response.into_inner().cancelled_tasks)
    }

    /// Replays the runs named by `ids` — the engine runs them again from the
    /// start — and hands back the ids it says it replayed.
    ///
    /// A replayed run keeps the id it was given here; it is not handed a new
    /// one.
    ///
    /// # Retries
    ///
    /// Like every unary call, a replay whose answer is lost to a transport
    /// error is retried, and the engine may then have replayed the run
    /// twice. Go's REST client refuses to retry anything but a GET for the
    /// same reason; if a double replay would hurt, call
    /// [`details`](RunsClient::details) before retrying yourself.
    ///
    /// # Errors
    ///
    /// Those of [`cancel`](RunsClient::cancel).
    pub async fn replay(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Vec<String>> {
        let external_ids = checked_ids(ids, "replay")?;
        let request = ReplayTasksRequest {
            external_ids,
            filter: None,
        };
        let response = retry::unary(|| {
            let mut admin = self.client.admin_grpc();
            let request = retry::timed(request.clone());
            async move { admin.replay_tasks(request).await }
        })
        .await?;
        Ok(response.into_inner().replayed_tasks)
    }

    /// Cancels every run that matches `filter`, and hands back the ids the
    /// engine says it cancelled.
    ///
    /// The engine decides what "matches" means and the answer is the only
    /// record of what was hit, so **read it**: this is the one call in the
    /// SDK whose blast radius is not bounded by its arguments.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] when the filter contradicts itself (an
    /// `until` before its `since`) or holds a blank id or metadata key, and
    /// [`Error::Grpc`] when the call fails.
    pub async fn cancel_matching(&self, filter: TasksFilter) -> Result<Vec<String>> {
        let filter = filter.to_proto()?;
        let request = CancelTasksRequest {
            external_ids: Vec::new(),
            filter: Some(filter),
        };
        let response = retry::unary(|| {
            let mut admin = self.client.admin_grpc();
            let request = retry::timed(request.clone());
            async move { admin.cancel_tasks(request).await }
        })
        .await?;
        Ok(response.into_inner().cancelled_tasks)
    }

    /// Replays every run that matches `filter`, and hands back the ids the
    /// engine says it replayed.
    ///
    /// # Errors
    ///
    /// Those of [`cancel_matching`](RunsClient::cancel_matching).
    pub async fn replay_matching(&self, filter: TasksFilter) -> Result<Vec<String>> {
        let filter = filter.to_proto()?;
        let request = ReplayTasksRequest {
            external_ids: Vec::new(),
            filter: Some(filter),
        };
        let response = retry::unary(|| {
            let mut admin = self.client.admin_grpc();
            let request = retry::timed(request.clone());
            async move { admin.replay_tasks(request).await }
        })
        .await?;
        Ok(response.into_inner().replayed_tasks)
    }

    /// What the engine remembers about the run called `run_id`.
    ///
    /// Works for a run this process never triggered and for one that is
    /// still going — [`RunDetails::is_done`] says which.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] when `run_id` is blank;
    /// [`Error::UnsupportedFeature`] when the engine does not have the
    /// `GetRunDetails` RPC (answered `Unimplemented`);
    /// [`Error::UnknownRunStatus`] when it reports a status this SDK has no
    /// name for; and [`Error::Grpc`] otherwise.
    pub async fn details(&self, run_id: &str) -> Result<RunDetails> {
        if run_id.trim().is_empty() {
            return Err(Error::InvalidArgument(
                "a run id must not be blank".to_string(),
            ));
        }
        let request = GetRunDetailsRequest {
            external_id: run_id.to_string(),
        };
        let response = retry::unary(|| {
            let mut admin = self.client.admin_grpc();
            let request = retry::timed(request.clone());
            async move { admin.get_run_details(request).await }
        })
        .await;
        let response = match response {
            Ok(response) => response,
            // Translated here rather than gated by a version call before
            // every lookup: one round trip instead of two on the happy
            // path. `GetRunDetails` exists on both supported engine
            // versions; this only matters against an engine that removed
            // it, or one older than either we support.
            Err(status) if status.code() == Code::Unimplemented => {
                return Err(self.no_run_details().await);
            }
            Err(status) => return Err(status.into()),
        };
        RunDetails::from_proto(run_id, response.into_inner())
    }

    /// The error for an engine without `GetRunDetails`: the version it
    /// reports, best-effort, and the version that has the RPC.
    async fn no_run_details(&self) -> Error {
        let found = self
            .client
            .engine_version()
            .await
            .unwrap_or_else(|_| "unknown".to_string());
        Error::UnsupportedFeature {
            feature: "run details (GetRunDetails)".to_string(),
            found,
            minimum: crate::version::MIN_ENGINE_VERSION.to_string(),
        }
    }
}

/// The ids of a `cancel`/`replay` call, refused before the wire when they
/// could not mean anything.
///
/// An empty list is refused because `external_ids: []` with no filter is not
/// a no-op on the wire — the engine decides what it means, and the official
/// Python SDK refuses the same shape (`features/runs.py:67-73`).
fn checked_ids(
    ids: impl IntoIterator<Item = impl Into<String>>,
    what: &str,
) -> Result<Vec<String>> {
    let ids: Vec<String> = ids.into_iter().map(Into::into).collect();
    if ids.is_empty() {
        return Err(Error::InvalidArgument(format!(
            "{what} was given no run ids; naming none would leave it to the engine to decide \
             what that means"
        )));
    }
    if let Some(position) = ids.iter().position(|id| id.trim().is_empty()) {
        return Err(Error::InvalidArgument(format!(
            "{what} was given a blank run id at position {position}"
        )));
    }
    Ok(ids)
}
