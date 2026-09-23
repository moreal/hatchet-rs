//! Registered workflows: list, find by name, delete (`workflow:list`,
//! `workflow:delete`).

use serde::Deserialize;
use serde_json::Value;

use crate::runs::call_unit;
use crate::transport::Query;
use crate::{JsonObject, Operation, Page, ResourceMeta, RestClient, Result};

/// A workflow's tag (`WorkflowTag`).
#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct WorkflowTag {
    /// The tag.
    pub name: String,
    /// Its colour in the dashboard.
    pub color: String,
}

/// A registered workflow (`Workflow`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Workflow {
    /// Id and timestamps; `metadata.id` is what [`WorkflowsApi::delete`]
    /// takes.
    pub metadata: ResourceMeta,
    /// The name as registered (lowercased, namespaced).
    pub name: String,
    /// The tenant. Both supported engines send `""` in the workflow list.
    #[serde(default)]
    pub tenant_id: String,
    /// Its description.
    #[serde(default)]
    pub description: Option<String>,
    /// Whether it is paused.
    #[serde(default)]
    pub is_paused: Option<bool>,
    /// Its tags.
    #[serde(default)]
    pub tags: Vec<WorkflowTag>,
    /// Its versions, as the engine sends them (`null` when absent, as in
    /// the list).
    #[serde(default)]
    pub versions: Value,
    /// Its jobs, as the engine sends them (`null` when absent, as in the
    /// list).
    #[serde(default)]
    pub jobs: Value,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Which workflows [`WorkflowsApi::list`] returns. Only the settings given
/// a value are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct WorkflowListQuery {
    offset: Option<i64>,
    limit: Option<i64>,
    name: Option<String>,
}

impl WorkflowListQuery {
    /// Every workflow (the spec's default page size is 50).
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

    /// Search by name, as declared (the client applies its namespace, see
    /// [`RestClient::workflow_name`]). The engine's search is a substring
    /// match, not an exact one — `gre` finds `greet`; for an exact match
    /// use [`WorkflowsApi::find`].
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    fn query(&self, client: &RestClient) -> Query {
        let mut query = Query::new();
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        query.push_opt(
            "name",
            self.name.as_deref().map(|name| client.workflow_name(name)),
        );
        query
    }
}

/// Registered workflows; from [`RestClient::workflows`].
#[derive(Clone, Copy, Debug)]
pub struct WorkflowsApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl WorkflowsApi<'_> {
    /// Lists workflows (`workflow:list`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::WorkflowListQuery;
    ///
    /// let page = rest.workflows().list(WorkflowListQuery::new().limit(100)).await?;
    /// for workflow in &page.rows {
    ///     println!("{} ({})", workflow.name, workflow.metadata.id);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call (see [`Error`](crate::Error)).
    pub async fn list(&self, query: WorkflowListQuery) -> Result<Page<Workflow>> {
        self.client
            .inner
            .call(Operation::WorkflowList, &[], query.query(self.client))
            .await
    }

    /// The workflow registered as `name` (as declared; the client applies
    /// its namespace), or `None`. Searches with `workflow:list?name=` and
    /// keeps only an **exact** match of the registered name — the official
    /// Go SDK takes the first row of the search
    /// (`sdks/go/features/workflows.go`), which for `greet` can be
    /// `greeter`. Only the first page of the search (the engine's default
    /// page size) is looked at.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// if let Some(workflow) = rest.workflows().find("nightly-report").await? {
    ///     rest.workflows().delete(&workflow.metadata.id).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call (see [`Error`](crate::Error)).
    pub async fn find(&self, name: &str) -> Result<Option<Workflow>> {
        let wanted = self.client.workflow_name(name);
        let page = self.list(WorkflowListQuery::new().name(name)).await?;
        Ok(page
            .rows
            .into_iter()
            .find(|workflow| workflow.name == wanted))
    }

    /// Deletes a workflow by id (`workflow:delete`). Both supported engines
    /// answer `204`; any 2xx is success (the official Go SDK treats only
    /// `200` as success). Sent once, never retried.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) for an
    /// empty id, before anything is sent; otherwise as for any call (see
    /// [`Error`](crate::Error)).
    pub async fn delete(&self, workflow_id: &str) -> Result<()> {
        call_unit(
            &self.client.inner,
            Operation::WorkflowDelete,
            &[workflow_id],
        )
        .await
    }
}

impl RestClient {
    /// Registered workflows: `list`, `find`, `delete`.
    pub fn workflows(&self) -> WorkflowsApi<'_> {
        WorkflowsApi { client: self }
    }
}
