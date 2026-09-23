//! A client for the [Hatchet](https://hatchet.run) REST management API.
//!
//! `hatchet-client` runs workers and triggers runs over gRPC; this crate is
//! the other half of what the official SDKs offer: listing and inspecting
//! runs, managing crons and scheduled runs, workers, workflows, filters and
//! webhooks, and reading logs, metrics, rate limits and the tenant. It is
//! built to call exactly the 37 REST operations the official Go SDK's feature
//! clients call; [`Operation::ALL`] lists them.
//!
//! This release sends two of them: [`RestClient::tenant`] and
//! [`RestClient::rate_limits`].
//!
//! ```no_run
//! # async fn example() -> hatchet_rest::Result<()> {
//! // HATCHET_CLIENT_TOKEN, and optionally HATCHET_CLIENT_SERVER_URL /
//! // HATCHET_CLIENT_TENANT_ID (otherwise taken from the token's claims).
//! let rest = hatchet_rest::RestClient::from_env()?;
//! let tenant = rest.tenant().get().await?;
//! println!("{} ({})", tenant.name, tenant.metadata.id);
//! # Ok(())
//! # }
//! ```
//!
//! # Requests
//!
//! Every request carries `Authorization: Bearer <token>` and
//! `Accept: application/json`. Only a bodiless `GET` is retried — on a
//! transport error or a `429`/`502`/`503`/`504`, five attempts in all, with
//! full-jitter backoff from 250 ms up to 5 s (or a `Retry-After` of at most
//! 5 s) — which is the official Go SDK's REST policy. A `POST`, `PATCH` or
//! `DELETE` is sent once. Each attempt may take 30 s
//! ([`RestClientBuilder::timeout`]). What an answer outside 2xx becomes is
//! tabled on [`Error`].

#![warn(missing_docs)]

mod config;
mod error;
mod rate_limits;
mod retry;
mod routes;
mod tenant;
mod time;
mod tls;
mod token;
mod transport;
mod types;

use std::fmt;
use std::sync::Arc;

pub use config::RestClientBuilder;
pub use error::{ApiError, Error, Result};
pub use rate_limits::{
    RateLimit, RateLimitListQuery, RateLimitOrderBy, RateLimitOrderDirection, RateLimitsApi,
};
pub use routes::{Method, Operation, Route};
pub use tenant::{Tenant, TenantApi, TenantEnvironment, TenantVersion};
pub use types::{JsonObject, Page, Pagination, ResourceMeta};

/// A client for the Hatchet REST API. Cheap to clone; clones share one
/// connection pool. Its `Debug` output never shows the token.
///
/// ```no_run
/// # async fn example() -> hatchet_rest::Result<()> {
/// let rest = hatchet_rest::RestClient::from_env()?;
/// let tenant = rest.tenant().get().await?;
/// println!("{} ({})", tenant.name, tenant.metadata.id);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct RestClient {
    inner: Arc<transport::Inner>,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient")
            .field("base_url", &self.inner.base.as_str())
            .field("tenant_id", &self.inner.tenant_id)
            .field("namespace", &self.inner.namespace)
            .finish_non_exhaustive()
    }
}

impl RestClient {
    /// Starts configuring a client.
    pub fn builder() -> RestClientBuilder {
        RestClientBuilder::default()
    }

    /// A client configured from the `HATCHET_CLIENT_*` variables and the
    /// token's claims.
    ///
    /// # Errors
    ///
    /// Those of [`RestClientBuilder::build`].
    pub fn from_env() -> Result<Self> {
        Self::builder().build()
    }

    pub(crate) fn from_resolved(resolved: config::Resolved) -> Result<Self> {
        Ok(Self {
            inner: Arc::new(transport::Inner::new(resolved)?),
        })
    }

    /// The REST base URL requests go to, e.g. `http://localhost:8888/`.
    #[must_use]
    pub fn base_url(&self) -> &str {
        self.inner.base.as_str()
    }

    /// The tenant every call acts for.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        &self.inner.tenant_id
    }

    /// The normalised namespace (`"dev_"`), or `""`.
    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.inner.namespace
    }

    /// The name the engine knows a workflow by: lowercased, then prefixed
    /// with the namespace — the same rule `hatchet-client` registers
    /// workflows under.
    #[must_use]
    pub fn workflow_name(&self, declared: &str) -> String {
        config::workflow_name(&self.inner.namespace, declared)
    }

    /// The tenant (`tenant:get`).
    pub fn tenant(&self) -> TenantApi<'_> {
        TenantApi { client: self }
    }

    /// Rate limits (`rate-limit:list`).
    pub fn rate_limits(&self) -> RateLimitsApi<'_> {
        RateLimitsApi { client: self }
    }
}
