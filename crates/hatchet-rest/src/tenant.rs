//! The tenant the client acts for (`tenant:get`).

use serde::Deserialize;

use crate::transport::Query;
use crate::types::{ResourceMeta, string_enum};
use crate::{Operation, RestClient, Result};

string_enum! {
    /// Which engine generation a tenant runs on.
    TenantVersion {
        /// `V0`
        V0 => "V0",
        /// `V1`
        V1 => "V1",
    }
}

string_enum! {
    /// A tenant's declared environment.
    TenantEnvironment {
        /// `local`
        Local => "local",
        /// `development`
        Development => "development",
        /// `production`
        Production => "production",
    }
}

/// A tenant (`Tenant`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Tenant {
    /// Id and timestamps; `metadata.id` is the tenant id.
    pub metadata: ResourceMeta,
    /// Display name.
    pub name: String,
    /// URL slug.
    pub slug: String,
    /// The engine generation.
    pub version: TenantVersion,
    /// Whether analytics are opted out of.
    #[serde(default)]
    pub analytics_opt_out: Option<bool>,
    /// Whether alert emails go to members.
    #[serde(default)]
    pub alert_member_emails: Option<bool>,
    /// The declared environment.
    #[serde(default)]
    pub environment: Option<TenantEnvironment>,
    /// The tenant's server URL (not sent by v0.80.0).
    #[serde(default)]
    pub server_url: Option<String>,
    /// The tenant's region (not sent by v0.80.0).
    #[serde(default)]
    pub region: Option<String>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: crate::JsonObject,
}

/// The tenant endpoint; from [`RestClient::tenant`].
#[derive(Clone, Copy, Debug)]
pub struct TenantApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl TenantApi<'_> {
    /// The tenant this client acts for (`tenant:get`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// let tenant = rest.tenant().get().await?;
    /// println!("{} ({})", tenant.name, tenant.metadata.id);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::Forbidden`](crate::Error::Forbidden) for a token the engine
    /// refuses or a tenant it does not belong to; otherwise as for any call
    /// (see [`Error`](crate::Error)).
    pub async fn get(&self) -> Result<Tenant> {
        self.client
            .inner
            .call(Operation::TenantGet, &[], Query::new())
            .await
    }
}
