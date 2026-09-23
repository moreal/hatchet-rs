//! Rate limits (`rate-limit:list`). Creating or raising one is
//! `hatchet-client`'s `Client::rate_limits().put`, over gRPC — the official
//! Go SDK splits them the same way (`sdks/go/features/ratelimits.go`).

use std::time::SystemTime;

use serde::Deserialize;

use crate::transport::Query;
use crate::types::string_enum;
use crate::{Operation, Page, RestClient, Result};

string_enum! {
    /// What [`RateLimitListQuery::order_by`] sorts on.
    RateLimitOrderBy {
        /// The key.
        Key => "key",
        /// The current value.
        Value => "value",
        /// The limit.
        LimitValue => "limitValue",
    }
}

string_enum! {
    /// Sort direction of the rate limit list (lower-case on this one list,
    /// unlike every other list's `ASC`/`DESC`).
    RateLimitOrderDirection {
        /// Ascending.
        Asc => "asc",
        /// Descending.
        Desc => "desc",
    }
}

/// A rate limit (`RateLimit`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RateLimit {
    /// The key tasks spend.
    pub key: String,
    /// The tenant it belongs to.
    pub tenant_id: String,
    /// The allowance per window.
    pub limit_value: i64,
    /// What is left in the current window.
    pub value: i64,
    /// The window, as the engine spells it (e.g. `"1 second"`).
    pub window: String,
    /// When the allowance was last refilled.
    #[serde(deserialize_with = "crate::time::deserialize")]
    pub last_refill: SystemTime,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: crate::JsonObject,
}

/// Which rate limits [`RateLimitsApi::list`] returns. Only the settings
/// given a value are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct RateLimitListQuery {
    offset: Option<i64>,
    limit: Option<i64>,
    search: Option<String>,
    order_by: Option<(RateLimitOrderBy, RateLimitOrderDirection)>,
}

impl RateLimitListQuery {
    /// Every rate limit, in the engine's default order and page size.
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

    /// Only keys matching this search text.
    pub fn search(mut self, text: impl Into<String>) -> Self {
        self.search = Some(text.into());
        self
    }

    /// Sort order.
    pub fn order_by(mut self, field: RateLimitOrderBy, direction: RateLimitOrderDirection) -> Self {
        self.order_by = Some((field, direction));
        self
    }

    fn query(&self) -> Query {
        let mut query = Query::new();
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        query.push_opt("search", self.search.as_deref());
        if let Some((field, direction)) = &self.order_by {
            query.push("orderByField", field);
            query.push("orderByDirection", direction);
        }
        query
    }
}

/// The rate limit endpoint; from [`RestClient::rate_limits`].
#[derive(Clone, Copy, Debug)]
pub struct RateLimitsApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl RateLimitsApi<'_> {
    /// Lists the tenant's rate limits (`rate-limit:list`).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::RateLimitListQuery;
    ///
    /// let page = rest.rate_limits().list(RateLimitListQuery::new().limit(20)).await?;
    /// for limit in &page.rows {
    ///     println!("{}: {}/{} per {}", limit.key, limit.value, limit.limit_value, limit.window);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for any call; see [`Error`](crate::Error).
    pub async fn list(&self, query: RateLimitListQuery) -> Result<Page<RateLimit>> {
        self.client
            .inner
            .call(Operation::RateLimitList, &[], query.query())
            .await
    }
}
