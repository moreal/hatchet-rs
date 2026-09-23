//! A task run's log lines — what `hatchet-client`'s `Context::log` wrote
//! (`v1-log-line:list`).

use std::time::SystemTime;

use serde::Deserialize;

use crate::runs::push_all;
use crate::time::{deserialize, format_rfc3339};
use crate::transport::Query;
use crate::types::string_enum;
use crate::{JsonObject, Operation, Page, RestClient, Result, SortDirection};

string_enum! {
    /// A log line's level (`V1LogLineLevel`).
    LogLevel {
        /// Debug.
        Debug => "DEBUG",
        /// Info.
        Info => "INFO",
        /// Warning.
        Warn => "WARN",
        /// Error.
        Error => "ERROR",
    }
}

/// One log line (`V1LogLine`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct LogLine {
    /// When it was written.
    #[serde(deserialize_with = "deserialize")]
    pub created_at: SystemTime,
    /// The text.
    pub message: String,
    /// Structured metadata.
    #[serde(default)]
    pub metadata: JsonObject,
    /// Its level.
    #[serde(default)]
    pub level: Option<LogLevel>,
    /// The retry it came from.
    #[serde(default)]
    pub retry_count: Option<i64>,
    /// The attempt it came from.
    #[serde(default)]
    pub attempt: Option<i64>,
    /// The task run (not sent by v0.80.0).
    #[serde(default)]
    pub task_external_id: Option<String>,
    /// The task run's display name (not sent by v0.80.0).
    #[serde(default)]
    pub task_display_name: Option<String>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// Which lines [`LogsApi::list`] returns. Only the settings given a value
/// are sent, except `since`. The API pages logs by time and count, not by
/// offset, and the engine reports all-zero pagination for them, so
/// [`Page::has_next`] is always `false` here: to read on, ask again with
/// [`since`](Self::since) or [`until`](Self::until) past the last line.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct LogListQuery {
    limit: Option<i64>,
    since: Option<SystemTime>,
    until: Option<SystemTime>,
    search: Option<String>,
    levels: Vec<LogLevel>,
    direction: Option<SortDirection>,
    attempt: Option<i64>,
}

impl LogListQuery {
    /// Every line, in the engine's default order and page size. Without
    /// [`since`](Self::since) the query asks for lines since 1970-01-01.
    pub fn new() -> Self {
        Self::default()
    }

    /// At most this many.
    pub fn limit(mut self, limit: i64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Written at or after `since`.
    pub fn since(mut self, since: SystemTime) -> Self {
        self.since = Some(since);
        self
    }

    /// Written before `until`.
    pub fn until(mut self, until: SystemTime) -> Self {
        self.until = Some(until);
        self
    }

    /// Containing this text.
    pub fn search(mut self, text: impl Into<String>) -> Self {
        self.search = Some(text.into());
        self
    }

    /// Only these levels.
    pub fn levels(mut self, levels: impl IntoIterator<Item = LogLevel>) -> Self {
        self.levels.extend(levels);
        self
    }

    /// Oldest or newest first.
    pub fn direction(mut self, direction: SortDirection) -> Self {
        self.direction = Some(direction);
        self
    }

    /// Only this attempt.
    pub fn attempt(mut self, attempt: i64) -> Self {
        self.attempt = Some(attempt);
        self
    }

    fn query(&self) -> Query {
        let mut query = Query::new();
        query.push_opt("limit", self.limit);
        query.push_opt("since", self.since.map(format_rfc3339));
        query.push_opt("until", self.until.map(format_rfc3339));
        query.push_opt("search", self.search.as_deref());
        push_all(&mut query, "levels", &self.levels);
        query.push_opt("order_by_direction", self.direction.as_ref());
        query.push_opt("attempt", self.attempt);
        query
    }
}

/// Log lines; from [`RestClient::logs`].
#[derive(Clone, Copy, Debug)]
pub struct LogsApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl LogsApi<'_> {
    /// A task run's log lines (`v1-log-line:list`). `task_run_id` is a
    /// [`TaskSummary::task_external_id`](crate::TaskSummary::task_external_id).
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient, task_run_id: &str) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::{LogLevel, LogListQuery, SortDirection};
    ///
    /// let page = rest
    ///     .logs()
    ///     .list(
    ///         task_run_id,
    ///         LogListQuery::new()
    ///             .levels([LogLevel::Warn, LogLevel::Error])
    ///             .direction(SortDirection::Asc)
    ///             .limit(100),
    ///     )
    ///     .await?;
    /// for line in &page.rows {
    ///     println!("{:?} {}", line.level, line.message);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) for an
    /// empty id, before anything is sent; otherwise as for any call (see
    /// [`Error`](crate::Error)).
    pub async fn list(&self, task_run_id: &str, query: LogListQuery) -> Result<Page<LogLine>> {
        self.client
            .inner
            .call(Operation::V1LogLineList, &[task_run_id], query.query())
            .await
    }
}

impl RestClient {
    /// A task run's log lines (`v1-log-line:list`).
    pub fn logs(&self) -> LogsApi<'_> {
        LogsApi { client: self }
    }
}
