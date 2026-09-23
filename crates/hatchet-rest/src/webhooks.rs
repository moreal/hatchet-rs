//! Incoming webhooks: an HTTP endpoint on the engine that turns a
//! provider's request into an event (`v1-webhook:*`). A webhook is
//! addressed by its **name**, not an id.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::filters::to_object;
use crate::transport::Query;
use crate::types::string_enum;
use crate::workers::send_json;
use crate::{Error, JsonObject, Operation, Page, ResourceMeta, RestClient, Result};

string_enum! {
    /// Who sends the webhook (`V1WebhookSourceName`).
    WebhookSource {
        /// Anyone.
        Generic => "GENERIC",
        /// GitHub.
        Github => "GITHUB",
        /// Stripe.
        Stripe => "STRIPE",
        /// Slack.
        Slack => "SLACK",
        /// Linear.
        Linear => "LINEAR",
        /// Svix.
        Svix => "SVIX",
    }
}

string_enum! {
    /// How a webhook authenticates its sender (`V1WebhookAuthType`).
    WebhookAuthType {
        /// HTTP basic auth.
        Basic => "BASIC",
        /// A key in a header.
        ApiKey => "API_KEY",
        /// An HMAC signature in a header.
        Hmac => "HMAC",
    }
}

string_enum! {
    /// The HMAC hash (`V1WebhookHMACAlgorithm`).
    HmacAlgorithm {
        /// SHA-1.
        Sha1 => "SHA1",
        /// SHA-256.
        Sha256 => "SHA256",
        /// SHA-512.
        Sha512 => "SHA512",
        /// MD5.
        Md5 => "MD5",
    }
}

string_enum! {
    /// How the HMAC signature is encoded (`V1WebhookHMACEncoding`).
    HmacEncoding {
        /// Hexadecimal.
        Hex => "HEX",
        /// Base64.
        Base64 => "BASE64",
        /// URL-safe base64.
        Base64Url => "BASE64URL",
    }
}

/// How a webhook authenticates its sender: exactly one of the spec's three
/// shapes. Its `Debug` output never shows the secret.
#[derive(Clone)]
#[non_exhaustive]
pub enum WebhookAuth {
    /// HTTP basic auth.
    Basic {
        /// The user name.
        username: String,
        /// The password (secret).
        password: String,
    },
    /// A key in a header.
    ApiKey {
        /// The header carrying it.
        header_name: String,
        /// The key (secret).
        api_key: String,
    },
    /// An HMAC signature in a header.
    Hmac {
        /// The hash.
        algorithm: HmacAlgorithm,
        /// The signature's encoding.
        encoding: HmacEncoding,
        /// The header carrying it.
        signature_header_name: String,
        /// The signing secret (secret).
        signing_secret: String,
    },
}

impl WebhookAuth {
    /// HTTP basic auth.
    pub fn basic(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self::Basic {
            username: username.into(),
            password: password.into(),
        }
    }

    /// A key in the header `header_name`.
    pub fn api_key(header_name: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self::ApiKey {
            header_name: header_name.into(),
            api_key: api_key.into(),
        }
    }

    /// An HMAC signature in the header `signature_header_name`.
    pub fn hmac(
        algorithm: HmacAlgorithm,
        encoding: HmacEncoding,
        signature_header_name: impl Into<String>,
        signing_secret: impl Into<String>,
    ) -> Self {
        Self::Hmac {
            algorithm,
            encoding,
            signature_header_name: signature_header_name.into(),
            signing_secret: signing_secret.into(),
        }
    }

    /// Svix's scheme — HMAC-SHA256, base64, in the `svix-signature` header
    /// — which is what the official Go SDK sends for Svix. Use it with
    /// [`WebhookSource::Svix`].
    pub fn svix(signing_secret: impl Into<String>) -> Self {
        Self::hmac(
            HmacAlgorithm::Sha256,
            HmacEncoding::Base64,
            "svix-signature",
            signing_secret,
        )
    }

    /// The `authType` this shape is sent with.
    #[must_use]
    pub fn auth_type(&self) -> WebhookAuthType {
        match self {
            Self::Basic { .. } => WebhookAuthType::Basic,
            Self::ApiKey { .. } => WebhookAuthType::ApiKey,
            Self::Hmac { .. } => WebhookAuthType::Hmac,
        }
    }
}

const REDACTED: &str = "<redacted>";

impl fmt::Debug for WebhookAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Basic { username, .. } => f
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &REDACTED)
                .finish(),
            Self::ApiKey { header_name, .. } => f
                .debug_struct("ApiKey")
                .field("header_name", header_name)
                .field("api_key", &REDACTED)
                .finish(),
            Self::Hmac {
                algorithm,
                encoding,
                signature_header_name,
                ..
            } => f
                .debug_struct("Hmac")
                .field("algorithm", algorithm)
                .field("encoding", encoding)
                .field("signature_header_name", signature_header_name)
                .field("signing_secret", &REDACTED)
                .finish(),
        }
    }
}

/// A webhook (`V1Webhook`). The engine never sends the secret back.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Webhook {
    /// Id and timestamps.
    pub metadata: ResourceMeta,
    /// The tenant.
    pub tenant_id: String,
    /// Its name — what [`WebhooksApi::get`], `update` and `delete` take.
    pub name: String,
    /// Who sends it.
    pub source_name: WebhookSource,
    /// The CEL expression that makes the event key from the request.
    pub event_key_expression: String,
    /// How it authenticates.
    pub auth_type: WebhookAuthType,
    /// The CEL expression that makes the event's scope.
    #[serde(default)]
    pub scope_expression: Option<String>,
    /// A payload added to every event.
    #[serde(default)]
    pub static_payload: Option<JsonObject>,
    /// Whether the webhook's HTTP answer is the event it triggered (not
    /// sent by v0.80.0).
    #[serde(default)]
    pub return_event_as_response_payload: Option<bool>,
    /// Fields this crate does not model, as the engine sent them.
    #[serde(flatten)]
    pub other: JsonObject,
}

/// A webhook to create; for [`WebhooksApi::create`]. Its `Debug` output
/// never shows the secret.
#[derive(Clone, Debug)]
#[must_use]
pub struct WebhookSpec {
    name: String,
    source: WebhookSource,
    event_key_expression: String,
    auth: WebhookAuth,
    scope_expression: Option<String>,
    static_payload: Option<std::result::Result<JsonObject, String>>,
    return_event_as_response_payload: Option<bool>,
}

impl WebhookSpec {
    /// A webhook called `name` for `source`, making each event's key with
    /// the CEL `event_key_expression`, and authenticating with `auth`.
    pub fn new(
        name: impl Into<String>,
        source: WebhookSource,
        event_key_expression: impl Into<String>,
        auth: WebhookAuth,
    ) -> Self {
        Self {
            name: name.into(),
            source,
            event_key_expression: event_key_expression.into(),
            auth,
            scope_expression: None,
            static_payload: None,
            return_event_as_response_payload: None,
        }
    }

    /// A CEL expression for each event's scope.
    pub fn scope_expression(mut self, expression: impl Into<String>) -> Self {
        self.scope_expression = Some(expression.into());
        self
    }

    /// A payload added to every event; must serialize to a JSON object
    /// ([`WebhooksApi::create`] refuses anything else).
    pub fn static_payload(mut self, payload: &impl Serialize) -> Self {
        self.static_payload = Some(to_object(payload, "the static payload"));
        self
    }

    /// Whether to answer the webhook's HTTP request with the event it
    /// triggered.
    pub fn return_event_as_response_payload(mut self, enabled: bool) -> Self {
        self.return_event_as_response_payload = Some(enabled);
        self
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateBody<'a> {
    name: &'a str,
    source_name: &'a WebhookSource,
    event_key_expression: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope_expression: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    static_payload: Option<JsonObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    return_event_as_response_payload: Option<bool>,
    auth_type: WebhookAuthType,
    auth: AuthBody<'a>,
}

#[derive(Serialize)]
#[serde(untagged, rename_all_fields = "camelCase")]
enum AuthBody<'a> {
    Basic {
        username: &'a str,
        password: &'a str,
    },
    ApiKey {
        header_name: &'a str,
        api_key: &'a str,
    },
    Hmac {
        algorithm: &'a HmacAlgorithm,
        encoding: &'a HmacEncoding,
        signature_header_name: &'a str,
        signing_secret: &'a str,
    },
}

impl<'a> AuthBody<'a> {
    fn new(auth: &'a WebhookAuth) -> Self {
        match auth {
            WebhookAuth::Basic { username, password } => Self::Basic { username, password },
            WebhookAuth::ApiKey {
                header_name,
                api_key,
            } => Self::ApiKey {
                header_name,
                api_key,
            },
            WebhookAuth::Hmac {
                algorithm,
                encoding,
                signature_header_name,
                signing_secret,
            } => Self::Hmac {
                algorithm,
                encoding,
                signature_header_name,
                signing_secret,
            },
        }
    }
}

/// What to change in a webhook; for [`WebhooksApi::update`]. Only the
/// fields given a value are sent, and at least one is required. Neither the
/// source nor the authentication can be changed.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
#[must_use]
pub struct WebhookUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    event_key_expression: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope_expression: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    static_payload: Option<JsonObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    return_event_as_response_payload: Option<bool>,
    #[serde(skip)]
    error: Option<String>,
}

impl WebhookUpdate {
    /// No change yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// A new event key expression.
    pub fn event_key_expression(mut self, expression: impl Into<String>) -> Self {
        self.event_key_expression = Some(expression.into());
        self
    }

    /// A new scope expression.
    pub fn scope_expression(mut self, expression: impl Into<String>) -> Self {
        self.scope_expression = Some(expression.into());
        self
    }

    /// A new static payload; must serialize to a JSON object.
    pub fn static_payload(mut self, payload: &impl Serialize) -> Self {
        match to_object(payload, "the static payload") {
            Ok(object) => self.static_payload = Some(object),
            Err(message) => self.error = Some(message),
        }
        self
    }

    /// Whether to answer with the triggered event.
    pub fn return_event_as_response_payload(mut self, enabled: bool) -> Self {
        self.return_event_as_response_payload = Some(enabled);
        self
    }
}

/// Which webhooks [`WebhooksApi::list`] returns. Only the settings given a
/// value are sent.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct WebhookListQuery {
    offset: Option<i64>,
    limit: Option<i64>,
    source_names: Vec<WebhookSource>,
    webhook_names: Vec<String>,
}

impl WebhookListQuery {
    /// Every webhook.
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

    /// Only these sources.
    pub fn source_names(mut self, sources: impl IntoIterator<Item = WebhookSource>) -> Self {
        self.source_names.extend(sources);
        self
    }

    /// Only these names.
    pub fn webhook_names(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.webhook_names.extend(names.into_iter().map(Into::into));
        self
    }

    fn query(&self) -> Query {
        let mut query = Query::new();
        query.push_opt("offset", self.offset);
        query.push_opt("limit", self.limit);
        for source in &self.source_names {
            query.push("sourceNames", source);
        }
        for name in &self.webhook_names {
            query.push("webhookNames", name);
        }
        query
    }
}

/// Incoming webhooks; from [`RestClient::webhooks`].
#[derive(Clone, Copy, Debug)]
pub struct WebhooksApi<'a> {
    pub(crate) client: &'a RestClient,
}

impl RestClient {
    /// Incoming webhooks (`v1-webhook:list`, `:get`, `:create`, `:update`,
    /// `:delete`).
    pub fn webhooks(&self) -> WebhooksApi<'_> {
        WebhooksApi { client: self }
    }
}

impl WebhooksApi<'_> {
    /// Lists webhooks (`v1-webhook:list`). Neither supported engine reports
    /// pagination for this list, so [`Page::pagination`] is `None`.
    ///
    /// # Errors
    ///
    /// As for any call; see [`Error`].
    pub async fn list(&self, query: WebhookListQuery) -> Result<Page<Webhook>> {
        self.client
            .inner
            .call(Operation::V1WebhookList, &[], query.query())
            .await
    }

    /// One webhook, by name (`v1-webhook:get`). This is the one operation
    /// the spec marks as rate limited, and both supported engines were seen
    /// answering `429` (with no `Retry-After`) to a burst of it; like any
    /// bodiless `GET` it is retried with backoff.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for a name the engine does not know (both
    /// supported engines answer `404` `{"message":"not found"}`);
    /// [`Error::InvalidArgument`] for an empty name; otherwise as for any
    /// call.
    pub async fn get(&self, name: &str) -> Result<Webhook> {
        self.client
            .inner
            .call(Operation::V1WebhookGet, &[name], Query::new())
            .await
    }

    /// Creates a webhook (`v1-webhook:create`). The answer does not carry
    /// the secret.
    ///
    /// ```no_run
    /// # async fn example(rest: hatchet_rest::RestClient) -> hatchet_rest::Result<()> {
    /// use hatchet_rest::{HmacAlgorithm, HmacEncoding, WebhookAuth, WebhookSource, WebhookSpec};
    ///
    /// let auth = WebhookAuth::hmac(
    ///     HmacAlgorithm::Sha256,
    ///     HmacEncoding::Hex,
    ///     "X-Hub-Signature-256",
    ///     std::env::var("GITHUB_WEBHOOK_SECRET").unwrap_or_default(),
    /// );
    /// let webhook = rest
    ///     .webhooks()
    ///     .create(
    ///         WebhookSpec::new("github", WebhookSource::Github, "'github:' + input.action", auth)
    ///             .scope_expression("input.repository.full_name"),
    ///     )
    ///     .await?;
    /// println!("created {}", webhook.name);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for a static payload that is not a JSON
    /// object, before anything is sent; otherwise as for any call. Sent
    /// once, never retried.
    pub async fn create(&self, spec: WebhookSpec) -> Result<Webhook> {
        let static_payload = spec
            .static_payload
            .clone()
            .transpose()
            .map_err(Error::InvalidArgument)?;
        let body = CreateBody {
            name: &spec.name,
            source_name: &spec.source,
            event_key_expression: &spec.event_key_expression,
            scope_expression: spec.scope_expression.as_deref(),
            static_payload,
            return_event_as_response_payload: spec.return_event_as_response_payload,
            auth_type: spec.auth.auth_type(),
            auth: AuthBody::new(&spec.auth),
        };
        send_json(self.client, Operation::V1WebhookCreate, &[], &body).await
    }

    /// Changes a webhook, by name (`v1-webhook:update`), and returns it as
    /// it now is.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an update that changes nothing or a
    /// static payload that is not a JSON object, before anything is sent;
    /// otherwise as for [`get`](Self::get). Sent once, never retried.
    pub async fn update(&self, name: &str, update: WebhookUpdate) -> Result<Webhook> {
        if let Some(message) = &update.error {
            return Err(Error::InvalidArgument(message.clone()));
        }
        if update.event_key_expression.is_none()
            && update.scope_expression.is_none()
            && update.static_payload.is_none()
            && update.return_event_as_response_payload.is_none()
        {
            return Err(Error::InvalidArgument(
                "a webhook update must change something".into(),
            ));
        }
        send_json(self.client, Operation::V1WebhookUpdate, &[name], &update).await
    }

    /// Deletes a webhook, by name, and returns what was deleted
    /// (`v1-webhook:delete`): both supported engines answer `200` with the
    /// webhook, not `204`.
    ///
    /// # Errors
    ///
    /// As for [`get`](Self::get). Sent once, never retried.
    pub async fn delete(&self, name: &str) -> Result<Webhook> {
        self.client
            .inner
            .call(Operation::V1WebhookDelete, &[name], Query::new())
            .await
    }
}
