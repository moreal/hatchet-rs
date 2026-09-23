 -  `RestClient::filters()`: `list`, `get`, `create(FilterSpec)`,
    `update(id, FilterUpdate)` and `delete`, which returns the deleted
    filter.
 -  `RestClient::webhooks()`: `list`, `get`, `create(WebhookSpec)`,
    `update(name, WebhookUpdate)` and `delete`, all addressed by the
    webhook's name. `WebhookAuth::{basic, api_key, hmac, svix}` builds
    exactly one of the three authentication shapes the engine accepts, and
    its `Debug` output never shows the secret.
 -  `RestClient::cel().debug(CelDebugRequest)` evaluates a CEL expression
    on the engine. An expression the engine cannot evaluate is an
    `Error::Api` with status 200, because the engine answers it with 200
    and an `error` message.
