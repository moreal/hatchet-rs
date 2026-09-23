# hatchet-rest

A client for the [Hatchet](https://hatchet.run) REST management API — the
37 operations the official Go SDK's feature clients call: runs, logs,
crons, scheduled runs, workers, workflows, metrics, rate limits, the
tenant, filters, webhooks and CEL debugging.

Work in progress: `RestClient` sends two of them so far,
`tenant().get()` and `rate_limits().list(..)`.

```rust
// HATCHET_CLIENT_TOKEN; the server URL and tenant come from the token's
// claims unless HATCHET_CLIENT_SERVER_URL / HATCHET_CLIENT_TENANT_ID say
// otherwise.
let rest = hatchet_rest::RestClient::from_env()?;
let tenant = rest.tenant().get().await?;
println!("{} ({})", tenant.name, tenant.metadata.id);
```

Every request carries `Authorization: Bearer <token>`. Only a bodiless
`GET` is retried (on a transport error or `429`/`502`/`503`/`504`, five
attempts, full-jitter backoff from 250 ms to 5 s), as in the official Go
SDK; `POST`, `PATCH` and `DELETE` are sent once. These behaviours are
tested against a mock server only, not yet against a real engine.

Part of [hatchet-rs](https://github.com/moreal/hatchet-rs). Licensed under
MIT OR Apache-2.0.
