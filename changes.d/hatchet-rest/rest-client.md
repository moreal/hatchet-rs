 -  `RestClient` sends requests. `RestClient::from_env()` and
    `RestClient::builder()` resolve the token, server URL, tenant and
    namespace like `hatchet-client` does (explicit settings, then the
    `HATCHET_CLIENT_*` variables, then the token's claims). Every call sends
    `Authorization: Bearer`; only a bodiless `GET` is retried — on a
    transport error or 429/502/503/504, five attempts, full-jitter backoff
    from 250 ms to 5 s, as the official Go SDK does — and an answer outside
    2xx becomes `Error::Forbidden`, `NotFound`, `NotSupportedByEngine`,
    `Api` (the engine's `APIErrors`) or `Http`. The first endpoints are
    `tenant().get()` and `rate_limits().list(..)`.
