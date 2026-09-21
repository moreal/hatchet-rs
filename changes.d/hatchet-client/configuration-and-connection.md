 -  `Client`, `Client::from_env()` and `Client::builder()`, resolving every
    setting from an explicit call first, then a `HATCHET_CLIENT_*` environment
    variable, then a claim inside the API token. The token's payload is
    base64-decoded without verifying the signature, as the official SDKs do,
    for `sub`, `server_url` and `grpc_broadcast_address`.
 -  Namespaces: normalised to `lowercase_` and applied to workflow names, event
    keys and triggers — never to cron expressions. A namespace that already ends
    in `_` is left alone.
 -  TLS strategies `none`, `tls` and `mtls`, with the crypto provider and root
    store behind the cargo features `tls-ring` (default), `tls-aws-lc`,
    `tls-native-roots` (default) and `tls-webpki-roots`. TLS material is loaded
    at `Client::new`, so misconfiguration fails at construction.
 -  A tonic channel with the `authorization: Bearer` header, 10-second
    keepalive, and gzip in both directions; unary calls retry
    `ResourceExhausted`, `DeadlineExceeded`, `Internal` and `Unavailable` up to
    five times with full jitter and a 30-second per-attempt deadline.
 -  `Client::engine_version()` and `Client::check_engine_version()`, against
    `MIN_ENGINE_VERSION` (`v0.80.0`).
