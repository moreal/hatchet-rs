 -  `ClientBuilder::gzip(bool)` (default on) and
    `HATCHET_CLIENT_DISABLE_GZIP_COMPRESSION` — an SDK-specific environment
    variable; the official SDKs only have Go's `DisableGzipCompression`
    configuration field, with no environment variable at all. Turning it off
    stops the client *sending* gzip-compressed requests on all four gRPC
    clients (admin, events, workflows, dispatcher); it still advertises and
    accepts gzip-compressed responses, matching the Go SDK's behaviour.
    Precedence: explicit `.gzip(..)` over the environment over the default.
