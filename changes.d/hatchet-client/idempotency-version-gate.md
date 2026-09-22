 -  `Error::UnsupportedFeature` and a version gate at `WorkerBuilder::build()`:
    registering a declaration with `idempotency` against an engine reporting
    a version below `IDEMPOTENCY_MIN_ENGINE_VERSION` (`v0.107.0`, the newest
    version this SDK verified idempotency is silently ignored below — the
    exact introduction point in between was not measured) now fails clearly
    at registration, instead of registering and letting the engine quietly
    ignore the field. No gate needed for sticky, dynamic rate limits or
    `PutRateLimit`: both supported engine versions behave the same for those.
