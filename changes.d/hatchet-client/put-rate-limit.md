 -  `client.rate_limits().put(key, limit, duration)`: creates or raises a
    tenant's static rate-limit allowance (v0 `WorkflowService/PutRateLimit`),
    the same call the official Python SDK exposes as
    `rate_limits().put(..)`/`aio_put(..)`. Keys are **tenant-global and not
    namespaced** — matching Python, not applying the client's configured
    namespace. A task that declares a static `RateLimit::new(key, ..)` whose
    key was never `put` fails registration with a bare `Internal` error and
    no further detail (observed against both supported engine versions); the
    SDK cannot detect this ahead of time, so `rate_limits().put(..)` must run
    before registering a worker that uses the key. `put` itself rejects a
    blank key with `Error::InvalidArgument` before making any call.
