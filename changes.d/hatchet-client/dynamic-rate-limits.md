 -  `RateLimitDuration` (`Second`..`Year`) and `RateLimit::dynamic(key_expr)`
    with `.units_expr(..)`, `.limit_expr(..)` and `.duration(..)`: a rate
    limit whose key (and optionally units and allowance) is computed per run
    from a CEL expression over the input, e.g. one limit per customer.
    `.units_expr`/`.duration` also work on the existing static
    `RateLimit::new(key, units)`. The wire shape for a dynamic limit follows
    the official Python SDK, not Go: `key` carries the key expression itself
    (in addition to `key_expr`), because both supported engine versions
    (`hatchet-lite` v0.107.0 and v0.80.0) reject the Go SDK's empty `key`
    with `InvalidArgument`. A dynamic limit without `limit_expr` is
    `Error::InvalidDeclaration` — there is no stored limit to look up for a
    key nobody registered, the same rule the official Python SDK enforces
    (`RateLimit.validate_rate_limit`); the official Go SDK does not check
    it. A dynamic limit without `units_expr` is rejected too: `hatchet-lite`
    v0.107.0 registered such a task and then failed every run of it with a
    CEL syntax error. An empty static key is also `Error::InvalidDeclaration`,
    and so is a blank dynamic key expression.
