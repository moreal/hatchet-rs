 -  New crate `hatchet-rest`, a client for Hatchet's REST management API.
    This first release holds only the table of the 37 REST operations the
    official Go SDK's feature clients call — `Operation::ALL`, each with its
    `Route` (`Method`, path template, `operationId`, query parameter names,
    request and response schema names, success status) — checked against
    the OpenAPI spec of Hatchet v0.107.0. It does not send requests yet.
