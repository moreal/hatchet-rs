 -  New `rest` cargo feature, off by default: `Client::rest()` returns a
    `hatchet_rest::RestClient` for the REST management API, built from the
    client's own configuration — the same token, tenant, namespace, server
    URL and root CA file — and cached in the client. It returns a `Result`
    because a configuration the gRPC side accepts can still be unusable for
    REST (a server URL that is not `http://` or `https://`, say).
    `hatchet_client::hatchet_rest` re-exports the crate. The `tls-*`
    features are forwarded to it, so one TLS stack is linked. Without the
    feature, `hatchet-client` links no HTTP client.
