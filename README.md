# hatchet-rs

Rust SDK for [Hatchet](https://hatchet.run), the self-hosted task queue and
workflow engine: attach Rust workers to a Hatchet engine and trigger tasks.

> **Status: pre-alpha.** Nothing is published yet and there is no usable API.
> The design is in [`docs/2026-09-19-hatchet-rs-design.md`](docs/2026-09-19-hatchet-rs-design.md)
> and the milestone plan in [`docs/2026-09-19-hatchet-rs-mvp.md`](docs/2026-09-19-hatchet-rs-mvp.md).

## Crates

| Crate | Purpose |
|---|---|
| `hatchet-client` | Public SDK: configuration, task/workflow declaration, worker runtime, triggering |
| `hatchet-proto` | Generated prost/tonic code for the Hatchet gRPC API (committed; no `protoc` needed) |

Written from scratch against the official Hatchet repository (v0.107.0 protos
and the Go/Python/TypeScript SDKs). Minimum supported engine: v0.80.0.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.
