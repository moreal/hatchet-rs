# AGENTS.md

Rust SDK for Hatchet (`hatchet-client`, `hatchet-proto`). Design:
`docs/2026-09-19-hatchet-rs-design.md`. Milestones: `docs/2026-09-19-hatchet-rs-mvp.md`.
Per-milestone code-level plans live in `docs/plans/`.

## Constraints

- Rust edition 2024, tokio, tonic + prost (same major line), `tracing`, `thiserror`, `serde`/`serde_json`.
- **Never copy code from the community Rust SDKs** (eswolinsky3241/hatchet-rust-sdk,
  jakubadamw/hatchet-rust-sdk). Reference only the official Hatchet repository at
  v0.107.0: its protos and the Go, Python, and TypeScript SDKs.
- Protos are copied unmodified from v0.107.0 `api-contracts/`. Generated code is
  committed; users must not need `protoc`.
- Minimum supported engine is v0.80.0; older engines get a clear error at connect time.
- Wire behaviour follows design doc §5. Intentional differences from the Go SDK:
  graceful shutdown waits for in-flight tasks (Python behaviour); per-task
  desired worker labels are supported; and registered workflow names are
  lowercased (Go and Python lowercase only the action id), so triggers must go
  through the same name function.
- License: MIT OR Apache-2.0.
- Do not publish to crates.io, change GitHub visibility, or push tags without the
  owner's approval.

## Checks (must pass at every milestone and before every commit)

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
```

The end-to-end tests in `crates/hatchet-integration-tests` run against a real
`hatchet-lite` engine and are all `#[ignore = "needs Docker"]`, so the command
above needs no Docker. Run them separately, once per supported engine:

```sh
HATCHET_LITE_VERSION=v0.107.0 cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
HATCHET_LITE_VERSION=v0.80.0  cargo test -p hatchet-integration-tests --locked -- --ignored --test-threads=4
```

They need Docker and pull `postgres:15` and
`ghcr.io/hatchet-dev/hatchet/hatchet-lite:$HATCHET_LITE_VERSION`
(default `v0.107.0`). The whole binary shares one engine, started on the first
test and removed when the process exits; two runs may go on at once, since each
one only ever sweeps containers left by a process that is gone, or, past the
30-minute pid-recycling window, by a still-live owner (its pid may since have
been reused by an unrelated process). CI runs both versions in the
`integration` matrix job. `hatchet-integration-tests` is Unix-only (it shells
out to `libc::kill` to check whether an owner is still alive).

Repo tasks run through `cargo xtask <subcommand>`:

- `cargo xtask vendor-protos <tag>` copies the protos from the official repository into `api-contracts/` (never edit them by hand).
- `cargo xtask codegen` regenerates `crates/hatchet-proto/src/gen/` (never edit it by hand; a test fails if it is stale).
- `cargo xtask sync-package-files` refreshes the licence copies each publishable crate must carry
  (cargo packages only files under a crate root), from the root `LICENSE-*` and `api-contracts/LICENSE`;
  a test fails if a copy drifts.

Proto update procedure: `vendor-protos <tag>` → `codegen` → all tests → commit.
When the proto tag changes, `hatchet_proto::HATCHET_VERSION` must change with it — a test checks it
against `api-contracts/VERSION`.

Release readiness (nothing is published without the owner's approval):

```sh
cargo build -p hatchet-client --examples --locked
cargo publish --dry-run --workspace --locked
```
