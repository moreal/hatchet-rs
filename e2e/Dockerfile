# syntax=docker/dockerfile:1
#
# The hatchet-rs end-to-end image: `e2e-worker` and `e2e-check`, built in
# release mode from this workspace, on a slim Debian runtime. The build
# context is the repository root (`docker compose -f e2e/compose.yaml build
# worker`, or `docker build -f e2e/Dockerfile .`); what it leaves out is in
# e2e/Dockerfile.dockerignore.

# The workspace's own rust-version, so the image also shows the worker
# builds on the minimum supported Rust.
ARG RUST_VERSION=1.88

FROM rust:${RUST_VERSION}-bookworm AS build
WORKDIR /src
COPY . .
# The cache mounts make a rebuild on the same machine incremental. They are
# not part of any image and are not exported to a registry or to the GitHub
# Actions cache, so a CI build compiles from scratch (E1 plan, Corrections 4).
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    CARGO_PROFILE_RELEASE_DEBUG=0 cargo build --locked --release -p hatchet-e2e \
 && mkdir -p /out \
 && cp target/release/e2e-worker target/release/e2e-check /out/

FROM debian:bookworm-slim
# The REST client's root store; nothing here speaks TLS today, but a
# worker image without CA certificates is not one a user would ship.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/e2e-worker /out/e2e-check /usr/local/bin/
COPY --chmod=0755 e2e/entrypoint.sh /usr/local/bin/e2e-entrypoint
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/e2e-entrypoint"]
CMD ["e2e-worker"]
