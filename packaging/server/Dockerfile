# syntax=docker/dockerfile:1
#
# Container images for the server-side binaries, one target each:
#
#   intentd-server     the multi-tenant Postgres orchestrator (also `migrate`,
#                      the one-shot tenant schema job a rollout runs first)
#   intentd-router     the TLS/WebSocket router in front of the servers
#   intentd-accounts   the cloud account API (also `migrate`)
#   intentd-repos      the central repository service for cloud tenants
#
# None of them is part of the desktop build: each crate's binary needs its
# `postgres` feature, which desktop builds never turn on.
#
# Binaries come from one of two stages, picked with BINARIES:
#
#   build      (default) compile all four from this checkout:
#                docker build -f packaging/server/Dockerfile \
#                  --build-arg INTENTD_BUILD_COMMIT=$(git rev-parse HEAD) \
#                  --target intentd-server .
#   prebuilt   copy them from the build context, as CI does after compiling
#              on its cached runners (.github/workflows/server-images.yml):
#                docker build -f packaging/server/Dockerfile \
#                  --build-arg BINARIES=prebuilt --target intentd-server DIR
#              where DIR holds intentd-server, intentd-router, intentd-accounts,
#              intentd-repos, and intent-repo-pre-receive.
#
# Runtime: distroless cc on Debian 13 (glibc 2.41, so binaries linked on an
# Ubuntu 24.04 runner run here), non-root (uid 65532), no shell or package
# manager. Health checks are HTTP probes from the orchestrator, so the image
# needs no tools: intentd-server and intentd-router serve GET /health and
# GET /ready on their WSS port (HTTPS), intentd-accounts serves GET /healthz
# and GET /readyz on INTENTD_ACCOUNTS_LISTEN (plain HTTP).
#
# Every setting comes from the environment and is left at the binary's
# default here; the deployment sets bind addresses, ports and secrets.

ARG BINARIES=build

# glibc 2.36: older than the runtime's, so its binaries run there too.
FROM docker.io/library/rust:1.96.0-bookworm AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake clang libclang-dev pkg-config libssl-dev zlib1g-dev \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# The build commit `--version` reports; without it the binaries say
# "unknown commit" (the build context has no .git).
ARG INTENTD_BUILD_COMMIT=
ENV INTENTD_BUILD_COMMIT=${INTENTD_BUILD_COMMIT} \
    CARGO_TERM_PROGRESS_WHEN=never \
    CARGO_PROFILE_RELEASE_STRIP=debuginfo
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --locked --release \
      -p intentd-server -p intentd-router -p intent-accounts -p intentd-repos -p intent-repo-engine \
      --features intentd-server/postgres,intentd-router/postgres,intent-accounts/postgres,intentd-repos/postgres,intent-repo-engine/postgres \
 && mkdir -p /out \
 && cp target/release/intentd-server target/release/intentd-router target/release/intentd-accounts target/release/intentd-repos target/release/intent-repo-pre-receive /out/

FROM scratch AS prebuilt
COPY intentd-server intentd-router intentd-accounts intentd-repos intent-repo-pre-receive /out/

FROM ${BINARIES} AS binaries

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS runtime
# The data directory (the server's TLS certificate and local socket): the
# runtime user's home, which the base image already owns as uid 65532. A
# deployment may mount a volume over it.
ENV INTENTD_DATA_DIR=/home/nonroot
USER 65532:65532
WORKDIR /home/nonroot

FROM runtime AS intentd-server
COPY --from=binaries --chmod=0755 /out/intentd-server /usr/local/bin/intentd-server
EXPOSE 5191
# SIGTERM drains and releases every tenant lease; give it the 60 s grace.
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/intentd-server"]

FROM runtime AS intentd-router
COPY --from=binaries --chmod=0755 /out/intentd-router /usr/local/bin/intentd-router
EXPOSE 5191
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/intentd-router"]

FROM runtime AS intentd-accounts
COPY --from=binaries --chmod=0755 /out/intentd-accounts /usr/local/bin/intentd-accounts
EXPOSE 8080
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/intentd-accounts"]

# intentd-repos spawns git (clone, fetch, push, upload-pack, receive-pack), so
# it uses Debian 13 slim (matching distroless/cc-debian13's glibc 2.41) with
# git and ca-certificates installed, running as the same non-root uid 65532.
FROM docker.io/library/debian:trixie-slim AS intentd-repos
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd -g 65532 nonroot \
 && useradd -u 65532 -g 65532 -d /home/nonroot -s /usr/sbin/nologin nonroot \
 && mkdir -p /home/nonroot /var/cache/intentd-repos \
 && chown 65532:65532 /home/nonroot /var/cache/intentd-repos
COPY --from=binaries --chmod=0755 /out/intentd-repos /usr/local/bin/intentd-repos
COPY --from=binaries --chmod=0755 /out/intent-repo-pre-receive /usr/local/bin/intent-repo-pre-receive
ENV HOME=/home/nonroot
USER 65532:65532
WORKDIR /home/nonroot
EXPOSE 8444 8081
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/intentd-repos"]
