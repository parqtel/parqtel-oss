# syntax=docker/dockerfile:1
# ─────────────────────────────────────────────────────────────────────────────
# Parqtel — Multi-stage build with cargo-chef for optimal layer caching.
# Final image: scratch + only the glibc/libgcc libraries parqtel NEEDEDs
# (~15MB, no OS packages, no shell, no OpenSSL).
#
# Linkage note: parqtel-server links rustls, NOT OpenSSL. openssl-sys is only
# pulled by the standalone parqtel-mcp-* servers (not compiled into this binary),
# so the cc-debian12 base (glibc + libstdc++) is sufficient and libssl-dev is
# intentionally omitted from the builder.
#
# Healthcheck note: parqtel is an HTTP (axum) service with NO gRPC health
# service, so grpc_health_probe cannot be used. The `probe` stage compiles a
# tiny std-only Rust binary that does an HTTP GET on /health instead.
#
# Optimization goals:
#   • cargo-chef so only crates that changed recompile
#   • Cache mounts for cargo registry/git/target — never re-download deps
#   • Build context trimmed via .dockerignore (no data/, graphs, charts, ...)
#   • COPY --link for faster, cache-friendly layer population (BuildKit)
# ─────────────────────────────────────────────────────────────────────────────

ARG RUST_VERSION=1.95
ARG CHEF_VERSION=0.1.71

# ── Stage 1: Chef planner ────────────────────────────────────────────────────
FROM rust:${RUST_VERSION}-slim AS chef
ARG CHEF_VERSION
RUN cargo install cargo-chef --version ${CHEF_VERSION} --locked
WORKDIR /app

# ── Stage 2: Compute dependency recipe ───────────────────────────────────────
FROM chef AS planner
COPY --link . .
RUN cargo chef prepare --recipe-path recipe.json

# ── Stage 3: Build workspace dependencies + binary in one cached stage ──────
FROM chef AS builder
ARG CARGO_BUILD_JOBS=8
ARG DEBIAN_FRONTEND=noninteractive
# Resilience for flaky package mirrors / crates.io during CI builds.
ENV CARGO_NET_RETRY=10 \
    CARGO_NET_TIMEOUT=60

# protoc (prost-build), cmake+g++ (ring/zstd -sys crates), make (jemalloc-sys),
# pkg-config (-sys probes), libcurl4-openssl-dev (librdkafka OAuthbearer/OIDC
# compiles in <curl/curl.h>; not present in the base image).
RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config cmake make g++ protobuf-compiler libcurl4-openssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Build dependencies only (cached unless Cargo.toml/lock change).
# `--release` here is the thin-LTO profile from Cargo.toml (fast); the published
# tarballs use `--profile release-dist` (one codegen unit) instead.
# Cache mounts keep the cargo registry / git index / target between runs so
# incremental CI builds don't re-download or recompile from scratch.
COPY --link --from=planner /app/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/app/target,sharing=locked \
    cargo chef cook --release --recipe-path recipe.json -p parqtel-server

# Build the real binary; deps are already cooked, so only parqtel-server
# (and anything it touches) recompiles. [profile.release] sets
# strip = "symbols", so no separate strip step is needed.
COPY --link . .
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/app/target,sharing=locked \
    cargo build --release -j ${CARGO_BUILD_JOBS} -p parqtel-server \
    && cp target/release/parqtel /usr/local/bin/parqtel

# ── Stage 3b: Tiny dependency-free HTTP health probe ─────────────────────────
# distroless has no curl/wget, and parqtel is HTTP-only (no gRPC health), so a
# ~15-line std-only Rust binary compiled with rustc is the minimal correct
# probe. No new language, no crates, fully reproducible, runs on the glibc base.
FROM rust:${RUST_VERSION}-slim AS probe
RUN mkdir -p /src && cat > /src/healthcheck.rs <<'EOF'
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::exit;
fn main() {
    let port = std::env::var("HEALTH_PORT").unwrap_or_else(|_| "8080".into());
    let mut s = match TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap_or(8080))) {
        Ok(s) => s,
        Err(_) => exit(1),
    };
    let _ = s.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let mut buf = [0u8; 512];
    let n = s.read(&mut buf).unwrap_or(0);
    let resp = String::from_utf8_lossy(&buf[..n]);
    if resp.starts_with("HTTP/1.1 2") || resp.starts_with("HTTP/1.0 2") {
        exit(0);
    }
    exit(1);
}
EOF
RUN rustc -O /src/healthcheck.rs -o /usr/local/bin/healthcheck && strip /usr/local/bin/healthcheck

# ── Stage 4: Collect minimal glibc runtime (drops OpenSSL/libstdc++/gconv) ──
# Shared with stage 5 so both images collect the rootfs the same way.
# parqtel NEEDEDs only glibc + libgcc (verified via readelf). The distroless cc
# base also ships OpenSSL + libstdc++ we never use, and a later `RUN rm` can't
# shrink the image (base layers still ship them). So we build a scratch rootfs
# with exactly the shared libraries the binaries require.
FROM rust:${RUST_VERSION}-slim AS runtime-libs
# rustls/S3 needs a CA bundle at runtime; the slim base has the hashed certs
# directory but not necessarily ca-certificates.crt. Without it the object-store
# HTTP client fails at startup with "Generic HTTP client error: builder error".
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/bin/parqtel /usr/local/bin/parqtel
COPY --from=probe /usr/local/bin/healthcheck /usr/local/bin/healthcheck
COPY --link --chmod=755 docker/collect-runtime-libs.sh /usr/local/bin/collect-runtime-libs
RUN collect-runtime-libs /usr/local/bin/parqtel /usr/local/bin/healthcheck


# ── Stage 5: Release image from prebuilt binaries ───────────────────────────
# release.yml builds release-dist binaries natively, one runner per architecture
# (`--profile release-dist`), then passes them here as the `dist` build
# context. Reusing them removes a second full compile from the release path:
# under buildx, linux/arm64 compiles through QEMU, which turned `docker-publish`
# into a multi-hour job (the v0.4.0 run passed 2.5 h without finishing) while
# the native arm64 binary job took 8 min. Build this target with:
#
#   docker buildx build --target runtime-prebuilt \
#     --build-context dist=./dist --platform linux/arm64 .
#
# ubuntu:24.04, not bookworm: the binaries are linked on ubuntu-24.04 runners
# (glibc 2.39) and the collected libraries must come from a base that is at
# least as new, or the image dies at startup with a versioned symbol error.
FROM ubuntu:24.04 AS prebuilt-libs
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=dist parqtel /usr/local/bin/parqtel
COPY --from=probe /usr/local/bin/healthcheck /usr/local/bin/healthcheck
COPY --link --chmod=755 docker/collect-runtime-libs.sh /usr/local/bin/collect-runtime-libs
RUN collect-runtime-libs /usr/local/bin/parqtel /usr/local/bin/healthcheck

# ── Stage 6: Final scratch image for the release build ──────────────────────
# Same layout and metadata as stage 5; only the source of the binary differs.
# Keep the two final stages in step (labels, ENV, HEALTHCHECK, EXPOSE, USER).
FROM scratch AS runtime-prebuilt

LABEL org.opencontainers.image.source="https://github.com/parqtel/parqtel-oss"
LABEL org.opencontainers.image.description="Ultra-lightweight SRE observability engine"
LABEL org.opencontainers.image.licenses="Apache-2.0"

COPY --from=prebuilt-libs /out/ /
COPY --from=dist parqtel /usr/local/bin/parqtel
COPY --from=probe /usr/local/bin/healthcheck /usr/local/bin/healthcheck

# Bound glibc malloc arenas: tokio worker threads + the blocking scan pool
# each get their own 64MB arena by default (8×ncores, up to 32 on a 4-CPU
# node), and transient Parquet scan/flush allocations fragment them — RSS
# climbs and never returns (observed OOMKilled at 4Gi after ~8h). 2 arenas
# keep contention acceptable while capping retained-but-unused heap.
ENV MALLOC_ARENA_MAX=2

HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/healthcheck"]

EXPOSE 8080
EXPOSE 4317

USER 65532:65532
ENTRYPOINT ["parqtel"]
CMD ["serve"]

# ── Parqtel MCP server image from the prebuilt release binary ───────────────
# release.yml: `--target mcp-prebuilt` with `parqtel-mcp-parqtel` in the `dist`
# context. Same base and layout rules as `runtime-prebuilt`.
FROM ubuntu:24.04 AS mcp-libs
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=dist --chmod=755 parqtel-mcp-parqtel /usr/local/bin/parqtel-mcp-parqtel
COPY --from=probe /usr/local/bin/healthcheck /usr/local/bin/healthcheck
COPY --link --chmod=755 docker/collect-runtime-libs.sh /usr/local/bin/collect-runtime-libs
RUN collect-runtime-libs /usr/local/bin/parqtel-mcp-parqtel /usr/local/bin/healthcheck

FROM scratch AS mcp-prebuilt

LABEL org.opencontainers.image.source="https://github.com/parqtel/parqtel-oss"
LABEL org.opencontainers.image.description="MCP server for querying Parqtel"
LABEL org.opencontainers.image.licenses="Apache-2.0"

COPY --from=mcp-libs /out/ /
COPY --from=dist --chmod=755 parqtel-mcp-parqtel /usr/local/bin/parqtel-mcp-parqtel
COPY --from=probe /usr/local/bin/healthcheck /usr/local/bin/healthcheck

ENV MCP_HOST=0.0.0.0 \
    MCP_PORT=3000 \
    HEALTH_PORT=3000 \
    PARQTEL_API_URL=http://127.0.0.1:8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/healthcheck"]

EXPOSE 3000

USER 65532:65532
ENTRYPOINT ["parqtel-mcp-parqtel"]

# ── Stage 7: Final scratch image (default target, built from source) ────────
# No OS packages, no shell, no OpenSSL — just the binary + its glibc deps.
FROM scratch AS runtime

LABEL org.opencontainers.image.source="https://github.com/parqtel/parqtel-oss"
LABEL org.opencontainers.image.description="Ultra-lightweight SRE observability engine"
LABEL org.opencontainers.image.licenses="Apache-2.0"

COPY --from=runtime-libs /out/ /
COPY --from=builder /usr/local/bin/parqtel /usr/local/bin/parqtel
COPY --from=probe /usr/local/bin/healthcheck /usr/local/bin/healthcheck

# Bound glibc malloc arenas: tokio worker threads + the blocking scan pool
# each get their own 64MB arena by default (8×ncores, up to 32 on a 4-CPU
# node), and transient Parquet scan/flush allocations fragment them — RSS
# climbs and never returns (observed OOMKilled at 4Gi after ~8h). 2 arenas
# keep contention acceptable while capping retained-but-unused heap.
ENV MALLOC_ARENA_MAX=2

HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/healthcheck"]

# HTTP API + embedded UI
EXPOSE 8080
# OTLP gRPC (OTel SDK default)
EXPOSE 4317
# NOTE: do not declare VOLUME ["/data"] — it makes Docker mount a root-owned
# anonymous volume that the nonroot (65532) process cannot write. The image's
# own /data (owned 65532) is used instead; orchestrators mount a PVC/emptyDir
# here which overrides it with appropriate ownership.

USER 65532:65532
ENTRYPOINT ["parqtel"]
CMD ["serve"]
