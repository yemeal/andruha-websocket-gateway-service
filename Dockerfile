# syntax=docker/dockerfile:1
FROM rust:1.100.1-slim-bookworm AS builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake g++ make pkg-config libssl-dev zlib1g-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# Invalidate the app fingerprint when the reused target cache is newer than COPY.
RUN --mount=type=cache,id=andruha-ws-cargo,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=andruha-ws-target,target=/app/target,sharing=locked \
    touch src/lib.rs \
    && cargo build --release --locked \
    && install -D target/release/andruha-websocket-gateway /out/andruha-websocket-gateway

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 zlib1g \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/andruha-websocket-gateway /usr/local/bin/
ENV HOST=0.0.0.0 PORT=8004
USER 10001:10001
EXPOSE 8004
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
    CMD ["/usr/local/bin/andruha-websocket-gateway", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/andruha-websocket-gateway"]
