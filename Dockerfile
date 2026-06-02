# Single builder stage compiles ALL services once.
# Shared dependencies (axum, tokio, reqwest, etc.) are compiled exactly once
# instead of 5 times in parallel — cuts peak memory by ~80%.
FROM rust:1.88-slim-bookworm AS builder
WORKDIR /workspace
RUN apt-get update \
    && apt-get install -y pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*

COPY . .

# CARGO_BUILD_JOBS=2 limits simultaneous crate compilations.
# Tune this number to match available RAM:
#   2 GB RAM → jobs=1
#   4 GB RAM → jobs=2
#   8 GB RAM → jobs=4
RUN CARGO_BUILD_JOBS=2 cargo build --release

# ── Shared runtime base ───────────────────────────────────────────────────────
FROM debian:bookworm-slim AS runtime-base
RUN apt-get update \
    && apt-get install -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

# ── api-gateway ───────────────────────────────────────────────────────────────
FROM runtime-base AS api-gateway
COPY --from=builder /workspace/target/release/api-gateway /usr/local/bin/api-gateway
ENV RUST_LOG=api_gateway=info
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/api-gateway"]

# ── player-service ────────────────────────────────────────────────────────────
FROM runtime-base AS player-service
COPY --from=builder /workspace/target/release/player-service /usr/local/bin/player-service
ENV RUST_LOG=player_service=info
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/player-service"]

# ── matchmaking-service ───────────────────────────────────────────────────────
FROM runtime-base AS matchmaking-service
COPY --from=builder /workspace/target/release/matchmaking-service /usr/local/bin/matchmaking-service
ENV RUST_LOG=matchmaking_service=info
EXPOSE 8082
ENTRYPOINT ["/usr/local/bin/matchmaking-service"]

# ── metrics-service ───────────────────────────────────────────────────────────
FROM runtime-base AS metrics-service
COPY --from=builder /workspace/target/release/metrics-service /usr/local/bin/metrics-service
ENV RUST_LOG=metrics_service=info
EXPOSE 8084
ENTRYPOINT ["/usr/local/bin/metrics-service"]

# ── simulator-service ─────────────────────────────────────────────────────────
FROM runtime-base AS simulator-service
COPY --from=builder /workspace/target/release/simulator-service /usr/local/bin/simulator-service
ENV RUST_LOG=simulator_service=info
EXPOSE 8085
ENTRYPOINT ["/usr/local/bin/simulator-service"]
