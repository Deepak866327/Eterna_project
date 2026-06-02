FROM rust:1.88-slim-bookworm AS builder
WORKDIR /workspace
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY . .
RUN cargo build --release -p matchmaking-service

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=builder /workspace/target/release/matchmaking-service /usr/local/bin/matchmaking-service
ENV RUST_LOG=matchmaking_service=info
EXPOSE 8082
ENTRYPOINT ["/usr/local/bin/matchmaking-service"]
