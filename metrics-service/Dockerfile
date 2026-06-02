FROM rust:1.88-slim-bookworm AS builder
WORKDIR /workspace
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY . .
RUN cargo build --release -p metrics-service

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=builder /workspace/target/release/metrics-service /usr/local/bin/metrics-service
ENV RUST_LOG=metrics_service=info
EXPOSE 8084
ENTRYPOINT ["/usr/local/bin/metrics-service"]
