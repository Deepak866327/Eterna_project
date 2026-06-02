FROM rust:1.88-slim-bookworm AS builder
WORKDIR /workspace
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY . .
RUN cargo build --release -p api-gateway

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=builder /workspace/target/release/api-gateway /usr/local/bin/api-gateway
ENV RUST_LOG=api_gateway=info
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/api-gateway"]
