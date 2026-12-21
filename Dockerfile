# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY examples examples
COPY tests tests
RUN cargo build --release --locked --bin opensharing

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home opensharing
WORKDIR /app
COPY --from=builder /src/target/release/opensharing /usr/local/bin/opensharing
COPY --from=builder /src/examples /app/examples
RUN chown -R opensharing:opensharing /app
USER opensharing
EXPOSE 8088
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 CMD curl -fsS http://127.0.0.1:8088/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/opensharing"]
CMD ["serve", "--config", "/app/examples/shares.toml", "--bind", "0.0.0.0:8088"]
