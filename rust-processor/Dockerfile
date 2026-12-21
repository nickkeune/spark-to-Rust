# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

COPY rust-processor/Cargo.toml rust-processor/Cargo.lock* ./rust-processor/
COPY rust-processor/src ./rust-processor/src
COPY movie_ratings_streaming/config/movie-ratings-avro-schema.avsc ./movie_ratings_streaming/config/movie-ratings-avro-schema.avsc

WORKDIR /build/rust-processor
RUN cargo build --release --bin movie-ratings-processor

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home --shell /usr/sbin/nologin appuser

COPY --from=builder /build/rust-processor/target/release/movie-ratings-processor /usr/local/bin/movie-ratings-processor
COPY --from=builder /build/movie_ratings_streaming/config/movie-ratings-avro-schema.avsc /etc/movie-ratings/movie-ratings-avro-schema.avsc

ENV TZ=UTC \
    AVRO_SCHEMA_PATH=/etc/movie-ratings/movie-ratings-avro-schema.avsc \
    HEALTH_BIND_ADDR=0.0.0.0:8080

USER 10001:10001
EXPOSE 8080

# Exec form ensures SIGTERM is delivered directly to the Rust processor for graceful drain and offset commit.
ENTRYPOINT ["/usr/local/bin/movie-ratings-processor"]
