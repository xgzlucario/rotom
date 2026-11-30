# A static (musl) binary on an empty image.
FROM rust:1-alpine AS builder
RUN apk add --no-cache musl-dev
# no debug info in the image
ENV CARGO_PROFILE_RELEASE_DEBUG=false CARGO_PROFILE_RELEASE_STRIP=true
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --release && cp target/release/rotom /rotom

FROM scratch
COPY --from=builder /rotom /rotom
# snapshots (dump.rdb) are written here
VOLUME /data
WORKDIR /data
EXPOSE 6379
ENTRYPOINT ["/rotom"]
