ARG BUILD_FROM=ghcr.io/home-assistant/base:3.24

# Stage 1: Build the Rust binary on the exact same base/musl ABI
FROM ${BUILD_FROM} AS builder

RUN apk add --no-cache \
        build-base \
        cargo \
        rust

WORKDIR /usr/src/app

COPY Cargo.toml Cargo.lock* ./
COPY src ./src

RUN cargo build --release --locked 2>/dev/null || cargo build --release

# Stage 2: Minimal Home Assistant runtime image
FROM ${BUILD_FROM}

RUN apk add --no-cache ca-certificates

COPY --from=builder /usr/src/app/target/release/govee_openapi_bridge /usr/local/bin/govee_openapi_bridge
COPY run.sh /run.sh

RUN chmod a+x /run.sh /usr/local/bin/govee_openapi_bridge

CMD [ "/run.sh" ]
