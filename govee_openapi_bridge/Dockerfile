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

ARG BUILD_VERSION="1.0.1"
ARG BUILD_ARCH="amd64"

RUN apk add --no-cache ca-certificates

COPY --from=builder /usr/src/app/target/release/govee_openapi_bridge /usr/local/bin/govee_openapi_bridge
COPY run.sh /run.sh

RUN chmod a+x /run.sh /usr/local/bin/govee_openapi_bridge

LABEL \
    io.hass.version="${BUILD_VERSION}" \
    io.hass.arch="${BUILD_ARCH}" \
    io.hass.type="app" \
    org.opencontainers.image.source="https://github.com/rizroh/ha-govee-openapi-bridge"

CMD [ "/run.sh" ]
