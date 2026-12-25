# =============================================================================
# wyzesense2mqtt-rs Multi-Stage Docker Build
# =============================================================================
# Build:  docker build -t wyzesense2mqtt-rs .
# Run:    docker run --device /dev/hidraw0 -v ./config:/app/config wyzesense2mqtt-rs
#
# PUID/PGID: Set these environment variables to run as a specific user/group.
#   docker run -e PUID=1000 -e PGID=1000 ...
# =============================================================================

# --- Stage 1: Build ---
FROM --platform=$BUILDPLATFORM rust:alpine AS builder

# Install cross-compilation tools
RUN apk add --no-cache clang lld
COPY --from=tonistiigi/xx / /

# Define the target architecture (e.g., linux/arm64)
ARG TARGETPLATFORM

# Install target-specific C libraries
RUN xx-apk add --no-cache musl-dev gcc

WORKDIR /build

# Cache dependency build
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && \
    echo 'fn main() {}' > src/main.rs && \
    echo 'pub fn lib() {}' > src/lib.rs && \
    xx-cargo build --release --bin wyzesense2mqtt-rs && \
    rm -rf src

# Copy actual source and build
ARG W2M_GIT_SHA=""
ARG W2M_IS_RELEASE=""
ARG W2M_BUILD_TIME=""
COPY build.rs ./
COPY src/ src/
RUN touch src/main.rs src/lib.rs && \
    W2M_GIT_SHA="${W2M_GIT_SHA}" \
    W2M_IS_RELEASE="${W2M_IS_RELEASE}" \
    W2M_BUILD_TIME="${W2M_BUILD_TIME}" \
    xx-cargo build --release --bin wyzesense2mqtt-rs && \
    cp target/$(xx-cargo --print-target-triple)/release/wyzesense2mqtt-rs /build/wyzesense2mqtt-rs


# --- Stage 2: Runtime ---
FROM alpine:3.19

# Install runtime dependencies:
#   curl    - for health check
#   su-exec - for clean privilege drop (PUID/PGID support)
#   shadow  - for user/group modification tools (usermod, etc)
#   bash    - for the entrypoint script
RUN apk add --no-cache ca-certificates curl su-exec shadow bash && \
    # Create default user (will be remapped by entrypoint via PUID/PGID)
    groupadd -g 1000 wyzesense && \
    groupadd plugdev && \
    useradd -u 1000 -g wyzesense -G plugdev -d /app -s /sbin/nologin wyzesense && \
    mkdir -p /app/config /app/logs /app/state && \
    chown -R wyzesense:wyzesense /app

WORKDIR /app

# Copy binary from builder
COPY --from=builder /build/wyzesense2mqtt-rs /app/wyzesense2mqtt-rs

# Copy entrypoint and config template
COPY release/entrypoint.sh /app/entrypoint.sh
COPY release/config.yaml.template /app/config/config.yaml.template
RUN chmod +x /app/entrypoint.sh

# The config file, logs, and state are expected to be mounted as volumes
VOLUME ["/app/config", "/app/logs", "/app/state"]

# Web dashboard port. Override at runtime (-e WEB_PORT=...) if you also set a
# custom web.port in config.yaml — the app reads this same WEB_PORT env var,
# so it stays the single source of truth for both the app and the healthcheck.
ENV WEB_PORT=8080
EXPOSE ${WEB_PORT}

# Health check via web API
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -sf http://localhost:${WEB_PORT}/api/dongle || exit 1

# Run as root initially — entrypoint remaps to PUID/PGID and drops privileges
ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["--config", "/app/config/config.yaml"]
