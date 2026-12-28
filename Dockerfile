# A static musl binary on a distroless base: no shell, no package manager, no libc.
#
# The binary is built beforehand, so the image ships the same bytes as the
# released tarballs. `just image` builds both.

FROM gcr.io/distroless/static-debian12:nonroot

# `amd64` or `arm64`, set by buildx.
ARG TARGETARCH
COPY dist/bergman-${TARGETARCH} /usr/local/bin/bergman

# Configuration is mounted; everything else lives in object storage.
USER nonroot:nonroot

# Where a mounted ConfigMap is expected.
ENV BERGMAN_CONFIG=/etc/bergman/bergman.toml

# Metrics and the events endpoint, when the daemon is asked to serve them.
EXPOSE 9090

ENTRYPOINT ["/usr/local/bin/bergman"]

# One cycle and exit, for a CronJob. Override with
# `["daemon", "--listen", "0.0.0.0:9090"]`.
CMD ["run"]

LABEL org.opencontainers.image.title="bergman" \
      org.opencontainers.image.description="A Rust-native maintenance engine for Apache Iceberg" \
      org.opencontainers.image.source="https://github.com/hupe1980/bergman" \
      org.opencontainers.image.licenses="Apache-2.0 OR MIT"
