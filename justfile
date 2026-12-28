# Bergman — a Rust-native maintenance engine for Apache Iceberg
# https://github.com/hupe1980/bergman
#
# Run `just --list` to see all available recipes.

default:
    @just --list

# ============================================================================
# Development
# ============================================================================

# Build in debug mode
build:
    cargo build --all-features

# Build the release binary
build-release:
    cargo build --release --all-features

# Run the CLI
run *ARGS:
    cargo run --all-features -- {{ARGS}}

# Inspect the tables in the example configuration
inspect:
    cargo run --all-features -- --config bergman.example.toml inspect

clean:
    cargo clean

# ============================================================================
# Testing
# ============================================================================

test:
    cargo test --all-features

test-verbose:
    cargo test --all-features -- --nocapture

test-unit:
    cargo test --lib --all-features

test-integration:
    cargo test --test '*' --all-features

test-doc:
    cargo test --doc --all-features

# Coverage report (requires cargo-llvm-cov)
coverage:
    cargo llvm-cov --all-features --html

# ============================================================================
# Quality gates
# ============================================================================

# Lint, feature matrix, tests, docs and site; CI also runs `deny` and `msrv`
ci: lint check-all test docs site

lint:
    cargo fmt --all -- --check
    cargo clippy --all-features --all-targets -- -D warnings

fmt:
    cargo fmt --all

# Code left dead when a feature is off warns only in that build.

# Build every feature alone, and all and none of them; warnings are errors
check-all:
    RUSTFLAGS="-D warnings" cargo check --no-default-features
    RUSTFLAGS="-D warnings" cargo check --all-features
    @for feature in cli catalog-rest compaction storage-s3 storage-gcs storage-azure metrics; do \
        echo "--- checking feature: $feature (alone) ---"; \
        RUSTFLAGS="-D warnings" cargo check --no-default-features --features "$feature" || exit 1; \
    done

# API documentation, with broken links as errors
docs:
    RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps

docs-open:
    cargo doc --all-features --no-deps --open

# Internal links of the documentation site (requires zola)
site:
    zola --root site check --skip-external-links

# Advisories, licences, bans, sources (requires cargo-deny)
deny:
    cargo deny check

# PyIceberg writes tables, Bergman maintains them, PyIceberg reads them back (requires uv)
cross-engine:
    #!/usr/bin/env bash
    set -euo pipefail
    dir=$(mktemp -d)
    trap 'rm -rf "$dir"' EXIT
    py() { uv run --isolated --no-project --python 3.12 \
        --with 'pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]==0.12.0' \
        python -I tests/cross_engine/pyiceberg_roundtrip.py "$@"; }
    py write "$dir"
    BERGMAN_CROSS_ENGINE_DIR="$dir" cargo test --all-features --test cross_engine -- --ignored
    py verify "$dir"

# Build on the declared MSRV
msrv:
    @msrv=$(grep '^rust-version' Cargo.toml | cut -d'"' -f2); \
    echo "checking MSRV $msrv"; \
    rustup toolchain install "$msrv" --profile minimal 2>/dev/null || true; \
    cargo "+$msrv" check --all-features

# Build the container image as the release does; works on macOS too
image tag="bergman:dev":
    mkdir -p dist
    docker run --rm -v "$PWD":/src:ro -v "$PWD/dist":/out -w /src \
        -e CARGO_TARGET_DIR=/tmp/target rust:1.95-alpine sh -c '\
            apk add --no-cache musl-dev >/dev/null && \
            cargo build --release --locked --all-features && \
            cp /tmp/target/release/bergman \
               /out/bergman-$(uname -m | sed "s/x86_64/amd64/;s/aarch64/arm64/")'
    docker build -t {{tag}} .

# ============================================================================
# Release
# ============================================================================

# Everything that must pass before publishing
pre-release: ci deny msrv
    cargo publish --dry-run --all-features

audit:
    cargo audit
