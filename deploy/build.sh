#!/bin/sh
# Build from the locked Rust sources. Only the output directory is writable.
set -eu
cd "$(dirname "$0")/.."
mkdir -p target/linux
docker run --rm --user "$(id -u):$(id -g)" \
    --env CARGO_HOME=/tmp/cargo --env CARGO_TARGET_DIR=/tmp/build \
    -v "$PWD/Cargo.toml:/src/Cargo.toml:ro" -v "$PWD/Cargo.lock:/src/Cargo.lock:ro" \
    -v "$PWD/crates:/src/crates:ro" -v "$PWD/target/linux:/out" \
    -w /src "${BUILDER_IMAGE:-rust:1.99-bookworm}" \
    sh -ec 'cargo build --locked --release --workspace && cp /tmp/build/release/hive /tmp/build/release/hive-service /out/'
docker build --build-arg "BASE_IMAGE=${BASE_IMAGE:-debian:bookworm-slim}" \
    -f deploy/Dockerfile -t "${HIVE_IMAGE:-hive-rust:local}" target/linux
