#!/usr/bin/env bash
# Cross-compile jfr-exporter for linux/arm64 (Alpine musl).
# Run this before `docker build` or use ./build-docker.sh which stages the binary for you.
#
# One-time setup:
#   brew install zig
#   cargo install cargo-zigbuild
#   rustup target add aarch64-unknown-linux-musl
set -euo pipefail
cd "$(dirname "$0")"
cargo zigbuild --target aarch64-unknown-linux-musl --release --locked
