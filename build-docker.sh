#!/usr/bin/env bash
# Build the jfr-exporter Docker image: cross-compiled musl binary + alpine runtime.
#
# One-time setup (macOS): brew install zig && cargo install cargo-zigbuild
# One-time setup (Linux): sudo apt-get install -y musl-tools
# Both: rustup target add <target>
#
# Cross-compile for a different arch than the host:
#   DOCKER_RUST_TARGET=aarch64-unknown-linux-musl ./build-docker.sh
set -euo pipefail
cd "$(dirname "$0")"

OS="$(uname -s)"    # Linux | Darwin
ARCH="$(uname -m)"  # x86_64 | arm64 | aarch64

err()  { echo "ERROR: $*" >&2; exit 1; }

case "$ARCH" in
    x86_64|amd64)  DEFAULT_TARGET="x86_64-unknown-linux-musl" ;;
    arm64|aarch64) DEFAULT_TARGET="aarch64-unknown-linux-musl" ;;
    *)             DEFAULT_TARGET="x86_64-unknown-linux-musl" ;;
esac
DOCKER_RUST_TARGET="${DOCKER_RUST_TARGET:-$DEFAULT_TARGET}"

if ! rustup target list --installed 2>/dev/null | grep -q "^${DOCKER_RUST_TARGET}$"; then
    rustup target add "$DOCKER_RUST_TARGET"
fi

case "$OS" in
    Linux)
        command -v musl-gcc >/dev/null 2>&1 \
            || err "musl-gcc not found — install musl-tools"
        cargo build --release --locked --target "$DOCKER_RUST_TARGET"
        ;;
    Darwin)
        command -v cargo-zigbuild >/dev/null 2>&1 \
            || err "cargo-zigbuild not found — run: brew install zig && cargo install cargo-zigbuild"
        cargo zigbuild --release --locked --target "$DOCKER_RUST_TARGET"
        ;;
    *) err "unsupported OS: $OS" ;;
esac

# Stage the binary at the path the Dockerfile COPYs.
cp "target/${DOCKER_RUST_TARGET}/release/jfr-exporter" ./jfr-exporter

docker build -t jfr-exporter .
echo "Built image jfr-exporter from target/${DOCKER_RUST_TARGET}/release/jfr-exporter"
