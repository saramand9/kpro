#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"
OUTPUT_DIR="${1:-${REPO_ROOT}/tmp/tcp-p0-bin}"

if ! command -v go >/dev/null 2>&1; then
    echo "go is required" >&2
    exit 2
fi

mkdir -p "${OUTPUT_DIR}"
OUTPUT_DIR="$(cd -- "${OUTPUT_DIR}" && pwd)"

echo "building TCP P0 server and load generator in ${OUTPUT_DIR}"
(
    cd "${REPO_ROOT}"
    CGO_ENABLED="${CGO_ENABLED:-0}" go build -trimpath \
        -o "${OUTPUT_DIR}/tcp-example-server" ./examples/tcp/server
    CGO_ENABLED="${CGO_ENABLED:-0}" go build -trimpath \
        -o "${OUTPUT_DIR}/tcp-loadgen" ./benchmark/cmd/tcp-loadgen
)

if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "${OUTPUT_DIR}/tcp-example-server" "${OUTPUT_DIR}/tcp-loadgen" \
        > "${OUTPUT_DIR}/SHA256SUMS"
    cat "${OUTPUT_DIR}/SHA256SUMS"
fi

printf 'server=%s\nclient=%s\n' \
    "${OUTPUT_DIR}/tcp-example-server" "${OUTPUT_DIR}/tcp-loadgen"
