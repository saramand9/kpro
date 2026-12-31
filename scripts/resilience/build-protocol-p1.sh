#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"
OUTPUT_DIR="${1:-${REPO_ROOT}/tmp/protocol-p1-bin}"

if ! command -v go >/dev/null 2>&1; then
    echo "go is required" >&2
    exit 2
fi

mkdir -p "${OUTPUT_DIR}"
OUTPUT_DIR="$(cd -- "${OUTPUT_DIR}" && pwd)"

build() {
    local output="$1"
    local package="$2"
    echo "building ${output} from ${package}"
    (
        cd "${REPO_ROOT}"
        CGO_ENABLED="${CGO_ENABLED:-0}" go build -trimpath \
            -o "${OUTPUT_DIR}/${output}" "${package}"
    )
}

build tcp-server ./examples/tcp/server
build udp-server ./examples/udp/server
build kcp-server ./examples/kcp/server
build quic-server ./examples/quic/server
build websocket-server ./benchmark/cmd/websocket-echo-server
build sse-server ./benchmark/cmd/sse-push-server
build http-server ./benchmark/cmd/http-accuracy-server
build grpc-server ./examples/grpc/server
build grpc-stream ./benchmark/cmd/grpc-stream-accuracy

build tcp-loadgen ./benchmark/cmd/tcp-loadgen
build message-loadgen ./benchmark/cmd/message-loadgen
build websocket-loadgen ./benchmark/cmd/websocket-loadgen
build sse-loadgen ./benchmark/cmd/sse-loadgen
build http-loadgen ./benchmark/cmd/http-loadgen
build grpc-loadgen ./benchmark/cmd/grpc-loadgen

if command -v sha256sum >/dev/null 2>&1; then
    (
        cd "${OUTPUT_DIR}"
        sha256sum tcp-server udp-server kcp-server quic-server \
            websocket-server sse-server http-server grpc-server grpc-stream \
            tcp-loadgen message-loadgen websocket-loadgen sse-loadgen \
            http-loadgen grpc-loadgen > SHA256SUMS
    )
    cat "${OUTPUT_DIR}/SHA256SUMS"
fi

printf 'binary_dir=%s\n' "${OUTPUT_DIR}"
