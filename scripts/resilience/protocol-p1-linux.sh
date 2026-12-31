#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
    printf '%s\n' \
        'Usage: sudo env KPRO_P1_BIN_DIR=... bash scripts/resilience/protocol-p1-linux.sh' \
        '' \
        'Linux-only, single-host, cross-protocol P1 impaired-network matrix.' \
        '' \
        'Required:' \
        '  KPRO_P1_BIN_DIR                    directory produced by build-protocol-p1.sh' \
        '' \
        'Selection and workload:' \
        '  KPRO_P1_PROTOCOLS                  default all supported P1 protocols' \
        '  KPRO_P1_PROFILES                   default latency,fault' \
        '  KPRO_P1_PAYLOADS                   default "64 4096" for reliable protocols' \
        '  KPRO_P1_UDP_PAYLOADS               default "64 1024"' \
        '  KPRO_P1_CLIENTS                    default 16' \
        '  KPRO_P1_DURATION_SECONDS           default 8' \
        '  KPRO_P1_OUTPUT_DIR                 absent or empty evidence directory' \
        '  KPRO_P1_RUN_AS_USER                invoking sudo user, otherwise root' \
        '' \
        'Recovery gates:' \
        '  KPRO_P1_RECOVERY_MIN_RATIO         default 0.70' \
        '  KPRO_P1_RECOVERY_MAX_P99_RATIO     default 3.0' \
        '' \
        'Latency profile:' \
        '  KPRO_P1_LATENCY_DELAY_MS           default 12' \
        '  KPRO_P1_LATENCY_JITTER_MS          default 4' \
        '  KPRO_P1_LATENCY_CORRELATION_PCT    default 25' \
        '' \
        'Fault profile:' \
        '  KPRO_P1_FAULT_DELAY_MS             default 8' \
        '  KPRO_P1_FAULT_JITTER_MS            default 3' \
        '  KPRO_P1_FAULT_CORRELATION_PCT      default 25 (delay/duplicate/reorder)' \
        '  KPRO_P1_FAULT_LOSS_PCT             default 0.2' \
        '  KPRO_P1_FAULT_DUPLICATE_PCT        default 0.1 (not applied to UDP)' \
        '  KPRO_P1_FAULT_REORDER_PCT          default 0.5 (not applied to UDP)' \
        '  KPRO_P1_RATE_MBIT                  default 20'
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    usage
    exit 0
fi
if [[ "$#" -ne 0 ]]; then
    usage >&2
    exit 2
fi

readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
readonly REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"
readonly BIN_DIR_INPUT="${KPRO_P1_BIN_DIR:-}"
readonly PROTOCOLS="${KPRO_P1_PROTOCOLS:-tcp,udp,kcp,quic,websocket,sse,h2,h3,grpc-unary,grpc-bidi,grpc-client,grpc-server}"
readonly PROFILES="${KPRO_P1_PROFILES:-latency,fault}"
readonly PAYLOADS="${KPRO_P1_PAYLOADS:-64 4096}"
readonly UDP_PAYLOADS="${KPRO_P1_UDP_PAYLOADS:-64 1024}"
readonly CLIENTS="${KPRO_P1_CLIENTS:-16}"
readonly DURATION_SECONDS="${KPRO_P1_DURATION_SECONDS:-8}"
readonly INFLIGHT="${KPRO_P1_INFLIGHT:-16}"
readonly COALESCE="${KPRO_P1_COALESCE:-4}"
readonly RUN_AS_USER="${KPRO_P1_RUN_AS_USER:-${SUDO_USER:-root}}"
readonly RECOVERY_MIN_RATIO="${KPRO_P1_RECOVERY_MIN_RATIO:-0.70}"
readonly RECOVERY_MAX_P99_RATIO="${KPRO_P1_RECOVERY_MAX_P99_RATIO:-3.0}"
readonly RECOVERY_SETTLE_SECONDS="${KPRO_P1_RECOVERY_SETTLE_SECONDS:-1}"
readonly LATENCY_DELAY_MS="${KPRO_P1_LATENCY_DELAY_MS:-12}"
readonly LATENCY_JITTER_MS="${KPRO_P1_LATENCY_JITTER_MS:-4}"
readonly LATENCY_CORRELATION_PCT="${KPRO_P1_LATENCY_CORRELATION_PCT:-25}"
readonly FAULT_DELAY_MS="${KPRO_P1_FAULT_DELAY_MS:-8}"
readonly FAULT_JITTER_MS="${KPRO_P1_FAULT_JITTER_MS:-3}"
readonly FAULT_CORRELATION_PCT="${KPRO_P1_FAULT_CORRELATION_PCT:-25}"
readonly FAULT_LOSS_PCT="${KPRO_P1_FAULT_LOSS_PCT:-0.2}"
readonly FAULT_DUPLICATE_PCT="${KPRO_P1_FAULT_DUPLICATE_PCT:-0.1}"
readonly FAULT_REORDER_PCT="${KPRO_P1_FAULT_REORDER_PCT:-0.5}"
readonly RATE_MBIT="${KPRO_P1_RATE_MBIT:-20}"
readonly SUBNET_PREFIX="${KPRO_P1_SUBNET_PREFIX:-10.251.21}"
readonly RUN_SUFFIX="$$"
readonly SERVER_NS="kpro_p1s_${RUN_SUFFIX}"
readonly CLIENT_NS="kpro_p1c_${RUN_SUFFIX}"
readonly SERVER_LINK="kp1s${RUN_SUFFIX}"
readonly CLIENT_LINK="kp1c${RUN_SUFFIX}"
readonly SERVER_IP="${SUBNET_PREFIX}.1"
readonly CLIENT_IP="${SUBNET_PREFIX}.2"

BIN_DIR=""
OUTPUT_DIR=""
LOG_DIR=""
SERVER_JOB_PID=""
ACTIVE_SERVER_BIN=""
TEST_FAILURES=0

timestamp() {
    date --iso-8601=seconds
}

note() {
    printf '[%s] %s\n' "$(timestamp)" "$*" | tee -a "${OUTPUT_DIR}/run.log"
}

record_failure() {
    TEST_FAILURES=$((TEST_FAILURES + 1))
    printf '[%s] FAIL: %s\n' "$(timestamp)" "$*" | tee -a "${OUTPUT_DIR}/run.log" >&2
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || {
        echo "required command not found: $1" >&2
        exit 2
    }
}

require_positive_integer() {
    local name="$1"
    local value="$2"
    if [[ ! "${value}" =~ ^[1-9][0-9]*$ ]]; then
        echo "${name} must be a positive integer, got ${value}" >&2
        exit 2
    fi
}

require_nonnegative_number() {
    local name="$1"
    local value="$2"
    if ! awk -v candidate="${value}" 'BEGIN { exit !(candidate ~ /^[0-9]+([.][0-9]+)?$/ && candidate >= 0) }'; then
        echo "${name} must be a non-negative number, got ${value}" >&2
        exit 2
    fi
}

require_positive_number() {
    local name="$1"
    local value="$2"
    require_nonnegative_number "${name}" "${value}"
    if ! awk -v candidate="${value}" 'BEGIN { exit !(candidate > 0) }'; then
        echo "${name} must be greater than zero, got ${value}" >&2
        exit 2
    fi
}

require_percentage() {
    local name="$1"
    local value="$2"
    require_nonnegative_number "${name}" "${value}"
    if ! awk -v candidate="${value}" 'BEGIN { exit !(candidate <= 100) }'; then
        echo "${name} must not exceed 100, got ${value}" >&2
        exit 2
    fi
}

namespace_exists() {
    ip netns list | grep -q "^$1\\b"
}

server_namespace_pids() {
    ip netns pids "${SERVER_NS}" 2>/dev/null || true
}

server_process_pid() {
    local pid
    local executable
    for pid in $(server_namespace_pids); do
        executable="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
        if [[ "${executable}" == "${ACTIVE_SERVER_BIN}" ]]; then
            printf '%s\n' "${pid}"
            return 0
        fi
    done
    return 1
}

stop_server() {
    local pid
    local attempt
    if namespace_exists "${SERVER_NS}"; then
        for pid in $(server_namespace_pids); do
            kill -TERM "${pid}" 2>/dev/null || true
        done
        for attempt in $(seq 1 100); do
            [[ -z "$(server_namespace_pids)" ]] && break
            sleep 0.05
        done
        for pid in $(server_namespace_pids); do
            kill -KILL "${pid}" 2>/dev/null || true
        done
    fi
    if [[ -n "${SERVER_JOB_PID}" ]]; then
        wait "${SERVER_JOB_PID}" 2>/dev/null || true
    fi
    SERVER_JOB_PID=""
    ACTIVE_SERVER_BIN=""
}

clear_profile() {
    if namespace_exists "${SERVER_NS}"; then
        ip netns exec "${SERVER_NS}" tc qdisc del dev "${SERVER_LINK}" root 2>/dev/null || true
    fi
    if namespace_exists "${CLIENT_NS}"; then
        ip netns exec "${CLIENT_NS}" tc qdisc del dev "${CLIENT_LINK}" root 2>/dev/null || true
    fi
}

cleanup() {
    local exit_code=$?
    local namespace
    local pid
    trap - EXIT INT TERM
    set +e
    stop_server
    clear_profile
    for namespace in "${CLIENT_NS}" "${SERVER_NS}"; do
        if namespace_exists "${namespace}"; then
            for pid in $(ip netns pids "${namespace}" 2>/dev/null); do
                kill -KILL "${pid}" 2>/dev/null || true
            done
            ip netns delete "${namespace}"
        fi
    done
    tc qdisc show dev lo > "${OUTPUT_DIR}/host-lo-after.txt" 2>&1
    ip netns list > "${OUTPUT_DIR}/netns-after.txt" 2>&1
    if [[ "${TEST_FAILURES}" -gt 0 ]]; then
        printf 'RESULT=FAIL\nFAILURES=%s\n' "${TEST_FAILURES}" > "${OUTPUT_DIR}/status"
        exit 1
    fi
    if [[ "${exit_code}" -ne 0 ]]; then
        printf 'RESULT=ERROR\nEXIT_CODE=%s\n' "${exit_code}" > "${OUTPUT_DIR}/status"
        exit "${exit_code}"
    fi
    printf 'RESULT=PASS\nFAILURES=0\n' > "${OUTPUT_DIR}/status"
}

server_binary() {
    case "$1" in
        tcp) printf '%s\n' "${BIN_DIR}/tcp-server" ;;
        udp) printf '%s\n' "${BIN_DIR}/udp-server" ;;
        kcp) printf '%s\n' "${BIN_DIR}/kcp-server" ;;
        quic) printf '%s\n' "${BIN_DIR}/quic-server" ;;
        websocket) printf '%s\n' "${BIN_DIR}/websocket-server" ;;
        sse) printf '%s\n' "${BIN_DIR}/sse-server" ;;
        h2|h3) printf '%s\n' "${BIN_DIR}/http-server" ;;
        grpc-unary) printf '%s\n' "${BIN_DIR}/grpc-server" ;;
        grpc-bidi|grpc-client|grpc-server) printf '%s\n' "${BIN_DIR}/grpc-stream" ;;
    esac
}

client_binary() {
    case "$1" in
        tcp) printf '%s\n' "${BIN_DIR}/tcp-loadgen" ;;
        udp|kcp|quic) printf '%s\n' "${BIN_DIR}/message-loadgen" ;;
        websocket) printf '%s\n' "${BIN_DIR}/websocket-loadgen" ;;
        sse) printf '%s\n' "${BIN_DIR}/sse-loadgen" ;;
        h2|h3) printf '%s\n' "${BIN_DIR}/http-loadgen" ;;
        grpc-unary) printf '%s\n' "${BIN_DIR}/grpc-loadgen" ;;
        grpc-bidi|grpc-client|grpc-server) printf '%s\n' "${BIN_DIR}/grpc-stream" ;;
    esac
}

protocol_port() {
    case "$1" in
        tcp) echo 38088 ;;
        udp) echo 38089 ;;
        kcp) echo 38090 ;;
        websocket) echo 38401 ;;
        h2) echo 38442 ;;
        h3) echo 38443 ;;
        quic) echo 38444 ;;
        sse) echo 38501 ;;
        grpc-unary) echo 39090 ;;
        grpc-bidi) echo 39091 ;;
        grpc-client) echo 39092 ;;
        grpc-server) echo 39093 ;;
    esac
}

listener_kind() {
    case "$1" in
        udp|kcp|quic|h3) echo udp ;;
        *) echo tcp ;;
    esac
}

throughput_key() {
    case "$1" in
        sse) echo events_s ;;
        h2|h3) echo throughput_req_s ;;
        grpc-unary) echo throughput_rpc_s ;;
        *) echo throughput_msg_s ;;
    esac
}

p99_key() {
    case "$1" in
        tcp|websocket) echo p99_us ;;
        sse) echo gap_p99_us ;;
        *) return 1 ;;
    esac
}

protocol_payloads() {
    if [[ "$1" == udp ]]; then
        printf '%s\n' "${UDP_PAYLOADS}"
    else
        printf '%s\n' "${PAYLOADS}"
    fi
}

wait_for_listener() {
    local kind="$1"
    local port="$2"
    local attempt
    local option=-ltn
    if [[ "${kind}" == udp ]]; then
        option=-lun
    fi
    for attempt in $(seq 1 100); do
        if ip netns exec "${SERVER_NS}" ss "${option}" 2>/dev/null | grep -Eq ":${port}[[:space:]]"; then
            return 0
        fi
        if [[ -n "${SERVER_JOB_PID}" ]] && ! kill -0 "${SERVER_JOB_PID}" 2>/dev/null; then
            return 1
        fi
        sleep 0.05
    done
    return 1
}

start_server() {
    local protocol="$1"
    local output="$2"
    local port
    port="$(protocol_port "${protocol}")"
    ACTIVE_SERVER_BIN="$(realpath "$(server_binary "${protocol}")")"
    case "${protocol}" in
        tcp)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${ACTIVE_SERVER_BIN}" -addr "${SERVER_IP}:${port}" -conn-rate 0 > "${output}" 2>&1 &
            ;;
        udp|kcp|quic|websocket)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${ACTIVE_SERVER_BIN}" -addr "${SERVER_IP}:${port}" > "${output}" 2>&1 &
            ;;
        sse)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${ACTIVE_SERVER_BIN}" -addr "${SERVER_IP}:${port}" -yield-every 64 > "${output}" 2>&1 &
            ;;
        h2|h3)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${ACTIVE_SERVER_BIN}" -protocol "${protocol}" -addr "${SERVER_IP}:${port}" > "${output}" 2>&1 &
            ;;
        grpc-unary)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${ACTIVE_SERVER_BIN}" -addr "${SERVER_IP}:${port}" > "${output}" 2>&1 &
            ;;
        grpc-bidi|grpc-client|grpc-server)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${ACTIVE_SERVER_BIN}" -mode server -addr "${SERVER_IP}:${port}" > "${output}" 2>&1 &
            ;;
    esac
    SERVER_JOB_PID=$!
    if ! wait_for_listener "$(listener_kind "${protocol}")" "${port}"; then
        record_failure "${protocol} server did not listen; see ${output}"
        sed -n '1,100p' "${output}" >&2 || true
        return 1
    fi
}

apply_netem() {
    local profile="$1"
    local protocol="$2"
    local namespace
    local link
    for namespace in "${SERVER_NS}" "${CLIENT_NS}"; do
        if [[ "${namespace}" == "${SERVER_NS}" ]]; then
            link="${SERVER_LINK}"
        else
            link="${CLIENT_LINK}"
        fi
        case "${profile}" in
            latency)
                ip netns exec "${namespace}" tc qdisc replace dev "${link}" root netem \
                    delay "${LATENCY_DELAY_MS}ms" "${LATENCY_JITTER_MS}ms" "${LATENCY_CORRELATION_PCT}%" \
                    rate "${RATE_MBIT}mbit"
                ;;
            fault)
                if [[ "${protocol}" == udp ]]; then
                    ip netns exec "${namespace}" tc qdisc replace dev "${link}" root netem \
                        delay "${FAULT_DELAY_MS}ms" "${FAULT_JITTER_MS}ms" "${FAULT_CORRELATION_PCT}%" \
                        loss random "${FAULT_LOSS_PCT}%" \
                        rate "${RATE_MBIT}mbit"
                else
                    ip netns exec "${namespace}" tc qdisc replace dev "${link}" root netem \
                        delay "${FAULT_DELAY_MS}ms" "${FAULT_JITTER_MS}ms" "${FAULT_CORRELATION_PCT}%" \
                        loss random "${FAULT_LOSS_PCT}%" \
                        duplicate "${FAULT_DUPLICATE_PCT}%" "${FAULT_CORRELATION_PCT}%" \
                        reorder "${FAULT_REORDER_PCT}%" "${FAULT_CORRELATION_PCT}%" \
                        rate "${RATE_MBIT}mbit"
                fi
                ;;
        esac
    done
}

capture_qdisc() {
    local output="$1"
    {
        echo 'server:'
        ip netns exec "${SERVER_NS}" tc -s qdisc show dev "${SERVER_LINK}"
        echo 'client:'
        ip netns exec "${CLIENT_NS}" tc -s qdisc show dev "${CLIENT_LINK}"
    } > "${output}"
}

assert_fault_qdisc() {
    local protocol="$1"
    local output="$2"
    local dropped
    dropped="$(awk '
        match($0, /dropped [0-9]+/) {
            field = substr($0, RSTART, RLENGTH)
            split(field, parts, " ")
            total += parts[2]
        }
        END { print total + 0 }
    ' "${output}")"
    if ! grep -q 'loss ' "${output}"; then
        record_failure "${protocol}/fault: qdisc does not contain configured loss"
    fi
    if (( dropped == 0 )); then
        record_failure "${protocol}/fault: configured loss did not drop any packet"
    fi
    if [[ "${protocol}" == udp ]]; then
        if grep -qE 'duplicate|reorder' "${output}"; then
            record_failure 'udp/fault: raw UDP qdisc unexpectedly enables duplication or reordering'
        fi
    elif ! grep -q 'duplicate' "${output}" || ! grep -q 'reorder' "${output}"; then
        record_failure "${protocol}/fault: qdisc is missing duplication or reordering"
    fi
}

snapshot_server() {
    local output="$1"
    local pid
    pid="$(server_process_pid)" || return 1
    {
        printf 'timestamp=%s\nserver_pid=%s\n' "$(timestamp)" "${pid}"
        ps -p "${pid}" -o pid,ppid,psr,pcpu,pmem,rss,vsz,nlwp,etimes,stat
        printf 'fd_count='
        find "/proc/${pid}/fd" -mindepth 1 -maxdepth 1 2>/dev/null | wc -l
    } > "${output}"
}

run_client() {
    local protocol="$1"
    local payload="$2"
    local output="$3"
    local port
    local client
    port="$(protocol_port "${protocol}")"
    client="$(client_binary "${protocol}")"
    case "${protocol}" in
        tcp)
            ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${client}" -addr "${SERVER_IP}:${port}" -connections "${CLIENTS}" \
                -payload "${payload}" -inflight "${INFLIGHT}" -coalesce "${COALESCE}" \
                -duration "${DURATION_SECONDS}s" -max-samples 20000 > "${output}" 2>&1
            ;;
        udp|kcp|quic)
            ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${client}" -protocol "${protocol}" -addr "${SERVER_IP}:${port}" \
                -clients "${CLIENTS}" -payload "${payload}" -duration "${DURATION_SECONDS}s" > "${output}" 2>&1
            ;;
        websocket)
            ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${client}" -addr "${SERVER_IP}:${port}" -path /ws -connections "${CLIENTS}" \
                -payload "${payload}" -inflight "${INFLIGHT}" -coalesce "${COALESCE}" \
                -duration "${DURATION_SECONDS}s" -max-samples 20000 > "${output}" 2>&1
            ;;
        sse)
            ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${client}" -addr "${SERVER_IP}:${port}" -streams "${CLIENTS}" \
                -payload "${payload}" -duration "${DURATION_SECONDS}s" \
                -start-delay 2s -max-samples 20000 > "${output}" 2>&1
            ;;
        h2|h3)
            ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${client}" -protocol "${protocol}" -base "https://${SERVER_IP}:${port}" \
                -clients "${CLIENTS}" -payload "${payload}" -duration "${DURATION_SECONDS}s" > "${output}" 2>&1
            ;;
        grpc-unary)
            ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${client}" -addr "${SERVER_IP}:${port}" -clients "${CLIENTS}" \
                -payload "${payload}" -duration "${DURATION_SECONDS}s" > "${output}" 2>&1
            ;;
        grpc-bidi|grpc-client|grpc-server)
            ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${client}" -mode client -stream "${protocol#grpc-}" \
                -addr "${SERVER_IP}:${port}" -clients "${CLIENTS}" \
                -payload "${payload}" -duration "${DURATION_SECONDS}s" > "${output}" 2>&1
            ;;
    esac
}

metric() {
    local file="$1"
    local key="$2"
    awk -v wanted="${key}" '
        /validation_errors=/ {
            for (i = 1; i <= NF; i++) {
                split($i, pair, "=")
                if (pair[1] == wanted) value = pair[2]
            }
        }
        END {
            if (value == "") exit 1
            print value
        }
    ' "${file}"
}

assert_summary() {
    local protocol="$1"
    local stage="$2"
    local file="$3"
    local code="$4"
    local failed=0
    if [[ "${code}" -ne 0 ]]; then
        record_failure "${protocol}/${stage}: client exit code ${code}"
        failed=1
    fi
    if ! grep -q 'validation_errors=' "${file}"; then
        record_failure "${protocol}/${stage}: no machine-readable summary"
        return 1
    fi
    if [[ "$(metric "${file}" validation_errors)" != 0 ]]; then
        record_failure "${protocol}/${stage}: validation errors recorded"
        failed=1
    fi
    if [[ "$(metric "${file}" io_errors)" != 0 ]]; then
        record_failure "${protocol}/${stage}: unexpected I/O errors recorded"
        failed=1
    fi
    if ! awk -v value="$(metric "${file}" completed)" 'BEGIN { exit !(value > 0) }'; then
        record_failure "${protocol}/${stage}: no completed data units"
        failed=1
    fi
    return "${failed}"
}

record_result() {
    local protocol="$1"
    local payload="$2"
    local stage="$3"
    local file="$4"
    local code="$5"
    local throughput=""
    local p99=""
    local key=""
    throughput="$(metric "${file}" "$(throughput_key "${protocol}")" 2>/dev/null || true)"
    if key="$(p99_key "${protocol}" 2>/dev/null)"; then
        p99="$(metric "${file}" "${key}" 2>/dev/null || true)"
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "${protocol}" "${payload}" "${stage}" "${code}" \
        "$(metric "${file}" completed 2>/dev/null || true)" \
        "${throughput}" "${p99}" \
        "$(metric "${file}" validation_errors 2>/dev/null || true)" \
        "$(metric "${file}" io_errors 2>/dev/null || true)" >> "${OUTPUT_DIR}/results.tsv"
}

execute_stage() {
    local protocol="$1"
    local payload="$2"
    local stage="$3"
    local log_file="${LOG_DIR}/${protocol}-${payload}-${stage}.log"
    local code=0
    note "EXECUTE ${protocol}/${payload}/${stage}"
    run_client "${protocol}" "${payload}" "${log_file}" || code=$?
    capture_qdisc "${LOG_DIR}/${protocol}-${payload}-${stage}-qdisc.txt"
    if [[ "${stage}" == fault ]]; then
        assert_fault_qdisc "${protocol}" "${LOG_DIR}/${protocol}-${payload}-${stage}-qdisc.txt"
    fi
    snapshot_server "${LOG_DIR}/${protocol}-${payload}-${stage}-server.txt" || \
        record_failure "${protocol}/${stage}: server process is not alive"
    assert_summary "${protocol}" "${payload}/${stage}" "${log_file}" "${code}" || true
    record_result "${protocol}" "${payload}" "${stage}" "${log_file}" "${code}"
}

assert_recovery() {
    local protocol="$1"
    local payload="$2"
    local baseline="${LOG_DIR}/${protocol}-${payload}-baseline.log"
    local recovery="${LOG_DIR}/${protocol}-${payload}-recovery.log"
    local throughput_metric
    local baseline_throughput
    local recovery_throughput
    throughput_metric="$(throughput_key "${protocol}")"
    baseline_throughput="$(metric "${baseline}" "${throughput_metric}" 2>/dev/null || true)"
    recovery_throughput="$(metric "${recovery}" "${throughput_metric}" 2>/dev/null || true)"
    if [[ -n "${baseline_throughput}" && -n "${recovery_throughput}" ]]; then
        if ! awk -v baseline="${baseline_throughput}" -v recovery="${recovery_throughput}" \
            -v ratio="${RECOVERY_MIN_RATIO}" 'BEGIN { exit !(recovery >= baseline * ratio) }'; then
            record_failure "${protocol}/${payload}: recovery throughput ${recovery_throughput} below ${RECOVERY_MIN_RATIO}x baseline ${baseline_throughput}"
        fi
    fi
    local p99_metric
    if p99_metric="$(p99_key "${protocol}" 2>/dev/null)"; then
        local baseline_p99
        local recovery_p99
        baseline_p99="$(metric "${baseline}" "${p99_metric}" 2>/dev/null || true)"
        recovery_p99="$(metric "${recovery}" "${p99_metric}" 2>/dev/null || true)"
        if [[ -n "${baseline_p99}" && -n "${recovery_p99}" ]] && \
            ! awk -v baseline="${baseline_p99}" -v recovery="${recovery_p99}" \
                -v ratio="${RECOVERY_MAX_P99_RATIO}" 'BEGIN { exit !(baseline == 0 || recovery <= baseline * ratio) }'; then
            record_failure "${protocol}/${payload}: recovery p99 ${recovery_p99} above ${RECOVERY_MAX_P99_RATIO}x baseline ${baseline_p99}"
        fi
    fi
}

if [[ "$(uname -s)" != Linux ]]; then
    echo 'protocol-p1-linux.sh requires Linux' >&2
    exit 2
fi
if [[ "$(id -u)" -ne 0 ]]; then
    echo 'protocol-p1-linux.sh requires root; build binaries before invoking sudo' >&2
    exit 2
fi
for command in awk cat date env find free grep id install ip nproc ps readlink realpath runuser sed seq sha256sum sleep ss tc tee tr uname wc; do
    require_command "${command}"
done
if [[ -z "${BIN_DIR_INPUT}" || ! -d "${BIN_DIR_INPUT}" ]]; then
    echo 'KPRO_P1_BIN_DIR must name the P1 binary directory' >&2
    exit 2
fi
BIN_DIR="$(realpath "${BIN_DIR_INPUT}")"
if ! id "${RUN_AS_USER}" >/dev/null 2>&1; then
    echo "run-as user does not exist: ${RUN_AS_USER}" >&2
    exit 2
fi

allowed_protocols=',tcp,udp,kcp,quic,websocket,sse,h2,h3,grpc-unary,grpc-bidi,grpc-client,grpc-server,'
IFS=',' read -r -a selected_protocols <<< "${PROTOCOLS}"
for protocol in "${selected_protocols[@]}"; do
    if [[ -z "${protocol}" || "${allowed_protocols}" != *",${protocol},"* ]]; then
        echo "invalid KPRO_P1_PROTOCOLS entry: ${protocol}" >&2
        exit 2
    fi
done
allowed_profiles=',latency,fault,'
IFS=',' read -r -a selected_profiles <<< "${PROFILES}"
for profile in "${selected_profiles[@]}"; do
    if [[ -z "${profile}" || "${allowed_profiles}" != *",${profile},"* ]]; then
        echo "invalid KPRO_P1_PROFILES entry: ${profile}" >&2
        exit 2
    fi
done
require_positive_integer KPRO_P1_CLIENTS "${CLIENTS}"
require_positive_integer KPRO_P1_DURATION_SECONDS "${DURATION_SECONDS}"
require_positive_integer KPRO_P1_INFLIGHT "${INFLIGHT}"
require_positive_integer KPRO_P1_COALESCE "${COALESCE}"
require_positive_integer KPRO_P1_RECOVERY_SETTLE_SECONDS "${RECOVERY_SETTLE_SECONDS}"
require_positive_number KPRO_P1_RECOVERY_MIN_RATIO "${RECOVERY_MIN_RATIO}"
require_positive_number KPRO_P1_RECOVERY_MAX_P99_RATIO "${RECOVERY_MAX_P99_RATIO}"
require_positive_number KPRO_P1_LATENCY_DELAY_MS "${LATENCY_DELAY_MS}"
require_nonnegative_number KPRO_P1_LATENCY_JITTER_MS "${LATENCY_JITTER_MS}"
require_percentage KPRO_P1_LATENCY_CORRELATION_PCT "${LATENCY_CORRELATION_PCT}"
require_positive_number KPRO_P1_FAULT_DELAY_MS "${FAULT_DELAY_MS}"
require_nonnegative_number KPRO_P1_FAULT_JITTER_MS "${FAULT_JITTER_MS}"
require_percentage KPRO_P1_FAULT_CORRELATION_PCT "${FAULT_CORRELATION_PCT}"
require_percentage KPRO_P1_FAULT_LOSS_PCT "${FAULT_LOSS_PCT}"
require_percentage KPRO_P1_FAULT_DUPLICATE_PCT "${FAULT_DUPLICATE_PCT}"
require_percentage KPRO_P1_FAULT_REORDER_PCT "${FAULT_REORDER_PCT}"
require_positive_number KPRO_P1_RATE_MBIT "${RATE_MBIT}"
if (( CLIENTS > 256 )); then
    echo 'KPRO_P1_CLIENTS must not exceed 256' >&2
    exit 2
fi
if (( COALESCE > INFLIGHT )); then
    echo 'KPRO_P1_COALESCE must not exceed KPRO_P1_INFLIGHT' >&2
    exit 2
fi
if [[ -z "${PAYLOADS//[[:space:]]/}" ]]; then
    echo 'KPRO_P1_PAYLOADS must contain at least one value' >&2
    exit 2
fi
if [[ -z "${UDP_PAYLOADS//[[:space:]]/}" ]]; then
    echo 'KPRO_P1_UDP_PAYLOADS must contain at least one value' >&2
    exit 2
fi
for payload_group in "KPRO_P1_PAYLOADS:${PAYLOADS}" "KPRO_P1_UDP_PAYLOADS:${UDP_PAYLOADS}"; do
    payload_name="${payload_group%%:*}"
    payload_values="${payload_group#*:}"
    for payload in ${payload_values}; do
        require_positive_integer "${payload_name}" "${payload}"
        if (( payload < 16 || payload > 65536 )); then
            echo "${payload_name} values must be between 16 and 65536" >&2
            exit 2
        fi
    done
done
for payload in ${UDP_PAYLOADS}; do
    if (( payload > 2028 )); then
        echo 'KPRO_P1_UDP_PAYLOADS values must not exceed 2028 (2048-byte packet minus 20-byte KPro header)' >&2
        exit 2
    fi
done

declare -A seen_binaries=()
required_binaries=()
for protocol in "${selected_protocols[@]}"; do
    for binary in "$(server_binary "${protocol}")" "$(client_binary "${protocol}")"; do
        if [[ ! -x "${binary}" ]]; then
            echo "missing executable ${binary}" >&2
            exit 2
        fi
        if [[ -z "${seen_binaries[${binary}]:-}" ]]; then
            seen_binaries["${binary}"]=1
            required_binaries+=("${binary}")
        fi
    done
done

output_input="${KPRO_P1_OUTPUT_DIR:-${REPO_ROOT}/tmp/protocol-p1-$(date -u +%Y%m%dT%H%M%SZ)-${RUN_SUFFIX}}"
if [[ -e "${output_input}" && ! -d "${output_input}" ]]; then
    echo "output path is not a directory: ${output_input}" >&2
    exit 2
fi
if [[ -d "${output_input}" && -n "$(find "${output_input}" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "output directory must be empty: ${output_input}" >&2
    exit 2
fi
install -d -m 0755 "${output_input}"
OUTPUT_DIR="$(realpath "${output_input}")"
LOG_DIR="${OUTPUT_DIR}/logs"
install -d -m 0755 "${LOG_DIR}"
: > "${OUTPUT_DIR}/run.log"
printf 'protocol\tpayload\tstage\texit_code\tcompleted\tthroughput\tp99\tvalidation_errors\tio_errors\n' > "${OUTPUT_DIR}/results.tsv"
trap cleanup EXIT INT TERM

for namespace in "${SERVER_NS}" "${CLIENT_NS}"; do
    if namespace_exists "${namespace}"; then
        echo "refusing to reuse existing namespace ${namespace}" >&2
        exit 2
    fi
done

tc qdisc show dev lo > "${OUTPUT_DIR}/host-lo-before.txt"
ip netns list > "${OUTPUT_DIR}/netns-before.txt"
{
    printf 'timestamp=%s\n' "$(timestamp)"
    printf 'protocols=%s\nprofiles=%s\npayloads=%s\nudp_payloads=%s\nclients=%s\nduration_seconds=%s\n' \
        "${PROTOCOLS}" "${PROFILES}" "${PAYLOADS}" "${UDP_PAYLOADS}" "${CLIENTS}" "${DURATION_SECONDS}"
    printf 'server_ip=%s\nclient_ip=%s\nrun_as_user=%s\n' "${SERVER_IP}" "${CLIENT_IP}" "${RUN_AS_USER}"
    if command -v git >/dev/null 2>&1; then
        git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || true
    fi
    uname -a
    nproc
    free -h
} > "${OUTPUT_DIR}/environment.txt"
sha256sum "${required_binaries[@]}" > "${OUTPUT_DIR}/SHA256SUMS"

note 'SETUP: creating two test-only network namespaces'
ip netns add "${SERVER_NS}"
ip netns add "${CLIENT_NS}"
ip link add "${SERVER_LINK}" type veth peer name "${CLIENT_LINK}"
ip link set "${SERVER_LINK}" netns "${SERVER_NS}"
ip link set "${CLIENT_LINK}" netns "${CLIENT_NS}"
ip -n "${SERVER_NS}" addr add "${SERVER_IP}/30" dev "${SERVER_LINK}"
ip -n "${CLIENT_NS}" addr add "${CLIENT_IP}/30" dev "${CLIENT_LINK}"
ip -n "${SERVER_NS}" link set lo up
ip -n "${CLIENT_NS}" link set lo up
ip -n "${SERVER_NS}" link set "${SERVER_LINK}" up
ip -n "${CLIENT_NS}" link set "${CLIENT_LINK}" up

for protocol in "${selected_protocols[@]}"; do
    note "PROTOCOL ${protocol}: starting server"
    start_server "${protocol}" "${LOG_DIR}/${protocol}-server.log"
    for payload in $(protocol_payloads "${protocol}"); do
        clear_profile
        execute_stage "${protocol}" "${payload}" baseline
        for profile in "${selected_profiles[@]}"; do
            clear_profile
            apply_netem "${profile}" "${protocol}"
            execute_stage "${protocol}" "${payload}" "${profile}"
        done
        clear_profile
        sleep "${RECOVERY_SETTLE_SECONDS}"
        execute_stage "${protocol}" "${payload}" recovery
        assert_recovery "${protocol}" "${payload}"
    done
    stop_server
done

clear_profile
note "P1 execution complete; assertion_failures=${TEST_FAILURES}"
