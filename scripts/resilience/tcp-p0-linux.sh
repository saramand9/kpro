#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
    printf '%s\n' \
        'Usage: sudo env KPRO_P0_SERVER_BIN=... KPRO_P0_CLIENT_BIN=... bash scripts/resilience/tcp-p0-linux.sh' \
        '' \
        'Linux-only, single-host TCP P0 resilience matrix.' \
        '' \
        'Required:' \
        '  KPRO_P0_SERVER_BIN                 TCP example-server binary' \
        '  KPRO_P0_CLIENT_BIN                 tcp-loadgen binary' \
        '' \
        'Selection and output:' \
        '  KPRO_P0_CASES                      crash,staircase,burst,fd,cpu,memory' \
        '  KPRO_P0_OUTPUT_DIR                 absent or empty evidence directory' \
        '  KPRO_P0_RUN_AS_USER                identity used for test processes' \
        '' \
        'Workload:' \
        '  KPRO_P0_PAYLOAD_BYTES              default 1024' \
        '  KPRO_P0_INFLIGHT                   default 16' \
        '  KPRO_P0_COALESCE                   default 4' \
        '  KPRO_P0_CRASH_CONNECTIONS          default 64' \
        '  KPRO_P0_CRASH_CYCLES               default 6' \
        '  KPRO_P0_CRASH_SECONDS              default 8' \
        '  KPRO_P0_CRASH_AFTER_SECONDS        default 2' \
        '  KPRO_P0_STAIRCASE_CONNECTIONS      default "1 8 32 64 128 256"' \
        '  KPRO_P0_STAGE_SECONDS              default 10' \
        '  KPRO_P0_BASELINE_CONNECTIONS       default 16' \
        '  KPRO_P0_BASELINE_SECONDS           default 8' \
        '  KPRO_P0_BURST_CONNECTIONS          default 256' \
        '  KPRO_P0_BURST_SECONDS              default 12' \
        '  KPRO_P0_SLOW_CONNECTIONS           default 72' \
        '  KPRO_P0_SLOW_PERCENT               default 11' \
        '  KPRO_P0_SLOW_SECONDS               default 10' \
        '' \
        'Limits and recovery:' \
        '  KPRO_P0_FD_LIMIT                   default 128' \
        '  KPRO_P0_FD_CONNECTIONS             default 256' \
        '  KPRO_P0_FD_MIN_OBSERVED            default FD limit - 8' \
        '  KPRO_P0_CPU                        default first allowed CPU' \
        '  KPRO_P0_MEMORY_BYTES               default 134217728' \
        '  KPRO_P0_REQUIRE_MEMORY_LIMIT       default true' \
        '  KPRO_P0_RECOVERY_MIN_RATIO         default 0.70' \
        '  KPRO_P0_RECOVERY_MAX_P99_RATIO     default 2.0' \
        '' \
        'Namespace network:' \
        '  KPRO_P0_SUBNET_PREFIX              default 10.251.20' \
        '  KPRO_P0_PORT                       default 18088'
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
readonly SERVER_BIN_INPUT="${KPRO_P0_SERVER_BIN:-}"
readonly CLIENT_BIN_INPUT="${KPRO_P0_CLIENT_BIN:-}"
readonly CASES="${KPRO_P0_CASES:-crash,staircase,burst,fd,cpu,memory}"
readonly RUN_AS_USER="${KPRO_P0_RUN_AS_USER:-${SUDO_USER:-root}}"
readonly PAYLOAD_BYTES="${KPRO_P0_PAYLOAD_BYTES:-1024}"
readonly INFLIGHT="${KPRO_P0_INFLIGHT:-16}"
readonly COALESCE="${KPRO_P0_COALESCE:-4}"
readonly CRASH_CONNECTIONS="${KPRO_P0_CRASH_CONNECTIONS:-64}"
readonly CRASH_CYCLES="${KPRO_P0_CRASH_CYCLES:-6}"
readonly CRASH_SECONDS="${KPRO_P0_CRASH_SECONDS:-8}"
readonly CRASH_AFTER_SECONDS="${KPRO_P0_CRASH_AFTER_SECONDS:-2}"
readonly STAIRCASE_CONNECTIONS="${KPRO_P0_STAIRCASE_CONNECTIONS:-1 8 32 64 128 256}"
readonly STAGE_SECONDS="${KPRO_P0_STAGE_SECONDS:-10}"
readonly BASELINE_CONNECTIONS="${KPRO_P0_BASELINE_CONNECTIONS:-16}"
readonly BASELINE_SECONDS="${KPRO_P0_BASELINE_SECONDS:-8}"
readonly BURST_CONNECTIONS="${KPRO_P0_BURST_CONNECTIONS:-256}"
readonly BURST_SECONDS="${KPRO_P0_BURST_SECONDS:-12}"
readonly SLOW_CONNECTIONS="${KPRO_P0_SLOW_CONNECTIONS:-72}"
readonly SLOW_PERCENT="${KPRO_P0_SLOW_PERCENT:-11}"
readonly SLOW_SECONDS="${KPRO_P0_SLOW_SECONDS:-10}"
readonly FD_LIMIT="${KPRO_P0_FD_LIMIT:-128}"
readonly FD_CONNECTIONS="${KPRO_P0_FD_CONNECTIONS:-256}"
readonly MEMORY_BYTES="${KPRO_P0_MEMORY_BYTES:-134217728}"
readonly REQUIRE_MEMORY_LIMIT="${KPRO_P0_REQUIRE_MEMORY_LIMIT:-true}"
readonly RECOVERY_MIN_RATIO="${KPRO_P0_RECOVERY_MIN_RATIO:-0.70}"
readonly RECOVERY_MAX_P99_RATIO="${KPRO_P0_RECOVERY_MAX_P99_RATIO:-2.0}"
readonly SUBNET_PREFIX="${KPRO_P0_SUBNET_PREFIX:-10.251.20}"
readonly PORT="${KPRO_P0_PORT:-18088}"
readonly SNAPSHOT_DELAY_SECONDS="${KPRO_P0_SNAPSHOT_DELAY_SECONDS:-2}"
readonly RUN_SUFFIX="$$"
readonly SERVER_NS="kpro_p0s_${RUN_SUFFIX}"
readonly CLIENT_NS="kpro_p0c_${RUN_SUFFIX}"
readonly SERVER_LINK="kp0s${RUN_SUFFIX}"
readonly CLIENT_LINK="kp0c${RUN_SUFFIX}"
readonly SERVER_IP="${SUBNET_PREFIX}.1"
readonly CLIENT_IP="${SUBNET_PREFIX}.2"
readonly SERVER_ADDR="${SERVER_IP}:${PORT}"

SERVER_BIN=""
CLIENT_BIN=""
OUTPUT_DIR=""
LOG_DIR=""
CPU_ID=""
FD_MIN_OBSERVED=""
SERVER_JOB_PID=""
MEMORY_CGROUP=""
MEMORY_CGROUP_VERSION=""
MEMORY_CGROUP_CREATED=0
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

require_nonnegative_integer() {
    local name="$1"
    local value="$2"
    if [[ ! "${value}" =~ ^[0-9]+$ ]]; then
        echo "${name} must be a non-negative integer, got ${value}" >&2
        exit 2
    fi
}

require_positive_number() {
    local name="$1"
    local value="$2"
    if ! awk -v candidate="${value}" 'BEGIN { exit !(candidate ~ /^[0-9]+([.][0-9]+)?$/ && candidate > 0) }'; then
        echo "${name} must be a positive number, got ${value}" >&2
        exit 2
    fi
}

case_enabled() {
    [[ ",${CASES}," == *",$1,"* ]]
}

metric() {
    local file="$1"
    local key="$2"
    awk -v wanted="${key}" '
        /^connections=/ {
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

assert_equal() {
    local actual="$1"
    local expected="$2"
    local label="$3"
    if [[ "${actual}" != "${expected}" ]]; then
        record_failure "${label}: got ${actual}, want ${expected}"
        return 1
    fi
}

assert_positive() {
    local actual="$1"
    local label="$2"
    if ! awk -v value="${actual}" 'BEGIN { exit !(value > 0) }'; then
        record_failure "${label}: got ${actual}, want > 0"
        return 1
    fi
}

assert_summary_strict() {
    local file="$1"
    local label="$2"
    local code="$3"
    local failed=0
    if [[ "${code}" -ne 0 ]]; then
        record_failure "${label}: client exit code ${code}"
        failed=1
    fi
    if ! grep -q '^connections=' "${file}"; then
        record_failure "${label}: no machine-readable summary"
        return 1
    fi
    assert_equal "$(metric "${file}" validation_errors)" 0 "${label} validation_errors" || failed=1
    assert_equal "$(metric "${file}" healthy_io_errors)" 0 "${label} healthy_io_errors" || failed=1
    assert_positive "$(metric "${file}" completed)" "${label} completed" || failed=1
    return "${failed}"
}

assert_pressure_summary() {
    local file="$1"
    local label="$2"
    local failed=0
    if ! grep -q '^connections=' "${file}"; then
        record_failure "${label}: no machine-readable summary"
        return 1
    fi
    assert_equal "$(metric "${file}" validation_errors)" 0 "${label} validation_errors" || failed=1
    assert_positive "$(metric "${file}" completed)" "${label} completed" || failed=1
    return "${failed}"
}

assert_crash_summary() {
    local file="$1"
    local label="$2"
    local code="$3"
    local failed=0
    if [[ "${code}" -eq 0 ]]; then
        record_failure "${label}: interrupted client unexpectedly exited 0"
        failed=1
    fi
    if ! grep -q '^connections=' "${file}"; then
        record_failure "${label}: no summary after interruption"
        return 1
    fi
    assert_equal "$(metric "${file}" validation_errors)" 0 "${label} validation_errors" || failed=1
    assert_positive "$(metric "${file}" completed)" "${label} completed before crash" || failed=1
    assert_positive "$(metric "${file}" healthy_io_errors)" "${label} interrupted I/O" || failed=1
    return "${failed}"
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
        if [[ "${executable}" == "${SERVER_BIN}" ]]; then
            printf '%s\n' "${pid}"
            return 0
        fi
    done
    return 1
}

snapshot_server() {
    local output="$1"
    local pid
    {
        printf 'timestamp=%s\n' "$(timestamp)"
        printf 'namespace=%s\n' "${SERVER_NS}"
        for pid in $(server_namespace_pids); do
            if [[ -r "/proc/${pid}/cmdline" ]]; then
                printf 'pid=%s cmd=' "${pid}"
                tr '\0' ' ' < "/proc/${pid}/cmdline"
                printf '\n'
                ps -p "${pid}" -o pid,ppid,psr,pcpu,pmem,rss,vsz,nlwp,etimes,stat --no-headers || true
                printf 'fd_count='
                find "/proc/${pid}/fd" -mindepth 1 -maxdepth 1 2>/dev/null | wc -l
                grep -E '^(Cpus_allowed_list|Mems_allowed_list):' "/proc/${pid}/status" || true
            fi
        done
    } > "${output}"
}

wait_for_listener() {
    local attempt
    for attempt in $(seq 1 100); do
        if ip netns exec "${SERVER_NS}" ss -ltn 2>/dev/null | grep -Eq ":${PORT}[[:space:]]"; then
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
    local mode="$1"
    local output="$2"
    case "${mode}" in
        normal)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                "${SERVER_BIN}" -addr "${SERVER_ADDR}" -conn-rate 0 > "${output}" 2>&1 &
            ;;
        fd)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                prlimit --nofile="${FD_LIMIT}:${FD_LIMIT}" -- \
                "${SERVER_BIN}" -addr "${SERVER_ADDR}" -conn-rate 0 > "${output}" 2>&1 &
            ;;
        cpu)
            ip netns exec "${SERVER_NS}" runuser -u "${RUN_AS_USER}" -- \
                env GOMAXPROCS=1 taskset -c "${CPU_ID}" \
                "${SERVER_BIN}" -addr "${SERVER_ADDR}" -conn-rate 0 > "${output}" 2>&1 &
            ;;
        *)
            record_failure "unknown server mode ${mode}"
            return 1
            ;;
    esac
    SERVER_JOB_PID=$!
    if ! wait_for_listener; then
        record_failure "server mode ${mode} did not listen; see ${output}"
        sed -n '1,80p' "${output}" >&2 || true
        return 1
    fi
}

stop_server() {
    local signal="${1:-TERM}"
    local pid
    local attempt
    if ! namespace_exists "${SERVER_NS}"; then
        SERVER_JOB_PID=""
        return 0
    fi
    for pid in $(server_namespace_pids); do
        kill -s "${signal}" "${pid}" 2>/dev/null || true
    done
    for attempt in $(seq 1 100); do
        [[ -z "$(server_namespace_pids)" ]] && break
        sleep 0.05
    done
    if [[ -n "$(server_namespace_pids)" ]]; then
        record_failure "server processes did not stop after ${signal}; forcing test-local cleanup"
        for pid in $(server_namespace_pids); do
            kill -KILL "${pid}" 2>/dev/null || true
        done
    fi
    if [[ -n "${SERVER_JOB_PID}" ]]; then
        wait "${SERVER_JOB_PID}" 2>/dev/null || true
    fi
    SERVER_JOB_PID=""
}

run_client() {
    local output="$1"
    shift
    local code=0
    ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
        "${CLIENT_BIN}" -addr "${SERVER_ADDR}" "$@" > "${output}" 2>&1 || code=$?
    return "${code}"
}

run_client_stage() {
    local output="$1"
    local snapshot="$2"
    shift 2
    ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
        "${CLIENT_BIN}" -addr "${SERVER_ADDR}" "$@" > "${output}" 2>&1 &
    local client_pid=$!
    sleep "${SNAPSHOT_DELAY_SECONDS}"
    snapshot_server "${snapshot}"
    local code=0
    wait "${client_pid}" || code=$?
    return "${code}"
}

prepare_memory_cgroup() {
    if [[ -f /sys/fs/cgroup/cgroup.controllers ]]; then
        MEMORY_CGROUP="/sys/fs/cgroup/kpro-p0-${RUN_SUFFIX}"
        if mkdir "${MEMORY_CGROUP}" 2>/dev/null; then
            MEMORY_CGROUP_VERSION=2
            MEMORY_CGROUP_CREATED=1
            if printf '%s\n' "${MEMORY_BYTES}" > "${MEMORY_CGROUP}/memory.max" 2>/dev/null; then
                return 0
            fi
            if rmdir "${MEMORY_CGROUP}" 2>/dev/null; then
                MEMORY_CGROUP_CREATED=0
            else
                return 1
            fi
        fi
    fi
    if [[ -d /sys/fs/cgroup/memory ]]; then
        MEMORY_CGROUP="/sys/fs/cgroup/memory/kpro-p0-${RUN_SUFFIX}"
        if mkdir "${MEMORY_CGROUP}" 2>/dev/null; then
            MEMORY_CGROUP_VERSION=1
            MEMORY_CGROUP_CREATED=1
            if printf '%s\n' "${MEMORY_BYTES}" > "${MEMORY_CGROUP}/memory.limit_in_bytes" 2>/dev/null; then
                if [[ -w "${MEMORY_CGROUP}/memory.swappiness" ]]; then
                    printf '%s\n' 0 > "${MEMORY_CGROUP}/memory.swappiness"
                fi
                return 0
            fi
            if rmdir "${MEMORY_CGROUP}" 2>/dev/null; then
                MEMORY_CGROUP_CREATED=0
            else
                return 1
            fi
        fi
    fi
    MEMORY_CGROUP=""
    return 1
}

attach_server_to_memory_cgroup() {
    local pid="$1"
    if [[ "${MEMORY_CGROUP_VERSION}" == 2 ]]; then
        printf '%s\n' "${pid}" > "${MEMORY_CGROUP}/cgroup.procs"
    else
        printf '%s\n' "${pid}" > "${MEMORY_CGROUP}/tasks"
    fi
}

record_memory_cgroup() {
    local output="$1"
    if [[ "${MEMORY_CGROUP_VERSION}" == 2 ]]; then
        {
            printf 'version=2\nlimit_bytes='
            cat "${MEMORY_CGROUP}/memory.max"
            printf 'current_bytes='
            cat "${MEMORY_CGROUP}/memory.current"
            if [[ -f "${MEMORY_CGROUP}/memory.peak" ]]; then
                printf 'peak_bytes='
                cat "${MEMORY_CGROUP}/memory.peak"
            fi
            cat "${MEMORY_CGROUP}/memory.events"
        } > "${output}"
        local max
        local oom
        local oom_kill
        max="$(awk '$1 == "max" { print $2 }' "${MEMORY_CGROUP}/memory.events")"
        oom="$(awk '$1 == "oom" { print $2 }' "${MEMORY_CGROUP}/memory.events")"
        oom_kill="$(awk '$1 == "oom_kill" { print $2 }' "${MEMORY_CGROUP}/memory.events")"
        assert_equal "${max:-0}" 0 'memory cgroup max events' || true
        assert_equal "${oom:-0}" 0 'memory cgroup oom events' || true
        assert_equal "${oom_kill:-0}" 0 'memory cgroup oom_kill events' || true
    else
        {
            printf 'version=1\nlimit_bytes='
            cat "${MEMORY_CGROUP}/memory.limit_in_bytes"
            printf 'max_usage_bytes='
            cat "${MEMORY_CGROUP}/memory.max_usage_in_bytes"
            printf 'failcnt='
            cat "${MEMORY_CGROUP}/memory.failcnt"
            printf 'oom_control='
            tr '\n' ' ' < "${MEMORY_CGROUP}/memory.oom_control"
            printf '\n'
        } > "${output}"
        assert_equal "$(cat "${MEMORY_CGROUP}/memory.failcnt")" 0 'memory cgroup failcnt' || true
    fi
}

remove_memory_cgroup() {
    if [[ "${MEMORY_CGROUP_CREATED}" -eq 1 && -d "${MEMORY_CGROUP}" ]]; then
        if ! rmdir "${MEMORY_CGROUP}" 2>/dev/null; then
            record_failure "could not remove test cgroup ${MEMORY_CGROUP}"
            return 1
        fi
    fi
    MEMORY_CGROUP_CREATED=0
    MEMORY_CGROUP=""
}

cleanup() {
    local exit_code=$?
    local namespace
    local pid
    trap - EXIT INT TERM
    set +e
    stop_server KILL
    for namespace in "${CLIENT_NS}" "${SERVER_NS}"; do
        if namespace_exists "${namespace}"; then
            for pid in $(ip netns pids "${namespace}" 2>/dev/null); do
                kill -KILL "${pid}" 2>/dev/null || true
            done
            ip netns delete "${namespace}"
        fi
    done
    if [[ "${MEMORY_CGROUP_CREATED}" -eq 1 && -d "${MEMORY_CGROUP}" ]]; then
        rmdir "${MEMORY_CGROUP}" 2>/dev/null || true
    fi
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

if [[ "$(uname -s)" != Linux ]]; then
    echo 'tcp-p0-linux.sh requires Linux' >&2
    exit 2
fi
if [[ "$(id -u)" -ne 0 ]]; then
    echo 'tcp-p0-linux.sh requires root; build binaries before invoking sudo' >&2
    exit 2
fi
for command in awk cat date env find free grep id install ip mkdir nproc prlimit ps readlink realpath rmdir runuser sed seq sha256sum sleep ss taskset tc tee tr uname wc; do
    require_command "${command}"
done
if [[ -z "${SERVER_BIN_INPUT}" || -z "${CLIENT_BIN_INPUT}" ]]; then
    echo 'KPRO_P0_SERVER_BIN and KPRO_P0_CLIENT_BIN are required' >&2
    exit 2
fi
SERVER_BIN="$(realpath "${SERVER_BIN_INPUT}")"
CLIENT_BIN="$(realpath "${CLIENT_BIN_INPUT}")"
for binary in "${SERVER_BIN}" "${CLIENT_BIN}"; do
    if [[ ! -x "${binary}" ]]; then
        echo "missing executable ${binary}" >&2
        exit 2
    fi
done
if ! id "${RUN_AS_USER}" >/dev/null 2>&1; then
    echo "run-as user does not exist: ${RUN_AS_USER}" >&2
    exit 2
fi

allowed_cases=',crash,staircase,burst,fd,cpu,memory,'
IFS=',' read -r -a selected_cases <<< "${CASES}"
for selected_case in "${selected_cases[@]}"; do
    if [[ -z "${selected_case}" || "${allowed_cases}" != *",${selected_case},"* ]]; then
        echo "invalid KPRO_P0_CASES entry: ${selected_case}" >&2
        exit 2
    fi
done
for pair in \
    "KPRO_P0_PAYLOAD_BYTES:${PAYLOAD_BYTES}" \
    "KPRO_P0_INFLIGHT:${INFLIGHT}" \
    "KPRO_P0_COALESCE:${COALESCE}" \
    "KPRO_P0_CRASH_CONNECTIONS:${CRASH_CONNECTIONS}" \
    "KPRO_P0_CRASH_CYCLES:${CRASH_CYCLES}" \
    "KPRO_P0_CRASH_SECONDS:${CRASH_SECONDS}" \
    "KPRO_P0_CRASH_AFTER_SECONDS:${CRASH_AFTER_SECONDS}" \
    "KPRO_P0_STAGE_SECONDS:${STAGE_SECONDS}" \
    "KPRO_P0_BASELINE_CONNECTIONS:${BASELINE_CONNECTIONS}" \
    "KPRO_P0_BASELINE_SECONDS:${BASELINE_SECONDS}" \
    "KPRO_P0_BURST_CONNECTIONS:${BURST_CONNECTIONS}" \
    "KPRO_P0_BURST_SECONDS:${BURST_SECONDS}" \
    "KPRO_P0_SLOW_CONNECTIONS:${SLOW_CONNECTIONS}" \
    "KPRO_P0_SLOW_SECONDS:${SLOW_SECONDS}" \
    "KPRO_P0_FD_LIMIT:${FD_LIMIT}" \
    "KPRO_P0_FD_CONNECTIONS:${FD_CONNECTIONS}" \
    "KPRO_P0_MEMORY_BYTES:${MEMORY_BYTES}" \
    "KPRO_P0_PORT:${PORT}" \
    "KPRO_P0_SNAPSHOT_DELAY_SECONDS:${SNAPSHOT_DELAY_SECONDS}"; do
    require_positive_integer "${pair%%:*}" "${pair#*:}"
done
require_nonnegative_integer KPRO_P0_SLOW_PERCENT "${SLOW_PERCENT}"
require_positive_number KPRO_P0_RECOVERY_MIN_RATIO "${RECOVERY_MIN_RATIO}"
require_positive_number KPRO_P0_RECOVERY_MAX_P99_RATIO "${RECOVERY_MAX_P99_RATIO}"
for connections in ${STAIRCASE_CONNECTIONS}; do
    require_positive_integer KPRO_P0_STAIRCASE_CONNECTIONS "${connections}"
done
if [[ -z "${STAIRCASE_CONNECTIONS//[[:space:]]/}" ]]; then
    echo 'KPRO_P0_STAIRCASE_CONNECTIONS must contain at least one value' >&2
    exit 2
fi
if (( COALESCE > INFLIGHT )); then
    echo 'KPRO_P0_COALESCE must not exceed KPRO_P0_INFLIGHT' >&2
    exit 2
fi
if (( CRASH_AFTER_SECONDS >= CRASH_SECONDS )); then
    echo 'KPRO_P0_CRASH_AFTER_SECONDS must be less than KPRO_P0_CRASH_SECONDS' >&2
    exit 2
fi
if (( SLOW_PERCENT > 100 )); then
    echo 'KPRO_P0_SLOW_PERCENT must not exceed 100' >&2
    exit 2
fi
if (( PORT > 65535 )); then
    echo 'KPRO_P0_PORT must not exceed 65535' >&2
    exit 2
fi
if (( FD_LIMIT <= 8 )); then
    echo 'KPRO_P0_FD_LIMIT must be greater than 8' >&2
    exit 2
fi
if [[ "${REQUIRE_MEMORY_LIMIT}" != true && "${REQUIRE_MEMORY_LIMIT}" != false ]]; then
    echo 'KPRO_P0_REQUIRE_MEMORY_LIMIT must be true or false' >&2
    exit 2
fi

CPU_ID="${KPRO_P0_CPU:-$(awk '/^Cpus_allowed_list:/ { split($2, ranges, ","); split(ranges[1], bounds, "-"); print bounds[1] }' /proc/self/status)}"
require_nonnegative_integer KPRO_P0_CPU "${CPU_ID}"
FD_MIN_OBSERVED="${KPRO_P0_FD_MIN_OBSERVED:-$((FD_LIMIT - 8))}"
require_positive_integer KPRO_P0_FD_MIN_OBSERVED "${FD_MIN_OBSERVED}"
if (( FD_MIN_OBSERVED > FD_LIMIT )); then
    echo 'KPRO_P0_FD_MIN_OBSERVED must not exceed KPRO_P0_FD_LIMIT' >&2
    exit 2
fi

output_input="${KPRO_P0_OUTPUT_DIR:-${REPO_ROOT}/tmp/tcp-p0-$(date -u +%Y%m%dT%H%M%SZ)-${RUN_SUFFIX}}"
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
    printf 'repo_head='
    if command -v git >/dev/null 2>&1; then
        git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || printf 'unknown\n'
    else
        printf 'unknown\n'
    fi
    printf 'cases=%s\nrun_as_user=%s\nserver_addr=%s\n' "${CASES}" "${RUN_AS_USER}" "${SERVER_ADDR}"
    uname -a
    nproc
    free -h
    ulimit -n
} > "${OUTPUT_DIR}/environment.txt"
sha256sum "${SERVER_BIN}" "${CLIENT_BIN}" > "${OUTPUT_DIR}/SHA256SUMS"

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

if case_enabled crash; then
    note "P0 crash: ${CRASH_CYCLES} interruption and same-address recovery cycles"
    : > "${LOG_DIR}/crash-rebind-times.log"
    term_cycles=$(((CRASH_CYCLES + 1) / 2))
    for cycle in $(seq 1 "${CRASH_CYCLES}"); do
        if (( cycle <= term_cycles )); then signal=TERM; else signal=KILL; fi
        crash_log="${LOG_DIR}/crash-${cycle}-${signal}-client.log"
        start_server normal "${LOG_DIR}/crash-${cycle}-${signal}-server.log"
        ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
            "${CLIENT_BIN}" -addr "${SERVER_ADDR}" -connections "${CRASH_CONNECTIONS}" \
            -payload "${PAYLOAD_BYTES}" -inflight "${INFLIGHT}" -coalesce "${COALESCE}" \
            -duration "${CRASH_SECONDS}s" > "${crash_log}" 2>&1 &
        client_pid=$!
        sleep "${CRASH_AFTER_SECONDS}"
        stop_server "${signal}"
        client_code=0
        wait "${client_pid}" || client_code=$?
        assert_crash_summary "${crash_log}" "crash cycle ${cycle} ${signal}" "${client_code}" || true

        rebind_start="$(date +%s%N)"
        start_server normal "${LOG_DIR}/crash-${cycle}-${signal}-rebound-server.log"
        rebind_ready="$(date +%s%N)"
        printf 'cycle=%s signal=%s rebind_ms=%s\n' \
            "${cycle}" "${signal}" "$(((rebind_ready - rebind_start) / 1000000))" \
            >> "${LOG_DIR}/crash-rebind-times.log"
        probe_code=0
        run_client "${LOG_DIR}/crash-${cycle}-${signal}-probe.log" \
            -connections 8 -payload "${PAYLOAD_BYTES}" -inflight 8 -coalesce 4 -duration 2s || probe_code=$?
        assert_summary_strict "${LOG_DIR}/crash-${cycle}-${signal}-probe.log" \
            "crash recovery cycle ${cycle}" "${probe_code}" || true
        stop_server TERM
    done
fi

if case_enabled staircase; then
    note "P0 staircase: ${STAIRCASE_CONNECTIONS} connections"
    start_server normal "${LOG_DIR}/staircase-server.log"
    for connections in ${STAIRCASE_CONNECTIONS}; do
        stage_code=0
        run_client_stage "${LOG_DIR}/staircase-${connections}.log" \
            "${LOG_DIR}/staircase-${connections}-server.txt" \
            -connections "${connections}" -payload "${PAYLOAD_BYTES}" \
            -inflight "${INFLIGHT}" -coalesce "${COALESCE}" -duration "${STAGE_SECONDS}s" || stage_code=$?
        assert_summary_strict "${LOG_DIR}/staircase-${connections}.log" \
            "staircase ${connections} connections" "${stage_code}" || true
    done
    stop_server TERM
fi

if case_enabled burst; then
    note 'P0 burst: baseline, peak, slow-reader mix, and recovery'
    start_server normal "${LOG_DIR}/burst-server.log"
    pre_code=0
    run_client "${LOG_DIR}/burst-pre.log" -connections "${BASELINE_CONNECTIONS}" \
        -payload "${PAYLOAD_BYTES}" -inflight "${INFLIGHT}" -coalesce "${COALESCE}" \
        -duration "${BASELINE_SECONDS}s" || pre_code=$?
    assert_summary_strict "${LOG_DIR}/burst-pre.log" 'burst pre-baseline' "${pre_code}" || true

    peak_code=0
    run_client_stage "${LOG_DIR}/burst-peak.log" "${LOG_DIR}/burst-peak-server.txt" \
        -connections "${BURST_CONNECTIONS}" -payload "${PAYLOAD_BYTES}" \
        -inflight "${INFLIGHT}" -coalesce "${COALESCE}" -duration "${BURST_SECONDS}s" || peak_code=$?
    assert_summary_strict "${LOG_DIR}/burst-peak.log" 'burst peak' "${peak_code}" || true

    slow_code=0
    run_client "${LOG_DIR}/burst-slow.log" -connections "${SLOW_CONNECTIONS}" \
        -slow-percent "${SLOW_PERCENT}" -payload "${PAYLOAD_BYTES}" \
        -inflight "${INFLIGHT}" -coalesce "${COALESCE}" -duration "${SLOW_SECONDS}s" || slow_code=$?
    assert_summary_strict "${LOG_DIR}/burst-slow.log" 'slow-reader pressure' "${slow_code}" || true

    post_code=0
    run_client "${LOG_DIR}/burst-post.log" -connections "${BASELINE_CONNECTIONS}" \
        -payload "${PAYLOAD_BYTES}" -inflight "${INFLIGHT}" -coalesce "${COALESCE}" \
        -duration "${BASELINE_SECONDS}s" || post_code=$?
    assert_summary_strict "${LOG_DIR}/burst-post.log" 'burst post-baseline' "${post_code}" || true

    pre_throughput="$(metric "${LOG_DIR}/burst-pre.log" throughput_msg_s)"
    post_throughput="$(metric "${LOG_DIR}/burst-post.log" throughput_msg_s)"
    pre_p99="$(metric "${LOG_DIR}/burst-pre.log" p99_us)"
    post_p99="$(metric "${LOG_DIR}/burst-post.log" p99_us)"
    if ! awk -v pre="${pre_throughput}" -v post="${post_throughput}" \
        -v ratio="${RECOVERY_MIN_RATIO}" 'BEGIN { exit !(post >= pre * ratio) }'; then
        record_failure "burst recovery throughput ${post_throughput} below ${RECOVERY_MIN_RATIO}x baseline ${pre_throughput}"
    fi
    if ! awk -v pre="${pre_p99}" -v post="${post_p99}" \
        -v ratio="${RECOVERY_MAX_P99_RATIO}" 'BEGIN { exit !(post <= pre * ratio) }'; then
        record_failure "burst recovery p99 ${post_p99}us above ${RECOVERY_MAX_P99_RATIO}x baseline ${pre_p99}us"
    fi
    stop_server TERM
fi

if case_enabled fd; then
    note "P0 fd: nofile=${FD_LIMIT}, pressure connections=${FD_CONNECTIONS}"
    start_server fd "${LOG_DIR}/fd-server.log"
    ip netns exec "${CLIENT_NS}" runuser -u "${RUN_AS_USER}" -- \
        "${CLIENT_BIN}" -addr "${SERVER_ADDR}" -connections "${FD_CONNECTIONS}" \
        -payload "${PAYLOAD_BYTES}" -inflight "${INFLIGHT}" -coalesce "${COALESCE}" \
        -duration "${STAGE_SECONDS}s" > "${LOG_DIR}/fd-pressure.log" 2>&1 &
    fd_client_pid=$!
    sleep "${SNAPSHOT_DELAY_SECONDS}"
    fd_server_pid="$(server_process_pid)"
    fd_count="$(find "/proc/${fd_server_pid}/fd" -mindepth 1 -maxdepth 1 2>/dev/null | wc -l)"
    {
        printf 'server_pid=%s\nfd_count=%s\n' "${fd_server_pid}" "${fd_count}"
        grep -E 'Max open files' "/proc/${fd_server_pid}/limits"
        ps -p "${fd_server_pid}" -o pid,ppid,psr,pcpu,pmem,rss,vsz,nlwp,etimes,stat
    } > "${LOG_DIR}/fd-pressure-server.txt"
    if (( fd_count < FD_MIN_OBSERVED )); then
        record_failure "fd pressure observed ${fd_count}, want at least ${FD_MIN_OBSERVED}"
    fi
    fd_pressure_code=0
    wait "${fd_client_pid}" || fd_pressure_code=$?
    printf 'client_exit_code=%s\n' "${fd_pressure_code}" >> "${LOG_DIR}/fd-pressure-server.txt"
    assert_pressure_summary "${LOG_DIR}/fd-pressure.log" 'fd pressure' || true
    if ! fd_server_pid="$(server_process_pid)" || ! kill -0 "${fd_server_pid}" 2>/dev/null; then
        record_failure 'fd-limited server exited under descriptor pressure'
    fi
    sleep 2
    fd_recovery_code=0
    run_client "${LOG_DIR}/fd-recovery.log" -connections 8 -payload "${PAYLOAD_BYTES}" \
        -inflight 8 -coalesce 4 -duration 3s || fd_recovery_code=$?
    assert_summary_strict "${LOG_DIR}/fd-recovery.log" 'fd recovery' "${fd_recovery_code}" || true
    stop_server TERM
fi

if case_enabled cpu; then
    note "P0 cpu: server pinned to logical CPU ${CPU_ID}"
    start_server cpu "${LOG_DIR}/cpu-server.log"
    cpu_code=0
    run_client_stage "${LOG_DIR}/cpu.log" "${LOG_DIR}/cpu-server.txt" \
        -connections 64 -payload "${PAYLOAD_BYTES}" -inflight "${INFLIGHT}" \
        -coalesce "${COALESCE}" -duration "${STAGE_SECONDS}s" || cpu_code=$?
    assert_summary_strict "${LOG_DIR}/cpu.log" 'cpu constrained server' "${cpu_code}" || true
    cpu_server_pid="$(server_process_pid)"
    cpu_allowed="$(awk '/^Cpus_allowed_list:/ { print $2 }' "/proc/${cpu_server_pid}/status")"
    assert_equal "${cpu_allowed}" "${CPU_ID}" 'cpu constrained affinity' || true
    stop_server TERM
fi

if case_enabled memory; then
    note "P0 memory: server limited to ${MEMORY_BYTES} bytes"
    if prepare_memory_cgroup; then
        start_server normal "${LOG_DIR}/memory-server.log"
        memory_server_pid="$(server_process_pid)"
        attach_server_to_memory_cgroup "${memory_server_pid}"
        memory_code=0
        run_client_stage "${LOG_DIR}/memory.log" "${LOG_DIR}/memory-server.txt" \
            -connections 64 -payload "${PAYLOAD_BYTES}" -inflight "${INFLIGHT}" \
            -coalesce "${COALESCE}" -duration "${STAGE_SECONDS}s" || memory_code=$?
        assert_summary_strict "${LOG_DIR}/memory.log" 'memory constrained server' "${memory_code}" || true
        record_memory_cgroup "${LOG_DIR}/memory-cgroup.txt"
        stop_server TERM
        remove_memory_cgroup || true
    elif [[ "${REQUIRE_MEMORY_LIMIT}" == true ]]; then
        record_failure 'memory cgroup could not be created'
    else
        note 'SKIP memory: cgroup memory control unavailable and not required'
    fi
fi

note "P0 execution complete; assertion_failures=${TEST_FAILURES}"
