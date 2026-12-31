#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
    printf '%s\n' \
        'Usage: sudo env KPRO_SOAK_TEST_BIN=... bash scripts/resilience/tcp-soak-linux.sh' \
        '' \
        'Runs the opt-in TCP accuracy/leak soak and records periodic resources.' \
        '' \
        'Required:' \
        '  KPRO_SOAK_TEST_BIN                 Linux transport/tcp test binary' \
        '' \
        'Configuration:' \
        '  KPRO_SOAK_DURATION                 default 24h' \
        '  KPRO_SOAK_TEST_TIMEOUT             default 25h' \
        '  KPRO_SOAK_CLIENTS                  default 16' \
        '  KPRO_SOAK_PAYLOAD_BYTES            default 1024' \
        '  KPRO_SOAK_GOMAXPROCS               default 4' \
        '  KPRO_SOAK_SAMPLE_SECONDS           default 60' \
        '  KPRO_SOAK_RUN_AS_USER              invoking sudo user, otherwise root' \
        '  KPRO_SOAK_OUTPUT_DIR               absent or empty evidence directory'
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    usage
    exit 0
fi
if [[ "$#" -ne 0 ]]; then
    usage >&2
    exit 2
fi

readonly TEST_BIN_INPUT="${KPRO_SOAK_TEST_BIN:-}"
readonly SOAK_DURATION="${KPRO_SOAK_DURATION:-24h}"
readonly TEST_TIMEOUT="${KPRO_SOAK_TEST_TIMEOUT:-25h}"
readonly CLIENTS="${KPRO_SOAK_CLIENTS:-16}"
readonly PAYLOAD_BYTES="${KPRO_SOAK_PAYLOAD_BYTES:-1024}"
readonly GOMAXPROCS_VALUE="${KPRO_SOAK_GOMAXPROCS:-4}"
readonly SAMPLE_SECONDS="${KPRO_SOAK_SAMPLE_SECONDS:-60}"
readonly RUN_AS_USER="${KPRO_SOAK_RUN_AS_USER:-${SUDO_USER:-root}}"

TEST_BIN=""
OUTPUT_DIR=""
TEST_GROUP_PID=""
STATUS_WRITTEN=0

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

timestamp() {
    date --iso-8601=seconds
}

terminate_test_group() {
    local attempt
    if [[ -z "${TEST_GROUP_PID}" ]] || ! kill -0 -- "-${TEST_GROUP_PID}" 2>/dev/null; then
        return 0
    fi
    kill -TERM -- "-${TEST_GROUP_PID}" 2>/dev/null || true
    for attempt in $(seq 1 30); do
        kill -0 -- "-${TEST_GROUP_PID}" 2>/dev/null || return 0
        sleep 1
    done
    kill -KILL -- "-${TEST_GROUP_PID}" 2>/dev/null || true
}

cleanup() {
    local exit_code=$?
    trap - EXIT INT TERM
    set +e
    terminate_test_group
    if [[ -n "${TEST_GROUP_PID}" ]]; then
        wait "${TEST_GROUP_PID}" 2>/dev/null || true
    fi
    if [[ "${STATUS_WRITTEN}" -eq 0 && -n "${OUTPUT_DIR}" ]]; then
        printf 'RESULT=ERROR\nEXIT_CODE=%s\nFINISHED_AT=%s\n' \
            "${exit_code}" "$(timestamp)" > "${OUTPUT_DIR}/status"
    fi
    exit "${exit_code}"
}

snapshot_resources() {
    local fd_count
    local executable
    local pid
    local pids=""
    for executable in /proc/[0-9]*/exe; do
        if [[ "$(readlink -f "${executable}" 2>/dev/null || true)" == "${TEST_BIN}" ]]; then
            pid="${executable#/proc/}"
            pid="${pid%/exe}"
            pids+=" ${pid}"
        fi
    done
    {
        printf 'SAMPLE_AT=%s\n' "$(timestamp)"
        uptime
        free -b
        for pid in ${pids}; do
            ps -p "${pid}" -o pid,ppid,psr,stat,rss,vsz,nlwp,pcpu,etime,cmd || true
            fd_count="$(find "/proc/${pid}/fd" -mindepth 1 -maxdepth 1 2>/dev/null | wc -l)" || \
                fd_count=unavailable
            printf 'pid=%s fd_count=%s\n' "${pid}" "${fd_count}"
        done
    } >> "${OUTPUT_DIR}/resources.log"
}

if [[ "$(uname -s)" != Linux ]]; then
    echo 'tcp-soak-linux.sh requires Linux' >&2
    exit 2
fi
if [[ "$(id -u)" -ne 0 ]]; then
    echo 'tcp-soak-linux.sh requires root so it can use the selected run-as user' >&2
    exit 2
fi
for command in date env find free id install ps readlink realpath runuser seq setsid sha256sum sleep uname uptime wc; do
    require_command "${command}"
done
if [[ ! -x /usr/bin/time ]]; then
    echo '/usr/bin/time is required' >&2
    exit 2
fi
if [[ -z "${TEST_BIN_INPUT}" ]]; then
    echo 'KPRO_SOAK_TEST_BIN is required' >&2
    exit 2
fi
TEST_BIN="$(realpath "${TEST_BIN_INPUT}")"
if [[ ! -x "${TEST_BIN}" ]]; then
    echo "missing executable ${TEST_BIN}" >&2
    exit 2
fi
if ! id "${RUN_AS_USER}" >/dev/null 2>&1; then
    echo "run-as user does not exist: ${RUN_AS_USER}" >&2
    exit 2
fi
require_positive_integer KPRO_SOAK_CLIENTS "${CLIENTS}"
require_positive_integer KPRO_SOAK_PAYLOAD_BYTES "${PAYLOAD_BYTES}"
require_positive_integer KPRO_SOAK_GOMAXPROCS "${GOMAXPROCS_VALUE}"
require_positive_integer KPRO_SOAK_SAMPLE_SECONDS "${SAMPLE_SECONDS}"

output_input="${KPRO_SOAK_OUTPUT_DIR:-$(pwd)/tmp/tcp-soak-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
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
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

sha256sum "${TEST_BIN}" > "${OUTPUT_DIR}/SHA256SUMS"
{
    printf 'STARTED_AT=%s\n' "$(timestamp)"
    printf 'DURATION=%s\nTIMEOUT=%s\nCLIENTS=%s\nPAYLOAD_BYTES=%s\nGOMAXPROCS=%s\nSAMPLE_SECONDS=%s\nRUN_AS_USER=%s\n' \
        "${SOAK_DURATION}" "${TEST_TIMEOUT}" "${CLIENTS}" "${PAYLOAD_BYTES}" \
        "${GOMAXPROCS_VALUE}" "${SAMPLE_SECONDS}" "${RUN_AS_USER}"
    uname -a
    free -h
} > "${OUTPUT_DIR}/environment.txt"
printf 'RESULT=RUNNING\nSTARTED_AT=%s\n' "$(timestamp)" > "${OUTPUT_DIR}/status"

setsid runuser -u "${RUN_AS_USER}" -- /usr/bin/time -v env \
    GOMAXPROCS="${GOMAXPROCS_VALUE}" \
    KPRO_TCP_SOAK_DURATION="${SOAK_DURATION}" \
    KPRO_TCP_SOAK_CLIENTS="${CLIENTS}" \
    KPRO_TCP_SOAK_PAYLOAD_BYTES="${PAYLOAD_BYTES}" \
    "${TEST_BIN}" \
    -test.run '^TestTCPSoakEchoStability$' \
    -test.count=1 \
    -test.v \
    -test.timeout="${TEST_TIMEOUT}" > "${OUTPUT_DIR}/test.log" 2>&1 &
TEST_GROUP_PID=$!
printf 'RUNNER_PID=%s\n' "${TEST_GROUP_PID}" >> "${OUTPUT_DIR}/status"

while kill -0 "${TEST_GROUP_PID}" 2>/dev/null; do
    snapshot_resources
    sleep "${SAMPLE_SECONDS}"
done

test_code=0
wait "${TEST_GROUP_PID}" || test_code=$?
TEST_GROUP_PID=""
snapshot_resources
if [[ "${test_code}" -eq 0 ]]; then
    printf 'RESULT=PASS\nEXIT_CODE=0\nFINISHED_AT=%s\n' "$(timestamp)" > "${OUTPUT_DIR}/status"
else
    printf 'RESULT=FAIL\nEXIT_CODE=%s\nFINISHED_AT=%s\n' \
        "${test_code}" "$(timestamp)" > "${OUTPUT_DIR}/status"
fi
STATUS_WRITTEN=1
exit "${test_code}"
