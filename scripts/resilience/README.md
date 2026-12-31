# Resilience test scripts

This directory contains repository-owned orchestration for environment-enabled
resilience checks. These scripts create evidence for the machine and binary
under test; they do not establish a universal capacity result or SLA.

## TCP P0 Linux matrix

`tcp-p0-linux.sh` runs the single-host TCP P0 matrix in two dedicated Linux
network namespaces. It never changes the host network qdisc. The default run
covers:

| Case | Execution | Required result |
| --- | --- | --- |
| `crash` | Three `SIGTERM` and three `SIGKILL` interruptions under load, followed by same-address probes. | Interrupted clients report I/O failure without data corruption; every restarted probe completes with zero validation or I/O errors. |
| `staircase` | Sequential connection stages, default `1 8 32 64 128 256`. | Every stage completes validated traffic with zero unexpected I/O errors. Results characterize this host only. |
| `burst` | Baseline, 256-connection burst, healthy plus slow-reader mix, then baseline recovery. | Zero validation/healthy-client I/O errors; post-pressure throughput is at least 70% of baseline and p99 is at most 2x baseline. |
| `fd` | Server `RLIMIT_NOFILE=128`, 256 clients, then an eight-client probe without restart. | Descriptor pressure is observed, the server remains alive, and the recovery probe has zero validation/I/O errors. Client rejection, reset, or timeout is allowed only during pressure. |
| `cpu` | Server pinned to one logical CPU with `GOMAXPROCS=1`. | Validated traffic completes with zero unexpected I/O errors, and the process CPU affinity matches the selected CPU. |
| `memory` | Server placed in a 128 MiB memory cgroup. | Validated traffic completes with no cgroup allocation failure or OOM. Both cgroup v1 and v2 are supported. |

The script requires Linux, root, `iproute2`, `util-linux`, cgroup memory control,
and the TCP example server plus `tcp-loadgen` binaries. Build the binaries as a
normal user, then run the matrix as root:

```sh
bash scripts/resilience/build-tcp-p0.sh ./tmp/tcp-p0-bin

sudo env \
  KPRO_P0_SERVER_BIN="$PWD/tmp/tcp-p0-bin/tcp-example-server" \
  KPRO_P0_CLIENT_BIN="$PWD/tmp/tcp-p0-bin/tcp-loadgen" \
  KPRO_P0_RUN_AS_USER="$(id -un)" \
  KPRO_P0_OUTPUT_DIR="$PWD/tmp/tcp-p0-result" \
  bash scripts/resilience/tcp-p0-linux.sh
```

The output directory must be empty or absent. It receives raw client/server
logs, resource snapshots, the tested environment, binary hashes, cleanup
evidence, and a machine-readable `status` file. Test namespaces and the exact
test cgroup are removed by an exit trap.

### Selection and configuration

Run a subset by supplying a comma-separated case list:

```sh
sudo env \
  KPRO_P0_SERVER_BIN="$PWD/tmp/tcp-p0-bin/tcp-example-server" \
  KPRO_P0_CLIENT_BIN="$PWD/tmp/tcp-p0-bin/tcp-loadgen" \
  KPRO_P0_CASES="fd,cpu,memory" \
  bash scripts/resilience/tcp-p0-linux.sh
```

Important environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `KPRO_P0_SERVER_BIN` | required | Absolute or relative TCP example-server binary. |
| `KPRO_P0_CLIENT_BIN` | required | Absolute or relative `tcp-loadgen` binary. |
| `KPRO_P0_OUTPUT_DIR` | unique path under `tmp/` | Evidence destination. |
| `KPRO_P0_RUN_AS_USER` | invoking sudo user, otherwise root | Non-privileged identity for server/client processes. |
| `KPRO_P0_CASES` | all six cases | Comma-separated case selection. |
| `KPRO_P0_STAIRCASE_CONNECTIONS` | `1 8 32 64 128 256` | Space-separated connection stages. |
| `KPRO_P0_STAGE_SECONDS` | `10` | Staircase stage duration. |
| `KPRO_P0_BURST_CONNECTIONS` | `256` | Burst-stage connections. |
| `KPRO_P0_FD_LIMIT` | `128` | Server soft and hard FD limit. |
| `KPRO_P0_FD_CONNECTIONS` | `256` | Connections used to create FD pressure. |
| `KPRO_P0_CPU` | first allowed CPU | Server CPU affinity for the CPU case. |
| `KPRO_P0_MEMORY_BYTES` | `134217728` | Server memory-cgroup limit. |
| `KPRO_P0_REQUIRE_MEMORY_LIMIT` | `true` | Fail instead of recording a skip when cgroup memory control is unavailable. |
| `KPRO_P0_RECOVERY_MIN_RATIO` | `0.70` | Minimum post/pre throughput ratio. |
| `KPRO_P0_RECOVERY_MAX_P99_RATIO` | `2.0` | Maximum post/pre p99 ratio. |

Use `bash scripts/resilience/tcp-p0-linux.sh --help` for the complete variable
list. Durations are whole seconds so orchestration timing and assertions remain
unambiguous.

## Existing repository checks

The P0 script complements, rather than replaces:

- `transport/tcp/fault_injection_test.go` for deterministic socket/write faults;
- `transport/tcp/stress_test.go` for environment-enabled 1,000-connection and
  soak exercises; and
- `.github/workflows/transport-resilience.yml` for manual CI evidence.

## Cross-protocol P1 impaired-network matrix

`protocol-p1-linux.sh` defines the next test-priority gate. It is separate from
the production roadmap's M1 phase. The script uses two test-only Linux network
namespaces and runs every selected protocol through this sequence for each
payload size:

| Phase | Execution | Required result |
| --- | --- | --- |
| `baseline` | No netem qdisc. | Non-zero completed data units; zero validation and unexpected I/O errors. |
| `latency` | Bidirectional 12 ms delay, 4 ms jitter, 25% correlation, and 20 Mbit/s rate. | Same correctness requirements; deadline timeouts may be reported separately. |
| `fault` | Bidirectional 8 ms delay, 3 ms jitter, independent 0.2% random loss, 0.1% duplication, 0.5% reordering, and 20 Mbit/s rate. | At least one packet is actually dropped in every case. Reliable protocols preserve application data exactly and report no unexpected I/O error. |
| `recovery` | Remove both netem qdiscs and wait one second without restarting the server. | Same correctness requirements; throughput is at least 70% of baseline. TCP, WebSocket, and SSE p99 is at most 3x baseline. |

The default protocols are TCP, UDP, KCP, QUIC, WebSocket, SSE, HTTP/2,
HTTP/3, unary gRPC, and bidirectional-, client-, and server-streaming gRPC.
Reliable protocols use 64- and 4,096-byte payloads. UDP uses 64 and 1,024 bytes
because the diagnostic endpoint deliberately configures a 2,048-byte maximum
packet including the KPro frame header. The default workload uses 16
protocol-native clients and eight-second measurement windows.

Raw UDP is intentionally different: it is best effort and does not promise
deduplication or ordering. Its `fault` phase applies delay, jitter, loss, and
rate limiting, but not carrier duplication or reordering. Applications that
need UDP deduplication or ordering must provide and test that policy above the
transport. The reliable protocols receive the full fault profile.

### P1 preconditions and invocation

- Run on Linux as root with `iproute2`, `util-linux`, and netem support.
- Build binaries from one reviewed working tree or commit.
- Use an absent or empty output directory.
- Treat results as evidence for the recorded host and binaries, not an SLA.

```sh
bash scripts/resilience/build-protocol-p1.sh ./tmp/protocol-p1-bin

sudo env \
  KPRO_P1_BIN_DIR="$PWD/tmp/protocol-p1-bin" \
  KPRO_P1_RUN_AS_USER="$(id -un)" \
  KPRO_P1_OUTPUT_DIR="$PWD/tmp/protocol-p1-result" \
  bash scripts/resilience/protocol-p1-linux.sh
```

The manual `Protocol P1 impaired network` GitHub Actions workflow runs the same
default matrix and uploads its evidence directory as the `protocol-p1` artifact.

For a short smoke before the full matrix:

```sh
sudo env \
  KPRO_P1_BIN_DIR="$PWD/tmp/protocol-p1-bin" \
  KPRO_P1_PROTOCOLS="tcp,udp,quic" \
  KPRO_P1_PAYLOADS="64" \
  KPRO_P1_UDP_PAYLOADS="64" \
  KPRO_P1_CLIENTS=8 \
  KPRO_P1_DURATION_SECONDS=3 \
  bash scripts/resilience/protocol-p1-linux.sh
```

The evidence directory contains the environment, binary hashes, per-stage
client summaries, server snapshots, qdisc counters, an aggregate `results.tsv`,
cleanup state, and `status`. An exit trap removes only the namespaces created
by that invocation and records whether the host loopback qdisc changed.

P1 is complete only after the repository-owned script passes the full default
matrix and its raw evidence is retained. The single-host matrix still does not
replace a later cross-host run through a production proxy, load balancer,
service mesh, or other deployment path.

### Recorded P1 run

On 2026-11-19, the then-current default matrix passed on the Linux target host. All 80
measurement windows passed, with 76,002,731 completed and byte-validated data
units, zero validation errors, and zero unexpected I/O errors. Every one of
the 20 fault windows recorded real packet loss; the minimum combined qdisc
drop count was 13. The weakest throughput recovery was 89.8% of baseline, and
the largest applicable p99 recovery ratio was 1.09. Namespaces were removed
and the host loopback qdisc remained unchanged. Raw evidence is retained under
`tmp/.kpro-p1-20261119/p1-full-20261119-v3/`.

This completed the single-host test-priority P1 gate as defined at that time;
client- and server-streaming gRPC were added to the default after this run and
require their own recorded impaired-network result. The result does not
advance the production roadmap from M0 to M1 or certify an untested deployment
path.

On 2026-11-20, the two newly added gRPC stream kinds ran separately with the
same profiles, 16 clients, payloads, eight-second windows, and gates. All 16
windows passed with 5,460,736 byte-validated messages, zero validation errors,
and zero unexpected I/O errors. The four fault cases recorded at least 42
combined qdisc drops, and the weakest recovery throughput was 100.4% of
baseline. Namespace cleanup completed and the host loopback qdisc remained
`noqueue`. Evidence is retained on the target under
`~/kpro/p1-streaming-20261120/result/`. This additive run covers
the new cases; it is not a single rerun of all 96 default windows.

## Long TCP soak

`tcp-soak-linux.sh` runs the existing opt-in TCP accuracy/leak test as a
parameterized Linux workload and records process resources at a fixed interval.
It is intended for unattended execution under a service manager. The default
is a 24-hour, 16-client, 1,024-byte run with `GOMAXPROCS=4`, which limits the
test process to a quarter of a 16-CPU target rather than treating a stability
run as a capacity benchmark.

### Preconditions

- Build `./transport/tcp` as a Linux test binary from the candidate under test.
- Run the wrapper as root and select a non-privileged process identity.
- Use an absent or empty evidence directory on a host approved for continuous
  test load.

```sh
CGO_ENABLED=0 go test -c -o ./tmp/tcp-transport.test ./transport/tcp

sudo env \
  KPRO_SOAK_TEST_BIN="$PWD/tmp/tcp-transport.test" \
  KPRO_SOAK_RUN_AS_USER="$(id -un)" \
  KPRO_SOAK_OUTPUT_DIR="$PWD/tmp/tcp-soak-24h" \
  bash scripts/resilience/tcp-soak-linux.sh
```

### Validation and cleanup

The Go test validates every response, requires handled and completed counts to
match, performs bounded server shutdown, and enforces post-GC goroutine, heap,
and object-count guards. The wrapper stores the binary hash, environment,
one-minute CPU/RSS/thread/FD samples, verbose test output, and a machine-readable
`status`. `SIGINT` or `SIGTERM` terminates only the wrapper's test process group
and records an error result.

For a disconnected run, launch this foreground wrapper with `systemd-run` or
another environment-owned service manager and inspect `status`, `test.log`,
and `resources.log` after completion.
