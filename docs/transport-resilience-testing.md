# Transport Fault Injection And Soak Testing

This guide defines the repository-owned resilience tests for KPro's canonical
TCP message transport. It separates fast deterministic fault injection from
explicit real-socket stress and soak runs. Passing these tests is framework
evidence; it is not an application capacity result, an SLA, or proof that a
particular kernel, proxy, TLS configuration, and deployment will behave the
same way.

Connection attribution, mixed payload sizes, fragmentation, slow-path byte
accuracy, reconnect isolation, and accepted-message drain are specified in
[TCP Data Accuracy Testing](tcp-data-accuracy-testing.md).
Shared message-transport and cross-host WebSocket, SSE, HTTP/2, HTTP/3, and
gRPC evidence is recorded in
[Protocol Data Accuracy Testing](protocol-data-accuracy-testing.md).

## Test Layers

### Deterministic fault matrix

`transport/tcp/fault_injection_test.go` and the default fanout case in
`transport/tcp/stress_test.go` run as part of the ordinary repository suite.
They cover:

| Scenario | Required invariant |
| --- | --- |
| Gathered short write without an error | Return `io.ErrShortWrite`, complete every affected receipt with that error, and release all queue accounting. |
| Partial progress followed by a concrete write error | Preserve the concrete error for every affected receipt and release every frame/buffer. |
| Slow peer | A caller-bounded drain returns its context error without falsely completing the receipt; reading later can still allow the already accepted write to finish. |
| Write deadline before drain deadline | The receipt and drain expose the transport timeout and retain no pending capacity. |
| Drain deadline before write deadline | Drain returns the caller context error; later socket failure still completes the receipt and releases capacity. |
| TCP half-close | A response whose receipt completed before the read-side EOF remains readable by the peer. |
| TCP reset (`SO_LINGER=0`) | The server session closes, its connection slot is released, later sends return `core.ErrClosed`, and outbound accounting reaches zero. |
| 128 idle real connections | Shutdown closes the listener and every session within a bound, leaving the active-session count at zero. |

Run only this fast matrix with:

```sh
go test -count=1 -timeout=2m -v ./transport/tcp -run '^TestTCPFault'
go test -race -count=1 -timeout=3m ./transport/tcp -run '^TestTCPFault'
```

The injected writer deliberately exercises both invalid short writes
(`n < len(p), err == nil`) and valid partial progress with a non-nil error. Go's
writer contract does not permit KPro to treat the former as success.

### Thousand-connection shutdown

The real-socket thousand-connection case is opt-in so ordinary unit and race
runs do not consume thousands of descriptors and goroutines:

```powershell
$env:KPRO_TCP_STRESS_CONNECTIONS='1000'
go test -count=1 -timeout=3m -v ./transport/tcp -run '^TestTCPStressShutdownThousandsOfConnections$'
```

```sh
KPRO_TCP_STRESS_CONNECTIONS=1000 \
  go test -count=1 -timeout=3m -v ./transport/tcp \
  -run '^TestTCPStressShutdownThousandsOfConnections$'
```

The client uses bounded connection retries because a burst can temporarily
fill an operating system's listen queue. The test does not pass until all
configured connections are active at the same time, shutdown succeeds, all
client sockets observe closure, and the server reports zero active sessions.

### Configurable real-socket soak

The soak case keeps multiple real TCP request/reply streams active, verifies
every decoded response, performs bounded shutdown, forces garbage collection,
and records:

- completed round trips and observed message throughput;
- heap allocation and heap-object counts before and after the exercise; and
- goroutine counts before startup and after shutdown.

It also applies deliberately generous post-GC heap/object guards and requires
the goroutine count to converge. Those guards catch large retained-state leaks;
they are not a replacement for examining a heap/goroutine profile during a
long deployment-specific run.

Example 30-minute run:

```powershell
$env:KPRO_TCP_SOAK_DURATION='30m'
$env:KPRO_TCP_SOAK_CLIENTS='64'
$env:KPRO_TCP_SOAK_PAYLOAD_BYTES='1024'
go test -count=1 -timeout=35m -v ./transport/tcp -run '^TestTCPSoakEchoStability$'
```

```sh
KPRO_TCP_SOAK_DURATION=30m \
KPRO_TCP_SOAK_CLIENTS=64 \
KPRO_TCP_SOAK_PAYLOAD_BYTES=1024 \
  go test -count=1 -timeout=35m -v ./transport/tcp \
  -run '^TestTCPSoakEchoStability$'
```

`KPRO_TCP_SOAK_DURATION` is the enable switch. Client and payload settings
default to 32 and 256 bytes when omitted.

## Manual CI Evidence

The `Transport resilience` workflow in
`.github/workflows/transport-resilience.yml` is intentionally manual. One run
executes:

1. the deterministic TCP matrix under the race detector;
2. shutdown of 1,000 simultaneous real TCP connections; and
3. a two-minute, 64-client real-socket echo soak; and
4. the single-host TCP P0 crash, staircase, burst, descriptor, CPU, and memory
   matrix in isolated Linux network namespaces.

It uploads the three verbose Go-test logs plus the P0 environment, binary
hashes, resource snapshots, assertions, and cleanup evidence as the
`transport-resilience` artifact. See
[`scripts/resilience/README.md`](../scripts/resilience/README.md) for the case
contract and local invocation. Use a longer environment-owned run for release
workloads whose connection lifetimes, payloads, TLS, proxies, or handler
latency differ materially from that fixed repository exercise.

## Current Local Smoke Observation

On 2026-08-07, the new tests were exercised on Windows with Go 1.26.5:

| Exercise | Observation |
| --- | --- |
| Deterministic matrix under `-race` | Passed. |
| Real-socket shutdown | 1,000 simultaneous connections; four runs observed the shutdown phase at 26-27 ms. |
| Development soak | 60 seconds, 64 clients, 256-byte payload, 6,823,082 completed round trips, about 113,709 messages/second. |
| Soak retained state | Post-GC heap changed from 2,019,120 to 1,442,320 bytes; heap objects from 3,337 to 3,065; goroutines returned from 2 to 2. |

These numbers are one smoke observation from an otherwise shared development
machine. They establish that the harness ran and its invariants passed; they
must not be used as a stable performance baseline or production capacity
claim.

## Descriptor-exhaustion recovery observation

On 2026-11-19, a Linux amd64 P0 run limited the TCP example server to 128 file
descriptors and attempted 256 concurrent client connections. Before the fix,
`Accept` returned `EMFILE` around client dial 119; the transport returned that
error, the process stopped, and an eight-connection post-pressure probe was
refused.

The TCP accept loop now retries errors reported by `net.Error.Temporary()` with
exponential backoff from 5 milliseconds to a maximum of one second. A
successful accept resets the delay. Permanent errors still terminate serving,
while context cancellation or stopped admission interrupts a pending retry
without waiting for the backoff ceiling.

The same target host then ran the fixed Linux binary in two isolated network
namespaces. The server reached its exact 128/128 descriptor limit and remained
alive. The overload window completed 7,965,411 byte-validated responses with
zero validation errors; seven clients observed expected connection resets and
249 reached the measurement deadline. Without restarting the server, the
post-pressure probe completed 941,532 responses with zero validation or I/O
errors. Test namespaces and processes were removed, and the host loopback qdisc
remained `noqueue`.

This proves recovery for the stated Linux host and fault shape. It does not
promise that clients see no failures during descriptor exhaustion: callers
must still handle refused, reset, or timed-out connections. The raw local
workspace evidence is retained under
`tmp/.kpro-p0-20261119/fd128-fixed-evidence/`.

## Current-candidate stress and soak observation

On 2026-11-20, the current working-tree Linux amd64 test binary repeated the
opt-in shutdown case with `KPRO_TCP_STRESS_CONNECTIONS=1000` and an 8,192 file
descriptor limit. All 1,000 connections were simultaneously active, shutdown
completed in 36 ms, every client observed closure, and the test passed with a
30,328 KiB peak RSS. No test process remained. Target-host evidence is retained
under `~/kpro/tcp-1000-20261120-v1/`.

The 24-hour soak started on 2026-11-19 with 16 clients, a 1,024-byte payload,
and `GOMAXPROCS=4`, but it was intentionally stopped at 15 hours 37 minutes at
the user's request. The wrapper correctly recorded `RESULT=ERROR` and exit code
143, so this is not a passing 24-hour soak. The final sample still showed 40
file descriptors, 13 threads, 8,396 KiB RSS, and the expected roughly four CPU
cores of load; no residual process remained. These samples show no obvious
resource drift before cancellation, but the final Go-test shutdown, post-GC,
and retained-state assertions did not execute and cannot be inferred.

## Semantics And Limits

- A successful write receipt means the complete transport write call returned
  successfully. It does not prove peer receipt or application processing.
- A drain context timeout stops waiting; it does not cancel or roll back an
  already executing socket write. Terminal shutdown closes that socket after
  the bounded drain phase.
- The half-close case waits for the response receipt inside the accepted
  handler. It does not introduce a new guarantee that arbitrary background
  work may send after a session has observed EOF.
- An RST may race with bytes already accepted by the local kernel. The test
  therefore asserts bounded cleanup and closed-state semantics, not a specific
  application-delivery result.
- KCP, QUIC, UDP, and WebSocket already share the outbound accounting and
  receipt/drain contract tests. Their protocol-specific loss, handshake, and
  interoperability matrices remain separate from this TCP socket-fault suite.
