# Protocol Data Accuracy Testing

This guide records the repository-owned data-accuracy checks that complement
the TCP-specific fault and fragmentation matrix. The checks prove exact
application-data behavior under their stated topology; they are not a
production SLA, a capacity certification, or evidence for an untested proxy,
TLS terminator, kernel, or deployment path.

## Shared message-transport suite

`transport/transporttest.RunMessageDataAccuracy` is wired into TCP, KCP, QUIC,
UDP, and WebSocket. Each run has these explicit conditions:

- eight protocol-native peers, each with a disjoint sequence space;
- 64 messages per peer and two messages in flight per batch;
- flags and message IDs that vary by message;
- binary payload sizes from 0 through 4,096 bytes, including codec boundaries;
- payload bytes derived from both client identity and sequence; and
- a server-side comparison before echo plus a client-side comparison after
  receipt.

A response fails if it is missing, duplicated, delivered to another peer, has
the wrong flags, ID, or sequence, or differs by one payload byte. The batch
size deliberately stays below the four-entry send queue in the public contract
harness. Queue saturation has separate tests and is not a valid precondition
for the no-overload accuracy case.

Run the suite with:

```sh
go test -race ./transport/tcp ./transport/kcp ./transport/quic \
  ./transport/udp ./transport/websocket \
  -run '^TestMessageTransportDataAccuracy$' -count=10
```

## Cross-host tools

The following commands validate protocol-native responses rather than merely
counting throughput:

- `benchmark/cmd/tcp-loadgen` validates KPro fields, client attribution,
  disjoint sequences, and every payload byte;
- `benchmark/cmd/message-loadgen` applies the same protocol-native checks to
  UDP, KCP, and QUIC message transports;
- `benchmark/cmd/websocket-loadgen` applies the same checks after RFC 6455
  frame decoding;
- `benchmark/cmd/sse-loadgen` validates stream identity, a strictly contiguous
  per-stream sequence, event framing, and every data byte;
- `benchmark/cmd/http-loadgen` requires the selected HTTP/1.1, HTTP/2, or
  HTTP/3 protocol, the requested TLS version where applicable, status 200,
  and an exact raw binary echo;
- `benchmark/cmd/grpc-loadgen` validates every byte returned by the generated
  unary `EchoBytes` RPC; and
- `benchmark/cmd/grpc-stream-accuracy` registers test-only bidirectional,
  client-streaming, and server-streaming RPCs. It validates every streamed
  byte, client-stream summaries, response ordering, half-close/EOF behavior,
  cancellation, invalid input, and healthy recovery without changing the
  public proto.

`benchmark/cmd/http-accuracy-server` exposes only the raw binary echo needed by
the H2/H3 diagnostic. Its self-signed certificate is test-only. The load
generator explicitly skips verification only for this selected test endpoint;
production clients must use an authenticated certificate chain.

For every fixed-duration load, a request interrupted by the common measurement
deadline is reported as a timeout and is not counted as completed. Any
validation error or non-deadline I/O error makes the load generator fail.

## Recorded observation: 2026-11-18

The Windows amd64 client host connected directly to the Linux amd64 server.
Teleport handled artifact transfer and server management.
Workload traffic used a direct network connection. Go 1.26.11 built the working-tree
candidate. Server artifacts were cross-compiled with `CGO_ENABLED=0` and
verified by SHA-256 before execution.

| Protocol and window | Concurrent shape | Completed and exactly validated | Validation errors | Unexpected I/O errors |
| --- | --- | ---: | ---: | ---: |
| TCP, 30 s mixed plus 120 s mixed/slow | 64 then 136 connections; 1/64/1,024/4,096 bytes | 5,926,213 responses | 0 | 0 on healthy clients |
| UDP, 30 s | 48 peers; 1/64/1,024 bytes | 283,788 datagrams | 0 | 0 |
| KCP, 30 s | 64 sessions; 1/64/1,024/4,096 bytes | 226,278 responses | 0 | 0 |
| KPro QUIC, 30 s | 64 connections and streams; four payload sizes | 207,049 responses | 0 | 0 |
| WebSocket, 30 s | 64 connections; four payload sizes | 1,164,592 binary messages | 0 | 0 |
| SSE, 30 s | 64 streams; 16/64/1,024/16,384 bytes | 16,518,019 events | 0 | 0 |
| HTTP/2, 30 s | 64 physical transports; four payload sizes | 170,718 responses | 0 | 0 |
| HTTP/3, 30 s | 64 QUIC transports; four payload sizes | 88,751 responses | 0 | 0 |
| gRPC unary `EchoBytes`, 30 s | 64 client connections; four payload sizes | 151,394 responses | 0 | 0 |
| gRPC bidirectional stream, 30 s | 64 connections and streams; four payload sizes | 182,621 messages | 0 | 0 |

The cross-host total is 24,919,423 completed application data units. This sum
is an integrity count, not a throughput comparison between unlike protocols.
TCP's intentionally slow clients ended with eight expected connection errors
after per-session outbound saturation; every healthy client remained error
free, and the slow-client result was recorded separately from the exact
completed-response count.

The shared message-transport suite passed ten race-enabled Windows runs and ten
Linux runs for each of TCP, KCP, QUIC, UDP, and WebSocket. Each environment
therefore validated another 25,600 exact messages. Six additional TCP state
machine seeds passed on both systems with identical event histories: 6,192
complete messages, 251 incomplete frames that never reached the handler, and
650 reconnects per environment.

Temporary listeners on ports 38088 through 38090, 38401, 38442 through 38444,
38501, and 39090 were stopped after testing. A final process and socket check
found no remaining test server. The detailed summary and binary hashes are retained under
`tmp/.kpro-tcp-crosshost-20261118/` in the test workspace.

## Recorded P1 impaired-network observation: 2026-11-19

The current working-tree candidate, rooted at `d9f7aa9`, was cross-compiled as
static Linux amd64 binaries and run on the same 16-CPU, 31 GiB Linux host in
two isolated network namespaces joined by a veth pair. SHA-256 hashes were
captured before execution. This is a working-tree observation, not clean-commit
release evidence.

The repository-owned P1 runner used 16 protocol-native clients and eight-second
windows. Reliable protocols used 64- and 4,096-byte payloads; UDP used 64 and
1,024 bytes because the example endpoint deliberately limits the complete
KPro packet to 2,048 bytes. Every protocol/payload pair ran four phases:

| Phase | Bidirectional network condition | Completed and exactly validated | Validation errors | Unexpected I/O errors |
| --- | --- | ---: | ---: | ---: |
| Baseline | No netem qdisc | 37,312,592 | 0 | 0 |
| Latency | 12 ms delay, 4 ms jitter, 25% correlation, 20 Mbit/s | 404,454 | 0 | 0 |
| Fault | 8 ms delay, 3 ms jitter, independent 0.2% loss, 0.1% duplication, 0.5% reordering, 20 Mbit/s | 454,104 | 0 | 0 |
| Recovery | Both qdiscs removed without restarting the server | 37,831,581 | 0 | 0 |

The total was 76,002,731 completed application data units across TCP, UDP, KCP,
KPro QUIC, WebSocket, SSE, HTTP/2, HTTP/3, unary gRPC, and bidirectional gRPC.
All 20 fault windows recorded real packet loss; the minimum observed combined
qdisc drop count was 13. Raw UDP did not receive carrier duplication or
reordering because the transport is explicitly best effort and does not claim
application-level deduplication or ordering. Every reliable protocol received
the complete fault profile.

The weakest post-fault throughput recovery was 89.8% of its matching baseline,
above the predeclared 70% gate. Among TCP, WebSocket, and SSE, the largest
post/baseline p99 ratio was 1.09, below the 3x gate. Test processes and
namespaces were removed, and the host loopback qdisc remained `noqueue`.
The raw summaries, qdisc counters, process snapshots, hashes, and cleanup state
are retained under `tmp/.kpro-p1-20261119/p1-full-20261119-v3/`.

## Recorded streaming and TLS extension: 2026-11-20

The Windows client and the same Linux server first completed direct cross-host
coverage that was missing from the earlier matrix. Sixteen native clients used
64- and 4,096-byte payloads for 30 seconds per case:

| gRPC stream kind | Completed and exactly validated | Validation errors | Unexpected I/O errors |
| --- | ---: | ---: | ---: |
| Client streaming | 1,531,520 messages | 0 | 0 |
| Server streaming | 1,588,954 messages | 0 | 0 |

The client-stream response count and SHA-256 digest had to match every sent
batch. Server-stream responses had to carry the expected index and exact
payload, followed by EOF. Separate probes verified `InvalidArgument` for an
empty client stream and an invalid server-stream request, `Canceled` after
client cancellation, and a successful healthy RPC immediately afterward.

The direct TLS matrix then ran HTTP/1.1 over HTTPS with TLS 1.2 and 1.3,
HTTP/2 with TLS 1.2 and 1.3, and HTTP/3 with TLS 1.3. Each combination used 16
clients, 64- and 4,096-byte payloads, and eight-second windows. All ten windows
completed 349,503 exact responses with zero validation or unexpected I/O
errors, and each response negotiated the requested application protocol and
TLS version. This validates KPro's direct test endpoint with its generated
self-signed certificate; it does not validate certificate trust, rotation, or
a deployment-owned cipher policy.

The single-host impaired-network runner was extended with client- and
server-streaming gRPC. The additive run covered baseline, bidirectional
latency/jitter/rate limiting, bidirectional 0.2% loss plus 0.1% duplication and
0.5% reordering, and recovery for both payload sizes. All 16 windows passed,
with 5,460,736 exact messages, zero validation errors, and zero unexpected I/O
errors. The four fault cases recorded 68, 55, 69, and 42 combined qdisc drops.
The weakest recovery throughput was 100.4% of its baseline, above the 70%
gate. Namespaces were removed and the host loopback qdisc remained `noqueue`.
Evidence is retained on the target under
`~/kpro/p1-streaming-20261120/result/`.

A test-only Go reverse proxy was also exercised to avoid confusing a direct
TLS result with a proxy result. HTTP/1.1 4,096-byte traffic intermittently
returned `unexpected EOF` when either the proxy or a pure `net/http` backend
was a Go 1.26.11 `CGO_ENABLED=0` Windows-to-Linux cross-build on this CentOS 7
host (Linux 3.10, glibc 2.17). A Go 1.19.12 proxy plus Go 1.19.12 pure
`net/http` backend completed three consecutive 32,000-request runs with zero
errors; a Go 1.26.11 pure `net/http` backend under that same native proxy still
reproduced an intermittent EOF. Direct access to the cross-built KPro backend
completed 32,000 requests without error. The A/B therefore does not identify a
KPro-specific defect, but the test proxy path is not accepted as passed. A
target production proxy or load balancer on a supported deployment OS remains
required.

## Evidence limits and remaining work

The observations above close the immediate multi-client, mixed-size direct-path
accuracy gap and the repository's single-host P1 impaired-network gate for the
listed protocols and conditions. They do not prove:

- impaired client- and server-streaming behavior across independent
  client/server hosts or through a target production network path;
- behavior through the actual production reverse proxy, load balancer, TLS
  termination, NAT, or service mesh;
- multi-hour stability, leak freedom, or application capacity under a real
  business workload;
- persistence, idempotency, transactional effects, or restart recovery in an
  application built on KPro; or
- detection of arbitrary corruption that still forms a valid KProV1 frame.
  KProV1 has no application checksum, so that guarantee requires an explicit
  protocol-version or application-envelope design decision.

Each deployment must rerun the relevant protocol matrix through its real path
and retain raw output, resource telemetry, configuration, binary digests, and
cleanup evidence.
