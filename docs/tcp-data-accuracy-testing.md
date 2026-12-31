# TCP Data Accuracy Testing

This guide defines KPro's repository-owned TCP data-accuracy contract. It
complements throughput, resilience, and codec tests. A throughput result is not
an accuracy result unless the client can distinguish every connection and
request and verifies every returned field and payload byte.

## Accuracy invariants

For a healthy connection and an accepted request, the suite verifies:

1. **Integrity**. Message ID, sequence, payload length, and every payload byte
   match the request-specific expected value.
2. **Connection attribution**. A response is returned only to the connection
   that sent its request, even when different clients use the same message ID
   and sequence.
3. **Framing**. Fragmented writes and coalesced writes still produce exactly
   the original message boundaries.
4. **Cardinality**. Each expected response is observed once, with no duplicate,
   missing, or unsolicited response on a connection that remains healthy.
5. **Ordering**. Responses on one TCP stream retain the accepted request order.
6. **Lifecycle isolation**. A closed connection's response cannot appear on a
   replacement connection that reuses the same message ID and sequence.
7. **Failure atomicity**. A client observes either a complete valid frame or a
   transport error. An incomplete frame is never delivered to the handler as a
   message.

The test oracle uses connection-specific payload bytes in addition to the KPro
sequence. A sequence alone is insufficient because independent clients may use
the same value.

## Deterministic automated cases

### TCP-ACC-001 Concurrent connection isolation and mixed sizes

**Preconditions**

- Start a loopback TCP server with a 4,096-byte payload limit and bounded send
  queues.
- Use independent clients whose sequences all start at one.
- Derive every payload from client ID, connection epoch, request ordinal, and
  payload size.

**Execution**

- Start all clients together.
- On every connection, submit batches of in-flight frames in a single socket
  write.
- Rotate payload sizes through 1, 2, 7, 19, 20, 21, 31, 32, 63, 64, 127, 128,
  1,023, 1,024, 1,025, 2,048, 4,095, and 4,096 bytes.
- Introduce deterministic handler delay so work from different connections is
  interleaved.

**Verification**

- Every client receives the expected message ID and sequence in stream order.
- Every returned payload is byte-for-byte equal to that client's expected
  payload.
- The handler count equals the total request count.
- No client receives an extra response.

**Postconditions**

- Close every client, shut down the server, and require the active-session and
  outbound accounting to return to zero.

### TCP-ACC-002 Fragmented and coalesced frames

**Preconditions**

- Start one TCP server and one client with a bounded deadline.

**Execution**

- Send one frame with the header split into single-byte writes and the payload
  split into unequal chunks.
- Send several differently sized frames together in one socket write.

**Verification**

- The fragmented frame produces one exact response.
- The coalesced bytes produce the original number of responses, in order, with
  exact payloads and no trailing response.

**Postconditions**

- Close the connection and stop the server.

### TCP-ACC-003 Slow fragmented network with healthy peers

**Preconditions**

- Place one client behind a loopback TCP proxy that forwards both directions in
  small chunks with a fixed delay.
- Connect additional clients directly to the same server.

**Execution**

- The proxied client sends mixed payload sizes while direct clients perform
  concurrent mixed-size request/reply traffic.

**Verification**

- The slow client receives every complete response byte-for-byte correctly.
- Direct clients receive only their own exact responses.
- No validation or framing error is hidden as a timeout.

**Postconditions**

- Close proxy sockets, client sockets, and the server without retained
  sessions.

### TCP-ACC-004 Reconnect generation isolation

**Preconditions**

- Start a handler that can hold the response for one identified connection
  epoch.

**Execution**

- Send an epoch-one request and close its connection while the handler is held.
- Open a new connection and send an epoch-two request using the same message ID
  and sequence.
- Release the old handler after the new response has arrived.

**Verification**

- The new connection receives only the epoch-two response.
- The old delayed response never appears on the new connection.

**Postconditions**

- Release all handler gates and close both sessions before shutdown.

### TCP-ACC-005 Accepted data survives quiesce and drain

**Preconditions**

- Start a server whose send queue can contain the complete test batch.

**Execution**

- Submit a coalesced batch of uniquely identified requests.
- Wait until every request has entered the handler, then quiesce the transport
  and drain outbound writes.

**Verification**

- Every accepted request has one exact response.
- No response follows the expected batch.
- Drain leaves no pending writes or bytes.

**Postconditions**

- Close the peer and complete terminal shutdown.

## Extended deterministic and environment cases

### TCP-ACC-006 Queue saturation outcome ledger

**Preconditions**

- Configure a deliberately small per-session send queue and pending-byte
  budget.
- Assign a unique identity to every attempted response.

**Execution**

- Block one peer from reading, submit four accepted responses, and continue
  until the session reports overload and then closed state.
- Exchange an exact response on a separate healthy session while the saturated
  session is being finalized.

**Verification**

- Every response accepted by the saturated session has an explicit terminal
  write result, with no partial frame exposed to the peer.
- The first rejected response is classified as `core.ErrSendQueueFull`; later
  attempts are classified as `core.ErrClosed` and never appear on the wire.
- Healthy connections contain no identity from the saturated connection.
- Queue counts and bytes return to zero.

**Postconditions**

- Close both peers and require every accepted write to be accounted as
  succeeded, failed, or dropped.

### TCP-ACC-007 Target-path network impairment

**Preconditions**

- Use an isolated target Linux network namespace or equivalent dedicated test
  path so traffic shaping cannot affect unrelated services.

**Execution**

- Apply declared latency, jitter, bandwidth, loss, duplication, and reordering
  inside an isolated namespace. Repeat between separate client and server hosts
  for deployment evidence.
- Run the connection-specific mixed-size oracle through every profile.

**Verification**

- Successful responses remain byte-exact and correctly attributed.
- Failed operations end as classified timeout or connection errors, never as a
  successfully decoded corrupt or partial frame.

**Postconditions**

- Remove the shaping rules and verify the namespace or dedicated interface is
  back to its recorded baseline.

### TCP-ACC-008 Seeded state-machine run

**Preconditions**

- Record the random seed, binary digest, limits, and environment.

**Execution**

- Generate mixed payload sizes, connection opens and closes, duplicate KPro
  sequences, handler delays, batching, fragmented writes, and incomplete-frame
  disconnects from the recorded seed.

**Verification**

- Validate the complete send, handler, outbound, and receive event history
  against the seven accuracy invariants.
- Persist every failing seed as a deterministic regression case.

**Postconditions**

- Close all generated connections and retain the seed and minimized failure
  input with the run evidence.

## Existing complementary cases

The cases above run with the ordinary `transport/tcp` tests. The following
existing checks remain part of the overall contract:

- `codec/kpro_test.go` checks golden bytes, every stream split boundary,
  decoder agreement, malformed headers, trailing packet data, and fuzz seeds.
- `transport/tcp/owned_buffer_test.go` checks inbound and outbound buffer
  ownership and payload mutation boundaries.
- `transport/tcp/fault_injection_test.go` checks short writes, write errors,
  slow drains, half-close, reset, receipt completion, and capacity release.
- `transport/tcp/stress_test.go` provides opt-in thousand-connection shutdown
  and real-socket soak coverage.

## Execution

Run deterministic data-accuracy cases:

```sh
go test -count=1 -timeout=3m -v ./transport/tcp -run '^TestTCPDataAccuracy'
go test -race -count=1 -timeout=5m ./transport/tcp -run '^TestTCPDataAccuracy'
```

Run the complete deterministic TCP accuracy and fault layer:

```sh
go test -race -count=1 -timeout=5m ./transport/tcp \
  -run '^(TestTCPDataAccuracy|TestTCPFault)'
```

Long-running soak and thousand-connection execution remain environment-enabled
as documented in [Transport Fault Injection And Soak Testing](transport-resilience-testing.md).

## Evidence limits

Loopback tests prove framework behavior under their declared process, socket,
and timing conditions. They do not replace cross-host tests through the target
kernel, proxy, TLS termination, or network path. Link loss, jitter, bandwidth
limits, and resets should also be exercised in the target Linux topology before
making a production workload claim.

## Current observation

On 2026-11-18, the working-tree candidate based on `4af3ee0` was exercised with
Go 1.26.11. On Windows amd64:

- the complete `benchmark/cmd/tcp-loadgen` and `transport/tcp` package tests
  passed;
- the same two packages passed under the race detector; and
- all seven `TestTCPDataAccuracy` cases passed ten consecutive runs.

The current source was then cross-compiled with `CGO_ENABLED=0` for Linux amd64
and transferred with SHA-256 verification to the Linux test host. The original
five accuracy cases passed ten consecutive runs there, for 50 case executions
and 14,970 byte-exact expected responses. The queue ledger and seeded state
machine then passed ten consecutive runs. Each seeded run used seed 1263555151
and verified 1,042 complete messages through send, handler, outbound admission,
and receive, while 48 incomplete frames caused no handler call across 119
reconnections. The saturated session recorded four accepted writes with
explicit failed or dropped results, one overload rejection, and five later
closed-state rejections, while the separate healthy response succeeded.

The complete seven-case suite also passed two Linux network-namespace profiles:

- 12 ms delay with 4 ms jitter and 25% correlation; and
- 8 ms delay with 3 ms jitter and 25% correlation, 0.2% loss, 0.1%
  duplication, 0.5% reordering, and a 20 Mbit/s rate limit.

The namespace and qdisc were removed after execution, and the host loopback
remained on its original `noqueue` qdisc. The deterministic TCP fault matrix
and all load-generator unit tests also passed. Retrieved logs and their
verified digests are under
`tmp/.kpro-tcp-accuracy-152-20261118/evidence-b85sJu/`.

This observation completes TCP-ACC-001 through TCP-ACC-006 and the recorded
fixed-seed form of TCP-ACC-008 for the stated loopback environments. It also
completes a same-host isolated-namespace exercise of TCP-ACC-007.

The next campaign used the Windows host as an independent client and the Linux
host as the server over the direct network path. Four
30-second loads followed by four 120-second loads validated 5,926,213 exact
responses across 1, 64, 1,024, and 4,096-byte payloads. The 120-second group
included 64 healthy and eight deliberately slow connections. Healthy clients
reported zero validation and I/O errors; the slow connections were closed as
expected when their per-session outbound queues saturated.

Six additional deterministic seeds (`1`, `42`, `20261118`, `2147483647`,
`81985529216486895`, and `7640891576956012809`) passed on both Windows and
Linux. Each environment observed 6,192 complete messages with identical send,
handler, outbound-accept, and receive counts, while 251 incomplete frames never
reached the handler across 650 reconnects. Set `KPRO_TCP_ACCURACY_SEED` to
replay one seed.

This completes the immediate cross-host direct-path and multi-seed items for
the stated systems. TLS/proxy/load-balancer combinations and a deployment-
specific multi-hour execution remain open. Cross-protocol evidence is recorded
in [Protocol Data Accuracy Testing](protocol-data-accuracy-testing.md).
