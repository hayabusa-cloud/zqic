# Verification

Run these checks from the repository root with Go 1.27 or later. `GOWORK=off` selects the checked-out module. The native service uses local UDP sockets and io_uring on Linux 6.18 or later. The service builds on amd64, arm64, riscv64 and loong64. The default arm64 build requires FEAT_LSE2. The race run needs a supported architecture, cgo and a C compiler.

The loopback test and other [direct TLS opening tests](../transport.md#opening-a-connection) call `PrepareOpening`. In Go’s FIPS 140 mode, this call returns an error before the handshake starts.

If startup fails with `fd: no memory`, check the soft and hard `RLIMIT_MEMLOCK` limits with `ulimit -Sl` and `ulimit -Hl` in Bash. Both values are in KiB. Each default ring registers 64 MiB of buffers, and the kernel can also charge the queues. [urex recommends](https://github.com/hayabusa-cloud/urex/blob/v0.3.0/docs/performance.md#locked-memory) starting with 80 MiB (81920 KiB) per default ring across all processes under the same account.

```sh
GOWORK=off go list ./...
GOWORK=off go test ./...
GOWORK=off go vet ./...
GOWORK=off go test -cover ./...
GOWORK=off go test -race ./...
```

To check [write ownership](host/retries.md), run the following cases on Linux. A refused append schedules no completion. Revocation after four of six bytes reports exactly four accepted bytes. A replacement message starts on a fresh stream. Only a separate blocked `Write` or `Writable` requests `OnWritable`.

In `TestServiceCloseDuringGrant`, the grant closes the service. Whether it returns true or false, both writes complete once with `urex.ErrClosed`. The parked write reports four accepted bytes and the new write reports zero.

```sh
GOWORK=off go test -count=1 -timeout=120s -run '^TestService(AppendRefusal|AppendIndependentWriters|GuardedAppend|FramedAppend|AppendWritable|BlockedAppendWaitsForGrantWake|CloseDuringGrant)$' .
```

For a TLS or service-admission change, run the opening tests on Linux. They exercise mutual TLS, streams and DATAGRAMs over IPv4 and IPv6. They also check what a client write reports when the server declines its certificate, and how deadlines and pending sends affect error callbacks. [Opening tests](../service_opening_linux_test.go)

```sh
GOWORK=off go test -count=1 -run '^Test(PrepareOpening|ServiceDirectOpening|ServiceOpening)' .
```

For stream opening, check each direction across grants, a held send, loss and withdrawal. The native tests exercise guarded writes, a reply on the first grant and an idle receiver admitting a silent peer. A retained reader must hold its slot even after the sender reports that it is blocked.

```sh
GOWORK=off go test -count=1 -run '^Test(Service)?(StreamAvailable|PeerStreamWindow)' .
GOWORK=off go test -count=1 -run '^Test(StreamReceive|StreamReaderReadable|StreamReaderResetObservations|ReceiveWindowPublication|Implicit|PeerStreamFirstControl|PeerStreamReplyAtIntroduction|ServiceReplyOnFirstGrant|CloseDuringStreamIntroduction|StreamCredit.*OwnerClose|FeedbackRejectedRequest)' .
GOWORK=off go test -run '^$' -bench '^Benchmark(ZeroWindowOpen|PeerStreamReceive|ImplicitReader|ImplicitStopRead)$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

`BenchmarkZeroWindowOpen` opens 64 bidirectional streams per flight with zero reply credit. Compare `waiting` with `granted`, which includes the first one-byte grant. Both cases include stream records and map growth and exclude flight setup and packet output.

`BenchmarkPeerStreamReceive` measures the first frame on each of 64 peer streams per flight. It includes stream setup and excludes flight and frame construction. Compare `initial` (one byte received) with `first-grant` (an empty frame and a grant of 64 bytes). For a one-byte frame with FIN, compare eager delivery (`fin`), a retained reader (`retained-fin`) and a missing 20-byte prefix (`gap-fin`). The `short-gap-fin` case leaves 16 missing bytes before a 48-byte suffix. All possible gaps fit inline.

The `empty` and `empty-offset` cases receive no payload and no FIN. The former uses offset zero. The latter charges 64 bytes of connection credit per stream. Compare both with `initial` at the two receive capacities.

Compare `reset` (RESET_STREAM with final size zero) and `reset-at-zero` (RESET_STREAM_AT with final size four and no promised bytes) with `fin`. Both `reset-at-prefix` and `reset-at-gap` promise two bytes. These cases measure the reset frame alone. None needs payload or gap storage.

`TestStreamReceiveFirstFrameAllocations` checks when a separate bitmap becomes necessary. A FIN carrying one byte crosses that threshold at offset 1,025. An empty FIN crosses it at final size 1,026. After a reliable reset, even a matching empty FIN leaves the cursor unbacked. A first payload reaching the final size leaves at most its starting offset in possible gaps. A complete first prefix needs only a copy for a retained reader.

`TestStreamReaderResetObservations` checks repeated reads with the largest application error code. The first observation can allocate the error value. Reader copies share it even if a reliable reset later shortens the promised prefix.

For final sizes, vary the assigned offset independently of the reliable
prefix. Check a gap, a stopped reader and a peer stop while the sender
waits for credit. A conflicting end must leave the first size intact.
Rejecting an overlap must preserve both the stream and connection credit.
An interrupted `OnStream` must not trigger a size callback while unwinding.
Check the reply reset before and after the first request byte with only
one endpoint granting reliable reset. A stopped append can have accepted
more bytes than the peer's final size.

```bash
GOWORK=off go test -count=1 -run '^Test(StreamFinalSize|ConnStreamConflicting|StreamWriter(ReliablePrefix|ProtectedStop|ResetAt)|PeerStreamReplyReset|Service(DirectOpening|StopDuringReply))' .
```

`BenchmarkImplicitReader` looks up a reader and waits for one byte on each of 64 implicitly opened streams. Each starts with 64 bytes of credit. Compare the wait alone with an increase to 128 bytes, one byte with or without FIN, and a reset. `BenchmarkImplicitStopRead` stops each stream directly. At capacities of 128 and 65,536 bytes, both benchmarks include record creation and map growth. Flight setup, opening the higher ID and building frames run outside the timer.

For local ACKs, check range eviction, the delay on each side of a pending send and duplicate delivery across a service handoff. The benchmark measures PING dispatch and ACK policy with consecutive and alternate packet numbers. It excludes packet encoding and socket I/O.

```sh
GOWORK=off go test -count=1 -run '^Test(AckManagerReceiveFloor|AckManagerBoundedHistory|AckManagerFiniteReceiveSet|ApplicationACKAcrossEviction|ServiceACKAfterEviction)$' .
GOWORK=off go test -run '^$' -bench '^BenchmarkConnReceivePing$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For CRYPTO reassembly, check all three levels and the transition from Initial to Handshake on urex. The client sends disjoint parts of one ClientHello in two datagrams. The benchmark fills a 4 KiB window in 32 chunks, with zero, eight or sixteen gaps before repair. Each iteration includes one read and excludes window allocation and TLS parsing.

```sh
GOWORK=off go test -count=1 -run '^Test(CryptoReceiveWindow|CryptoStateSparseWrap|ServiceOpeningCryptoEnd|CryptoConsumedPrefix|RingBufferGapOverflow)$' .
GOWORK=off go test -run '^$' -bench '^BenchmarkCryptoReassembly$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

To measure the cost of a urex owner turn on a listening socket, run the same wake and poll with zero, 64 and 1,024 pending accepts. Socket capacity is fixed. TLS preparation, registration and shutdown are outside the timed loop.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceArmedAccepts$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

To measure listener turnover, the benchmark cancels the oldest or newest reservation and registers a replacement using preallocated opening state. The selection cases route 0-RTT datagrams ahead of their Initial, leaving the accepts armed. They cover a fixed 1,500-byte datagram with a match at either end, alternating 1,500 and 1,300 bytes, and cycling through three sizes with matches spread across the queue. TLS setup, teardown and socket I/O are outside the timed loop.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceAcceptQueue$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

To measure storage for the first waiting accept, run the benchmark below. It arms and withdraws the same prepared server at slot zero or slot 65,535 in a provisioned CID registry. Each iteration starts with an empty listener. `TestServiceFirstAcceptAllocations` checks the public `Service.Accept` call on a newly bound socket.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceFirstAccept$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

To measure connection admission, run the slot benchmarks at capacities 1, 64 and 1,024. They time filling and retiring all slots, a retry at capacity, and reuse of the lowest slot followed by a retry. At 64 and 1,024 slots, `reuse-distant` releases and reclaims the first and last slots of a full endpoint. These workloads exercise the shared endpoint registry directly.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpointAdmission$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For CID routing, give each of 1,024 connections one or eight active eight-byte IDs. Compare exact hits and misses with a complete packet turn that seals a PADDING packet and opens it on the endpoint. Setup and socket I/O are outside the timer. The tests force collisions across a retirement, compaction and slot reuse, and measure the first issuance of all remaining IDs on a full endpoint.

```sh
GOWORK=off go test -count=1 -run '^Test(EndpointRouteCollisions|EndpointCIDIssueAllocs|EndpointCIDIngressAllocs|ServerPreferredCIDHandoff)$' .
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpointRoute$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

The idle-turn benchmark calls `Endpoint.Service` and `Endpoint.Prepare` with established clients and no queued output. It covers full endpoints of 1, 64 and 256 slots and a single route at either end of 65,536 slots. The last-slot case reserves the preceding slots before timing starts.

The timed cases negotiate 30 seconds of idle time. Compare a quiet socket with one rotating recipient among 256 connections, then give every connection input on a socket with 64 clients or just one. Each receipt delivers authenticated PADDING and restarts the idle timer without requesting an ACK. These cases include frame dispatch and exclude TLS, packet protection and UDP I/O.

```sh
GOWORK=off go test -run '^Test(Endpoint(Idle.*|ResetPeer.*|StatelessResetSharedPeer|MembershipDuringCloseCallback|DeadlineAfterServiceCallback|TurnAcrossVacantSlots)|ServiceIdle.*)$' .
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpointIdleTurn$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For senders sharing one packet record, check the physical order across slot reuse, tied ACK deadlines and shutdown. The benchmark advances the endpoint, publishes one datagram, samples the blocked wake, settles the send and delivers an ACK before queuing another datagram. It excludes socket I/O.

```sh
GOWORK=off go test -count=1 -run '^TestEndpoint(SerialSend|Offer)' .
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpointSerialSend$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For connections waiting on feedback, check the next deadline with and without send capacity. Exercise a delayed ACK, a probe and both together. Queue a stream byte behind pacing, a full congestion window or a full sent history. Try a short draft before the pacing deadline and another at the wake.

`FeedbackTurn` and `QueuedTurn` call `Service` and `Prepare` before the first deadline. The one-receipt and returning-peer cases deliver PADDING to a different connection each round.

`FrameHistory` fills the frame table with two packets on one connection. It times a writable service turn and a dry preparation with 1, 64 or 256 additional writers awaiting feedback. The tests check DATAGRAM output, probing and reuse of the first free record after an ACK.

`BlockedTurn` measures a service turn without send capacity after 256 ACKs have become due. In `separate`, only the extra writer has a report to renew. In `overlap`, each ACK sender also owes a later renewal. In `renewed`, all reports are pending and the host still lacks capacity. Setup, packet protection and socket I/O are outside the timed loop.

```sh
GOWORK=off go test -run '^Test(Endpoint(Feedback|FrameHistory|Port)|Pacing|RetrySplitAtCapacity)' .
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpoint((Feedback|Queued|Blocked)Turn|FrameHistory)$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For a probe carrying many stream heads, acknowledge only the first of three probes. Check that every blocked writer wakes once and later probes keep their flight charges. `RecoveryCarrierACK` measures an unrelated ACK against one interval, a shared history, a full history and distinct histories.

```sh
GOWORK=off go test -race -run '^Test(StreamWriterSharedProbeACK|RecoveryCarrier)' .
GOWORK=off go test -run '^$' -bench '^BenchmarkRecoveryCarrierACK$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

To check writers waiting for byte credit, acknowledge their first blocked reports. Compare a quiet turn on one and 256 connections, then give one of the 256 connections input on each turn. The batch benchmark reverses expiry and report order. It restores one, half or all the writers and reinserts them before any callback runs.

```sh
GOWORK=off go test -run '^Test(EndpointCredit.*|ByteCredit.*|ServiceWriterAtZeroCredit)$' .
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpointCredit(Turn|Batch)$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For a late wake, compare one, half and all of 1,024 parked clocks. Each iteration restores the due slots and reinserts just those clocks in slot order. The shared-peer benchmark registers and removes one or 1,024 existing paths in registration order. Both isolate owner bookkeeping and exclude callbacks and network I/O.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpoint(IdleBatch|ResetPeers)$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

Run `GOWORK=off go test -count=1 -v -run '^Example' .` to check the documented output. The portable examples cover DATAGRAM ownership in the connection and standalone scheduler, and a stream read across a gap. The Linux example binds a UDP socket to the urex service and polls its runtime. [Executable examples](refs/go-executable-examples.md)

To check [stream reassembly](transport/streams.md), compare the ring to an absolute byte history across wraps. The Linux service test waits for a full suffix, delivers alternate bytes first, then repairs the gaps with one overlapping STREAM frame and FIN.

```sh
GOWORK=off go test -count=1 -run '^Test(GapSet.*|StreamReassembly.*|StreamReaderRetransmissionAcrossWrap|StopReadSparseCoverage|ServiceReassemblyAcrossWrap|RingBufferGapSplitOverflowDoesNotExposeMissingSuffix)$' .
GOWORK=off go test -run '^$' -bench '^Benchmark(StreamReassembly|StreamDuplicate|StreamRepair|PausedSparsePrefix|RingBufferNextMessageBatch)$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

`StreamReassembly` measures insertion, a two-span peek and consumption of one window. The 1, 4 and 64 KiB windows use 32, 128 and 1,024-byte chunks respectively. Compare ordered delivery, one gap and alternating gaps. Alternating gaps exercise bitmap conversion in the interval table at 1 KiB and in separate storage at the larger sizes.

`StreamDuplicate` replays a wrapped 1,152-byte range behind zero, eight or sixteen gaps. It counts bytes checked while the reader stays paused. `StreamRepair` varies the size of alternating runs before a full 8 KiB retransmission. It counts each delivered byte once. `PausedSparsePrefix` measures a repeated peek without consumption. Compare allocations and time within each workload on the same host.

To check stream grant recovery, vary the open stream count while keeping eight readers active. Each round loses their protected grant packet and acknowledges the next three DATAGRAM packets. Stream setup runs outside the timed loop. Check the renewal order and allocations as well as the time per round.

```sh
GOWORK=off go test -run '^Test(StreamGrant|TrackerGrant)' -bench '^BenchmarkStreamGrantLoss$' -benchmem -benchtime=200ms -count=5 -cpu=1 .
```

To check coalesced service input, withdrawal of a blocked write grant, plaintext path selection and the WebTransport Boolean setting, run the corresponding public tests.

```sh
GOWORK=off go test -run '^Test(ServiceCoalescedPeer|ServiceBlockedAppendWaitsForGrantWake|PathSchedulerTickPath|H3WebTransportSettingDomain)$' .
```

Run `GOWORK=off go test -run '^TestServiceAppendIndependentWriters$' .` to check admission through two handles to one writer and delivery on independent streams. To measure a busy writer, leave one socket slot free and vary the number of outstanding requests. The benchmark times only the retry.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceAppendBusyWriter$' -benchmem -benchtime=200ms -count=10 .
```

To compare an admitted guarded write with a direct write, run the benchmark below. A urex driver schedules the direct write. Both paths check the grant on the owner turn, write one byte, and wait for the peer to consume it and acknowledge the one-byte window before continuing.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceAppendAndACK$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

To check how unrelated traffic affects parked writers, send a one-byte DATAGRAM between two urex services and drain its ACK. Each writer has a full four-byte window. `ParkedAppends` exhausts stream credit and `ConnectionBlockedAppends` exhausts connection credit. Compare time and allocations at each writer count. `checks/op` counts application grant calls per round trip. Expect zero until a writer regains space or the application explicitly wakes the service.

```sh
GOWORK=off go test -race -run '^TestService(ParkedAppendOffers|AppendWakeDuringGrant|AppendSharedACKAbort|AppendAfterSlotReuse)$' .
GOWORK=off go test -race -run '^TestService(SubmissionCapacity|RuntimeStopAfterAppend|OpeningShutdown|CloseWithPendingAppend)$' .
GOWORK=off go test -race -run '^Test(PacingWriterCredit|StreamWriterCreditPass|StreamWriterCreditRefresh|ApplicationTerminalStreamGrants)$' .
GOWORK=off go test -race -run '^Test(ByteCredit.*|BlockedWriterFeedback|ReceiveWindowPublication|ServiceWriterAtZeroCredit|ServiceBlockedAppendWaitsForGrantWake|ServiceAbortWithParkedAppend)$' .
GOWORK=off go test -race -run '^Test(StreamGrant.*|CreditQueueAndLoss|StopReadGrantAlreadyPublished|ServiceRetainedReaderReturnsCredit)$' .
GOWORK=off go test -race -run '^Test(Service)?ReliableReset(ReturnsCredit|CreditOverlap|BatchedCredit|GrantLoss)$' .
GOWORK=off go test -race -run '^Test(StreamWriterResetAt.*|StreamRecoveryShorterReset|ServiceAppendOnClosedWriter)$' .
GOWORK=off go test -run '^$' -bench '^BenchmarkService(ParkedAppends|ConnectionBlockedAppends)$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

Check that retiring an idle connection leaves another connection's ready writers in place. Abort from a grant, reuse the slot and stream number, and check both replies. Mix writes with and without grants while callbacks grow the table.

Compare bytes per service with one and 1,024 reserved requests at the same connection capacity. For 1,024 full writers, compare the cost of a wake with zero, one and 1,024 grant callbacks. `Turnover` refuses one request on its first offer. `Stall` fills the window before timing, then blocks each request and withdraws its grant on a wake. `Retirement` times slot reservation, attachment, removal and the next append pass on a shared endpoint. These measurements exclude TLS and packet I/O.

```sh
GOWORK=off go test -race -run '^TestServiceAppend(UnrelatedRetirement|RetireDuringGrant|AfterSlotReuse|MixedGrants)$' .
GOWORK=off go test -run '^$' -bench '^BenchmarkServiceAppend(Storage|Wake|Turnover|Stall|Retirement)$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

For a parser change, compare a valid frame, a partial input and a malformed complete frame. For a stream change, include a gap, a duplicate and FIN. For a scheduling change, fill a packet, retry with less space and acknowledge the original transmission. Use the published Initial packets to check protection in both directions, and the packet protection guide for fuzzing. [Interoperability checks](clients/interoperability.md) · [Packet protection](../protection.md)

`TestServiceGuardedAppendsShareReceiveCredit` fills one connection window with two incomplete records. It checks that returning one byte lets both records finish on the urex owner. The `TestStreamReaderReadable` tests cover replacing a pending wait, consuming through another reader handle and receiving a short FIN or reset.

For documentation changes, check relative links, heading fragments and exported identifiers against the module. An optional dependency check with a compatible scanner uses `GOWORK=off govulncheck .` and the scanner's current vulnerability database.

## Continuous integration

CI runs the normal and race suites on Linux amd64 and arm64 with Go 1.27.x and the current stable release. Each native job also repeats the IPv4 and IPv6 opening tests with hardware AES disabled. The workers run compiled binaries with embedded RFC 9001 vectors. Each job reports Go statement coverage in its summary and retains the profile as `zqic-coverage-<arch>-<go-version>`. [CI workflow](../.github/workflows/ci.yml)

After all four native jobs pass, CI calls the coverage workflow with that run’s amd64 Go 1.27.x profile. Pushes to `main`, pull requests targeting `main`, and manual runs report to Codecov. Pull requests from forks of a private repository retain their results in GitHub Actions only. [Coverage workflow](../.github/workflows/coverage.yml)

## Hosted benchmarks

When CI succeeds on `main` after a push or a manual run, the benchmark jobs download that run’s Go 1.27.x binaries for amd64 and arm64. Each job reports the mean of ten samples per workload with `GOMAXPROCS=1`. Download `zqic-benchmarks-<arch>` for the raw measurements, commit, Go version, module versions and runner details. [Benchmark workflow](../.github/workflows/benchmarks.yml)

To collect the same samples on a Linux host, run this command from the module root.

```sh
GOWORK=off GOMAXPROCS=1 go test -run '^$' \
  -bench '^(BenchmarkProtectedDatagramSendAndACK|BenchmarkSchedulerBuildPacketStreamFragment|BenchmarkServiceAppendBusyWriter|BenchmarkServiceAppendAndACK)$' \
  -benchmem -benchtime=200ms -count=10 -cpu=1 -timeout=120s .
```
