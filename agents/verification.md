# Verification

Run these checks from the repository root with Go 1.27 or later. `GOWORK=off` selects the checked-out module. The native service uses local UDP sockets and io_uring on Linux 6.18 or later. Allow 64 MiB of locked memory for the default ring. The service builds on amd64, arm64, riscv64 and loong64. The default arm64 build requires FEAT_LSE2. The race run needs a supported architecture, cgo and a C compiler.

```sh
GOWORK=off go list ./...
GOWORK=off go test ./...
GOWORK=off go vet ./...
GOWORK=off go test -cover ./...
GOWORK=off go test -race ./...
```

For a TLS or service-admission change, run the opening tests on Linux. They exercise mutual TLS, streams and DATAGRAMs over IPv4 and IPv6. They also check what a client write reports when the server declines its certificate, and how deadlines and pending sends affect error callbacks. [Opening tests](../service_opening_linux_test.go)

```sh
GOWORK=off go test -count=1 -run '^Test(PrepareOpening|ServiceDirectOpening|ServiceOpening)' .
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

The idle-turn benchmark calls `Endpoint.Service` and `Endpoint.Prepare` with established client flights and no queued output. It uses full endpoints of 1, 64 and 256 slots, then places one active connection at the first or last slot of a 65,536-slot endpoint. The last-slot case reserves all preceding slots before timing starts.

```sh
GOWORK=off go test -run '^$' -bench '^BenchmarkEndpointIdleTurn$' -benchmem -benchtime=200ms -count=10 -cpu=1 .
```

Run `GOWORK=off go test -count=1 -v -run '^Example' .` to check the documented output. The portable examples cover DATAGRAM ownership in the connection and standalone scheduler, and a stream read across a gap. The Linux example binds a UDP socket to the urex service and polls its runtime. [Executable examples](refs/go-executable-examples.md)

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
